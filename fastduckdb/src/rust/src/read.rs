//! Parquet -> R data.frame reader.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Mutex};

use arrow::compute::cast;
use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Float64Type, Int32Type, TimestampMicrosecondType};
use arrow_array::{Array, ArrayRef, StringArray};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, TimeUnit};
use extendr_api::prelude::*;
use extendr_ffi as ffi;
use fast_duckdb_engine::reader::plan_parquet_read;
use fast_duckdb_engine::writer::threads_for_cells;

use crate::lazy_strings::{make_lazy_strings, Chunks};
use crate::write::{decode_levels, LEVELS_KEY};
use crate::{alloc_vector, err, mk_char, Result};

/// How a Parquet column is materialised in R.
enum Kind {
    Logical,
    Integer,
    Double,
    Date,
    Timestamp(String),
    Character,
    LazyCharacter,
    Factor,
}

fn column_kind(field: &Field, hinted: bool, lazy_strings: bool) -> Result<Kind> {
    Ok(match field.data_type() {
        DataType::Boolean | DataType::Null => Kind::Logical,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::UInt8 | DataType::UInt16 => Kind::Integer,
        DataType::Int64
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _) => Kind::Double,
        DataType::Date32 | DataType::Date64 => Kind::Date,
        DataType::Timestamp(_, tz) => Kind::Timestamp(tz.as_deref().unwrap_or("UTC").to_string()),
        DataType::Utf8 | DataType::LargeUtf8 if lazy_strings => Kind::LazyCharacter,
        DataType::Utf8 | DataType::LargeUtf8 => Kind::Character,
        DataType::Dictionary(_, v) if matches!(v.as_ref(), DataType::Utf8 | DataType::LargeUtf8) => {
            if hinted {
                Kind::Character
            } else {
                Kind::Factor
            }
        }
        other => {
            return Err(Error::Other(format!(
                "Column '{}' has unsupported type {:?}",
                field.name(),
                other
            )))
        }
    })
}

/// Raw pointer to an R vector's data, shared by workers that write disjoint row ranges.
#[derive(Clone, Copy)]
struct DataPtr(usize);

/// Overwrites null positions with `na`, walking validity 64 bits at a time and
/// filling each run of nulls with one `fill` call.
fn patch_nulls<T: Copy>(out: &mut [T], nulls: Option<&NullBuffer>, na: T) {
    let Some(nulls) = nulls.filter(|n| n.null_count() > 0) else { return };
    let mut pos = 0;
    for (start, end) in nulls.valid_slices() {
        out[pos..start].fill(na);
        pos = end;
    }
    out[pos..].fill(na);
}

/// Copies a numeric Arrow column into R memory at `offset`. Runs on worker threads, no R API calls.
/// Values are converted without per-element branches; nulls are patched afterwards.
fn fill_numeric(kind: &Kind, arr: &ArrayRef, dst: DataPtr, offset: usize, na_real: f64) -> std::result::Result<(), String> {
    let n = arr.len();
    let cast_to = |t: &DataType| cast(arr, t).map_err(|e| format!("Cast error: {}", e));
    // SAFETY: each (column, row range) is written by exactly one worker and lies inside the vector.
    let ints = || unsafe { std::slice::from_raw_parts_mut((dst.0 as *mut i32).add(offset), n) };
    let reals = || unsafe { std::slice::from_raw_parts_mut((dst.0 as *mut f64).add(offset), n) };
    match kind {
        Kind::Logical => {
            let out = ints();
            match arr.as_boolean_opt() {
                Some(b) => {
                    out.fill(0);
                    b.values().set_slices().for_each(|(start, end)| out[start..end].fill(1));
                    patch_nulls(out, b.nulls(), i32::MIN);
                }
                None => out.fill(i32::MIN),
            }
        }
        Kind::Integer => {
            let a = cast_to(&DataType::Int32)?;
            let a = a.as_primitive::<Int32Type>();
            let out = ints();
            out.copy_from_slice(a.values());
            patch_nulls(out, a.nulls(), i32::MIN);
        }
        Kind::Double => {
            let a = cast_to(&DataType::Float64)?;
            let a = a.as_primitive::<Float64Type>();
            let out = reals();
            out.copy_from_slice(a.values());
            patch_nulls(out, a.nulls(), na_real);
        }
        Kind::Date => {
            let a = cast_to(&DataType::Date32)?;
            let a = a.as_primitive::<Date32Type>();
            let out = reals();
            out.iter_mut().zip(a.values().iter()).for_each(|(o, &v)| *o = v as f64);
            patch_nulls(out, a.nulls(), na_real);
        }
        Kind::Timestamp(_) => {
            let tz = match arr.data_type() {
                DataType::Timestamp(_, tz) => tz.clone(),
                _ => None,
            };
            let a = cast_to(&DataType::Timestamp(TimeUnit::Microsecond, tz))?;
            let a = a.as_primitive::<TimestampMicrosecondType>();
            let out = reals();
            out.iter_mut().zip(a.values().iter()).for_each(|(o, &v)| *o = v as f64 / 1e6);
            patch_nulls(out, a.nulls(), na_real);
        }
        Kind::Character | Kind::LazyCharacter | Kind::Factor => unreachable!(),
    }
    Ok(())
}

/// Converts dictionary values to CHARSXPs, kept alive in a protected STRSXP.
fn dictionary_chars(values: &ArrayRef) -> Result<Robj> {
    let values = cast(values, &DataType::Utf8).map_err(err("Cast error"))?;
    let values = values.as_string::<i32>();
    let chars = alloc_vector(ffi::SEXPTYPE::STRSXP, values.len());
    let sexp = unsafe { chars.get() };
    (0..values.len()).for_each(|i| unsafe {
        let c = if values.is_null(i) { ffi::R_NaString } else { mk_char(values.value(i)) };
        ffi::SET_STRING_ELT(sexp, i as ffi::R_xlen_t, c);
    });
    Ok(chars)
}

/// Global factor levels: the levels stored by `write_parquet_fast` if present,
/// then any other values in order of first appearance across row-group dictionaries.
#[derive(Default)]
struct Levels {
    index: HashMap<String, i32>,
    names: Vec<String>,
}

impl Levels {
    fn from_field(field: &Field) -> Levels {
        let mut levels = Levels::default();
        let stored = field.metadata().get(LEVELS_KEY).and_then(|s| decode_levels(s)).unwrap_or_default();
        stored.into_iter().flatten().for_each(|l| {
            levels.code(&l);
        });
        levels
    }

    fn code(&mut self, value: &str) -> i32 {
        if let Some(&c) = self.index.get(value) {
            return c;
        }
        self.names.push(value.to_string());
        let c = self.names.len() as i32;
        self.index.insert(value.to_string(), c);
        c
    }
}

/// Fills a string or factor column on the main thread (these need the R API).
fn fill_strings(kind: &Kind, arr: &ArrayRef, dst: &Robj, offset: usize, levels: &mut Levels) -> Result<()> {
    let sexp = unsafe { dst.get() };
    match (kind, arr.data_type()) {
        (Kind::Character, DataType::Dictionary(_, _)) => {
            let dict = arr.as_any_dictionary();
            let chars = dictionary_chars(dict.values())?;
            let keys = dict.normalized_keys();
            (0..arr.len()).for_each(|i| unsafe {
                let c = if arr.is_null(i) { ffi::R_NaString } else { ffi::STRING_ELT(chars.get(), keys[i] as ffi::R_xlen_t) };
                ffi::SET_STRING_ELT(sexp, (offset + i) as ffi::R_xlen_t, c);
            });
        }
        (Kind::Character, _) => {
            let a = cast(arr, &DataType::Utf8).map_err(err("Cast error"))?;
            let a = a.as_string::<i32>();
            (0..a.len()).for_each(|i| unsafe {
                let c = if a.is_null(i) { ffi::R_NaString } else { mk_char(a.value(i)) };
                ffi::SET_STRING_ELT(sexp, (offset + i) as ffi::R_xlen_t, c);
            });
        }
        (Kind::Factor, _) => {
            let dict = arr.as_any_dictionary();
            let values = cast(dict.values(), &DataType::Utf8).map_err(err("Cast error"))?;
            let values = values.as_string::<i32>();
            let codes: Vec<i32> = (0..values.len())
                .map(|i| {
                    if values.is_null(i) {
                        return i32::MIN;
                    }
                    levels.code(values.value(i))
                })
                .collect();
            let keys = dict.normalized_keys();
            let out = unsafe { std::slice::from_raw_parts_mut(ffi::INTEGER(sexp).add(offset), arr.len()) };
            out.iter_mut().enumerate().for_each(|(i, o)| *o = if arr.is_null(i) { i32::MIN } else { codes[keys[i]] });
        }
        _ => unreachable!(),
    }
    Ok(())
}

/// Reads a Parquet file into an R data.frame. Numeric columns are filled by worker
/// threads; dictionary strings and factors are converted on the main thread; plain
/// string columns become lazy ALTREP vectors when `lazy_strings` is set.
pub fn read_parquet(path: &str, col_filter: Option<&[String]>, n_threads: usize, lazy_strings: bool) -> Result<Robj> {
    let plan = plan_parquet_read(path, col_filter).map_err(err("Parquet read error"))?;
    let n = plan.num_rows();
    if n > i32::MAX as usize {
        return Err(Error::Other(format!("File has {} rows; at most {} are supported", n, i32::MAX)));
    }
    let kinds = plan
        .fields
        .iter()
        .zip(&plan.dictionary_hinted)
        .map(|(f, &h)| column_kind(f, h, lazy_strings))
        .collect::<Result<Vec<_>>>()?;

    let vectors: Vec<Robj> = kinds
        .iter()
        .map(|k| {
            let t = match k {
                Kind::Logical => ffi::SEXPTYPE::LGLSXP,
                Kind::Integer | Kind::Factor => ffi::SEXPTYPE::INTSXP,
                Kind::Double | Kind::Date | Kind::Timestamp(_) => ffi::SEXPTYPE::REALSXP,
                Kind::Character => ffi::SEXPTYPE::STRSXP,
                // Replaced by a lazy vector once decoding finishes.
                Kind::LazyCharacter => return alloc_vector(ffi::SEXPTYPE::STRSXP, 0),
            };
            alloc_vector(t, n)
        })
        .collect();
    let is_string = |k: &Kind| matches!(k, Kind::Character | Kind::LazyCharacter | Kind::Factor);
    let ptrs: Vec<DataPtr> = vectors
        .iter()
        .zip(&kinds)
        .map(|(v, k)| unsafe {
            if is_string(k) || n == 0 {
                DataPtr(0)
            } else {
                DataPtr(ffi::DATAPTR_RO(v.get()) as usize)
            }
        })
        .collect();
    let na_real = f64::na();

    // Jobs are (row group, column group): split columns so single-row-group files still decode in parallel.
    let n_rg = plan.num_row_groups();
    let roots = &plan.selected_roots;
    let threads = threads_for_cells(n_threads, n.saturating_mul(roots.len()));
    let n_groups = threads.div_ceil(n_rg.max(1)).clamp(1, roots.len().max(1));
    let groups: Vec<Vec<usize>> = (0..n_groups)
        .map(|g| roots.iter().copied().enumerate().filter(|(i, _)| i % n_groups == g).map(|(_, r)| r).collect())
        .collect();
    // For each group: (requested column, position in that group's batch).
    let group_cols: Vec<Vec<(usize, usize)>> = groups
        .iter()
        .map(|g| {
            plan.requested_roots
                .iter()
                .enumerate()
                .filter_map(|(c, r)| g.binary_search(r).ok().map(|p| (c, p)))
                .collect()
        })
        .collect();
    let jobs: Vec<(usize, usize)> = (0..n_rg).flat_map(|rg| (0..n_groups).map(move |g| (rg, g))).collect();
    let workers = threads.min(jobs.len());
    let next = AtomicUsize::new(0);
    let abort = AtomicBool::new(false);
    let first_error: Mutex<Option<String>> = Mutex::new(None);
    let (tx, rx) = mpsc::sync_channel::<(usize, Vec<(usize, ArrayRef)>)>(1);
    let mut levels: Vec<Levels> = plan.fields.iter().map(|f| Levels::from_field(f)).collect();
    let mut main_error: Option<Error> = None;
    let lazy_chunks: Mutex<Vec<(usize, usize, StringArray)>> = Mutex::new(Vec::new());

    std::thread::scope(|scope| {
        for _ in 0..workers {
            let tx = tx.clone();
            let (plan, kinds, ptrs, jobs, groups, group_cols) = (&plan, &kinds, &ptrs, &jobs, &groups, &group_cols);
            let (next, abort, first_error, lazy_chunks) = (&next, &abort, &first_error, &lazy_chunks);
            scope.spawn(move || {
                let run = || -> std::result::Result<(), String> {
                    loop {
                        let j = next.fetch_add(1, Ordering::Relaxed);
                        if j >= jobs.len() || abort.load(Ordering::Relaxed) {
                            return Ok(());
                        }
                        let (rg, g) = jobs[j];
                        let mut offset = plan.row_group_offsets[rg];
                        for batch in plan.open_row_group(path, rg, &groups[g])? {
                            let batch = batch.map_err(|e| format!("Error reading record batch: {}", e))?;
                            let mut strings = Vec::new();
                            for &(c, pos) in &group_cols[g] {
                                if matches!(kinds[c], Kind::LazyCharacter) {
                                    let arr = cast(batch.column(pos), &DataType::Utf8).map_err(|e| format!("Cast error: {}", e))?;
                                    lazy_chunks.lock().unwrap().push((c, offset, arr.as_string::<i32>().clone()));
                                } else if is_string(&kinds[c]) {
                                    strings.push((c, batch.column(pos).clone()));
                                } else {
                                    fill_numeric(&kinds[c], batch.column(pos), ptrs[c], offset, na_real)?;
                                }
                            }
                            if !strings.is_empty() {
                                tx.send((offset, strings)).map_err(|_| "Reader stopped".to_string())?;
                            }
                            offset += batch.num_rows();
                        }
                    }
                };
                if let Err(e) = run() {
                    abort.store(true, Ordering::Relaxed);
                    first_error.lock().unwrap().get_or_insert(e);
                }
            });
        }
        drop(tx);
        // Main (R) thread converts strings while workers keep decoding.
        for (offset, arrays) in rx {
            if main_error.is_some() {
                continue;
            }
            for (c, arr) in &arrays {
                if let Err(e) = fill_strings(&kinds[*c], arr, &vectors[*c], offset, &mut levels[*c]) {
                    abort.store(true, Ordering::Relaxed);
                    main_error = Some(e);
                    break;
                }
            }
        }
    });

    if let Some(e) = main_error {
        return Err(e);
    }
    if let Some(e) = first_error.into_inner().unwrap() {
        return Err(Error::Other(format!("Parquet read error: {}", e)));
    }

    let mut vectors = vectors;
    let mut lazy_chunks = lazy_chunks.into_inner().unwrap();
    lazy_chunks.sort_unstable_by_key(|(c, offset, _)| (*c, *offset));
    for (c, kind) in kinds.iter().enumerate() {
        if matches!(kind, Kind::LazyCharacter) {
            let start = lazy_chunks.partition_point(|(col, _, _)| *col < c);
            let end = lazy_chunks.partition_point(|(col, _, _)| *col <= c);
            let chunks: Chunks = lazy_chunks.drain(start..end).map(|(_, offset, arr)| (offset, arr)).collect();
            vectors[c] = make_lazy_strings(chunks, n);
        }
    }
    for ((v, k), lv) in vectors.iter_mut().zip(&kinds).zip(levels) {
        match k {
            Kind::Date => {
                v.set_class(["Date"])?;
            }
            Kind::Timestamp(tz) => {
                v.set_class(["POSIXct", "POSIXt"])?;
                v.set_attrib("tzone", tz.as_str())?;
            }
            Kind::Factor => {
                v.set_attrib("levels", lv.names)?;
                v.set_class(["factor"])?;
            }
            _ => {}
        }
    }

    let names: Vec<String> = plan.fields.iter().map(|f| f.name().clone()).collect();
    let mut df = List::from_names_and_values(&names, vectors)
        .map_err(err("Failed to build list"))?
        .into_robj();
    let row_names: Vec<i32> = if n == 0 { Vec::new() } else { vec![i32::na(), -(n as i32)] };
    df.set_attrib("row.names", row_names)?;
    df.set_class(["data.frame"])?;
    Ok(df)
}

