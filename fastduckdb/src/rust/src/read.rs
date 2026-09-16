//! Parquet -> R data.frame reader.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;

use arrow::compute::{cast, filter_record_batch};
use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Float64Type, Int32Type, TimestampMicrosecondType};
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, StringArray};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, TimeUnit};
use extendr_api::prelude::*;
use extendr_ffi as ffi;
use fast_duckdb_engine::pool::{run_parallel, Handoff, ProducerGuard};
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

/// Rows starting at an offset, with (column, array) pairs for string and factor columns.
type StringBatch = (usize, Vec<(usize, ArrayRef)>);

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

    let (vectors, ptrs) = alloc_output(&kinds, n);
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
    let mut levels: Vec<Levels> = plan.fields.iter().map(|f| Levels::from_field(f)).collect();
    let mut main_error: Option<Error> = None;
    let lazy_chunks: Mutex<Vec<(usize, usize, StringArray)>> = Mutex::new(Vec::new());

    // String batches go to this thread through a condvar queue (never std parking; see pool.rs).
    let queue: Handoff<StringBatch> = Handoff::new(1, workers);
    let task = || {
        let _done = ProducerGuard(&queue);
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
                        queue.send((offset, strings)).map_err(|_| "Reader stopped".to_string())?;
                    }
                    offset += batch.num_rows();
                }
            }
        };
        if let Err(e) = run() {
            abort.store(true, Ordering::Relaxed);
            first_error.lock().unwrap().get_or_insert(e);
        }
    };

    // Workers decode; this (R main) thread converts strings, which needs the R API.
    run_parallel(workers, &task, || {
        while let Some((offset, arrays)) = queue.recv() {
            for (c, arr) in &arrays {
                if let Err(e) = fill_strings(&kinds[*c], arr, &vectors[*c], offset, &mut levels[*c]) {
                    abort.store(true, Ordering::Relaxed);
                    main_error = Some(e);
                    queue.close();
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

    let names: Vec<String> = plan.fields.iter().map(|f| f.name().clone()).collect();
    finish_frame(vectors, &kinds, levels, lazy_chunks.into_inner().unwrap(), &names, n)
}

fn is_string(k: &Kind) -> bool {
    matches!(k, Kind::Character | Kind::LazyCharacter | Kind::Factor)
}

/// Allocates one R vector per output column (lazy columns get a placeholder) and
/// returns the data addresses workers write numeric values into.
fn alloc_output(kinds: &[Kind], n: usize) -> (Vec<Robj>, Vec<DataPtr>) {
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
    let ptrs = vectors
        .iter()
        .zip(kinds)
        .map(|(v, k)| unsafe {
            if is_string(k) || n == 0 {
                DataPtr(0)
            } else {
                DataPtr(ffi::DATAPTR_RO(v.get()) as usize)
            }
        })
        .collect();
    (vectors, ptrs)
}

/// Installs lazy string vectors, sets column classes, and assembles the data.frame.
fn finish_frame(
    mut vectors: Vec<Robj>,
    kinds: &[Kind],
    levels: Vec<Levels>,
    mut lazy_chunks: Vec<(usize, usize, StringArray)>,
    names: &[String],
    n: usize,
) -> Result<Robj> {
    lazy_chunks.sort_unstable_by_key(|(c, offset, _)| (*c, *offset));
    for (c, kind) in kinds.iter().enumerate() {
        if matches!(kind, Kind::LazyCharacter) {
            let start = lazy_chunks.partition_point(|(col, _, _)| *col < c);
            let end = lazy_chunks.partition_point(|(col, _, _)| *col <= c);
            let chunks: Chunks = lazy_chunks.drain(start..end).map(|(_, offset, arr)| (offset, arr)).collect();
            vectors[c] = make_lazy_strings(chunks, n);
        }
    }
    for ((v, k), lv) in vectors.iter_mut().zip(kinds).zip(levels) {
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
    let mut df = List::from_names_and_values(names, vectors)
        .map_err(err("Failed to build list"))?
        .into_robj();
    let row_names: Vec<i32> = if n == 0 { Vec::new() } else { vec![i32::na(), -(n as i32)] };
    df.set_attrib("row.names", row_names)?;
    df.set_class(["data.frame"])?;
    Ok(df)
}

/// Keeps rows where every filter column is non-missing, not NaN and within its range.
fn filter_mask(batch: &RecordBatch, filters: &[(usize, f64, f64)]) -> std::result::Result<BooleanArray, String> {
    let n = batch.num_rows();
    let mut keep = vec![true; n];
    for &(pos, lo, hi) in filters {
        let col = batch.column(pos);
        // Dates compare as day counts, matching R's numeric value of a Date.
        let col = match col.data_type() {
            DataType::Date32 | DataType::Date64 => cast(&cast(col, &DataType::Date32).and_then(|d| cast(&d, &DataType::Int32)).map_err(|e| format!("Cast error: {}", e))?, &DataType::Float64),
            _ => cast(col, &DataType::Float64),
        };
        let values = col.map_err(|e| format!("Cast error: {}", e))?;
        let values = values.as_primitive::<Float64Type>();
        let raw = values.values();
        keep.iter_mut().zip(raw.iter()).for_each(|(k, &v)| *k = *k && v >= lo && v <= hi);
        if let Some(nulls) = values.nulls() {
            keep.iter_mut().zip(nulls.iter()).for_each(|(k, valid)| *k = *k && valid);
        }
    }
    Ok(BooleanArray::from(keep))
}

/// Reads only rows where each named numeric column lies within `[lo, hi]` (inclusive;
/// missing and NaN values are dropped). Row groups whose statistics rule out a match are
/// skipped without decoding, and rows are filtered before anything is created in R.
pub fn read_parquet_filtered(
    path: &str,
    col_filter: Option<&[String]>,
    filters: &[(String, f64, f64)],
    n_threads: usize,
    lazy_strings: bool,
) -> Result<Robj> {
    // Decode the requested columns plus any filter columns that were not requested.
    let base = plan_parquet_read(path, None).map_err(err("Parquet read error"))?;
    let all_names: Vec<String> = base.fields.iter().map(|f| f.name().clone()).collect();
    let out_names: Vec<String> = col_filter.map(|c| c.to_vec()).unwrap_or_else(|| all_names.clone());
    let mut decode_names = out_names.clone();
    for (name, _, _) in filters {
        if !all_names.contains(name) {
            return Err(Error::Other(format!("Filter column '{}' not found in parquet schema", name)));
        }
        if !decode_names.contains(name) {
            decode_names.push(name.clone());
        }
    }
    let plan = plan_parquet_read(path, Some(&decode_names)).map_err(err("Parquet read error"))?;
    let n_out = out_names.len();
    let kinds = plan.fields[..n_out]
        .iter()
        .zip(&plan.dictionary_hinted)
        .map(|(f, &h)| column_kind(f, h, lazy_strings))
        .collect::<Result<Vec<_>>>()?;

    // Filter columns: position within a decoded batch, and root for statistics pruning.
    let mut batch_filters = Vec::with_capacity(filters.len());
    let mut root_filters = Vec::with_capacity(filters.len());
    for (name, lo, hi) in filters {
        let c = decode_names.iter().position(|d| d == name).unwrap();
        let field = &plan.fields[c];
        if !field.data_type().is_numeric() && !matches!(field.data_type(), DataType::Date32 | DataType::Date64) {
            return Err(Error::Other(format!("Filter column '{}' is {:?}, not numeric", name, field.data_type())));
        }
        batch_filters.push((plan.batch_indices[c], *lo, *hi));
        root_filters.push((plan.requested_roots[c], *lo, *hi));
    }
    let kept = plan.prune_row_groups(&root_filters);

    // Phase 1: decode surviving row groups and filter their rows, in parallel.
    let threads = n_threads.clamp(1, kept.len().max(1));
    let filtered: Vec<Mutex<Vec<RecordBatch>>> = kept.iter().map(|_| Mutex::new(Vec::new())).collect();
    let next = AtomicUsize::new(0);
    let first_error: Mutex<Option<String>> = Mutex::new(None);
    let decode = || loop {
        let j = next.fetch_add(1, Ordering::Relaxed);
        if j >= kept.len() || first_error.lock().unwrap().is_some() {
            break;
        }
        let run = || -> std::result::Result<Vec<RecordBatch>, String> {
            let mut out = Vec::new();
            for batch in plan.open_row_group(path, kept[j], &plan.selected_roots)? {
                let batch = batch.map_err(|e| format!("Error reading record batch: {}", e))?;
                let mask = filter_mask(&batch, &batch_filters)?;
                let rows = filter_record_batch(&batch, &mask).map_err(|e| format!("Filter error: {}", e))?;
                if rows.num_rows() > 0 {
                    out.push(rows);
                }
            }
            Ok(out)
        };
        match run() {
            Ok(batches) => *filtered[j].lock().unwrap() = batches,
            Err(e) => {
                first_error.lock().unwrap().get_or_insert(e);
            }
        }
    };
    run_parallel(threads, &decode, || ());
    if let Some(e) = first_error.into_inner().unwrap() {
        return Err(Error::Other(format!("Parquet read error: {}", e)));
    }
    let batches: Vec<RecordBatch> = filtered.into_iter().flat_map(|m| m.into_inner().unwrap()).collect();
    let offsets: Vec<usize> = batches
        .iter()
        .scan(0usize, |acc, b| {
            let start = *acc;
            *acc += b.num_rows();
            Some(start)
        })
        .collect();
    let n = batches.iter().map(|b| b.num_rows()).sum::<usize>();
    if n > i32::MAX as usize {
        return Err(Error::Other(format!("Result has {} rows; at most {} are supported", n, i32::MAX)));
    }

    // Phase 2: numeric columns filled by workers, strings on this thread.
    let (vectors, ptrs) = alloc_output(&kinds, n);
    let na_real = f64::na();
    let mut levels: Vec<Levels> = plan.fields[..n_out].iter().map(|f| Levels::from_field(f)).collect();
    let mut lazy_chunks = Vec::new();
    let next = AtomicUsize::new(0);
    let fill_error: Mutex<Option<String>> = Mutex::new(None);
    let fill = || loop {
        let b = next.fetch_add(1, Ordering::Relaxed);
        if b >= batches.len() {
            break;
        }
        for (c, kind) in kinds.iter().enumerate() {
            if !is_string(kind) {
                if let Err(e) = fill_numeric(kind, batches[b].column(plan.batch_indices[c]), ptrs[c], offsets[b], na_real) {
                    fill_error.lock().unwrap().get_or_insert(e);
                }
            }
        }
    };
    let mut main_error: Option<Error> = None;
    run_parallel(threads.min(batches.len()), &fill, || {
        for (b, batch) in batches.iter().enumerate() {
            for (c, kind) in kinds.iter().enumerate() {
                let arr = batch.column(plan.batch_indices[c]);
                let result = match kind {
                    Kind::LazyCharacter => cast(arr, &DataType::Utf8)
                        .map(|a| lazy_chunks.push((c, offsets[b], a.as_string::<i32>().clone())))
                        .map_err(err("Cast error")),
                    k if is_string(k) => fill_strings(k, arr, &vectors[c], offsets[b], &mut levels[c]),
                    _ => Ok(()),
                };
                if let Err(e) = result {
                    main_error.get_or_insert(e);
                }
            }
        }
    });
    if let Some(e) = main_error {
        return Err(e);
    }
    if let Some(e) = fill_error.into_inner().unwrap() {
        return Err(Error::Other(format!("Parquet read error: {}", e)));
    }
    finish_frame(vectors, &kinds, levels, lazy_chunks, &out_names, n)
}


