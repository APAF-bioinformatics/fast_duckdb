use std::collections::HashMap;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};

use arrow::compute::cast;
use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Float64Type, Int32Type, TimestampMicrosecondType};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, DictionaryArray, Float64Array, Int32Array, Int64Array,
    StringArray, TimestampMicrosecondArray,
};
use arrow_buffer::{ArrowNativeType, BooleanBuffer, Buffer, NullBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, TimeUnit};
use extendr_api::prelude::*;
use extendr_ffi as ffi;
use fast_duckdb_engine::reader::{inspect_parquet_schema, plan_parquet_read};
use fast_duckdb_engine::stream::stream_parquet_filter;
use fast_duckdb_engine::writer::{build_record_batch, write_arrays_parallel, ParallelWriteOptions};

type Result<T> = std::result::Result<T, Error>;

fn resolve_threads(requested: i32) -> usize {
    if requested > 0 {
        requested as usize
    } else {
        std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1)
    }
}

fn err<E: std::fmt::Display>(prefix: &str) -> impl Fn(E) -> Error + '_ {
    move |e| Error::Other(format!("{}: {}", prefix, e))
}

/// R's NA_real_ is a NaN whose low word is 1954 (same test as `R_IsNA`, without the FFI call).
#[inline]
fn is_na_real(v: f64) -> bool {
    v.is_nan() && (v.to_bits() & 0xFFFF_FFFF) == 1954
}

fn alloc_vector(sexptype: ffi::SEXPTYPE, len: usize) -> Robj {
    unsafe { Robj::from_sexp(ffi::Rf_allocVector(sexptype, len as ffi::R_xlen_t)) }
}

fn attr_string(robj: &Robj, name: &str) -> Option<String> {
    robj.get_attrib(name)
        .and_then(|a| a.as_str_vector().and_then(|v| v.first().map(|s| s.to_string())))
        .filter(|s| !s.is_empty())
}

fn nulls_where<F: Fn(usize) -> bool>(len: usize, is_null: F) -> Option<NullBuffer> {
    if (0..len).any(&is_null) {
        Some(NullBuffer::new(BooleanBuffer::collect_bool(len, |i| !is_null(i))))
    } else {
        None
    }
}

/// Wraps R-owned vector memory as an Arrow buffer without copying.
///
/// SAFETY: the returned buffer must not outlive `slice`'s R object. `write_parquet_rust`
/// keeps every R column alive for the whole call and drops all Arrow data before returning;
/// R's collector never moves objects, so the pointer stays valid while worker threads encode.
unsafe fn borrow_r_memory<T: ArrowNativeType>(slice: &[T]) -> ScalarBuffer<T> {
    if slice.is_empty() {
        return ScalarBuffer::from(Vec::<T>::new());
    }
    let ptr = NonNull::new(slice.as_ptr() as *mut u8).unwrap();
    let buffer = unsafe { Buffer::from_custom_allocation(ptr, std::mem::size_of_val(slice), Arc::new(())) };
    ScalarBuffer::new(buffer, 0, slice.len())
}

/// Field metadata key holding the original factor levels (`<len>:<bytes>` per level, `-1:` for NA).
const LEVELS_KEY: &str = "fastduckdb:levels";

fn encode_levels<'a, I: Iterator<Item = &'a str>>(levels: I) -> String {
    levels
        .map(|l| if l.is_na() { "-1:".to_string() } else { format!("{}:{}", l.len(), l) })
        .collect()
}

fn decode_levels(mut s: &str) -> Option<Vec<Option<String>>> {
    let mut out = Vec::new();
    while !s.is_empty() {
        let (len, rest) = s.split_once(':')?;
        if len == "-1" {
            out.push(None);
            s = rest;
        } else {
            let len: usize = len.parse().ok()?;
            out.push(Some(rest.get(..len)?.to_string()));
            s = &rest[len..];
        }
    }
    Some(out)
}

fn string_array<'a, I: Iterator<Item = &'a str>>(iter: I, len: usize) -> StringArray {
    let mut builder = arrow_array::builder::StringBuilder::with_capacity(len, len * 8);
    iter.for_each(|s| if s.is_na() { builder.append_null() } else { builder.append_value(s) });
    builder.finish()
}

/// Converts one R column into an Arrow field and array (numeric data is borrowed, not copied).
fn r_column_to_arrow(name: &str, col: &Robj, local_tz: &str) -> Result<(Field, ArrayRef)> {
    let n = col.len();
    let mut metadata = HashMap::new();
    let (dtype, array): (DataType, ArrayRef) = if col.inherits("factor") {
        let codes = col.as_integer_slice().ok_or_else(|| Error::Other(format!("Factor '{}' is not integer", name)))?;
        let levels = col.get_attrib("levels").ok_or_else(|| Error::Other(format!("Factor '{}' has no levels", name)))?;
        let n_levels = levels.len();
        let values = string_array(levels.as_str_iter().unwrap(), n_levels);
        metadata.insert(LEVELS_KEY.to_string(), encode_levels(levels.as_str_iter().unwrap()));
        let keys: Vec<i32> = codes.iter().map(|&c| if c == i32::MIN { 0 } else { c - 1 }).collect();
        let keys = Int32Array::new(keys.into(), nulls_where(n, |i| codes[i] == i32::MIN));
        let dict = DictionaryArray::<Int32Type>::try_new(keys, Arc::new(values)).map_err(err("Invalid factor codes"))?;
        (dict.data_type().clone(), Arc::new(dict))
    } else if col.inherits("integer64") && col.is_real() {
        let bits = col.as_real_slice().unwrap();
        // SAFETY: integer64 stores i64 bit patterns in a double vector of the same size and alignment.
        let values: &[i64] = unsafe { std::slice::from_raw_parts(bits.as_ptr() as *const i64, n) };
        let nulls = nulls_where(n, |i| values[i] == i64::MIN);
        (DataType::Int64, Arc::new(Int64Array::new(unsafe { borrow_r_memory(values) }, nulls)))
    } else if col.inherits("Date") {
        let days: Vec<Option<i32>> = match (col.as_real_slice(), col.as_integer_slice()) {
            (Some(v), _) => v.iter().map(|d| d.is_finite().then(|| d.floor() as i32)).collect(),
            (_, Some(v)) => v.iter().map(|&d| (d != i32::MIN).then_some(d)).collect(),
            _ => return Err(Error::Other(format!("Date column '{}' is not numeric", name))),
        };
        (DataType::Date32, Arc::new(Date32Array::from(days)))
    } else if col.inherits("POSIXct") {
        let secs = col.as_real_slice().ok_or_else(|| Error::Other(format!("POSIXct column '{}' is not double", name)))?;
        let tz: Arc<str> = attr_string(col, "tzone").unwrap_or_else(|| local_tz.to_string()).into();
        let micros: Vec<i64> = secs.iter().map(|s| if s.is_finite() { (s * 1e6).round() as i64 } else { 0 }).collect();
        let arr = TimestampMicrosecondArray::new(micros.into(), nulls_where(n, |i| !secs[i].is_finite()))
            .with_timezone(tz.clone());
        (DataType::Timestamp(TimeUnit::Microsecond, Some(tz)), Arc::new(arr))
    } else if col.is_real() {
        let values = col.as_real_slice().unwrap();
        let nulls = nulls_where(n, |i| is_na_real(values[i]));
        (DataType::Float64, Arc::new(Float64Array::new(unsafe { borrow_r_memory(values) }, nulls)))
    } else if col.is_integer() {
        let values = col.as_integer_slice().unwrap();
        let nulls = nulls_where(n, |i| values[i] == i32::MIN);
        (DataType::Int32, Arc::new(Int32Array::new(unsafe { borrow_r_memory(values) }, nulls)))
    } else if col.is_logical() {
        // SAFETY: LGLSXP data is an int array of length n.
        let raw: &[i32] = unsafe { std::slice::from_raw_parts(ffi::LOGICAL(col.get()), n) };
        let values = BooleanBuffer::collect_bool(n, |i| raw[i] != 0 && raw[i] != i32::MIN);
        (DataType::Boolean, Arc::new(BooleanArray::new(values, nulls_where(n, |i| raw[i] == i32::MIN))))
    } else if col.is_string() {
        (DataType::Utf8, Arc::new(string_array(col.as_str_iter().unwrap(), n)))
    } else {
        return Err(Error::Other(format!("Unsupported column type for '{}': {:?}", name, col.rtype())));
    };
    Ok((Field::new(name, dtype, true).with_metadata(metadata), array))
}

/// Writes an R data.frame to a Parquet file.
///
/// @param df An R data.frame or list of vectors.
/// @param path Output file path.
/// @param compression Compression algorithm ("snappy", "zstd", "gzip", "none").
/// @param n_rows Number of rows in `df`.
/// @param local_tz Time zone recorded for POSIXct columns without a `tzone` attribute.
/// @param row_group_size Rows per Parquet row group.
/// @param n_threads Encoder threads (0 = all cores).
/// @export
#[extendr]
fn write_parquet_rust(
    df: List,
    path: &str,
    compression: &str,
    n_rows: f64,
    local_tz: &str,
    row_group_size: f64,
    n_threads: i32,
) -> Result<f64> {
    let names: Vec<String> = match df.names() {
        Some(names) => names.map(|s| s.to_string()).collect(),
        None if df.len() == 0 => Vec::new(),
        None => return Err(Error::Other("Data frame has no column names".into())),
    };
    if names.iter().any(|s| s.is_empty() || s.as_str().is_na()) {
        return Err(Error::Other("All columns must be named".into()));
    }
    let (fields, arrays): (Vec<Field>, Vec<ArrayRef>) = names
        .iter()
        .zip(df.values())
        .map(|(name, col)| r_column_to_arrow(name, &col, local_tz))
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .unzip();
    let batch = build_record_batch(fields, arrays, n_rows as usize).map_err(Error::Other)?;
    let opts = ParallelWriteOptions {
        row_group_size: row_group_size as usize,
        n_threads: resolve_threads(n_threads),
    };
    let written = write_arrays_parallel(path, &batch, compression, opts).map_err(err("Parquet write error"))?;
    Ok(written as f64)
}

/// How a Parquet column is materialised in R.
enum Kind {
    Logical,
    Integer,
    Double,
    Date,
    Timestamp(String),
    Character,
    Factor,
}

fn column_kind(field: &Field, hinted: bool) -> Result<Kind> {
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

/// Copies a numeric Arrow column into R memory at `offset`. Runs on worker threads, no R API calls.
fn fill_numeric(kind: &Kind, arr: &ArrayRef, dst: DataPtr, offset: usize, na_real: f64) -> std::result::Result<(), String> {
    let n = arr.len();
    let cast_to = |t: &DataType| cast(arr, t).map_err(|e| format!("Cast error: {}", e));
    // SAFETY: each (column, row range) is written by exactly one worker and lies inside the vector.
    match kind {
        Kind::Logical => {
            let out = unsafe { std::slice::from_raw_parts_mut((dst.0 as *mut i32).add(offset), n) };
            if let Some(b) = arr.as_boolean_opt() {
                out.iter_mut().enumerate().for_each(|(i, o)| *o = if b.is_null(i) { i32::MIN } else { b.value(i) as i32 });
            } else {
                out.fill(i32::MIN);
            }
        }
        Kind::Integer => {
            let a = cast_to(&DataType::Int32)?;
            let a = a.as_primitive::<Int32Type>();
            let out = unsafe { std::slice::from_raw_parts_mut((dst.0 as *mut i32).add(offset), n) };
            out.copy_from_slice(a.values());
            if a.null_count() > 0 {
                a.nulls().unwrap().iter().zip(out.iter_mut()).for_each(|(v, o)| if !v { *o = i32::MIN });
            }
        }
        Kind::Double => {
            let a = cast_to(&DataType::Float64)?;
            let a = a.as_primitive::<Float64Type>();
            let out = unsafe { std::slice::from_raw_parts_mut((dst.0 as *mut f64).add(offset), n) };
            out.copy_from_slice(a.values());
            if a.null_count() > 0 {
                a.nulls().unwrap().iter().zip(out.iter_mut()).for_each(|(v, o)| if !v { *o = na_real });
            }
        }
        Kind::Date => {
            let a = cast_to(&DataType::Date32)?;
            let a = a.as_primitive::<Date32Type>();
            let out = unsafe { std::slice::from_raw_parts_mut((dst.0 as *mut f64).add(offset), n) };
            out.iter_mut().enumerate().for_each(|(i, o)| *o = if a.is_null(i) { na_real } else { a.value(i) as f64 });
        }
        Kind::Timestamp(_) => {
            let tz = match arr.data_type() {
                DataType::Timestamp(_, tz) => tz.clone(),
                _ => None,
            };
            let a = cast_to(&DataType::Timestamp(TimeUnit::Microsecond, tz))?;
            let a = a.as_primitive::<TimestampMicrosecondType>();
            let out = unsafe { std::slice::from_raw_parts_mut((dst.0 as *mut f64).add(offset), n) };
            out.iter_mut().enumerate().for_each(|(i, o)| *o = if a.is_null(i) { na_real } else { a.value(i) as f64 / 1e6 });
        }
        Kind::Character | Kind::Factor => unreachable!(),
    }
    Ok(())
}

fn mk_char(s: &str) -> ffi::SEXP {
    unsafe { ffi::Rf_mkCharLenCE(s.as_ptr().cast(), s.len() as i32, ffi::cetype_t::CE_UTF8) }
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

/// Reads a Parquet file directly into an R data.frame.
///
/// @param path Path to the Parquet file.
/// @param columns Character vector of column names to select (optional).
/// @param n_threads Decoder threads (0 = all cores).
/// @export
#[extendr]
fn read_parquet_rust(path: &str, columns: Nullable<Vec<String>>, n_threads: i32) -> Result<Robj> {
    let col_filter = match &columns {
        Nullable::NotNull(cols) => Some(cols.as_slice()),
        Nullable::Null => None,
    };
    let plan = plan_parquet_read(path, col_filter).map_err(err("Parquet read error"))?;
    let n = plan.num_rows();
    if n > i32::MAX as usize {
        return Err(Error::Other(format!("File has {} rows; at most {} are supported", n, i32::MAX)));
    }
    let kinds = plan
        .fields
        .iter()
        .zip(&plan.dictionary_hinted)
        .map(|(f, &h)| column_kind(f, h))
        .collect::<Result<Vec<_>>>()?;

    let vectors: Vec<Robj> = kinds
        .iter()
        .map(|k| {
            let t = match k {
                Kind::Logical => ffi::SEXPTYPE::LGLSXP,
                Kind::Integer | Kind::Factor => ffi::SEXPTYPE::INTSXP,
                Kind::Double | Kind::Date | Kind::Timestamp(_) => ffi::SEXPTYPE::REALSXP,
                Kind::Character => ffi::SEXPTYPE::STRSXP,
            };
            alloc_vector(t, n)
        })
        .collect();
    let is_string = |k: &Kind| matches!(k, Kind::Character | Kind::Factor);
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
    let threads = resolve_threads(n_threads);
    let roots = &plan.selected_roots;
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

    std::thread::scope(|scope| {
        for _ in 0..workers {
            let tx = tx.clone();
            let (plan, kinds, ptrs, jobs, groups, group_cols) = (&plan, &kinds, &ptrs, &jobs, &groups, &group_cols);
            let (next, abort, first_error) = (&next, &abort, &first_error);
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
                                if is_string(&kinds[c]) {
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

/// Streams multiple Parquet files, filters rows where `filter_col >= min_val`,
/// and writes the merged result to `output_path` with deterministic RAII deallocation.
///
/// @param input_paths Character vector of input file paths.
/// @param output_path Path to the merged output Parquet file.
/// @param filter_col Name of the numeric column to filter on.
/// @param min_val Minimum threshold value (inclusive).
/// @param compression Compression algorithm.
/// @export
#[extendr]
fn stream_parquet_filter_rust(
    input_paths: Vec<String>,
    output_path: &str,
    filter_col: &str,
    min_val: f64,
    compression: &str,
) -> Result<f64> {
    stream_parquet_filter(&input_paths, output_path, filter_col, min_val, compression)
        .map(|n| n as f64)
        .map_err(err("Stream filter error"))
}

/// Inspects schema of a Parquet file without materializing full data.
///
/// @param path Path to Parquet file.
/// @export
#[extendr]
fn parquet_schema_rust(path: &str) -> Result<Robj> {
    let (col_names, type_names) = inspect_parquet_schema(path).map_err(err("Schema inspect error"))?;
    let num_cols = col_names.len() as i32;
    let list = list!(
        column_names = col_names,
        data_types = type_names,
        num_columns = num_cols
    );
    Ok(list.into_robj())
}

extendr_module! {
    mod fastduckdb;
    fn read_parquet_rust;
    fn write_parquet_rust;
    fn stream_parquet_filter_rust;
    fn parquet_schema_rust;
}
