//! R data.frame -> Parquet. The main thread only records where each column's
//! data lives; worker threads build Arrow arrays for one row group at a time and
//! encode them, so string copying and NA scans run in parallel too.

use std::collections::HashMap;
use std::ffi::CStr;
use std::ptr::NonNull;
use std::sync::Arc;

use arrow_array::types::Int32Type;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, DictionaryArray, Float64Array, Int32Array, Int64Array, StringArray,
    TimestampMicrosecondArray,
};
use arrow_buffer::{ArrowNativeType, BooleanBuffer, Buffer, NullBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use extendr_api::prelude::*;
use extendr_ffi as ffi;
use fast_duckdb_engine::writer::{write_columns_parallel, ParallelWriteOptions};

use crate::lazy_strings::{lazy_chunks, Chunks};
use crate::{err, Result};

/// Field metadata key holding the original factor levels (`<len>:<bytes>` per level, `-1:` for NA).
pub const LEVELS_KEY: &str = "fastduckdb:levels";

fn encode_levels<'a, I: Iterator<Item = &'a str>>(levels: I) -> String {
    levels
        .map(|l| if l.is_na() { "-1:".to_string() } else { format!("{}:{}", l.len(), l) })
        .collect()
}

pub fn decode_levels(mut s: &str) -> Option<Vec<Option<String>>> {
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

/// R's NA_real_ is a NaN whose low word is 1954 (same test as `R_IsNA`, without the FFI call).
#[inline]
fn is_na_real(v: f64) -> bool {
    v.is_nan() && (v.to_bits() & 0xFFFF_FFFF) == 1954
}

fn nulls_where<F: Fn(usize) -> bool>(len: usize, is_null: F) -> Option<NullBuffer> {
    if (0..len).any(&is_null) {
        Some(NullBuffer::new(BooleanBuffer::collect_bool(len, |i| !is_null(i))))
    } else {
        None
    }
}

/// Address of an R vector's data. R objects are kept alive by the caller for the whole
/// write, and R's collector never moves objects, so workers may read through it.
#[derive(Clone, Copy)]
struct RData(usize);

impl RData {
    /// SAFETY: `start + len` must be within the vector and `T` must match its element type.
    unsafe fn slice<'a, T>(self, start: usize, len: usize) -> &'a [T] {
        if len == 0 {
            return &[];
        }
        std::slice::from_raw_parts((self.0 as *const T).add(start), len)
    }
}

/// Wraps R-owned vector memory as an Arrow buffer without copying.
///
/// SAFETY: the buffer must be dropped before the R object can be collected;
/// `write_parquet_rust` holds every column until all encoding has finished.
unsafe fn borrow_r_memory<T: ArrowNativeType>(slice: &[T]) -> ScalarBuffer<T> {
    if slice.is_empty() {
        return ScalarBuffer::from(Vec::<T>::new());
    }
    let ptr = NonNull::new(slice.as_ptr() as *mut u8).unwrap();
    let buffer = Buffer::from_custom_allocation(ptr, std::mem::size_of_val(slice), Arc::new(()));
    ScalarBuffer::new(buffer, 0, slice.len())
}

/// Where a column's data lives and how to turn a row range of it into Arrow.
enum Source {
    Double(RData),
    Integer(RData),
    Integer64(RData),
    Logical(RData),
    DateDouble(RData),
    DateInteger(RData),
    Timestamp(RData, Arc<str>),
    Character { elements: RData, na: usize },
    /// A lazy string column read by `read_parquet_fast` and never converted to R strings.
    Arrow(Chunks),
    Factor { codes: RData, levels: ArrayRef },
}

fn data_ptr(col: &Robj) -> RData {
    // DATAPTR_RO materialises ALTREP vectors (including our lazy strings) on the main thread.
    RData(unsafe { ffi::DATAPTR_RO(col.get()) } as usize)
}

fn string_array<'a, I: Iterator<Item = &'a str>>(iter: I, len: usize) -> StringArray {
    let mut builder = arrow_array::builder::StringBuilder::with_capacity(len, len * 8);
    iter.for_each(|s| if s.is_na() { builder.append_null() } else { builder.append_value(s) });
    builder.finish()
}

fn attr_string(robj: &Robj, name: &str) -> Option<String> {
    robj.get_attrib(name)
        .and_then(|a| a.as_str_vector().and_then(|v| v.first().map(|s| s.to_string())))
        .filter(|s| !s.is_empty())
}

/// Rows sampled to estimate string cardinality.
const CARDINALITY_SAMPLE: usize = 4096;
/// The Parquet writer abandons a dictionary larger than this (per row group).
const DICTIONARY_PAGE_LIMIT: usize = 1024 * 1024;

/// Predicts whether a column's per-row-group dictionary would exceed the writer's limit,
/// in which case dictionary encoding is wasted work. `key(i)` returns an identity for row
/// `i` plus the byte size of its value; the distinct count is estimated from an evenly
/// spaced sample with the Chao1 estimator.
fn dictionary_would_overflow<K>(n: usize, row_group_size: usize, key: K) -> bool
where
    K: Fn(usize) -> (u64, usize),
{
    let take = n.min(CARDINALITY_SAMPLE);
    if take == 0 {
        return false;
    }
    let step = n / take;
    // Count repeats by sorting the sampled identities (cheaper than hashing 4,096 keys).
    let mut sample: Vec<(u64, usize)> = (0..take).map(|i| key(i * step)).collect();
    sample.sort_unstable_by_key(|(id, _)| *id);
    let (mut distinct, mut singles, mut doubles, mut bytes) = (0usize, 0usize, 0usize, 0usize);
    let mut i = 0;
    while i < sample.len() {
        let mut j = i + 1;
        while j < sample.len() && sample[j].0 == sample[i].0 {
            j += 1;
        }
        distinct += 1;
        bytes += sample[i].1;
        match j - i {
            1 => singles += 1,
            2 => doubles += 1,
            _ => {}
        }
        i = j;
    }
    let estimated = if doubles == 0 {
        if singles > 0 { n } else { distinct }
    } else {
        distinct + singles * singles / (2 * doubles)
    };
    let per_group = estimated.min(n).min(row_group_size.max(1));
    let avg_len = bytes / distinct;
    per_group * avg_len >= DICTIONARY_PAGE_LIMIT
}

/// Rows per row group below which a dictionary of values this wide cannot reach the limit.
fn cannot_overflow(n: usize, row_group_size: usize, value_bytes: usize) -> bool {
    n.min(row_group_size.max(1)).saturating_mul(value_bytes) < DICTIONARY_PAGE_LIMIT
}

fn skip_dictionary_for(source: &Source, n: usize, row_group_size: usize) -> bool {
    let value_bytes = match source {
        Source::Integer(_) => 4,
        Source::Integer64(_) => 8,
        // Strings: only estimate once a row group could hold 1 MB of 64-byte values.
        Source::Character { .. } | Source::Arrow(_) => 64,
        _ => return false,
    };
    if cannot_overflow(n, row_group_size, value_bytes) {
        return false;
    }
    // SAFETY: each sampled index is below n, the length of the source vector.
    unsafe {
        match *source {
            // R caches identical strings as one CHARSXP, so the element address identifies the value.
            Source::Character { elements, .. } => dictionary_would_overflow(n, row_group_size, |i| {
                let charsxp = elements.slice::<usize>(i, 1)[0];
                let len = CStr::from_ptr(ffi::R_CHAR(charsxp as ffi::SEXP)).to_bytes().len();
                (charsxp as u64, len + 4)
            }),
            Source::Integer(d) => dictionary_would_overflow(n, row_group_size, |i| (d.slice::<i32>(i, 1)[0] as u64, 4)),
            Source::Integer64(d) => dictionary_would_overflow(n, row_group_size, |i| (d.slice::<i64>(i, 1)[0] as u64, 8)),
            Source::Arrow(ref chunks) => dictionary_would_overflow(n, row_group_size, |i| {
                use std::hash::{Hash, Hasher};
                let s = arrow_value(chunks, i);
                let mut h = std::collections::hash_map::DefaultHasher::new();
                s.hash(&mut h);
                (h.finish(), s.map_or(0, str::len) + 4)
            }),
            _ => false,
        }
    }
}

/// Row `i` of a chunked string column (`None` for null).
fn arrow_value(chunks: &Chunks, i: usize) -> Option<&str> {
    let k = chunks.partition_point(|(offset, _)| *offset <= i) - 1;
    let (offset, arr) = &chunks[k];
    (!arr.is_null(i - offset)).then(|| arr.value(i - offset))
}

/// Rows `start..start + n` of a chunked string column; zero-copy when one chunk covers them.
fn arrow_rows(chunks: &Chunks, start: usize, n: usize) -> std::result::Result<ArrayRef, String> {
    let end = start + n;
    let pieces: Vec<ArrayRef> = chunks
        .iter()
        .filter_map(|(offset, arr)| {
            let lo = start.max(*offset);
            let hi = end.min(offset + arr.len());
            (lo < hi).then(|| Arc::new(arr.slice(lo - offset, hi - lo)) as ArrayRef)
        })
        .collect();
    match pieces.len() {
        0 => Ok(Arc::new(StringArray::from(Vec::<Option<&str>>::new()))),
        1 => Ok(pieces[0].clone()),
        _ => {
            let refs: Vec<&dyn Array> = pieces.iter().map(|p| p.as_ref()).collect();
            arrow::compute::concat(&refs).map_err(|e| e.to_string())
        }
    }
}

/// Main-thread step: inspect one R column and record its type and data address.
fn describe_column(name: &str, col: &Robj, local_tz: &str) -> Result<(Field, Source)> {
    let mut metadata = HashMap::new();
    let is_int = col.rtype() == Rtype::Integers;
    let (dtype, source) = if col.inherits("factor") && is_int {
        let levels = col
            .get_attrib("levels")
            .ok_or_else(|| Error::Other(format!("Factor '{}' has no levels", name)))?;
        metadata.insert(LEVELS_KEY.to_string(), encode_levels(levels.as_str_iter().unwrap()));
        let values: ArrayRef = Arc::new(string_array(levels.as_str_iter().unwrap(), levels.len()));
        let dtype = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
        (dtype, Source::Factor { codes: data_ptr(col), levels: values })
    } else if col.inherits("integer64") && col.is_real() {
        (DataType::Int64, Source::Integer64(data_ptr(col)))
    } else if col.inherits("Date") && col.is_real() {
        (DataType::Date32, Source::DateDouble(data_ptr(col)))
    } else if col.inherits("Date") && is_int {
        (DataType::Date32, Source::DateInteger(data_ptr(col)))
    } else if col.inherits("POSIXct") && col.is_real() {
        let tz: Arc<str> = attr_string(col, "tzone").unwrap_or_else(|| local_tz.to_string()).into();
        (
            DataType::Timestamp(TimeUnit::Microsecond, Some(tz.clone())),
            Source::Timestamp(data_ptr(col), tz),
        )
    } else if col.is_real() {
        (DataType::Float64, Source::Double(data_ptr(col)))
    } else if is_int {
        (DataType::Int32, Source::Integer(data_ptr(col)))
    } else if col.is_logical() {
        (DataType::Boolean, Source::Logical(data_ptr(col)))
    } else if let Some(chunks) = lazy_chunks(col) {
        (DataType::Utf8, Source::Arrow(chunks))
    } else if col.is_string() {
        let na = unsafe { ffi::R_NaString } as usize;
        (DataType::Utf8, Source::Character { elements: data_ptr(col), na })
    } else {
        return Err(Error::Other(format!("Unsupported column type for '{}': {:?}", name, col.rtype())));
    };
    Ok((Field::new(name, dtype, true).with_metadata(metadata), source))
}

/// Worker-thread step: build rows `start..start + n` of a column. Makes no R API calls
/// other than `R_CHAR`, which only reads a CHARSXP's data address.
fn build_chunk(source: &Source, name: &str, start: usize, n: usize) -> std::result::Result<ArrayRef, String> {
    // SAFETY: every source points at a live R vector of at least `start + n` elements of the matching type.
    Ok(unsafe {
        match source {
            Source::Double(d) => {
                let v: &[f64] = d.slice(start, n);
                Arc::new(Float64Array::new(borrow_r_memory(v), nulls_where(n, |i| is_na_real(v[i]))))
            }
            Source::Integer(d) => {
                let v: &[i32] = d.slice(start, n);
                Arc::new(Int32Array::new(borrow_r_memory(v), nulls_where(n, |i| v[i] == i32::MIN)))
            }
            Source::Integer64(d) => {
                // integer64 stores i64 bit patterns in a double vector.
                let v: &[i64] = d.slice(start, n);
                Arc::new(Int64Array::new(borrow_r_memory(v), nulls_where(n, |i| v[i] == i64::MIN)))
            }
            Source::Logical(d) => {
                let v: &[i32] = d.slice(start, n);
                let values = BooleanBuffer::collect_bool(n, |i| v[i] != 0 && v[i] != i32::MIN);
                Arc::new(BooleanArray::new(values, nulls_where(n, |i| v[i] == i32::MIN)))
            }
            Source::DateDouble(d) => {
                let v: &[f64] = d.slice(start, n);
                let days: Vec<i32> = v.iter().map(|x| if x.is_finite() { x.floor() as i32 } else { 0 }).collect();
                Arc::new(Date32Array::new(days.into(), nulls_where(n, |i| !v[i].is_finite())))
            }
            Source::DateInteger(d) => {
                let v: &[i32] = d.slice(start, n);
                Arc::new(Date32Array::new(v.to_vec().into(), nulls_where(n, |i| v[i] == i32::MIN)))
            }
            Source::Timestamp(d, tz) => {
                let v: &[f64] = d.slice(start, n);
                let micros: Vec<i64> = v.iter().map(|s| if s.is_finite() { (s * 1e6).round() as i64 } else { 0 }).collect();
                Arc::new(
                    TimestampMicrosecondArray::new(micros.into(), nulls_where(n, |i| !v[i].is_finite()))
                        .with_timezone(tz.clone()),
                )
            }
            Source::Character { elements, na } => {
                let v: &[usize] = elements.slice(start, n);
                let mut builder = arrow_array::builder::StringBuilder::with_capacity(n, n * 16);
                for &charsxp in v {
                    if charsxp == *na {
                        builder.append_null();
                    } else {
                        let bytes = CStr::from_ptr(ffi::R_CHAR(charsxp as ffi::SEXP)).to_bytes();
                        let s = std::str::from_utf8(bytes)
                            .map_err(|_| format!("Column '{}' contains a string that is not valid UTF-8", name))?;
                        builder.append_value(s);
                    }
                }
                Arc::new(builder.finish())
            }
            Source::Arrow(chunks) => arrow_rows(chunks, start, n).map_err(|e| format!("Column '{}': {}", name, e))?,
            Source::Factor { codes, levels } => {
                let v: &[i32] = codes.slice(start, n);
                let keys: Vec<i32> = v.iter().map(|&c| if c == i32::MIN { 0 } else { c - 1 }).collect();
                let keys = Int32Array::new(keys.into(), nulls_where(n, |i| v[i] == i32::MIN));
                Arc::new(
                    DictionaryArray::<Int32Type>::try_new(keys, levels.clone())
                        .map_err(|e| format!("Invalid codes in factor '{}': {}", name, e))?,
                )
            }
        }
    })
}

/// Writes a list of equal-length R columns to Parquet.
pub fn write_columns(
    df: &List,
    path: &str,
    compression: &str,
    n_rows: usize,
    local_tz: &str,
    mut opts: ParallelWriteOptions,
) -> Result<usize> {
    let names: Vec<String> = match df.names() {
        Some(names) => names.map(|s| s.to_string()).collect(),
        None if df.len() == 0 => Vec::new(),
        None => return Err(Error::Other("Data frame has no column names".into())),
    };
    if names.iter().any(|s| s.is_empty() || s.as_str().is_na()) {
        return Err(Error::Other("All columns must be named".into()));
    }
    let columns: Vec<Robj> = df.values().collect();
    if let Some((name, col)) = names.iter().zip(&columns).find(|(_, c)| c.len() != n_rows) {
        return Err(Error::Other(format!(
            "Column '{}' has {} rows but the table has {} rows",
            name,
            col.len(),
            n_rows
        )));
    }
    let (fields, sources): (Vec<Field>, Vec<Source>) = names
        .iter()
        .zip(&columns)
        .map(|(name, col)| describe_column(name, col, local_tz))
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .unzip();

    let row_group_size = opts.row_group_size;
    opts.no_dictionary.extend(
        names
            .iter()
            .zip(&sources)
            .filter(|(_, source)| skip_dictionary_for(source, n_rows, row_group_size))
            .map(|(name, _)| name.clone()),
    );
    let schema = Arc::new(Schema::new(fields));
    let make = |c: usize, start: usize, len: usize| build_chunk(&sources[c], &names[c], start, len);
    let written = write_columns_parallel(path, schema, n_rows, compression, opts, &make)
        .map_err(err("Parquet write error"))?;
    // `columns` (and `df`) outlive every borrowed buffer, which were dropped inside the call.
    drop(columns);
    Ok(written)
}


/// Build one bounded R batch with the existing converters; the returned arrays borrow
/// numeric R memory. The caller must retain `df` until every array is dropped.
pub(crate) fn bounded_record_batch(df: &List, rows: usize, local_tz: &str) -> Result<arrow_array::RecordBatch> {
    let names: Vec<String> = df.names().ok_or_else(|| Error::Other("Columns must be named".into()))?
        .map(|n| n.to_string()).collect();
    let columns: Vec<Robj> = df.values().collect();
    if columns.iter().any(|c| c.len() != rows) {
        return Err(Error::Other("Column lengths differ".into()));
    }
    let described = names.iter().zip(&columns).map(|(n,c)| describe_column(n,c,local_tz))
        .collect::<Result<Vec<_>>>()?;
    let fields = described.iter().map(|(f,_)| f.clone()).collect();
    let arrays = described.iter().zip(&names).map(|((_,source), name)|
        build_chunk(source, name, 0, rows).map_err(Error::Other)).collect::<Result<Vec<_>>>()?;
    // `df` remains protected by the incremental writer's R guard, not this local vector.
    fast_duckdb_engine::writer::build_record_batch(fields, arrays, rows).map_err(Error::Other)
}
