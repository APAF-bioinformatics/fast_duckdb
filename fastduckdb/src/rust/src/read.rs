//! Parquet -> R data.frame reader.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;

use arrow::compute::{cast, concat, filter_record_batch};
use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Float64Type, Int32Type, TimestampMicrosecondType};
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, StringArray};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, TimeUnit};
use extendr_api::prelude::*;
use extendr_ffi as ffi;
use fast_duckdb_engine::pool::{run_parallel, CloseGuard, Handoff, ProducerGuard};
use fast_duckdb_engine::reader::{plan_parquet_read, ParquetReadPlan, RowSelection};
use fast_duckdb_engine::writer::threads_for_cells;

use crate::lazy_strings::{make_lazy_strings, Chunks};
use crate::write::{decode_levels, LEVELS_KEY};
use crate::{alloc_vector, err, mk_char, Result};

// One queued <=64MiB batch per worker. Decoders may also own an in-flight batch
// and upstream Parquet buffers, so the process guard remains authoritative.
type CursorMessage = std::result::Result<Option<RecordBatch>, String>;
pub struct ParquetCursor {
    plan: Option<std::sync::Arc<ParquetReadPlan>>,
    file: Option<std::fs::File>,
    path: String,
    identity: Vec<u64>,
    receivers: Vec<std::sync::mpsc::Receiver<CursorMessage>>,
    workers: Vec<std::thread::JoinHandle<()>>,
    cancelled: std::sync::Arc<AtomicBool>,
    group: usize,
    tail: Option<RecordBatch>,
    delivered: usize,
    closed: bool,
    decoder_starts: std::sync::Arc<AtomicUsize>,
}

fn cursor_identity_metadata(m: std::fs::Metadata) -> Result<Vec<u64>> {
    #[cfg(unix)] {
        use std::os::unix::fs::MetadataExt;
        Ok(vec![m.dev(), m.ino(), m.len(), m.mtime() as u64, m.mtime_nsec() as u64,
            m.ctime() as u64, m.ctime_nsec() as u64])
    }
    #[cfg(not(unix))] { let _ = m; Err(Error::Other("Experimental cursor requires Unix".into())) }
}

fn cursor_identity(file: &std::fs::File) -> Result<Vec<u64>> {
    cursor_identity_metadata(file.metadata().map_err(err("Cursor file identity"))?)
}

impl ParquetCursor {
    fn close(&mut self) {
        self.cancelled.store(true, Ordering::Release);
        self.receivers.clear(); // Unblock producers before joining them.
        self.tail.take();
        for worker in self.workers.drain(..) { let _ = worker.join(); }
        self.plan.take();
        self.file.take();
        self.closed = true;
    }
    fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        if let Some(batch) = self.tail.take() { return Ok(Some(batch)); }
        while self.group < self.plan.as_ref().unwrap().num_row_groups() {
            let lane = self.group % self.receivers.len();
            match self.receivers[lane].recv().map_err(err("Cursor worker stopped"))?
                .map_err(Error::Other)? {
                Some(batch) => return Ok(Some(batch)),
                None => self.group += 1,
            }
        }
        Ok(None)
    }
    fn fetch(&mut self, limit: usize) -> Result<Robj> {
        if self.closed { return Err(Error::Other("Parquet cursor is closed".into())); }
        let current = std::fs::metadata(&self.path).map_err(err("Cursor source disappeared"))?;
        if cursor_identity_metadata(current)? != self.identity || cursor_identity(self.file.as_ref().unwrap())? != self.identity {
            return Err(Error::Other("Parquet cursor source changed".into()));
        }
        let mut pieces = Vec::new();
        let mut rows = 0;
        let mut bytes = 0;
        while rows < limit {
            let Some(batch) = self.next_batch()? else { break; };
            let take = (limit - rows).min(batch.num_rows());
            bytes += batch.get_array_memory_size();
            if bytes > 67108864 { return Err(Error::Other("Cursor batch exceeds 64 MiB".into())); }
            if take < batch.num_rows() { self.tail = Some(batch.slice(take, batch.num_rows() - take)); }
            pieces.push(batch.slice(0, take));
            rows += take;
        }
        let plan = self.plan.as_ref().unwrap();
        let kinds = output_kinds(plan, plan.fields.len(), false)?;
        let mut expanded = rows.saturating_mul(kinds.len()).saturating_mul(8);
        for batch in &pieces {
            for (col, kind) in kinds.iter().enumerate() {
                if is_string(kind) {
                    let text = cast(batch.column(plan.batch_indices[col]), &DataType::Utf8)
                        .map_err(err("Cursor string bounds"))?;
                    let text = text.as_string::<i32>();
                    for value in text.iter().flatten() {
                        expanded = expanded.saturating_add(80 + value.len());
                    }
                }
            }
        }
        if expanded > 67108864 { return Err(Error::Other("Cursor expanded batch exceeds 64 MiB".into())); }
        let (vectors, pointers) = alloc_output(&kinds, rows);
        let mut levels: Vec<Levels> = plan.fields.iter().map(|f| Levels::from_field(f)).collect();
        let mut offset = 0;
        for batch in &pieces {
            for (col, kind) in kinds.iter().enumerate() {
                let array = batch.column(plan.batch_indices[col]);
                if is_string(kind) { fill_strings(kind, array, &vectors[col], offset, &mut levels[col])?; }
                else { fill_numeric(kind, array, pointers[col], offset, f64::na()).map_err(Error::Other)?; }
            }
            offset += batch.num_rows();
        }
        let current = std::fs::metadata(&self.path).map_err(err("Cursor source disappeared"))?;
        if cursor_identity_metadata(current)? != self.identity || cursor_identity(self.file.as_ref().unwrap())? != self.identity {
            return Err(Error::Other("Parquet cursor source changed during fetch".into()));
        }
        self.delivered += rows;
        let names: Vec<String> = plan.fields.iter().map(|f| f.name().clone()).collect();
        finish_frame(vectors, &kinds, levels, Vec::new(), &names, rows)
    }
}

impl Drop for ParquetCursor { fn drop(&mut self) { self.close(); } }

/// @keywords internal
#[extendr]
fn open_parquet_cursor_rust(path: &str, columns: Nullable<Vec<String>>, threads: i32)
    -> Result<ExternalPtr<ParquetCursor>> {
    if threads != 8 { return Err(Error::Other("Experimental cursor requires eight workers".into())); }
    let file = std::fs::File::open(path).map_err(err("Cursor open"))?;
    let identity = cursor_identity(&file)?;
    let projection = match &columns { Nullable::NotNull(cols) => Some(cols.as_slice()), Nullable::Null => None };
    let plan = std::sync::Arc::new(plan_parquet_read(path, projection).map_err(Error::Other)?);
    output_kinds(&plan, plan.fields.len(), false)?;
    let current = std::fs::File::open(path).map_err(err("Cursor source"))?;
    if cursor_identity(&current)? != identity || cursor_identity(&file)? != identity {
        return Err(Error::Other("Parquet cursor source changed during open".into()));
    }
    let cancelled = std::sync::Arc::new(AtomicBool::new(false));
    let decoder_starts = std::sync::Arc::new(AtomicUsize::new(0));
    let mut cursor = ParquetCursor { plan: Some(plan.clone()), file: Some(file), path: path.into(), identity,
        receivers: Vec::new(), workers: Vec::new(), cancelled: cancelled.clone(),
        group: 0, tail: None, delivered: 0, closed: false, decoder_starts: decoder_starts.clone() };
    for lane in 0..8 {
        // Parquet's File ChunkReader uses seek on cloned descriptors. Each
        // worker therefore needs an independent open-file description.
        let owned = std::fs::File::open(path).map_err(err("Cursor worker file"))?;
        if cursor_identity(&owned)? != cursor.identity {
            return Err(Error::Other("Parquet cursor source changed during worker open".into()));
        }
        let plan = plan.clone();
        let cancelled = cancelled.clone();
        let decoder_starts = decoder_starts.clone();
        let (send, receive) = std::sync::mpsc::sync_channel(1);
        cursor.receivers.push(receive);
        let worker = std::thread::Builder::new().name(format!("parquet-cursor-{}", lane)).spawn(move || {
            let produce = || -> std::result::Result<(), String> {
                for group in (lane..plan.num_row_groups()).step_by(8) {
                    if cancelled.load(Ordering::Acquire) { break; }
                    let reader = plan.open_owned_row_group(owned.try_clone().map_err(|e| e.to_string())?, group)?;
                    decoder_starts.fetch_add(1, Ordering::Relaxed);
                    for batch in reader {
                        if cancelled.load(Ordering::Acquire) { return Ok(()); }
                        let batch = batch.map_err(|e| e.to_string())?;
                        if batch.get_array_memory_size() > 67108864 { return Err("Cursor native batch exceeds 64 MiB".into()); }
                        if send.send(Ok(Some(batch))).is_err() { return Ok(()); }
                    }
                    if send.send(Ok(None)).is_err() { return Ok(()); }
                }
                Ok(())
            };
            if let Err(error) = produce() { let _ = send.send(Err(error)); }
        }).map_err(err("Cursor worker launch"))?;
        cursor.workers.push(worker);
    }
    Ok(ExternalPtr::new(cursor))
}

/// @keywords internal
#[extendr]
fn fetch_parquet_cursor_rust(mut cursor: ExternalPtr<ParquetCursor>, rows: i32) -> Result<Robj> {
    if rows < 1 || rows > 10000 { return Err(Error::Other("Cursor fetch requires 1..10000 rows".into())); }
    let result = cursor.fetch(rows as usize);
    if result.is_err() { cursor.close(); }
    result
}

/// @keywords internal
#[extendr]
fn close_parquet_cursor_rust(mut cursor: ExternalPtr<ParquetCursor>) { cursor.close(); }

/// @keywords internal
#[extendr]
fn parquet_cursor_info_rust(cursor: ExternalPtr<ParquetCursor>) -> Robj {
    list!(rows = cursor.delivered as f64, workers = 8i32, queued_byte_limit = 536870912.0,
        metadata_plans = 1i32, decoder_starts = cursor.decoder_starts.load(Ordering::Relaxed) as f64,
        retained_file = cursor.file.is_some(), retained_metadata = cursor.plan.is_some(),
        closed = cursor.closed).into_robj()
}

extendr_module! {
    mod read;
    fn open_parquet_cursor_rust;
    fn fetch_parquet_cursor_rust;
    fn close_parquet_cursor_rust;
    fn parquet_cursor_info_rust;
}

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
    /// Last dictionary converted to R strings, reused while consecutive batches share the
    /// same values array. Holding the `ArrayRef` keeps its address from being reused.
    dict_cache: Option<(ArrayRef, Robj)>,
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
    // An empty dictionary means every row is missing (and Arrow cannot normalise its keys).
    if let DataType::Dictionary(_, _) = arr.data_type() {
        if arr.as_any_dictionary().values().is_empty() {
            match kind {
                Kind::Factor => {
                    let out = unsafe { std::slice::from_raw_parts_mut(ffi::INTEGER(sexp).add(offset), arr.len()) };
                    out.fill(i32::MIN);
                }
                _ => (0..arr.len()).for_each(|i| unsafe {
                    ffi::SET_STRING_ELT(sexp, (offset + i) as ffi::R_xlen_t, ffi::R_NaString);
                }),
            }
            return Ok(());
        }
    }
    match (kind, arr.data_type()) {
        (Kind::Character, DataType::Dictionary(_, _)) => {
            let dict = arr.as_any_dictionary();
            let chars = match &levels.dict_cache {
                Some((values, chars)) if std::sync::Arc::ptr_eq(values, dict.values()) => chars.clone(),
                _ => {
                    let chars = dictionary_chars(dict.values())?;
                    levels.dict_cache = Some((dict.values().clone(), chars.clone()));
                    chars
                }
            };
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
            let keys = dict.normalized_keys();
            // Only dictionary values referenced by a non-missing row become levels
            // (an all-missing column can still carry a placeholder dictionary entry).
            let mut codes: Vec<Option<i32>> = vec![None; values.len()];
            let out = unsafe { std::slice::from_raw_parts_mut(ffi::INTEGER(sexp).add(offset), arr.len()) };
            for (i, o) in out.iter_mut().enumerate() {
                *o = if arr.is_null(i) {
                    i32::MIN
                } else {
                    let k = keys[i];
                    *codes[k].get_or_insert_with(|| {
                        if values.is_null(k) {
                            i32::MIN
                        } else {
                            levels.code(values.value(k))
                        }
                    })
                };
            }
        }
        _ => unreachable!(),
    }
    Ok(())
}

/// Rows starting at an offset, with (column, array) pairs for string and factor columns.
type StringBatch = (usize, Vec<(usize, ArrayRef)>);

/// The underlying (file) type of a planned column, ignoring dictionary read hints.
fn base_type(plan: &ParquetReadPlan, c: usize) -> DataType {
    match (plan.dictionary_hinted[c], plan.fields[c].data_type()) {
        (true, DataType::Dictionary(_, value)) => value.as_ref().clone(),
        (_, t) => t.clone(),
    }
}

/// Plans every file for the same columns (the first file's columns when `names` is None)
/// and checks that all files agree on column names and types.
fn plan_files(paths: &[String], names: Option<&[String]>) -> Result<Vec<ParquetReadPlan>> {
    let plan = |p: &String, n: Option<&[String]>| {
        plan_parquet_read(p, n).map_err(|e| Error::Other(format!("Parquet read error in '{}': {}", p, e)))
    };
    let first = plan(&paths[0], names)?;
    let columns: Vec<String> = first.fields.iter().map(|f| f.name().clone()).collect();
    let mut plans = vec![first];
    for p in &paths[1..] {
        if names.is_none() {
            let all = plan(p, None)?;
            if all.fields.len() != columns.len() {
                return Err(Error::Other(format!(
                    "Schema mismatch in '{}': expected {} columns, found {}",
                    p,
                    columns.len(),
                    all.fields.len()
                )));
            }
        }
        let other = plan(p, Some(&columns))?;
        if let Some(c) = (0..columns.len()).find(|&c| base_type(&other, c) != base_type(&plans[0], c)) {
            return Err(Error::Other(format!(
                "Schema mismatch in '{}': column '{}' is {:?}, expected {:?}",
                p,
                columns[c],
                base_type(&other, c),
                base_type(&plans[0], c)
            )));
        }
        plans.push(other);
    }
    Ok(plans)
}

/// Start row of each file in the combined result, plus the total row count.
fn file_offsets(plans: &[ParquetReadPlan]) -> (Vec<usize>, usize) {
    let mut offsets = Vec::with_capacity(plans.len());
    let mut total = 0usize;
    for plan in plans {
        offsets.push(total);
        total += plan.num_rows();
    }
    (offsets, total)
}

/// How a row group's rows are chosen.
enum Rows {
    All,
    /// Long runs of kept rows: the decoder skips unselected rows.
    Selection(RowSelection),
    /// Scattered kept rows: decode everything, then keep rows where the mask is true.
    Mask(BooleanArray),
}

/// One row group to decode: its file, index, first output row, and which rows to keep.
struct Unit {
    file: usize,
    row_group: usize,
    offset: usize,
    rows: Rows,
}

/// Decodes `units` into the first `n_out` planned columns of each file (`n` rows in total).
/// Numeric columns are filled by worker threads; dictionary strings and factors are converted
/// on the calling (R) thread; plain string columns become lazy ALTREP vectors when requested.
#[allow(clippy::too_many_arguments)]
fn decode_units(
    paths: &[String],
    plans: &[ParquetReadPlan],
    units: &[Unit],
    kinds: &[Kind],
    names: &[String],
    n: usize,
    input_rows: usize,
    n_threads: usize,
) -> Result<Robj> {
    if n > i32::MAX as usize {
        return Err(Error::Other(format!("Result has {} rows; at most {} are supported", n, i32::MAX)));
    }
    let n_out = kinds.len();
    let first = &plans[0];
    let (vectors, ptrs) = alloc_output(kinds, n);
    let na_real = f64::na();

    // Per file: the sorted root columns needed for the output.
    let out_roots: Vec<Vec<usize>> = plans
        .iter()
        .map(|plan| {
            let mut roots = plan.requested_roots[..n_out].to_vec();
            roots.sort_unstable();
            roots.dedup();
            roots
        })
        .collect();

    // Jobs are (unit, column group): columns are split into groups so that inputs with few
    // row groups still decode in parallel.
    let n_cols = out_roots[0].len();
    // Decoding cost follows the rows read, not the rows kept.
    let threads = threads_for_cells(n_threads, input_rows.saturating_mul(n_cols));
    let n_groups = threads.div_ceil(units.len().max(1)).clamp(1, n_cols.max(1));
    let groups: Vec<Vec<Vec<usize>>> = out_roots
        .iter()
        .map(|roots| {
            (0..n_groups)
                .map(|g| roots.iter().copied().enumerate().filter(|(i, _)| i % n_groups == g).map(|(_, r)| r).collect())
                .collect()
        })
        .collect();
    // Per file and group: (output column, position in that group's batch).
    let group_cols: Vec<Vec<Vec<(usize, usize)>>> = plans
        .iter()
        .zip(&groups)
        .map(|(plan, file_groups)| {
            file_groups
                .iter()
                .map(|g| {
                    plan.requested_roots[..n_out]
                        .iter()
                        .enumerate()
                        .filter_map(|(c, r)| g.binary_search(r).ok().map(|pos| (c, pos)))
                        .collect()
                })
                .collect()
        })
        .collect();
    let groups_ref = &groups;
    let jobs: Vec<(usize, usize)> = (0..units.len())
        .flat_map(|u| (0..n_groups).filter(move |&g| !groups_ref[units[u].file][g].is_empty()).map(move |g| (u, g)))
        .collect();
    let workers = threads.min(jobs.len());
    let next = AtomicUsize::new(0);
    let abort = AtomicBool::new(false);
    let first_error: Mutex<Option<String>> = Mutex::new(None);
    let mut levels: Vec<Levels> = first.fields[..n_out].iter().map(|f| Levels::from_field(f)).collect();
    let mut main_error: Option<Error> = None;
    let lazy_chunks: Mutex<Vec<(usize, usize, StringArray)>> = Mutex::new(Vec::new());

    // String batches go to this thread through a condvar queue (never std parking; see pool.rs).
    // A single worker runs inline on this thread, so its queue must never block.
    let inline = workers <= 1;
    let queue: Handoff<StringBatch> = Handoff::new(if inline { usize::MAX } else { 1 }, workers);
    let task = || {
        let _done = ProducerGuard(&queue);
        let run = || -> std::result::Result<(), String> {
            loop {
                let j = next.fetch_add(1, Ordering::Relaxed);
                if j >= jobs.len() || abort.load(Ordering::Relaxed) {
                    return Ok(());
                }
                let (u, g) = jobs[j];
                let unit = &units[u];
                let plan = &plans[unit.file];
                let mut offset = unit.offset;
                let mut position = 0usize;
                let selection = match &unit.rows {
                    Rows::Selection(sel) => Some(sel.clone()),
                    _ => None,
                };
                let reader = plan.open_row_group(&paths[unit.file], unit.row_group, &groups[unit.file][g], selection)?;
                for batch in reader {
                    let batch = batch.map_err(|e| format!("Error reading record batch: {}", e))?;
                    let batch = match &unit.rows {
                        Rows::Mask(mask) => {
                            let part = mask.slice(position, batch.num_rows());
                            position += batch.num_rows();
                            filter_record_batch(&batch, &part).map_err(|e| format!("Filter error: {}", e))?
                        }
                        _ => batch,
                    };
                    let mut strings = Vec::new();
                    for &(c, pos) in &group_cols[unit.file][g] {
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
    let mut convert = || {
        let _close = CloseGuard(&queue);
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
    };
    if inline {
        task();
        convert();
    } else {
        run_parallel(workers, &task, convert);
    }

    if let Some(e) = main_error {
        return Err(e);
    }
    if let Some(e) = first_error.into_inner().unwrap() {
        return Err(Error::Other(format!("Parquet read error: {}", e)));
    }
    finish_frame(vectors, kinds, levels, lazy_chunks.into_inner().unwrap(), names, n)
}

fn output_kinds(plan: &ParquetReadPlan, n_out: usize, lazy_strings: bool) -> Result<Vec<Kind>> {
    plan.fields[..n_out]
        .iter()
        .zip(&plan.dictionary_hinted)
        .map(|(f, &h)| column_kind(f, h, lazy_strings))
        .collect()
}

/// Reads one or more Parquet files (same columns) into a single R data.frame.
pub fn read_parquet(paths: &[String], col_filter: Option<&[String]>, n_threads: usize, lazy_strings: bool) -> Result<Robj> {
    let plans = plan_files(paths, col_filter)?;
    let (starts, n) = file_offsets(&plans);
    let n_out = plans[0].fields.len();
    let kinds = output_kinds(&plans[0], n_out, lazy_strings)?;
    let units: Vec<Unit> = plans
        .iter()
        .enumerate()
        .flat_map(|(f, plan)| {
            let start = starts[f];
            (0..plan.num_row_groups()).map(move |rg| Unit {
                file: f,
                row_group: rg,
                offset: start + plan.row_group_offsets[rg],
                rows: Rows::All,
            })
        })
        .collect();
    let names: Vec<String> = plans[0].fields.iter().map(|f| f.name().clone()).collect();
    decode_units(paths, &plans, &units, &kinds, &names, n, n, n_threads)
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

/// A row selection with at most this many runs (or one run per `ROWS_PER_SELECTION_RUN`
/// rows) is applied by skipping; more fragmented selections decode then filter.
const MAX_SELECTION_RUNS: usize = 16;
const ROWS_PER_SELECTION_RUN: usize = 16_384;

/// Keeps rows where every filter column is non-missing, not NaN and within its range.
fn filter_mask(batch: &RecordBatch, filters: &[(usize, f64, f64)]) -> std::result::Result<BooleanArray, String> {
    let n = batch.num_rows();
    let mut keep = vec![true; n];
    for &(pos, lo, hi) in filters {
        let col = batch.column(pos);
        // Dates compare as day counts, matching R's numeric value of a Date.
        let col = match col.data_type() {
            DataType::Date32 | DataType::Date64 => cast(
                &cast(col, &DataType::Date32)
                    .and_then(|d| cast(&d, &DataType::Int32))
                    .map_err(|e| format!("Cast error: {}", e))?,
                &DataType::Float64,
            ),
            _ => cast(col, &DataType::Float64),
        };
        let values = col.map_err(|e| format!("Cast error: {}", e))?;
        let values = values.as_primitive::<Float64Type>();
        keep.iter_mut().zip(values.values().iter()).for_each(|(k, &v)| *k = *k && v >= lo && v <= hi);
        if let Some(nulls) = values.nulls() {
            keep.iter_mut().zip(nulls.iter()).for_each(|(k, valid)| *k = *k && valid);
        }
    }
    Ok(BooleanArray::from(keep))
}

/// Reads only rows where each named numeric column lies within `[lo, hi]` (inclusive;
/// missing and NaN values are dropped), across one or more files.
///
/// Phase A decodes just the filter columns of each row group that survives statistics
/// pruning and turns the result into a row selection. Phase B decodes the output columns
/// with that selection, so unselected rows are skipped rather than materialised
/// (see `formal/Vetting/LateMaterialization.lean`).
pub fn read_parquet_filtered(
    paths: &[String],
    col_filter: Option<&[String]>,
    filters: &[(String, f64, f64)],
    n_threads: usize,
    lazy_strings: bool,
) -> Result<Robj> {
    // Plan the requested columns plus any filter columns that were not requested.
    let base = plan_parquet_read(&paths[0], None).map_err(err("Parquet read error"))?;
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
    if col_filter.is_none() {
        // Every file must have exactly the first file's columns.
        plan_files(paths, None)?;
    }
    let plans = plan_files(paths, Some(&decode_names))?;
    let n_out = out_names.len();
    let kinds = output_kinds(&plans[0], n_out, lazy_strings)?;

    let filter_cols: Vec<usize> = filters
        .iter()
        .map(|(name, _, _)| decode_names.iter().position(|d| d == name).unwrap())
        .collect();
    for (&c, (name, _, _)) in filter_cols.iter().zip(filters) {
        let dtype = base_type(&plans[0], c);
        if !dtype.is_numeric() && !matches!(dtype, DataType::Date32 | DataType::Date64) {
            return Err(Error::Other(format!("Filter column '{}' is {:?}, not numeric", name, dtype)));
        }
    }
    // Per file: sorted filter roots, and (batch position, lo, hi) within a filter-only batch.
    let filter_roots: Vec<Vec<usize>> = plans
        .iter()
        .map(|plan| {
            let mut roots: Vec<usize> = filter_cols.iter().map(|&c| plan.requested_roots[c]).collect();
            roots.sort_unstable();
            roots.dedup();
            roots
        })
        .collect();
    let mask_specs: Vec<Vec<(usize, f64, f64)>> = plans
        .iter()
        .zip(&filter_roots)
        .map(|(plan, roots)| {
            filter_cols
                .iter()
                .zip(filters)
                .map(|(&c, (_, lo, hi))| (roots.binary_search(&plan.requested_roots[c]).unwrap(), *lo, *hi))
                .collect()
        })
        .collect();
    let candidates: Vec<(usize, usize)> = plans
        .iter()
        .enumerate()
        .flat_map(|(f, plan)| {
            let ranges: Vec<(usize, f64, f64)> =
                filter_cols.iter().zip(filters).map(|(&c, (_, lo, hi))| (plan.requested_roots[c], *lo, *hi)).collect();
            plan.prune_row_groups(&ranges).into_iter().map(move |rg| (f, rg))
        })
        .collect();

    // Phase A: row selections from the filter columns, in parallel.
    let selections: Vec<Mutex<Option<(Rows, usize)>>> = candidates.iter().map(|_| Mutex::new(None)).collect();
    let next = AtomicUsize::new(0);
    let first_error: Mutex<Option<String>> = Mutex::new(None);
    let select = || loop {
        let j = next.fetch_add(1, Ordering::Relaxed);
        if j >= candidates.len() || first_error.lock().unwrap().is_some() {
            break;
        }
        let (f, rg) = candidates[j];
        let run = || -> std::result::Result<(Rows, usize), String> {
            let mut masks = Vec::new();
            for batch in plans[f].open_row_group(&paths[f], rg, &filter_roots[f], None)? {
                let batch = batch.map_err(|e| format!("Error reading record batch: {}", e))?;
                masks.push(filter_mask(&batch, &mask_specs[f])?);
            }
            let count = masks.iter().map(|m| m.true_count()).sum();
            let total: usize = masks.iter().map(|m| m.len()).sum();
            if count == total {
                return Ok((Rows::All, count));
            }
            // Skipping pays off only for long runs: compressed pages are decoded either way.
            let selection = RowSelection::from_filters(&masks);
            let runs = selection.iter().count();
            if runs <= MAX_SELECTION_RUNS.max(total / ROWS_PER_SELECTION_RUN) {
                Ok((Rows::Selection(selection), count))
            } else {
                let refs: Vec<&dyn Array> = masks.iter().map(|m| m as &dyn Array).collect();
                let mask = concat(&refs).map_err(|e| format!("Concat error: {}", e))?;
                Ok((Rows::Mask(mask.as_boolean().clone()), count))
            }
        };
        match run() {
            Ok(selected) => *selections[j].lock().unwrap() = Some(selected),
            Err(e) => {
                first_error.lock().unwrap().get_or_insert(e);
            }
        }
    };
    let threads = n_threads.clamp(1, candidates.len().max(1));
    if threads <= 1 {
        select();
    } else {
        run_parallel(threads, &select, || ());
    }
    if let Some(e) = first_error.into_inner().unwrap() {
        return Err(Error::Other(format!("Parquet read error: {}", e)));
    }

    // Phase B: decode the output columns of surviving row groups at their result offsets.
    let mut units = Vec::new();
    let mut n = 0usize;
    let mut input_rows = 0usize;
    for ((f, rg), selected) in candidates.into_iter().zip(selections) {
        if let Some((rows, count)) = selected.into_inner().unwrap() {
            if count > 0 {
                let offsets = &plans[f].row_group_offsets;
                input_rows += offsets[rg + 1] - offsets[rg];
                units.push(Unit { file: f, row_group: rg, offset: n, rows });
                n += count;
            }
        }
    }
    decode_units(paths, &plans, &units, &kinds, &out_names, n, input_rows, n_threads)
}
