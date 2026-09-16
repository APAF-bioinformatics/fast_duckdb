//! Multi-file stream filter with bounded memory.
//!
//! Row groups from all inputs are processed in order, a window of `n_threads` at a time:
//! each row group in the window is decoded and filtered on the worker pool, surviving rows
//! are cut into output row groups, and their columns are encoded in parallel. At most one
//! window of decoded data plus one partial output row group is held at once
//! (see `formal/Vetting/WindowedStream.lean`).

use std::fs::File;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use arrow::compute::{cast, concat, filter_record_batch};
use arrow_array::cast::AsArray;
use arrow_array::types::Float64Type;
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch};
use arrow_schema::{DataType, Schema, SchemaRef};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder};

use crate::pool::run_parallel;
use crate::reader::{decode_batch_rows, prune_row_groups, DEFAULT_BATCH_SIZE};
use crate::writer::{parse_compression, ParallelParquetWriter, ParallelWriteOptions};

/// For each column of `target`, the index of the same-named column in `file_schema`.
/// Fails if the file has a different set of columns or different column types.
fn align_columns(target: &Schema, file_schema: &Schema, path: &str) -> Result<Vec<usize>, String> {
    if target.fields().len() != file_schema.fields().len() {
        return Err(format!(
            "Schema mismatch in '{}': expected {} columns, found {}",
            path,
            target.fields().len(),
            file_schema.fields().len()
        ));
    }
    target
        .fields()
        .iter()
        .map(|f| {
            let idx = file_schema
                .index_of(f.name())
                .map_err(|_| format!("Schema mismatch in '{}': column '{}' is missing", path, f.name()))?;
            let found = file_schema.field(idx).data_type();
            if found != f.data_type() {
                return Err(format!(
                    "Schema mismatch in '{}': column '{}' is {:?}, expected {:?}",
                    path,
                    f.name(),
                    found,
                    f.data_type()
                ));
            }
            Ok(idx)
        })
        .collect()
}

/// Rows where the numeric filter value is non-null, non-NaN and within `[lo, hi]`.
fn keep_mask(col: &dyn Array, lo: f64, hi: f64) -> Result<BooleanArray, String> {
    let values = cast(col, &DataType::Float64).map_err(|e| format!("Cast error: {}", e))?;
    let values = values.as_primitive::<Float64Type>();
    let mut keep: Vec<bool> = values.values().iter().map(|&v| v >= lo && v <= hi).collect();
    if let Some(nulls) = values.nulls() {
        keep.iter_mut().zip(nulls.iter()).for_each(|(k, valid)| *k = *k && valid);
    }
    Ok(BooleanArray::from(keep))
}

fn same_file(a: &Path, b: &Path) -> bool {
    match (a.canonicalize(), b.canonicalize()) {
        (Ok(x), Ok(y)) => x == y,
        _ => false,
    }
}

/// Streams multiple Parquet files, keeps rows where `filter_col >= min_val`, and writes
/// them to `output_path`.
pub fn stream_parquet_filter<P: AsRef<Path>>(
    input_paths: &[String],
    output_path: P,
    filter_col: &str,
    min_val: f64,
    compression: &str,
) -> Result<usize, String> {
    stream_parquet_filter_range(
        input_paths,
        output_path,
        filter_col,
        min_val,
        f64::INFINITY,
        compression,
        &ParallelWriteOptions::default(),
    )
}

struct InputFile<'a> {
    path: &'a str,
    metadata: ArrowReaderMetadata,
    /// Output column i is read from file column order[i].
    order: Vec<usize>,
}

/// Streams multiple Parquet files, keeps rows where `lo <= filter_col <= hi` (missing and
/// NaN values are dropped), and writes them to `output_path` in input order. Columns are
/// matched by name, so inputs may store them in different orders.
pub fn stream_parquet_filter_range<P: AsRef<Path>>(
    input_paths: &[String],
    output_path: P,
    filter_col: &str,
    lo: f64,
    hi: f64,
    compression: &str,
    opts: &ParallelWriteOptions,
) -> Result<usize, String> {
    let output_path = output_path.as_ref();
    if input_paths.is_empty() {
        return Err("No input files given".into());
    }
    if let Some(p) = input_paths.iter().find(|p| same_file(Path::new(p), output_path)) {
        return Err(format!("Output path must not be one of the input files: '{}'", p));
    }
    parse_compression(compression)?;

    let inputs: Vec<InputFile> = input_paths
        .iter()
        .map(|p| {
            let file = File::open(p).map_err(|e| format!("Failed to open input file '{}': {}", p, e))?;
            let metadata = ArrowReaderMetadata::load(&file, ArrowReaderOptions::new())
                .map_err(|e| format!("Failed to parse metadata for '{}': {}", p, e))?;
            Ok(InputFile { path: p.as_str(), metadata, order: Vec::new() })
        })
        .collect::<Result<_, String>>()?;
    let schema: SchemaRef = inputs[0].metadata.schema().clone();
    let filter_idx = schema
        .index_of(filter_col)
        .map_err(|_| format!("Filter column '{}' not found in schema", filter_col))?;
    let filter_type = schema.field(filter_idx).data_type();
    if !filter_type.is_numeric() {
        return Err(format!("Filter column '{}' is {:?}, not numeric", filter_col, filter_type));
    }
    let inputs: Vec<InputFile> = inputs
        .into_iter()
        .map(|mut input| {
            input.order = align_columns(&schema, input.metadata.schema(), input.path)?;
            Ok(input)
        })
        .collect::<Result<_, String>>()?;

    // Row groups to read, in input order, after statistics pruning.
    let jobs: Vec<(usize, usize)> = inputs
        .iter()
        .enumerate()
        .flat_map(|(f, input)| {
            let root = input.order[filter_idx];
            prune_row_groups(input.metadata.metadata(), input.metadata.schema(), &[(root, lo, hi)])
                .into_iter()
                .map(move |rg| (f, rg))
        })
        .collect();

    let rg_size = opts.row_group_size.max(1);
    let threads = opts.n_threads.max(1);
    let mut writer = ParallelParquetWriter::create(output_path, schema.clone(), compression, opts)?;
    let mut pending: Vec<RecordBatch> = Vec::new();
    let mut pending_rows = 0usize;

    for window in jobs.chunks(threads) {
        // Decode and filter this window's row groups in parallel.
        let filtered: Vec<Mutex<Vec<RecordBatch>>> = window.iter().map(|_| Mutex::new(Vec::new())).collect();
        let next = AtomicUsize::new(0);
        let failure: Mutex<Option<String>> = Mutex::new(None);
        let task = || loop {
            let j = next.fetch_add(1, Ordering::Relaxed);
            if j >= window.len() || failure.lock().unwrap().is_some() {
                break;
            }
            let (f, rg) = window[j];
            let input = &inputs[f];
            let run = || -> Result<Vec<RecordBatch>, String> {
                let file = File::open(input.path).map_err(|e| format!("Failed to open input file '{}': {}", input.path, e))?;
                let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(file, input.metadata.clone())
                    .with_row_groups(vec![rg])
                    .with_batch_size(decode_batch_rows(DEFAULT_BATCH_SIZE, schema.fields().len()))
                    .build()
                    .map_err(|e| format!("Failed to build reader: {}", e))?;
                let mut out = Vec::new();
                for batch in reader {
                    let batch = batch.map_err(|e| format!("Failed to read batch: {}", e))?;
                    let mask = keep_mask(batch.column(input.order[filter_idx]).as_ref(), lo, hi)?;
                    if mask.true_count() == 0 {
                        continue;
                    }
                    let columns = input.order.iter().map(|&i| batch.column(i).clone()).collect();
                    let aligned = RecordBatch::try_new(schema.clone(), columns)
                        .map_err(|e| format!("Batch alignment error in '{}': {}", input.path, e))?;
                    out.push(filter_record_batch(&aligned, &mask).map_err(|e| format!("Filter error: {}", e))?);
                }
                Ok(out)
            };
            match run() {
                Ok(batches) => *filtered[j].lock().unwrap() = batches,
                Err(e) => {
                    failure.lock().unwrap().get_or_insert(e);
                }
            }
        };
        run_parallel(threads.min(window.len()), &task, || ());
        if let Some(e) = failure.into_inner().unwrap() {
            return Err(e);
        }
        pending.extend(filtered.into_iter().flat_map(|m| m.into_inner().unwrap()));
        pending_rows = pending.iter().map(|b| b.num_rows()).sum();

        // Emit every full output row group; carry the remainder into the next window.
        if pending_rows >= rg_size {
            let full = pending_rows / rg_size;
            let rows = vec![rg_size; full];
            writer.write_row_groups(&rows, threads, &|i, c, offset, len| {
                batch_rows(&pending, c, i * rg_size + offset, len)
            })?;
            pending = slice_batches(&pending, full * rg_size, pending_rows - full * rg_size);
            pending_rows -= full * rg_size;
        }
    }
    if pending_rows > 0 {
        writer.write_row_groups(&[pending_rows], threads, &|_, c, offset, len| batch_rows(&pending, c, offset, len))?;
    }
    writer.finish()
}

/// Rows `start..start + len` of column `c` across consecutive batches, without copying
/// when a single batch covers the range.
fn batch_rows(batches: &[RecordBatch], c: usize, start: usize, len: usize) -> Result<ArrayRef, String> {
    let pieces: Vec<ArrayRef> = slice_batches(batches, start, len).iter().map(|b| b.column(c).clone()).collect();
    match pieces.len() {
        1 => Ok(pieces[0].clone()),
        _ => {
            let refs: Vec<&dyn Array> = pieces.iter().map(|p| p.as_ref()).collect();
            concat(&refs).map_err(|e| format!("Concat error: {}", e))
        }
    }
}

/// Zero-copy slices of `batches` covering rows `start..start + len`.
fn slice_batches(batches: &[RecordBatch], start: usize, len: usize) -> Vec<RecordBatch> {
    let end = start + len;
    let mut offset = 0usize;
    let mut out = Vec::new();
    for batch in batches {
        let (lo, hi) = (start.max(offset), end.min(offset + batch.num_rows()));
        if lo < hi {
            out.push(batch.slice(lo - offset, hi - lo));
        }
        offset += batch.num_rows();
    }
    out
}
