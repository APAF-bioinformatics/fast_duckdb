//! Memory-efficient stream processing bypassing R heap.
//!
//! Implements deterministic RAII stream iteration across Parquet files,
//! filtering and merging records in Rust memory without R heap allocation.

use std::fs::File;
use std::path::Path;

use arrow::compute::{cast, filter_record_batch};
use arrow_array::{Array, BooleanArray, Float64Array, RecordBatch};
use arrow_schema::{DataType, Schema};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::reader::DEFAULT_BATCH_SIZE;
use crate::writer::write_parquet_atomic;

fn is_numeric(dtype: &DataType) -> bool {
    dtype.is_numeric()
}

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

/// Rows where the numeric filter value is non-null, non-NaN and `>= min_val`.
fn keep_mask(col: &dyn Array, min_val: f64) -> Result<BooleanArray, String> {
    let values = cast(col, &DataType::Float64).map_err(|e| format!("Cast error: {}", e))?;
    let values = values.as_any().downcast_ref::<Float64Array>().unwrap();
    Ok((0..values.len())
        .map(|i| Some(values.is_valid(i) && values.value(i) >= min_val))
        .collect())
}

fn same_file(a: &Path, b: &Path) -> bool {
    match (a.canonicalize(), b.canonicalize()) {
        (Ok(x), Ok(y)) => x == y,
        _ => false,
    }
}

/// Streams multiple Parquet files, filters rows where `filter_col >= min_val`,
/// and flushes filtered rows into `output_path`. Columns are matched by name, so
/// input files may store them in different orders. Memory for each batch is
/// reclaimed at the end of each iteration via RAII.
pub fn stream_parquet_filter<P: AsRef<Path>>(
    input_paths: &[String],
    output_path: P,
    filter_col: &str,
    min_val: f64,
    compression: &str,
) -> Result<usize, String> {
    let output_path = output_path.as_ref();
    if input_paths.is_empty() {
        return Err("No input files given".into());
    }
    if let Some(p) = input_paths.iter().find(|p| same_file(Path::new(p), output_path)) {
        return Err(format!("Output path must not be one of the input files: '{}'", p));
    }

    let first_file = File::open(&input_paths[0]).map_err(|e| format!("Failed to open first input file: {}", e))?;
    let schema = ParquetRecordBatchReaderBuilder::try_new(first_file)
        .map_err(|e| format!("Failed to read schema from first file: {}", e))?
        .schema()
        .clone();

    let filter_idx = schema
        .index_of(filter_col)
        .map_err(|_| format!("Filter column '{}' not found in schema", filter_col))?;
    let filter_type = schema.field(filter_idx).data_type();
    if !is_numeric(filter_type) {
        return Err(format!("Filter column '{}' is {:?}, not numeric", filter_col, filter_type));
    }

    write_parquet_atomic(output_path, schema.clone(), compression, |writer| {
        let mut total_written_rows = 0usize;
        for input_file_path in input_paths {
            // Scope boundary: memory for this file/batch deallocates when the iteration ends
            let file = File::open(input_file_path)
                .map_err(|e| format!("Failed to open input file '{}': {}", input_file_path, e))?;
            let builder = ParquetRecordBatchReaderBuilder::try_new(file)
                .map_err(|e| format!("Failed to parse metadata for '{}': {}", input_file_path, e))?;
            let order = align_columns(&schema, builder.schema(), input_file_path)?;
            let reader = builder
                .with_batch_size(DEFAULT_BATCH_SIZE)
                .build()
                .map_err(|e| format!("Failed to build reader: {}", e))?;

            for batch_res in reader {
                let batch = batch_res.map_err(|e| format!("Failed to read batch: {}", e))?;
                let mask = keep_mask(batch.column(order[filter_idx]).as_ref(), min_val)?;
                if mask.true_count() == 0 {
                    continue;
                }
                let columns = order.iter().map(|&i| batch.column(i).clone()).collect();
                let aligned = RecordBatch::try_new(schema.clone(), columns)
                    .map_err(|e| format!("Batch alignment error in '{}': {}", input_file_path, e))?;
                let filtered = filter_record_batch(&aligned, &mask).map_err(|e| format!("Filter error: {}", e))?;
                writer.write(&filtered).map_err(|e| format!("Write error: {}", e))?;
                total_written_rows += filtered.num_rows();
            }
        }
        Ok(total_written_rows)
    })
}
