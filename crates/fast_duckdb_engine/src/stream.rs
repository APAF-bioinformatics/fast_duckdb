//! Memory-efficient stream processing bypassing R heap.
//!
//! Implements deterministic RAII stream iteration across Parquet files,
//! filtering and merging records in Rust memory without R heap allocation.

use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{Array, Float64Array, RecordBatch};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;

use crate::writer::parse_compression;

/// Streams multiple Parquet files, filters rows where `filter_col >= min_val`,
/// and flushes filtered rows into `output_path`. Memory for each file is reclaimed
/// instantly at the end of each iteration via RAII, preventing heap fragmentation.
pub fn stream_parquet_filter<P: AsRef<Path>>(
    input_paths: &[String],
    output_path: P,
    filter_col: &str,
    min_val: f64,
    compression: &str,
) -> Result<usize, String> {
    if input_paths.is_empty() {
        return Ok(0);
    }

    // Read schema from first file
    let first_file = File::open(&input_paths[0])
        .map_err(|e| format!("Failed to open first input file: {}", e))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(first_file)
        .map_err(|e| format!("Failed to read schema from first file: {}", e))?;
    let schema = builder.schema().clone();

    let filter_col_idx = schema
        .fields()
        .iter()
        .position(|f| f.name() == filter_col)
        .ok_or_else(|| format!("Filter column '{}' not found in schema", filter_col))?;

    let out_file = File::create(&output_path)
        .map_err(|e| format!("Failed to create output file: {}", e))?;
    let comp = parse_compression(compression);
    let props = WriterProperties::builder().set_compression(comp).build();

    let mut writer = ArrowWriter::try_new(out_file, schema.clone(), Some(props))
        .map_err(|e| format!("Failed to create ArrowWriter: {}", e))?;

    let mut total_written_rows = 0usize;

    for input_file_path in input_paths {
        // Scope boundary: memory for this file/batch deallocates when loop iteration ends
        let file = File::open(input_file_path)
            .map_err(|e| format!("Failed to open input file '{}': {}", input_file_path, e))?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| format!("Failed to parse metadata for '{}': {}", input_file_path, e))?
            .build()
            .map_err(|e| format!("Failed to build reader: {}", e))?;

        for batch_res in reader {
            let batch = batch_res.map_err(|e| format!("Failed to read batch: {}", e))?;
            let filter_arr = batch.column(filter_col_idx);

            // Compute indices of rows satisfying predicate
            let mut keep_indices = Vec::new();
            if let Some(f64_arr) = filter_arr.as_any().downcast_ref::<Float64Array>() {
                for i in 0..f64_arr.len() {
                    if !f64_arr.is_null(i) && f64_arr.value(i) >= min_val {
                        keep_indices.push(i as u32);
                    }
                }
            } else {
                return Err(format!("Filter column '{}' is not of Float64/numeric type", filter_col));
            }

            if !keep_indices.is_empty() {
                let keep_count = keep_indices.len();
                let indices_arr = arrow_array::UInt32Array::from(keep_indices);
                let filtered_columns: Result<Vec<Arc<dyn Array>>, _> = batch
                    .columns()
                    .iter()
                    .map(|col| arrow_select::take::take(col.as_ref(), &indices_arr, None))
                    .collect();

                let filtered_batch = RecordBatch::try_new(schema.clone(), filtered_columns.map_err(|e| format!("Take error: {}", e))?)
                    .map_err(|e| format!("Filtered batch creation error: {}", e))?;

                writer
                    .write(&filtered_batch)
                    .map_err(|e| format!("Write error: {}", e))?;
                total_written_rows += keep_count;
            }
        }
    }

    writer
        .close()
        .map_err(|e| format!("Failed to finalize output parquet writer: {}", e))?;

    Ok(total_written_rows)
}
