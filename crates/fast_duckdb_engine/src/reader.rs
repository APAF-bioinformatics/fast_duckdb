//! High-performance Parquet file reader.

use std::fs::File;
use std::path::Path;

use arrow_array::{Array, BooleanArray, Float64Array, Int32Array, Int64Array, StringArray};
use arrow_schema::DataType;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

/// Strongly-typed columnar vector representation with null support.
#[derive(Debug, Clone)]
pub enum ColumnVector {
    Boolean(Vec<Option<bool>>),
    Int32(Vec<Option<i32>>),
    Int64(Vec<Option<i64>>),
    Float64(Vec<Option<f64>>),
    Utf8(Vec<Option<String>>),
}

impl ColumnVector {
    pub fn len(&self) -> usize {
        match self {
            ColumnVector::Boolean(v) => v.len(),
            ColumnVector::Int32(v) => v.len(),
            ColumnVector::Int64(v) => v.len(),
            ColumnVector::Float64(v) => v.len(),
            ColumnVector::Utf8(v) => v.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// In-memory table containing columnar vectors.
#[derive(Debug, Clone)]
pub struct ParquetTable {
    pub column_names: Vec<String>,
    pub columns: Vec<ColumnVector>,
    pub num_rows: usize,
}

/// Reads a Parquet file from disk into a strongly-typed `ParquetTable`.
/// If `columns` is specified, only the selected columns are read (projection pushdown).
pub fn read_parquet_file<P: AsRef<Path>>(
    path: P,
    columns: Option<&[String]>,
) -> Result<ParquetTable, String> {
    let file = File::open(&path).map_err(|e| format!("Failed to open parquet file: {}", e))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| format!("Failed to parse parquet metadata: {}", e))?;

    let schema = builder.schema().clone();

    // Determine projected indices
    let (projected_indices, projected_names) = if let Some(cols) = columns {
        let mut idxs = Vec::new();
        let mut names = Vec::new();
        for col_name in cols {
            if let Some((idx, field)) = schema.fields().iter().enumerate().find(|(_, f)| f.name() == col_name) {
                idxs.push(idx);
                names.push(field.name().clone());
            } else {
                return Err(format!("Column '{}' not found in parquet schema", col_name));
            }
        }
        (idxs, names)
    } else {
        let idxs: Vec<usize> = (0..schema.fields().len()).collect();
        let names: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
        (idxs, names)
    };

    let reader = builder
        .build()
        .map_err(|e| format!("Failed to build record batch reader: {}", e))?;

    let mut col_accumulators: Vec<ColumnVector> = projected_indices
        .iter()
        .map(|&idx| {
            let field = &schema.fields()[idx];
            match field.data_type() {
                DataType::Boolean => ColumnVector::Boolean(Vec::new()),
                DataType::Int8 | DataType::Int16 | DataType::Int32 => ColumnVector::Int32(Vec::new()),
                DataType::Int64 => ColumnVector::Int64(Vec::new()),
                DataType::Float32 | DataType::Float64 => ColumnVector::Float64(Vec::new()),
                _ => ColumnVector::Utf8(Vec::new()),
            }
        })
        .collect();

    let mut total_rows = 0usize;

    for batch_result in reader {
        let batch = batch_result.map_err(|e| format!("Error reading record batch: {}", e))?;
        let batch_rows = batch.num_rows();
        total_rows += batch_rows;

        for (out_idx, &src_col_idx) in projected_indices.iter().enumerate() {
            let col_array = batch.column(src_col_idx);
            match &mut col_accumulators[out_idx] {
                ColumnVector::Boolean(vec) => {
                    vec.reserve(batch_rows);
                    if let Some(arr) = col_array.as_any().downcast_ref::<BooleanArray>() {
                        if arr.null_count() == 0 {
                            vec.extend((0..batch_rows).map(|i| Some(arr.value(i))));
                        } else {
                            for i in 0..batch_rows {
                                vec.push(if arr.is_null(i) { None } else { Some(arr.value(i)) });
                            }
                        }
                    } else {
                        vec.resize(vec.len() + batch_rows, None);
                    }
                }
                ColumnVector::Int32(vec) => {
                    vec.reserve(batch_rows);
                    if let Some(arr) = col_array.as_any().downcast_ref::<Int32Array>() {
                        if arr.null_count() == 0 {
                            vec.extend(arr.values().iter().map(|&v| Some(v)));
                        } else {
                            for i in 0..batch_rows {
                                vec.push(if arr.is_null(i) { None } else { Some(arr.value(i)) });
                            }
                        }
                    } else if let Some(arr) = col_array.as_any().downcast_ref::<Int64Array>() {
                        for i in 0..batch_rows {
                            vec.push(if arr.is_null(i) { None } else { Some(arr.value(i) as i32) });
                        }
                    } else {
                        vec.resize(vec.len() + batch_rows, None);
                    }
                }
                ColumnVector::Int64(vec) => {
                    vec.reserve(batch_rows);
                    if let Some(arr) = col_array.as_any().downcast_ref::<Int64Array>() {
                        if arr.null_count() == 0 {
                            vec.extend(arr.values().iter().map(|&v| Some(v)));
                        } else {
                            for i in 0..batch_rows {
                                vec.push(if arr.is_null(i) { None } else { Some(arr.value(i)) });
                            }
                        }
                    } else if let Some(arr) = col_array.as_any().downcast_ref::<Int32Array>() {
                        for i in 0..batch_rows {
                            vec.push(if arr.is_null(i) { None } else { Some(arr.value(i) as i64) });
                        }
                    } else {
                        vec.resize(vec.len() + batch_rows, None);
                    }
                }
                ColumnVector::Float64(vec) => {
                    vec.reserve(batch_rows);
                    if let Some(arr) = col_array.as_any().downcast_ref::<Float64Array>() {
                        if arr.null_count() == 0 {
                            vec.extend(arr.values().iter().map(|&v| Some(v)));
                        } else {
                            for i in 0..batch_rows {
                                vec.push(if arr.is_null(i) { None } else { Some(arr.value(i)) });
                            }
                        }
                    } else if let Some(arr) = col_array.as_any().downcast_ref::<Int32Array>() {
                        for i in 0..batch_rows {
                            vec.push(if arr.is_null(i) { None } else { Some(arr.value(i) as f64) });
                        }
                    } else {
                        vec.resize(vec.len() + batch_rows, None);
                    }
                }
                ColumnVector::Utf8(vec) => {
                    vec.reserve(batch_rows);
                    if let Some(arr) = col_array.as_any().downcast_ref::<StringArray>() {
                        for i in 0..batch_rows {
                            vec.push(if arr.is_null(i) {
                                None
                            } else {
                                Some(arr.value(i).to_string())
                            });
                        }
                    } else {
                        for _i in 0..batch_rows {
                            vec.push(Some(format!("{:?}", col_array)));
                        }
                    }
                }
            }
        }
    }

    Ok(ParquetTable {
        column_names: projected_names,
        columns: col_accumulators,
        num_rows: total_rows,
    })
}

/// Inspects schema of a Parquet file without reading data batches.
pub fn inspect_parquet_schema<P: AsRef<Path>>(path: P) -> Result<(Vec<String>, Vec<String>), String> {
    let file = File::open(&path).map_err(|e| format!("Failed to open file: {}", e))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| format!("Failed to parse parquet metadata: {}", e))?;
    let schema = builder.schema();
    let col_names = schema.fields().iter().map(|f| f.name().clone()).collect();
    let type_names = schema.fields().iter().map(|f| format!("{:?}", f.data_type())).collect();
    Ok((col_names, type_names))
}
