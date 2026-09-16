//! High-performance Parquet file writer.

use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;

use crate::reader::{ColumnVector, ParquetTable};

/// Parses compression string name into Parquet `Compression`.
pub fn parse_compression(comp: &str) -> Compression {
    match comp.to_lowercase().as_str() {
        "zstd" => Compression::ZSTD(Default::default()),
        "gzip" => Compression::GZIP(Default::default()),
        "uncompressed" | "none" => Compression::UNCOMPRESSED,
        _ => Compression::SNAPPY,
    }
}

/// Converts an owned `ColumnVector` into an Arrow `ArrayRef` and its corresponding `Field`
/// with zero cloning.
pub fn column_to_arrow_array_owned(name: &str, col: ColumnVector) -> (Field, ArrayRef) {
    match col {
        ColumnVector::Boolean(vec) => {
            let field = Field::new(name, DataType::Boolean, true);
            let arr = BooleanArray::from(vec);
            (field, Arc::new(arr))
        }
        ColumnVector::Int32(vec) => {
            let field = Field::new(name, DataType::Int32, true);
            let arr = Int32Array::from(vec);
            (field, Arc::new(arr))
        }
        ColumnVector::Int64(vec) => {
            let field = Field::new(name, DataType::Int64, true);
            let arr = Int64Array::from(vec);
            (field, Arc::new(arr))
        }
        ColumnVector::Float64(vec) => {
            let field = Field::new(name, DataType::Float64, true);
            let arr = Float64Array::from(vec);
            (field, Arc::new(arr))
        }
        ColumnVector::Utf8(vec) => {
            let field = Field::new(name, DataType::Utf8, true);
            let arr = StringArray::from(vec);
            (field, Arc::new(arr))
        }
    }
}

/// Converts a borrowed `ColumnVector` into an Arrow `ArrayRef`.
pub fn column_to_arrow_array(name: &str, col: &ColumnVector) -> (Field, ArrayRef) {
    column_to_arrow_array_owned(name, col.clone())
}

/// Writes an owned `ParquetTable` to a Parquet file on disk with zero memory clones.
pub fn write_parquet_table<P: AsRef<Path>>(
    table: ParquetTable,
    path: P,
    compression: &str,
) -> Result<usize, String> {
    if table.column_names.len() != table.columns.len() {
        return Err("Column names length does not match columns length".into());
    }

    let num_rows = table.num_rows;
    let mut fields = Vec::with_capacity(table.columns.len());
    let mut arrays = Vec::with_capacity(table.columns.len());

    for (name, col) in table.column_names.into_iter().zip(table.columns.into_iter()) {
        let (field, arr) = column_to_arrow_array_owned(&name, col);
        fields.push(field);
        arrays.push(arr);
    }

    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), arrays)
        .map_err(|e| format!("Failed to create RecordBatch: {}", e))?;

    let file = File::create(&path).map_err(|e| format!("Failed to create file: {}", e))?;
    let comp = parse_compression(compression);
    let props = WriterProperties::builder().set_compression(comp).build();

    let mut writer = ArrowWriter::try_new(file, schema, Some(props))
        .map_err(|e| format!("Failed to create ArrowWriter: {}", e))?;

    writer
        .write(&batch)
        .map_err(|e| format!("Failed to write batch: {}", e))?;

    writer
        .close()
        .map_err(|e| format!("Failed to close ArrowWriter: {}", e))?;

    Ok(num_rows)
}

/// Writes a borrowed `ParquetTable` to disk.
pub fn write_parquet_file<P: AsRef<Path>>(
    table: &ParquetTable,
    path: P,
    compression: &str,
) -> Result<usize, String> {
    write_parquet_table(table.clone(), path, compression)
}
