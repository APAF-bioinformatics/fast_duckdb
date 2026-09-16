//! Fast DuckDB / Parquet Engine
//!
//! Native I/O engine for reading, writing, and streaming Parquet files
//! compatible with DuckDB, Apache Arrow, and R.

pub mod pool;
pub mod reader;
pub mod stream;
pub mod writer;

pub use reader::*;
pub use stream::*;
pub use writer::*;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parquet_roundtrip_all_types() {
        let temp_dir = std::env::temp_dir();
        let file_path = temp_dir.join("test_roundtrip.parquet");

        let table = ParquetTable {
            column_names: vec![
                "id".into(),
                "val_f64".into(),
                "name".into(),
                "flag".into(),
            ],
            columns: vec![
                ColumnVector::Int32(vec![Some(1), Some(2), None, Some(4)]),
                ColumnVector::Float64(vec![Some(10.5), None, Some(30.25), Some(40.0)]),
                ColumnVector::Utf8(vec![Some("alpha".into()), Some("beta".into()), None, Some("delta".into())]),
                ColumnVector::Boolean(vec![Some(true), Some(false), None, Some(true)]),
            ],
            num_rows: 4,
        };

        // Write
        let written = write_parquet_file(&table, &file_path, "snappy").expect("write failed");
        assert_eq!(written, 4);

        // Read all columns
        let read_table = read_parquet_file(&file_path, None).expect("read failed");
        assert_eq!(read_table.num_rows, 4);
        assert_eq!(read_table.column_names.len(), 4);

        // Verify projection pushdown
        let proj = read_parquet_file(&file_path, Some(&["val_f64".into(), "name".into()])).expect("proj read failed");
        assert_eq!(proj.column_names, vec!["val_f64", "name"]);
        assert_eq!(proj.num_rows, 4);

        let _ = std::fs::remove_file(file_path);
    }
}
