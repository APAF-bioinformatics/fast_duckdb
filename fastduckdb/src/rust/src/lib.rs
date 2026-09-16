use extendr_api::prelude::*;
use fast_duckdb_engine::reader::{inspect_parquet_schema, read_parquet_file, ColumnVector, ParquetTable};
use fast_duckdb_engine::stream::stream_parquet_filter;
use fast_duckdb_engine::writer::write_parquet_file;

/// Reads a Parquet file directly into an R data.frame.
///
/// @param path Path to the Parquet file.
/// @param columns Character vector of column names to select (optional).
/// @export
#[extendr]
fn read_parquet_rust(path: &str, columns: Nullable<Vec<String>>) -> Result<Robj, Error> {
    let col_filter = match &columns {
        Nullable::NotNull(cols) => Some(cols.as_slice()),
        Nullable::Null => None,
    };

    let table = read_parquet_file(path, col_filter)
        .map_err(|e| Error::Other(format!("Parquet read error: {}", e)))?;

    let num_rows = table.num_rows;
    let mut col_robjs = Vec::with_capacity(table.columns.len());

    for col in &table.columns {
        let robj = match col {
            ColumnVector::Boolean(vec) => {
                let log_vec: Vec<Rbool> = vec
                    .iter()
                    .map(|opt| match opt {
                        Some(true) => Rbool::from(true),
                        Some(false) => Rbool::from(false),
                        None => Rbool::na(),
                    })
                    .collect();
                log_vec.into_robj()
            }
            ColumnVector::Int32(vec) => {
                let int_vec: Vec<i32> = vec
                    .iter()
                    .map(|opt| match opt {
                        Some(v) => *v,
                        None => i32::na(),
                    })
                    .collect();
                int_vec.into_robj()
            }
            ColumnVector::Int64(vec) => {
                let dbl_vec: Vec<f64> = vec
                    .iter()
                    .map(|opt| match opt {
                        Some(v) => *v as f64,
                        None => f64::na(),
                    })
                    .collect();
                dbl_vec.into_robj()
            }
            ColumnVector::Float64(vec) => {
                let dbl_vec: Vec<f64> = vec
                    .iter()
                    .map(|opt| match opt {
                        Some(v) => *v,
                        None => f64::na(),
                    })
                    .collect();
                dbl_vec.into_robj()
            }
            ColumnVector::Utf8(vec) => {
                let str_vec: Vec<Rstr> = vec
                    .iter()
                    .map(|opt| match opt {
                        Some(s) => Rstr::from(s.as_str()),
                        None => Rstr::na(),
                    })
                    .collect();
                str_vec.into_robj()
            }
        };
        col_robjs.push(robj);
    }

    let list = List::from_names_and_values(&table.column_names, col_robjs)
        .map_err(|e| Error::Other(format!("Failed to build list: {:?}", e)))?;

    let mut df = list.into_robj();
    let row_names: Vec<i32> = (1..=(num_rows as i32)).collect();
    df.set_attrib("row.names", row_names)?;
    df.set_class(&["data.frame"])?;

    Ok(df)
}

/// Writes an R data.frame to a Parquet file.
///
/// @param df An R data.frame or list of vectors.
/// @param path Output file path.
/// @param compression Compression algorithm ("snappy", "zstd", "gzip", "none").
/// @export
#[extendr]
fn write_parquet_rust(df: List, path: &str, compression: &str) -> Result<usize, Error> {
    let col_names = df
        .names()
        .ok_or_else(|| Error::Other("Data frame has no column names".into()))?;

    let mut columns = Vec::with_capacity(col_names.len());
    let mut num_rows = 0usize;

    for (_, robj) in df.iter() {
        if robj.is_real() {
            let slice = robj
                .as_real_slice()
                .ok_or_else(|| Error::Other("Failed to read numeric slice".into()))?;
            num_rows = slice.len();
            let vec: Vec<Option<f64>> = slice
                .iter()
                .map(|&v| if v.is_na() { None } else { Some(v) })
                .collect();
            columns.push(ColumnVector::Float64(vec));
        } else if robj.is_integer() {
            let slice = robj
                .as_integer_slice()
                .ok_or_else(|| Error::Other("Failed to read integer slice".into()))?;
            num_rows = slice.len();
            let vec: Vec<Option<i32>> = slice
                .iter()
                .map(|&v| if v.is_na() { None } else { Some(v) })
                .collect();
            columns.push(ColumnVector::Int32(vec));
        } else if robj.is_string() {
            let strings: Strings = robj.try_into()?;
            num_rows = strings.len();
            let vec: Vec<Option<String>> = strings
                .iter()
                .map(|s| if s.is_na() { None } else { Some(s.to_string()) })
                .collect();
            columns.push(ColumnVector::Utf8(vec));
        } else if robj.is_logical() {
            let log_slice = robj
                .as_logical_slice()
                .ok_or_else(|| Error::Other("Failed to read logical slice".into()))?;
            num_rows = log_slice.len();
            let vec: Vec<Option<bool>> = log_slice
                .iter()
                .map(|&b| {
                    if b.is_na() {
                        None
                    } else {
                        Some(b.is_true())
                    }
                })
                .collect();
            columns.push(ColumnVector::Boolean(vec));
        } else {
            return Err(Error::Other(format!(
                "Unsupported column type: {:?}",
                robj.rtype()
            )));
        }
    }

    let names_vec: Vec<String> = col_names.into_iter().map(|s| s.to_string()).collect();

    let table = ParquetTable {
        column_names: names_vec,
        columns,
        num_rows,
    };

    fast_duckdb_engine::writer::write_parquet_table(table, path, compression)
        .map_err(|e| Error::Other(format!("Parquet write error: {}", e)))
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
) -> Result<usize, Error> {
    stream_parquet_filter(&input_paths, output_path, filter_col, min_val, compression)
        .map_err(|e| Error::Other(format!("Stream filter error: {}", e)))
}

/// Inspects schema of a Parquet file without materializing full data.
///
/// @param path Path to Parquet file.
/// @export
#[extendr]
fn parquet_schema_rust(path: &str) -> Result<Robj, Error> {
    let (col_names, type_names) = inspect_parquet_schema(path)
        .map_err(|e| Error::Other(format!("Schema inspect error: {}", e)))?;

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
