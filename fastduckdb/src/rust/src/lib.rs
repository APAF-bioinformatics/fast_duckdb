mod lazy_strings;
mod read;
mod write;
mod incremental;

use extendr_api::prelude::*;
use extendr_ffi as ffi;
use fast_duckdb_engine::reader::{clear_metadata_cache, inspect_parquet_schema};
use fast_duckdb_engine::stream::stream_parquet_filter_range;
use fast_duckdb_engine::writer::{parse_statistics, ParallelWriteOptions};

pub(crate) type Result<T> = std::result::Result<T, Error>;

fn resolve_threads(requested: i32) -> usize {
    if requested > 0 {
        requested as usize
    } else {
        std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1)
    }
}

pub(crate) fn err<E: std::fmt::Display>(prefix: &str) -> impl Fn(E) -> Error + '_ {
    move |e| Error::Other(format!("{}: {}", prefix, e))
}

pub(crate) fn alloc_vector(sexptype: ffi::SEXPTYPE, len: usize) -> Robj {
    unsafe { Robj::from_sexp(ffi::Rf_allocVector(sexptype, len as ffi::R_xlen_t)) }
}

/// Creates (or finds in R's global cache) a UTF-8 CHARSXP. Main thread only.
pub(crate) fn mk_char(s: &str) -> ffi::SEXP {
    unsafe { ffi::Rf_mkCharLenCE(s.as_ptr().cast(), s.len() as i32, ffi::cetype_t::CE_UTF8) }
}

/// Reads a Parquet file directly into an R data.frame.
///
/// @param paths Paths to one or more Parquet files with the same columns.
/// @param columns Character vector of column names to select (optional).
/// @param n_threads Decoder threads (0 = all cores).
/// @param lazy_strings Return plain string columns as lazy ALTREP vectors.
/// @param filter_cols Names of numeric columns to filter on (may be empty).
/// @param filter_lo Inclusive lower bounds, one per filter column.
/// @param filter_hi Inclusive upper bounds, one per filter column.
/// @keywords internal
/// @export
#[extendr]
fn read_parquet_rust(
    paths: Vec<String>,
    columns: Nullable<Vec<String>>,
    n_threads: i32,
    lazy_strings: bool,
    filter_cols: Vec<String>,
    filter_lo: Vec<f64>,
    filter_hi: Vec<f64>,
) -> Result<Robj> {
    let col_filter = match &columns {
        Nullable::NotNull(cols) => Some(cols.as_slice()),
        Nullable::Null => None,
    };
    let threads = resolve_threads(n_threads);
    if paths.is_empty() {
        return Err(Error::Other("At least one Parquet file is required".into()));
    }
    if filter_cols.is_empty() {
        return read::read_parquet(&paths, col_filter, threads, lazy_strings);
    }
    let filters: Vec<(String, f64, f64)> = filter_cols
        .into_iter()
        .zip(filter_lo)
        .zip(filter_hi)
        .map(|((c, lo), hi)| (c, lo, hi))
        .collect();
    read::read_parquet_filtered(&paths, col_filter, &filters, threads, lazy_strings)
}

/// Writes an R data.frame to a Parquet file.
///
/// @param df An R data.frame or list of vectors.
/// @param path Output file path.
/// @param compression Compression algorithm ("snappy", "lz4", "zstd", "gzip", "none").
/// @param n_rows Number of rows in `df`.
/// @param local_tz Time zone recorded for POSIXct columns without a `tzone` attribute.
/// @param row_group_size Rows per Parquet row group.
/// @param n_threads Encoder threads (0 = all cores).
/// @param statistics Statistics level ("chunk", "page", "none").
/// @keywords internal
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
    statistics: &str,
) -> Result<f64> {
    let opts = ParallelWriteOptions {
        row_group_size: row_group_size as usize,
        n_threads: resolve_threads(n_threads),
        no_dictionary: Vec::new(),
        statistics: parse_statistics(statistics).map_err(Error::Other)?,
    };
    write::write_columns(&df, path, compression, n_rows as usize, local_tz, opts).map(|n| n as f64)
}

/// Reports whether `x` is a lazy string vector: 0 = no, 1 = lazy, 2 = lazy but materialised.
/// @keywords internal
/// @export
#[extendr]
fn lazy_string_state_rust(x: Robj) -> i32 {
    lazy_strings::lazy_state(&x)
}

/// Clears the cache of Parquet file metadata.
/// @keywords internal
/// @export
#[extendr]
fn clear_metadata_cache_rust() {
    clear_metadata_cache();
}

/// Streams multiple Parquet files, filters rows where `filter_col >= min_val`,
/// and writes the merged result to `output_path` with deterministic RAII deallocation.
///
/// @param input_paths Character vector of input file paths.
/// @param output_path Path to the merged output Parquet file.
/// @param filter_col Name of the numeric column to filter on.
/// @param min_val Minimum threshold value (inclusive).
/// @param max_val Maximum threshold value (inclusive).
/// @param compression Compression algorithm.
/// @param n_threads Worker threads (0 = all cores).
/// @keywords internal
/// @export
#[extendr]
fn stream_parquet_filter_rust(
    input_paths: Vec<String>,
    output_path: &str,
    filter_col: &str,
    min_val: f64,
    max_val: f64,
    compression: &str,
    n_threads: i32,
) -> Result<f64> {
    let opts = ParallelWriteOptions { n_threads: resolve_threads(n_threads), ..Default::default() };
    stream_parquet_filter_range(&input_paths, output_path, filter_col, min_val, max_val, compression, &opts)
        .map(|n| n as f64)
        .map_err(err("Stream filter error"))
}

/// Inspects schema of a Parquet file without materializing full data.
///
/// @param path Path to Parquet file.
/// @keywords internal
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
    fn clear_metadata_cache_rust;
    fn lazy_string_state_rust;
    use incremental;
}

// Register C entrypoints directly: R long jumps must not cross Rust stack frames.
#[no_mangle]
pub unsafe extern "C" fn fastduckdb_register_query_methods(info: *mut ffi::DllInfo) {
    use extendr_api::metadata::{Arg, Func};
    let mut metadata = get_fastduckdb_metadata();
    extern "C" { fn fd_query_open(arg0: ffi::SEXP, arg1: ffi::SEXP) -> ffi::SEXP; }
    metadata.functions.push(Func { doc: "", rust_name: "fd_query_open", mod_name: "fastduckdb", r_name: "fd_query_open", c_name: "fd_query_open",
        args: (0..2).map(|_| Arg { name: "arg", arg_type: "SEXP", default: None }).collect(),
        return_type: "SEXP", func_ptr: fd_query_open as *const u8, hidden: true, invisible: None });
    extern "C" { fn fd_query_close(arg0: ffi::SEXP) -> ffi::SEXP; }
    metadata.functions.push(Func { doc: "", rust_name: "fd_query_close", mod_name: "fastduckdb", r_name: "fd_query_close", c_name: "fd_query_close",
        args: (0..1).map(|_| Arg { name: "arg", arg_type: "SEXP", default: None }).collect(),
        return_type: "SEXP", func_ptr: fd_query_close as *const u8, hidden: true, invisible: None });
    extern "C" { fn fd_query_valid(arg0: ffi::SEXP) -> ffi::SEXP; }
    metadata.functions.push(Func { doc: "", rust_name: "fd_query_valid", mod_name: "fastduckdb", r_name: "fd_query_valid", c_name: "fd_query_valid",
        args: (0..1).map(|_| Arg { name: "arg", arg_type: "SEXP", default: None }).collect(),
        return_type: "SEXP", func_ptr: fd_query_valid as *const u8, hidden: true, invisible: None });
    extern "C" { fn fd_query_interrupt(arg0: ffi::SEXP) -> ffi::SEXP; }
    metadata.functions.push(Func { doc: "", rust_name: "fd_query_interrupt", mod_name: "fastduckdb", r_name: "fd_query_interrupt", c_name: "fd_query_interrupt",
        args: (0..1).map(|_| Arg { name: "arg", arg_type: "SEXP", default: None }).collect(),
        return_type: "SEXP", func_ptr: fd_query_interrupt as *const u8, hidden: true, invisible: None });
    extern "C" { fn fd_query_send(arg0: ffi::SEXP, arg1: ffi::SEXP, arg2: ffi::SEXP) -> ffi::SEXP; }
    metadata.functions.push(Func { doc: "", rust_name: "fd_query_send", mod_name: "fastduckdb", r_name: "fd_query_send", c_name: "fd_query_send",
        args: (0..3).map(|_| Arg { name: "arg", arg_type: "SEXP", default: None }).collect(),
        return_type: "SEXP", func_ptr: fd_query_send as *const u8, hidden: true, invisible: None });
    extern "C" { fn fd_query_clear(arg0: ffi::SEXP) -> ffi::SEXP; }
    metadata.functions.push(Func { doc: "", rust_name: "fd_query_clear", mod_name: "fastduckdb", r_name: "fd_query_clear", c_name: "fd_query_clear",
        args: (0..1).map(|_| Arg { name: "arg", arg_type: "SEXP", default: None }).collect(),
        return_type: "SEXP", func_ptr: fd_query_clear as *const u8, hidden: true, invisible: None });
    extern "C" { fn fd_query_done(arg0: ffi::SEXP) -> ffi::SEXP; }
    metadata.functions.push(Func { doc: "", rust_name: "fd_query_done", mod_name: "fastduckdb", r_name: "fd_query_done", c_name: "fd_query_done",
        args: (0..1).map(|_| Arg { name: "arg", arg_type: "SEXP", default: None }).collect(),
        return_type: "SEXP", func_ptr: fd_query_done as *const u8, hidden: true, invisible: None });
    extern "C" { fn fd_query_fetch(arg0: ffi::SEXP) -> ffi::SEXP; }
    metadata.functions.push(Func { doc: "", rust_name: "fd_query_fetch", mod_name: "fastduckdb", r_name: "fd_query_fetch", c_name: "fd_query_fetch",
        args: (0..1).map(|_| Arg { name: "arg", arg_type: "SEXP", default: None }).collect(),
        return_type: "SEXP", func_ptr: fd_query_fetch as *const u8, hidden: true, invisible: None });
    extern "C" { fn fd_query_register(arg0: ffi::SEXP, arg1: ffi::SEXP, arg2: ffi::SEXP, arg3: ffi::SEXP) -> ffi::SEXP; }
    metadata.functions.push(Func { doc: "", rust_name: "fd_query_register", mod_name: "fastduckdb", r_name: "fd_query_register", c_name: "fd_query_register",
        args: (0..4).map(|_| Arg { name: "arg", arg_type: "SEXP", default: None }).collect(),
        return_type: "SEXP", func_ptr: fd_query_register as *const u8, hidden: true, invisible: None });
    extendr_api::register_call_methods(info, metadata);
}
