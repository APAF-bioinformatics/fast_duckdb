#' Read Parquet File Directly into an R Data Frame
#'
#' Bypasses R garbage collection and ephemeral SEXP allocations by reading
#' columns in Rust and transferring directly into an R data.frame.
#'
#' @param path Path to the Parquet file.
#' @param columns Optional character vector of column names to project.
#' @return A standard R data.frame.
#' @export
read_parquet_fast <- function(path, columns = NULL) {
  if (!file.exists(path)) {
    stop("File does not exist: ", path)
  }
  if (!is.null(columns)) {
    columns <- as.character(columns)
  }
  read_parquet_rust(path = path, columns = columns)
}

#' Write an R Data Frame to Parquet
#'
#' Rapidly writes an R data.frame to disk as a Parquet file using columnar
#' memory layout with zero heap fragmentation.
#'
#' @param df An R data.frame or list of vectors.
#' @param path Destination path for the Parquet file.
#' @param compression Compression codec: "snappy" (default), "zstd", "gzip", or "none".
#' @return The number of rows written.
#' @export
write_parquet_fast <- function(df, path, compression = "snappy") {
  if (!is.data.frame(df) && !is.list(df)) {
    stop("Input must be a data.frame or named list of vectors.")
  }
  write_parquet_rust(df = as.list(df), path = path, compression = compression)
}

#' Stream, Filter, and Merge Multiple Parquet Files in Rust
#'
#' Streams multiple Parquet files completely in Rust without materializing
#' intermediate tables on the R heap. Memory for each batch/file is reclaimed
#' immediately via RAII, ensuring flatline memory footprint throughout iteration.
#'
#' @param input_paths Character vector of paths to input Parquet files.
#' @param output_path Output Parquet file path.
#' @param filter_col Name of the numeric column to filter on.
#' @param min_val Minimum numeric threshold value (inclusive).
#' @param compression Compression codec (default "snappy").
#' @return Total count of rows written to output.
#' @export
stream_parquet_filter_fast <- function(input_paths, output_path, filter_col, min_val, compression = "snappy") {
  valid_paths <- as.character(input_paths)
  missing_files <- Filter(Negate(file.exists), valid_paths)
  if (length(missing_files) > 0) {
    stop("Input file(s) not found: ", paste(missing_files, collapse = ", "))
  }
  stream_parquet_filter_rust(
    input_paths = valid_paths,
    output_path = output_path,
    filter_col = as.character(filter_col),
    min_val = as.numeric(min_val),
    compression = compression
  )
}

#' Inspect Parquet File Schema
#'
#' Inspects column metadata and Arrow data types without loading data batches.
#'
#' @param path Path to the Parquet file.
#' @return A list containing column names, data types, and column count.
#' @export
parquet_schema_fast <- function(path) {
  if (!file.exists(path)) {
    stop("File does not exist: ", path)
  }
  parquet_schema_rust(path = path)
}
