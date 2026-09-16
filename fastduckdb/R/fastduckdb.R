#' Read Parquet File Directly into an R Data Frame
#'
#' Decodes row groups in parallel in Rust and writes numeric data straight
#' into preallocated R vectors. Only the requested columns are decoded.
#'
#' Type mapping: booleans to logical; 8/16/32-bit integers to integer;
#' 64-bit integers, unsigned 32/64-bit integers, floats and decimals to double
#' (values beyond 2^53 lose precision); dates to `Date`; timestamps to
#' `POSIXct`; strings to character; dictionary-typed columns stored with an
#' Arrow schema (e.g. written from R factors) to factor. Other types (lists,
#' structs, binary, time-of-day) raise an error.
#'
#' String columns that are not dictionary-encoded are returned as lazy
#' (ALTREP) character vectors by default: R strings are created only when
#' elements are used, and the whole column is converted on first bulk access.
#' File metadata is cached per file version; see `clear_parquet_cache()`.
#'
#' @param path Path to a Parquet file, a character vector of files, or a
#'   directory (all `.parquet` files below it, in sorted order). Multiple files
#'   must have the same columns and types (in any order) and are combined into
#'   one data.frame in the given order.
#' @param columns Optional character vector of column names to project.
#' @param n_threads Number of decoder threads; `0` uses all cores.
#' @param lazy_strings Return plain string columns as lazy character vectors.
#' @param filter Optional named list of numeric ranges, e.g.
#'   `list(score = c(50, Inf), id = c(1, 1000))`. Only rows where every named
#'   column lies within its inclusive range are returned; missing and NaN
#'   values are dropped. Row groups whose min/max statistics rule out a match
#'   are skipped without being decoded. Filter columns need not be in
#'   `columns`. Dates may be given as `Date` values.
#' @return A standard R data.frame.
#' @export
read_parquet_fast <- function(path, columns = NULL, n_threads = 0L,
                              lazy_strings = TRUE, filter = NULL) {
  paths <- expand_parquet_paths(path)
  if (!is.null(columns)) {
    columns <- as.character(columns)
  }
  ranges <- parse_filter(filter)
  read_parquet_rust(
    paths = paths,
    columns = columns,
    n_threads = as.integer(n_threads),
    lazy_strings = isTRUE(lazy_strings),
    filter_cols = ranges$cols,
    filter_lo = ranges$lo,
    filter_hi = ranges$hi
  )
}

# Expand files and directories into an ordered vector of Parquet files.
expand_parquet_paths <- function(path) {
  path <- as.character(path)
  if (length(path) == 0) {
    stop("`path` must name at least one Parquet file or directory.")
  }
  missing <- path[!file.exists(path)]
  if (length(missing) > 0) {
    stop("File does not exist: ", paste(missing, collapse = ", "))
  }
  expanded <- unlist(lapply(path, function(p) {
    if (dir.exists(p)) {
      sort(list.files(p, pattern = "\\.parquet$", full.names = TRUE, recursive = TRUE))
    } else {
      p
    }
  }))
  if (length(expanded) == 0) {
    stop("No .parquet files found in: ", paste(path, collapse = ", "))
  }
  expanded
}

# Validate a filter list and split it into column names and bounds.
parse_filter <- function(filter) {
  if (is.null(filter) || length(filter) == 0) {
    return(list(cols = character(0), lo = numeric(0), hi = numeric(0)))
  }
  if (!is.list(filter) || is.null(names(filter)) || any(!nzchar(names(filter)))) {
    stop("`filter` must be a named list of c(lower, upper) ranges.")
  }
  bounds <- lapply(filter, function(r) {
    r <- as.numeric(r)
    if (length(r) != 2 || anyNA(r) || r[1] > r[2]) {
      stop("Each `filter` entry must be c(lower, upper) with lower <= upper and no NA.")
    }
    r
  })
  list(
    cols = names(filter),
    lo = vapply(bounds, `[[`, numeric(1), 1),
    hi = vapply(bounds, `[[`, numeric(1), 2)
  )
}

#' Clear Cached Parquet Metadata
#'
#' `read_parquet_fast()` caches the footer metadata of recently read files,
#' keyed by path, size, modification time and inode. The cache is refreshed
#' automatically when a file changes; this clears it explicitly.
#'
#' @return `NULL`, invisibly.
#' @export
clear_parquet_cache <- function() {
  clear_metadata_cache_rust()
  invisible(NULL)
}

# Prepare a column for the Rust writer: UTF-8 strings and levels, POSIXlt as POSIXct.
# Lazy string columns from read_parquet_fast() are already UTF-8 and are left untouched,
# so they can be written without creating R strings.
prepare_column <- function(x) {
  if (inherits(x, "POSIXlt")) {
    x <- as.POSIXct(x)
  }
  if (is.factor(x)) {
    levels(x) <- enc2utf8(levels(x))
  } else if (is.character(x) && lazy_string_state_rust(x) != 1L) {
    x <- enc2utf8(x)
  }
  x
}

#' Write an R Data Frame to Parquet
#'
#' Numeric and integer columns are handed to the encoder without copying, and
#' columns are compressed in parallel. The file is written to a temporary path
#' and renamed into place, so a failed write never leaves a partial file.
#'
#' Supported columns: double, integer, logical, character, factor (stored as
#' a dictionary), `Date`, `POSIXct`/`POSIXlt` (microsecond timestamps with
#' their time zone; sub-microsecond digits are rounded) and `bit64::integer64`.
#'
#' @param df An R data.frame or named list of equal-length vectors.
#' @param path Destination path for the Parquet file.
#' @param compression Compression codec: "snappy" (default), "lz4", "zstd",
#'   "gzip", or "none". LZ4 is the fastest to decompress; zstd gives the
#'   smallest files.
#' @param row_group_size Rows per Parquet row group.
#' @param n_threads Number of encoder threads; `0` uses all cores.
#' @param statistics Column statistics to store: "chunk" (default; min/max per
#'   row group, which DuckDB and Arrow use to skip data), "page" (also per page,
#'   with a page index; slower to write) or "none".
#' @return The number of rows written.
#' @export
write_parquet_fast <- function(df, path, compression = "snappy",
                               row_group_size = 262144L, n_threads = 0L,
                               statistics = "chunk") {
  if (!is.data.frame(df) && !is.list(df)) {
    stop("Input must be a data.frame or named list of vectors.")
  }
  cols <- lapply(as.list(df), prepare_column)
  n_rows <- if (is.data.frame(df)) nrow(df) else if (length(cols) > 0) length(cols[[1]]) else 0
  local_tz <- Sys.timezone()
  if (is.na(local_tz) || !nzchar(local_tz)) {
    local_tz <- "UTC"
  }
  write_parquet_rust(
    df = cols,
    path = path,
    compression = compression,
    n_rows = as.numeric(n_rows),
    local_tz = local_tz,
    row_group_size = as.numeric(row_group_size),
    n_threads = as.integer(n_threads),
    statistics = as.character(statistics)
  )
}

#' Stream, Filter, and Merge Multiple Parquet Files in Rust
#'
#' Streams multiple Parquet files completely in Rust without materializing
#' intermediate tables on the R heap. Row groups are processed a window at a
#' time: each window is decoded and filtered in parallel and written in input
#' order, so memory stays bounded while all cores are used. Row groups whose
#' min/max statistics rule out a match are skipped. Columns are matched by
#' name, so files may store them in different orders, but every file must have
#' the same columns and types. Rows whose filter value is missing or NaN are
#' dropped.
#'
#' @param input_paths Character vector of paths to input Parquet files.
#' @param output_path Output Parquet file path; must not be one of the inputs.
#' @param filter_col Name of the numeric column to filter on.
#' @param min_val Minimum numeric threshold value (inclusive).
#' @param compression Compression codec (default "snappy"; also "lz4", "zstd", "gzip", "none").
#' @param max_val Maximum numeric threshold value (inclusive, default `Inf`).
#' @param n_threads Number of worker threads; `0` uses all cores.
#' @return Total count of rows written to output.
#' @export
stream_parquet_filter_fast <- function(input_paths, output_path, filter_col, min_val, compression = "snappy",
                                       max_val = Inf, n_threads = 0L) {
  valid_paths <- as.character(input_paths)
  if (length(valid_paths) == 0) {
    stop("At least one input file is required.")
  }
  missing_files <- Filter(Negate(file.exists), valid_paths)
  if (length(missing_files) > 0) {
    stop("Input file(s) not found: ", paste(missing_files, collapse = ", "))
  }
  if (length(filter_col) != 1 || is.na(filter_col)) {
    stop("`filter_col` must be a single column name.")
  }
  if (length(min_val) != 1 || is.na(as.numeric(min_val))) {
    stop("`min_val` must be a single non-missing number.")
  }
  if (length(max_val) != 1 || is.na(as.numeric(max_val)) || as.numeric(max_val) < as.numeric(min_val)) {
    stop("`max_val` must be a single number no smaller than `min_val`.")
  }
  stream_parquet_filter_rust(
    input_paths = valid_paths,
    output_path = output_path,
    filter_col = as.character(filter_col),
    min_val = as.numeric(min_val),
    max_val = as.numeric(max_val),
    compression = compression,
    n_threads = as.integer(n_threads)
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
