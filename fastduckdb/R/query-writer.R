#' Open an Experimental Owned-Query Parquet Writer
#' @param prototype Empty physical schema with scalar columns.
#' @param path Fresh output path.
#' @param metadata Named scalar Parquet metadata strings.
#' @param n_threads Eight encoder threads.
#' @return A native writer accepting owned query batches through the separate API.
#' @export
open_query_writer_fast <- function(prototype, path, metadata = list(), n_threads = 8L) {
  if (!identical(as.integer(n_threads), 8L)) stop("query writer requires eight threads")
  writer <- open_parquet_writer_fast(prototype, path, metadata, n_threads)
  attr(writer, "fastduckdb_owned_query_writer") <- TRUE
  writer
}

#' Append an Owned Query Batch Without R Column Materialization
#' @param writer An experimental owned-query writer.
#' @param batch Arrow Table returned by fetch_query_arrow_fast().
#' @param ordinal Physical integer ordinal column to generate, or empty string.
#' @param row_key Automatic string row-key column to generate, or empty string.
#' @return Existing native writer counters. Close/abort use the established APIs.
#' @export
append_query_writer_fast <- function(writer, batch, ordinal = "", row_key = "") {
  tryCatch({
    if (!isTRUE(attr(writer, "fastduckdb_owned_query_writer")) ||
        !inherits(batch, "Table") || is.null(attr(batch, "fastduckdb_query_owner")) ||
        batch$num_rows > 10000 || batch$nbytes() > 67108864)
      stop("query writer requires an owned bounded native batch")
    stream <- nanoarrow::as_nanoarrow_array_stream(batch)
    .Call(wrap__append_owned_query_rust, writer, stream, batch, ordinal, row_key)
  }, error = function(error) {
    abort_parquet_writer_fast(writer)
    stop(error)
  })
}
