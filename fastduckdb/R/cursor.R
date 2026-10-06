#' Open an Experimental Persistent Parquet Reader
#' @param path One immutable local Parquet file.
#' @param columns Fixed ordered column projection, or NULL for all columns.
#' @param n_threads Eight decoder workers for this experimental contract.
#' @return An owned reader; explicitly close it on completion or cancellation.
#' @export
open_parquet_cursor_fast <- function(path, columns = NULL, n_threads = 8L) {
  if (!is.character(path) || length(path) != 1L || is.na(path) ||
      !is.null(columns) && (!is.character(columns) || !length(columns) ||
        anyNA(columns) || anyDuplicated(columns))) stop("invalid cursor file or projection")
  .Call(wrap__open_parquet_cursor_rust, normalizePath(path, mustWork = TRUE), columns,
    as.integer(n_threads))
}

#' Fetch the Next Bounded Physical Parquet Page
#' @param cursor An open persistent reader.
#' @param n Maximum rows, from one through 10,000.
#' @return A data frame in physical file order; zero rows marks exhaustion.
#' @export
fetch_parquet_cursor_fast <- function(cursor, n = 10000L) {
  if (!is.numeric(n) || length(n) != 1L || is.na(n) ||
      n < 1 || n > 10000 || n != floor(n)) stop("invalid cursor row limit")
  value <- .Call(wrap__fetch_parquet_cursor_rust, cursor, as.integer(n))
  if (as.numeric(object.size(value)) > 67108864) {
    close_parquet_cursor_fast(cursor)
    stop("cursor R batch exceeds 64 MiB")
  }
  value
}

#' Close an Experimental Persistent Reader
#' @param cursor An owned reader. Repeated close is harmless.
#' @return NULL invisibly after workers and queued batches have been released.
#' @export
close_parquet_cursor_fast <- function(cursor) {
  invisible(.Call(wrap__close_parquet_cursor_rust, cursor))
}

#' Inspect Persistent Reader Mechanism Counters
#' @param cursor An owned reader.
#' @return Delivered rows, configured workers, decoder starts and queue byte limit.
#' @export
parquet_cursor_info_fast <- function(cursor) .Call(wrap__parquet_cursor_info_rust, cursor)
