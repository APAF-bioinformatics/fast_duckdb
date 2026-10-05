#' Open a Scoped Native DuckDB Query Connection
#'
#' Owns an in-memory DuckDB connection using the installed DuckDB public C API.
#' The query engine uses eight threads, a 12 GiB engine limit and no spill.
#' Engine limits do not replace a whole-process memory guard. Unsigned extension
#' loading is disabled. Only the qualified Linux x86_64 runtime is admitted.
#' @return An owned external pointer; close with close_query_fast().
#' @export
open_query_fast <- function() {
  if (!identical(Sys.info()[["sysname"]], "Linux") ||
      !identical(Sys.info()[["machine"]], "x86_64"))
    stop("native query scopes require Linux x86_64")
  if (!requireNamespace("duckdb", quietly = TRUE) ||
      !identical(as.character(utils::packageVersion("duckdb")), "1.5.5"))
    stop("native query scopes require the qualified DuckDB 1.5.5 package")
  owner <- asNamespace("duckdb")
  engine <- normalizePath(getLoadedDLLs()[["duckdb"]][["path"]], mustWork = TRUE)
  .Call("fd_query_open", engine, owner, PACKAGE = "fastduckdb")
}

#' Close a Native Query Scope
#' @param scope A scope returned by open_query_fast().
#' @return NULL invisibly. Active results are closed first; repeated close is safe.
#' @export
close_query_fast <- function(scope) {
  invisible(.Call("fd_query_close", scope, PACKAGE = "fastduckdb"))
}

#' Test Whether a Native Query Scope Is Open
#' @param scope A native query scope.
#' @return One logical value; malformed handles raise an error.
#' @export
query_is_valid_fast <- function(scope) {
  .Call("fd_query_valid", scope, PACKAGE = "fastduckdb")
}

#' Request Interruption of a Native Query
#' @param scope A native query scope.
#' @return NULL invisibly. Caller scheduling and process cancellation remain the
#'   application's responsibility; this does not create another worker thread.
#' @export
interrupt_query_fast <- function(scope) {
  invisible(.Call("fd_query_interrupt", scope, PACKAGE = "fastduckdb"))
}

#' Start a Native Query Result
#' @param scope A native query scope, with no other active result.
#' @param sql One SQL statement. Quote data and identifiers before constructing SQL.
#' @return Owned result handle, retaining its scope. Clear it after use.
#' @export
send_query_fast <- function(scope, sql) {
  .Call("fd_query_send", scope, sql, FALSE, PACKAGE = "fastduckdb")
}

#' Fetch One Bounded Query Batch
#'
#' Returns primitive R columns. Supported types are boolean, integer, float,
#' double and UTF-8 text. Large integer types are converted only when exactly
#' representable as an R double. Temporal, nested, decimal and other unsupported
#' types fail explicitly. An R integer missing-sentinel collision also fails.
#' @param result An open result handle.
#' @return A data frame, with at most 10,000 rows and 64 MiB expanded column
#'   payload. Zero rows marks exhaustion. This is a transfer bound, not a bound
#'   on upstream aggregation, sorting or the complete process.
#' @export
fetch_query_fast <- function(result) {
  .Call("fd_query_fetch", result, PACKAGE = "fastduckdb")
}

#' Clear a Native Query Result
#' @param result A result handle.
#' @return NULL invisibly; repeated clear is safe.
#' @export
clear_query_fast <- function(result) {
  invisible(.Call("fd_query_clear", result, PACKAGE = "fastduckdb"))
}

#' Execute a Non-SELECT Statement
#' @param scope A native query scope.
#' @param sql One statement. SELECT requires send_query_fast()/fetch_query_fast().
#' @return NULL invisibly; no result table is collected into R.
#' @export
execute_query_fast <- function(scope, sql) {
  result <- .Call("fd_query_send", scope, sql, TRUE, PACKAGE = "fastduckdb")
  on.exit(clear_query_fast(result))
  invisible(NULL)
}

#' Collect a Small Query Result Under Fixed Bounds
#' @param scope A native query scope.
#' @param sql One SQL statement.
#' @param max_rows Maximum total rows, from zero through 10,000.
#' @return A data frame; refuses results exceeding the row or 64 MiB total
#'   expanded-payload bound. Use explicit batch consumption for larger results.
#' @export
query_data_fast <- function(scope, sql, max_rows = 10000L) {
  if (!is.numeric(max_rows) || length(max_rows) != 1L || is.na(max_rows) ||
      !is.finite(max_rows) || max_rows < 0 || max_rows > 10000 || max_rows != floor(max_rows))
    stop("max_rows must be an integer from zero through 10000")
  result <- send_query_fast(scope, sql)
  on.exit(clear_query_fast(result))
  pages <- list()
  rows <- 0L
  bytes <- 0
  repeat {
    page <- fetch_query_fast(result)
    if (!nrow(page)) break
    rows <- rows + nrow(page)
    bytes <- bytes + sum(vapply(page, function(column) {
      8 * (length(column) + 1) + if (is.character(column))
        sum(nchar(column, type = "bytes", allowNA = TRUE), na.rm = TRUE) else 0
    }, numeric(1)))
    if (rows > max_rows || bytes > 67108864) stop("small query exceeds its collection bound")
    pages[[length(pages) + 1L]] <- page
  }
  if (!length(pages)) return(page)
  do.call(rbind, pages)
}

#' Register a Native Scientific Function Provider
#'
#' Advanced native interface. The provider registers an R C-callable conforming
#' to fastduckdb_query_registration_v1 in the installed header. It receives the
#' public DuckDB C connection and pinned engine DLL path, and must never invoke
#' R from engine threads. This accepts native code, not an R function callback.
#' The provider namespace is retained for the connection's lifetime.
#' @param scope A native query scope without an active result.
#' @param package Installed package providing the registered native entry point.
#' @param symbol Name registered by that package with R_RegisterCCallable().
#' @return NULL invisibly after registration succeeds.
#' @export
register_query_native_fast <- function(scope, package, symbol) {
  if (!is.character(package) || length(package) != 1L || is.na(package) ||
      !nzchar(package) || !is.character(symbol) || length(symbol) != 1L ||
      is.na(symbol) || !nzchar(symbol)) stop("package and symbol must be nonmissing names")
  owner <- asNamespace(package)
  invisible(.Call("fd_query_register", scope, package, symbol, owner, PACKAGE = "fastduckdb"))
}
