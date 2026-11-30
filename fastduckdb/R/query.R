#' Resolve a registered routine in this package's optional query DLL.
#' @param name Fixed native routine name owned by the query module.
#' @return Registered native symbol information retaining the DLL identity.
#' @noRd
queryNativeSymbol <- function(name) {
  dll <- getLoadedDLLs()[["fastduckdb_query"]]
  if (is.null(dll)) stop("native query module is not loaded")
  getNativeSymbolInfo(name, PACKAGE = dll, withRegistrationInfo = TRUE)
}

#' Open a Scoped Native DuckDB Query Connection
#'
#' Owns an in-memory DuckDB connection using the installed DuckDB public C API.
#' The query engine uses eight threads, a 12 GiB engine limit and no spill.
#' Engine limits do not replace a whole-process memory guard. Unsigned extension
#' loading is disabled. Only the qualified Linux x86_64 and Windows x86-64 runtimes are admitted.
#' @return An owned external pointer; close with close_query_fast().
#' @export
open_query_fast <- function() {
  sysname <- Sys.info()[["sysname"]]
  machine <- Sys.info()[["machine"]]
  if (!((identical(sysname, "Linux") && identical(machine, "x86_64")) ||
        (identical(sysname, "Windows") && machine %in% c("x86-64", "x86_64"))))
    stop("native query scopes require Linux or Windows x86_64")
  if (!requireNamespace("duckdb", quietly = TRUE) ||
      !identical(as.character(utils::packageVersion("duckdb")), "1.5.5"))
    stop("native query scopes require the qualified DuckDB 1.5.5 package")
  if (!requireNamespace("arrow", quietly = TRUE) || !requireNamespace("nanoarrow", quietly = TRUE))
    stop("native query scopes require Arrow and nanoarrow")
  if (is.null(getLoadedDLLs()[["fastduckdb_query"]]))
    library.dynam("fastduckdb_query", "fastduckdb", lib.loc = dirname(find.package("fastduckdb")))
  owner <- list(engine = asNamespace("duckdb"), query = asNamespace("fastduckdb"))
  engine <- normalizePath(getLoadedDLLs()[["duckdb"]][["path"]], mustWork = TRUE)
  .Call(queryNativeSymbol("fd_query_open"), engine, owner)
}

#' Close a Native Query Scope
#' @param scope A scope returned by open_query_fast().
#' @return NULL invisibly. Active results are closed first; repeated close is safe.
#' @export
close_query_fast <- function(scope) {
  invisible(.Call(queryNativeSymbol("fd_query_close"), scope))
}

#' Test Whether a Native Query Scope Is Open
#' @param scope A native query scope.
#' @return One logical value; malformed handles raise an error.
#' @export
query_is_valid_fast <- function(scope) {
  .Call(queryNativeSymbol("fd_query_valid"), scope)
}

#' Request Interruption of a Native Query
#' @param scope A native query scope.
#' @return NULL invisibly. Caller scheduling and process cancellation remain the
#'   application's responsibility; this does not create another worker thread.
#' @export
interrupt_query_fast <- function(scope) {
  invisible(.Call(queryNativeSymbol("fd_query_interrupt"), scope))
}

#' Start a Native Query Result
#' @param scope A native query scope, with no other active result.
#' @param params List of scalar logical, integer, double, string or NULL bindings.
#' @param sql One SQL statement. Quote data and identifiers before constructing SQL.
#' @return Owned result handle, retaining its scope. Clear it after use.
#' @export
send_query_fast <- function(scope, sql, params = list()) {
  result <- .Call(queryNativeSymbol("fd_query_send"), scope, sql, FALSE, params)
  state <- new.env(parent = emptyenv())
  state$tail <- NULL
  state$done <- FALSE
  state$schema <- NULL
  attr(result, "fastduckdb_state") <- state
  result
}

#' Fetch One Bounded Arrow-Converted Query Batch
#'
#' Coalesces native chunks in Arrow before conversion to R, preserving the
#' established 10,000-row transfer size. Scalar types use Arrow's conversion
#' rules, including 64-bit integers and temporal types. Nested output requires
#' a separately qualified memory contract and is rejected.
#' @param result An open result handle.
#' @return A data frame of 10,000 rows except the final partial batch; zero rows
#'   marks exhaustion. Expanded payload and resulting R objects are limited to
#'   64 MiB. Upstream engine allocations still need a whole-process guard.
#' @export
fetch_query_fast <- function(result) {
  data <- as.data.frame(fetchQueryArrowBatch(result, FALSE))
  if (as.numeric(object.size(data)) > 67108864) {
    clear_query_fast(result)
    stop("query R batch exceeds 64 MiB")
  }
  data
}

#' Fetch an Experimental Owned Native Query Batch
#' @param result An active query result, consumed exclusively through this API.
#' @param n Maximum rows in one native batch, from one through 10,000.
#' @return An Arrow Table of at most 10,000 rows / 64 MiB expanded bytes.
#'   Buffers remain valid after the query closes; subsequent fetches then fail.
#' @export
fetch_query_arrow_fast <- function(result, n = 10000L) fetchQueryArrowBatch(result, TRUE, n)

#' Coalesce query chunks while retaining native buffer owners.
#' @param result Active result handle.
#' @param owned Whether exported arrays retain the engine independently.
#' @param n Maximum batch rows.
#' @return Bounded Arrow table; no assay-column conversion to R.
#' @noRd
fetchQueryArrowBatch <- function(result, owned, n = 10000L) {
  if (!is.numeric(n) || length(n) != 1L || is.na(n) || n < 1 || n > 10000 || n != floor(n))
    stop("invalid query batch row limit")
  .Call(queryNativeSymbol("fd_query_done"), result)
  state <- attr(result, "fastduckdb_state")
  if (is.null(state)) stop("invalid native query result state")
  if (!is.null(state$owned) && !identical(state$owned, owned)) stop("cannot mix query fetch modes")
  state$owned <- owned
  if (state$done && is.null(state$tail))
    return(arrow::Table$create(schema = state$schema))
  pieces <- list()
  rows <- 0L
  bytes <- 0
  repeat {
    batch <- state$tail
    state$tail <- NULL
    if (is.null(batch)) {
      array <- nanoarrow::nanoarrow_allocate_array()
      schema <- nanoarrow::nanoarrow_allocate_schema()
      estimate <- .Call(queryNativeSymbol(if (owned) "fd_query_fetch_owned" else "fd_query_fetch"), result, array, schema)
      batch <- arrow::RecordBatch$import_from_c(array, schema)
      attr(batch, "fastduckdb_expanded_bytes") <- estimate
      state$schema <- batch$schema
    }
    if (!batch$num_rows) { state$done <- TRUE; break }
    estimate <- attr(batch, "fastduckdb_expanded_bytes")
    take <- min(batch$num_rows, n - rows)
    if (take < batch$num_rows) {
      state$tail <- batch$Slice(take, batch$num_rows - take)
      attr(state$tail, "fastduckdb_expanded_bytes") <- estimate
    }
    pieces[[length(pieces) + 1L]] <- batch$Slice(0L, take)
    rows <- rows + take
    bytes <- bytes + estimate
    if (bytes > 67108864) { clear_query_fast(result); stop("expanded query batch exceeds 64 MiB") }
    if (rows == n) break
  }
  table <- if (!length(pieces)) arrow::Table$create(schema = state$schema) else
    do.call(arrow::Table$create, pieces)
  if (owned) {
    attr(table, "fastduckdb_query_owner") <- result
    attr(table, "fastduckdb_expanded_bytes") <- bytes
  }
  table
}

#' Clear a Native Query Result
#' @param result A result handle.
#' @return NULL invisibly; repeated clear is safe.
#' @export
clear_query_fast <- function(result) {
  state <- attr(result, "fastduckdb_state")
  if (!is.null(state)) { state$tail <- NULL; state$schema <- NULL }
  invisible(.Call(queryNativeSymbol("fd_query_clear"), result))
}

#' Execute a Non-SELECT Statement
#' @param scope A native query scope.
#' @param params List of supported scalar parameter bindings.
#' @param sql One statement. SELECT requires send_query_fast()/fetch_query_fast().
#' @return NULL invisibly; no result table is collected into R.
#' @export
execute_query_fast <- function(scope, sql, params = list()) {
  result <- .Call(queryNativeSymbol("fd_query_send"), scope, sql, TRUE, params)
  on.exit(clear_query_fast(result))
  invisible(NULL)
}

#' Collect a Small Query Result Under Fixed Bounds
#' @param scope A native query scope.
#' @param params List of scalar logical, integer, double, string or NULL bindings.
#' @param sql One SQL statement.
#' @param max_rows Maximum total rows, from zero through 10,000.
#' @return A data frame; refuses results exceeding the row or 64 MiB total
#'   expanded-payload bound. Use explicit batch consumption for larger results.
#' @export
query_data_fast <- function(scope, sql, max_rows = 10000L, params = list()) {
  if (!is.numeric(max_rows) || length(max_rows) != 1L || is.na(max_rows) ||
      !is.finite(max_rows) || max_rows < 0 || max_rows > 10000 || max_rows != floor(max_rows))
    stop("max_rows must be an integer from zero through 10000")
  result <- send_query_fast(scope, sql, params)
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
  invisible(.Call(queryNativeSymbol("fd_query_register"), scope, package, symbol, owner))
}

#' Bulk Append a Bounded Lookup Through Arrow
#' @param scope Native query scope without an active result.
#' @param name Name of an existing temporary table.
#' @param value A data frame with at most 10,000 rows and 64 MiB expanded payload.
#' @return NULL invisibly. One native appender owns all input batches.
#' @export
append_query_table_fast <- function(scope, name, value) {
  if (!is.data.frame(value) || nrow(value) > 10000L) stop("invalid bounded lookup")
  validate_incremental_columns(value)
  if (!nrow(value)) return(invisible(NULL))
  table <- arrow::Table$create(value)
  arrays <- list()
  schemas <- list()
  for (offset in seq.int(0L, nrow(value) - 1L, by = 2048L)) {
    batch <- arrow::as_record_batch(table$Slice(offset, min(2048L, nrow(value) - offset)))
    array <- nanoarrow::nanoarrow_allocate_array()
    schema <- nanoarrow::nanoarrow_allocate_schema()
    batch$export_to_c(array, schema)
    arrays[[length(arrays) + 1L]] <- array
    schemas[[length(schemas) + 1L]] <- schema
  }
  if (!length(arrays)) return(invisible(NULL))
  invisible(.Call(queryNativeSymbol("fd_query_append"), scope, name, arrays, schemas[[1L]]))
}
