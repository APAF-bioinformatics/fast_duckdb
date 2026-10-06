test_that("native query scopes preserve bounded primitive results and ownership", {
  skip_if(Sys.info()[["sysname"]] != "Linux" || Sys.info()[["machine"]] != "x86_64")
  skip_if_not_installed("duckdb", "1.5.5")
  scope <- open_query_fast()
  on.exit(close_query_fast(scope))
  expect_true(query_is_valid_fast(scope))
  expect_identical(query_data_fast(scope, "SELECT 1::INTEGER AS x, 'a'::VARCHAR AS s, true AS b"),
    data.frame(x = 1L, s = "a", b = TRUE))
  x <- query_data_fast(scope, "SELECT NULL::DOUBLE AS x, 'NaN'::DOUBLE AS y, 'é'::VARCHAR AS z")
  expect_true(is.na(x$x))
  expect_false(is.nan(x$x))
  expect_true(is.nan(x$y))
  expect_identical(x$z, "é")
  reference <- DBI::dbConnect(duckdb::duckdb())
  on.exit(DBI::dbDisconnect(reference, shutdown = TRUE), add = TRUE)
  reference_read <- function(sql) {
    result <- DBI::dbSendQuery(reference, sql, arrow = TRUE)
    on.exit(DBI::dbClearResult(result))
    reader <- duckdb::duckdb_fetch_record_batch(result, chunk_size = 10000L)
    on.exit(reader$.unsafe_delete(), add = TRUE, after = FALSE)
    as.data.frame(reader$read_next_batch())
  }
  for (sql in c("SELECT 9007199254740993::BIGINT AS x",
      "SELECT 1.25::DECIMAL(10,2) AS x", "SELECT DATE '2026-01-01' AS x",
      "SELECT TIMESTAMP '2026-01-01 12:34:56' AS x"))
    expect_identical(query_data_fast(scope, sql), reference_read(sql))
  expect_error(query_data_fast(scope, "SELECT [1,2] AS x"), "nested query output")
  expect_identical(nrow(query_data_fast(scope, "SELECT 1::DOUBLE AS x WHERE false")), 0L)
  expect_error(query_data_fast(scope, "SELECT range FROM range(10001)"), "collection bound")
  expect_error(query_data_fast(scope, "SELECT repeat('x', 67108865) AS x"), "64 MiB")
  expect_error(execute_query_fast(scope, "SELECT 1"), "bounded query")
  expect_error(query_data_fast(scope, "SELECT nonexistent_name"), "not found")
  expect_identical(query_data_fast(scope, "SELECT 2::INTEGER AS x")$x, 2L)
  result <- send_query_fast(scope, "SELECT range::DOUBLE AS x FROM range(100001)")
  expect_error(send_query_fast(scope, "SELECT 1"), "active result")
  total <- 0
  rows <- 0L
  sizes <- integer()
  repeat {
    part <- fetch_query_fast(result)
    expect_lte(nrow(part), 10000L)
    if (!nrow(part)) break
    sizes <- c(sizes, nrow(part))
    total <- total + sum(part$x)
    rows <- rows + nrow(part)
  }
  expect_identical(sizes, c(rep(10000L, 10L), 1L))
  expect_identical(rows, 100001L)
  expect_identical(total, 5000050000)
  clear_query_fast(result)
  clear_query_fast(result)
  expect_error(fetch_query_fast(result), "closed")
  result <- send_query_fast(scope, "SELECT range FROM range(1000000)")
  expect_gt(nrow(fetch_query_fast(result)), 0L)
  close_query_fast(scope)
  expect_false(query_is_valid_fast(scope))
  expect_error(fetch_query_fast(result), "closed")
  clear_query_fast(result)
  close_query_fast(scope)
  expect_error(send_query_fast(scope, "SELECT 1"), "closed")
})

test_that("results retain scopes and failed registration does not poison a scope", {
  skip_if(Sys.info()[["sysname"]] != "Linux" || Sys.info()[["machine"]] != "x86_64")
  skip_if_not_installed("duckdb", "1.5.5")
  scope <- open_query_fast()
  result <- send_query_fast(scope, "SELECT 42::INTEGER AS x")
  rm(scope)
  invisible(gc())
  expect_identical(fetch_query_fast(result)$x, 42L)
  clear_query_fast(result)
  rm(result)
  invisible(gc())
  scope <- open_query_fast()
  on.exit(close_query_fast(scope))
  expect_error(register_query_native_fast(scope, "fastduckdb", "missing_provider_v1"), "not provided")
  expect_identical(query_data_fast(scope, "SELECT 1::INTEGER AS x")$x, 1L)
  expect_identical(query_data_fast(scope,
    "SELECT current_setting('threads')::INTEGER AS x")$x, 8L)
  expect_false(query_data_fast(scope,
    "SELECT current_setting('allow_unsigned_extensions') AS x")$x)
})

test_that("bound parameters and Arrow bulk loading preserve lookup values", {
  skip_if(Sys.info()[["sysname"]] != "Linux" || Sys.info()[["machine"]] != "x86_64")
  skip_if_not_installed("duckdb", "1.5.5")
  scope <- open_query_fast()
  on.exit(close_query_fast(scope))
  expect_identical(query_data_fast(scope, "SELECT ?::DOUBLE AS x, ?::VARCHAR AS y",
    params = list(3.5, "a'b")), data.frame(x = 3.5, y = "a'b"))
  expect_identical(query_data_fast(scope, "SELECT $x::INTEGER AS x, $y::VARCHAR AS y",
    params = list(y = "é", x = 4L)), data.frame(x = 4L, y = "é"))
  expect_error(query_data_fast(scope, "SELECT ?::DOUBLE AS x"), "parameter count")
  execute_query_fast(scope, "CREATE TEMP TABLE lookup (x INTEGER, label VARCHAR)")
  expected <- data.frame(x = seq_len(5000), label = rep(c("a'b", "é", NA_character_, ""), 1250))
  value <- expected
  append_query_table_fast(scope, "lookup", value)
  value$label[] <- "changed after append"
  invisible(gc())
  expect_identical(query_data_fast(scope, "SELECT * FROM lookup ORDER BY x"), expected)
})
