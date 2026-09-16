library(testthat)
library(fastduckdb)

test_that("Factor, Date, and POSIXct columns round-trip with their classes", {
  tmp_file <- tempfile(fileext = ".parquet")
  on.exit(unlink(tmp_file), add = TRUE)

  df <- data.frame(
    fct = factor(c("b", "a", NA, "b"), levels = c("unused", "b", "a")),
    d = as.Date("2024-01-01") + c(0, 1, NA, 3),
    t = as.POSIXct("2024-01-01 12:34:56.5", tz = "Australia/Sydney") + c(0, 1, NA, 3)
  )
  write_parquet_fast(df, tmp_file)
  back <- read_parquet_fast(tmp_file)

  expect_identical(back$fct, df$fct)
  expect_s3_class(back$d, "Date")
  expect_equal(back$d, df$d)
  expect_s3_class(back$t, "POSIXct")
  expect_equal(attr(back$t, "tzone"), "Australia/Sydney")
  expect_equal(as.numeric(back$t), as.numeric(df$t))
})

test_that("DuckDB-written narrow, float, date, decimal, and timestamp types are read correctly", {
  skip_if_not_installed("duckdb")
  skip_if_not_installed("DBI")

  tmp_file <- tempfile(fileext = ".parquet")
  on.exit(unlink(tmp_file), add = TRUE)
  con <- DBI::dbConnect(duckdb::duckdb())
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

  DBI::dbExecute(con, sprintf(
    "COPY (SELECT range::BIGINT AS big, range::SMALLINT AS small, range::TINYINT AS tiny,
            (range + 0.5)::FLOAT AS flt, DATE '2024-01-01' + range::INT AS dt,
            (range * 1.25)::DECIMAL(10, 2) AS dec,
            TIMESTAMP '2024-01-01 00:00:00' + to_seconds(range) AS ts,
            CASE WHEN range = 1 THEN NULL ELSE 'v' || range END AS txt
          FROM range(3)) TO '%s' (FORMAT PARQUET)", tmp_file))

  back <- read_parquet_fast(tmp_file)
  expect_equal(back$big, c(0, 1, 2))
  expect_identical(back$small, c(0L, 1L, 2L))
  expect_identical(back$tiny, c(0L, 1L, 2L))
  expect_equal(back$flt, c(0.5, 1.5, 2.5))
  expect_equal(back$dt, as.Date("2024-01-01") + 0:2)
  expect_equal(back$dec, c(0, 1.25, 2.5))
  expect_equal(as.numeric(back$ts), as.numeric(as.POSIXct("2024-01-01", tz = "UTC")) + 0:2)
  expect_identical(back$txt, c("v0", NA, "v2"))
})

test_that("Arrow-written dictionary columns read as factors", {
  skip_if_not_installed("arrow")
  tmp_file <- tempfile(fileext = ".parquet")
  on.exit(unlink(tmp_file), add = TRUE)

  arrow::write_parquet(data.frame(g = factor(c("x", "y", "x"))), tmp_file)
  back <- read_parquet_fast(tmp_file)
  expect_s3_class(back$g, "factor")
  expect_equal(as.character(back$g), c("x", "y", "x"))
})

test_that("Unsupported column types raise an error instead of returning junk", {
  skip_if_not_installed("duckdb")
  skip_if_not_installed("DBI")
  tmp_file <- tempfile(fileext = ".parquet")
  on.exit(unlink(tmp_file), add = TRUE)
  con <- DBI::dbConnect(duckdb::duckdb())
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

  DBI::dbExecute(con, sprintf("COPY (SELECT [1, 2] AS l, 1 AS x) TO '%s' (FORMAT PARQUET)", tmp_file))
  expect_error(read_parquet_fast(tmp_file), "unsupported type")
  expect_equal(read_parquet_fast(tmp_file, columns = "x")$x, 1L)
})

test_that("Many row groups and threads reassemble rows in order", {
  tmp_file <- tempfile(fileext = ".parquet")
  on.exit(unlink(tmp_file), add = TRUE)

  n <- 100003L
  df <- data.frame(
    id = seq_len(n),
    x = ifelse(seq_len(n) %% 7 == 0, NA_real_, seq_len(n) / 3),
    s = ifelse(seq_len(n) %% 11 == 0, NA_character_, paste0("k", seq_len(n) %% 97)),
    u = paste0("unique_", seq_len(n)),
    b = ifelse(seq_len(n) %% 5 == 0, NA, seq_len(n) %% 2 == 0),
    stringsAsFactors = FALSE
  )
  write_parquet_fast(df, tmp_file, row_group_size = 7919L, n_threads = 4L)
  back <- read_parquet_fast(tmp_file, n_threads = 3L)
  expect_identical(back, df)
  expect_identical(read_parquet_fast(tmp_file, n_threads = 1L), df)
})

test_that("Projection returns requested columns in requested order, including duplicates", {
  tmp_file <- tempfile(fileext = ".parquet")
  on.exit(unlink(tmp_file), add = TRUE)
  write_parquet_fast(data.frame(a = 1:3, b = c("x", "y", "z"), c = c(1.5, 2.5, 3.5)), tmp_file)

  back <- read_parquet_fast(tmp_file, columns = c("c", "a", "c"))
  expect_equal(names(back), c("c", "a", "c"))
  expect_equal(back[[1]], c(1.5, 2.5, 3.5))
  expect_error(read_parquet_fast(tmp_file, columns = c("a", "nope")), "nope")
})

test_that("Writer validates input and never leaves a partial file", {
  tmp_file <- tempfile(fileext = ".parquet")
  on.exit(unlink(tmp_file), add = TRUE)

  expect_error(write_parquet_fast(list(a = 1:3, b = 1:2), tmp_file), "rows")
  expect_error(write_parquet_fast(list(1:3), tmp_file), "column names")
  expect_error(write_parquet_fast(data.frame(x = 1), tmp_file, compression = "lz4xx"), "Unsupported compression")
  expect_error(write_parquet_fast(data.frame(z = I(list(1, 2))), tmp_file), "Unsupported column type")
  expect_false(file.exists(tmp_file))

  expect_equal(write_parquet_fast(data.frame(x = 1:3)[, 0, drop = FALSE], tmp_file), 3)
  expect_equal(ncol(read_parquet_fast(tmp_file)), 0L)
})

test_that("NaN, Inf and NA are distinguished in double columns", {
  tmp_file <- tempfile(fileext = ".parquet")
  on.exit(unlink(tmp_file), add = TRUE)
  x <- c(NA, NaN, Inf, -Inf, 0)
  write_parquet_fast(data.frame(x = x), tmp_file)
  back <- read_parquet_fast(tmp_file)$x
  expect_identical(is.na(back) & !is.nan(back), c(TRUE, FALSE, FALSE, FALSE, FALSE))
  expect_true(is.nan(back[2]))
  expect_identical(back[3:5], c(Inf, -Inf, 0))
})

test_that("Stream filter matches columns by name across files", {
  f1 <- tempfile(fileext = ".parquet")
  f2 <- tempfile(fileext = ".parquet")
  out <- tempfile(fileext = ".parquet")
  on.exit(unlink(c(f1, f2, out)), add = TRUE)

  write_parquet_fast(data.frame(a = c(1, 100), b = c(10, 20)), f1)
  write_parquet_fast(data.frame(b = c(30, 40), a = c(200, 2)), f2)
  expect_equal(stream_parquet_filter_fast(c(f1, f2), out, "a", 50), 2)
  expect_equal(read_parquet_fast(out), data.frame(a = c(100, 200), b = c(20, 30)))
})

test_that("Stream filter accepts integer columns and rejects mismatched schemas", {
  f1 <- tempfile(fileext = ".parquet")
  f2 <- tempfile(fileext = ".parquet")
  out <- tempfile(fileext = ".parquet")
  on.exit(unlink(c(f1, f2, out)), add = TRUE)

  write_parquet_fast(data.frame(a = c(1L, 2L, NA, 3L)), f1)
  expect_equal(stream_parquet_filter_fast(f1, out, "a", 2), 2)
  expect_equal(read_parquet_fast(out)$a, c(2L, 3L))

  write_parquet_fast(data.frame(y = c(1.5, 2.5)), f2)
  expect_error(stream_parquet_filter_fast(c(f1, f2), out, "a", 0), "Schema mismatch")
  write_parquet_fast(data.frame(s = "x"), f2)
  expect_error(stream_parquet_filter_fast(f2, out, "s", 0), "not numeric")
})

test_that("Stream filter refuses to overwrite its own input", {
  f1 <- tempfile(fileext = ".parquet")
  on.exit(unlink(f1), add = TRUE)
  df <- data.frame(a = c(1, 100))
  write_parquet_fast(df, f1)

  expect_error(stream_parquet_filter_fast(f1, f1, "a", 50), "must not be one of the input")
  expect_equal(read_parquet_fast(f1), df)
  expect_error(stream_parquet_filter_fast(character(0), tempfile(), "a", 1), "At least one input")
  expect_error(stream_parquet_filter_fast(f1, tempfile(), "a", NA), "non-missing")
})
