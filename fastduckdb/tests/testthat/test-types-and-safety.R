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
    d = as.Date(ifelse(seq_len(n) %% 13 == 0, NA, seq_len(n) %% 4000), origin = "1970-01-01"),
    t = as.POSIXct(ifelse(seq_len(n) %% 17 == 0, NA, seq_len(n) * 60.5), origin = "1970-01-01", tz = "UTC"),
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

test_that("Lazy string columns behave like ordinary character vectors", {
  tmp_file <- tempfile(fileext = ".parquet")
  rds_file <- tempfile(fileext = ".rds")
  on.exit(unlink(c(tmp_file, rds_file)), add = TRUE)

  # Enough distinct values per row group that the writer stores the column plain (not dictionary).
  n <- 250000L
  u <- ifelse(seq_len(n) %% 9 == 0, NA_character_, paste0("id_", seq_len(n), "_é"))
  write_parquet_fast(data.frame(u = u, stringsAsFactors = FALSE), tmp_file, row_group_size = 100000L)

  lazy <- read_parquet_fast(tmp_file)$u
  expect_identical(fastduckdb:::lazy_string_state_rust(lazy), 1L)
  expect_true(is.character(lazy))
  expect_equal(length(lazy), n)
  expect_identical(lazy[c(1, 9, n)], u[c(1, 9, n)])
  expect_identical(lazy, u)
  expect_identical(read_parquet_fast(tmp_file, lazy_strings = FALSE)$u, u)

  # Modification, sorting, matching and serialisation all see the right values.
  modified <- read_parquet_fast(tmp_file)$u
  modified[2] <- "changed"
  expect_identical(modified[1:3], c(u[1], "changed", u[3]))
  expect_identical(sort(read_parquet_fast(tmp_file)$u), sort(u))
  expect_identical(match("id_7_é", read_parquet_fast(tmp_file)$u), 7L)
  saveRDS(read_parquet_fast(tmp_file), rds_file)
  expect_identical(readRDS(rds_file)$u, u)

  # A lazy column can be written straight back out.
  out <- tempfile(fileext = ".parquet")
  on.exit(unlink(out), add = TRUE)
  write_parquet_fast(read_parquet_fast(tmp_file), out)
  expect_identical(read_parquet_fast(out)$u, u)
})

test_that("Metadata cache notices rewritten files", {
  tmp_file <- tempfile(fileext = ".parquet")
  on.exit(unlink(tmp_file), add = TRUE)

  write_parquet_fast(data.frame(a = 1:3), tmp_file)
  expect_equal(read_parquet_fast(tmp_file)$a, 1:3)
  write_parquet_fast(data.frame(b = c("x", "y")), tmp_file)
  expect_identical(read_parquet_fast(tmp_file), data.frame(b = c("x", "y")))
  clear_parquet_cache()
  expect_identical(read_parquet_fast(tmp_file)$b, c("x", "y"))
})

test_that("LZ4 files and every statistics level are readable by DuckDB", {
  skip_if_not_installed("duckdb")
  skip_if_not_installed("DBI")
  con <- DBI::dbConnect(duckdb::duckdb())
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)
  df <- data.frame(id = 1:5000, s = paste0("k", 1:5000 %% 7), x = (1:5000) / 3)

  invisible(lapply(c("chunk", "page", "none"), function(level) {
    f <- tempfile(fileext = ".parquet")
    on.exit(unlink(f), add = TRUE)
    write_parquet_fast(df, f, compression = "lz4", statistics = level, row_group_size = 1000L)
    expect_identical(read_parquet_fast(f), df)
    res <- DBI::dbGetQuery(con, sprintf("SELECT count(*) AS n, max(x) AS mx FROM '%s' WHERE id > 4500", f))
    expect_equal(as.integer(res$n), 500L)
    expect_equal(res$mx, 5000 / 3)
  }))
  expect_error(write_parquet_fast(df, tempfile(), statistics = "bogus"), "statistics level")
})

test_that("Reads and writes work in a forked child after the thread pool has started", {
  skip_on_os("windows")
  skip_if_not_installed("parallel")
  f <- tempfile(fileext = ".parquet")
  on.exit(unlink(f), add = TRUE)
  df <- data.frame(a = 1:300000, b = rnorm(300000))
  write_parquet_fast(df, f)
  expect_identical(read_parquet_fast(f), df)

  child <- parallel::mcparallel({
    g <- tempfile(fileext = ".parquet")
    write_parquet_fast(df, g)
    out <- identical(read_parquet_fast(g), df)
    unlink(g)
    out
  })
  res <- parallel::mccollect(child, wait = FALSE, timeout = 60)
  expect_true(isTRUE(res[[1]]))
})

is_lazy <- function(x) fastduckdb:::lazy_string_state_rust(x) == 1L

test_that("Subsetting lazy strings matches R semantics and stays lazy", {
  f <- tempfile(fileext = ".parquet")
  on.exit(unlink(f), add = TRUE)
  n <- 240000L
  u <- ifelse(seq_len(n) %% 11 == 0, NA_character_, paste0("row_", seq_len(n)))
  write_parquet_fast(data.frame(u = u, v = seq_len(n)), f, row_group_size = 100000L)

  lazy <- function() read_parquet_fast(f)$u
  expect_true(is_lazy(lazy()))
  idx_int <- c(1L, 11L, 100000L, 100001L, n, NA, n + 1L, 0L, 239999L)
  idx_dbl <- c(1, 2.9, 11, 100000.5, n, NA, n + 1, 0.5, -0.5, Inf, NaN)
  expect_identical(lazy()[idx_int], u[idx_int])
  expect_identical(lazy()[idx_dbl], u[idx_dbl])
  expect_identical(lazy()[-(1:10)], u[-(1:10)])
  keep <- seq_len(n) %% 3 == 0
  expect_identical(lazy()[keep], u[keep])
  expect_identical(head(lazy(), 7), head(u, 7))
  expect_identical(rev(lazy()), rev(u))

  sub <- lazy()[keep]
  expect_true(is_lazy(sub))
  expect_identical(sub[5:9], u[keep][5:9])

  df <- read_parquet_fast(f)
  filtered <- df[df$v > 150000, ]
  expect_true(is_lazy(filtered$u))
  expect_identical(filtered$u, u[seq_len(n) > 150000])
})

test_that("Lazy string columns are written without materialising", {
  f <- tempfile(fileext = ".parquet")
  g <- tempfile(fileext = ".parquet")
  on.exit(unlink(c(f, g)), add = TRUE)
  n <- 240000L
  u <- ifelse(seq_len(n) %% 7 == 0, NA_character_, paste0("id_", seq_len(n), "_é"))
  write_parquet_fast(data.frame(u = u, v = seq_len(n)), f, row_group_size = 100000L)

  df <- read_parquet_fast(f)
  sub <- df[df$v %% 2 == 0, ]
  write_parquet_fast(sub, g, row_group_size = 30000L)
  expect_true(is_lazy(sub$u))
  expect_true(is_lazy(df$u))
  back <- read_parquet_fast(g)
  expect_identical(back$u, u[seq_len(n) %% 2 == 0])
  expect_identical(back$v, seq(2L, n, by = 2L))

  write_parquet_fast(df, g, row_group_size = 7000L)
  expect_identical(read_parquet_fast(g)$u, u)
})

test_that("Filtered reads match base R filtering and skip row groups", {
  f <- tempfile(fileext = ".parquet")
  on.exit(unlink(f), add = TRUE)
  n <- 300000L
  df <- data.frame(
    id = seq_len(n),
    score = ifelse(seq_len(n) %% 13 == 0, NA, (seq_len(n) %% 1000) / 10),
    tag = paste0("t", seq_len(n)),
    grp = factor(paste0("g", seq_len(n) %% 5)),
    day = as.Date("2020-01-01") + seq_len(n) %% 400,
    stringsAsFactors = FALSE
  )
  df$score[5] <- NaN
  write_parquet_fast(df, f, row_group_size = 50000L)

  base_filter <- function(keep) {
    out <- df[keep & !is.na(keep), ]
    rownames(out) <- NULL
    out
  }
  got <- read_parquet_fast(f, filter = list(id = c(120001, 130000)))
  expect_identical(got, base_filter(df$id >= 120001 & df$id <= 130000))

  got <- read_parquet_fast(f, filter = list(score = c(10, 20.5), id = c(1, 250000)))
  expect_identical(got, base_filter(df$score >= 10 & df$score <= 20.5 & df$id <= 250000))

  got <- read_parquet_fast(f, columns = c("tag", "grp"), filter = list(id = c(-Inf, 3)))
  expect_identical(got, base_filter(df$id <= 3)[, c("tag", "grp")])

  expect_equal(nrow(read_parquet_fast(f, filter = list(id = c(n + 1, Inf)))), 0L)
  expect_equal(nrow(read_parquet_fast(f, filter = list(day = as.Date(c("2020-01-02", "2020-01-02"))))),
               sum(df$day == as.Date("2020-01-02")))
  expect_identical(read_parquet_fast(f, filter = list(id = c(1, 10)), lazy_strings = FALSE)$tag, paste0("t", 1:10))

  expect_error(read_parquet_fast(f, filter = list(tag = c(1, 2))), "not numeric")
  expect_error(read_parquet_fast(f, filter = list(nope = c(1, 2))), "not found")
  expect_error(read_parquet_fast(f, filter = list(id = c(5, 1))), "lower <= upper")
  expect_error(read_parquet_fast(f, filter = list(c(1, 2))), "named list")
})

test_that("Multiple files and directories read as one data.frame", {
  dir <- tempfile("parts")
  dir.create(dir)
  on.exit(unlink(dir, recursive = TRUE), add = TRUE)
  n <- 60000L
  df <- data.frame(
    id = seq_len(n),
    x = ifelse(seq_len(n) %% 9 == 0, NA, seq_len(n) / 4),
    s = paste0("s", seq_len(n) %% 37),
    u = paste0("unique_", seq_len(n)),
    g = factor(paste0("g", seq_len(n) %% 4), levels = c("g3", "g2", "g1", "g0")),
    stringsAsFactors = FALSE
  )
  bounds <- list(1:25000, 25001:25010, 25011:n)
  files <- file.path(dir, sprintf("part-%d.parquet", seq_along(bounds)))
  invisible(Map(function(rows, f) write_parquet_fast(df[rows, ], f, row_group_size = 8000L), bounds, files))
  # A file with columns in a different order still combines by name.
  write_parquet_fast(df[bounds[[2]], rev(names(df))], files[2])

  expect_identical(read_parquet_fast(files), df)
  expect_identical(read_parquet_fast(dir), df)
  expect_identical(read_parquet_fast(rev(files))$id, c(bounds[[3]], bounds[[2]], bounds[[1]]))
  expect_identical(read_parquet_fast(files, columns = c("u", "id"), lazy_strings = FALSE), df[, c("u", "id")])

  kept <- df[df$id >= 24000 & df$id <= 26000, ]
  rownames(kept) <- NULL
  expect_identical(read_parquet_fast(dir, filter = list(id = c(24000, 26000))), kept)

  other <- file.path(dir, "part-9.parquet")
  write_parquet_fast(data.frame(id = 1:2, x = c(1, 2)), other)
  expect_error(read_parquet_fast(dir), "Schema mismatch")
  write_parquet_fast(transform(df[1:2, ], id = as.numeric(id)), other)
  expect_error(read_parquet_fast(dir), "Schema mismatch")
  expect_error(read_parquet_fast(tempfile("empty_dir_that_does_not_exist")), "does not exist")
})

test_that("Parallel stream filter keeps input order, ranges, and pruning", {
  dir <- tempfile("stream")
  dir.create(dir)
  out <- tempfile(fileext = ".parquet")
  on.exit(unlink(c(dir, out), recursive = TRUE), add = TRUE)
  n <- 90000L
  df <- data.frame(
    id = seq_len(n),
    x = ifelse(seq_len(n) %% 17 == 0, NA, (seq_len(n) %% 500) / 5),
    s = paste0("v", seq_len(n)),
    stringsAsFactors = FALSE
  )
  bounds <- split(seq_len(n), rep(1:3, each = n / 3))
  files <- file.path(dir, sprintf("in-%d.parquet", seq_along(bounds)))
  invisible(Map(function(rows, f) write_parquet_fast(df[rows, ], f, row_group_size = 4000L), bounds, files))

  expected <- function(keep) {
    kept <- df[!is.na(keep) & keep, ]
    rownames(kept) <- NULL
    kept
  }
  kept <- stream_parquet_filter_fast(files, out, "x", 20, max_val = 40.5, n_threads = 3L)
  want <- expected(df$x >= 20 & df$x <= 40.5)
  expect_equal(kept, nrow(want))
  expect_identical(read_parquet_fast(out, lazy_strings = FALSE), want)

  # Row-group pruning on a sorted column; single worker gives the same file content.
  kept <- stream_parquet_filter_fast(files, out, "id", 40001, max_val = 40010, n_threads = 1L)
  expect_equal(kept, 10)
  expect_identical(read_parquet_fast(out)$id, 40001:40010)

  expect_equal(stream_parquet_filter_fast(files, out, "id", n + 1), 0)
  expect_equal(nrow(read_parquet_fast(out)), 0L)
  expect_error(stream_parquet_filter_fast(files, out, "id", 5, max_val = 1), "no smaller")
})

test_that("All-missing factor columns keep exactly their levels", {
  f <- tempfile(fileext = ".parquet")
  on.exit(unlink(f), add = TRUE)
  df <- data.frame(
    all_na = factor(c(NA, NA), levels = c("hi", "lo")),
    some_na = factor(c("lo", NA), levels = c("hi", "lo", "unused"))
  )
  write_parquet_fast(df, f)
  expect_identical(read_parquet_fast(f), df)
})

test_that("All-missing string columns read back (dictionary with no values)", {
  f <- tempfile(fileext = ".parquet")
  on.exit(unlink(f), add = TRUE)
  df <- data.frame(s = rep(NA_character_, 5000), g = factor(rep(NA, 5000), levels = "a"), x = 1:5000)
  write_parquet_fast(df, f, row_group_size = 1000L)
  expect_identical(read_parquet_fast(f, lazy_strings = FALSE), df)
  expect_identical(read_parquet_fast(f), df)
  expect_identical(read_parquet_fast(f, filter = list(x = c(10, 20))), {
    k <- df[10:20, ]; rownames(k) <- NULL; k
  })
})
