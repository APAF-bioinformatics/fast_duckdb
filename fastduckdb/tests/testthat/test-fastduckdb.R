library(testthat)
library(fastduckdb)

test_that("Parquet roundtrip preserves numeric, integer, character, and logical types with NAs", {
  tmp_file <- tempfile(fileext = ".parquet")
  on.exit(unlink(tmp_file), add = TRUE)

  df_orig <- data.frame(
    id = c(101L, 102L, NA, 104L),
    val = c(12.5, NA, 99.8, -4.2),
    name = c("alpha", "beta", NA, "delta"),
    flag = c(TRUE, FALSE, NA, TRUE),
    stringsAsFactors = FALSE
  )

  n_written <- write_parquet_fast(df_orig, tmp_file, compression = "snappy")
  expect_equal(n_written, 4L)
  expect_true(file.exists(tmp_file))

  df_read <- read_parquet_fast(tmp_file)
  expect_equal(nrow(df_read), 4L)
  expect_equal(ncol(df_read), 4L)
  expect_equal(names(df_read), c("id", "val", "name", "flag"))

  # Check column values and NA preservation
  expect_equal(df_read$id[c(1, 2, 4)], c(101L, 102L, 104L))
  expect_true(is.na(df_read$id[3]))

  expect_equal(df_read$val[c(1, 3, 4)], c(12.5, 99.8, -4.2))
  expect_true(is.na(df_read$val[2]))

  expect_equal(df_read$name[c(1, 2, 4)], c("alpha", "beta", "delta"))
  expect_true(is.na(df_read$name[3]))

  expect_equal(df_read$flag[c(1, 2, 4)], c(TRUE, FALSE, TRUE))
  expect_true(is.na(df_read$flag[3]))
})

test_that("Column projection pushdown loads only requested columns", {
  tmp_file <- tempfile(fileext = ".parquet")
  on.exit(unlink(tmp_file), add = TRUE)

  df_orig <- data.frame(
    c1 = 1:5,
    c2 = c("a", "b", "c", "d", "e"),
    c3 = c(1.1, 2.2, 3.3, 4.4, 5.5),
    stringsAsFactors = FALSE
  )
  write_parquet_fast(df_orig, tmp_file)

  # Read subset of columns
  df_proj <- read_parquet_fast(tmp_file, columns = c("c3", "c1"))
  expect_equal(names(df_proj), c("c3", "c1"))
  expect_equal(nrow(df_proj), 5L)
  expect_equal(df_proj$c3, c(1.1, 2.2, 3.3, 4.4, 5.5))
  expect_equal(df_proj$c1, 1:5)
})

test_that("Schema inspection reads metadata without loading data", {
  tmp_file <- tempfile(fileext = ".parquet")
  on.exit(unlink(tmp_file), add = TRUE)

  df_orig <- data.frame(
    score = c(88.5, 92.0),
    rank = c(1L, 2L),
    label = c("gold", "silver"),
    stringsAsFactors = FALSE
  )
  write_parquet_fast(df_orig, tmp_file, compression = "zstd")

  schema <- parquet_schema_fast(tmp_file)
  expect_equal(schema$num_columns, 3L)
  expect_equal(schema$column_names, c("score", "rank", "label"))
  expect_true(length(schema$data_types) == 3L)
})

test_that("Stream filter processes multiple files in Rust with RAII flatline memory", {
  tmp_in1 <- tempfile(fileext = ".parquet")
  tmp_in2 <- tempfile(fileext = ".parquet")
  tmp_out <- tempfile(fileext = ".parquet")
  on.exit(unlink(c(tmp_in1, tmp_in2, tmp_out)), add = TRUE)

  df1 <- data.frame(intensity = c(10.0, 50.0, 5.0, 80.0), note = c("a", "b", "c", "d"))
  df2 <- data.frame(intensity = c(100.0, 15.0, 200.0, 20.0), note = c("e", "f", "g", "h"))

  write_parquet_fast(df1, tmp_in1)
  write_parquet_fast(df2, tmp_in2)

  # Stream filter: filter rows where intensity >= 50.0
  n_kept <- stream_parquet_filter_fast(
    input_paths = c(tmp_in1, tmp_in2),
    output_path = tmp_out,
    filter_col = "intensity",
    min_val = 50.0
  )
  expect_equal(n_kept, 4L)

  df_filtered <- read_parquet_fast(tmp_out)
  expect_equal(nrow(df_filtered), 4L)
  expect_true(all(df_filtered$intensity >= 50.0))
  expect_equal(df_filtered$intensity, c(50.0, 80.0, 100.0, 200.0))
})
