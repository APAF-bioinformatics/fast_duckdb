library(testthat)
library(fastduckdb)

test_that("Zero-row data frames are written and read cleanly", {
  tmp_file <- tempfile(fileext = ".parquet")
  on.exit(unlink(tmp_file), add = TRUE)

  df_zero <- data.frame(
    id = integer(0),
    val = numeric(0),
    tag = character(0),
    flag = logical(0),
    stringsAsFactors = FALSE
  )

  n_written <- write_parquet_fast(df_zero, tmp_file)
  expect_equal(n_written, 0L)

  df_read <- read_parquet_fast(tmp_file)
  expect_equal(nrow(df_read), 0L)
  expect_equal(ncol(df_read), 4L)
  expect_equal(names(df_read), c("id", "val", "tag", "flag"))
})

test_that("Unicode, multilingual text, and emojis preserve integrity", {
  tmp_file <- tempfile(fileext = ".parquet")
  on.exit(unlink(tmp_file), add = TRUE)

  df_unicode <- data.frame(
    sample_id = 1:4,
    description = c("APAF 澳大利亚蛋白质分析设施", "DuckDB 快速引擎 🦆", "العربية", ""),
    stringsAsFactors = FALSE
  )

  write_parquet_fast(df_unicode, tmp_file)
  df_read <- read_parquet_fast(tmp_file)

  expect_equal(df_read$sample_id, 1:4)
  expect_equal(df_read$description, c("APAF 澳大利亚蛋白质分析设施", "DuckDB 快速引擎 🦆", "العربية", ""))
})

test_that("Columns with entirely NA values are preserved", {
  tmp_file <- tempfile(fileext = ".parquet")
  on.exit(unlink(tmp_file), add = TRUE)

  df_na <- data.frame(
    all_na_real = c(NA_real_, NA_real_, NA_real_),
    all_na_int = c(NA_integer_, NA_integer_, NA_integer_),
    all_na_char = c(NA_character_, NA_character_, NA_character_),
    all_na_lgl = c(NA, NA, NA),
    stringsAsFactors = FALSE
  )

  write_parquet_fast(df_na, tmp_file)
  df_read <- read_parquet_fast(tmp_file)

  expect_equal(nrow(df_read), 3L)
  expect_true(all(is.na(df_read$all_na_real)))
  expect_true(all(is.na(df_read$all_na_int)))
  expect_true(all(is.na(df_read$all_na_char)))
  expect_true(all(is.na(df_read$all_na_lgl)))
})

test_that("All compression algorithms work smoothly in R", {
  codecs <- c("snappy", "lz4", "zstd", "gzip", "none")
  df <- data.frame(x = rnorm(1000), y = seq_len(1000))

  # Test each codec using functional lapply
  results <- lapply(codecs, function(codec) {
    tmp_file <- tempfile(fileext = ".parquet")
    on.exit(unlink(tmp_file), add = TRUE)

    n <- write_parquet_fast(df, tmp_file, compression = codec)
    expect_equal(n, 1000L)

    df_back <- read_parquet_fast(tmp_file)
    expect_equal(nrow(df_back), 1000L)
    expect_equal(df_back$y, 1:1000)
    TRUE
  })

  expect_true(all(unlist(results)))
})

test_that("Error handling raises proper R errors on invalid inputs", {
  # Non-existent file
  expect_error(read_parquet_fast("/non_existent_path_9999.parquet"), "File does not exist")
  expect_error(parquet_schema_fast("/non_existent_path_9999.parquet"), "File does not exist")

  # Invalid dataframe input
  expect_error(write_parquet_fast("not a dataframe", tempfile()), "Input must be a data.frame")

  # Stream filter on missing files
  expect_error(
    stream_parquet_filter_fast(c("/file1.parquet", "/file2.parquet"), tempfile(), "val", 10.0),
    "Input file\\(s\\) not found"
  )
})
