library(testthat)
library(fastduckdb)

test_that("DuckDB directly queries and aggregates fastduckdb Parquet output via SQL", {
  skip_if_not_installed("duckdb")
  skip_if_not_installed("DBI")

  tmp_parquet <- tempfile(fileext = ".parquet")
  tmp_duckdb_out <- tempfile(fileext = ".parquet")
  on.exit(unlink(c(tmp_parquet, tmp_duckdb_out)), add = TRUE)

  n <- 5000L
  df_orig <- data.frame(
    id = seq_len(n),
    group_name = rep(c("group_A", "group_B", "group_C", "group_D"), length.out = n),
    score = seq(1.5, by = 0.5, length.out = n),
    active = rep(c(TRUE, FALSE), length.out = n),
    stringsAsFactors = FALSE
  )

  # Write with fastduckdb
  write_parquet_fast(df_orig, tmp_parquet, compression = "snappy")
  expect_true(file.exists(tmp_parquet))

  # Connect to embedded DuckDB
  con <- DBI::dbConnect(duckdb::duckdb())
  on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

  # Query 1: Aggregation across entire file
  query1 <- sprintf(
    "SELECT count(*) as total_rows, sum(score) as sum_score, avg(score) as avg_score FROM '%s'",
    tmp_parquet
  )
  res1 <- DBI::dbGetQuery(con, query1)
  expect_equal(as.integer(res1$total_rows), n)
  expect_equal(res1$sum_score, sum(df_orig$score))
  expect_equal(res1$avg_score, mean(df_orig$score))

  # Query 2: Group By aggregation in DuckDB
  query2 <- sprintf(
    "SELECT group_name, count(*) as cnt, max(score) as max_s FROM '%s' GROUP BY group_name ORDER BY group_name",
    tmp_parquet
  )
  res2 <- DBI::dbGetQuery(con, query2)
  expect_equal(res2$group_name, c("group_A", "group_B", "group_C", "group_D"))
  expect_equal(as.integer(res2$cnt), rep(n / 4, 4))

  # Query 3: DuckDB writes out a subset Parquet file
  query3 <- sprintf(
    "COPY (SELECT * FROM '%s' WHERE active = true) TO '%s' (FORMAT PARQUET, COMPRESSION ZSTD)",
    tmp_parquet,
    tmp_duckdb_out
  )
  DBI::dbExecute(con, query3)
  expect_true(file.exists(tmp_duckdb_out))

  # Read DuckDB's output back using fastduckdb
  df_read_from_duckdb <- read_parquet_fast(tmp_duckdb_out)
  expect_equal(nrow(df_read_from_duckdb), n / 2)
  expect_true(all(df_read_from_duckdb$active))
  expect_equal(df_read_from_duckdb$id, df_orig$id[df_orig$active])
})
