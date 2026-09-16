#!/usr/bin/env Rscript
# ==============================================================================
# Comprehensive Benchmark: fastduckdb vs R DuckDB Engine
#
# Tasks:
#  1. Large Numeric Matrix (500,000 rows x 5 numeric columns)
#  2. High-Cardinality String Table (100,000 rows x 4 text columns)
#  3. Wide Table (5,000 rows x 100 columns)
#  4. Projection Pushdown (read 2 columns out of 50)
#  5. Rapid Micro-Batch Loop (50 iterations of write + read)
#  6. Compression Comparison (Snappy vs Zstd)
#
# <!-- APAF Bioinformatics | benchmark_vs_duckdb.R | Approved | 2026-09-16 -->
# ==============================================================================

suppressPackageStartupMessages({
  library(fastduckdb)
  library(duckdb)
  library(DBI)
})

cat("================================================================================\n")
cat("          FASTDUCKDB vs DUCKDB (R DBI) RIGOROUS BENCHMARK SUITE                \n")
cat("================================================================================\n\n")

# Reusable DuckDB write helper via COPY TO (standard fastest DuckDB write pattern)
duckdb_write_parquet <- function(con, df, path, compression = "snappy") {
  duckdb::duckdb_register(con, "bench_temp_view", df)
  sql <- sprintf(
    "COPY bench_temp_view TO '%s' (FORMAT PARQUET, COMPRESSION %s)",
    path,
    toupper(compression)
  )
  DBI::dbExecute(con, sql)
  duckdb::duckdb_unregister(con, "bench_temp_view")
}

# Reusable DuckDB read helper via SELECT * (standard DuckDB read pattern)
duckdb_read_parquet <- function(con, path, columns = NULL) {
  if (is.null(columns)) {
    sql <- sprintf("SELECT * FROM '%s'", path)
  } else {
    sql <- sprintf("SELECT %s FROM '%s'", paste(columns, collapse = ", "), path)
  }
  DBI::dbGetQuery(con, sql)
}

con <- DBI::dbConnect(duckdb::duckdb())
on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

benchmark_results <- list()

# ------------------------------------------------------------------------------
# Task 1: Large Scale Numeric Table (500,000 rows x 5 columns)
# ------------------------------------------------------------------------------
cat(">>> [Task 1] Large Scale Numeric Table (500,000 rows x 5 columns)\n")
n1 <- 500000L
set.seed(42)
df1 <- data.frame(
  id = seq_len(n1),
  x1 = rnorm(n1, mean = 50.0, sd = 10.0),
  x2 = rnorm(n1, mean = 100.0, sd = 25.0),
  x3 = runif(n1, min = 0.0, max = 1.0),
  x4 = seq(0.1, by = 0.1, length.out = n1)
)

f_fast1 <- tempfile(fileext = ".parquet")
f_duck1 <- tempfile(fileext = ".parquet")
on.exit(unlink(c(f_fast1, f_duck1)), add = TRUE)

t_w_fast1 <- system.time(write_parquet_fast(df1, f_fast1, compression = "snappy"))["elapsed"]
t_w_duck1 <- system.time(duckdb_write_parquet(con, df1, f_duck1, compression = "snappy"))["elapsed"]

t_r_fast1 <- system.time(res_fast1 <- read_parquet_fast(f_fast1))["elapsed"]
t_r_duck1 <- system.time(res_duck1 <- duckdb_read_parquet(con, f_duck1))["elapsed"]

cat(sprintf("   Write Time:  fastduckdb = %.3fs | DuckDB = %.3fs  --> [%s]\n",
            t_w_fast1, t_w_duck1, ifelse(t_w_fast1 < t_w_duck1, sprintf("%.1fx FASTER", t_w_duck1 / t_w_fast1), sprintf("%.1fx slower", t_w_fast1 / t_w_duck1))))
cat(sprintf("   Read Time:   fastduckdb = %.3fs | DuckDB = %.3fs  --> [%s]\n\n",
            t_r_fast1, t_r_duck1, ifelse(t_r_fast1 < t_r_duck1, sprintf("%.1fx FASTER", t_r_duck1 / t_r_fast1), sprintf("%.1fx slower", t_r_fast1 / t_r_duck1))))

benchmark_results[["Task1_LargeNumeric"]] <- list(
  w_fast = t_w_fast1, w_duck = t_w_duck1,
  r_fast = t_r_fast1, r_duck = t_r_duck1
)

# ------------------------------------------------------------------------------
# Task 2: High-Cardinality String Table (100,000 rows x 4 columns)
# ------------------------------------------------------------------------------
cat(">>> [Task 2] High-Cardinality String Table (100,000 rows x 4 text columns)\n")
n2 <- 100000L
set.seed(42)
df2 <- data.frame(
  gene_id = sprintf("ENSG%011d", seq_len(n2)),
  gene_symbol = paste0("GENE_", sample(1:20000, n2, replace = TRUE)),
  pathway = paste0("PATHWAY_", sample(1:500, n2, replace = TRUE)),
  annotation = paste0("Functional annotation description term #", sample(1:1000, n2, replace = TRUE)),
  stringsAsFactors = FALSE
)

f_fast2 <- tempfile(fileext = ".parquet")
f_duck2 <- tempfile(fileext = ".parquet")
on.exit(unlink(c(f_fast2, f_duck2)), add = TRUE)

t_w_fast2 <- system.time(write_parquet_fast(df2, f_fast2, compression = "snappy"))["elapsed"]
t_w_duck2 <- system.time(duckdb_write_parquet(con, df2, f_duck2, compression = "snappy"))["elapsed"]

t_r_fast2 <- system.time(res_fast2 <- read_parquet_fast(f_fast2))["elapsed"]
t_r_duck2 <- system.time(res_duck2 <- duckdb_read_parquet(con, f_duck2))["elapsed"]

cat(sprintf("   Write Time:  fastduckdb = %.3fs | DuckDB = %.3fs  --> [%s]\n",
            t_w_fast2, t_w_duck2, ifelse(t_w_fast2 < t_w_duck2, sprintf("%.1fx FASTER", t_w_duck2 / t_w_fast2), sprintf("%.1fx slower", t_w_fast2 / t_w_duck2))))
cat(sprintf("   Read Time:   fastduckdb = %.3fs | DuckDB = %.3fs  --> [%s]\n\n",
            t_r_fast2, t_r_duck2, ifelse(t_r_fast2 < t_r_duck2, sprintf("%.1fx FASTER", t_r_duck2 / t_r_fast2), sprintf("%.1fx slower", t_r_fast2 / t_r_duck2))))

benchmark_results[["Task2_Strings"]] <- list(
  w_fast = t_w_fast2, w_duck = t_w_duck2,
  r_fast = t_r_fast2, r_duck = t_r_duck2
)

# ------------------------------------------------------------------------------
# Task 3: Wide Table (5,000 rows x 100 columns)
# ------------------------------------------------------------------------------
cat(">>> [Task 3] Wide Table (5,000 rows x 100 columns = 500,000 cells)\n")
n3_rows <- 5000L
n3_cols <- 100L
set.seed(42)
mat3 <- matrix(rnorm(n3_rows * n3_cols), nrow = n3_rows, ncol = n3_cols)
df3 <- as.data.frame(mat3)
names(df3) <- sprintf("col_%03d", seq_len(n3_cols))

f_fast3 <- tempfile(fileext = ".parquet")
f_duck3 <- tempfile(fileext = ".parquet")
on.exit(unlink(c(f_fast3, f_duck3)), add = TRUE)

t_w_fast3 <- system.time(write_parquet_fast(df3, f_fast3, compression = "snappy"))["elapsed"]
t_w_duck3 <- system.time(duckdb_write_parquet(con, df3, f_duck3, compression = "snappy"))["elapsed"]

t_r_fast3 <- system.time(res_fast3 <- read_parquet_fast(f_fast3))["elapsed"]
t_r_duck3 <- system.time(res_duck3 <- duckdb_read_parquet(con, f_duck3))["elapsed"]

cat(sprintf("   Write Time:  fastduckdb = %.3fs | DuckDB = %.3fs  --> [%s]\n",
            t_w_fast3, t_w_duck3, ifelse(t_w_fast3 < t_w_duck3, sprintf("%.1fx FASTER", t_w_duck3 / t_w_fast3), sprintf("%.1fx slower", t_w_fast3 / t_w_duck3))))
cat(sprintf("   Read Time:   fastduckdb = %.3fs | DuckDB = %.3fs  --> [%s]\n\n",
            t_r_fast3, t_r_duck3, ifelse(t_r_fast3 < t_r_duck3, sprintf("%.1fx FASTER", t_r_duck3 / t_r_fast3), sprintf("%.1fx slower", t_r_fast3 / t_r_duck3))))

benchmark_results[["Task3_Wide"]] <- list(
  w_fast = t_w_fast3, w_duck = t_w_duck3,
  r_fast = t_r_fast3, r_duck = t_r_duck3
)

# ------------------------------------------------------------------------------
# Task 4: Column Projection Pushdown (Read 2 columns out of 100)
# ------------------------------------------------------------------------------
cat(">>> [Task 4] Column Projection Pushdown (Read 2 columns out of 100)\n")
cols_to_read <- c("col_005", "col_075")

t_proj_fast <- system.time(res_p_fast <- read_parquet_fast(f_fast3, columns = cols_to_read))["elapsed"]
t_proj_duck <- system.time(res_p_duck <- duckdb_read_parquet(con, f_duck3, columns = cols_to_read))["elapsed"]

cat(sprintf("   Projected Read: fastduckdb = %.4fs | DuckDB = %.4fs  --> [%s]\n\n",
            t_proj_fast, t_proj_duck, ifelse(t_proj_fast < t_proj_duck, sprintf("%.1fx FASTER", t_proj_duck / t_proj_fast), sprintf("%.1fx slower", t_proj_fast / t_proj_duck))))

benchmark_results[["Task4_Projection"]] <- list(
  r_fast = t_proj_fast, r_duck = t_proj_duck
)

# ------------------------------------------------------------------------------
# Task 5: Micro-Batch Pipeline / Loop Latency (50 iterations of 5,000 rows)
# ------------------------------------------------------------------------------
cat(">>> [Task 5] Micro-Batch Pipeline Latency (50 iterations of write + read)\n")
n5_iter <- 50L
sub_df <- df1[1:5000, ]

# Benchmark fastduckdb loop
t_loop_fast <- system.time({
  lapply(seq_len(n5_iter), function(i) {
    tmp <- tempfile(fileext = ".parquet")
    write_parquet_fast(sub_df, tmp, compression = "snappy")
    df_in <- read_parquet_fast(tmp)
    unlink(tmp)
    nrow(df_in)
  })
})["elapsed"]

# Benchmark DuckDB loop
t_loop_duck <- system.time({
  lapply(seq_len(n5_iter), function(i) {
    tmp <- tempfile(fileext = ".parquet")
    duckdb_write_parquet(con, sub_df, tmp, compression = "snappy")
    df_in <- duckdb_read_parquet(con, tmp)
    unlink(tmp)
    nrow(df_in)
  })
})["elapsed"]

cat(sprintf("   Total 50x Roundtrip Time: fastduckdb = %.3fs | DuckDB = %.3fs\n",
            t_loop_fast, t_loop_duck))
cat(sprintf("   Avg Latency per Batch:    fastduckdb = %.1fms | DuckDB = %.1fms  --> [%s]\n\n",
            (t_loop_fast / n5_iter) * 1000, (t_loop_duck / n5_iter) * 1000,
            ifelse(t_loop_fast < t_loop_duck, sprintf("%.1fx FASTER", t_loop_duck / t_loop_fast), sprintf("%.1fx slower", t_loop_fast / t_loop_duck))))

benchmark_results[["Task5_MicroBatch"]] <- list(
  loop_fast = t_loop_fast, loop_duck = t_loop_duck
)

# ------------------------------------------------------------------------------
# Task 6: Compression Codec Comparison (Snappy vs Zstd on 200,000 rows)
# ------------------------------------------------------------------------------
cat(">>> [Task 6] Compression Codec Benchmark (Snappy vs Zstd on 200,000 rows)\n")
df6 <- df1[1:200000, ]
f_snappy_fast <- tempfile(fileext = ".parquet")
f_zstd_fast <- tempfile(fileext = ".parquet")
f_snappy_duck <- tempfile(fileext = ".parquet")
f_zstd_duck <- tempfile(fileext = ".parquet")
on.exit(unlink(c(f_snappy_fast, f_zstd_fast, f_snappy_duck, f_zstd_duck)), add = TRUE)

t_w_snappy_fast <- system.time(write_parquet_fast(df6, f_snappy_fast, "snappy"))["elapsed"]
t_w_snappy_duck <- system.time(duckdb_write_parquet(con, df6, f_snappy_duck, "snappy"))["elapsed"]

t_w_zstd_fast <- system.time(write_parquet_fast(df6, f_zstd_fast, "zstd"))["elapsed"]
t_w_zstd_duck <- system.time(duckdb_write_parquet(con, df6, f_zstd_duck, "zstd"))["elapsed"]

size_snappy_fast <- file.info(f_snappy_fast)$size / 1024 / 1024
size_zstd_fast <- file.info(f_zstd_fast)$size / 1024 / 1024

cat(sprintf("   Snappy Write: fastduckdb = %.3fs | DuckDB = %.3fs (File: %.2f MB)\n",
            t_w_snappy_fast, t_w_snappy_duck, size_snappy_fast))
cat(sprintf("   Zstd Write:   fastduckdb = %.3fs | DuckDB = %.3fs (File: %.2f MB)\n\n",
            t_w_zstd_fast, t_w_zstd_duck, size_zstd_fast))

# ------------------------------------------------------------------------------
# Summary Table
# ------------------------------------------------------------------------------
cat("================================================================================\n")
cat("                       BENCHMARK SUMMARY COMPARISON TABLE                       \n")
cat("================================================================================\n")
cat(sprintf("%-30s | %-16s | %-16s | %-12s\n", "Benchmark Task", "fastduckdb", "DuckDB (R DBI)", "Advantage"))
cat(paste(rep("-", 82), collapse = ""), "\n")

cat(sprintf("%-30s | %10.3f s    | %10.3f s    | %s\n",
            "1. Write 500k Numeric Rows",
            t_w_fast1, t_w_duck1,
            ifelse(t_w_fast1 < t_w_duck1, sprintf("%.1fx faster", t_w_duck1 / t_w_fast1), sprintf("%.1fx slower", t_w_fast1 / t_w_duck1))))

cat(sprintf("%-30s | %10.3f s    | %10.3f s    | %s\n",
            "   Read 500k Numeric Rows",
            t_r_fast1, t_r_duck1,
            ifelse(t_r_fast1 < t_r_duck1, sprintf("%.1fx faster", t_r_duck1 / t_r_fast1), sprintf("%.1fx slower", t_r_fast1 / t_r_duck1))))

cat(sprintf("%-30s | %10.3f s    | %10.3f s    | %s\n",
            "2. Write 100k Text Rows",
            t_w_fast2, t_w_duck2,
            ifelse(t_w_fast2 < t_w_duck2, sprintf("%.1fx faster", t_w_duck2 / t_w_fast2), sprintf("%.1fx slower", t_w_fast2 / t_w_duck2))))

cat(sprintf("%-30s | %10.3f s    | %10.3f s    | %s\n",
            "   Read 100k Text Rows",
            t_r_fast2, t_r_duck2,
            ifelse(t_r_fast2 < t_r_duck2, sprintf("%.1fx faster", t_r_duck2 / t_r_fast2), sprintf("%.1fx slower", t_r_fast2 / t_r_duck2))))

cat(sprintf("%-30s | %10.3f s    | %10.3f s    | %s\n",
            "3. Write Wide Table (100 cols)",
            t_w_fast3, t_w_duck3,
            ifelse(t_w_fast3 < t_w_duck3, sprintf("%.1fx faster", t_w_duck3 / t_w_fast3), sprintf("%.1fx slower", t_w_fast3 / t_w_duck3))))

cat(sprintf("%-30s | %10.3f s    | %10.3f s    | %s\n",
            "   Read Wide Table (100 cols)",
            t_r_fast3, t_r_duck3,
            ifelse(t_r_fast3 < t_r_duck3, sprintf("%.1fx faster", t_r_duck3 / t_r_fast3), sprintf("%.1fx slower", t_r_fast3 / t_r_duck3))))

cat(sprintf("%-30s | %10.4f s    | %10.4f s    | %s\n",
            "4. Projection (2 of 100 cols)",
            t_proj_fast, t_proj_duck,
            ifelse(t_proj_fast < t_proj_duck, sprintf("%.1fx faster", t_proj_duck / t_proj_fast), sprintf("%.1fx slower", t_proj_fast / t_proj_duck))))

cat(sprintf("%-30s | %10.3f s    | %10.3f s    | %s\n",
            "5. Micro-Batch (50x RTT)",
            t_loop_fast, t_loop_duck,
            ifelse(t_loop_fast < t_loop_duck, sprintf("%.1fx faster", t_loop_duck / t_loop_fast), sprintf("%.1fx slower", t_loop_fast / t_loop_duck))))

cat(paste(rep("-", 82), collapse = ""), "\n\n")
cat("Benchmark suite finished successfully!\n")
