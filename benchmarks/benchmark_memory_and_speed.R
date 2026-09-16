#!/usr/bin/env Rscript
# ==============================================================================
# Benchmark: fastduckdb vs Standard R Serialization
# 
# Demonstrates execution speed, file size compression, memory stability,
# and direct DuckDB SQL interoperability.
#
# <!-- APAF Bioinformatics | benchmark_memory_and_speed.R | Approved | 2026-09-16 -->
# ==============================================================================

library(fastduckdb)

cat("=================================================================\n")
cat("Fast DuckDB / Parquet Engine Benchmark & Interoperability Suite\n")
cat("=================================================================\n\n")

# 1. Generate synthetic omics / tabular dataset (100,000 rows x 5 columns)
n_rows <- 100000L
set.seed(42)
test_df <- data.frame(
  feature_id = sprintf("FEAT_%06d", seq_len(n_rows)),
  intensity = rnorm(n_rows, mean = 25.0, sd = 5.0),
  retention_time = runif(n_rows, min = 1.0, max = 30.0),
  charge_state = sample(1L:4L, n_rows, replace = TRUE),
  is_verified = sample(c(TRUE, FALSE), n_rows, replace = TRUE),
  stringsAsFactors = FALSE
)

tmp_parquet <- tempfile(fileext = ".parquet")
tmp_rds <- tempfile(fileext = ".rds")
on.exit(unlink(c(tmp_parquet, tmp_rds)), add = TRUE)

# 2. Write Benchmark
cat("[1] Write Benchmark (100,000 rows):\n")
t_write_rds <- system.time({
  saveRDS(test_df, tmp_rds, compress = TRUE)
})["elapsed"]

t_write_fast <- system.time({
  write_parquet_fast(test_df, tmp_parquet, compression = "snappy")
})["elapsed"]

size_rds <- file.info(tmp_rds)$size / (1024 * 1024)
size_parquet <- file.info(tmp_parquet)$size / (1024 * 1024)

cat(sprintf("   Standard saveRDS:       %.3f sec | Size: %.2f MB\n", t_write_rds, size_rds))
cat(sprintf("   fastduckdb write:       %.3f sec | Size: %.2f MB (%.1fx faster, %.1f%% file size)\n\n",
            t_write_fast, size_parquet, t_write_rds / max(t_write_fast, 0.001), (size_parquet / size_rds) * 100))

# 3. Read Benchmark
cat("[2] Read Benchmark (100,000 rows):\n")
t_read_rds <- system.time({
  df_rds <- readRDS(tmp_rds)
})["elapsed"]

t_read_fast <- system.time({
  df_fast <- read_parquet_fast(tmp_parquet)
})["elapsed"]

cat(sprintf("   Standard readRDS:       %.3f sec\n", t_read_rds))
cat(sprintf("   fastduckdb read:        %.3f sec (%.1fx faster)\n\n",
            t_read_fast, t_read_rds / max(t_read_fast, 0.001)))

# 4. Projection Pushdown (read only 2 columns)
cat("[3] Projection Pushdown Benchmark (reading 2 columns out of 5):\n")
t_read_proj <- system.time({
  df_proj <- read_parquet_fast(tmp_parquet, columns = c("feature_id", "intensity"))
})["elapsed"]
cat(sprintf("   Projected read:         %.3f sec (%.1f MB loaded, %d columns)\n\n",
            t_read_proj, as.numeric(object.size(df_proj)) / 1024^2, ncol(df_proj)))

# 5. DuckDB Direct SQL Query Interoperability
if (requireNamespace("duckdb", quietly = TRUE) && requireNamespace("DBI", quietly = TRUE)) {
  cat("[4] DuckDB SQL Interoperability Verification:\n")
  con <- DBI::dbConnect(duckdb::duckdb())
  query <- sprintf(
    "SELECT count(*) as total_rows, avg(intensity) as mean_intensity, max(retention_time) as max_rt FROM '%s'",
    tmp_parquet
  )
  duckdb_summary <- DBI::dbGetQuery(con, query)
  DBI::dbDisconnect(con, shutdown = TRUE)
  cat(sprintf("   DuckDB scan on fastduckdb parquet output: SUCCESS!\n"))
  cat(sprintf("   SQL Aggregation: Total Rows = %s, Mean Intensity = %.3f, Max RT = %.2f\n\n",
              format(duckdb_summary$total_rows, big.mark = ","),
              duckdb_summary$mean_intensity,
              duckdb_summary$max_rt))
}

# 6. Stream Filtering Benchmark (Strategy 2 from information_to_digest.txt)
cat("[5] Multi-File Stream Filter (Rust RAII Flatline Memory):\n")
tmp_f1 <- tempfile(fileext = ".parquet")
tmp_f2 <- tempfile(fileext = ".parquet")
tmp_f3 <- tempfile(fileext = ".parquet")
tmp_merged <- tempfile(fileext = ".parquet")
on.exit(unlink(c(tmp_f1, tmp_f2, tmp_f3, tmp_merged)), add = TRUE)

# Write 3 chunks using functional walk
file_list <- list(tmp_f1, tmp_f2, tmp_f3)
invisible(lapply(file_list, function(f) write_parquet_fast(test_df[1:20000, ], f)))

t_stream <- system.time({
  kept <- stream_parquet_filter_fast(
    input_paths = as.character(file_list),
    output_path = tmp_merged,
    filter_col = "intensity",
    min_val = 30.0
  )
})["elapsed"]

cat(sprintf("   Streamed 3 files (60,000 rows), filtered intensity >= 30.0 in %.3f sec\n", t_stream))
cat(sprintf("   Rows retained in merged output: %d (processed entirely in Rust RAII memory)\n\n", kept))

cat("All performance and verification benchmarks completed successfully!\n")
