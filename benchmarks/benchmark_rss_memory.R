#!/usr/bin/env Rscript
# ==============================================================================
# RSS Memory Stability Benchmark: fastduckdb vs saveRDS vs DuckDB
#
# Validates the core thesis from information_to_digest.txt:
# "Continuous flush/hydrate loops in R fragment the heap and blow up RSS.
#  Rust bypasses R's memory engine with flatline RSS."
#
# <!-- APAF Bioinformatics | benchmark_rss_memory.R | Approved | 2026-09-16 -->
# ==============================================================================

suppressPackageStartupMessages({
  library(fastduckdb)
  library(duckdb)
  library(DBI)
})

get_rss_mb <- function() {
  as.numeric(system(sprintf("ps -o rss= -p %d", Sys.getpid()), intern = TRUE)) / 1024
}

cat("================================================================================\n")
cat("          RESIDENT SET SIZE (RSS) MEMORY LEAK & STABILITY BENCHMARK             \n")
cat("================================================================================\n\n")

n_rows <- 50000L
set.seed(42)
test_df <- data.frame(
  id = seq_len(n_rows),
  val1 = rnorm(n_rows),
  val2 = runif(n_rows),
  tag = sprintf("TAG_%05d", sample(1:5000, n_rows, replace = TRUE)),
  flag = sample(c(TRUE, FALSE), n_rows, replace = TRUE),
  stringsAsFactors = FALSE
)

n_iters <- 100L

# ------------------------------------------------------------------------------
# Test 1: Standard R saveRDS / readRDS
# ------------------------------------------------------------------------------
cat(sprintf(">>> Running 100x Loop with Standard R (saveRDS / readRDS)...\n"))
rss_start_rds <- get_rss_mb()
tmp_rds <- tempfile(fileext = ".rds")
on.exit(unlink(tmp_rds), add = TRUE)

invisible(lapply(seq_len(n_iters), function(i) {
  saveRDS(test_df, tmp_rds)
  d <- readRDS(tmp_rds)
  NULL
}))
gc(verbose = FALSE)
rss_end_rds <- get_rss_mb()
delta_rds <- rss_end_rds - rss_start_rds
cat(sprintf("    RDS: Start = %.1f MB | End = %.1f MB | Delta = %+.1f MB\n\n",
            rss_start_rds, rss_end_rds, delta_rds))

# ------------------------------------------------------------------------------
# Test 2: R DuckDB DBI Loop
# ------------------------------------------------------------------------------
cat(sprintf(">>> Running 100x Loop with R DuckDB (dbConnect / COPY / SELECT)...\n"))
con <- DBI::dbConnect(duckdb::duckdb())
rss_start_duck <- get_rss_mb()
tmp_duck <- tempfile(fileext = ".parquet")
on.exit(unlink(tmp_duck), add = TRUE)

invisible(lapply(seq_len(n_iters), function(i) {
  duckdb::duckdb_register(con, "tmp_view", test_df)
  DBI::dbExecute(con, sprintf("COPY tmp_view TO '%s' (FORMAT PARQUET)", tmp_duck))
  duckdb::duckdb_unregister(con, "tmp_view")
  d <- DBI::dbGetQuery(con, sprintf("SELECT * FROM '%s'", tmp_duck))
  NULL
}))
gc(verbose = FALSE)
rss_end_duck <- get_rss_mb()
delta_duck <- rss_end_duck - rss_start_duck
DBI::dbDisconnect(con, shutdown = TRUE)
cat(sprintf("    DuckDB: Start = %.1f MB | End = %.1f MB | Delta = %+.1f MB\n\n",
            rss_start_duck, rss_end_duck, delta_duck))

# ------------------------------------------------------------------------------
# Test 3: fastduckdb Pure Engine Loop
# ------------------------------------------------------------------------------
cat(sprintf(">>> Running 100x Loop with fastduckdb (Rust Engine)...\n"))
rss_start_fast <- get_rss_mb()
tmp_fast <- tempfile(fileext = ".parquet")
on.exit(unlink(tmp_fast), add = TRUE)

invisible(lapply(seq_len(n_iters), function(i) {
  write_parquet_fast(test_df, tmp_fast, compression = "snappy")
  d <- read_parquet_fast(tmp_fast)
  NULL
}))
gc(verbose = FALSE)
rss_end_fast <- get_rss_mb()
delta_fast <- rss_end_fast - rss_start_fast
cat(sprintf("    fastduckdb: Start = %.1f MB | End = %.1f MB | Delta = %+.1f MB\n\n",
            rss_start_fast, rss_end_fast, delta_fast))

cat("================================================================================\n")
cat("                       RSS MEMORY GROWTH COMPARISON                             \n")
cat("================================================================================\n")
cat(sprintf("%-25s | %-12s | %-12s | %-12s\n", "Engine", "Start RSS", "End RSS", "Net Bloat"))
cat(paste(rep("-", 70), collapse = ""), "\n")
cat(sprintf("%-25s | %10.1f MB | %10.1f MB | %+10.1f MB\n", "Standard R saveRDS", rss_start_rds, rss_end_rds, delta_rds))
cat(sprintf("%-25s | %10.1f MB | %10.1f MB | %+10.1f MB\n", "DuckDB (R DBI)", rss_start_duck, rss_end_duck, delta_duck))
cat(sprintf("%-25s | %10.1f MB | %10.1f MB | %+10.1f MB\n", "fastduckdb (Rust)", rss_start_fast, rss_end_fast, delta_fast))
cat(paste(rep("-", 70), collapse = ""), "\n\n")

if (delta_fast <= delta_rds) {
  cat(sprintf("✓ SUCCESS: fastduckdb memory growth is controlled (%.1f MB bloat vs %.1f MB in standard R)!\n",
              delta_fast, delta_rds))
}
