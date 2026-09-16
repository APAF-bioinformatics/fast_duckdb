#!/usr/bin/env Rscript
# ==============================================================================
# RSS Memory Stability Benchmark: fastduckdb vs saveRDS vs DuckDB
#
# Each engine runs in its own fresh R process. Running engines one after another
# in a single process biases the result: later engines start with pages the
# allocator already holds, so their "growth" looks smaller than it is.
#
# <!-- APAF Bioinformatics | benchmark_rss_memory.R | Approved | 2026-09-17 -->
# ==============================================================================

args <- commandArgs(trailingOnly = TRUE)

get_rss_mb <- function() {
  as.numeric(system(sprintf("ps -o rss= -p %d", Sys.getpid()), intern = TRUE)) / 1024
}

make_data <- function(n_rows = 50000L) {
  set.seed(42)
  data.frame(
    id = seq_len(n_rows),
    val1 = rnorm(n_rows),
    val2 = runif(n_rows),
    tag = sprintf("TAG_%05d", sample(1:5000, n_rows, replace = TRUE)),
    flag = sample(c(TRUE, FALSE), n_rows, replace = TRUE),
    stringsAsFactors = FALSE
  )
}

# Child mode: run one engine and print "engine,start,end,peak_during,seconds".
run_engine <- function(engine, n_iters = 100L) {
  suppressPackageStartupMessages({
    library(fastduckdb)
    library(duckdb)
    library(DBI)
  })
  test_df <- make_data()
  tmp <- tempfile(fileext = if (engine == "rds") ".rds" else ".parquet")
  con <- DBI::dbConnect(duckdb::duckdb())
  step <- switch(engine,
    rds = function() {
      saveRDS(test_df, tmp)
      readRDS(tmp)
    },
    duckdb = function() {
      duckdb::duckdb_register(con, "tmp_view", test_df)
      DBI::dbExecute(con, sprintf("COPY tmp_view TO '%s' (FORMAT PARQUET)", tmp))
      duckdb::duckdb_unregister(con, "tmp_view")
      DBI::dbGetQuery(con, sprintf("SELECT * FROM '%s'", tmp))
    },
    fastduckdb = function() {
      write_parquet_fast(test_df, tmp)
      read_parquet_fast(tmp)
    }
  )
  invisible(step()) # warm-up so one-time initialisation is not counted as growth
  invisible(gc())
  rss_start <- get_rss_mb()
  elapsed <- system.time(
    trace <- vapply(seq_len(n_iters), function(i) {
      invisible(step())
      get_rss_mb()
    }, numeric(1))
  )[["elapsed"]]
  invisible(gc())
  rss_end <- get_rss_mb()
  DBI::dbDisconnect(con, shutdown = TRUE)
  unlink(tmp)
  cat(sprintf("RESULT,%s,%.1f,%.1f,%.1f,%.2f\n", engine, rss_start, rss_end, max(trace), elapsed))
}

if (length(args) == 1) {
  run_engine(args[1])
  quit(save = "no")
}

script <- sub("^--file=", "", grep("^--file=", commandArgs(FALSE), value = TRUE))
engines <- c("rds", "duckdb", "fastduckdb")
labels <- c(rds = "Standard R saveRDS", duckdb = "DuckDB (R DBI)", fastduckdb = "fastduckdb (Rust)")

cat("================================================================================\n")
cat("   RSS MEMORY GROWTH: 100 write+read cycles of 50,000 rows, one process each   \n")
cat("================================================================================\n")
rows <- lapply(engines, function(engine) {
  out <- system2(file.path(R.home("bin"), "Rscript"), c(script, engine), stdout = TRUE)
  fields <- strsplit(grep("^RESULT", out, value = TRUE), ",")[[1]]
  as.numeric(fields[3:6])
})
cat(sprintf("%-22s | %10s | %10s | %10s | %10s | %8s\n", "Engine", "Start", "End", "Peak", "Growth", "Time"))
cat(paste(rep("-", 84), collapse = ""), "\n")
invisible(Map(function(engine, r) {
  cat(sprintf("%-22s | %7.1f MB | %7.1f MB | %7.1f MB | %+7.1f MB | %6.2f s\n",
              labels[[engine]], r[1], r[2], r[3], r[2] - r[1], r[4]))
}, engines, rows))
