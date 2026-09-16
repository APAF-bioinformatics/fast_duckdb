#!/usr/bin/env Rscript
# ==============================================================================
# Randomised round-trip checks for fastduckdb.
#
# Usage: Rscript scripts/fuzz_roundtrip.R <seed> <iterations>
# Writes random tables (mixed types, NA/NaN/Inf, Unicode, factors, dates) with random
# codecs, row-group sizes and thread counts, then checks read-back, filtered reads, lazy
# string subsetting, lazy rewrites and multi-file reads against base R. Failing cases are
# saved as fuzz_fail_<n>.rds in /private/tmp/claude-502/-Users-ignatiuspang-Workings-2026-fast-duckdb/d916f564-bbd3-4c61-bec2-170759df264b/scratchpad (or the working directory).
#
# <!-- APAF Bioinformatics | fuzz_roundtrip.R | Approved | 2026-09-17 -->
# ==============================================================================
suppressPackageStartupMessages(library(fastduckdb))
set.seed(as.integer(commandArgs(TRUE)[1]))
iters <- as.integer(commandArgs(TRUE)[2])
dir <- tempfile("fuzz"); dir.create(dir)
na_some <- function(x, p) { if (length(x)) x[runif(length(x)) < p] <- NA; x }
make_df <- function(n) {
  p <- sample(c(0, 0.01, 0.3, 1), 1)
  pool <- paste0(sample(c("a", "é", "日本", "🦆", "x"), 50, TRUE), seq_len(50))
  data.frame(
    i = na_some(sample.int(1e6, n, TRUE), p),
    d = na_some(c(NaN, Inf, rnorm(max(n - 2, 0)))[seq_len(n)], p),
    b = na_some(runif(n) > 0.5, p),
    s = na_some(if (n == 0) character(0) else if (runif(1) < 0.5) sample(pool, n, TRUE) else paste0("u", seq_len(n), sample(pool, n, TRUE)), p),
    f = na_some(factor(sample(c("lo", "mid", "hi"), n, TRUE), levels = c("hi", "mid", "lo", "unused")), p),
    dt = na_some(as.Date("2000-01-01") + sample.int(9000, n, TRUE), p),
    ts = na_some(as.POSIXct("2020-01-01", tz = sample(c("UTC", "Australia/Sydney", "America/New_York"), 1)) +
                   round(runif(n, -1e8, 1e8), 3), p),
    id = seq_len(n),
    stringsAsFactors = FALSE
  )
}
fails <- 0
# Exact comparison, except POSIXct values which are stored with microsecond resolution.
same <- function(a, b) {
  if (!identical(names(a), names(b)) || !identical(attributes(a)[c("names", "row.names", "class")],
                                                   attributes(b)[c("names", "row.names", "class")])) return(FALSE)
  all(vapply(names(a), function(k) {
    x <- a[[k]]; y <- b[[k]]
    if (inherits(x, "POSIXct")) {
      sorted <- function(v) { at <- attributes(v); at[order(names(at))] }
      identical(sorted(x), sorted(y)) && identical(is.na(x), is.na(y)) &&
        all(abs(unclass(x) - unclass(y)) < 1e-6, na.rm = TRUE)
    } else identical(x, y)
  }, TRUE))
}
check <- function(ok, what, a = NULL, b = NULL) {
  if (isTRUE(ok)) return(invisible())
  fails <<- fails + 1
  cat("FAIL:", what, "\n")
  if (!is.null(a)) {
    print(all.equal(a, b))
    saveRDS(list(a = a, b = b), file.path(Sys.getenv("SP", "."), paste0("fuzz_fail_", fails, ".rds")))
  }
}
invisible(lapply(seq_len(iters), function(it) {
  n <- sample(c(0, 1, 7, 1000, 70000, 300000), 1)
  df <- make_df(n)
  rg <- sample(c(1000L, 4096L, 65536L, 262144L), 1)
  th <- sample(c(0L, 1L, 2L, 7L), 1)
  lazy <- runif(1) < 0.7
  f <- file.path(dir, sprintf("f%d.parquet", it))
  write_parquet_fast(df, f, compression = sample(c("snappy", "lz4", "zstd", "none"), 1), row_group_size = rg, n_threads = th)
  back <- read_parquet_fast(f, n_threads = th, lazy_strings = lazy)
  check(same(back, df), sprintf("roundtrip n=%d rg=%d th=%d lazy=%s", n, rg, th, lazy), back, df)
  if (n > 0) {
    lo <- sample(df$id, 1); hi <- lo + sample(c(0, 10, n %/% 3), 1)
    lo2 <- stats::quantile(df$d[is.finite(df$d)], 0.9, names = FALSE)
    if (is.na(lo2)) lo2 <- 0
    keep <- df$id >= lo & df$id <= hi & !is.na(df$d) & !is.nan(df$d) & df$d >= lo2
    want <- df[keep, ]; rownames(want) <- NULL
    got <- read_parquet_fast(f, filter = list(id = c(lo, hi), d = c(lo2, Inf)), n_threads = th, lazy_strings = lazy)
    check(same(got, want), sprintf("filter n=%d rg=%d th=%d", n, rg, th))
    idx <- sample(c(seq_len(n), NA, 0L, n + 5L), min(n, 500), TRUE)
    lz <- read_parquet_fast(f, columns = "s", n_threads = th)$s
    check(identical(lz[idx], df$s[idx]), sprintf("subset n=%d", n))
    sub <- back[back$id %% 3 == 0, ]; rownames(sub) <- NULL
    g <- file.path(dir, sprintf("g%d.parquet", it))
    write_parquet_fast(sub, g, row_group_size = rg)
    exp <- df[df$id %% 3 == 0, ]; rownames(exp) <- NULL
    rr <- read_parquet_fast(g, lazy_strings = FALSE)
    check(same(rr, exp), sprintf("lazy rewrite n=%d", n), rr, exp)
    out <- file.path(dir, sprintf("s%d.parquet", it))
    kept <- stream_parquet_filter_fast(c(f, g), out, "d", lo2, max_val = lo2 + 1, n_threads = th)
    both_df <- rbind(df, exp)
    want_s <- both_df[!is.na(both_df$d) & !is.nan(both_df$d) & both_df$d >= lo2 & both_df$d <= lo2 + 1, ]
    rownames(want_s) <- NULL
    got_s <- read_parquet_fast(out, lazy_strings = FALSE)
    check(kept == nrow(want_s) && same(got_s, want_s), sprintf("stream n=%d", n), got_s, want_s)
    unlink(out)
    both <- read_parquet_fast(c(f, g), n_threads = th, lazy_strings = lazy)
    exp2 <- rbind(df, exp); rownames(exp2) <- NULL
    check(same(both, exp2), sprintf("multi n=%d", n))
    unlink(g)
  }
  unlink(f)
  invisible(gc(verbose = FALSE))
}))
unlink(dir, recursive = TRUE)
cat("fuzz seed", commandArgs(TRUE)[1], "iterations", iters, "failures", fails, "\n")
if (fails > 0) quit(status = 1)
