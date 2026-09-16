#!/usr/bin/env Rscript
# ==============================================================================
# gctorture() check for the R-API code paths (lazy strings, dictionary strings, factors,
# subsetting, lazy rewrites, filtered multi-file reads). Every allocation triggers a GC,
# so unprotected objects fail fast. Usage: Rscript scripts/gc_torture_check.R
#
# <!-- APAF Bioinformatics | gc_torture_check.R | Approved | 2026-09-17 -->
# ==============================================================================
suppressPackageStartupMessages(library(fastduckdb))
st <- fastduckdb:::lazy_string_state_rust
n <- 300
df <- data.frame(
  id = seq_len(n),
  s = ifelse(seq_len(n) %% 7 == 0, NA, paste0("v", seq_len(n) %% 11)),
  u = paste0(strrep("x", 5000), seq_len(n), "_é"),
  f = factor(ifelse(seq_len(n) %% 5 == 0, NA, paste0("g", seq_len(n) %% 3)), levels = c("g2", "g1", "g0", "z")),
  d = as.Date("2020-01-01") + seq_len(n),
  stringsAsFactors = FALSE
)
f <- tempfile(fileext = ".parquet"); g <- tempfile(fileext = ".parquet")
write_parquet_fast(df, f, row_group_size = 300L)
gctorture(TRUE)
a <- read_parquet_fast(f)
b <- read_parquet_fast(f, lazy_strings = FALSE)
sub <- a[a$id %% 2 == 0, ]
x <- a$u[c(3, NA, 1, 400)]
write_parquet_fast(sub, g, row_group_size = 50L)
c2 <- read_parquet_fast(c(f, g), filter = list(id = c(10, 200)))
gctorture(FALSE)
stopifnot(identical(a, df), identical(b, df), identical(x, df$u[c(3, NA, 1, 400)]))
exp <- df[df$id %% 2 == 0, ]; rownames(exp) <- NULL
stopifnot(identical(read_parquet_fast(g), exp))
both <- rbind(df, exp); both <- both[both$id >= 10 & both$id <= 200, ]; rownames(both) <- NULL
stopifnot(identical(c2, both))
cat("gctorture checks passed; lazy state of u:", st(a$u), "\n")
