## ----include = FALSE----------------------------------------------------------
knitr::opts_chunk$set(
  collapse = TRUE,
  comment = "#>"
)


## ----setup--------------------------------------------------------------------
library(fastduckdb)


## ----write_basic--------------------------------------------------------------
df <- data.frame(
  sample_id = sprintf("SMP_%04d", 1:5),
  concentration = c(12.5, 99.8, NA, 45.2, 78.1),
  replicate = 1:5,
  is_valid = c(TRUE, TRUE, FALSE, TRUE, TRUE),
  stringsAsFactors = FALSE
)

tmp_file <- tempfile(fileext = ".parquet")
n_rows <- write_parquet_fast(df, tmp_file, compression = "snappy")
cat("Rows written:", n_rows, "\n")


## ----read_basic---------------------------------------------------------------
df_read <- read_parquet_fast(tmp_file)
print(df_read)


## ----projection---------------------------------------------------------------
# Read only the 'sample_id' and 'concentration' columns
df_subset <- read_parquet_fast(tmp_file, columns = c("sample_id", "concentration"))
print(df_subset)


## ----filter-------------------------------------------------------------------
high <- read_parquet_fast(tmp_file, filter = list(concentration = c(50, Inf)))
print(high)


## ----multifile----------------------------------------------------------------
parts_dir <- tempfile("parts")
dir.create(parts_dir)
invisible(lapply(1:3, function(i) {
  write_parquet_fast(df[df$replicate %% 3 == i - 1, ], file.path(parts_dir, sprintf("part-%d.parquet", i)))
}))
combined <- read_parquet_fast(parts_dir)
nrow(combined)
unlink(parts_dir, recursive = TRUE)


## ----schema-------------------------------------------------------------------
schema <- parquet_schema_fast(tmp_file)
print(schema)


## ----stream_filter------------------------------------------------------------
# Create two chunk files using functional lapply (zero imperative loops)
f1 <- tempfile(fileext = ".parquet")
f2 <- tempfile(fileext = ".parquet")
f_out <- tempfile(fileext = ".parquet")

chunk_a <- data.frame(intensity = c(10.5, 95.0, 120.0), tag = c("a", "b", "c"))
chunk_b <- data.frame(intensity = c(15.0, 200.0, 45.0), tag = c("d", "e", "f"))

write_parquet_fast(chunk_a, f1)
write_parquet_fast(chunk_b, f2)

# Stream, filter (intensity >= 50.0), and merge in Rust
retained_rows <- stream_parquet_filter_fast(
  input_paths = c(f1, f2),
  output_path = f_out,
  filter_col = "intensity",
  min_val = 50.0
)

cat("Retained rows in filtered stream:", retained_rows, "\n")
df_filtered <- read_parquet_fast(f_out)
print(df_filtered)

# Clean up
unlink(c(tmp_file, f1, f2, f_out))


## ----duckdb_sql---------------------------------------------------------------
if (requireNamespace("duckdb", quietly = TRUE) && requireNamespace("DBI", quietly = TRUE)) {
  con <- DBI::dbConnect(duckdb::duckdb())
  
  # Create a test file
  test_path <- tempfile(fileext = ".parquet")
  write_parquet_fast(data.frame(val = rnorm(1000), grp = sample(c("A", "B"), 1000, replace = TRUE)), test_path)
  
  # Direct SQL query on the Parquet file
  query <- sprintf("SELECT grp, count(*) as n, avg(val) as mean_val FROM '%s' GROUP BY grp", test_path)
  summary_stats <- DBI::dbGetQuery(con, query)
  print(summary_stats)
  
  DBI::dbDisconnect(con, shutdown = TRUE)
  unlink(test_path)
}

