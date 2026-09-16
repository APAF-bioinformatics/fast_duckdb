# fast_duckdb: High-Performance, Formally Verified DuckDB & Parquet Engine for R

[![APAF Bioinformatics](https://img.shields.io/badge/APAF-Bioinformatics-blue.svg)](references.md)
[![Lean 4 Verified](https://img.shields.io/badge/Formal%20Verification-Lean%204%20%7C%20Aeneas-brightgreen.svg)](references.md)
[![Rust](https://img.shields.io/badge/Rust-2021%20Edition-orange.svg)](references.md)

An independent columnar storage engine for R. Parquet reads, writes and multi-file stream filters run in
a parallel Rust engine (`arrow`/`parquet` crates via `extendr`), producing standard Parquet files that
DuckDB, Arrow and Spark read directly. Core algorithmic primitives are verified in Lean 4 via Aeneas.

---

## Repository Structure

```
fast_duckdb/
├── crates/
│   ├── fast_duckdb_core/       # Pure algorithmic primitives (Aeneas verification target)
│   │   ├── src/bitmap.rs       # Null bitmap packing
│   │   ├── src/partition.rs    # Chunk partitioning & range bounds
│   │   ├── src/schema.rs       # Arrow / Parquet type tag mapping
│   │   └── src/dictionary.rs   # Dictionary encoding heuristics
│   └── fast_duckdb_engine/     # Native engine built on the arrow & parquet crates
│       ├── src/reader.rs       # Projection pushdown, read plans, metadata cache
│       ├── src/writer.rs       # Parallel row-group/column encoder, atomic writes
│       └── src/stream.rs       # Multi-file stream filter (columns matched by name)
├── formal/
│   └── FastDuckDBFormal/       # Lean 4 formal verification suite
│       └── Generated/
│           ├── FastDuckdbCore.lean        # Aeneas translation of the pure Rust core
│           └── FastDuckdbCoreProofs.lean  # Machine-checked theorems (zero 'sorry')
├── fastduckdb/                 # R package with extendr bindings
│   ├── R/                      # R wrappers (read, write, stream, schema, cache)
│   ├── src/rust/src/
│   │   ├── lib.rs              # Exported extendr functions
│   │   ├── read.rs             # Parallel Parquet -> data.frame reader
│   │   ├── write.rs            # data.frame -> Parquet (per-row-group column building)
│   │   └── lazy_strings.rs     # ALTREP lazy character vectors backed by Arrow
│   ├── tests/testthat/         # ~120 unit & integration assertions
│   ├── vignettes/              # Intro vignette (Rmd and rendered HTML)
│   └── README.md               # Package documentation and full benchmark table
├── benchmarks/                 # Speed and RSS benchmarks against DuckDB (DBI)
├── notes/                      # Audit reports and optimisation notes
├── scripts/                    # Build, test, and formal verification runners
└── references.md               # Registry of all external dependencies and URLs
```

`fast_duckdb_core` is the Aeneas verification target; the I/O hot paths live in
`fast_duckdb_engine` and the R binding and do not call it.

---

## Key Features

- **No Dependency on the R DuckDB / Arrow Packages**: A self-contained Rust engine compiled into the package via `extendr` (`duckdb`, `DBI` and `arrow` are only suggested for tests).
- **Parallel, Low-Copy I/O**:
  - *Writes*: numeric columns are handed to the encoder without copying; each (row group, column) job builds and compresses its own data on a worker thread, including string copies and `NA` scans.
  - *Reads*: row groups (and column groups within them) are decoded in parallel straight into preallocated R vectors, with nulls patched 64 bits at a time.
- **Lazy Strings**: plain string columns are returned as ALTREP character vectors backed by the decoded Arrow buffers; R strings are created only when used. Dictionary-encoded strings are converted once per distinct value.
- **Adaptive Encoding**: dictionary encoding is skipped for float/timestamp columns and for string/integer columns whose estimated dictionary would overflow the page limit.
- **Metadata Cache**: Parquet footers are cached per file version (path, size, mtime, inode) for fast repeated reads.
- **Type Fidelity**: round-trips factors (with level order), `Date`, `POSIXct` (with time zone) and `integer64`; reads DuckDB/Arrow narrow integers, floats, decimals, dates, timestamps and dictionary columns. Unsupported types raise an error.
- **Safe Writes & Filters**: output is written to a temporary file and renamed into place; stream filters refuse to overwrite their inputs and reject mismatched schemas.
- **Formally Verified Core**: 25 Lean 4 theorems cover bitmap sizing, overflow-free chunk counting, chunk bounds, schema tags and dictionary heuristics with zero axiom leaks.
- **Loop-Free R**: R code follows functional standards (`lapply` / `purrr`).

---

## Usage

```r
library(fastduckdb)

write_parquet_fast(df, "data.parquet", compression = "zstd",
                   row_group_size = 262144L, n_threads = 0L)   # 0 = all cores

df  <- read_parquet_fast("data.parquet")                         # lazy strings by default
sub <- read_parquet_fast("data.parquet", columns = c("id", "score"))
eag <- read_parquet_fast("data.parquet", lazy_strings = FALSE)   # materialise strings now

parquet_schema_fast("data.parquet")
stream_parquet_filter_fast(c("a.parquet", "b.parquet"), "kept.parquet",
                           filter_col = "score", min_val = 50)
clear_parquet_cache()
```

---

## Performance

Fresh R process per case, median of 5 runs, snappy compression, 10-core Apple Silicon Mac,
DuckDB 1.4.4 via `duckdb_register()` + `COPY` (write) and `dbGetQuery()` (read):

| Task | `fastduckdb` | DuckDB (DBI) |
| :--- | :--- | :--- |
| Write 2M rows × 5 numeric cols | **0.17 s** | 0.30 s |
| Read 2M rows × 5 numeric cols | **0.032 s** | 0.044 s |
| Write 1M rows × 4 text cols | **0.074 s** | 0.165 s |
| Read 1M rows × 4 text cols (lazy) | **0.024 s** | 0.204 s |
| … and touch every string | **0.145 s** | 0.251 s |
| Write 50k rows × 200 cols | **0.27 s** | 0.41 s |
| Read 50k rows × 200 cols | **0.042 s** | 0.066 s |
| Read 2 of 200 cols | **0.001 s** | 0.004 s |

Peak memory is lower than DuckDB for reads and for wide writes, and higher for numeric/text-heavy
writes. Timings were taken on a heavily loaded machine, so treat them as relative. Full results and
memory figures: [fastduckdb/README.md](fastduckdb/README.md). Reproduce with the scripts in
[`benchmarks/`](benchmarks/).

---

## Quick Start

### 1. Build and Test the Rust Crates

```bash
export SDKROOT=$(xcrun --show-sdk-path)
cargo test --workspace
```

Requires Rust ≥ 1.88. On macOS, if linking fails with `unknown architecture` (a CommandLineTools SDK
newer than the linker), point `SDKROOT` at an older SDK, e.g.
`/Library/Developer/CommandLineTools/SDKs/MacOSX26.5.sdk`.

### 2. Run Formal Verification (Lean 4 + Aeneas)

```bash
./scripts/verify_aeneas.sh
```

### 3. Install the R Package

```bash
R CMD INSTALL fastduckdb
```

### 4. Run Automated R Unit Tests

```bash
./scripts/run_automated_unit_tests.sh
```

### 5. View Package Documentation & Vignette

See [fastduckdb/README.md](fastduckdb/README.md) and [fastduckdb/vignettes/fastduckdb-intro.Rmd](fastduckdb/vignettes/fastduckdb-intro.Rmd).

---

## References

All external resources, repositories, and specifications are catalogued in [`references.md`](references.md).

<!-- APAF Bioinformatics | README.md | Approved | 2026-09-17 -->
