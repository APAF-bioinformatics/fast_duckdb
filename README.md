# fast_duckdb: High-Performance, Formally Verified DuckDB & Parquet Engine for R

[![APAF Bioinformatics](https://img.shields.io/badge/APAF-Bioinformatics-blue.svg)](references.md)
[![Lean 4 Verified](https://img.shields.io/badge/Formal%20Verification-Lean%204%20%7C%20Aeneas-brightgreen.svg)](references.md)
[![Rust](https://img.shields.io/badge/Rust-2021%20Edition-orange.svg)](references.md)
[![DOI](https://zenodo.org/badge/DOI/10.5281/zenodo.24682197.svg)](https://doi.org/10.5281/zenodo.24682197)

An independent columnar storage engine for R. Parquet reads, writes and multi-file stream filters run in
a parallel Rust engine (`arrow`/`parquet` crates via `extendr`), producing standard Parquet files that
DuckDB, Arrow and Spark read directly. Core algorithmic primitives are verified in Lean 4 via Aeneas.

---

## Repository Structure

```
fast_duckdb/
├── crates -> fastduckdb/src/rust/crates   # symlink; the crates live inside the R package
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
│   ├── tests/testthat/         # R unit & integration tests (7 files)
│   ├── vignettes/              # Intro vignette (Rmd and rendered HTML)
│   └── README.md               # Package documentation and full benchmark table
├── benchmarks/                 # Speed and RSS benchmarks against DuckDB (DBI)
├── notes/                      # Optimisation log
├── scripts/                    # Build, test, and formal verification runners
└── references.md               # Registry of all external dependencies and URLs
```

`fast_duckdb_core` is the Aeneas verification target; its partition primitives are used by the
writer for row-group and slice ranges. The crates sit inside the R package so that
`R CMD build` includes those local crates in the source tarball. External Rust
dependencies are not in the tarball: a build from a source checkout fetches the
crates fixed in `Cargo.lock` from crates.io. For the published 0.2.0 Linux x86_64
build, use the [version-specific installation guide](docs/install-fastduckdb-0.2.0.md)
and installer attached to the v0.2.0 release. The root `crates` symlink keeps the
original paths working.

---

## Key Features

- **No Dependency on the R DuckDB / Arrow Packages for Parquet I/O**: reading, writing and stream filtering run in a self-contained Rust engine compiled into the package via `extendr`. `duckdb`, `DBI`, `arrow` and `nanoarrow` are only suggested; the optional query interface (`open_query_fast()` and related functions, Linux x86_64 only) needs `duckdb` 1.5.5, `arrow` and `nanoarrow` (`fastduckdb/R/query.R`).
- **Parallel, Low-Copy I/O**:
  - *Writes*: numeric columns are handed to the encoder without copying; each (row group, column) job builds and compresses its own data on a worker thread, including string copies and `NA` scans.
  - *Reads*: row groups (and column groups within them) are decoded in parallel straight into preallocated R vectors, with nulls patched 64 bits at a time.
- **Lazy Strings**: plain string columns are returned as ALTREP character vectors backed by the decoded Arrow buffers; R strings are created only when used. Subsetting (`x[i]`, `df[rows, ]`) keeps them lazy, and `write_parquet_fast()` writes them straight from Arrow, so read → filter → write pipelines never build R strings. Dictionary-encoded strings are converted once per distinct value.
- **Filter Pushdown**: `read_parquet_fast(filter = list(col = c(lo, hi)))` skips row groups using min/max statistics and filters rows in Rust before anything is allocated in R.
- **Multi-File Reads**: a vector of files or a directory is read into one data.frame in a single parallel pass (no `rbind`).
- **Fork-Safe Worker Pool**: one persistent thread pool per process; safe inside `parallel::mclapply` children.
- **Adaptive Encoding**: dictionary encoding is skipped for float/timestamp columns and for string/integer columns whose estimated dictionary would overflow the page limit.
- **Metadata Cache**: Parquet footers are cached per file version (path, size, mtime, inode) for fast repeated reads.
- **Type Fidelity**: round-trips factors (with level order), `Date`, `POSIXct` (with time zone) and `integer64`; reads DuckDB/Arrow narrow integers, floats, decimals, dates, timestamps and dictionary columns. Unsupported types raise an error.
- **Safe Writes & Filters**: output is written to a temporary file and renamed into place; stream filters refuse to overwrite their inputs and reject mismatched schemas.
- **Formally Verified Core**: 25 Lean 4 theorems cover bitmap sizing, overflow-free chunk counting, chunk bounds, schema tags and dictionary heuristics with zero axiom leaks; the writer uses the verified partition primitives for row-group and slice ranges. Performance ideas are vetted in Lean before implementation (`formal/Vetting/`).
- **Loop-Free R**: R code follows functional standards (`lapply` / `purrr`).

---

## Usage

```r
library(fastduckdb)

write_parquet_fast(df, "data.parquet", compression = "zstd",    # or "snappy", "lz4", "gzip", "none"
                   row_group_size = 262144L, n_threads = 0L)   # 0 = all cores

df  <- read_parquet_fast("data.parquet")                         # lazy strings by default
sub <- read_parquet_fast("data.parquet", columns = c("id", "score"))
hit <- read_parquet_fast("data.parquet", filter = list(score = c(50, Inf)))
all <- read_parquet_fast("results/")                             # every .parquet file below results/
eag <- read_parquet_fast("data.parquet", lazy_strings = FALSE)   # materialise strings now

parquet_schema_fast("data.parquet")
stream_parquet_filter_fast(c("a.parquet", "b.parquet"), "kept.parquet",
                           filter_col = "score", min_val = 50)
clear_parquet_cache()
```

---

## Performance

Fresh R process per case, median of 5 runs, snappy compression, 10-core Apple Silicon Mac,
DuckDB 1.4.4 via `duckdb_register()` + `COPY` (write) and `dbGetQuery()` (read). "+MB" is peak
resident memory above the process baseline.

| Task | `fastduckdb` | DuckDB (DBI) |
| :--- | :--- | :--- |
| Write 2M rows × 5 numeric cols | **0.037 s** (+72 MB) | 0.154 s (+68 MB) |
| Read 2M rows × 5 numeric cols | **0.024 s** (+123 MB) | 0.038 s (+228 MB) |
| Write 1M rows × 4 text cols | **0.039 s** (+90 MB) | 0.132 s (+104 MB) |
| Read 1M rows × 4 text cols (lazy) | **0.018 s** (+118 MB) | 0.143 s (+346 MB) |
| … and touch every string | **0.127 s** (+245 MB) | 0.192 s (+359 MB) |
| Write 50k rows × 200 cols | **0.030 s** (+137 MB) | 0.169 s (+532 MB) |
| Read 50k rows × 200 cols | **0.026 s** (+436 MB) | 0.056 s (+426 MB) |
| Read 2 of 200 cols | **0.001 s** | 0.001 s |
| 30 × write+read of 1M text rows | **4.9 s**, RSS 399 MB | 9.8 s, RSS 563 MB |
| 200 × write+read of 5k rows | **0.25 s** | 0.50 s |
| Read → `df[rows, ]` → write, 1M text rows | **0.060 s** (eager strings 0.203 s) | 0.255 s |
| 5% id range of 2M rows via `filter` | **0.004 s** (read-then-filter 0.048 s) | 0.011 s (SQL `WHERE`) |
| 1% filter on 50k rows × 200 cols | **0.009 s** | 0.038 s (SQL `WHERE`) |
| Half of 1M text rows via `filter` | **0.037 s** (read-then-filter 0.169 s) | 0.067 s (SQL `WHERE`) |
| 10 files × 100k rows | **0.024 s** lazy / 0.081 s eager (`lapply`+`rbind` 0.311 s) | 0.165 s (glob) |
| Stream-filter 10 files, keep half | **0.032 s**, peak 234 MB | — |

Timings vary with machine load and disk throughput; full details and memory notes are in
[fastduckdb/README.md](fastduckdb/README.md). Reproduce with the scripts in [`benchmarks/`](benchmarks/).

---

## Quick Start

### 1. Build and Test the Rust Crates

```bash
cargo test --workspace
```

Requires Rust ≥ 1.88. On macOS, if linking fails with `unknown architecture` (a
CommandLineTools SDK newer than the linker), point `SDKROOT` at an older SDK
(`export SDKROOT=<path to an older MacOSX*.sdk>`). The published build and the installation
guide are for Linux x86_64 only.

### 2. Run Formal Verification (Lean 4 + Aeneas)

```bash
AENEAS_DIR=/path/to/aeneas ./scripts/verify_aeneas.sh
```

`AENEAS_DIR` is a built Aeneas checkout (the script uses `charon/bin/charon`, `bin/aeneas` and
`backends/lean` below it) and the script also needs `opam` and `lake`; see `scripts/verify_aeneas.sh`.

### 3. Install the R Package

For the published **0.2.0 Linux x86_64** package, follow the
[clean-install guide](docs/install-fastduckdb-0.2.0.md). Download the verified
source archive and version-specific installer from the v0.2.0 release, then run
the installer with a fresh build directory and separate R library. It fetches
locked Rust dependencies before the package's offline compilation. Plain
`R CMD INSTALL` on the untouched 0.2.0 archive is insufficient on a clean machine.
From a source checkout of the current `main` branch, `R CMD INSTALL fastduckdb`
fetches the crates fixed in `Cargo.lock` online when no vendored sources are present.

### 4. Run Automated R Unit Tests

```bash
./scripts/run_automated_unit_tests.sh
```

### 5. Randomised and GC Stress Checks

```bash
Rscript scripts/fuzz_roundtrip.R 1 25     # seed, iterations; exits non-zero on any mismatch
Rscript scripts/gc_torture_check.R        # R-API paths under gctorture()
```

### 6. View Package Documentation & Vignette

See [fastduckdb/README.md](fastduckdb/README.md) and [fastduckdb/vignettes/fastduckdb-intro.Rmd](fastduckdb/vignettes/fastduckdb-intro.Rmd).

---

## Licence

MIT, see [`LICENSE`](LICENSE). Third-party files and dependencies keep their own licences; see
[`THIRD_PARTY_NOTICES`](THIRD_PARTY_NOTICES).

---

## References

All external resources, repositories, and specifications are catalogued in [`references.md`](references.md).

<!-- APAF Bioinformatics | README.md | Approved | 2026-09-17 -->
