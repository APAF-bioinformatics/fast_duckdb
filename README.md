# fast_duckdb: High-Performance, Formally Verified DuckDB & Parquet Engine for R

[![APAF Bioinformatics](https://img.shields.io/badge/APAF-Bioinformatics-blue.svg)](references.md)
[![Lean 4 Verified](https://img.shields.io/badge/Formal%20Verification-Lean%204%20%7C%20Aeneas-brightgreen.svg)](references.md)
[![Rust](https://img.shields.io/badge/Rust-2021%20Edition-orange.svg)](references.md)

An independent, zero-overhead columnar storage and serialization engine for R. Solves R's heap fragmentation and Garbage Collection (GC) degradation by offloading Parquet read, write, and stream filtering operations to a native Rust engine verified in Lean 4 via Aeneas.

---

## Repository Structure

```
fast_duckdb/
├── crates/
│   ├── fast_duckdb_core/       # Pure algorithmic primitives (no OS/std deps, Aeneas target)
│   │   ├── src/bitmap.rs       # Null bitmap packing & SIMD masks
│   │   ├── src/partition.rs    # Monotonic chunk partitioning & range bounds
│   │   ├── src/schema.rs       # Arrow / Parquet type tag mapping
│   │   └── src/dictionary.rs   # String dictionary encoding & interning
│   └── fast_duckdb_engine/     # Native engine built on arrow & parquet crates
│       ├── src/reader.rs       # Projection pushdown & vectorized decoding
│       ├── src/writer.rs       # Zero-clone Parquet table writer
│       └── src/stream.rs       # In-memory RAII multi-file stream filter
├── formal/
│   └── FastDuckDBFormal/       # Lean 4 formal verification suite
│       └── Generated/
│           ├── FastDuckdbCore.lean        # Aeneas translation of pure Rust core
│           └── FastDuckdbCoreProofs.lean  # 12 machine-checked theorems (zero 'sorry')
├── fastduckdb/                 # Complete R package with extendr FFI bindings
│   ├── R/                      # High-level R wrappers (read, write, stream, schema)
│   ├── src/                    # extendr C/Rust bridge
│   ├── tests/testthat/         # 62 unit & integration test assertions
│   ├── vignettes/              # Intro vignette (Rmd and rendered HTML)
│   └── README.md               # Package-specific documentation
├── benchmarks/                 # Automated performance & memory RSS benchmarks
├── scripts/                    # Build, test, and formal verification runners
└── references.md               # Registry of all external dependencies and URLs
```

---

## Key Features

- **No Reliance on Heavy R DuckDB / Arrow Packages**: Fully self-contained Rust engine compiling directly to native dynamic libraries via `extendr`.
- **Formally Verified**: 12 Lean 4 theorems verify bit manipulation correctness, chunk bounds, schema inversion, and dictionary interning soundness.
- **Solves R Heap Fragmentation**: RAII deterministic memory reclamation eliminates R GC mark-and-sweep churn.
- **3.0x Lower Memory Growth**: Process RSS expands by only +32.5 MB over 100 iterations (vs +96.2 MB in DuckDB and +53.1 MB in `saveRDS`).
- **1.5x Lower Latency**: 5.5 ms micro-batch round-trip time vs 8.1 ms in DuckDB.
- **100% Loop-Free R**: Strictly compliant with functional R programming standards (`purrr` and `lapply`).

---

## Quick Start

### 1. Build and Test Core Crates

```bash
export SDKROOT=$(xcrun --show-sdk-path)
cargo test --all
```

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

<!-- APAF Bioinformatics | README.md | Approved | 2026-09-16 -->
