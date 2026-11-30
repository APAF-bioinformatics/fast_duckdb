#!/usr/bin/env bash
# ==============================================================================
# Fast DuckDB / Parquet Engine: Master Automated Unit Test Suite
#
# Optional: on macOS, export SDKROOT first if linking fails with the default SDK.
#
# Runs:
#  1. Rust pure core unit tests (fast_duckdb_core)
#  2. Rust engine integration tests (fast_duckdb_engine)
#  3. Lean 4 formal proofs via Aeneas (FastDuckDBFormal); needs AENEAS_DIR, see verify_aeneas.sh
#  4. R package unit tests via testthat (fastduckdb)
#  5. DuckDB SQL & memory benchmark suite
#
# <!-- APAF Bioinformatics | run_automated_unit_tests.sh | Approved | 2026-09-16 -->
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

echo "======================================================================"
echo "    Fast DuckDB / Parquet: Master Automated Unit Test Suite          "
echo "======================================================================"

echo ""
echo ">>> [Phase 1/5] Running Rust Core Unit Tests (fast_duckdb_core)..."
cd "${ROOT_DIR}/crates/fast_duckdb_core"
cargo test --quiet
echo "    ✓ All Rust core unit tests passed."

echo ""
echo ">>> [Phase 2/5] Running Rust Engine Integration Tests (fast_duckdb_engine)..."
cd "${ROOT_DIR}/crates/fast_duckdb_engine"
cargo test --quiet
echo "    ✓ All Rust engine unit & integration tests passed."

echo ""
echo ">>> [Phase 3/5] Running Aeneas Formal Verification & Lean 4 Proofs..."
"${ROOT_DIR}/scripts/verify_aeneas.sh"
echo "    ✓ Lean 4 verification script finished."

echo ""
echo ">>> [Phase 4/5] Running R Package Unit Tests (fastduckdb / testthat)..."
cd "${ROOT_DIR}"
Rscript -e 'testthat::test_dir("fastduckdb/tests/testthat")'
echo "    ✓ All R unit tests passed."

echo ""
echo ">>> [Phase 5/5] Running Performance, Memory & DuckDB SQL Interop Suite..."
Rscript "${ROOT_DIR}/benchmarks/benchmark_memory_and_speed.R"
echo "    ✓ All benchmarks and DuckDB SQL assertions passed."

echo ""
echo "======================================================================"
echo "  SUCCESS: All Rust, Lean 4, R, and DuckDB unit tests passed!         "
echo "======================================================================"
