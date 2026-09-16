#!/usr/bin/env bash
# ==============================================================================
# Fast DuckDB / Parquet Core: Automated Aeneas Formal Verification Pipeline
# 
# 1. Tests pure Rust algorithmic core
# 2. Extracts LLBC with Charon
# 3. Translates LLBC to Lean 4 with Aeneas
# 4. Compiles generated Lean 4 definitions
# 5. Verifies machine-checked formal proofs
#
# <!-- APAF Bioinformatics | verify_aeneas.sh | Approved | 2026-09-16 -->
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

echo "=== Stage 1: Testing Pure Rust Algorithmic Core ==="
export SDKROOT=/Library/Developer/CommandLineTools/SDKs/MacOSX26.5.sdk
cd "${ROOT_DIR}/crates/fast_duckdb_core"
cargo test --quiet

echo "=== Stage 2: Extracting LLBC with Charon ==="
"/Users/ignatiuspang/Workings/2026/FrankOligo/tools/aeneas/charon/bin/charon" cargo --preset aeneas

echo "=== Stage 3: Translating LLBC to Lean 4 with Aeneas ==="
eval $(/opt/homebrew/bin/opam env --switch=5.3.0)
mkdir -p "${ROOT_DIR}/formal/FastDuckDBFormal/Generated"
"/Users/ignatiuspang/Workings/2026/FrankOligo/tools/aeneas/bin/aeneas" -backend lean \
  "${ROOT_DIR}/fast_duckdb_core.llbc" \
  -dest "${ROOT_DIR}/formal/FastDuckDBFormal/Generated/"

echo "=== Stage 4: Compiling Generated Code in Lean 4 ==="
cd "/Users/ignatiuspang/Workings/2026/FrankOligo/tools/aeneas/backends/lean"
lake env lean -R "${ROOT_DIR}/formal" \
  -o "${ROOT_DIR}/formal/FastDuckDBFormal/Generated/FastDuckdbCore.olean" \
  "${ROOT_DIR}/formal/FastDuckDBFormal/Generated/FastDuckdbCore.lean"

echo "=== Stage 5: Verifying Machine-Checked Proofs in Lean 4 ==="
lake env sh -c "LEAN_PATH=${ROOT_DIR}/formal:\$LEAN_PATH lean -R ${ROOT_DIR}/formal \
  -o ${ROOT_DIR}/formal/FastDuckDBFormal/Generated/FastDuckdbCoreProofs.olean \
  ${ROOT_DIR}/formal/FastDuckDBFormal/Generated/FastDuckdbCoreProofs.lean"

echo "=== Stage 6: Running Axiom and Kernel Audit Runner ==="
lake env sh -c "LEAN_PATH=${ROOT_DIR}/formal:\$LEAN_PATH lean -R ${ROOT_DIR}/formal ${ROOT_DIR}/formal/Test/Main.lean"

echo "=== All 21 Fast DuckDB Core Primitives Verified & Certified with Zero Axiom Leaks! ==="
