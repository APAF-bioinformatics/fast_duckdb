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

# Required environment:
#   AENEAS_DIR   a built Aeneas checkout (charon/bin/charon, bin/aeneas and backends/lean below it)
# Optional environment:
#   OPAM_SWITCH  opam switch used to run Aeneas (default 5.3.0)
#   SDKROOT      macOS only: SDK path for cargo, if linking fails with the default SDK
# Also needs cargo, opam and lake on PATH.

set -euo pipefail

: "${AENEAS_DIR:?set AENEAS_DIR to a built Aeneas checkout}"
OPAM_SWITCH="${OPAM_SWITCH:-5.3.0}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

echo "=== Stage 1: Testing Pure Rust Algorithmic Core ==="
cd "${ROOT_DIR}/crates/fast_duckdb_core"
cargo test --quiet

echo "=== Stage 2: Extracting LLBC with Charon ==="
"${AENEAS_DIR}/charon/bin/charon" cargo --preset aeneas

echo "=== Stage 3: Translating LLBC to Lean 4 with Aeneas ==="
eval "$(opam env --switch="${OPAM_SWITCH}")"
mkdir -p "${ROOT_DIR}/formal/FastDuckDBFormal/Generated"
"${AENEAS_DIR}/bin/aeneas" -backend lean \
  "${ROOT_DIR}/fast_duckdb_core.llbc" \
  -dest "${ROOT_DIR}/formal/FastDuckDBFormal/Generated/"

echo "=== Stage 4: Compiling Generated Code in Lean 4 ==="
cd "${AENEAS_DIR}/backends/lean"
lake env lean -R "${ROOT_DIR}/formal" \
  -o "${ROOT_DIR}/formal/FastDuckDBFormal/Generated/FastDuckdbCore.olean" \
  "${ROOT_DIR}/formal/FastDuckDBFormal/Generated/FastDuckdbCore.lean"

echo "=== Stage 5: Verifying Machine-Checked Proofs in Lean 4 ==="
lake env sh -c "LEAN_PATH=${ROOT_DIR}/formal:\$LEAN_PATH lean -R ${ROOT_DIR}/formal \
  -o ${ROOT_DIR}/formal/FastDuckDBFormal/Generated/FastDuckdbCoreProofs.olean \
  ${ROOT_DIR}/formal/FastDuckDBFormal/Generated/FastDuckdbCoreProofs.lean"

echo "=== Stage 6: Running Axiom and Kernel Audit Runner ==="
lake env sh -c "LEAN_PATH=${ROOT_DIR}/formal:\$LEAN_PATH lean -R ${ROOT_DIR}/formal ${ROOT_DIR}/formal/Test/Main.lean"

echo "=== Stage 6 finished: check the axiom listing above for the 25 theorems ==="
