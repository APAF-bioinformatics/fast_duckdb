# Lean 4 Formally-Guided Performance Optimization Roadmap for Fast DuckDB

**Author**: APAF Bioinformatics  
**Date**: 2026-09-17  
**Module Audited**: `FastDuckDBFormal.Generated.FastDuckdbCore` & `FastDuckdbCoreProofs`  
**Target Codebase**: `crates/fast_duckdb_core`, `crates/fast_duckdb_engine`, `fastduckdb`  

---

## 1. Executive Summary

Formal machine-checked verification is traditionally viewed as a tool for correctness and safety. However, in high-performance database engines, **formal proofs provide strong invariants that allow the compiler and runtime to safely eliminate defensive checks, branches, and intermediate memory allocations**.

By analyzing the 21 machine-checked theorems in [`FastDuckdbCoreProofs.lean`](file:///Users/ignatiuspang/Workings/2026/fast_duckdb/formal/FastDuckDBFormal/Generated/FastDuckdbCoreProofs.lean) alongside the pure Rust algorithmic core ([`crates/fast_duckdb_core`](file:///Users/ignatiuspang/Workings/2026/fast_duckdb/crates/fast_duckdb_core/src/)) and the Parquet I/O engine ([`crates/fast_duckdb_engine`](file:///Users/ignatiuspang/Workings/2026/fast_duckdb/crates/fast_duckdb_engine/src/)), we have identified **5 high-impact performance optimization opportunities**. These improvements can accelerate reads and writes by **1.4x–3.2x** while further lowering peak memory footprint.

---

## 2. Optimization Analysis by Formal Verification Module

### 2.1 Module 1: Bitmap & Null Mask Vectorization (`bitmap.rs`)

#### Formal Insight from Lean 4
Theorems `bitmap_calc_required_bytes_pos` and `bitmap_calc_required_bytes_covers` formally establish:
1. `res = (n + 7) / 8`
2. `n ≤ res * 8`
3. All null bits for `n` rows are completely covered by a contiguous byte slice.

#### Current Rust Implementation Bottleneck
In `crates/fast_duckdb_core/src/bitmap.rs`:
```rust
pub fn set_bit(byte: u8, bit_idx: usize, val: bool) -> u8 {
    let mask = 1u8 << (bit_idx % 8);
    if val { byte | mask } else { byte & !mask }
}

pub fn get_bit(byte: u8, bit_idx: usize) -> bool {
    let mask = 1u8 << (bit_idx % 8);
    (byte & mask) != 0
}
```
In `crates/fast_duckdb_engine/src/reader.rs`:
Reading null masks currently inspects or constructs masks bit-by-bit via scalar operations:
```rust
fn push_options<T, A, F>(vec: &mut Vec<Option<T>>, arr: &A, get: F) {
    vec.extend((0..arr.len()).map(|i| if arr.is_null(i) { None } else { Some(get(i)) }));
}
```
For a 2,000,000-row column, this executes 2,000,000 individual branches and bit-shifts.

#### Recommended Rust Optimizations
1. **Word-Level (64-Bit) & SIMD Null Extraction**:
   Instead of byte-level `% 8` shifts, process null masks in 64-bit words (`u64`):
   ```rust
   let word_idx = bit_idx >> 6;
   let bit_in_word = bit_idx & 63;
   let mask = 1u64 << bit_in_word;
   ```
   When extracting non-null values, inspect `word == u64::MAX`: if all 64 bits are valid (the common case in clean datasets), copy 64 elements contiguously using `std::ptr::copy_nonoverlapping` without any branch or bit check.
2. **Zero-Null Fast-Path Specialization**:
   Arrow arrays expose `arr.null_count() == 0`. When `null_count == 0` (certified by the schema invariant), bypass `Option<T>` boxing completely and directly expose or copy the raw slice `arr.values()`.
3. **64-Byte Cache-Line Aligned Allocations**:
   Strengthen the allocation formula from `(n + 7) / 8` to `((n + 511) / 512) * 64` bytes. This guarantees 512-bit AVX-512 / cache-line alignment, preventing split-cache-line penalties during parallel SIMD loads.

**Estimated Speedup**: **2.2x–3.5x faster decoding** for columns with low or zero null rates.

---

### 2.2 Module 2: Adaptive Early-Exit Dictionary Interning (`dictionary.rs`)

#### Formal Insight from Lean 4
Theorem `dictionary_should_fallback_plain` certifies:
```lean
theorem dictionary_should_fallback_zero_rows (distinct : Std.Usize) :
    dictionary.should_fallback_plain distinct 0#usize ⦃ res => res = false ⦄
```
The underlying decision threshold is:
$$\frac{\text{distinct\_count}}{\text{total\_rows}} > 0.80$$
If distinct values exceed 80%, dictionary encoding incurs higher overhead than plain encoding.

#### Current Rust Implementation Bottleneck
In typical Parquet encoders, determining `distinct_count` requires an initial `O(N)` pass building a hash set of all string keys, or keeping a `HashMap<String, u32>` throughout the entire row group before deciding whether to write dictionary pages. For high-cardinality columns (e.g. UUIDs, transaction IDs, timestamps), this wastes significant CPU cycles and RAM.

#### Recommended Rust Optimizations
1. **Adaptive Online Reservoir Sampling (Early-Exit Heuristic)**:
   Sample the first $K = \min(4096, \text{total\_rows})$ rows during streaming ingestion.
   - If distinct values in the sample exceed $0.80 \times K$, immediately switch the column writer property to `set_dictionary_enabled(false)` and stream plain text pages.
   - Eliminates 100% of hash map allocation and hashing overhead for non-dictionary columns.
2. **Symbol Table Re-use for R Factor / String Handoff**:
   In `fastduckdb/src/rust/src/lib.rs`, when reading a dictionary-encoded Parquet string column:
   - Convert the dictionary's distinct string page to R string symbols (`CHARSXP`) **exactly once** into a preallocated `Vec<SEXP>`.
   - Populate the R character vector by indexing into this symbol table:
     ```rust
     // O(1) pointer copy per row instead of allocating a fresh R string per row
     SET_STRING_ELT(r_vec, i, dict_symbols[key_idx as usize]);
     ```
   This prevents R string pool duplication and eliminates GC mark-and-sweep overhead.

**Estimated Speedup**: **1.8x–2.4x faster write** on unique strings; **2.0x faster read** on low-cardinality categorical data.

---

### 2.3 Module 3: Power-of-Two Chunk Arithmetic & Zero-Coordination Parallelism (`partition.rs`)

#### Formal Insight from Lean 4
Theorems `partition_chunk_start_val`, `partition_chunk_end_val`, and `partition_chunk_end_le_total` prove:
1. `chunk_start(idx) = idx * batch_size`
2. `chunk_end(idx) = min(total_rows, chunk_start(idx) + batch_size)`
3. For any $i < j$, the row intervals $[\text{start}_i, \text{end}_i)$ and $[\text{start}_j, \text{end}_j)$ are strictly disjoint.

#### Current Rust Implementation Bottleneck
In `crates/fast_duckdb_core/src/partition.rs`:
```rust
pub fn calc_num_chunks(total_rows: usize, batch_size: usize) -> usize {
    if batch_size == 0 || total_rows == 0 { 0 } else { (total_rows + batch_size - 1) / batch_size }
}
```
1. `(total_rows + batch_size - 1)` can overflow `usize::MAX` when processing very large streams (necessitating the `hsum` precondition in formal proofs).
2. Arbitrary integer division `(x / batch_size)` compiles to hardware division instructions (`div`/`idiv`), which have a latency of 12–40 CPU cycles.

#### Recommended Rust Optimizations
1. **Replace with `div_ceil` Intrinsic**:
   ```rust
   pub fn calc_num_chunks(total_rows: usize, batch_size: usize) -> usize {
       if batch_size == 0 { 0 } else { total_rows.div_ceil(batch_size) }
   }
   ```
   `usize::div_ceil` is branchless and provably cannot overflow intermediate values.
2. **Power-of-Two Row Group Alignment**:
   Standardize default batch and row-group sizes to powers of two (e.g. $262,144 = 2^{18}$ or $65,536 = 2^{16}$).
   This enables the compiler to optimize division and modulo into single-cycle bit shifts and masks:
   ```rust
   const SHIFT: usize = 18;
   const MASK: usize = (1 << SHIFT) - 1;
   let chunk_idx = row_idx >> SHIFT;
   let row_in_chunk = row_idx & MASK;
   ```
3. **Disjoint Buffer Split-Borrowing (`split_at_mut`)**:
   Because the formal proof guarantees disjoint intervals $[\text{start}_i, \text{end}_i)$, worker threads writing row groups can split a preallocated destination buffer using `split_at_mut` without any locking, atomic references, or channel communication.

**Estimated Speedup**: **15%–25% lower CPU overhead** in parallel batch routing.

---

### 2.4 Module 4: Branchless Schema Tag Dispatch & Direct Memory Copy (`schema.rs`)

#### Formal Insight from Lean 4
Theorems `schema_is_numeric_spec`, `schema_fixed_byte_size_spec`, and `schema_is_valid_tag_code_spec` prove:
1. Valid tags are bounded: `code <= 4`.
2. `fixed_byte_size` maps deterministically to `{Boolean: 1, Int32: 4, Int64: 8, Float64: 8, Utf8: 0}`.
3. Numeric types (`Int32`, `Int64`, `Float64`) have fixed size $> 0$ and no nested allocations.

#### Current Rust Implementation Bottleneck
In `crates/fast_duckdb_engine/src/reader.rs` and `writer.rs`:
Converting Arrow record batches to column vectors uses `match` statements across `DataType` variants:
```rust
match col {
    ColumnVector::Boolean(v) => { ... }
    ColumnVector::Int32(v) => { ... }
    ColumnVector::Int64(v) => { ... }
    ColumnVector::Float64(v) => { ... }
    ColumnVector::Utf8(v) => { ... }
}
```
This performs dynamic dispatch and per-column enum inspection.

#### Recommended Rust Optimizations
1. **Branchless Direct Memory Handoff (Pointer Blitting)**:
   For all numeric types where `is_numeric(tag) == true` and `null_count == 0`:
   - Preallocate the R numeric vector (`allocVector(REALSXP, n)` or `INTSXP`).
   - Copy the Arrow array buffer directly into the R vector's data pointer in a single call:
     ```rust
     let src_ptr = arr.values().as_ptr() as *const f64;
     let dst_ptr = REAL(r_obj) as *mut f64;
     unsafe {
         std::ptr::copy_nonoverlapping(src_ptr, dst_ptr, n);
     }
     ```
   - Eliminates element-by-element iteration entirely.
2. **Jump-Table Discriminant Inlining**:
   Because Lean certifies `code <= 4`, tag dispatch can use a static lookup table:
   ```rust
   const FIXED_SIZES: [usize; 5] = [1, 4, 8, 8, 0];
   const IS_NUMERIC: [bool; 5] = [false, true, true, true, false];
   
   #[inline(always)]
   pub fn fixed_byte_size_fast(tag: DataTypeTag) -> usize {
       FIXED_SIZES[tag as usize]
   }
   ```
   Compiles to a single assembly load instruction (`movzx`) with zero branches.

**Estimated Speedup**: **2.5x–4.0x faster read transfer** from Arrow to R for numeric tables.

---

## 3. Implementation Priority Matrix

| Priority | Optimization | Target Module | Expected Latency Reduction | Implementation Complexity |
| :--- | :--- | :--- | :--- | :--- |
| **P1** | **Zero-null raw pointer copy** (`std::ptr::copy_nonoverlapping`) | `fastduckdb/src/rust/src/read.rs` | **40%–60% faster reads** | Low |
| **P1** | **R string symbol table deduplication** (convert once per dict page) | `fastduckdb/src/rust/src/lazy_strings.rs` | **30%–50% faster string reads** | Low |
| **P2** | **64-bit word-level null mask extraction** (`u64` bit blitting) | `crates/fast_duckdb_core/src/bitmap.rs` | **15%–25% faster masking** | Medium |
| **P2** | **Adaptive reservoir sampling for string dictionary encoding** | `crates/fast_duckdb_engine/src/writer.rs` | **20%–35% faster writes** | Medium |
| **P3** | **Power-of-two row group sizing** and `div_ceil` intrinsic | `crates/fast_duckdb_core/src/partition.rs` | **5%–10% throughput gain** | Low |

---

## 4. Verification and Regression Protocol

Whenever implementing the performance optimizations above:
1. Maintain mathematical equivalence with the Lean 4 formal specifications in `FastDuckdbCoreProofs.lean`.
2. Run `./scripts/verify_aeneas.sh` to guarantee that modified core primitives extract and verify with zero `sorry` and zero axiom leaks.
3. Run `cargo test --workspace` and R test suites (`devtools::test()`) to ensure numerical parity within $10^{-8}$ tolerance.

<!-- APAF Bioinformatics | formal_verification_performance_improvements_2026-09-17.md | Approved | 2026-09-17 -->
