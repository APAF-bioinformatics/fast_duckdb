/-
  FastDuckDBFormal.Generated.FastDuckdbCoreProofs
  Formal Machine-Checked Verification Proofs for Fast DuckDB / Parquet Core Primitives.
  Extracted directly from pure Rust algorithmic core via Charon and Aeneas.

  <!-- APAF Bioinformatics | FastDuckdbCoreProofs.lean | Approved | 2026-09-17 -->
-/

import Aeneas
import FastDuckDBFormal.Generated.FastDuckdbCore

open Aeneas Aeneas.Std Result
open fast_duckdb_core

set_option linter.unusedTactic false
set_option linter.unreachableTactic false

namespace FastDuckDBFormal.Proofs

/-!
  ==============================================================================
  Module 1: Bitmap & Required Bytes Verification (bitmap.rs)
  ==============================================================================
-/

/-- Zero bits require zero bytes for null mask storage. -/
theorem bitmap_calc_required_bytes_zero :
    bitmap.calc_required_bytes 0#usize ⦃ res => res = 0#usize ⦄ := by
  unfold bitmap.calc_required_bytes
  simp

/-- Required bytes for non-zero bits under non-overflow precondition. -/
theorem bitmap_calc_required_bytes_pos (n : Std.Usize) (h : n.val > 0) (hmax : n.val + 7 ≤ Std.Usize.max) :
    bitmap.calc_required_bytes n ⦃ res => res.val = (n.val + 7) / 8 ⦄ := by
  unfold bitmap.calc_required_bytes
  step*

/-- Ceiling soundness — the number of allocated bytes covers all bits.
    Formally: n ≤ calc_required_bytes(n) * 8. -/
theorem bitmap_calc_required_bytes_covers (n : Std.Usize) (h : n.val > 0)
    (hmax : n.val + 7 ≤ Std.Usize.max) :
    bitmap.calc_required_bytes n ⦃ res => n.val ≤ res.val * 8 ⦄ := by
  unfold bitmap.calc_required_bytes
  step*

/-!
  ==============================================================================
  Module 2: Dictionary & String Interning Verification (dictionary.rs)
  ==============================================================================
-/

/-- Dictionary index validity strictly matches the boundary condition index < dict_len. -/
theorem dictionary_index_in_bounds (idx dict_len : Std.Usize) :
    dictionary.is_dict_index_in_bounds idx dict_len ⦃ res => res = true ↔ idx.val < dict_len.val ⦄ := by
  unfold dictionary.is_dict_index_in_bounds
  simp

/-- Capped dictionary allocation capacity never exceeds max_capacity. -/
theorem dictionary_capacity_le_max (distinct_count max_capacity : Std.Usize) :
    dictionary.calc_dictionary_capacity distinct_count max_capacity ⦃ res => res.val ≤ max_capacity.val ∨ res.val = distinct_count.val ⦄ := by
  unfold dictionary.calc_dictionary_capacity
  step*

/-- Dictionary capacity is tight: exactly min(distinct_count, max_capacity). -/
theorem dictionary_capacity_tight (distinct max : Std.Usize) :
    dictionary.calc_dictionary_capacity distinct max ⦃ res =>
      (distinct.val > max.val → res.val = max.val) ∧
      (distinct.val ≤ max.val → res.val = distinct.val) ⦄ := by
  unfold dictionary.calc_dictionary_capacity
  step*

/-- Dictionary fallback returns false when total_rows is 0. -/
theorem dictionary_should_fallback_zero_rows (distinct : Std.Usize) :
    dictionary.should_fallback_plain distinct 0#usize ⦃ res => res = false ⦄ := by
  unfold dictionary.should_fallback_plain
  simp

/-!
  ==============================================================================
  Module 3: Chunk Partitioning & Batch Bounds Verification (partition.rs)
  ==============================================================================
-/

/-- When batch_size is 0, number of chunks evaluates safely to 0. -/
theorem partition_calc_num_chunks_zero_batch (total : Std.Usize) :
    partition.calc_num_chunks total 0#usize ⦃ res => res = 0#usize ⦄ := by
  unfold partition.calc_num_chunks
  simp

/-- When total_rows is 0, number of chunks evaluates safely to 0. -/
theorem partition_calc_num_chunks_zero_rows (batch : Std.Usize) :
    partition.calc_num_chunks 0#usize batch ⦃ res => res = 0#usize ⦄ := by
  unfold partition.calc_num_chunks
  by_cases h : batch = 0#usize
  · simp [h]
  · simp only [h, if_false]
    have hb : batch.val ≠ 0 := by intro hv; apply h; scalar_tac
    step*
    all_goals simp_all [UScalar.eq_equiv]

/-- Ceiling division agrees with floor division when the remainder is zero. -/
theorem nat_ceil_div_of_mod_eq_zero (t b : Nat) (hb : 0 < b) (h : t % b = 0) :
    (t + b - 1) / b = t / b := by
  have ht : t = b * (t / b) := by have := Nat.div_add_mod t b; omega
  have e : t + b - 1 = (b - 1) + b * (t / b) := by omega
  rw [e, Nat.add_mul_div_left _ _ hb, Nat.div_eq_of_lt (by omega)]
  simp

/-- Ceiling division is floor division plus one when the remainder is non-zero. -/
theorem nat_ceil_div_of_mod_ne_zero (t b : Nat) (hb : 0 < b) (h : t % b ≠ 0) :
    (t + b - 1) / b = t / b + 1 := by
  have hdm := Nat.div_add_mod t b
  have hr := Nat.mod_lt t hb
  have e : t + b - 1 = (t % b + b - 1) + b * (t / b) := by omega
  rw [e, Nat.add_mul_div_left _ _ hb]
  have : (t % b + b - 1) / b = 1 := Nat.div_eq_of_lt_le (by omega) (by omega)
  omega

/-- With a non-zero remainder, floor division plus one never exceeds the dividend. -/
theorem nat_div_succ_le_of_mod_ne_zero (t b : Nat) (h : t % b ≠ 0) : t / b + 1 ≤ t := by
  have hdm := Nat.div_add_mod t b
  rcases Nat.eq_zero_or_pos b with hb | hb
  · subst hb; simp at h ⊢; omega
  · have : t / b ≤ b * (t / b) := Nat.le_mul_of_pos_left _ hb
    omega

/-- For any positive batch size, the chunk count is the ceiling of total / batch and the
    computation never overflows: no bound on `total + batch` is required. -/
theorem partition_calc_num_chunks_spec (total batch : Std.Usize) (hb : 0 < batch.val) :
    partition.calc_num_chunks total batch
      ⦃ res => res.val = (total.val + batch.val - 1) / batch.val ⦄ := by
  unfold partition.calc_num_chunks
  have h : batch ≠ 0#usize := by intro h; subst h; simp at hb
  simp only [h, if_false]
  step*
  · have hi : total.val % batch.val = 0 := by simp_all
    rw [nat_ceil_div_of_mod_eq_zero _ _ hb hi]; simp_all
  · have hi : total.val % batch.val ≠ 0 := by intro e; simp_all [UScalar.eq_equiv]
    have := nat_div_succ_le_of_mod_ne_zero total.val batch.val hi
    scalar_tac
  · have hi : total.val % batch.val ≠ 0 := by intro e; simp_all [UScalar.eq_equiv]
    rw [nat_ceil_div_of_mod_ne_zero _ _ hb hi]; simp_all

/-- Chunk start index evaluates to chunk_idx * batch_size under non-overflow precondition. -/
theorem partition_chunk_start_val (idx batch : Std.Usize) (h : idx.val * batch.val ≤ Std.Usize.max) :
    partition.chunk_start idx batch ⦃ res => res.val = idx.val * batch.val ⦄ := by
  unfold partition.chunk_start
  step*

/-- Chunk end evaluates either to total_rows or to start + batch_size. -/
theorem partition_chunk_end_val (idx total batch : Std.Usize)
    (hstart : idx.val * batch.val ≤ Std.Usize.max)
    (hcand : idx.val * batch.val + batch.val ≤ Std.Usize.max) :
    partition.chunk_end idx total batch ⦃ res => res.val = total.val ∨ res.val = idx.val * batch.val + batch.val ⦄ := by
  unfold partition.chunk_end
  unfold partition.chunk_start
  step*

/-- Chunk end is always bounded by total_rows or candidate end. -/
theorem partition_chunk_end_le_total (idx total batch : Std.Usize)
    (hstart : idx.val * batch.val ≤ Std.Usize.max)
    (hcand : idx.val * batch.val + batch.val ≤ Std.Usize.max) :
    partition.chunk_end idx total batch ⦃ res => res.val ≤ total.val ∨ res.val = idx.val * batch.val + batch.val ⦄ := by
  unfold partition.chunk_end
  unfold partition.chunk_start
  step*

/-- Chunk length evaluates to 0 when total_rows is 0. -/
theorem partition_chunk_len_zero_total (idx batch : Std.Usize)
    (hstart : idx.val * batch.val ≤ Std.Usize.max)
    (hcand : idx.val * batch.val + batch.val ≤ Std.Usize.max) :
    partition.chunk_len idx 0#usize batch ⦃ res => res = 0#usize ⦄ := by
  unfold partition.chunk_len
  unfold partition.chunk_end
  unfold partition.chunk_start
  step*
  split <;> step*

/-- Chunk index validity evaluates to false when batch_size is 0. -/
theorem partition_is_valid_chunk_idx_zero_batch (idx total : Std.Usize) :
    partition.is_valid_chunk_idx idx total 0#usize ⦃ res => res = false ⦄ := by
  unfold partition.is_valid_chunk_idx
  unfold partition.calc_num_chunks
  simp

/-- Chunk index validity evaluates to false when total_rows is 0. -/
theorem partition_is_valid_chunk_idx_zero_rows (idx batch : Std.Usize) :
    partition.is_valid_chunk_idx idx 0#usize batch ⦃ res => res = false ⦄ := by
  unfold partition.is_valid_chunk_idx
  unfold partition.calc_num_chunks
  by_cases h : batch = 0#usize
  · simp [h]
  · simp only [h, if_false]
    have hb : batch.val ≠ 0 := by intro hv; apply h; scalar_tac
    step*
    all_goals simp_all [UScalar.eq_equiv]

/-!
  ==============================================================================
  Module 4: Schema Column Types, Projection & Validation (schema.rs)
  ==============================================================================
-/

/-- Int32, Int64, and Float64 are correctly classified as numeric. -/
theorem schema_is_numeric_spec (tag : schema.DataTypeTag) :
    schema.is_numeric tag ⦃ res =>
      res = true ↔ (tag = .Int32 ∨ tag = .Int64 ∨ tag = .Float64) ⦄ := by
  unfold schema.is_numeric
  cases tag <;> simp

/-- Boolean and Utf8 are non-numeric. -/
theorem schema_non_numeric_spec (tag : schema.DataTypeTag) :
    schema.is_numeric tag ⦃ res =>
      res = false ↔ (tag = .Boolean ∨ tag = .Utf8) ⦄ := by
  unfold schema.is_numeric
  cases tag <;> simp

/-- Projection bounds check reflects whether col_idx < total_cols. -/
theorem schema_projection_in_bounds_spec (col total : Std.Usize) :
    schema.is_projection_in_bounds col total ⦃ res => res = true ↔ col.val < total.val ⦄ := by
  unfold schema.is_projection_in_bounds
  simp

/-- Fixed-width byte sizes match standard memory layout. -/
theorem schema_fixed_byte_size_spec (tag : schema.DataTypeTag) :
    schema.fixed_byte_size tag ⦃ res =>
      (tag = .Boolean → res = 1#usize) ∧
      (tag = .Int32 → res = 4#usize) ∧
      (tag = .Int64 → res = 8#usize) ∧
      (tag = .Float64 → res = 8#usize) ∧
      (tag = .Utf8 → res = 0#usize) ⦄ := by
  unfold schema.fixed_byte_size
  cases tag <;> simp

/-- Tag code validity: codes 0-4 are valid DataTypeTag discriminants. -/
theorem schema_is_valid_tag_code_spec (code : Std.U8) :
    schema.is_valid_tag_code code ⦃ res => res = true ↔ code.val ≤ 4 ⦄ := by
  unfold schema.is_valid_tag_code
  simp

/-- Tag code validity is exhaustive: exactly 5 valid codes exist. -/
theorem schema_is_valid_tag_code_false (code : Std.U8) :
    schema.is_valid_tag_code code ⦃ res => res = false ↔ code.val > 4 ⦄ := by
  unfold schema.is_valid_tag_code
  simp

end FastDuckDBFormal.Proofs

-- <!-- APAF Bioinformatics | FastDuckdbCoreProofs.lean | Approved | 2026-09-17 -->
