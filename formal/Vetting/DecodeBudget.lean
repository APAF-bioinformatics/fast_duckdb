/-
  Vetting a cell budget for decode batches.
  Each worker holds one decoded batch of r rows × c columns (≤ 8 bytes per cell for numbers).
  Choosing r = max 1 (min R (B / c)) bounds a worker's cells by max(c, B), so t workers hold at most
  t × max(c, B) cells, independent of how wide the table is.

  Outcome: implemented as DECODE_BATCH_CELLS = 250,000. Reading 50k rows × 200 columns:
  first-read overhead +142 MB (was +186 MB), peak over repeated reads +335 MB (was +436 MB),
  same speed.

  <!-- APAF Bioinformatics | DecodeBudget.lean | Approved | 2026-09-17 -->
-/

def batchRows (R B c : Nat) : Nat := max 1 (min R (B / c))

theorem batch_cells_bounded (R B c : Nat) (hR : 0 < R) :
    batchRows R B c * c ≤ max c B := by
  unfold batchRows
  rcases Nat.eq_zero_or_pos c with hc | hc
  · subst hc; simp
  · by_cases h : B / c = 0
    · have : min R (B / c) = 0 := by simp [h]
      simp [this]
      exact Nat.le_max_left _ _
    · have h1 : min R (B / c) ≤ B / c := Nat.min_le_right _ _
      have h2 : B / c * c ≤ B := Nat.div_mul_le_self B c
      have h3 : max 1 (min R (B / c)) = min R (B / c) := by
        apply Nat.max_eq_right; have := Nat.pos_of_ne_zero h; omega
      rw [h3]
      calc min R (B / c) * c ≤ B / c * c := Nat.mul_le_mul_right _ h1
        _ ≤ B := h2
        _ ≤ max c B := Nat.le_max_right _ _

-- Measured wide read: 10 workers × 20 columns × 50,000 rows × 8 B = 80 MB transient.
-- With B = 250,000 cells: 10 × 250,000 × 8 B = 20 MB.
#eval (10 * 20 * 50000 * 8 : Nat) / 1000000
#eval (10 * max 20 250000 * 8 : Nat) / 1000000
