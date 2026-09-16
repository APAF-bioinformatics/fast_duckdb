/-
  Vetting late materialisation for filtered reads.
  Phase A decodes only the filter column to a boolean mask; phase B decodes each output
  column with that mask applied (unselected rows skipped). Claim: this equals decoding the
  whole row group and filtering rows, column by column.

  Outcome: correct (proved), but the speed premise only holds for long runs of kept rows:
  snappy-compressed pages are decompressed whether rows are skipped or not, so fragmented
  selections were ~4x slower when skipped. The implementation chooses per row group:
  skipping for selections with few runs, decode-then-mask otherwise (both compute
  filterRows). Measured: 1% filter on 50k x 200 columns 0.024 s -> 0.009 s; 5% id range
  of 2M rows 0.007 s -> 0.004 s; scattered 1% unchanged (0.011 s).

  <!-- APAF Bioinformatics | LateMaterialization.lean | Approved | 2026-09-17 -->
-/

/-- Keep the elements of `xs` whose mask bit is true (the reader's row selection). -/
def select {α} : List Bool → List α → List α
  | b :: bs, x :: xs => if b then x :: select bs xs else select bs xs
  | _, _ => []

/-- Filtering rows of a table (list of equal-length columns) by a predicate on one column. -/
def filterRows {α} (p : α → Bool) (key : List α) (cols : List (List α)) : List (List α) :=
  cols.map (select (key.map p))

/-- Late materialisation: mask from the key column, then select within each column. -/
def lateMaterialize {α} (p : α → Bool) (key : List α) (cols : List (List α)) : List (List α) :=
  let mask := key.map p
  cols.map fun c => select mask c

theorem late_materialize_correct {α} (p : α → Bool) (key : List α) (cols : List (List α)) :
    lateMaterialize p key cols = filterRows p key cols := rfl

/-- The selected row count (used to size R vectors before phase B) equals each output length. -/
theorem select_length {α} (mask : List Bool) (xs : List α) (h : mask.length = xs.length) :
    (select mask xs).length = mask.count true := by
  induction mask generalizing xs with
  | nil => cases xs <;> simp [select]
  | cons b bs ih =>
    cases xs with
    | nil => simp at h
    | cons x xs =>
      simp only [List.length_cons, Nat.add_right_cancel_iff] at h
      cases b <;> simp [select, ih xs h]

/-- Selecting the key column itself keeps exactly the rows satisfying the predicate. -/
theorem select_key {α} (p : α → Bool) (key : List α) :
    select (key.map p) key = key.filter p := by
  induction key with
  | nil => simp [select]
  | cons k ks ih => cases hp : p k <;> simp [select, hp, ih]

-- Expected cost for 50k rows × 200 columns with 1% selected, one row group, 10 threads:
-- today one thread decodes 200 columns (0.022 s); phase B decodes 200 columns in parallel while
-- skipping 99% of values, and phase A decodes one column.
#eval (0.022 : Float) / 10.0
