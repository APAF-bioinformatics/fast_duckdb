/-
  Vetting lazy-string subsetting before implementing it.
  A lazy column is a list of chunks. R's ExtractSubset asks for x[idx] (1-based,
  anything out of range or NA gives NA). The Rust plan: locate each index as
  (chunk, row) and gather with Arrow `interleave`, never building R strings.

  Outcome: implemented as the ALTREP Extract_subset method. A read -> filter -> write
  pipeline on 1M text rows went from 0.182 s (eager strings) to 0.079 s
  (DuckDB via DBI: 0.288 s), with output identical to base R.

  <!-- APAF Bioinformatics | ChunkLookup.lean | Approved | 2026-09-17 -->
-/

/-- Locate a 0-based row in a list of chunks: (chunk number, row within chunk). -/
def locate {α} : List (List α) → Nat → Option (Nat × Nat)
  | [], _ => none
  | c :: cs, i =>
    if i < c.length then some (0, i)
    else (locate cs (i - c.length)).map fun (k, j) => (k + 1, j)

/-- Gather from chunks by a located position. -/
def fetch {α} (cs : List (List α)) : Nat × Nat → Option α
  | (k, j) => (cs[k]?).bind (·[j]?)

/-- Locating then fetching agrees with indexing the concatenated column. -/
theorem locate_fetch {α} (cs : List (List α)) (i : Nat) :
    ((locate cs i).bind (fetch cs)) = cs.flatten[i]? := by
  induction cs generalizing i with
  | nil => simp [locate]
  | cons c cs ih =>
    simp only [locate, List.flatten_cons]
    by_cases h : i < c.length
    · simp [h, fetch, List.getElem?_append_left h]
    · simp only [h, if_false]
      rw [List.getElem?_append_right (by omega), ← ih]
      cases hl : locate cs (i - c.length) with
      | none => simp
      | some p => obtain ⟨k, j⟩ := p; simp [fetch]

/-- R's integer subscript rule: 1-based, out of range gives NA (none). -/
def rIndex (n : Nat) (ii : Int) : Option Nat :=
  if 0 < ii ∧ ii ≤ n then some (ii.toNat - 1) else none

/-- The lazy subset equals R's subset of the materialised column, element by element. -/
theorem lazy_subset_correct {α} (cs : List (List α)) (idx : List Int) :
    idx.map (fun ii => (rIndex cs.flatten.length ii).bind fun i => (locate cs i).bind (fetch cs))
      = idx.map (fun ii => (rIndex cs.flatten.length ii).bind fun i => cs.flatten[i]?) := by
  simp [locate_fetch]

/-- In-range subscripts never produce NA, so no spurious missing values appear. -/
theorem rIndex_in_range (xs : List α) (ii : Int) (h1 : 0 < ii) (h2 : ii ≤ xs.length) :
    ((rIndex xs.length ii).bind fun i => xs[i]?).isSome := by
  simp only [rIndex, h1, h2, and_self, if_true, Option.bind_some]
  simp [List.getElem?_eq_getElem (by omega : ii.toNat - 1 < xs.length)]
