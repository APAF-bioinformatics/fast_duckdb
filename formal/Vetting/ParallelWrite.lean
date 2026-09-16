/-
  Vetting "parallel positional writes" for write_parquet_fast (2026-09-17).
  1. Amdahl estimate from the measured profile (57% of wall time in write(2)).
  2. Correctness: writes at prefix-sum offsets are pairwise disjoint, and disjoint
     writes commute, so writing them in any order yields the sequential file.

  Outcome: (2) is proved below and the implementation produced identical files, but the
  speed-up premise of (1) failed on measurement. Concurrent pwrite calls did not reduce
  wall time: plain writeBin of 72 MB took 0.18-0.20 s whether written as one file or as
  four files from four processes, i.e. the machine's buffered-write throughput (not our
  code) is the bound. Re-measured later with unthrottled I/O (72 MB in 0.013 s), concurrent
  pwrite of 1 MB pieces to one file was slower than sequential writes (0.022-0.029 s with
  2-8 threads): the kernel serialises writers on a file. The Rust change was not kept.

  <!-- APAF Bioinformatics | ParallelWrite.lean | Approved | 2026-09-17 -->
-/

-- 1. Measured: 57% of wall time is the sequential write(2); 10 cores.
def amdahl (serialFrac parallelFrac : Float) (n : Float) : Float :=
  1.0 / (serialFrac + parallelFrac / n)
#eval amdahl 0.43 0.57 10.0   -- upper bound if page-cache copies scale linearly
#eval amdahl 0.43 0.57 4.0    -- if memory bandwidth limits copies to ~4x

-- 2. A file is a map from byte position to value; a write sets a contiguous range.
abbrev File := Nat → Option Nat

structure Chunk where
  off : Nat
  data : List Nat

def Chunk.covers (c : Chunk) (p : Nat) : Prop := c.off ≤ p ∧ p < c.off + c.data.length

def write (f : File) (c : Chunk) : File :=
  fun p => if c.off ≤ p ∧ p < c.off + c.data.length then c.data[p - c.off]? else f p

def Disjoint (a b : Chunk) : Prop := ∀ p, ¬ (a.covers p ∧ b.covers p)

theorem write_comm (f : File) (a b : Chunk) (h : Disjoint a b) :
    write (write f a) b = write (write f b) a := by
  funext p
  simp only [write]
  by_cases ha : a.off ≤ p ∧ p < a.off + a.data.length <;>
  by_cases hb : b.off ≤ p ∧ p < b.off + b.data.length
  · exact absurd ⟨ha, hb⟩ (h p)
  all_goals simp [ha, hb]

/-- Offsets assigned by a sequential sink: each chunk starts where the previous ended. -/
def layout : Nat → List (List Nat) → List Chunk
  | _, [] => []
  | pos, d :: ds => ⟨pos, d⟩ :: layout (pos + d.length) ds

theorem layout_after (pos : Nat) (ds : List (List Nat)) :
    ∀ c ∈ layout pos ds, pos ≤ c.off := by
  induction ds generalizing pos with
  | nil => simp [layout]
  | cons d ds ih =>
    intro c hc
    simp only [layout, List.mem_cons] at hc
    rcases hc with rfl | hc
    · exact Nat.le_refl _
    · have := ih (pos + d.length) c hc; omega

/-- Every pair of chunks in a layout is disjoint. -/
theorem layout_pairwise_disjoint (pos : Nat) (ds : List (List Nat)) :
    (layout pos ds).Pairwise Disjoint := by
  induction ds generalizing pos with
  | nil => simp [layout]
  | cons d ds ih =>
    simp only [layout, List.pairwise_cons]
    refine ⟨fun c hc p ⟨⟨_, h1⟩, ⟨h2, _⟩⟩ => ?_, ih _⟩
    have := layout_after (pos + d.length) ds c hc
    simp at h1; omega

/-- Folding pairwise-disjoint writes gives the same file for any permutation. -/
theorem fold_perm (f : File) (l l' : List Chunk) (hp : l.Perm l') (hd : l.Pairwise Disjoint) :
    l.foldl write f = l'.foldl write f := by
  induction hp generalizing f with
  | nil => rfl
  | cons x _ ih => exact ih (write f x) (List.pairwise_cons.mp hd).2
  | swap x y l =>
    simp only [List.foldl_cons]
    have hxy : Disjoint y x := (List.pairwise_cons.mp hd).1 x (by simp)
    rw [write_comm f y x hxy]
  | trans h1 h2 ih1 ih2 =>
    rw [ih1 f hd, ih2 f ((List.Perm.pairwise_iff (fun {a b} h p hp => h p ⟨hp.2, hp.1⟩) h1).mp hd)]

/-- Parallel positional writes (any completion order) equal the sequential file. -/
theorem parallel_write_correct (f : File) (ds : List (List Nat)) (order : List Chunk)
    (hp : (layout 0 ds).Perm order) :
    order.foldl write f = (layout 0 ds).foldl write f :=
  (fold_perm f _ _ hp (layout_pairwise_disjoint 0 ds)).symm
