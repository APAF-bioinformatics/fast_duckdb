---
name: aeneas
description: Automated Rust-to-Lean 4 formal verification via Charon and Aeneas. Use when extracting Rust code to Lean 4, writing machine-checked equivalence proofs, and applying Aeneas proof tactics (agrind, step*, scalar_tac).
---

<!-- APAF Metadata -->
<!-- last_verified_date: 2026-09-16 -->
<!-- apaf_approved: true -->
<!-- apaf_version: 1.0.0 -->
<!-- apaf_org: APAF Bioinformatics -->

# Aeneas Formal Verification Skill

This skill documents the automated pipeline for extracting pure Rust code into Lean 4 definitions via Charon and Aeneas, followed by machine-checking correctness theorems in Lean 4.

## 1. Toolchain Pipeline

1. **Pure Rust Core (`crates/<crate_core>`)**:
   - Write pure, deterministic algorithms (avoid raw pointers, complex FFI, or dynamic OS calls in the verified core).
   - Use standard integer types (`u32`, `u64`, `usize`, `i64`), booleans, slices (`&[T]`), and structs/enums.

2. **Charon LLBC Extraction**:
   ```bash
   tools/aeneas/charon/bin/charon cargo --preset aeneas
   ```
   Extracts low-level borrow calculus (`.llbc`) from the Rust crate.

3. **Aeneas Lean 4 Translation**:
   ```bash
   eval $(/opt/homebrew/bin/opam env --switch=5.3.0)
   tools/aeneas/bin/aeneas -backend lean <path_to_llbc> -dest formal/Generated/
   ```
   Generates typed Lean 4 definitions inside a `Result` error monad.

4. **Machine-Checked Verification**:
   ```bash
   lake env lean -R formal formal/Generated/Proofs.lean
   ```

## 2. Core Proof Patterns

### Tactic Selection Hierarchy:
- **Default Tactic**: `agrind` (fast, arithmetic, structural equality).
- **Monadic Steps**: `step` or `step*` (advances through `Result` monadic bindings).
- **Integer Bounds & Arithmetic**: `scalar_tac` or `agrind`.
- **Case Splitting**: `cases` or `by_cases`.
- **Conjunctions**: `split_conjs` followed by `· agrind`.

### Function Specification Pattern:
```lean
@[step]
theorem my_fn.spec (arg : Std.U64) (h : arg.val < 1000) :
  my_fn arg ⦃ fun res => res.val = arg.val + 1 ⦄ := by
  unfold my_fn
  step*
  agrind
```

### Loop Specification Pattern:
1. `my_loop.spec_gen`: Loop invariant with arbitrary start offset `iter.start.val`.
2. `my_loop.spec`: Instantiates `spec_gen` at `start = 0`.
3. Wrapper function spec: Unfolds wrapper and applies `my_loop.spec`.

<!-- APAF Bioinformatics | SKILL.md | Approved | 2026-09-16 -->
