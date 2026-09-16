# fastduckdb Optimisation Log — 2026-09-17

Written for: maintainers deciding which performance work to keep or revisit.

Each idea was estimated (and, where it involved new logic, checked in Lean under
`formal/Vetting/`) before being built, then measured against DuckDB via DBI on a 10-core
Apple Silicon Mac. Timings are medians of 5–9 runs in fresh R processes; the machine was
under varying load, so compare rows within a table rather than across sessions.

## Kept

| Change | Vetting | Result |
| :--- | :--- | :--- |
| Persistent rayon pool, rebuilt per process after `fork()` | — | 200 × 5k-row write+read: 0.25 s vs DuckDB 0.50 s; safe in `mclapply` children |
| Fork safety: no `std` thread parking on the R main thread (condvar hand-off queue) | Crash report analysis (libdispatch aborts forked children) | Child reads after a parent read no longer crash |
| LZ4 codec, `statistics = "chunk"` default | — | LZ4 ~15% faster numeric writes than snappy; statistics level had no measurable cost |
| Dictionary skipped when the estimated per-row-group dictionary reaches the 1 MB page limit (`>=`, not `>`) | Profile (hash-table rehash hot spot) | Write CPU time roughly halved on unique integer columns |
| Overflow-free `calc_num_chunks` | `formal/FastDuckDBFormal` (25 theorems) | Correctness; now used by the writer for row-group and slice ranges |
| Lazy strings stay lazy through `x[i]` / `df[rows, ]` and are written straight from Arrow | `formal/Vetting/ChunkLookup.lean` | Read → filter → write, 1M text rows: 0.060 s vs 0.203 s eager, DuckDB 0.255 s |
| `read_parquet_fast(filter = ...)` with row-group pruning | `formal/Vetting/RowGroupPruning.lean` | 5% id range of 2M rows: 0.007 s (read-then-filter 0.048 s, DuckDB 0.008 s) |
| Multi-file / directory reads in one parallel pass | Prefix-sum layout from `ParallelWrite.lean` | 10 files × 100k: 0.024 s lazy vs `lapply`+`rbind` 0.311 s, DuckDB glob 0.165 s |
| Encoder input in 65,536-row slices | Partition theorems | Writing 1M text rows: +91 MB peak (was +162 MB; DuckDB +107 MB) |
| Windowed parallel stream filter with ranges and pruning | `formal/Vetting/WindowedStream.lean` | 10 files, half kept: 0.029–0.032 s (was 0.101 s single-threaded) |
| Reads decoded in 65,536-row batches, dictionary strings reused per batch | — | 2M numeric rows: +123–130 MB peak (was +180 MB) |
| Cardinality estimate skipped when a dictionary cannot overflow; sample counted by sorting (no SipHash) | Profile of 12,000 small writes (hashing ~13%) | 5k-row write: 502 µs (was 662 µs) |
| Single-worker reads run inline on the calling thread (no pool wake-up) | Profile of 30,000 small reads (pool dispatch + spin) | 5k-row read: 158 µs (was 218 µs); 200 × write+read: 0.185 s vs DuckDB 0.512 s |
| Two-phase filtered reads: filter columns first, then output columns with a row selection (long runs) or a mask (scattered rows), sharing the unfiltered decoder | `formal/Vetting/LateMaterialization.lean` | 1% filter on 50k × 200 cols: 0.009 s (was 0.024 s; DuckDB 0.038 s); 5% id range: 0.004 s (was 0.007 s); no longer holds all decoded batches |
| Decode batches capped at 250,000 cells | `formal/Vetting/DecodeBudget.lean` | 50k × 200 columns: +142 MB first read (was +186 MB), +335 MB peak over repeats (was +436 MB) |

## Tried and rejected

| Idea | Why it looked promising | Outcome |
| :--- | :--- | :--- |
| Parallel positional file output (`pwrite` from pool threads) | 57% of write time was sequential `write(2)`; Amdahl bound 1.7–2.1× | Correctness proved (`ParallelWrite.lean`), but no speed-up: under throttled I/O the machine's write throughput was the bound, and with fast I/O concurrent `pwrite` to one file was slower (0.022–0.029 s vs 0.013 s sequential) |
| mimalloc as the Rust global allocator | `madvise`/page-zeroing was ~19% of write CPU | Writes 20% faster, but read/loop RSS rose sharply and R aborted in the test suite |
| Skipping compression for incompressible float columns | snappy was ~15% of write CPU | Not built: at most ~15% gain, below the "substantial" bar |
| Always skipping unselected rows (row selections) | Avoid decoding filtered-out values | Fragmented selections were ~4x slower: compressed pages are decompressed anyway; kept only for long runs |
| Lazy numeric (ALTREP) columns | Avoid the copy into R vectors | Not built: most R code requests the data pointer immediately, forcing the copy anyway |

## Robustness fixes found by randomised testing (`scripts/fuzz_roundtrip.R`)

- All-missing factor columns gained a spurious `""` level (a placeholder dictionary entry);
  only dictionary values referenced by non-missing rows now become levels.
- All-missing string columns can arrive with an empty dictionary, which made Arrow's key
  normalisation panic on the R thread; that panic then deadlocked the worker pool (a worker was
  blocked on the full hand-off queue). Empty dictionaries are now filled with `NA` directly, and
  the queue is closed whenever the consumer exits, including by unwinding.
- An earlier per-column dictionary cache keyed on a freed array's address returned stale
  strings; it now holds the array itself.

## Remaining limits

- **Full string materialisation** (e.g. `nchar()` over 1M unique strings, 0.127 s) is bound by
  R's single-threaded global string cache (`mkCharLenCE`).
- **Write throughput** is bound by the operating system when disk writes are throttled.
- **Packaging**: fixed — the crates now live in `fastduckdb/src/rust/crates` (root `crates` is a
  symlink), and a tarball from `R CMD build` installs and runs. Dependencies are resolved from
  crates.io at install time (no vendored sources or lockfile in the tarball yet).
- **macOS SDK**: on this machine, linking requires `SDKROOT` pointing at MacOSX26.5.sdk.

<!-- APAF Bioinformatics | R_is_for_Robot | Approved -->
