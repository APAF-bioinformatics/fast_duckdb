# fastduckdb 0.2.1.9000 (development)

Windows x86-64 is now a qualified platform for the native query scopes and the
incremental Parquet writer, in addition to Linux x86_64. The writer's capability
record and the query manifest name the platform they were built on
(`windows_x86_64` or `linux_x86_64`), and `cargo_locked` now records whether the
build passed `--locked`.

# fastduckdb 0.2.1

- Fixed clean source-checkout installation so `configure` passes `--offline` to
  Cargo only when a vendor directory or `vendor.tar.xz` is configured, and
  otherwise fetches locked crate versions with `--locked`.
- Added root MIT `LICENSE`, `THIRD_PARTY_NOTICES`, vendored Arrow C Data
  Interface license/notice files, and `license = "MIT"` metadata across all
  three Rust crates.
- Audited public documentation, vignette, `NEWS.md`, and verification scripts so
  platform support, dependencies, and Lean 4 theorem coverage are stated
  accurately for public release.
- Added Zenodo and citation metadata (`.zenodo.json`, `CITATION.cff`, and
  `scripts/zenodo_deposit.py`) for automated release archiving.
- No new runtime qualification beyond 0.2.0 is claimed.

# fastduckdb 0.2.0

fastduckdb can now own a DuckDB query connection as well as read and write
Parquet data. Applications can run SQL and consume the result a small batch
at a time, without first creating one full result table in R. Query results
retain their connection until they are released; closing the connection also
closes its active result.

A native registration interface lets a scientific package supply its own
compiled calculations directly to that connection. This does not require an
unsigned loadable extension. Scientific code remains owned by its package;
fastduckdb provides the connection and lifetime management.

This is reusable execution machinery, not an automatic optimizer for arbitrary
R functions. Each workflow still needs its own scientific and performance tests.
Batch limits bound data transferred into R, not every allocation inside DuckDB;
applications must retain their whole-process memory guards.

The new query capability targets the pinned Linux x86_64 / DuckDB 1.5.5 runtime.
It uses eight threads, a 12 GiB engine budget and no spill by default. Supported
query output uses Arrow conversion for scalar numeric, logical, UTF-8 text,
64-bit integer, decimal and temporal columns. Nested output types are rejected;
an application that registers its own native calculation may add further type
requirements. The current public streaming API is deprecated upstream, so a
DuckDB upgrade requires requalifying the query code.

Also includes the previously qualified bounded incremental Parquet writer,
with explicit append/finish/abort ownership and collision-safe publication.

No cross-platform qualification is claimed.

Build manifests describe capabilities and source identities. They do not grant
production qualification; applications must bind a successful qualification
decision to the exact package and engine artifacts they deploy.
