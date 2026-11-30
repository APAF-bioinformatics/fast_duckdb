# fastduckdb 0.2.1

Windows x86-64 is now a qualified platform for the native query scopes and the
incremental Parquet writer, in addition to Linux x86_64. The writer's capability
record and the query manifest name the platform they were built on
(`windows_x86_64` or `linux_x86_64`), and `cargo_locked` now records whether the
build passed `--locked`.

# fastduckdb 0.2.0 — release candidate, not yet published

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
the DIA adapter separately requires double quantities. The current public streaming
API is deprecated upstream, so upgrades require adapter requalification.

Also includes the previously qualified bounded incremental Parquet writer,
with explicit append/finish/abort ownership and collision-safe publication.

Validation and performance results must be attached before this candidate is
published. No whole-DIA or cross-platform qualification is claimed here.

Build manifests describe capabilities and source identities. They do not grant
production qualification; applications must bind a successful qualification
decision to the exact package and engine artifacts they deploy.
