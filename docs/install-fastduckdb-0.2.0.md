# Install fastduckdb 0.2.0 on Linux x86_64

The 0.2.0 source archive contains the package and local Rust crates, but does not
bundle external Rust dependencies. Its build uses a package-local Cargo cache
and offline compilation. Plain `R CMD INSTALL` on the untouched archive therefore
cannot bootstrap a clean machine; an existing user Cargo cache is not sufficient.

Use the version-specific installer attached to the v0.2.0 release. It verifies the
published source SHA-256, starts with an empty private Cargo cache, downloads the
versions locked in `Cargo.lock`, and then runs the unchanged offline package build.
Downloads occur only during installation, never during scientific execution.

## Prerequisites

- Linux x86_64; R >=4.2 with development headers and a working C toolchain/make.
- Rust/cargo meeting the package's minimum rustc 1.88.0, plus GNU coreutils and tar.
- Network access to crates.io during the explicit dependency-fetch step.
- A fresh build directory, adequate build memory/disk, and an R library without
  an existing fastduckdb installation. The tested build uses eight Rust jobs.
- For query use: DuckDB R 1.5.5, Arrow and nanoarrow already installed in the R
  library search path. The installer does not install or upgrade R dependencies.

## Download and install

Download the two release assets with the GitHub CLI (or from the release page in a browser):

```bash
mkdir fastduckdb-0.2.0-download
gh release download v0.2.0 --repo APAF-bioinformatics/fast_duckdb \
  --dir fastduckdb-0.2.0-download \
  --pattern fastduckdb_0.2.0.tar.gz --pattern install-fastduckdb-0.2.0.sh

bash fastduckdb-0.2.0-download/install-fastduckdb-0.2.0.sh \
  fastduckdb-0.2.0-download/fastduckdb_0.2.0.tar.gz \
  /absolute/path/to/new-r-library /absolute/path/to/new-build-directory
```

Use actual writable paths; the build directory must not exist before invocation.
The source hash is fixed to
`5ae7cbf229ab6f053d7e6463ebff8398b7ea52e3075f64f255e1626e9e6aadf8`.
Set `R_LIBS` before invocation if the required R dependencies live in another
library. After installation, prepend the new library to `.libPaths()` explicitly.
The build records toolchain versions, lock identity and completion in
`install-provenance.txt`. Preserve a failed build directory/log rather than
reusing it silently; a retry requires a different fresh directory.

This additive recipe does not replace or modify the v0.2.0 tag or source archive.
A successful clean build establishes installation and API compatibility, not
performance qualification of the resulting binary; any application that depends on
specific performance or memory behaviour must requalify its own build.
