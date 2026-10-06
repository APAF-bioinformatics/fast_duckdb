#!/usr/bin/env bash
# Bootstrap only at installation; the unchanged package then compiles offline.
set -euo pipefail
if [[ $# != 3 ]]; then
    echo 'Usage: bash install-fastduckdb-0.2.0.sh SOURCE.tar.gz R_LIBRARY NEW_WORK_DIRECTORY' >&2
    exit 2
fi
[[ "$(uname -s)" == Linux && "$(uname -m)" == x86_64 ]] || {
    echo 'This installer supports Linux x86_64 only.' >&2; exit 2;
}
archive=$(realpath -e -- "$1")
library=$(realpath -m -- "$2")
work=$(realpath -m -- "$3")
[[ ! -e "$work" && ! -e "$library/fastduckdb" && ! -e "$library/00LOCK-fastduckdb" ]] || {
    echo 'Use a fresh work directory and a library without fastduckdb or its install lock.' >&2
    exit 2
}
expected=5ae7cbf229ab6f053d7e6463ebff8398b7ea52e3075f64f255e1626e9e6aadf8
actual=$(sha256sum -- "$archive")
[[ "${actual%% *}" == "$expected" ]] || { echo 'Source archive SHA-256 mismatch.' >&2; exit 2; }
for tool in R cargo rustc make cc tar; do command -v "$tool" >/dev/null; done
mkdir -p -- "$library"
mkdir -- "$work"
tar -xzf "$archive" -C "$work"
source_dir="$work/fastduckdb"
cache="$source_dir/src/.cargo"
[[ ! -e "$cache" ]]
mkdir -- "$cache"
lock_before=$(sha256sum -- "$source_dir/src/rust/Cargo.lock")
{
    printf 'source_sha256=%s\n' "$expected"
    printf 'initial_private_cargo_cache=empty\n'
    printf 'dependency_lock=%s\n' "$lock_before"
    rustc --version
    cargo --version
    R --version
} > "$work/install-provenance.txt"
printf 'Fetching locked dependencies into the fresh package-local cache.\n'
CARGO_HOME="$cache" CARGO_NET_OFFLINE=false CARGO_HTTP_TIMEOUT=30 CARGO_NET_RETRY=1 \
    cargo fetch --locked --manifest-path "$source_dir/src/rust/Cargo.toml"
[[ "$(sha256sum -- "$source_dir/src/rust/Cargo.lock")" == "$lock_before" ]]
printf 'Installing the verified source offline with eight Rust build jobs.\n'
CARGO_HOME="$cache" CARGO_NET_OFFLINE=true CARGO_BUILD_JOBS=8 MAKEFLAGS=-j1 \
    R CMD INSTALL --library="$library" "$source_dir"
[[ "$(sha256sum -- "$source_dir/src/rust/Cargo.lock")" == "$lock_before" ]]
printf 'status=complete\n' >> "$work/install-provenance.txt"
printf 'Installed fastduckdb 0.2.0 in %s\n' "$library"
