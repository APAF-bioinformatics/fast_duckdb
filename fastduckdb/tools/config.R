# Note: Any variables prefixed with `.` are used for text
# replacement in the Makevars.in and Makevars.win.in

# check the packages MSRV first
source("tools/msrv.R")

# check DEBUG and NOT_CRAN environment variables
env_debug <- Sys.getenv("DEBUG")
env_not_cran <- Sys.getenv("NOT_CRAN")

# check if the vendored zip file exists
vendor_exists <- file.exists("src/rust/vendor.tar.xz")

is_not_cran <- env_not_cran != ""
is_debug <- env_debug != ""

if (is_debug) {
  # if we have DEBUG then we set not cran to true
  # CRAN is always release build
  is_not_cran <- TRUE
  message("Creating DEBUG build.")
}

if (!is_not_cran) {
  message("Building for CRAN.")
}

# we set cran flags only if NOT_CRAN is empty and if
# the vendored crates are present.
.cran_flags <- ifelse(
  !is_not_cran && vendor_exists,
  "-j 2 --offline",
  ""
)

# when DEBUG env var is present we use `--debug` build
.profile <- ifelse(is_debug, "", "--release")
.clean_targets <- ifelse(is_debug, "", "$(TARGET_DIR)")

# We specify this target when building for webR
webr_target <- "wasm32-unknown-emscripten"

# here we check if the platform we are building for is webr
is_wasm <- identical(R.version$platform, webr_target)

# print to terminal to inform we are building for webr
if (is_wasm) {
  message("Building for WebR")
}

# we check if we are making a debug build or not
# if so, the LIBDIR environment variable becomes:
# LIBDIR = $(TARGET_DIR)/{wasm32-unknown-emscripten}/debug
# this will be used to fill out the LIBDIR env var for Makevars.in
target_libpath <- if (is_wasm) "wasm32-unknown-emscripten" else NULL
cfg <- if (is_debug) "debug" else "release"

# used to replace @LIBDIR@
.libdir <- paste(c(target_libpath, cfg), collapse = "/")

# use this to replace @TARGET@
# we specify the target _only_ on webR
# there may be use cases later where this can be adapted or expanded
.target <- ifelse(is_wasm, paste0("--target=", webr_target), "")

# add panic exports only for WASM builds
.panic_exports <- ifelse(
  is_wasm,
  "CARGO_PROFILE_DEV_PANIC=\"abort\" CARGO_PROFILE_RELEASE_PANIC=\"abort\" ",
  ""
)

# read in the Makevars.in file checking
is_windows <- .Platform[["OS.type"]] == "windows"

# if windows we replace in the Makevars.win.in
mv_fp <- ifelse(
  is_windows,
  "src/Makevars.win.in",
  "src/Makevars.in"
)

# set the output file
mv_ofp <- ifelse(
  is_windows,
  "src/Makevars.win",
  "src/Makevars"
)

# delete the existing Makevars{.win/.wasm}
if (file.exists(mv_ofp)) {
  message("Cleaning previous `", mv_ofp, "`.")
  invisible(file.remove(mv_ofp))
}

# read as a single string
mv_txt <- readLines(mv_fp)

# replace placeholder values
new_txt <- gsub("@CRAN_FLAGS@", .cran_flags, mv_txt) |>
  gsub("@PROFILE@", .profile, x = _) |>
  gsub("@CLEAN_TARGET@", .clean_targets, x = _) |>
  gsub("@LIBDIR@", .libdir, x = _) |>
  gsub("@TARGET@", .target, x = _) |>
  gsub("@PANIC_EXPORTS@", .panic_exports, x = _) |>
  gsub("@QUERY_LIBS@", if (Sys.info()[["sysname"]] == "Linux") "-ldl" else "", x = _)

message("Writing `", mv_ofp, "`.")
con <- file(mv_ofp, open = "wb")
writeLines(new_txt, con, sep = "\n")
close(con)

message("`tools/config.R` has finished.")

# WFX-002: source identity is recorded at installation, never generated at analysis time.
source_paths <- c("DESCRIPTION", "tools/config.R", "src/Makevars.in", "src/rust/Cargo.lock",
  "R/incremental.R", "R/fastduckdb.R", "src/rust/document.rs", "src/rust/src/incremental.rs", "src/rust/src/write.rs",
  "src/rust/crates/fast_duckdb_engine/src/writer.rs")
source_hashes <- vapply(source_paths, function(path) {
  output <- system2("sha256sum", shQuote(path), stdout = TRUE)
  if (length(output) != 1L || !grepl("^[a-f0-9]{64} ", output)) stop("cannot hash writer source")
  substr(output, 1L, 64L)
}, character(1))
dir.create("inst", showWarnings = FALSE)
# Qualified platforms: Linux x86_64, and Windows x86-64 (R reports the machine as "x86-64" there; "x86_64" is accepted too).
sysname <- Sys.info()[["sysname"]]
machine <- Sys.info()[["machine"]]
qualified_linux <- identical(sysname, "Linux") && identical(machine, "x86_64")
qualified_windows <- identical(sysname, "Windows") && machine %in% c("x86-64", "x86_64")
platform_name <- if (qualified_windows) "windows_x86_64" else "linux_x86_64"
saveRDS(list(schema = 1L, api = "incremental-parquet-v2", input_modes = "r_columns", platform = platform_name,
  supported = qualified_linux || qualified_windows,
  upstream = "d78511504fbdb89fbf34bc26b22b3ff1524b0555", source_sha256 = source_hashes,
  columns = c("double", "integer", "logical", "character", "factor"),
  max_batch_rows = 10000L, max_batch_bytes = 67108864, max_threads = 8L,
  cargo_locked = !is_windows, rustc = system2("rustc", "--version", stdout = TRUE),
  cargo = system2("cargo", "--version", stdout = TRUE), r_version = R.version.string),
  "inst/incremental-manifest.rds", version = 3)

# PERF-108: the query interface is optional and separately capability-bound.
query_paths <- c("DESCRIPTION", "R/query.R", "R/query-writer.R", "src/rust/src/incremental.rs", "src/query/query.c", "src/query/query_duckdb.h",
  "src/query/query_init.c", "src/query/arrow_abi.h",
  "src/entrypoint.c", "src/rust/src/lib.rs", "inst/include/fastduckdb_query.h")
query_hashes <- vapply(query_paths, function(path) {
  output <- system2("sha256sum", shQuote(path), stdout = TRUE)
  if (length(output) != 1L || !grepl("^[a-f0-9]{64} ", output)) stop("cannot hash query source")
  substr(output, 1L, 64L)
}, character(1))
saveRDS(list(schema = 1L, api = "duckdb-c-scope-v1", registration_abi = 1L,
  source_sha256 = query_hashes, duckdb_package = "1.5.5", platform = platform_name,
  max_batch_rows = 10000L, max_batch_bytes = 67108864, threads = 8L,
  engine_limit = "12GiB", spill = FALSE, unsigned_extensions = FALSE,
  streaming_api_deprecated = TRUE, qualified = FALSE,
  experimental_owned_output = list(api = "owned-query-writer-v1", qualified = FALSE,
    retained_input_charged = TRUE)),
  "inst/query-manifest.rds", version = 3)
