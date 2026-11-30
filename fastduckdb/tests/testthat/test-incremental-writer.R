# The incremental writer and its capability record: the same checks on every qualified platform (Linux x86_64, Windows x86-64).
test_that("the capability and query manifests name the platform they were built on", {
  sysname <- Sys.info()[["sysname"]]
  machine <- Sys.info()[["machine"]]
  windows <- identical(sysname, "Windows") && machine %in% c("x86-64", "x86_64")
  linux <- identical(sysname, "Linux") && identical(machine, "x86_64")
  skip_if_not(windows || linux, "an unqualified platform")
  capability <- parquet_writer_capabilities()
  expect_identical(capability$api, "incremental-parquet-v2")
  expect_true(capability$supported)
  expect_identical(capability$platform, if (windows) "windows_x86_64" else "linux_x86_64")
  query <- readRDS(system.file("query-manifest.rds", package = "fastduckdb"))
  expect_identical(query$platform, capability$platform)
})

test_that("a table written in several batches reads back identical and leaves one file", {
  skip_unless_query_platform()
  skip_if_not_installed("duckdb")
  directory <- file.path(tempfile("fd-writer-"))
  dir.create(directory)
  on.exit(unlink(directory, recursive = TRUE), add = TRUE)
  path <- file.path(directory, "table.parquet")
  make <- function(first, n) {
    i <- seq.int(first, length.out = n)
    label <- character(length(i))
    label[] <- paste0("s", i %% 11L) # paste0() of a zero-length vector is "s", so fill an empty vector instead
    label[i %% 5L == 0L] <- NA_character_
    data.frame(id = i, value = (i %% 97L) / 7, flag = (i %% 3L) == 0L, label = label, stringsAsFactors = FALSE)
  }
  writer <- open_parquet_writer_fast(make(1L, 0L), path)
  for (first in c(1L, 10001L, 20001L)) append_parquet_writer_fast(writer, make(first, if (first == 20001L) 5000L else 10000L))
  close_parquet_writer_fast(writer)
  expect_identical(list.files(directory, all.files = TRUE, no.. = TRUE), "table.parquet")
  actual <- as.data.frame(read_parquet_fast(path, lazy_strings = FALSE))
  expected <- make(1L, 25000L)
  expect_identical(names(actual), names(expected))
  expect_identical(as.integer(actual$id), expected$id)
  expect_identical(as.numeric(actual$value), expected$value)
  expect_identical(as.logical(actual$flag), expected$flag)
  expect_identical(as.character(actual$label), expected$label)
  # an existing destination is refused, and the refused writer leaves nothing behind
  writer <- open_parquet_writer_fast(make(1L, 0L), path)
  append_parquet_writer_fast(writer, make(1L, 10L))
  expect_error(close_parquet_writer_fast(writer))
  expect_identical(list.files(directory, all.files = TRUE, no.. = TRUE), "table.parquet")
})

test_that("an aborted writer removes its temporary file", {
  skip_unless_query_platform()
  directory <- file.path(tempfile("fd-abort-"))
  dir.create(directory)
  on.exit(unlink(directory, recursive = TRUE), add = TRUE)
  path <- file.path(directory, "never.parquet")
  proto <- data.frame(x = numeric(), stringsAsFactors = FALSE)
  writer <- open_parquet_writer_fast(proto, path)
  append_parquet_writer_fast(writer, data.frame(x = c(1, 2, 3)))
  abort_parquet_writer_fast(writer)
  expect_identical(list.files(directory, all.files = TRUE, no.. = TRUE), character())
})
