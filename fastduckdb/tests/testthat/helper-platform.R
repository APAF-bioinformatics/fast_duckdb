# The native query scopes are qualified on Linux x86_64 and on Windows x86-64 (R reports "x86-64" there).
skip_unless_query_platform <- function() {
  sysname <- Sys.info()[["sysname"]]
  machine <- Sys.info()[["machine"]]
  qualified <- (identical(sysname, "Linux") && identical(machine, "x86_64")) ||
    (identical(sysname, "Windows") && machine %in% c("x86-64", "x86_64"))
  testthat::skip_if_not(qualified, "native query scopes need Linux x86_64 or Windows x86-64")
}
