/* MIT licensed. Native provider registration ABI, version 1. */
#ifndef FASTDUCKDB_QUERY_H
#define FASTDUCKDB_QUERY_H
/* connection is the public duckdb_connection, never an R-driver private pointer.
 * engine_library is the retained DuckDB DLL's absolute path.
 * Return NULL on success, or a borrowed static UTF-8 error message on failure.
 * Do not close the supplied connection or unload its engine. Do not call R from
 * DuckDB worker callbacks. Register the function with R_RegisterCCallable().
 * Provider and engine namespaces remain owned by the fastduckdb scope.
 */
typedef const char *(*fastduckdb_query_registration_v1)(void *connection,
                                                       const char *engine_library);
#endif
