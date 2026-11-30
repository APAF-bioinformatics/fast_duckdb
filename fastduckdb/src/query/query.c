/* Public DuckDB C API query ownership. No R driver internals. MIT licensed. */
#ifdef _WIN32
/* windows.h before the R headers (NOGDI keeps its ERROR macro out); the engine is loaded by path, so the DuckDB
 * declarations must not be dllimport (query_duckdb.h only takes their types). */
#define WIN32_LEAN_AND_MEAN
#define NOGDI
#define NOMINMAX
#include <windows.h>
#define DUCKDB_STATIC_BUILD
#endif
#define R_NO_REMAP
#include <R.h>
#include <Rinternals.h>
#include <R_ext/Rdynload.h>
#if (defined(__linux__) || defined(_WIN32)) && defined(__x86_64__)
#include <limits.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <math.h>
#ifdef _WIN32
/* The Linux branch loads the engine with dlopen/dlsym/dlclose at two load sites and two unload sites. On Windows the
 * same call sites use these wrappers: LoadLibraryW on the UTF-8 path converted to UTF-16, GetProcAddress, FreeLibrary
 * (reference counted like dlopen/dlclose, so an engine already loaded by the duckdb package is shared, not duplicated). */
#define RTLD_NOW 0
#define RTLD_LOCAL 0
static void *fd_dlopen(const char *utf8_path) {
    int count = MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, utf8_path, -1, NULL, 0);
    if (count <= 0) return NULL;
    wchar_t *wide = (wchar_t *)malloc((size_t)count * sizeof(wchar_t));
    if (!wide) return NULL;
    HMODULE module = NULL;
    if (MultiByteToWideChar(CP_UTF8, MB_ERR_INVALID_CHARS, utf8_path, -1, wide, count) > 0) module = LoadLibraryW(wide);
    free(wide);
    return (void *)module;
}
static void *fd_dlsym(void *handle, const char *name) {
    void (*symbol)(void) = (void (*)(void))GetProcAddress((HMODULE)handle, name);
    return (void *)symbol;
}
static int fd_dlclose(void *handle) { return FreeLibrary((HMODULE)handle) ? 0 : 1; }
#define dlopen(path, flags) fd_dlopen(path)
#define dlsym(handle, name) fd_dlsym((handle), (name))
#define dlclose(handle) fd_dlclose(handle)
#else
#include <dlfcn.h>
#endif
#include "query_duckdb.h"
#include "arrow_abi.h"
static __typeof__(&duckdb_open_ext) api_open_ext;
#define duckdb_open_ext api_open_ext
static __typeof__(&duckdb_close) api_close;
#define duckdb_close api_close
static __typeof__(&duckdb_connect) api_connect;
#define duckdb_connect api_connect
static __typeof__(&duckdb_disconnect) api_disconnect;
#define duckdb_disconnect api_disconnect
static __typeof__(&duckdb_create_config) api_create_config;
#define duckdb_create_config api_create_config
static __typeof__(&duckdb_set_config) api_set_config;
#define duckdb_set_config api_set_config
static __typeof__(&duckdb_destroy_config) api_destroy_config;
#define duckdb_destroy_config api_destroy_config
static __typeof__(&duckdb_free) api_free;
#define duckdb_free api_free
static __typeof__(&duckdb_prepare) api_prepare;
#define duckdb_prepare api_prepare
static __typeof__(&duckdb_prepare_error) api_prepare_error;
#define duckdb_prepare_error api_prepare_error
static __typeof__(&duckdb_destroy_prepare) api_destroy_prepare;
#define duckdb_destroy_prepare api_destroy_prepare
static __typeof__(&duckdb_execute_prepared) api_execute_prepared;
#define duckdb_execute_prepared api_execute_prepared
static __typeof__(&duckdb_execute_prepared_streaming) api_execute_prepared_streaming;
#define duckdb_execute_prepared_streaming api_execute_prepared_streaming
static __typeof__(&duckdb_prepared_statement_type) api_prepared_statement_type;
#define duckdb_prepared_statement_type api_prepared_statement_type
static __typeof__(&duckdb_destroy_result) api_destroy_result;
#define duckdb_destroy_result api_destroy_result
static __typeof__(&duckdb_result_error) api_result_error;
#define duckdb_result_error api_result_error
static __typeof__(&duckdb_fetch_chunk) api_fetch_chunk;
#define duckdb_fetch_chunk api_fetch_chunk
static __typeof__(&duckdb_destroy_data_chunk) api_destroy_data_chunk;
#define duckdb_destroy_data_chunk api_destroy_data_chunk
static __typeof__(&duckdb_data_chunk_get_size) api_data_chunk_get_size;
#define duckdb_data_chunk_get_size api_data_chunk_get_size
static __typeof__(&duckdb_data_chunk_get_vector) api_data_chunk_get_vector;
#define duckdb_data_chunk_get_vector api_data_chunk_get_vector
static __typeof__(&duckdb_vector_get_data) api_vector_get_data;
#define duckdb_vector_get_data api_vector_get_data
static __typeof__(&duckdb_vector_get_validity) api_vector_get_validity;
#define duckdb_vector_get_validity api_vector_get_validity
static __typeof__(&duckdb_validity_row_is_valid) api_validity_row_is_valid;
#define duckdb_validity_row_is_valid api_validity_row_is_valid
static __typeof__(&duckdb_column_count) api_column_count;
#define duckdb_column_count api_column_count
static __typeof__(&duckdb_column_type) api_column_type;
#define duckdb_column_type api_column_type
static __typeof__(&duckdb_column_name) api_column_name;
#define duckdb_column_name api_column_name
static __typeof__(&duckdb_string_t_length) api_string_t_length;
#define duckdb_string_t_length api_string_t_length
static __typeof__(&duckdb_string_t_data) api_string_t_data;
#define duckdb_string_t_data api_string_t_data
static __typeof__(&duckdb_interrupt) api_interrupt;
#define duckdb_interrupt api_interrupt

static __typeof__(&duckdb_column_logical_type) api_column_logical_type;
#define duckdb_column_logical_type api_column_logical_type
static __typeof__(&duckdb_destroy_logical_type) api_destroy_logical_type;
#define duckdb_destroy_logical_type api_destroy_logical_type
static __typeof__(&duckdb_create_data_chunk) api_create_data_chunk;
#define duckdb_create_data_chunk api_create_data_chunk
static __typeof__(&duckdb_connection_get_arrow_options) api_connection_get_arrow_options;
#define duckdb_connection_get_arrow_options api_connection_get_arrow_options
static __typeof__(&duckdb_destroy_arrow_options) api_destroy_arrow_options;
#define duckdb_destroy_arrow_options api_destroy_arrow_options
static __typeof__(&duckdb_to_arrow_schema) api_to_arrow_schema;
#define duckdb_to_arrow_schema api_to_arrow_schema
static __typeof__(&duckdb_data_chunk_to_arrow) api_data_chunk_to_arrow;
#define duckdb_data_chunk_to_arrow api_data_chunk_to_arrow
static __typeof__(&duckdb_error_data_has_error) api_error_data_has_error;
#define duckdb_error_data_has_error api_error_data_has_error
static __typeof__(&duckdb_error_data_message) api_error_data_message;
#define duckdb_error_data_message api_error_data_message
static __typeof__(&duckdb_destroy_error_data) api_destroy_error_data;
#define duckdb_destroy_error_data api_destroy_error_data
static __typeof__(&duckdb_schema_from_arrow) api_schema_from_arrow;
#define duckdb_schema_from_arrow api_schema_from_arrow
static __typeof__(&duckdb_data_chunk_from_arrow) api_data_chunk_from_arrow;
#define duckdb_data_chunk_from_arrow api_data_chunk_from_arrow
static __typeof__(&duckdb_destroy_arrow_converted_schema) api_destroy_arrow_converted_schema;
#define duckdb_destroy_arrow_converted_schema api_destroy_arrow_converted_schema
static __typeof__(&duckdb_appender_create_ext) api_appender_create_ext;
#define duckdb_appender_create_ext api_appender_create_ext
static __typeof__(&duckdb_append_data_chunk) api_append_data_chunk;
#define duckdb_append_data_chunk api_append_data_chunk
static __typeof__(&duckdb_appender_close) api_appender_close;
#define duckdb_appender_close api_appender_close
static __typeof__(&duckdb_appender_destroy) api_appender_destroy;
#define duckdb_appender_destroy api_appender_destroy
static __typeof__(&duckdb_appender_error) api_appender_error;
#define duckdb_appender_error api_appender_error

static __typeof__(&duckdb_nparams) api_nparams;
#define duckdb_nparams api_nparams
static __typeof__(&duckdb_bind_parameter_index) api_bind_parameter_index;
#define duckdb_bind_parameter_index api_bind_parameter_index
static __typeof__(&duckdb_bind_null) api_bind_null;
#define duckdb_bind_null api_bind_null
static __typeof__(&duckdb_bind_boolean) api_bind_boolean;
#define duckdb_bind_boolean api_bind_boolean
static __typeof__(&duckdb_bind_int32) api_bind_int32;
#define duckdb_bind_int32 api_bind_int32
static __typeof__(&duckdb_bind_double) api_bind_double;
#define duckdb_bind_double api_bind_double
static __typeof__(&duckdb_bind_varchar_length) api_bind_varchar_length;
#define duckdb_bind_varchar_length api_bind_varchar_length
static char *engine_path = NULL;
typedef struct QueryResult QueryResult;
typedef struct {
    void *library;
    duckdb_database database;
    duckdb_connection connection;
    QueryResult *active;
} QueryScope;
struct QueryResult {
    QueryScope *scope;
    duckdb_prepared_statement prepared;
    duckdb_result result;
    duckdb_data_chunk chunk;
    duckdb_arrow_options arrow_options;
    int closed;
    int done;
};

static void clear_result(QueryResult *result) {
    if (!result || result->closed) return;
    if (result->chunk) duckdb_destroy_data_chunk(&result->chunk);
    if (result->arrow_options) duckdb_destroy_arrow_options(&result->arrow_options);
    duckdb_destroy_result(&result->result);
    if (result->prepared) duckdb_destroy_prepare(&result->prepared);
    if (result->scope && result->scope->active == result) result->scope->active = NULL;
    result->closed = 1;
}
static void close_scope(QueryScope *scope) {
    if (!scope) return;
    clear_result(scope->active);
    if (scope->connection) duckdb_disconnect(&scope->connection);
    if (scope->database) duckdb_close(&scope->database);
    if (scope->library) { dlclose(scope->library); scope->library = NULL; }
}
static void scope_finalizer(SEXP pointer) {
    QueryScope *scope = R_ExternalPtrAddr(pointer);
    close_scope(scope);
    free(scope);
    R_ClearExternalPtr(pointer);
}
static void result_finalizer(SEXP pointer) {
    QueryResult *result = R_ExternalPtrAddr(pointer);
    clear_result(result);
    free(result);
    R_ClearExternalPtr(pointer);
}
static QueryScope *get_scope(SEXP pointer, int require_open) {
    if (TYPEOF(pointer) != EXTPTRSXP || R_ExternalPtrTag(pointer) != Rf_install("fastduckdb_query_scope_v1"))
        Rf_error("invalid fastduckdb query scope");
    QueryScope *scope = R_ExternalPtrAddr(pointer);
    if (!scope || (require_open && !scope->connection)) Rf_error("query scope is closed");
    return scope;
}
static QueryResult *get_result(SEXP pointer, int require_open) {
    if (TYPEOF(pointer) != EXTPTRSXP || R_ExternalPtrTag(pointer) != Rf_install("fastduckdb_query_result_v1"))
        Rf_error("invalid fastduckdb query result");
    QueryResult *result = R_ExternalPtrAddr(pointer);
    if (!result || (require_open && result->closed)) Rf_error("query result is closed");
    return result;
}
static const char *scalar_string(SEXP x) {
    if (TYPEOF(x) != STRSXP || XLENGTH(x) != 1 || STRING_ELT(x, 0) == NA_STRING)
        Rf_error("expected one nonmissing string");
    return Rf_translateCharUTF8(STRING_ELT(x, 0));
}
static void result_error(QueryResult *result, const char *message) {
    char text[1024];
    snprintf(text, sizeof(text), "%s", message ? message : "query failed");
    clear_result(result);
    Rf_error("%s", text);
}

SEXP fd_query_open(SEXP path, SEXP owner) {
    const char *library_path = scalar_string(path);
    if (engine_path && strcmp(engine_path, library_path)) Rf_error("cannot mix DuckDB engine libraries");
    QueryScope *scope = calloc(1, sizeof(QueryScope));
    if (!scope) Rf_error("cannot allocate query scope");
    SEXP pointer = PROTECT(R_MakeExternalPtr(scope, Rf_install("fastduckdb_query_scope_v1"), owner));
    R_RegisterCFinalizerEx(pointer, scope_finalizer, TRUE);
    scope->library = dlopen(library_path, RTLD_NOW | RTLD_LOCAL);
    if (!scope->library) { close_scope(scope); Rf_error("cannot retain DuckDB engine library"); }
    api_open_ext = (__typeof__(api_open_ext))dlsym(scope->library, "duckdb_open_ext");
    if (!api_open_ext) { close_scope(scope); Rf_error("missing public DuckDB symbol: open_ext"); }
    api_close = (__typeof__(api_close))dlsym(scope->library, "duckdb_close");
    if (!api_close) { close_scope(scope); Rf_error("missing public DuckDB symbol: close"); }
    api_connect = (__typeof__(api_connect))dlsym(scope->library, "duckdb_connect");
    if (!api_connect) { close_scope(scope); Rf_error("missing public DuckDB symbol: connect"); }
    api_disconnect = (__typeof__(api_disconnect))dlsym(scope->library, "duckdb_disconnect");
    if (!api_disconnect) { close_scope(scope); Rf_error("missing public DuckDB symbol: disconnect"); }
    api_create_config = (__typeof__(api_create_config))dlsym(scope->library, "duckdb_create_config");
    if (!api_create_config) { close_scope(scope); Rf_error("missing public DuckDB symbol: create_config"); }
    api_set_config = (__typeof__(api_set_config))dlsym(scope->library, "duckdb_set_config");
    if (!api_set_config) { close_scope(scope); Rf_error("missing public DuckDB symbol: set_config"); }
    api_destroy_config = (__typeof__(api_destroy_config))dlsym(scope->library, "duckdb_destroy_config");
    if (!api_destroy_config) { close_scope(scope); Rf_error("missing public DuckDB symbol: destroy_config"); }
    api_free = (__typeof__(api_free))dlsym(scope->library, "duckdb_free");
    if (!api_free) { close_scope(scope); Rf_error("missing public DuckDB symbol: free"); }
    api_prepare = (__typeof__(api_prepare))dlsym(scope->library, "duckdb_prepare");
    if (!api_prepare) { close_scope(scope); Rf_error("missing public DuckDB symbol: prepare"); }
    api_prepare_error = (__typeof__(api_prepare_error))dlsym(scope->library, "duckdb_prepare_error");
    if (!api_prepare_error) { close_scope(scope); Rf_error("missing public DuckDB symbol: prepare_error"); }
    api_destroy_prepare = (__typeof__(api_destroy_prepare))dlsym(scope->library, "duckdb_destroy_prepare");
    if (!api_destroy_prepare) { close_scope(scope); Rf_error("missing public DuckDB symbol: destroy_prepare"); }
    api_execute_prepared = (__typeof__(api_execute_prepared))dlsym(scope->library, "duckdb_execute_prepared");
    if (!api_execute_prepared) { close_scope(scope); Rf_error("missing public DuckDB symbol: execute_prepared"); }
    api_execute_prepared_streaming = (__typeof__(api_execute_prepared_streaming))dlsym(scope->library, "duckdb_execute_prepared_streaming");
    if (!api_execute_prepared_streaming) { close_scope(scope); Rf_error("missing public DuckDB symbol: execute_prepared_streaming"); }
    api_prepared_statement_type = (__typeof__(api_prepared_statement_type))dlsym(scope->library, "duckdb_prepared_statement_type");
    if (!api_prepared_statement_type) { close_scope(scope); Rf_error("missing public DuckDB symbol: prepared_statement_type"); }
    api_destroy_result = (__typeof__(api_destroy_result))dlsym(scope->library, "duckdb_destroy_result");
    if (!api_destroy_result) { close_scope(scope); Rf_error("missing public DuckDB symbol: destroy_result"); }
    api_result_error = (__typeof__(api_result_error))dlsym(scope->library, "duckdb_result_error");
    if (!api_result_error) { close_scope(scope); Rf_error("missing public DuckDB symbol: result_error"); }
    api_fetch_chunk = (__typeof__(api_fetch_chunk))dlsym(scope->library, "duckdb_fetch_chunk");
    if (!api_fetch_chunk) { close_scope(scope); Rf_error("missing public DuckDB symbol: fetch_chunk"); }
    api_destroy_data_chunk = (__typeof__(api_destroy_data_chunk))dlsym(scope->library, "duckdb_destroy_data_chunk");
    if (!api_destroy_data_chunk) { close_scope(scope); Rf_error("missing public DuckDB symbol: destroy_data_chunk"); }
    api_data_chunk_get_size = (__typeof__(api_data_chunk_get_size))dlsym(scope->library, "duckdb_data_chunk_get_size");
    if (!api_data_chunk_get_size) { close_scope(scope); Rf_error("missing public DuckDB symbol: data_chunk_get_size"); }
    api_data_chunk_get_vector = (__typeof__(api_data_chunk_get_vector))dlsym(scope->library, "duckdb_data_chunk_get_vector");
    if (!api_data_chunk_get_vector) { close_scope(scope); Rf_error("missing public DuckDB symbol: data_chunk_get_vector"); }
    api_vector_get_data = (__typeof__(api_vector_get_data))dlsym(scope->library, "duckdb_vector_get_data");
    if (!api_vector_get_data) { close_scope(scope); Rf_error("missing public DuckDB symbol: vector_get_data"); }
    api_vector_get_validity = (__typeof__(api_vector_get_validity))dlsym(scope->library, "duckdb_vector_get_validity");
    if (!api_vector_get_validity) { close_scope(scope); Rf_error("missing public DuckDB symbol: vector_get_validity"); }
    api_validity_row_is_valid = (__typeof__(api_validity_row_is_valid))dlsym(scope->library, "duckdb_validity_row_is_valid");
    if (!api_validity_row_is_valid) { close_scope(scope); Rf_error("missing public DuckDB symbol: validity_row_is_valid"); }
    api_column_count = (__typeof__(api_column_count))dlsym(scope->library, "duckdb_column_count");
    if (!api_column_count) { close_scope(scope); Rf_error("missing public DuckDB symbol: column_count"); }
    api_column_type = (__typeof__(api_column_type))dlsym(scope->library, "duckdb_column_type");
    if (!api_column_type) { close_scope(scope); Rf_error("missing public DuckDB symbol: column_type"); }
    api_column_name = (__typeof__(api_column_name))dlsym(scope->library, "duckdb_column_name");
    if (!api_column_name) { close_scope(scope); Rf_error("missing public DuckDB symbol: column_name"); }
    api_string_t_length = (__typeof__(api_string_t_length))dlsym(scope->library, "duckdb_string_t_length");
    if (!api_string_t_length) { close_scope(scope); Rf_error("missing public DuckDB symbol: string_t_length"); }
    api_string_t_data = (__typeof__(api_string_t_data))dlsym(scope->library, "duckdb_string_t_data");
    if (!api_string_t_data) { close_scope(scope); Rf_error("missing public DuckDB symbol: string_t_data"); }
    api_interrupt = (__typeof__(api_interrupt))dlsym(scope->library, "duckdb_interrupt");
    if (!api_interrupt) { close_scope(scope); Rf_error("missing public DuckDB symbol: interrupt"); }
    api_column_logical_type = (__typeof__(api_column_logical_type))dlsym(scope->library, "duckdb_column_logical_type");
    if (!api_column_logical_type) { close_scope(scope); Rf_error("missing public DuckDB symbol: column_logical_type"); }
    api_destroy_logical_type = (__typeof__(api_destroy_logical_type))dlsym(scope->library, "duckdb_destroy_logical_type");
    if (!api_destroy_logical_type) { close_scope(scope); Rf_error("missing public DuckDB symbol: destroy_logical_type"); }
    api_create_data_chunk = (__typeof__(api_create_data_chunk))dlsym(scope->library, "duckdb_create_data_chunk");
    if (!api_create_data_chunk) { close_scope(scope); Rf_error("missing public DuckDB symbol: create_data_chunk"); }
    api_connection_get_arrow_options = (__typeof__(api_connection_get_arrow_options))dlsym(scope->library, "duckdb_connection_get_arrow_options");
    if (!api_connection_get_arrow_options) { close_scope(scope); Rf_error("missing public DuckDB symbol: connection_get_arrow_options"); }
    api_destroy_arrow_options = (__typeof__(api_destroy_arrow_options))dlsym(scope->library, "duckdb_destroy_arrow_options");
    if (!api_destroy_arrow_options) { close_scope(scope); Rf_error("missing public DuckDB symbol: destroy_arrow_options"); }
    api_to_arrow_schema = (__typeof__(api_to_arrow_schema))dlsym(scope->library, "duckdb_to_arrow_schema");
    if (!api_to_arrow_schema) { close_scope(scope); Rf_error("missing public DuckDB symbol: to_arrow_schema"); }
    api_data_chunk_to_arrow = (__typeof__(api_data_chunk_to_arrow))dlsym(scope->library, "duckdb_data_chunk_to_arrow");
    if (!api_data_chunk_to_arrow) { close_scope(scope); Rf_error("missing public DuckDB symbol: data_chunk_to_arrow"); }
    api_error_data_has_error = (__typeof__(api_error_data_has_error))dlsym(scope->library, "duckdb_error_data_has_error");
    if (!api_error_data_has_error) { close_scope(scope); Rf_error("missing public DuckDB symbol: error_data_has_error"); }
    api_error_data_message = (__typeof__(api_error_data_message))dlsym(scope->library, "duckdb_error_data_message");
    if (!api_error_data_message) { close_scope(scope); Rf_error("missing public DuckDB symbol: error_data_message"); }
    api_destroy_error_data = (__typeof__(api_destroy_error_data))dlsym(scope->library, "duckdb_destroy_error_data");
    if (!api_destroy_error_data) { close_scope(scope); Rf_error("missing public DuckDB symbol: destroy_error_data"); }
    api_schema_from_arrow = (__typeof__(api_schema_from_arrow))dlsym(scope->library, "duckdb_schema_from_arrow");
    if (!api_schema_from_arrow) { close_scope(scope); Rf_error("missing public DuckDB symbol: schema_from_arrow"); }
    api_data_chunk_from_arrow = (__typeof__(api_data_chunk_from_arrow))dlsym(scope->library, "duckdb_data_chunk_from_arrow");
    if (!api_data_chunk_from_arrow) { close_scope(scope); Rf_error("missing public DuckDB symbol: data_chunk_from_arrow"); }
    api_destroy_arrow_converted_schema = (__typeof__(api_destroy_arrow_converted_schema))dlsym(scope->library, "duckdb_destroy_arrow_converted_schema");
    if (!api_destroy_arrow_converted_schema) { close_scope(scope); Rf_error("missing public DuckDB symbol: destroy_arrow_converted_schema"); }
    api_appender_create_ext = (__typeof__(api_appender_create_ext))dlsym(scope->library, "duckdb_appender_create_ext");
    if (!api_appender_create_ext) { close_scope(scope); Rf_error("missing public DuckDB symbol: appender_create_ext"); }
    api_append_data_chunk = (__typeof__(api_append_data_chunk))dlsym(scope->library, "duckdb_append_data_chunk");
    if (!api_append_data_chunk) { close_scope(scope); Rf_error("missing public DuckDB symbol: append_data_chunk"); }
    api_appender_close = (__typeof__(api_appender_close))dlsym(scope->library, "duckdb_appender_close");
    if (!api_appender_close) { close_scope(scope); Rf_error("missing public DuckDB symbol: appender_close"); }
    api_appender_destroy = (__typeof__(api_appender_destroy))dlsym(scope->library, "duckdb_appender_destroy");
    if (!api_appender_destroy) { close_scope(scope); Rf_error("missing public DuckDB symbol: appender_destroy"); }
    api_appender_error = (__typeof__(api_appender_error))dlsym(scope->library, "duckdb_appender_error");
    if (!api_appender_error) { close_scope(scope); Rf_error("missing public DuckDB symbol: appender_error"); }
    api_nparams = (__typeof__(api_nparams))dlsym(scope->library, "duckdb_nparams");
    if (!api_nparams) { close_scope(scope); Rf_error("missing public DuckDB symbol: nparams"); }
    api_bind_parameter_index = (__typeof__(api_bind_parameter_index))dlsym(scope->library, "duckdb_bind_parameter_index");
    if (!api_bind_parameter_index) { close_scope(scope); Rf_error("missing public DuckDB symbol: bind_parameter_index"); }
    api_bind_null = (__typeof__(api_bind_null))dlsym(scope->library, "duckdb_bind_null");
    if (!api_bind_null) { close_scope(scope); Rf_error("missing public DuckDB symbol: bind_null"); }
    api_bind_boolean = (__typeof__(api_bind_boolean))dlsym(scope->library, "duckdb_bind_boolean");
    if (!api_bind_boolean) { close_scope(scope); Rf_error("missing public DuckDB symbol: bind_boolean"); }
    api_bind_int32 = (__typeof__(api_bind_int32))dlsym(scope->library, "duckdb_bind_int32");
    if (!api_bind_int32) { close_scope(scope); Rf_error("missing public DuckDB symbol: bind_int32"); }
    api_bind_double = (__typeof__(api_bind_double))dlsym(scope->library, "duckdb_bind_double");
    if (!api_bind_double) { close_scope(scope); Rf_error("missing public DuckDB symbol: bind_double"); }
    api_bind_varchar_length = (__typeof__(api_bind_varchar_length))dlsym(scope->library, "duckdb_bind_varchar_length");
    if (!api_bind_varchar_length) { close_scope(scope); Rf_error("missing public DuckDB symbol: bind_varchar_length"); }
    if (!engine_path) {
        engine_path = strdup(library_path);
        if (!engine_path) { close_scope(scope); Rf_error("cannot retain engine path"); }
    }
    duckdb_config config = NULL;
    duckdb_state status = duckdb_create_config(&config);
    const char *keys[] = {"threads", "memory_limit", "allow_unsigned_extensions", "temp_directory", "max_temp_directory_size"};
    const char *values[] = {"8", "12GiB", "false", "", "0B"};
    for (int i = 0; status == DuckDBSuccess && i < 5; i++) status = duckdb_set_config(config, keys[i], values[i]);
    char *message = NULL;
    if (status == DuckDBSuccess) status = duckdb_open_ext(NULL, &scope->database, config, &message);
    duckdb_destroy_config(&config);
    if (status == DuckDBSuccess) status = duckdb_connect(scope->database, &scope->connection);
    if (status != DuckDBSuccess) {
        char text[1024]; snprintf(text, sizeof(text), "%s", message ? message : "cannot open query scope");
        if (message) duckdb_free(message);
        close_scope(scope);
        Rf_error("%s", text);
    }
    UNPROTECT(1);
    return pointer;
}
SEXP fd_query_close(SEXP pointer) { close_scope(get_scope(pointer, 0)); return R_NilValue; }
SEXP fd_query_valid(SEXP pointer) { return Rf_ScalarLogical(get_scope(pointer, 0)->connection != NULL); }
SEXP fd_query_interrupt(SEXP pointer) { duckdb_interrupt(get_scope(pointer, 1)->connection); return R_NilValue; }
SEXP fd_query_send(SEXP pointer, SEXP query, SEXP execute, SEXP params) {
    QueryScope *scope = get_scope(pointer, 1);
    const char *sql = scalar_string(query);
    if (TYPEOF(execute) != LGLSXP || XLENGTH(execute) != 1 || LOGICAL(execute)[0] == NA_LOGICAL)
        Rf_error("invalid execution mode");
    if (scope->active) Rf_error("clear the active result before starting another query");
    QueryResult *result = calloc(1, sizeof(QueryResult));
    if (!result) Rf_error("cannot allocate query result");
    result->scope = scope;
    SEXP handle = PROTECT(R_MakeExternalPtr(result, Rf_install("fastduckdb_query_result_v1"), pointer));
    R_RegisterCFinalizerEx(handle, result_finalizer, TRUE);
    scope->active = result;
    if (duckdb_prepare(scope->connection, sql, &result->prepared) != DuckDBSuccess)
        result_error(result, duckdb_prepare_error(result->prepared));
    if (TYPEOF(params) != VECSXP || (idx_t)XLENGTH(params) != duckdb_nparams(result->prepared))
        result_error(result, "query parameter count differs");
    SEXP parameter_names = Rf_getAttrib(params, R_NamesSymbol);
    for (R_xlen_t i = 0; i < XLENGTH(params); i++) {
        idx_t index = (idx_t)i + 1;
        if (parameter_names != R_NilValue) {
            if (STRING_ELT(parameter_names, i) == NA_STRING ||
                duckdb_bind_parameter_index(result->prepared, &index,
                    Rf_translateCharUTF8(STRING_ELT(parameter_names, i))) != DuckDBSuccess)
                result_error(result, "unknown named query parameter");
        }
        SEXP value = VECTOR_ELT(params, i);
        duckdb_state bound = DuckDBError;
        if (value == R_NilValue) bound = duckdb_bind_null(result->prepared, index);
        else {
            if (XLENGTH(value) != 1 || Rf_getAttrib(value, R_ClassSymbol) != R_NilValue) result_error(result, "query parameters require unclassed scalar values");
            switch (TYPEOF(value)) {
            case LGLSXP: bound = LOGICAL(value)[0] == NA_LOGICAL ? duckdb_bind_null(result->prepared,index) :
                duckdb_bind_boolean(result->prepared,index,LOGICAL(value)[0]); break;
            case INTSXP: bound = INTEGER(value)[0] == NA_INTEGER ? duckdb_bind_null(result->prepared,index) :
                duckdb_bind_int32(result->prepared,index,INTEGER(value)[0]); break;
            case REALSXP: bound = R_IsNA(REAL(value)[0]) ? duckdb_bind_null(result->prepared,index) :
                duckdb_bind_double(result->prepared,index,REAL(value)[0]); break;
            case STRSXP:
                if (STRING_ELT(value,0) == NA_STRING) bound = duckdb_bind_null(result->prepared,index);
                else { const char *text = Rf_translateCharUTF8(STRING_ELT(value,0));
                    bound = duckdb_bind_varchar_length(result->prepared,index,text,strlen(text)); }
                break;
            default: result_error(result, "unsupported query parameter type");
            }
        }
        if (bound != DuckDBSuccess) result_error(result, "query parameter binding failed");
    }
    if (LOGICAL(execute)[0] && duckdb_prepared_statement_type(result->prepared) == DUCKDB_STATEMENT_TYPE_SELECT)
        result_error(result, "SELECT requires bounded query fetching");
    duckdb_state status = LOGICAL(execute)[0] ?
        duckdb_execute_prepared(result->prepared, &result->result) :
        duckdb_execute_prepared_streaming(result->prepared, &result->result);
    if (status != DuckDBSuccess) result_error(result, duckdb_result_error(&result->result));
    UNPROTECT(1);
    return handle;
}
SEXP fd_query_clear(SEXP pointer) { clear_result(get_result(pointer, 0)); return R_NilValue; }
SEXP fd_query_done(SEXP pointer) { return Rf_ScalarLogical(get_result(pointer, 1)->done); }

static void arrow_error(QueryResult *result, duckdb_error_data error) {
    if (!error) return;
    if (duckdb_error_data_has_error(error)) {
        char message[1024];
        snprintf(message, sizeof(message), "%s", duckdb_error_data_message(error));
        duckdb_destroy_error_data(&error);
        result_error(result, message);
    }
    duckdb_destroy_error_data(&error);
}
static void *arrow_pointer(SEXP value, const char *class_name) {
    if (TYPEOF(value) != EXTPTRSXP || !Rf_inherits(value, class_name) || !R_ExternalPtrAddr(value))
        Rf_error("invalid Arrow C data pointer");
    return R_ExternalPtrAddr(value);
}
/* Export owned Arrow data; use Arrow's existing R conversion, not another converter. */
typedef struct {
    void (*release)(struct ArrowArray *);
    void *private_data;
    void *engine;
} OwnedQueryArray;

static void release_owned_query_array(struct ArrowArray *array) {
    OwnedQueryArray *owner = array->private_data;
    array->private_data = owner->private_data;
    array->release = owner->release;
    owner->release(array);
    dlclose(owner->engine);
    free(owner);
}

SEXP fd_query_fetch(SEXP pointer, SEXP array_pointer, SEXP schema_pointer) {
    QueryResult *result = get_result(pointer, 1);
    struct ArrowArray *array = arrow_pointer(array_pointer, "nanoarrow_array");
    struct ArrowSchema *schema = arrow_pointer(schema_pointer, "nanoarrow_schema");
    if (array->release || schema->release) Rf_error("Arrow output pointers must be empty");
    R_CheckUserInterrupt();
    if (result->chunk) duckdb_destroy_data_chunk(&result->chunk);
    if (!result->arrow_options) duckdb_connection_get_arrow_options(result->scope->connection, &result->arrow_options);
    idx_t columns = duckdb_column_count(&result->result);
    duckdb_logical_type *types = (duckdb_logical_type *)R_alloc(columns, sizeof(duckdb_logical_type));
    const char **names = (const char **)R_alloc(columns, sizeof(char *));
    for (idx_t i = 0; i < columns; i++) {
        types[i] = duckdb_column_logical_type(&result->result, i);
        names[i] = duckdb_column_name(&result->result, i);
    }
    duckdb_error_data error = duckdb_to_arrow_schema(result->arrow_options, types, names, columns, schema);
    if (!result->done) result->chunk = duckdb_fetch_chunk(result->result);
    if (!result->chunk) {
        result->done = 1;
        result->chunk = duckdb_create_data_chunk(types, columns);
    }
    for (idx_t i = 0; i < columns; i++) duckdb_destroy_logical_type(&types[i]);
    arrow_error(result, error);
    const char *failure = duckdb_result_error(&result->result);
    if (failure && *failure) result_error(result, failure);
    idx_t rows = duckdb_data_chunk_get_size(result->chunk);
    if (rows > 10000) result_error(result, "query chunk exceeds 10000 rows");
    uint64_t bytes = 0;
    for (idx_t column = 0; column < columns; column++) {
        duckdb_type type = duckdb_column_type(&result->result, column);
        if (type == DUCKDB_TYPE_LIST || type == DUCKDB_TYPE_STRUCT || type == DUCKDB_TYPE_MAP ||
            type == DUCKDB_TYPE_UNION || type == DUCKDB_TYPE_ARRAY)
            result_error(result, "nested query output requires a separate bounded contract");
        bytes += 96 * (rows + 1);
        if (rows && (type == DUCKDB_TYPE_VARCHAR || type == DUCKDB_TYPE_BLOB)) {
            duckdb_vector vector = duckdb_data_chunk_get_vector(result->chunk, column);
            duckdb_string_t *values = duckdb_vector_get_data(vector);
            uint64_t *validity = duckdb_vector_get_validity(vector);
            for (idx_t row = 0; row < rows; row++) if (duckdb_validity_row_is_valid(validity, row))
                bytes += duckdb_string_t_length(values[row]);
        }
        if (bytes > 67108864) result_error(result, "expanded query batch exceeds 64 MiB");
    }
    arrow_error(result, duckdb_data_chunk_to_arrow(result->arrow_options, result->chunk, array));
    duckdb_destroy_data_chunk(&result->chunk);
    return Rf_ScalarReal((double)bytes);
}

/* Exported buffers may outlive both the result and its connection. No R API is
 * used by the release callback, including when a native encoder drops a batch. */
SEXP fd_query_fetch_owned(SEXP pointer, SEXP array_pointer, SEXP schema_pointer) {
    SEXP bytes = PROTECT(fd_query_fetch(pointer, array_pointer, schema_pointer));
    struct ArrowArray *array = arrow_pointer(array_pointer, "nanoarrow_array");
    OwnedQueryArray *owner = calloc(1, sizeof(OwnedQueryArray));
    if (!owner) Rf_error("cannot retain query Arrow owner");
    owner->engine = dlopen(engine_path, RTLD_NOW | RTLD_LOCAL);
    if (!owner->engine) { free(owner); Rf_error("cannot retain query Arrow engine"); }
    owner->release = array->release;
    owner->private_data = array->private_data;
    array->private_data = owner;
    array->release = release_owned_query_array;
    UNPROTECT(1);
    return bytes;
}
/* Append a bounded collection of Arrow batches through one native bulk appender. */
SEXP fd_query_append(SEXP pointer, SEXP table, SEXP arrays, SEXP schema_pointer) {
    QueryScope *scope = get_scope(pointer, 1);
    const char *name = scalar_string(table);
    if (scope->active) Rf_error("clear the active result before bulk append");
    if (TYPEOF(arrays) != VECSXP || XLENGTH(arrays) > 10000) Rf_error("invalid Arrow batch collection");
    struct ArrowSchema *schema = arrow_pointer(schema_pointer, "nanoarrow_schema");
    if (!schema->release) Rf_error("released Arrow schema");
    idx_t rows = 0;
    for (R_xlen_t i = 0; i < XLENGTH(arrays); i++) {
        struct ArrowArray *array = arrow_pointer(VECTOR_ELT(arrays, i), "nanoarrow_array");
        if (!array->release || array->length < 0 || array->length > 2048) Rf_error("invalid Arrow append batch");
        rows += (idx_t)array->length;
    }
    if (rows > 10000) Rf_error("lookup exceeds 10000 rows");
    duckdb_arrow_converted_schema converted = NULL;
    duckdb_appender appender = NULL;
    duckdb_data_chunk chunk = NULL;
    duckdb_error_data error = duckdb_schema_from_arrow(scope->connection, schema, &converted);
    char message[1024] = "";
    if (error && duckdb_error_data_has_error(error)) goto arrow_failure;
    if (error) duckdb_destroy_error_data(&error);
    if (duckdb_appender_create_ext(scope->connection, "temp", "main", name, &appender) != DuckDBSuccess)
        goto append_failure;
    for (R_xlen_t i = 0; i < XLENGTH(arrays); i++) {
        struct ArrowArray *array = R_ExternalPtrAddr(VECTOR_ELT(arrays, i));
        idx_t expected = (idx_t)array->length;
        error = duckdb_data_chunk_from_arrow(scope->connection, array, converted, &chunk);
        if (error && duckdb_error_data_has_error(error)) goto arrow_failure;
        if (error) duckdb_destroy_error_data(&error);
        if (duckdb_data_chunk_get_size(chunk) != expected) { snprintf(message,sizeof(message),"Arrow append row count differs"); goto cleanup; }
        if (duckdb_append_data_chunk(appender, chunk) != DuckDBSuccess) goto append_failure;
        duckdb_destroy_data_chunk(&chunk);
    }
    if (duckdb_appender_close(appender) != DuckDBSuccess) goto append_failure;
    goto cleanup;
arrow_failure:
    snprintf(message, sizeof(message), "%s", duckdb_error_data_message(error));
    goto cleanup;
append_failure:
    snprintf(message, sizeof(message), "%s", appender ? duckdb_appender_error(appender) : "cannot open appender");
cleanup:
    if (error) duckdb_destroy_error_data(&error);
    if (chunk) duckdb_destroy_data_chunk(&chunk);
    if (converted) duckdb_destroy_arrow_converted_schema(&converted);
    if (appender) duckdb_appender_destroy(&appender);
    if (message[0]) Rf_error("bulk append failed: %s", message);
    return R_NilValue;
}

/* Documented registration ABI v1: caller supplies native code, never an R callback.
 * Success returns NULL; failure returns a borrowed static error string.
 * The symbol object and its DLL owner are retained by the scope until close/GC. */
SEXP fd_query_register(SEXP pointer, SEXP package, SEXP symbol, SEXP owner) {
    QueryScope *scope = get_scope(pointer, 1);
    if (scope->active) Rf_error("clear the active result before registration");
    typedef const char *(*registration_v1)(void *, const char *);
    registration_v1 registration = (registration_v1)R_GetCCallable(scalar_string(package), scalar_string(symbol));
    SEXP keep = PROTECT(Rf_cons(owner, R_ExternalPtrProtected(pointer)));
    R_SetExternalPtrProtected(pointer, keep);
    const char *message = registration(scope->connection, engine_path);
    if (message) Rf_error("native registration failed: %s", message);
    UNPROTECT(1);
    return R_NilValue;
}

#else
SEXP fd_query_open(SEXP arg0, SEXP arg1) { Rf_error("native query scopes require the qualified Linux or Windows x86_64 runtime"); return R_NilValue; }
SEXP fd_query_close(SEXP arg0) { Rf_error("native query scopes require the qualified Linux or Windows x86_64 runtime"); return R_NilValue; }
SEXP fd_query_valid(SEXP arg0) { Rf_error("native query scopes require the qualified Linux or Windows x86_64 runtime"); return R_NilValue; }
SEXP fd_query_interrupt(SEXP arg0) { Rf_error("native query scopes require the qualified Linux or Windows x86_64 runtime"); return R_NilValue; }
SEXP fd_query_send(SEXP arg0, SEXP arg1, SEXP arg2, SEXP arg3) { Rf_error("native query scopes require the qualified Linux or Windows x86_64 runtime"); return R_NilValue; }
SEXP fd_query_clear(SEXP arg0) { Rf_error("native query scopes require the qualified Linux or Windows x86_64 runtime"); return R_NilValue; }
SEXP fd_query_done(SEXP arg0) { Rf_error("native query scopes require the qualified Linux or Windows x86_64 runtime"); return R_NilValue; }
SEXP fd_query_fetch(SEXP arg0, SEXP arg1, SEXP arg2) { Rf_error("native query scopes require the qualified Linux or Windows x86_64 runtime"); return R_NilValue; }
SEXP fd_query_fetch_owned(SEXP arg0, SEXP arg1, SEXP arg2) { Rf_error("native query scopes require the qualified Linux or Windows x86_64 runtime"); return R_NilValue; }
SEXP fd_query_register(SEXP arg0, SEXP arg1, SEXP arg2, SEXP arg3) { Rf_error("native query scopes require the qualified Linux or Windows x86_64 runtime"); return R_NilValue; }

SEXP fd_query_append(SEXP a, SEXP b, SEXP c, SEXP d) { Rf_error("native query scopes require Linux or Windows x86_64"); return R_NilValue; }
#endif
