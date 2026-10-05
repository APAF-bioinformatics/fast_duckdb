/* Public DuckDB C API query ownership. No R driver internals. MIT licensed. */
#define R_NO_REMAP
#include <R.h>
#include <Rinternals.h>
#include <R_ext/Rdynload.h>
#if defined(__linux__) && defined(__x86_64__)
#include <dlfcn.h>
#include <limits.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <math.h>
#include "query_duckdb.h"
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
    int closed;
    int done;
};

static void clear_result(QueryResult *result) {
    if (!result || result->closed) return;
    if (result->chunk) duckdb_destroy_data_chunk(&result->chunk);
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
SEXP fd_query_send(SEXP pointer, SEXP query, SEXP execute) {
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
SEXP fd_query_done(SEXP pointer) { return Rf_ScalarLogical(get_result(pointer, 0)->done); }

static int r_type(duckdb_type type) {
    switch (type) {
    case DUCKDB_TYPE_BOOLEAN: return LGLSXP;
    case DUCKDB_TYPE_TINYINT: case DUCKDB_TYPE_SMALLINT: case DUCKDB_TYPE_INTEGER: return INTSXP;
    case DUCKDB_TYPE_BIGINT: case DUCKDB_TYPE_UBIGINT: case DUCKDB_TYPE_HUGEINT:
    case DUCKDB_TYPE_FLOAT: case DUCKDB_TYPE_DOUBLE: return REALSXP;
    case DUCKDB_TYPE_VARCHAR: return STRSXP;
    default: return -1;
    }
}
static double integer_as_double(void *data, idx_t row, duckdb_type type, QueryResult *result) {
    const uint64_t exact = UINT64_C(9007199254740992);
    if (type == DUCKDB_TYPE_BIGINT) {
        int64_t value = ((int64_t *)data)[row];
        if (value > (int64_t)exact || value < -(int64_t)exact) result_error(result, "integer exceeds exact R double range");
        return (double)value;
    }
    if (type == DUCKDB_TYPE_UBIGINT) {
        uint64_t value = ((uint64_t *)data)[row];
        if (value > exact) result_error(result, "integer exceeds exact R double range");
        return (double)value;
    }
    duckdb_hugeint value = ((duckdb_hugeint *)data)[row];
    if (value.upper == 0 && value.lower <= exact) return (double)value.lower;
    if (value.upper == -1 && value.lower >= UINT64_MAX - exact + 1) return -(double)(~value.lower + 1);
    result_error(result, "integer exceeds exact R double range");
    return 0;
}
SEXP fd_query_fetch(SEXP pointer) {
    QueryResult *result = get_result(pointer, 1);
    R_CheckUserInterrupt();
    if (result->chunk) duckdb_destroy_data_chunk(&result->chunk);
    idx_t columns = duckdb_column_count(&result->result);
    if (!result->done) {
        result->chunk = duckdb_fetch_chunk(result->result);
        if (!result->chunk) {
            const char *message = duckdb_result_error(&result->result);
            if (message && *message) result_error(result, message);
            result->done = 1;
        }
    }
    idx_t rows = result->chunk ? duckdb_data_chunk_get_size(result->chunk) : 0;
    if (rows > 10000) result_error(result, "query batch exceeds 10000 rows");
    uint64_t bytes = 0;
    /* Admit expanded bytes and types before allocating R columns. */
    for (idx_t column = 0; column < columns; column++) {
        duckdb_type type = duckdb_column_type(&result->result, column);
        if (r_type(type) < 0) result_error(result, "unsupported query output type");
        bytes += 8 * (rows + 1);
        if (rows && type == DUCKDB_TYPE_VARCHAR) {
            duckdb_vector vector = duckdb_data_chunk_get_vector(result->chunk, column);
            duckdb_string_t *values = duckdb_vector_get_data(vector);
            uint64_t *validity = duckdb_vector_get_validity(vector);
            for (idx_t row = 0; row < rows; row++) if (duckdb_validity_row_is_valid(validity, row)) {
                uint32_t length = duckdb_string_t_length(values[row]);
                bytes += length;
                if (bytes > 67108864) result_error(result, "expanded query batch exceeds 64 MiB");
            }
        }
        if (bytes > 67108864) result_error(result, "expanded query batch exceeds 64 MiB");
    }
    SEXP frame = PROTECT(Rf_allocVector(VECSXP, columns));
    SEXP names = PROTECT(Rf_allocVector(STRSXP, columns));
    for (idx_t column = 0; column < columns; column++) {
        duckdb_type type = duckdb_column_type(&result->result, column);
        SEXP values = PROTECT(Rf_allocVector(r_type(type), rows));
        SET_VECTOR_ELT(frame, column, values);
        SET_STRING_ELT(names, column, Rf_mkCharCE(duckdb_column_name(&result->result, column), CE_UTF8));
        if (rows) {
            duckdb_vector vector = duckdb_data_chunk_get_vector(result->chunk, column);
            void *data = duckdb_vector_get_data(vector);
            uint64_t *validity = duckdb_vector_get_validity(vector);
            for (idx_t row = 0; row < rows; row++) {
                int valid = duckdb_validity_row_is_valid(validity, row);
                switch (type) {
                case DUCKDB_TYPE_BOOLEAN: LOGICAL(values)[row] = valid ? ((bool *)data)[row] : NA_LOGICAL; break;
                case DUCKDB_TYPE_TINYINT: INTEGER(values)[row] = valid ? ((int8_t *)data)[row] : NA_INTEGER; break;
                case DUCKDB_TYPE_SMALLINT: INTEGER(values)[row] = valid ? ((int16_t *)data)[row] : NA_INTEGER; break;
                case DUCKDB_TYPE_INTEGER:
                    if (valid && ((int32_t *)data)[row] == INT32_MIN) result_error(result, "integer collides with R missing sentinel");
                    INTEGER(values)[row] = valid ? ((int32_t *)data)[row] : NA_INTEGER; break;
                case DUCKDB_TYPE_FLOAT: REAL(values)[row] = valid ? ((float *)data)[row] : NA_REAL; break;
                case DUCKDB_TYPE_DOUBLE: REAL(values)[row] = valid ? ((double *)data)[row] : NA_REAL; break;
                case DUCKDB_TYPE_BIGINT: case DUCKDB_TYPE_UBIGINT: case DUCKDB_TYPE_HUGEINT:
                    REAL(values)[row] = valid ? integer_as_double(data, row, type, result) : NA_REAL; break;
                case DUCKDB_TYPE_VARCHAR:
                    if (!valid) SET_STRING_ELT(values, row, NA_STRING);
                    else {
                        duckdb_string_t *strings = data;
                        uint32_t length = duckdb_string_t_length(strings[row]);
                        const char *text = duckdb_string_t_data(&strings[row]);
                        if (length > INT_MAX || memchr(text, 0, length)) result_error(result, "unsupported embedded NUL string");
                        SET_STRING_ELT(values, row, Rf_mkCharLenCE(text, (int)length, CE_UTF8));
                    }
                    break;
                default: result_error(result, "unsupported query output type");
                }
            }
        }
        UNPROTECT(1);
    }
    Rf_setAttrib(frame, R_NamesSymbol, names);
    SEXP row_names = PROTECT(Rf_allocVector(INTSXP, 2));
    INTEGER(row_names)[0] = NA_INTEGER; INTEGER(row_names)[1] = -(int)rows;
    Rf_setAttrib(frame, R_RowNamesSymbol, row_names);
    SEXP class_name = PROTECT(Rf_mkString("data.frame"));
    Rf_setAttrib(frame, R_ClassSymbol, class_name);
    if (result->chunk) duckdb_destroy_data_chunk(&result->chunk);
    UNPROTECT(4);
    return frame;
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
SEXP fd_query_open(SEXP arg0, SEXP arg1) { Rf_error("native query scopes require qualified Linux x86_64 runtime"); return R_NilValue; }
SEXP fd_query_close(SEXP arg0) { Rf_error("native query scopes require qualified Linux x86_64 runtime"); return R_NilValue; }
SEXP fd_query_valid(SEXP arg0) { Rf_error("native query scopes require qualified Linux x86_64 runtime"); return R_NilValue; }
SEXP fd_query_interrupt(SEXP arg0) { Rf_error("native query scopes require qualified Linux x86_64 runtime"); return R_NilValue; }
SEXP fd_query_send(SEXP arg0, SEXP arg1, SEXP arg2) { Rf_error("native query scopes require qualified Linux x86_64 runtime"); return R_NilValue; }
SEXP fd_query_clear(SEXP arg0) { Rf_error("native query scopes require qualified Linux x86_64 runtime"); return R_NilValue; }
SEXP fd_query_done(SEXP arg0) { Rf_error("native query scopes require qualified Linux x86_64 runtime"); return R_NilValue; }
SEXP fd_query_fetch(SEXP arg0) { Rf_error("native query scopes require qualified Linux x86_64 runtime"); return R_NilValue; }
SEXP fd_query_register(SEXP arg0, SEXP arg1, SEXP arg2, SEXP arg3) { Rf_error("native query scopes require qualified Linux x86_64 runtime"); return R_NilValue; }

#endif
