// We need to forward routine registration from C to Rust
// to avoid the linker removing the static library.

void fastduckdb_register_query_methods(void *dll);
void register_extendr_panic_hook(void);
void fastduckdb_set_dll(void *dll);

void R_init_fastduckdb(void *dll) {
    register_extendr_panic_hook();
    fastduckdb_set_dll(dll);
    fastduckdb_register_query_methods(dll);
}
