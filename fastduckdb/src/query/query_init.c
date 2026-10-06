#include <R.h>
#include <Rinternals.h>
#include <R_ext/Rdynload.h>
extern SEXP fd_query_open(SEXP,SEXP);
extern SEXP fd_query_close(SEXP);
extern SEXP fd_query_valid(SEXP);
extern SEXP fd_query_interrupt(SEXP);
extern SEXP fd_query_send(SEXP,SEXP,SEXP,SEXP);
extern SEXP fd_query_clear(SEXP);
extern SEXP fd_query_done(SEXP);
extern SEXP fd_query_fetch(SEXP,SEXP,SEXP);
extern SEXP fd_query_fetch_owned(SEXP,SEXP,SEXP);
extern SEXP fd_query_register(SEXP,SEXP,SEXP,SEXP);
extern SEXP fd_query_append(SEXP,SEXP,SEXP,SEXP);
static const R_CallMethodDef methods[] = {
  {"fd_query_open", (DL_FUNC)&fd_query_open, 2},
  {"fd_query_close", (DL_FUNC)&fd_query_close, 1},
  {"fd_query_valid", (DL_FUNC)&fd_query_valid, 1},
  {"fd_query_interrupt", (DL_FUNC)&fd_query_interrupt, 1},
  {"fd_query_send", (DL_FUNC)&fd_query_send, 4},
  {"fd_query_clear", (DL_FUNC)&fd_query_clear, 1},
  {"fd_query_done", (DL_FUNC)&fd_query_done, 1},
  {"fd_query_fetch", (DL_FUNC)&fd_query_fetch, 3},
  {"fd_query_fetch_owned", (DL_FUNC)&fd_query_fetch_owned, 3},
  {"fd_query_register", (DL_FUNC)&fd_query_register, 4},
  {"fd_query_append", (DL_FUNC)&fd_query_append, 4},
  {NULL,NULL,0}
};
void R_init_fastduckdb_query(DllInfo *dll) { R_registerRoutines(dll,NULL,methods,NULL,NULL); R_useDynamicSymbols(dll,FALSE); }
