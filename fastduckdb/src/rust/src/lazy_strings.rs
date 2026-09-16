//! Lazy character vectors (ALTREP) backed by Arrow string arrays.
//!
//! Reading a string column only keeps the decoded Arrow buffers; an R string
//! (CHARSXP) is created when an element is accessed. Once many elements have
//! been touched, or R asks for the raw data pointer, the whole vector is
//! materialised into an ordinary STRSXP and the Arrow buffers are released.
//! All callbacks run on the R main thread.

use std::cell::{Cell, RefCell};
use std::os::raw::{c_int, c_void};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::OnceLock;

use arrow_array::cast::AsArray;
use arrow_array::{new_null_array, Array, StringArray};
use arrow_schema::DataType;
use extendr_api::prelude::*;
use extendr_ffi as ffi;

use crate::mk_char;

/// This package's DllInfo, recorded by `R_init_fastduckdb` so the ALTREP class is tied to it.
static DLL: AtomicUsize = AtomicUsize::new(0);

#[no_mangle]
pub extern "C" fn fastduckdb_set_dll(dll: *mut ffi::DllInfo) {
    DLL.store(dll as usize, Ordering::Relaxed);
}

/// Arrow chunks covering rows `offset..offset + array.len()`, sorted by offset.
pub type Chunks = Vec<(usize, StringArray)>;

struct LazyStrings {
    len: usize,
    no_na: bool,
    chunks: RefCell<Option<Chunks>>,
    elt_calls: Cell<usize>,
    materialized: Cell<bool>,
}

static CLASS: OnceLock<usize> = OnceLock::new();

fn class() -> ffi::R_altrep_class_t {
    let ptr = *CLASS.get_or_init(|| unsafe {
        let dll = DLL.load(Ordering::Relaxed) as *mut ffi::DllInfo;
        let cls = ffi::R_make_altstring_class(c"fastduckdb_lazy_string".as_ptr(), c"fastduckdb".as_ptr(), dll);
        ffi::R_set_altrep_Length_method(cls, Some(length));
        ffi::R_set_altvec_Dataptr_method(cls, Some(dataptr));
        ffi::R_set_altvec_Dataptr_or_null_method(cls, Some(dataptr_or_null));
        ffi::R_set_altstring_Elt_method(cls, Some(elt));
        ffi::R_set_altstring_Set_elt_method(cls, Some(set_elt));
        ffi::R_set_altstring_No_NA_method(cls, Some(no_na));
        ffi::R_set_altvec_Extract_subset_method(cls, Some(extract_subset));
        cls.ptr as usize
    });
    ffi::R_altrep_class_t { ptr: ptr as ffi::SEXP }
}

/// Builds a lazy character vector of length `len` from sorted, non-overlapping chunks.
pub fn make_lazy_strings(chunks: Chunks, len: usize) -> Robj {
    let no_na = chunks.iter().all(|(_, a)| a.null_count() == 0);
    let state = Box::new(LazyStrings {
        len,
        no_na,
        chunks: RefCell::new(Some(chunks)),
        elt_calls: Cell::new(0),
        materialized: Cell::new(false),
    });
    unsafe {
        let xp = Robj::from_sexp(ffi::R_MakeExternalPtr(
            Box::into_raw(state) as *mut c_void,
            ffi::R_NilValue,
            ffi::R_NilValue,
        ));
        ffi::R_RegisterCFinalizerEx(xp.get(), Some(finalize), ffi::Rboolean::TRUE);
        Robj::from_sexp(ffi::R_new_altrep(class(), xp.get(), ffi::R_NilValue))
    }
}

unsafe extern "C" fn finalize(xp: ffi::SEXP) {
    let ptr = ffi::R_ExternalPtrAddr(xp) as *mut LazyStrings;
    if !ptr.is_null() {
        drop(Box::from_raw(ptr));
        ffi::R_ClearExternalPtr(xp);
    }
}

/// 0 = not a lazy string vector, 1 = lazy and unconverted, 2 = lazy but materialised.
pub fn lazy_state(x: &Robj) -> i32 {
    unsafe {
        let sexp = x.get();
        if ffi::ALTREP(sexp) == 0 || CLASS.get().is_none() || ffi::R_altrep_inherits(sexp, class()) == ffi::Rboolean::FALSE {
            0
        } else if state(sexp).materialized.get() {
            2
        } else {
            1
        }
    }
}

/// The Arrow chunks behind `x`, if it is one of our lazy vectors and still unconverted.
pub fn lazy_chunks(x: &Robj) -> Option<Chunks> {
    unsafe {
        let sexp = x.get();
        if ffi::ALTREP(sexp) == 0 || CLASS.get().is_none() || ffi::R_altrep_inherits(sexp, class()) == ffi::Rboolean::FALSE {
            return None;
        }
        let s = state(sexp);
        if s.materialized.get() {
            return None;
        }
        s.chunks.borrow().clone()
    }
}

unsafe fn state<'a>(x: ffi::SEXP) -> &'a LazyStrings {
    &*(ffi::R_ExternalPtrAddr(ffi::R_altrep_data1(x)) as *const LazyStrings)
}

unsafe fn chunk_elt(chunks: &Chunks, i: usize) -> ffi::SEXP {
    let pos = chunks.partition_point(|(offset, _)| *offset <= i) - 1;
    let (offset, arr) = &chunks[pos];
    let j = i - offset;
    if arr.is_null(j) {
        ffi::R_NaString
    } else {
        mk_char(arr.value(j))
    }
}

/// Converts every element into a regular STRSXP stored in data2, then frees the Arrow data.
unsafe fn materialize(x: ffi::SEXP) -> ffi::SEXP {
    let s = state(x);
    if s.materialized.get() {
        return ffi::R_altrep_data2(x);
    }
    let out = ffi::Rf_protect(ffi::Rf_allocVector(ffi::SEXPTYPE::STRSXP, s.len as ffi::R_xlen_t));
    if let Some(chunks) = s.chunks.borrow().as_ref() {
        for (offset, arr) in chunks {
            for j in 0..arr.len() {
                let c = if arr.is_null(j) { ffi::R_NaString } else { mk_char(arr.value(j)) };
                ffi::SET_STRING_ELT(out, (offset + j) as ffi::R_xlen_t, c);
            }
        }
    }
    ffi::R_set_altrep_data2(x, out);
    ffi::Rf_unprotect(1);
    s.materialized.set(true);
    s.chunks.borrow_mut().take();
    out
}

unsafe extern "C" fn length(x: ffi::SEXP) -> ffi::R_xlen_t {
    state(x).len as ffi::R_xlen_t
}

unsafe extern "C" fn elt(x: ffi::SEXP, i: ffi::R_xlen_t) -> ffi::SEXP {
    let s = state(x);
    if !s.materialized.get() {
        // Scanning most of the vector element by element: materialise once instead.
        s.elt_calls.set(s.elt_calls.get() + 1);
        if s.elt_calls.get() <= s.len / 4 {
            if let Some(chunks) = s.chunks.borrow().as_ref() {
                return chunk_elt(chunks, i as usize);
            }
        }
    }
    ffi::STRING_ELT(materialize(x), i)
}

unsafe extern "C" fn set_elt(x: ffi::SEXP, i: ffi::R_xlen_t, v: ffi::SEXP) {
    ffi::SET_STRING_ELT(materialize(x), i, v);
}

unsafe extern "C" fn dataptr(x: ffi::SEXP, _writeable: ffi::Rboolean) -> *mut c_void {
    ffi::STRING_PTR_RO(materialize(x)) as *mut c_void
}

unsafe extern "C" fn dataptr_or_null(x: ffi::SEXP) -> *const c_void {
    if state(x).materialized.get() {
        ffi::STRING_PTR_RO(ffi::R_altrep_data2(x)) as *const c_void
    } else {
        std::ptr::null()
    }
}

/// `x[indx]` without creating R strings: gathers the selected rows into a new lazy vector.
/// Follows R's rule: 1-based indices; zero, negative, out-of-range or NA give NA
/// (see `formal/Vetting/ChunkLookup.lean`). Returns NULL (default handling) once materialised.
unsafe extern "C" fn extract_subset(x: ffi::SEXP, indx: ffi::SEXP, _call: ffi::SEXP) -> ffi::SEXP {
    let s = state(x);
    if s.materialized.get() {
        return std::ptr::null_mut();
    }
    let chunks_ref = s.chunks.borrow();
    let Some(chunks) = chunks_ref.as_ref() else { return std::ptr::null_mut() };
    let n = s.len;
    let m = ffi::Rf_xlength(indx) as usize;
    let rows: Vec<Option<usize>> = match ffi::TYPEOF(indx) {
        ffi::SEXPTYPE::INTSXP => {
            let idx = std::slice::from_raw_parts(ffi::DATAPTR_RO(indx) as *const i32, m);
            idx.iter().map(|&ii| (ii > 0 && (ii as usize) <= n).then(|| ii as usize - 1)).collect()
        }
        ffi::SEXPTYPE::REALSXP => {
            let idx = std::slice::from_raw_parts(ffi::DATAPTR_RO(indx) as *const f64, m);
            idx.iter()
                .map(|&di| {
                    // Same truncation as R's `(R_xlen_t) (di - 1)`.
                    let ii = (di - 1.0) as i64;
                    (di.is_finite() && ii >= 0 && (ii as usize) < n).then_some(ii as usize)
                })
                .collect()
        }
        _ => return std::ptr::null_mut(),
    };
    let arrays: Vec<&dyn Array> = chunks
        .iter()
        .map(|(_, a)| a as &dyn Array)
        .collect();
    let null = new_null_array(&DataType::Utf8, 1);
    let mut sources = arrays;
    sources.push(null.as_ref());
    let null_source = sources.len() - 1;
    let picks: Vec<(usize, usize)> = rows
        .iter()
        .map(|row| match row {
            Some(i) => {
                let k = chunks.partition_point(|(offset, _)| *offset <= *i) - 1;
                (k, i - chunks[k].0)
            }
            None => (null_source, 0),
        })
        .collect();
    let gathered = match arrow::compute::interleave(&sources, &picks) {
        Ok(a) => a,
        Err(_) => return std::ptr::null_mut(),
    };
    let result = gathered.as_string::<i32>().clone();
    drop(chunks_ref);
    // The Robj is unprotected on drop; R protects the returned value before allocating again.
    make_lazy_strings(vec![(0, result)], m).get()
}

unsafe extern "C" fn no_na(x: ffi::SEXP) -> c_int {
    state(x).no_na as c_int
}
