//! Fast DuckDB / Parquet Algorithmic Core
//!
//! Pure, deterministic algorithms for bitmap packing, chunk partitioning,
//! schema tagging, and dictionary size checks, translated to Lean via Charon and Aeneas.

pub mod bitmap;
pub mod dictionary;
pub mod partition;
pub mod schema;
