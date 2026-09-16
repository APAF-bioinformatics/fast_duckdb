//! Fast DuckDB / Parquet Algorithmic Core
//!
//! Pure, deterministic algorithms for bitmap packing, chunk partitioning,
//! schema tagging, and dictionary interning verified via Charon and Aeneas.

pub mod bitmap;
pub mod dictionary;
pub mod partition;
pub mod schema;
