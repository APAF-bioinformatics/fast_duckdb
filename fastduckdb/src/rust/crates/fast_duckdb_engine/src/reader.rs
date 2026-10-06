//! High-performance Parquet file reader.

use std::fs::File;
use std::path::Path;

use arrow::compute::cast;
use arrow_array::{Array, ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, StringArray};
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef};
pub use parquet::arrow::arrow_reader::RowSelection;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder,
    RowSelectionPolicy,
};
use parquet::arrow::ProjectionMask;
use parquet::basic::Encoding;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::statistics::Statistics;

/// Rows decoded per Arrow batch; large batches keep per-batch overhead low.
pub const DEFAULT_BATCH_SIZE: usize = 65_536;

/// Upper bound on cells (rows x columns) per decoded batch, so each worker's transient
/// memory does not grow with table width (see `formal/Vetting/DecodeBudget.lean`).
pub const DECODE_BATCH_CELLS: usize = 250_000;

/// Batch rows for decoding `columns` columns of a `rows`-row group within the cell budget.
pub fn decode_batch_rows(rows: usize, columns: usize) -> usize {
    rows.min(DEFAULT_BATCH_SIZE).min(DECODE_BATCH_CELLS / columns.max(1)).max(1)
}

/// Strongly-typed columnar vector representation with null support.
#[derive(Debug, Clone)]
pub enum ColumnVector {
    Boolean(Vec<Option<bool>>),
    Int32(Vec<Option<i32>>),
    Int64(Vec<Option<i64>>),
    Float64(Vec<Option<f64>>),
    Utf8(Vec<Option<String>>),
}

impl ColumnVector {
    pub fn len(&self) -> usize {
        match self {
            ColumnVector::Boolean(v) => v.len(),
            ColumnVector::Int32(v) => v.len(),
            ColumnVector::Int64(v) => v.len(),
            ColumnVector::Float64(v) => v.len(),
            ColumnVector::Utf8(v) => v.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// In-memory table containing columnar vectors.
#[derive(Debug, Clone)]
pub struct ParquetTable {
    pub column_names: Vec<String>,
    pub columns: Vec<ColumnVector>,
    pub num_rows: usize,
}

/// A projected, streaming view over a Parquet file.
/// `fields[i]` is the i-th requested column; its data sits at `batch.column(batch_indices[i])`.
pub struct ParquetBatchStream {
    pub fields: Vec<FieldRef>,
    pub batch_indices: Vec<usize>,
    pub num_rows: usize,
    pub reader: ParquetRecordBatchReader,
}

/// Resolves requested column names into (requested root indices, sorted unique roots,
/// position of each requested column inside a projected batch).
fn resolve_projection(schema: &Schema, columns: Option<&[String]>) -> Result<(Vec<usize>, Vec<usize>, Vec<usize>), String> {
    let requested: Vec<usize> = match columns {
        None => (0..schema.fields().len()).collect(),
        Some(cols) => {
            let missing: Vec<&str> = cols
                .iter()
                .filter(|c| schema.index_of(c).is_err())
                .map(|c| c.as_str())
                .collect();
            if !missing.is_empty() {
                return Err(format!("Column(s) not found in parquet schema: {}", missing.join(", ")));
            }
            cols.iter().map(|c| schema.index_of(c).unwrap()).collect()
        }
    };
    // A projected batch keeps file order, so map each requested column to its batch position.
    let mut selected = requested.clone();
    selected.sort_unstable();
    selected.dedup();
    let batch_indices = requested
        .iter()
        .map(|idx| selected.binary_search(idx).unwrap())
        .collect();
    Ok((requested, selected, batch_indices))
}

/// Opens a Parquet file, decoding only the requested root columns (projection pushdown).
pub fn open_parquet_batches<P: AsRef<Path>>(path: P, columns: Option<&[String]>) -> Result<ParquetBatchStream, String> {
    let file = File::open(&path).map_err(|e| format!("Failed to open parquet file: {}", e))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| format!("Failed to parse parquet metadata: {}", e))?;
    let schema = builder.schema().clone();
    let num_rows = usize::try_from(builder.metadata().file_metadata().num_rows())
        .map_err(|_| "Invalid row count in parquet metadata".to_string())?;
    let (requested, selected, batch_indices) = resolve_projection(&schema, columns)?;
    let fields = requested.iter().map(|&i| schema.fields()[i].clone()).collect();

    let mask = ProjectionMask::roots(builder.parquet_schema(), selected);
    let reader = builder
        .with_projection(mask)
        .with_batch_size(DEFAULT_BATCH_SIZE)
        .build()
        .map_err(|e| format!("Failed to build record batch reader: {}", e))?;

    Ok(ParquetBatchStream { fields, batch_indices, num_rows, reader })
}

/// A reusable read plan for decoding row groups independently (e.g. from several threads).
pub struct ParquetReadPlan {
    pub metadata: ArrowReaderMetadata,
    /// Requested columns in requested order, with dictionary read hints applied.
    pub fields: Vec<FieldRef>,
    /// True where a plain string column is decoded as a dictionary purely for speed.
    pub dictionary_hinted: Vec<bool>,
    pub batch_indices: Vec<usize>,
    /// Root column index in the file for each requested column.
    pub requested_roots: Vec<usize>,
    /// Row offset of each row group; the last entry is the total row count.
    pub row_group_offsets: Vec<usize>,
    /// Sorted, de-duplicated root columns to decode.
    pub selected_roots: Vec<usize>,
}

impl ParquetReadPlan {
    /// Incremental decoder over a retained file identity. The caller owns worker
    /// scheduling and backpressure; this never collects an entire row group.
    pub fn open_owned_row_group(&self, file: File, row_group: usize)
        -> Result<ParquetRecordBatchReader, String> {
        let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(file, self.metadata.clone());
        let mask = ProjectionMask::roots(builder.parquet_schema(), self.selected_roots.iter().copied());
        builder.with_projection(mask).with_row_groups(vec![row_group])
            .with_batch_size(10000.min(decode_batch_rows(10000, self.selected_roots.len())))
            .build().map_err(|e| format!("Persistent decoder: {}", e))
    }

    pub fn num_rows(&self) -> usize {
        *self.row_group_offsets.last().unwrap_or(&0)
    }

    pub fn num_row_groups(&self) -> usize {
        self.row_group_offsets.len().saturating_sub(1)
    }

    /// Row groups that may hold rows satisfying every `(root column, lo, hi)` range filter,
    /// judged from column-chunk min/max statistics. Row groups without usable statistics are
    /// kept; a row group is dropped only when its [min, max] misses a filter range or the
    /// column is entirely null (see `formal/Vetting/RowGroupPruning.lean`).
    pub fn prune_row_groups(&self, filters: &[(usize, f64, f64)]) -> Vec<usize> {
        prune_row_groups(self.metadata.metadata(), self.metadata.schema(), filters)
    }

    /// Opens a reader over one row group, decoding only `roots` (sorted root column indices)
    /// and, when given, only the rows chosen by `selection` (other rows are skipped).
    /// Batch columns appear in the order of `roots`.
    pub fn open_row_group<P: AsRef<Path>>(
        &self,
        path: P,
        row_group: usize,
        roots: &[usize],
        selection: Option<RowSelection>,
    ) -> Result<ParquetRecordBatchReader, String> {
        let file = File::open(&path).map_err(|e| format!("Failed to open parquet file: {}", e))?;
        let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(file, self.metadata.clone());
        let mask = ProjectionMask::roots(builder.parquet_schema(), roots.iter().copied());
        let rows = self.row_group_offsets[row_group + 1] - self.row_group_offsets[row_group];
        let mut builder = builder
            .with_projection(mask)
            .with_row_groups(vec![row_group])
            .with_batch_size(decode_batch_rows(rows, roots.len()));
        if let Some(selection) = selection {
            builder = builder
                .with_row_selection(selection)
                .with_row_selection_policy(RowSelectionPolicy::Selectors);
        }
        builder
            .build()
            .map_err(|e| format!("Failed to build record batch reader: {}", e))
    }
}

/// Row groups of a file that may hold rows satisfying every `(root column, lo, hi)` range,
/// judged from column-chunk min/max statistics (see [`ParquetReadPlan::prune_row_groups`]).
pub fn prune_row_groups(meta: &ParquetMetaData, schema: &Schema, filters: &[(usize, f64, f64)]) -> Vec<usize> {
    let prunable: Vec<(usize, f64, f64)> = filters
        .iter()
        .filter(|(root, _, _)| {
            matches!(
                schema.field(*root).data_type(),
                DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::Float32
                    | DataType::Float64
                    | DataType::Date32
            )
        })
        .filter_map(|&(root, lo, hi)| single_leaf(meta, root).map(|leaf| (leaf, lo, hi)))
        .collect();
    (0..meta.num_row_groups())
        .filter(|&rg| {
            let group = meta.row_group(rg);
            prunable.iter().all(|&(leaf, lo, hi)| {
                let Some(stats) = group.column(leaf).statistics() else { return true };
                if stats.null_count_opt() == Some(group.num_rows() as u64) {
                    return false;
                }
                match stat_range(stats) {
                    Some((min, max)) => min <= hi && lo <= max,
                    None => true,
                }
            })
        })
        .collect()
}

/// The single leaf column of a flat root column.
fn single_leaf(meta: &ParquetMetaData, root: usize) -> Option<usize> {
    let schema = meta.file_metadata().schema_descr();
    let mut leaves = (0..schema.num_columns()).filter(|&i| schema.get_column_root_idx(i) == root);
    match (leaves.next(), leaves.next()) {
        (Some(leaf), None) => Some(leaf),
        _ => None,
    }
}

/// Numeric [min, max] from column statistics, if both are present.
fn stat_range(stats: &Statistics) -> Option<(f64, f64)> {
    match stats {
        Statistics::Int32(v) => Some((*v.min_opt()? as f64, *v.max_opt()? as f64)),
        Statistics::Int64(v) => Some((*v.min_opt()? as f64, *v.max_opt()? as f64)),
        Statistics::Float(v) => Some((*v.min_opt()? as f64, *v.max_opt()? as f64)),
        Statistics::Double(v) => Some((*v.min_opt()?, *v.max_opt()?)),
        _ => None,
    }
}

/// True when every row group stores the root column `root` only as dictionary-encoded data pages.
/// Columns whose writer fell back to plain pages (typical for high-cardinality strings) are excluded,
/// because decoding those as dictionaries would re-hash every value.
fn is_dictionary_encoded(meta: &ParquetMetaData, root: usize) -> bool {
    let schema = meta.file_metadata().schema_descr();
    let leaves: Vec<usize> = (0..schema.num_columns())
        .filter(|&i| schema.get_column_root_idx(i) == root)
        .collect();
    let [leaf] = leaves[..] else { return false };
    let is_dict = |e: &Encoding| matches!(e, Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY);
    meta.num_row_groups() > 0
        && meta.row_groups().iter().all(|rg| {
            let col = rg.column(leaf);
            if col.dictionary_page_offset().is_none() {
                return false;
            }
            if let Some(mask) = col.page_encoding_stats_mask() {
                return mask.is_only(Encoding::RLE_DICTIONARY) || mask.is_only(Encoding::PLAIN_DICTIONARY);
            }
            if let Some(stats) = col.page_encoding_stats() {
                return stats.iter().all(|s| {
                    !matches!(s.page_type, parquet::basic::PageType::DATA_PAGE | parquet::basic::PageType::DATA_PAGE_V2)
                        || is_dict(&s.encoding)
                });
            }
            // Without page statistics, a PLAIN entry may be a fallback data page, so stay conservative.
            let encodings: Vec<Encoding> = col.encodings().collect();
            encodings.iter().any(is_dict) && !encodings.contains(&Encoding::PLAIN)
        })
}

/// Per-file state shared by every read of an unchanged file.
struct FilePlan {
    metadata: ArrowReaderMetadata,
    original_schema: SchemaRef,
    row_group_offsets: Vec<usize>,
}

/// Identity of a file version: path, size, modification time and (on Unix) inode.
#[derive(PartialEq, Eq, Clone)]
struct FileKey {
    path: std::path::PathBuf,
    len: u64,
    modified: Option<std::time::SystemTime>,
    inode: u64,
}

impl FileKey {
    fn of(path: &Path) -> Result<FileKey, String> {
        let path = path.canonicalize().map_err(|e| format!("Failed to open parquet file: {}", e))?;
        let meta = std::fs::metadata(&path).map_err(|e| format!("Failed to open parquet file: {}", e))?;
        #[cfg(unix)]
        let inode = std::os::unix::fs::MetadataExt::ino(&meta);
        #[cfg(not(unix))]
        let inode = 0;
        Ok(FileKey { path, len: meta.len(), modified: meta.modified().ok(), inode })
    }
}

const PLAN_CACHE_SIZE: usize = 64;

/// Most-recently-used metadata cache, so repeated reads skip footer parsing.
static PLAN_CACHE: std::sync::Mutex<Vec<(FileKey, std::sync::Arc<FilePlan>)>> = std::sync::Mutex::new(Vec::new());

/// Drops all cached file metadata.
pub fn clear_metadata_cache() {
    PLAN_CACHE.lock().unwrap().clear();
}

fn load_file_plan(path: &Path) -> Result<FilePlan, String> {
    let file = File::open(path).map_err(|e| format!("Failed to open parquet file: {}", e))?;
    let base = ArrowReaderMetadata::load(&file, ArrowReaderOptions::new())
        .map_err(|e| format!("Failed to parse parquet metadata: {}", e))?;
    let schema = base.schema().clone();

    // Ask the decoder to keep dictionary-encoded strings as dictionaries so each
    // distinct value is converted once.
    let hinted_fields: Vec<FieldRef> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| match f.data_type() {
            DataType::Utf8 | DataType::LargeUtf8 if is_dictionary_encoded(base.metadata(), i) => {
                let dict = DataType::Dictionary(Box::new(DataType::Int32), Box::new(f.data_type().clone()));
                std::sync::Arc::new(Field::new(f.name(), dict, f.is_nullable()).with_metadata(f.metadata().clone()))
            }
            _ => f.clone(),
        })
        .collect();
    let hinted_schema: SchemaRef = std::sync::Arc::new(Schema::new_with_metadata(hinted_fields, schema.metadata().clone()));
    let metadata = ArrowReaderMetadata::try_new(
        base.metadata().clone(),
        ArrowReaderOptions::new().with_schema(hinted_schema),
    )
    .map_err(|e| format!("Failed to apply read schema: {}", e))?;

    let mut row_group_offsets = vec![0usize];
    for rg in base.metadata().row_groups() {
        let rows = usize::try_from(rg.num_rows()).map_err(|_| "Invalid row group size".to_string())?;
        row_group_offsets.push(row_group_offsets.last().unwrap() + rows);
    }
    Ok(FilePlan { metadata, original_schema: schema, row_group_offsets })
}

fn cached_file_plan(path: &Path) -> Result<std::sync::Arc<FilePlan>, String> {
    let key = FileKey::of(path)?;
    {
        let mut cache = PLAN_CACHE.lock().unwrap();
        if let Some(pos) = cache.iter().position(|(k, _)| *k == key) {
            let entry = cache.remove(pos);
            let plan = entry.1.clone();
            cache.push(entry);
            return Ok(plan);
        }
    }
    let plan = std::sync::Arc::new(load_file_plan(&key.path)?);
    let mut cache = PLAN_CACHE.lock().unwrap();
    cache.retain(|(k, _)| k.path != key.path);
    if cache.len() >= PLAN_CACHE_SIZE {
        cache.remove(0);
    }
    cache.push((key, plan.clone()));
    Ok(plan)
}

/// Builds a read plan for the requested columns. File metadata is cached per file version.
pub fn plan_parquet_read<P: AsRef<Path>>(path: P, columns: Option<&[String]>) -> Result<ParquetReadPlan, String> {
    let file_plan = cached_file_plan(path.as_ref())?;
    let original = &file_plan.original_schema;
    let hinted = file_plan.metadata.schema();
    let (requested, selected, batch_indices) = resolve_projection(original, columns)?;
    Ok(ParquetReadPlan {
        metadata: file_plan.metadata.clone(),
        fields: requested.iter().map(|&i| hinted.fields()[i].clone()).collect(),
        dictionary_hinted: requested
            .iter()
            .map(|&i| hinted.field(i).data_type() != original.field(i).data_type())
            .collect(),
        batch_indices,
        requested_roots: requested,
        row_group_offsets: file_plan.row_group_offsets.clone(),
        selected_roots: selected,
    })
}

/// Target type used by the plain-Rust `ParquetTable` API, or an error for unsupported types.
fn table_target_type(name: &str, dtype: &DataType) -> Result<DataType, String> {
    Ok(match dtype {
        DataType::Boolean | DataType::Null => DataType::Boolean,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::UInt8 | DataType::UInt16 | DataType::Date32 => {
            DataType::Int32
        }
        DataType::Int64 | DataType::UInt32 | DataType::UInt64 | DataType::Date64 | DataType::Timestamp(_, _) => {
            DataType::Int64
        }
        DataType::Float16 | DataType::Float32 | DataType::Float64 | DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => {
            DataType::Float64
        }
        DataType::Utf8 | DataType::LargeUtf8 => DataType::Utf8,
        DataType::Dictionary(_, v) if matches!(v.as_ref(), DataType::Utf8 | DataType::LargeUtf8) => DataType::Utf8,
        other => return Err(format!("Column '{}' has unsupported type {:?}", name, other)),
    })
}

fn push_options<T, A, F>(vec: &mut Vec<Option<T>>, arr: &A, get: F)
where
    A: Array,
    F: Fn(usize) -> T,
{
    vec.extend((0..arr.len()).map(|i| if arr.is_null(i) { None } else { Some(get(i)) }));
}

/// Reads a Parquet file from disk into a strongly-typed `ParquetTable`.
/// Narrow integers, dates and timestamps are widened to `Int32`/`Int64` (days / native unit),
/// decimals and floats to `Float64`, and dictionary strings to `Utf8`.
pub fn read_parquet_file<P: AsRef<Path>>(path: P, columns: Option<&[String]>) -> Result<ParquetTable, String> {
    let stream = open_parquet_batches(path, columns)?;
    let targets = stream
        .fields
        .iter()
        .map(|f| table_target_type(f.name(), f.data_type()))
        .collect::<Result<Vec<_>, _>>()?;
    let n = stream.num_rows;
    let mut cols: Vec<ColumnVector> = targets
        .iter()
        .map(|t| match t {
            DataType::Boolean => ColumnVector::Boolean(Vec::with_capacity(n)),
            DataType::Int32 => ColumnVector::Int32(Vec::with_capacity(n)),
            DataType::Int64 => ColumnVector::Int64(Vec::with_capacity(n)),
            DataType::Float64 => ColumnVector::Float64(Vec::with_capacity(n)),
            _ => ColumnVector::Utf8(Vec::with_capacity(n)),
        })
        .collect();

    let mut total_rows = 0usize;
    for batch in stream.reader {
        let batch = batch.map_err(|e| format!("Error reading record batch: {}", e))?;
        total_rows += batch.num_rows();
        for ((col, target), &bi) in cols.iter_mut().zip(&targets).zip(&stream.batch_indices) {
            let arr: ArrayRef = cast(batch.column(bi), target).map_err(|e| format!("Cast error: {}", e))?;
            let any = arr.as_any();
            match col {
                ColumnVector::Boolean(v) => {
                    let a = any.downcast_ref::<BooleanArray>().unwrap();
                    push_options(v, a, |i| a.value(i));
                }
                ColumnVector::Int32(v) => {
                    let a = any.downcast_ref::<Int32Array>().unwrap();
                    push_options(v, a, |i| a.value(i));
                }
                ColumnVector::Int64(v) => {
                    let a = any.downcast_ref::<Int64Array>().unwrap();
                    push_options(v, a, |i| a.value(i));
                }
                ColumnVector::Float64(v) => {
                    let a = any.downcast_ref::<Float64Array>().unwrap();
                    push_options(v, a, |i| a.value(i));
                }
                ColumnVector::Utf8(v) => {
                    let a = any.downcast_ref::<StringArray>().unwrap();
                    push_options(v, a, |i| a.value(i).to_string());
                }
            }
        }
    }

    Ok(ParquetTable {
        column_names: stream.fields.iter().map(|f| f.name().clone()).collect(),
        columns: cols,
        num_rows: total_rows,
    })
}

/// Inspects schema of a Parquet file without reading data batches.
pub fn inspect_parquet_schema<P: AsRef<Path>>(path: P) -> Result<(Vec<String>, Vec<String>), String> {
    let file = File::open(&path).map_err(|e| format!("Failed to open file: {}", e))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| format!("Failed to parse parquet metadata: {}", e))?;
    let schema = builder.schema();
    let col_names = schema.fields().iter().map(|f| f.name().clone()).collect();
    let type_names = schema.fields().iter().map(|f| format!("{:?}", f.data_type())).collect();
    Ok((col_names, type_names))
}
