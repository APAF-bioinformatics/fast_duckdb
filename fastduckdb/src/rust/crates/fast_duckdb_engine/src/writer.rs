//! High-performance Parquet file writer.

use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch, RecordBatchOptions, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use parquet::arrow::arrow_writer::{compute_leaves, ArrowColumnChunk, ArrowRowGroupWriterFactory};
use parquet::arrow::{add_encoded_arrow_schema_to_metadata, ArrowSchemaConverter, ArrowWriter};
use parquet::basic::Compression;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::ColumnPath;

use crate::reader::{ColumnVector, ParquetTable};
use fast_duckdb_core::partition;

/// Parses compression string name into Parquet `Compression`.
/// Unknown codec names are rejected rather than silently replaced.
pub fn parse_compression(comp: &str) -> Result<Compression, String> {
    match comp.to_lowercase().as_str() {
        "snappy" => Ok(Compression::SNAPPY),
        "lz4" | "lz4_raw" => Ok(Compression::LZ4_RAW),
        "zstd" => Ok(Compression::ZSTD(Default::default())),
        "gzip" => Ok(Compression::GZIP(Default::default())),
        "uncompressed" | "none" => Ok(Compression::UNCOMPRESSED),
        other => Err(format!(
            "Unsupported compression '{}': use one of snappy, lz4, zstd, gzip, none",
            other
        )),
    }
}

/// Parses a statistics level: "chunk" (per column chunk, used by readers to skip row
/// groups), "page" (also per page, plus a page index) or "none".
pub fn parse_statistics(level: &str) -> Result<EnabledStatistics, String> {
    match level.to_lowercase().as_str() {
        "chunk" => Ok(EnabledStatistics::Chunk),
        "page" => Ok(EnabledStatistics::Page),
        "none" => Ok(EnabledStatistics::None),
        other => Err(format!("Unsupported statistics level '{}': use one of chunk, page, none", other)),
    }
}

/// Builds writer properties for the given codec name, with chunk-level statistics.
pub fn writer_properties(compression: &str) -> Result<WriterProperties, String> {
    Ok(WriterProperties::builder()
        .set_compression(parse_compression(compression)?)
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .build())
}

/// Temporary sibling path used so a failed write never leaves a truncated file at `path`.
fn temp_sibling(path: &Path) -> PathBuf {
    let mut name = path.file_name().map(|n| n.to_os_string()).unwrap_or_default();
    name.push(format!(".tmp-{}", std::process::id()));
    path.with_file_name(name)
}

/// Opens an `ArrowWriter` on a temporary file, runs `write`, then atomically renames
/// the result to `path`. On any error the temporary file is removed.
pub fn write_parquet_atomic<P, F>(path: P, schema: SchemaRef, compression: &str, write: F) -> Result<usize, String>
where
    P: AsRef<Path>,
    F: FnOnce(&mut ArrowWriter<File>) -> Result<usize, String>,
{
    let path = path.as_ref();
    let props = writer_properties(compression)?;
    let tmp = temp_sibling(path);
    let result = (|| {
        let file = File::create(&tmp).map_err(|e| format!("Failed to create file: {}", e))?;
        let mut writer = ArrowWriter::try_new(file, schema, Some(props))
            .map_err(|e| format!("Failed to create ArrowWriter: {}", e))?;
        let rows = write(&mut writer)?;
        writer
            .close()
            .map_err(|e| format!("Failed to close ArrowWriter: {}", e))?;
        fs::rename(&tmp, path).map_err(|e| format!("Failed to move output into place: {}", e))?;
        Ok(rows)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result
}

/// Builds a `RecordBatch`, allowing zero columns with an explicit row count.
pub fn build_record_batch(fields: Vec<Field>, arrays: Vec<ArrayRef>, num_rows: usize) -> Result<RecordBatch, String> {
    if let Some((f, a)) = fields.iter().zip(&arrays).find(|(_, a)| a.len() != num_rows) {
        return Err(format!(
            "Column '{}' has {} rows but the table has {} rows",
            f.name(),
            a.len(),
            num_rows
        ));
    }
    let schema = Arc::new(Schema::new(fields));
    let options = RecordBatchOptions::new().with_row_count(Some(num_rows));
    RecordBatch::try_new_with_options(schema, arrays, &options)
        .map_err(|e| format!("Failed to create RecordBatch: {}", e))
}

/// Writes a single `RecordBatch` to a Parquet file.
pub fn write_record_batch<P: AsRef<Path>>(batch: &RecordBatch, path: P, compression: &str) -> Result<usize, String> {
    write_parquet_atomic(path, batch.schema(), compression, |writer| {
        writer
            .write(batch)
            .map_err(|e| format!("Failed to write batch: {}", e))?;
        Ok(batch.num_rows())
    })
}

/// Row group size used by the parallel writer (small enough for parallel reads).
pub const DEFAULT_ROW_GROUP_SIZE: usize = 262_144;

/// Tuning knobs for [`write_arrays_parallel`].
#[derive(Debug, Clone)]
pub struct ParallelWriteOptions {
    pub row_group_size: usize,
    pub n_threads: usize,
    /// Columns written without dictionary encoding (e.g. mostly-unique strings).
    pub no_dictionary: Vec<String>,
    /// Statistics granularity; chunk-level is enough for row-group pruning and cheaper.
    pub statistics: EnabledStatistics,
}

impl Default for ParallelWriteOptions {
    fn default() -> Self {
        Self {
            row_group_size: DEFAULT_ROW_GROUP_SIZE,
            n_threads: std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1),
            no_dictionary: Vec::new(),
            statistics: EnabledStatistics::Chunk,
        }
    }
}

/// Dictionary encoding rarely pays off for continuous values, so skip the attempt.
fn skip_dictionary(dtype: &DataType) -> bool {
    matches!(dtype, DataType::Float16 | DataType::Float32 | DataType::Float64 | DataType::Timestamp(_, _))
}

/// Rows handed to a column encoder at a time, bounding transient copies (e.g. strings).
pub const WRITE_SLICE_ROWS: usize = 65_536;

/// Minimum cells (rows x columns) per worker thread; smaller tables use fewer threads.
pub const MIN_CELLS_PER_THREAD: usize = 100_000;

/// Picks a thread count proportional to the amount of work.
pub fn threads_for_cells(requested: usize, cells: usize) -> usize {
    requested.clamp(1, (cells / MIN_CELLS_PER_THREAD).max(1))
}

/// Writes whole in-memory columns to Parquet in parallel. See [`write_columns_parallel`].
pub fn write_arrays_parallel<P: AsRef<Path>>(
    path: P,
    batch: &RecordBatch,
    compression: &str,
    opts: ParallelWriteOptions,
) -> Result<usize, String> {
    let columns = batch.columns();
    write_columns_parallel(path, batch.schema(), batch.num_rows(), compression, opts, &|c, start, len| {
        Ok(columns[c].slice(start, len))
    })
}

/// Produces rows `start..start + len` of column `col` as an Arrow array.
pub type ChunkFn<'a> = dyn Fn(usize, usize, usize) -> Result<ArrayRef, String> + Sync + 'a;

/// Produces rows `start..start + len` of column `col` of the `i`-th row group in a batch.
pub type GroupChunkFn<'a> = dyn Fn(usize, usize, usize, usize) -> Result<ArrayRef, String> + Sync + 'a;

/// A Parquet file being written row group by row group, with each batch of row groups
/// encoded as parallel (row group, column) jobs. Output goes to a temporary file that is
/// renamed into place by [`ParallelParquetWriter::finish`] and removed if dropped unfinished.
pub struct ParallelParquetWriter {
    writer: Option<SerializedFileWriter<File>>,
    factory: ArrowRowGroupWriterFactory,
    schema: SchemaRef,
    n_threads: usize,
    next_row_group: usize,
    rows: usize,
    tmp: PathBuf,
    path: PathBuf,
}

impl ParallelParquetWriter {
    pub fn create<P: AsRef<Path>>(path: P, schema: SchemaRef, compression: &str, opts: &ParallelWriteOptions) -> Result<Self, String> {
        let mut builder = WriterProperties::builder()
            .set_key_value_metadata(Some(schema.metadata().iter().map(|(key, value)|
                parquet::file::metadata::KeyValue::new(key.clone(), Some(value.clone()))).collect()))
            .set_compression(parse_compression(compression)?)
            .set_statistics_enabled(opts.statistics);
        for f in schema
            .fields()
            .iter()
            .filter(|f| skip_dictionary(f.data_type()) || opts.no_dictionary.contains(f.name()))
        {
            builder = builder.set_column_dictionary_enabled(ColumnPath::from(f.name().as_str()), false);
        }
        let mut props = builder.build();
        add_encoded_arrow_schema_to_metadata(&schema, &mut props);
        let props = Arc::new(props);
        let parquet_schema = ArrowSchemaConverter::new()
            .with_coerce_types(props.coerce_types())
            .convert(&schema)
            .map_err(|e| format!("Failed to convert schema: {}", e))?;
        let path = path.as_ref().to_path_buf();
        let tmp = temp_sibling(&path);
        let file = std::fs::OpenOptions::new().write(true).create_new(true).open(&tmp)
            .map_err(|e| format!("Failed to create file: {}", e))?;
        let writer = SerializedFileWriter::new(file, parquet_schema.root_schema_ptr(), props)
            .map_err(|e| { let _ = fs::remove_file(&tmp); format!("Failed to create parquet writer: {}", e) })?;
        let factory = ArrowRowGroupWriterFactory::new(&writer, schema.clone());
        Ok(ParallelParquetWriter {
            writer: Some(writer),
            factory,
            schema,
            n_threads: opts.n_threads.max(1),
            next_row_group: 0,
            rows: 0,
            tmp,
            path,
        })
    }

    /// Physical path used until successful finish; callers can advise written pages.
    pub fn temporary_path(&self) -> &Path { &self.tmp }

    /// Encodes and appends row groups with the given row counts, in order.
    /// `make(i, col, start, len)` yields rows `start..start + len` of row group `i`.
    pub fn write_row_groups(&mut self, rg_rows: &[usize], n_threads: usize, make: &GroupChunkFn<'_>) -> Result<(), String> {
        let n_cols = self.schema.fields().len();
        let schema = &self.schema;
        let mut jobs = Vec::with_capacity(rg_rows.len() * n_cols);
        for i in 0..rg_rows.len() {
            let writers = self
                .factory
                .create_column_writers(self.next_row_group + i)
                .map_err(|e| format!("Failed to create column writers: {}", e))?;
            if writers.len() != n_cols {
                return Err("Nested columns are not supported by the parallel writer".to_string());
            }
            jobs.extend(writers.into_iter().enumerate().map(|(c, w)| Mutex::new(Some((i, c, w)))));
        }
        let results: Vec<Mutex<Option<Result<ArrowColumnChunk, String>>>> =
            (0..jobs.len()).map(|_| Mutex::new(None)).collect();
        let next = AtomicUsize::new(0);

        let work = || loop {
            let j = next.fetch_add(1, Ordering::Relaxed);
            if j >= jobs.len() {
                break;
            }
            let (i, c, mut w) = jobs[j].lock().unwrap().take().unwrap();
            let len = rg_rows[i];
            let field = schema.field(c);
            // Slice ranges come from the Lean-verified partition primitives in fast_duckdb_core.
            let encoded = (0..partition::calc_num_chunks(len, WRITE_SLICE_ROWS))
                .try_for_each(|k| {
                    let offset = partition::chunk_start(k, WRITE_SLICE_ROWS);
                    let rows = partition::chunk_len(k, len, WRITE_SLICE_ROWS);
                    let chunk = make(i, c, offset, rows)?;
                    compute_leaves(field, &chunk)
                        .and_then(|leaves| leaves.iter().try_for_each(|leaf| w.write(leaf)))
                        .map_err(|e| format!("Failed to encode column '{}': {}", field.name(), e))
                })
                .and_then(|_| w.close().map_err(|e| format!("Failed to encode column '{}': {}", field.name(), e)));
            *results[j].lock().unwrap() = Some(encoded);
        };
        let workers = n_threads.clamp(1, self.n_threads).min(jobs.len());
        if workers <= 1 {
            work();
        } else {
            crate::pool::run_parallel(workers, &work, || ());
        }

        let writer = self.writer.as_mut().expect("writer already finished");
        let mut chunks = results.into_iter().map(|m| m.into_inner().unwrap().unwrap());
        for _ in rg_rows {
            let mut rg_writer = writer
                .next_row_group()
                .map_err(|e| format!("Failed to start row group: {}", e))?;
            for _ in 0..n_cols {
                chunks
                    .next()
                    .unwrap()?
                    .append_to_row_group(&mut rg_writer)
                    .map_err(|e| format!("Failed to append column chunk: {}", e))?;
            }
            rg_writer.close().map_err(|e| format!("Failed to close row group: {}", e))?;
        }
        self.next_row_group += rg_rows.len();
        self.rows += rg_rows.iter().sum::<usize>();
        Ok(())
    }

    /// Publish an incremental output exclusively; Drop removes only our temporary link.
    pub fn finish_new(mut self) -> Result<usize, String> {
        let writer = self.writer.take().expect("writer already finished");
        writer.close().map_err(|e| format!("Failed to finalize parquet file: {}", e))?;
        fs::hard_link(&self.tmp, &self.path)
            .map_err(|e| format!("Failed to publish fresh output: {}", e))?;
        Ok(self.rows)
    }

    /// Writes the footer and moves the file into place; returns the rows written.
    pub fn finish(mut self) -> Result<usize, String> {
        let writer = self.writer.take().expect("writer already finished");
        writer.close().map_err(|e| format!("Failed to finalize parquet file: {}", e))?;
        fs::rename(&self.tmp, &self.path).map_err(|e| format!("Failed to move output into place: {}", e))?;
        Ok(self.rows)
    }
}

impl Drop for ParallelParquetWriter {
    fn drop(&mut self) {
        self.writer.take();
        let _ = fs::remove_file(&self.tmp);
    }
}

/// Writes `num_rows` rows to Parquet, splitting them into row groups and running
/// (row group, column) jobs on the worker pool. Each job asks `make_chunk` for its rows,
/// so column data can be built lazily on the worker threads.
pub fn write_columns_parallel<P: AsRef<Path>>(
    path: P,
    schema: SchemaRef,
    num_rows: usize,
    compression: &str,
    opts: ParallelWriteOptions,
    make_chunk: &ChunkFn<'_>,
) -> Result<usize, String> {
    let n_cols = schema.fields().len();
    let rg_size = opts.row_group_size.max(1);
    let n_rg = partition::calc_num_chunks(num_rows, rg_size);
    let n_threads = threads_for_cells(opts.n_threads, num_rows.saturating_mul(n_cols));
    let mut writer = ParallelParquetWriter::create(path, schema, compression, &opts)?;

    // Encode just enough row groups at once to keep every thread busy, bounding buffered output.
    let window_len = n_threads.div_ceil(n_cols.max(1));
    for window_start in (0..n_rg).step_by(window_len) {
        let window: Vec<usize> = (window_start..(window_start + window_len).min(n_rg)).collect();
        let rg_rows: Vec<usize> = window.iter().map(|&rg| partition::chunk_len(rg, num_rows, rg_size)).collect();
        let make = |i: usize, c: usize, start: usize, len: usize| {
            make_chunk(c, partition::chunk_start(window[i], rg_size) + start, len)
        };
        writer.write_row_groups(&rg_rows, n_threads, &make)?;
    }
    let written = writer.finish()?;
    // Zero-column tables still report their row count.
    Ok(if n_cols == 0 { num_rows } else { written })
}

/// Converts an owned `ColumnVector` into an Arrow `ArrayRef` and its corresponding `Field`.
pub fn column_to_arrow_array_owned(name: &str, col: ColumnVector) -> (Field, ArrayRef) {
    let (dtype, arr): (DataType, ArrayRef) = match col {
        ColumnVector::Boolean(vec) => (DataType::Boolean, Arc::new(BooleanArray::from(vec))),
        ColumnVector::Int32(vec) => (DataType::Int32, Arc::new(Int32Array::from(vec))),
        ColumnVector::Int64(vec) => (DataType::Int64, Arc::new(Int64Array::from(vec))),
        ColumnVector::Float64(vec) => (DataType::Float64, Arc::new(Float64Array::from(vec))),
        ColumnVector::Utf8(vec) => (DataType::Utf8, Arc::new(StringArray::from(vec))),
    };
    (Field::new(name, dtype, true), arr)
}

/// Converts a borrowed `ColumnVector` into an Arrow `ArrayRef`.
pub fn column_to_arrow_array(name: &str, col: &ColumnVector) -> (Field, ArrayRef) {
    column_to_arrow_array_owned(name, col.clone())
}

/// Writes an owned `ParquetTable` to a Parquet file on disk.
pub fn write_parquet_table<P: AsRef<Path>>(table: ParquetTable, path: P, compression: &str) -> Result<usize, String> {
    if table.column_names.len() != table.columns.len() {
        return Err("Column names length does not match columns length".into());
    }
    let num_rows = table.num_rows;
    let (fields, arrays): (Vec<Field>, Vec<ArrayRef>) = table
        .column_names
        .into_iter()
        .zip(table.columns)
        .map(|(name, col)| column_to_arrow_array_owned(&name, col))
        .unzip();
    let batch = build_record_batch(fields, arrays, num_rows)?;
    write_record_batch(&batch, path, compression)
}

/// Writes a borrowed `ParquetTable` to disk.
pub fn write_parquet_file<P: AsRef<Path>>(table: &ParquetTable, path: P, compression: &str) -> Result<usize, String> {
    write_parquet_table(table.clone(), path, compression)
}
