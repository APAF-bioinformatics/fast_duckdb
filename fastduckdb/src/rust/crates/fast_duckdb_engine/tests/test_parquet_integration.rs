//! Integration test suite for fast_duckdb_engine.

use std::fs;
use fast_duckdb_engine::reader::{inspect_parquet_schema, read_parquet_file, ColumnVector, ParquetTable};
use fast_duckdb_engine::stream::stream_parquet_filter;
use fast_duckdb_engine::writer::write_parquet_file;

#[test]
fn test_all_compression_codecs() {
    let temp_dir = std::env::temp_dir();
    let codecs = ["snappy", "zstd", "gzip", "none", "uncompressed"];

    let table = ParquetTable {
        column_names: vec!["idx".into(), "val".into()],
        columns: vec![
            ColumnVector::Int32((0..1000).map(Some).collect()),
            ColumnVector::Float64((0..1000).map(|i| Some(i as f64 * 1.5)).collect()),
        ],
        num_rows: 1000,
    };

    for codec in codecs {
        let path = temp_dir.join(format!("test_comp_{}.parquet", codec));
        let written = write_parquet_file(&table, &path, codec).expect("write failed");
        assert_eq!(written, 1000);

        let read_back = read_parquet_file(&path, None).expect("read failed");
        assert_eq!(read_back.num_rows, 1000);
        assert_eq!(read_back.column_names, vec!["idx", "val"]);

        let _ = fs::remove_file(path);
    }
}

#[test]
fn test_unicode_and_special_strings() {
    let temp_dir = std::env::temp_dir();
    let path = temp_dir.join("test_unicode.parquet");

    let special_strings = vec![
        Some("Hello, World!".into()),
        Some("你好，世界".into()),
        Some("مرحبا بالعالم".into()),
        Some("Emoji: 🧬🧪🦆".into()),
        None,
        Some("".into()), // empty string
    ];

    let table = ParquetTable {
        column_names: vec!["text".into()],
        columns: vec![ColumnVector::Utf8(special_strings.clone())],
        num_rows: special_strings.len(),
    };

    write_parquet_file(&table, &path, "snappy").expect("write failed");
    let read_back = read_parquet_file(&path, None).expect("read failed");

    if let ColumnVector::Utf8(read_vec) = &read_back.columns[0] {
        assert_eq!(read_vec, &special_strings);
    } else {
        panic!("Expected Utf8 column");
    }

    let _ = fs::remove_file(path);
}

#[test]
fn test_empty_table_handling() {
    let temp_dir = std::env::temp_dir();
    let path = temp_dir.join("test_empty.parquet");

    let table = ParquetTable {
        column_names: vec!["id".into(), "score".into()],
        columns: vec![
            ColumnVector::Int32(Vec::new()),
            ColumnVector::Float64(Vec::new()),
        ],
        num_rows: 0,
    };

    let written = write_parquet_file(&table, &path, "snappy").expect("write failed");
    assert_eq!(written, 0);

    let read_back = read_parquet_file(&path, None).expect("read failed");
    assert_eq!(read_back.num_rows, 0);
    assert_eq!(read_back.column_names, vec!["id", "score"]);

    let (names, types) = inspect_parquet_schema(&path).expect("schema inspect failed");
    assert_eq!(names, vec!["id", "score"]);
    assert_eq!(types.len(), 2);

    let _ = fs::remove_file(path);
}

#[test]
fn test_stream_filter_extremes() {
    let temp_dir = std::env::temp_dir();
    let p1 = temp_dir.join("stream_ext_1.parquet");
    let p2 = temp_dir.join("stream_ext_2.parquet");
    let out_all = temp_dir.join("stream_out_all.parquet");
    let out_none = temp_dir.join("stream_out_none.parquet");

    let t1 = ParquetTable {
        column_names: vec!["score".into()],
        columns: vec![ColumnVector::Float64(vec![Some(10.0), Some(20.0), Some(30.0)])],
        num_rows: 3,
    };
    let t2 = ParquetTable {
        column_names: vec!["score".into()],
        columns: vec![ColumnVector::Float64(vec![Some(40.0), Some(50.0), Some(60.0)])],
        num_rows: 3,
    };

    write_parquet_file(&t1, &p1, "snappy").unwrap();
    write_parquet_file(&t2, &p2, "snappy").unwrap();

    let p1_str = p1.to_str().unwrap().to_string();
    let p2_str = p2.to_str().unwrap().to_string();

    // Condition matches ALL rows (>= 0.0)
    let kept_all = stream_parquet_filter(&[p1_str.clone(), p2_str.clone()], &out_all, "score", 0.0, "snappy").unwrap();
    assert_eq!(kept_all, 6);

    // Condition matches NO rows (>= 100.0)
    let kept_none = stream_parquet_filter(&[p1_str, p2_str], &out_none, "score", 100.0, "snappy").unwrap();
    assert_eq!(kept_none, 0);

    let _ = fs::remove_file(p1);
    let _ = fs::remove_file(p2);
    let _ = fs::remove_file(out_all);
    let _ = fs::remove_file(out_none);
}

#[test]
fn test_missing_file_error_handling() {
    let res = read_parquet_file("/non_existent_file_path_12345.parquet", None);
    assert!(res.is_err());

    let res_schema = inspect_parquet_schema("/non_existent_file_path_12345.parquet");
    assert!(res_schema.is_err());
}

fn float_table(names: &[&str], cols: Vec<Vec<f64>>) -> ParquetTable {
    let num_rows = cols[0].len();
    ParquetTable {
        column_names: names.iter().map(|s| s.to_string()).collect(),
        columns: cols
            .into_iter()
            .map(|c| ColumnVector::Float64(c.into_iter().map(Some).collect()))
            .collect(),
        num_rows,
    }
}

#[test]
fn test_stream_filter_matches_columns_by_name() {
    let dir = std::env::temp_dir();
    let p1 = dir.join("stream_order_1.parquet");
    let p2 = dir.join("stream_order_2.parquet");
    let out = dir.join("stream_order_out.parquet");
    write_parquet_file(&float_table(&["a", "b"], vec![vec![1.0, 100.0], vec![10.0, 20.0]]), &p1, "snappy").unwrap();
    write_parquet_file(&float_table(&["b", "a"], vec![vec![30.0, 40.0], vec![200.0, 2.0]]), &p2, "snappy").unwrap();

    let inputs = [p1.to_str().unwrap().to_string(), p2.to_str().unwrap().to_string()];
    assert_eq!(stream_parquet_filter(&inputs, &out, "a", 50.0, "snappy").unwrap(), 2);
    let back = read_parquet_file(&out, None).unwrap();
    match (&back.columns[0], &back.columns[1]) {
        (ColumnVector::Float64(a), ColumnVector::Float64(b)) => {
            assert_eq!(a, &vec![Some(100.0), Some(200.0)]);
            assert_eq!(b, &vec![Some(20.0), Some(30.0)]);
        }
        other => panic!("unexpected columns {:?}", other),
    }
    for p in [p1, p2, out] {
        let _ = fs::remove_file(p);
    }
}

#[test]
fn test_stream_filter_guards() {
    let dir = std::env::temp_dir();
    let p1 = dir.join("stream_guard_1.parquet");
    let table = ParquetTable {
        column_names: vec!["n".into()],
        columns: vec![ColumnVector::Int32(vec![Some(1), None, Some(5)])],
        num_rows: 3,
    };
    write_parquet_file(&table, &p1, "snappy").unwrap();
    let input = [p1.to_str().unwrap().to_string()];

    // Integer filter columns are accepted; nulls are dropped.
    let out = dir.join("stream_guard_out.parquet");
    assert_eq!(stream_parquet_filter(&input, &out, "n", 2.0, "snappy").unwrap(), 1);

    // Writing over an input is refused and the input survives.
    assert!(stream_parquet_filter(&input, &p1, "n", 0.0, "snappy").is_err());
    assert_eq!(read_parquet_file(&p1, None).unwrap().num_rows, 3);

    assert!(stream_parquet_filter(&[], &out, "n", 0.0, "snappy").is_err());
    assert!(stream_parquet_filter(&input, &out, "n", 0.0, "lz4-bogus").is_err());
    for p in [p1, out] {
        let _ = fs::remove_file(p);
    }
}

#[test]
fn test_parallel_writer_and_read_plan() {
    use fast_duckdb_engine::reader::plan_parquet_read;
    use fast_duckdb_engine::writer::{build_record_batch, write_arrays_parallel, ParallelWriteOptions};
    use std::sync::Arc;
    use arrow_array::{ArrayRef, Float64Array, StringArray};
    use arrow_schema::{DataType, Field};

    let path = std::env::temp_dir().join("parallel_writer.parquet");
    let n = 10_007usize;
    let x: ArrayRef = Arc::new(Float64Array::from_iter_values((0..n).map(|i| i as f64)));
    let s: ArrayRef = Arc::new(StringArray::from_iter_values((0..n).map(|i| format!("k{}", i % 13))));
    let batch = build_record_batch(
        vec![Field::new("x", DataType::Float64, true), Field::new("s", DataType::Utf8, true)],
        vec![x, s],
        n,
    )
    .unwrap();
    let opts = ParallelWriteOptions { row_group_size: 1000, n_threads: 3, ..Default::default() };
    assert_eq!(write_arrays_parallel(&path, &batch, "zstd", opts).unwrap(), n);

    let plan = plan_parquet_read(&path, Some(&["s".into(), "x".into()])).unwrap();
    assert_eq!(plan.num_rows(), n);
    assert_eq!(plan.num_row_groups(), 11);
    assert_eq!(plan.dictionary_hinted, vec![true, false]);

    let table = read_parquet_file(&path, None).unwrap();
    match &table.columns[0] {
        ColumnVector::Float64(v) => assert!(v.iter().enumerate().all(|(i, x)| *x == Some(i as f64))),
        other => panic!("unexpected column {:?}", other),
    }
    let _ = fs::remove_file(path);
}
