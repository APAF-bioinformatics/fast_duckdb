//! Chunk partitioning and batch boundary calculations.

/// Computes the total number of chunks for `total_rows` partitioned into batches of `batch_size`.
/// Ceiling division without the `total_rows + batch_size - 1` intermediate, so it cannot overflow.
/// (Written with `/` and `%` rather than `usize::div_ceil`, which Aeneas models only as an axiom.)
pub fn calc_num_chunks(total_rows: usize, batch_size: usize) -> usize {
    if batch_size == 0 {
        0
    } else {
        let whole = total_rows / batch_size;
        if total_rows % batch_size == 0 {
            whole
        } else {
            whole + 1
        }
    }
}

/// Computes the start row index of `chunk_idx`.
pub fn chunk_start(chunk_idx: usize, batch_size: usize) -> usize {
    chunk_idx * batch_size
}

/// Computes the end row index (exclusive) of `chunk_idx`.
pub fn chunk_end(chunk_idx: usize, total_rows: usize, batch_size: usize) -> usize {
    let start = chunk_start(chunk_idx, batch_size);
    let candidate = start + batch_size;
    if candidate > total_rows {
        total_rows
    } else {
        candidate
    }
}

/// Computes the row count in `chunk_idx`.
pub fn chunk_len(chunk_idx: usize, total_rows: usize, batch_size: usize) -> usize {
    let start = chunk_start(chunk_idx, batch_size);
    let end = chunk_end(chunk_idx, total_rows, batch_size);
    if start < end {
        end - start
    } else {
        0
    }
}

/// Checks if `chunk_idx` is in bounds for `total_rows` and `batch_size`.
pub fn is_valid_chunk_idx(chunk_idx: usize, total_rows: usize, batch_size: usize) -> bool {
    let n = calc_num_chunks(total_rows, batch_size);
    chunk_idx < n
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_partition_chunks() {
        let total = 100usize;
        let batch = 30usize;
        assert_eq!(calc_num_chunks(total, batch), 4);

        assert_eq!(chunk_start(0, batch), 0);
        assert_eq!(chunk_end(0, total, batch), 30);
        assert_eq!(chunk_len(0, total, batch), 30);

        assert_eq!(chunk_start(3, batch), 90);
        assert_eq!(chunk_end(3, total, batch), 100);
        assert_eq!(chunk_len(3, total, batch), 10);

        let sum_lens = chunk_len(0, total, batch)
            + chunk_len(1, total, batch)
            + chunk_len(2, total, batch)
            + chunk_len(3, total, batch);
        assert_eq!(sum_lens, total);
    }

    #[test]
    fn test_num_chunks_no_overflow() {
        assert_eq!(calc_num_chunks(usize::MAX, usize::MAX), 1);
        assert_eq!(calc_num_chunks(usize::MAX, 2), usize::MAX / 2 + 1);
        assert_eq!(calc_num_chunks(usize::MAX - 1, usize::MAX), 1);
        assert_eq!(calc_num_chunks(0, 7), 0);
        assert_eq!(calc_num_chunks(7, 0), 0);
    }
}
