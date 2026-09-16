//! Dictionary encoding, string interning slot bounds, and cardinality heuristics.

/// Checks whether an encoded dictionary index is within dictionary entries bounds.
pub fn is_dict_index_in_bounds(index: usize, dict_len: usize) -> bool {
    index < dict_len
}

/// Computes capped dictionary allocation capacity.
pub fn calc_dictionary_capacity(distinct_count: usize, max_capacity: usize) -> usize {
    if distinct_count > max_capacity {
        max_capacity
    } else {
        distinct_count
    }
}

/// Evaluates whether dictionary encoding should fall back to plain encoding
/// when distinct cardinality is excessively high (> 80% unique).
pub fn should_fallback_plain(distinct_count: usize, total_rows: usize) -> bool {
    if total_rows == 0 {
        false
    } else {
        distinct_count * 10 > total_rows * 8
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_dictionary_logic() {
        assert!(is_dict_index_in_bounds(0, 5));
        assert!(is_dict_index_in_bounds(4, 5));
        assert!(!is_dict_index_in_bounds(5, 5));

        assert_eq!(calc_dictionary_capacity(10, 100), 10);
        assert_eq!(calc_dictionary_capacity(150, 100), 100);

        // 85 unique out of 100 rows -> 85% -> should fallback
        assert!(should_fallback_plain(85, 100));
        // 10 unique out of 100 rows -> 10% -> keep dictionary
        assert!(!should_fallback_plain(10, 100));
    }
}
