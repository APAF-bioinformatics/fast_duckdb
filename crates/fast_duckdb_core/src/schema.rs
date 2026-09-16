//! Schema column data types, field tags, and projection bounds.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum DataTypeTag {
    Boolean = 0,
    Int32 = 1,
    Int64 = 2,
    Float64 = 3,
    Utf8 = 4,
}

/// Checks whether the given data type is fixed-size numeric.
pub fn is_numeric(tag: DataTypeTag) -> bool {
    match tag {
        DataTypeTag::Int32 | DataTypeTag::Int64 | DataTypeTag::Float64 => true,
        DataTypeTag::Boolean | DataTypeTag::Utf8 => false,
    }
}

/// Returns the byte size of fixed-width elements (0 for variable-width Utf8).
pub fn fixed_byte_size(tag: DataTypeTag) -> usize {
    match tag {
        DataTypeTag::Boolean => 1,
        DataTypeTag::Int32 => 4,
        DataTypeTag::Int64 => 8,
        DataTypeTag::Float64 => 8,
        DataTypeTag::Utf8 => 0,
    }
}

/// Validates whether a projected column index is within total schema column bounds.
pub fn is_projection_in_bounds(col_idx: usize, total_cols: usize) -> bool {
    col_idx < total_cols
}

/// Checks if a tag code (u8) represents a valid DataTypeTag.
pub fn is_valid_tag_code(code: u8) -> bool {
    code <= 4
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_schema_tags() {
        assert!(is_numeric(DataTypeTag::Int32));
        assert!(is_numeric(DataTypeTag::Float64));
        assert!(!is_numeric(DataTypeTag::Utf8));
        assert!(!is_numeric(DataTypeTag::Boolean));

        assert_eq!(fixed_byte_size(DataTypeTag::Int32), 4);
        assert_eq!(fixed_byte_size(DataTypeTag::Int64), 8);
        assert_eq!(fixed_byte_size(DataTypeTag::Float64), 8);
        assert_eq!(fixed_byte_size(DataTypeTag::Utf8), 0);

        assert!(is_projection_in_bounds(0, 3));
        assert!(is_projection_in_bounds(2, 3));
        assert!(!is_projection_in_bounds(3, 3));
    }
}
