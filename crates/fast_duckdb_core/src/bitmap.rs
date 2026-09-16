//! Null-bitmap manipulation and bitwise packing primitives.

/// Sets or clears the bit at `bit_idx` (0..8) in a byte.
pub fn set_bit(byte: u8, bit_idx: usize, val: bool) -> u8 {
    let mask = 1u8 << (bit_idx % 8);
    if val {
        byte | mask
    } else {
        byte & (!mask)
    }
}

/// Tests whether the bit at `bit_idx` (0..8) is set.
pub fn get_bit(byte: u8, bit_idx: usize) -> bool {
    let mask = 1u8 << (bit_idx % 8);
    (byte & mask) != 0
}

/// Computes the number of bytes required to store `num_bits`.
pub fn calc_required_bytes(num_bits: usize) -> usize {
    if num_bits == 0 {
        0
    } else {
        (num_bits + 7) / 8
    }
}

/// Tests whether a specific bit in a multi-byte slice is valid (not null).
pub fn is_bit_valid_in_slice(slice: &[u8], idx: usize) -> bool {
    let byte_idx = idx / 8;
    if byte_idx < slice.len() {
        get_bit(slice[byte_idx], idx % 8)
    } else {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_set_and_get_bit() {
        let mut b = 0u8;
        assert!(!get_bit(b, 3));
        b = set_bit(b, 3, true);
        assert!(get_bit(b, 3));
        assert!(!get_bit(b, 2));
        b = set_bit(b, 3, false);
        assert!(!get_bit(b, 3));
    }

    #[test]
    fn test_required_bytes() {
        assert_eq!(calc_required_bytes(0), 0);
        assert_eq!(calc_required_bytes(1), 1);
        assert_eq!(calc_required_bytes(8), 1);
        assert_eq!(calc_required_bytes(9), 2);
        assert_eq!(calc_required_bytes(16), 2);
        assert_eq!(calc_required_bytes(17), 3);
    }
}
