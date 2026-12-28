//! Bytes as hexadecimal digits, two for a byte, and back.

/// The bytes as lowercase hexadecimal digits, two for each byte.
pub(crate) fn encode(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The bytes that the hexadecimal digits in `text` stand for, two digits
/// for each byte, in upper or lower case. `None` when a character is not a
/// hexadecimal digit, or when the number of digits is odd.
pub(crate) fn decode(text: &str) -> Option<Vec<u8>> {
    let digits = text
        .chars()
        .map(|digit| digit.to_digit(16))
        .collect::<Option<Vec<u32>>>()?;
    if digits.len() % 2 != 0 {
        return None;
    }
    Some(
        digits
            .chunks(2)
            .map(|pair| (pair[0] * 16 + pair[1]) as u8)
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bytes_are_written_as_two_lowercase_digits_each() {
        assert_eq!(encode(&[]), "");
        assert_eq!(encode(&[0x00, 0x0a, 0xff, 0x61]), "000aff61");
    }

    #[test]
    fn digits_are_read_in_both_cases() {
        assert_eq!(decode(""), Some(vec![]));
        assert_eq!(decode("000aFf61"), Some(vec![0x00, 0x0a, 0xff, 0x61]));
    }

    #[test]
    fn every_byte_comes_back() {
        let bytes: Vec<u8> = (0..=255).collect();
        assert_eq!(decode(&encode(&bytes)), Some(bytes));
    }

    #[test]
    fn an_odd_number_of_digits_and_other_characters_are_refused() {
        assert_eq!(decode("abc"), None);
        assert_eq!(decode("zz"), None);
        assert_eq!(decode("0x10"), None);
        assert_eq!(decode("+1"), None);
        assert_eq!(decode("1 2 "), None);
    }
}
