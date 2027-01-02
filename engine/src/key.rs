//! What a key is: a type with a total order and with bytes that are the
//! same on every machine.
//!
//! There are four key types. Each has a number that a file stores for it,
//! and a name:
//!
//! | Type       | Number | Name    | Bytes of a key                                   |
//! |------------|--------|---------|--------------------------------------------------|
//! | `u64`      | 1      | `u64`   | 8 bytes, little-endian                           |
//! | `i64`      | 2      | `i64`   | 8 bytes, little-endian                           |
//! | `FloatKey` | 3      | `float` | the bits of its `f64`, 8 bytes, little-endian    |
//! | `String`   | 4      | `text`  | its length in bytes, a `u32`, little-endian,     |
//! |            |        |         | then its bytes in UTF-8                          |
//!
//! The order of the number keys is the order of the numbers. The order of
//! text keys is the order of their bytes in UTF-8, which is the order of
//! Unicode code points and not the order of any language.
//!
//! A key also has a text form, for a command line and a line of output:
//! `to_text` gives it and `from_text` reads it. A whole number is its
//! decimal digits, a `FloatKey` is the shortest digits that give the same
//! number back, with `inf` and `-inf` for the infinities, and a text key is
//! the key itself. The text is never written into a file.
//!
//! The three key types that are numbers are also a [`NumberKey`]: two of
//! their keys have a distance, which a nearest search orders by. Text keys
//! have none.

use std::cmp::Ordering;
use std::fmt;

/// Which of the four key types a key is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyType {
    /// A whole number without a sign, a `u64`.
    U64,
    /// A whole number with a sign, an `i64`.
    I64,
    /// A floating-point number, a `FloatKey`.
    Float,
    /// Text, a `String`.
    Text,
}

impl KeyType {
    /// The number a file stores for the type.
    pub fn tag(self) -> u8 {
        match self {
            KeyType::U64 => 1,
            KeyType::I64 => 2,
            KeyType::Float => 3,
            KeyType::Text => 4,
        }
    }

    /// The type with the number `tag`, or `None` when no type has it.
    pub fn from_tag(tag: u8) -> Option<KeyType> {
        match tag {
            1 => Some(KeyType::U64),
            2 => Some(KeyType::I64),
            3 => Some(KeyType::Float),
            4 => Some(KeyType::Text),
            _ => None,
        }
    }

    /// The name of the type: `u64`, `i64`, `float` or `text`.
    pub fn name(self) -> &'static str {
        match self {
            KeyType::U64 => "u64",
            KeyType::I64 => "i64",
            KeyType::Float => "float",
            KeyType::Text => "text",
        }
    }

    /// The type with the name `name`, or `None` when no type has it.
    pub fn from_name(name: &str) -> Option<KeyType> {
        match name {
            "u64" => Some(KeyType::U64),
            "i64" => Some(KeyType::I64),
            "float" => Some(KeyType::Float),
            "text" => Some(KeyType::Text),
            _ => None,
        }
    }
}

/// Why a key could not be read from bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyError {
    /// The bytes end before the key does.
    Truncated,
    /// The bytes of a text key are not UTF-8.
    NotUtf8,
    /// The bits of a floating-point key are those of a "not a number".
    NotANumber,
}

impl fmt::Display for KeyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            KeyError::Truncated => write!(f, "the bytes of the key are cut short"),
            KeyError::NotUtf8 => write!(f, "the text of the key is not UTF-8"),
            KeyError::NotANumber => write!(f, "the key is \"not a number\""),
        }
    }
}

impl std::error::Error for KeyError {}

/// What a type must offer to be a key: a total order, and bytes that are
/// written and read the same on every machine.
pub trait Key: Ord + Clone + fmt::Debug + Send + Sync + 'static {
    /// Which key type this is.
    const TYPE: KeyType;

    /// Adds the bytes of the key to the end of `bytes`.
    fn write_to(&self, bytes: &mut Vec<u8>);

    /// Reads a key from the start of `bytes`. Returns the key and the
    /// number of bytes it took; bytes after the key are left alone.
    fn read_from(bytes: &[u8]) -> Result<(Self, usize), KeyError>;

    /// The key as text, for a command line and a line of output.
    /// `from_text` of this text gives the same key back.
    fn to_text(&self) -> String;

    /// Reads a key from `text`, the whole of it. Returns `None` for text
    /// that is not a key of the type.
    fn from_text(text: &str) -> Option<Self>;
}

/// A key that is a number, so that two keys have a distance. `u64`, `i64`
/// and `FloatKey` are; `String` is not, because two texts have no natural
/// distance.
pub trait NumberKey: Key {
    /// How far apart two keys are.
    type Distance: Ord + Clone + fmt::Debug;

    /// The distance between this key and `other`. The distance of a key to
    /// itself is the lowest there is, the distance to `other` is the one
    /// from `other`, and a key further away never has a lower distance.
    fn distance(&self, other: &Self) -> Self::Distance;
}

/// The first eight bytes of `bytes`, or `Truncated` when there are fewer.
fn first_eight(bytes: &[u8]) -> Result<[u8; 8], KeyError> {
    let eight = bytes.get(..8).ok_or(KeyError::Truncated)?;
    Ok(eight.try_into().expect("eight bytes"))
}

impl Key for u64 {
    const TYPE: KeyType = KeyType::U64;

    fn write_to(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&self.to_le_bytes());
    }

    fn read_from(bytes: &[u8]) -> Result<(u64, usize), KeyError> {
        Ok((u64::from_le_bytes(first_eight(bytes)?), 8))
    }

    /// The number in decimal digits.
    fn to_text(&self) -> String {
        self.to_string()
    }

    fn from_text(text: &str) -> Option<u64> {
        text.parse().ok()
    }
}

impl Key for i64 {
    const TYPE: KeyType = KeyType::I64;

    fn write_to(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&self.to_le_bytes());
    }

    fn read_from(bytes: &[u8]) -> Result<(i64, usize), KeyError> {
        Ok((i64::from_le_bytes(first_eight(bytes)?), 8))
    }

    /// The number in decimal digits, with `-` before a negative one.
    fn to_text(&self) -> String {
        self.to_string()
    }

    fn from_text(text: &str) -> Option<i64> {
        text.parse().ok()
    }
}

impl NumberKey for u64 {
    type Distance = u64;

    /// The exact difference of the two numbers.
    fn distance(&self, other: &u64) -> u64 {
        self.abs_diff(*other)
    }
}

impl NumberKey for i64 {
    /// A `u64`, because the difference of two `i64` can be above the
    /// highest `i64`.
    type Distance = u64;

    /// The exact difference of the two numbers.
    fn distance(&self, other: &i64) -> u64 {
        self.abs_diff(*other)
    }
}

/// A floating-point number as a key: any `f64` except "not a number",
/// which has no place in an order. `-0.0` is kept as `0.0`, so that two
/// equal keys have equal bytes.
#[derive(Debug, Clone, Copy)]
pub struct FloatKey(f64);

impl FloatKey {
    /// Makes a key of `number`. Returns `None` for "not a number", and
    /// turns `-0.0` into `0.0`.
    pub fn new(number: f64) -> Option<FloatKey> {
        if number.is_nan() {
            return None;
        }
        if number == 0.0 {
            return Some(FloatKey(0.0));
        }
        Some(FloatKey(number))
    }

    /// The number of the key.
    pub fn get(&self) -> f64 {
        self.0
    }
}

impl Ord for FloatKey {
    /// The order of the numbers, with negative infinity the lowest and
    /// positive infinity the highest.
    fn cmp(&self, other: &FloatKey) -> Ordering {
        // A key is never "not a number" and never `-0.0`, and for all
        // other numbers `total_cmp` is the order of the numbers.
        self.0.total_cmp(&other.0)
    }
}

impl PartialOrd for FloatKey {
    fn partial_cmp(&self, other: &FloatKey) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for FloatKey {
    fn eq(&self, other: &FloatKey) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for FloatKey {}

impl Key for FloatKey {
    const TYPE: KeyType = KeyType::Float;

    fn write_to(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&self.0.to_bits().to_le_bytes());
    }

    /// The bits of `-0.0` are read as the key `0.0`.
    fn read_from(bytes: &[u8]) -> Result<(FloatKey, usize), KeyError> {
        let number = f64::from_bits(u64::from_le_bytes(first_eight(bytes)?));
        let key = FloatKey::new(number).ok_or(KeyError::NotANumber)?;
        Ok((key, 8))
    }

    /// The shortest digits that give the same number back, and `inf` and
    /// `-inf` for the infinities.
    fn to_text(&self) -> String {
        self.0.to_string()
    }

    /// `-0` is read as the key `0.0`, and "not a number" is no key.
    fn from_text(text: &str) -> Option<FloatKey> {
        FloatKey::new(text.parse().ok()?)
    }
}

impl NumberKey for FloatKey {
    type Distance = FloatKey;

    /// The difference of the two numbers, never below zero, rounded as a
    /// subtraction of `f64` rounds. Two equal keys have the distance 0,
    /// two equal infinities too, and an infinity has an infinite distance
    /// to every other key.
    fn distance(&self, other: &FloatKey) -> FloatKey {
        // Equal keys first: an infinity minus itself is "not a number".
        // Two different numbers never have "not a number" as difference.
        if self == other {
            return FloatKey(0.0);
        }
        FloatKey((self.0 - other.0).abs())
    }
}

impl Key for String {
    const TYPE: KeyType = KeyType::Text;

    /// Panics when the text is longer than a `u32` can count, 4 GiB.
    fn write_to(&self, bytes: &mut Vec<u8>) {
        let length = u32::try_from(self.len()).expect("a text key is shorter than 4 GiB");
        bytes.extend_from_slice(&length.to_le_bytes());
        bytes.extend_from_slice(self.as_bytes());
    }

    fn read_from(bytes: &[u8]) -> Result<(String, usize), KeyError> {
        let four = bytes.get(..4).ok_or(KeyError::Truncated)?;
        let length = u32::from_le_bytes(four.try_into().expect("four bytes"));
        let length = usize::try_from(length).map_err(|_| KeyError::Truncated)?;
        let end = length.checked_add(4).ok_or(KeyError::Truncated)?;
        let text = bytes.get(4..end).ok_or(KeyError::Truncated)?;
        let text = std::str::from_utf8(text).map_err(|_| KeyError::NotUtf8)?;
        Ok((text.to_string(), end))
    }

    /// The key itself.
    fn to_text(&self) -> String {
        self.clone()
    }

    /// Every text is a key, so this is never `None`.
    fn from_text(text: &str) -> Option<String> {
        Some(text.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL: [KeyType; 4] = [KeyType::U64, KeyType::I64, KeyType::Float, KeyType::Text];

    fn float(number: f64) -> FloatKey {
        FloatKey::new(number).expect("a number")
    }

    fn text(text: &str) -> String {
        text.to_string()
    }

    /// The order of two keys, as the trait gives it.
    fn order<K: Key>(a: &K, b: &K) -> Ordering {
        a.cmp(b)
    }

    fn bytes_of<K: Key>(key: &K) -> Vec<u8> {
        let mut bytes = Vec::new();
        key.write_to(&mut bytes);
        bytes
    }

    /// Writes the key after bytes that are there already, and reads it
    /// back, alone and with more bytes after it.
    fn written_and_read_back<K: Key>(key: K) {
        let mut bytes = vec![0xAA, 0xBB];
        key.write_to(&mut bytes);
        assert_eq!(&bytes[..2], &[0xAA, 0xBB], "bytes before the key stay");
        let written = &bytes[2..];
        assert_eq!(K::read_from(written), Ok((key.clone(), written.len())));

        let mut longer = written.to_vec();
        longer.extend_from_slice(&[0xFF, 0x00, 0x80, 0x01, 0xFF]);
        assert_eq!(K::read_from(&longer), Ok((key, written.len())));
    }

    /// A slice cut at every length below the whole key is refused.
    fn cut_at_every_length_is_refused<K: Key>(key: K) {
        let bytes = bytes_of(&key);
        for length in 0..bytes.len() {
            assert_eq!(
                K::read_from(&bytes[..length]),
                Err(KeyError::Truncated),
                "{key:?} cut at {length}"
            );
        }
    }

    #[test]
    fn the_tags_are_1_to_4() {
        assert_eq!(KeyType::U64.tag(), 1);
        assert_eq!(KeyType::I64.tag(), 2);
        assert_eq!(KeyType::Float.tag(), 3);
        assert_eq!(KeyType::Text.tag(), 4);
    }

    #[test]
    fn from_tag_gives_the_type_back_and_none_for_any_other_number() {
        for tag in 0..=u8::MAX {
            let expected = ALL.into_iter().find(|key_type| key_type.tag() == tag);
            assert_eq!(KeyType::from_tag(tag), expected, "{tag}");
        }
        assert_eq!(KeyType::from_tag(0), None);
        assert_eq!(KeyType::from_tag(5), None);
        for key_type in ALL {
            assert_eq!(KeyType::from_tag(key_type.tag()), Some(key_type));
        }
    }

    #[test]
    fn the_names_are_read_back() {
        assert_eq!(KeyType::U64.name(), "u64");
        assert_eq!(KeyType::I64.name(), "i64");
        assert_eq!(KeyType::Float.name(), "float");
        assert_eq!(KeyType::Text.name(), "text");
        for key_type in ALL {
            assert_eq!(KeyType::from_name(key_type.name()), Some(key_type));
        }
        for other in ["", "U64", "u32", "f64", "string", "text ", "floats"] {
            assert_eq!(KeyType::from_name(other), None, "{other:?}");
        }
    }

    #[test]
    fn every_key_type_names_its_type() {
        assert_eq!(<u64 as Key>::TYPE, KeyType::U64);
        assert_eq!(<i64 as Key>::TYPE, KeyType::I64);
        assert_eq!(<FloatKey as Key>::TYPE, KeyType::Float);
        assert_eq!(<String as Key>::TYPE, KeyType::Text);
    }

    #[test]
    fn a_key_can_go_to_another_thread() {
        fn is_a_key<K: Key + Ord + Clone + fmt::Debug + Send + Sync + 'static>() {}
        is_a_key::<u64>();
        is_a_key::<i64>();
        is_a_key::<FloatKey>();
        is_a_key::<String>();
    }

    #[test]
    fn every_error_has_a_message_of_one_line() {
        let errors = [KeyError::Truncated, KeyError::NotUtf8, KeyError::NotANumber];
        let messages: Vec<String> = errors.iter().map(|error| error.to_string()).collect();
        for message in &messages {
            assert!(!message.is_empty());
            assert!(!message.contains('\n'), "{message}");
        }
        assert_ne!(messages[0], messages[1]);
        assert_ne!(messages[1], messages[2]);
        assert_ne!(messages[0], messages[2]);
    }

    // u64

    #[test]
    fn a_u64_is_8_bytes_little_endian() {
        assert_eq!(
            bytes_of(&0x0102_0304_0506_0708_u64),
            [0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01]
        );
    }

    #[test]
    fn a_u64_is_written_and_read_back() {
        for key in [0, 1, 255, 256, 0x0102_0304_0506_0708, u64::MAX - 1] {
            written_and_read_back::<u64>(key);
        }
    }

    #[test]
    fn the_lowest_and_the_highest_u64_are_written_and_read_back() {
        written_and_read_back(u64::MIN);
        written_and_read_back(u64::MAX);
        assert_eq!(bytes_of(&u64::MIN), [0x00; 8]);
        assert_eq!(bytes_of(&u64::MAX), [0xFF; 8]);
        assert_eq!(order(&u64::MIN, &u64::MAX), Ordering::Less);
    }

    #[test]
    fn the_order_of_two_u64_keys_is_the_order_of_their_values() {
        // 256 is above 255, though its first byte in the file is lower.
        assert_eq!(order(&255_u64, &256_u64), Ordering::Less);
        assert_eq!(order(&256_u64, &255_u64), Ordering::Greater);
        assert_eq!(order(&7_u64, &7_u64), Ordering::Equal);
        assert_eq!(order(&0_u64, &u64::MAX), Ordering::Less);
    }

    #[test]
    fn a_u64_cut_short_is_refused() {
        cut_at_every_length_is_refused(0x0102_0304_0506_0708_u64);
    }

    // i64

    #[test]
    fn an_i64_is_8_bytes_little_endian() {
        assert_eq!(
            bytes_of(&0x0102_0304_0506_0708_i64),
            [0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01]
        );
        assert_eq!(bytes_of(&-1_i64), [0xFF; 8]);
        assert_eq!(
            bytes_of(&-2_i64),
            [0xFE, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]
        );
    }

    #[test]
    fn an_i64_is_written_and_read_back() {
        for key in [
            0,
            1,
            -1,
            255,
            -256,
            0x0102_0304_0506_0708,
            -0x0102_0304_0506_0708,
        ] {
            written_and_read_back::<i64>(key);
        }
    }

    #[test]
    fn the_lowest_and_the_highest_i64_are_written_and_read_back() {
        written_and_read_back(i64::MIN);
        written_and_read_back(i64::MAX);
        assert_eq!(bytes_of(&i64::MIN), [0, 0, 0, 0, 0, 0, 0, 0x80]);
        assert_eq!(
            bytes_of(&i64::MAX),
            [0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x7F]
        );
        assert_eq!(order(&i64::MIN, &i64::MAX), Ordering::Less);
    }

    #[test]
    fn the_order_of_two_i64_keys_is_the_order_of_their_values() {
        assert_eq!(order(&-1_i64, &0_i64), Ordering::Less);
        assert_eq!(order(&-2_i64, &-1_i64), Ordering::Less);
        assert_eq!(order(&1_i64, &-1_i64), Ordering::Greater);
        assert_eq!(order(&-7_i64, &-7_i64), Ordering::Equal);
        assert_eq!(order(&i64::MIN, &i64::MAX), Ordering::Less);
    }

    #[test]
    fn an_i64_cut_short_is_refused() {
        cut_at_every_length_is_refused(-0x0102_0304_0506_0708_i64);
    }

    // FloatKey

    #[test]
    fn a_float_key_gives_its_number_back() {
        for number in [0.0, 1.5, -1.5, 1e300, -1e-300, f64::MIN_POSITIVE] {
            assert_eq!(float(number).get(), number);
        }
    }

    #[test]
    fn a_float_key_is_the_8_bytes_of_its_bits_little_endian() {
        // 1.0 has the bits 0x3FF0_0000_0000_0000.
        assert_eq!(1.0_f64.to_bits(), 0x3FF0_0000_0000_0000);
        assert_eq!(bytes_of(&float(1.0)), [0, 0, 0, 0, 0, 0, 0xF0, 0x3F]);
        assert_eq!(bytes_of(&float(-2.0)), [0, 0, 0, 0, 0, 0, 0x00, 0xC0]);
    }

    #[test]
    fn a_float_key_is_written_and_read_back() {
        for number in [0.0, 1.0, -1.0, 0.1, -123.456, 1e300, -1e-300, 5e-324] {
            written_and_read_back(float(number));
            let (key, _) = FloatKey::read_from(&bytes_of(&float(number))).expect("a key");
            assert_eq!(key.get().to_bits(), number.to_bits());
        }
    }

    #[test]
    fn the_lowest_and_the_highest_float_keys_are_the_infinities() {
        let lowest = float(f64::NEG_INFINITY);
        let highest = float(f64::INFINITY);
        written_and_read_back(lowest);
        written_and_read_back(highest);
        written_and_read_back(float(f64::MIN));
        written_and_read_back(float(f64::MAX));
        assert_eq!(lowest.get(), f64::NEG_INFINITY);
        assert_eq!(highest.get(), f64::INFINITY);

        assert!(lowest < float(f64::MIN));
        assert!(float(f64::MIN) < float(0.0));
        assert!(float(0.0) < float(f64::MAX));
        assert!(float(f64::MAX) < highest);
        assert!(lowest < highest);
        assert_eq!(lowest.cmp(&lowest), Ordering::Equal);
        assert_eq!(highest.cmp(&highest), Ordering::Equal);
    }

    #[test]
    fn the_order_of_two_float_keys_is_the_order_of_their_numbers() {
        let numbers = [
            f64::NEG_INFINITY,
            f64::MIN,
            -1e10,
            -1.5,
            -1.0,
            -f64::MIN_POSITIVE,
            -5e-324,
            0.0,
            5e-324,
            f64::MIN_POSITIVE,
            0.1,
            1.0,
            1.5,
            1e10,
            f64::MAX,
            f64::INFINITY,
        ];
        for a in numbers {
            for b in numbers {
                let expected = a.partial_cmp(&b).expect("numbers");
                assert_eq!(float(a).cmp(&float(b)), expected, "{a} and {b}");
                assert_eq!(float(a).partial_cmp(&float(b)), Some(expected));
                assert_eq!(float(a) == float(b), a == b, "{a} and {b}");
            }
        }
    }

    #[test]
    fn the_two_zeros_are_one_key_with_the_same_bytes() {
        let plus = float(0.0);
        let minus = float(-0.0);
        assert_eq!(plus, minus);
        assert_eq!(plus.cmp(&minus), Ordering::Equal);
        assert_eq!(minus.get().to_bits(), 0.0_f64.to_bits());
        assert!(minus.get().is_sign_positive());
        assert_eq!(bytes_of(&plus), bytes_of(&minus));
        assert_eq!(bytes_of(&minus), [0x00; 8]);
        written_and_read_back(minus);

        assert!(float(-5e-324) < minus);
        assert!(minus < float(5e-324));
    }

    #[test]
    fn the_bits_of_minus_zero_are_read_as_the_key_zero() {
        let bytes = (-0.0_f64).to_bits().to_le_bytes();
        let (key, taken) = FloatKey::read_from(&bytes).expect("a key");
        assert_eq!(taken, 8);
        assert_eq!(key, float(0.0));
        assert_eq!(key.get().to_bits(), 0.0_f64.to_bits());
    }

    #[test]
    fn not_a_number_is_no_float_key() {
        assert_eq!(FloatKey::new(f64::NAN), None);
        assert_eq!(FloatKey::new(-f64::NAN), None);
        assert_eq!(FloatKey::new(f64::INFINITY - f64::INFINITY), None);
    }

    #[test]
    fn the_bits_of_not_a_number_are_refused() {
        // A quiet one, a negative one, and a signalling one.
        for bits in [
            f64::NAN.to_bits(),
            0xFFF8_0000_0000_0000_u64,
            0x7FF0_0000_0000_0001_u64,
        ] {
            assert!(f64::from_bits(bits).is_nan());
            let mut bytes = bits.to_le_bytes().to_vec();
            assert_eq!(FloatKey::read_from(&bytes), Err(KeyError::NotANumber));
            bytes.push(0);
            assert_eq!(FloatKey::read_from(&bytes), Err(KeyError::NotANumber));
        }
    }

    #[test]
    fn a_float_key_cut_short_is_refused() {
        cut_at_every_length_is_refused(float(-123.456));
        // Cut short comes first, also for the start of a "not a number".
        let bytes = f64::NAN.to_bits().to_le_bytes();
        assert_eq!(FloatKey::read_from(&bytes[..7]), Err(KeyError::Truncated));
    }

    // String

    #[test]
    fn a_text_key_is_its_length_as_a_u32_and_its_bytes() {
        assert_eq!(bytes_of(&"abc".to_string()), [3, 0, 0, 0, b'a', b'b', b'c']);
        // "é" is two bytes in UTF-8, so the length counts bytes.
        assert_eq!(bytes_of(&"é".to_string()), [2, 0, 0, 0, 0xC3, 0xA9]);
        let long = "x".repeat(258);
        assert_eq!(&bytes_of(&long)[..4], &[0x02, 0x01, 0, 0]);
        assert_eq!(bytes_of(&long).len(), 4 + 258);
    }

    #[test]
    fn a_text_key_is_written_and_read_back() {
        for text in ["a", "abc", "two words", "line\nline", "\0", "x\0y"] {
            written_and_read_back(text.to_string());
        }
        written_and_read_back("x".repeat(70_000));
    }

    #[test]
    fn the_empty_text_is_the_lowest_text_key() {
        let empty = String::new();
        assert_eq!(bytes_of(&empty), [0, 0, 0, 0]);
        written_and_read_back(empty.clone());
        for other in ["\0", "a", " ", "\u{10FFFF}"] {
            assert_eq!(order(&empty, &text(other)), Ordering::Less, "{other:?}");
        }
        assert_eq!(empty.cmp(&String::new()), Ordering::Equal);
    }

    #[test]
    fn the_highest_character_makes_a_text_key_above_every_shorter_one() {
        // There is no highest text: a longer text is always above. The
        // highest character, U+10FFFF, is the highest of one character.
        let highest = "\u{10FFFF}".to_string();
        assert_eq!(bytes_of(&highest), [4, 0, 0, 0, 0xF4, 0x8F, 0xBF, 0xBF]);
        written_and_read_back(highest.clone());
        for other in ["", "a", "z", "zzzzzzzz", "é", "中", "🙂", "\u{10FFFE}"] {
            assert_eq!(order(&text(other), &highest), Ordering::Less, "{other:?}");
        }
        assert_eq!(order(&highest, &text("\u{10FFFF}\0")), Ordering::Less);
    }

    #[test]
    fn text_with_characters_of_several_bytes_is_written_and_read_back() {
        for text in ["é", "ß", "Tiếng Việt", "中文", "🙂", "a é 中 🙂 \u{10FFFF}"] {
            let key = text.to_string();
            assert!(key.len() > key.chars().count());
            assert_eq!(bytes_of(&key).len(), 4 + key.len());
            written_and_read_back(key);
        }
    }

    #[test]
    fn the_order_of_two_text_keys_is_the_order_of_their_bytes() {
        let texts = [
            "", "A", "B", "a", "ab", "abc", "b", "z", "é", "ế", "中", "🙂", "a🙂", "aé",
        ];
        for a in texts {
            for b in texts {
                let expected = a.as_bytes().cmp(b.as_bytes());
                assert_eq!(order(&text(a), &text(b)), expected, "{a} and {b}");
            }
        }
        // By bytes: a capital letter is below a small one, and a text is
        // above every start of itself.
        assert_eq!(order(&text("B"), &text("a")), Ordering::Less);
        assert_eq!(order(&text("ab"), &text("abc")), Ordering::Less);
        assert_eq!(order(&text("z"), &text("é")), Ordering::Less);
    }

    #[test]
    fn a_text_key_cut_at_every_length_is_refused() {
        cut_at_every_length_is_refused(String::new());
        cut_at_every_length_is_refused("a".to_string());
        cut_at_every_length_is_refused("a é 中 🙂 text".to_string());
    }

    #[test]
    fn a_length_above_the_bytes_that_follow_is_refused() {
        let mut bytes = u32::MAX.to_le_bytes().to_vec();
        bytes.extend_from_slice(b"abc");
        assert_eq!(String::read_from(&bytes), Err(KeyError::Truncated));
    }

    #[test]
    fn text_that_is_not_utf8_is_refused() {
        for bad in [
            &[0xFF][..],
            // The first byte of "é" without the second.
            &[b'a', 0xC3][..],
            // A second byte with no first.
            &[0xA9, b'a'][..],
            // A surrogate, which is no character.
            &[0xED, 0xA0, 0x80][..],
        ] {
            let mut bytes = (bad.len() as u32).to_le_bytes().to_vec();
            bytes.extend_from_slice(bad);
            assert_eq!(String::read_from(&bytes), Err(KeyError::NotUtf8), "{bad:?}");
        }
        // A character cut in two by the length is not UTF-8 either.
        let mut bytes = 1_u32.to_le_bytes().to_vec();
        bytes.extend_from_slice("é".as_bytes());
        assert_eq!(String::read_from(&bytes), Err(KeyError::NotUtf8));
    }

    /// The text of the key, and the same key read back from that text.
    fn text_and_back<K: Key>(key: K, expected: &str) {
        assert_eq!(key.to_text(), expected, "{key:?}");
        assert_eq!(K::from_text(expected), Some(key));
    }

    #[test]
    fn a_u64_key_as_text_is_its_decimal_digits() {
        text_and_back(0_u64, "0");
        text_and_back(7_u64, "7");
        text_and_back(1_000_000_u64, "1000000");
        text_and_back(u64::MIN, "0");
        text_and_back(u64::MAX, "18446744073709551615");
        for key in [0, 1, 42, u64::MAX - 1, u64::MAX] {
            assert_eq!(key.to_text(), key.to_string());
        }
    }

    #[test]
    fn a_u64_key_is_read_from_what_parse_accepts() {
        assert_eq!(u64::from_text("+7"), Some(7));
        assert_eq!(u64::from_text("007"), Some(7));
        for text in [
            "",
            " ",
            " 7",
            "7 ",
            "1 000",
            "-1",
            "7.0",
            "seven",
            "0x10",
            "18446744073709551616",
            "99999999999999999999999",
        ] {
            assert_eq!(u64::from_text(text), None, "{text:?}");
            assert_eq!(u64::from_text(text), text.parse().ok(), "{text:?}");
        }
    }

    #[test]
    fn an_i64_key_as_text_is_its_decimal_digits() {
        text_and_back(0_i64, "0");
        text_and_back(7_i64, "7");
        text_and_back(-7_i64, "-7");
        text_and_back(i64::MIN, "-9223372036854775808");
        text_and_back(i64::MAX, "9223372036854775807");
        for key in [i64::MIN, -1, 0, 1, i64::MAX] {
            assert_eq!(key.to_text(), key.to_string());
        }
    }

    #[test]
    fn an_i64_key_is_read_from_what_parse_accepts() {
        assert_eq!(i64::from_text("+7"), Some(7));
        assert_eq!(i64::from_text("-007"), Some(-7));
        assert_eq!(i64::from_text("-0"), Some(0));
        for text in [
            "",
            " ",
            " 7",
            "-7 ",
            "- 7",
            "7.0",
            "seven",
            "9223372036854775808",
            "-9223372036854775809",
            "99999999999999999999999",
        ] {
            assert_eq!(i64::from_text(text), None, "{text:?}");
            assert_eq!(i64::from_text(text), text.parse().ok(), "{text:?}");
        }
    }

    #[test]
    fn a_float_key_as_text_is_the_shortest_digits_that_give_it_back() {
        text_and_back(float(0.0), "0");
        text_and_back(float(7.0), "7");
        text_and_back(float(-7.5), "-7.5");
        text_and_back(float(0.1), "0.1");
        text_and_back(float(1.0 / 3.0), "0.3333333333333333");
        text_and_back(float(-123_456.789_012_345_67), "-123456.78901234567");
        text_and_back(float(f64::INFINITY), "inf");
        text_and_back(float(f64::NEG_INFINITY), "-inf");
        for number in [
            f64::MIN,
            f64::MAX,
            f64::MIN_POSITIVE,
            f64::EPSILON,
            5e-324,
            0.1 + 0.2,
            1e300,
        ] {
            let key = float(number);
            assert_eq!(key.to_text(), format!("{number}"));
            let back = FloatKey::from_text(&key.to_text()).expect("a key");
            assert_eq!(back.get().to_bits(), number.to_bits(), "{number:?}");
        }
    }

    #[test]
    fn both_zeros_as_text_are_the_key_zero() {
        assert_eq!(float(0.0).to_text(), "0");
        assert_eq!(float(-0.0).to_text(), "0");
        for text in ["0", "-0", "0.0", "-0.0", "+0", "-0e0"] {
            let key = FloatKey::from_text(text).expect("a key");
            assert_eq!(key.get().to_bits(), 0.0_f64.to_bits(), "{text:?}");
            assert_eq!(bytes_of(&key), bytes_of(&float(0.0)), "{text:?}");
        }
    }

    #[test]
    fn a_float_key_is_read_from_what_parse_of_f64_accepts() {
        assert_eq!(FloatKey::from_text("1e3"), Some(float(1000.0)));
        assert_eq!(FloatKey::from_text("+2.5"), Some(float(2.5)));
        assert_eq!(FloatKey::from_text(".5"), Some(float(0.5)));
        assert_eq!(FloatKey::from_text("inf"), Some(float(f64::INFINITY)));
        assert_eq!(FloatKey::from_text("infinity"), Some(float(f64::INFINITY)));
        assert_eq!(FloatKey::from_text("-inf"), Some(float(f64::NEG_INFINITY)));
        // A number too large for an `f64` is an infinity, as `parse` has it.
        assert_eq!(FloatKey::from_text("1e999"), Some(float(f64::INFINITY)));
        for text in ["", " ", " 1.5", "1.5 ", "1 5", "1,5", "seven", "0x10"] {
            assert!(text.parse::<f64>().is_err(), "{text:?}");
            assert_eq!(FloatKey::from_text(text), None, "{text:?}");
        }
    }

    #[test]
    fn not_a_number_as_text_is_no_float_key() {
        for text in ["NaN", "nan", "-NaN", "-nan", "+nan", "NAN"] {
            assert_eq!(FloatKey::from_text(text), None, "{text:?}");
        }
    }

    #[test]
    fn a_text_key_as_text_is_the_key_itself() {
        for key in [
            "",
            "a",
            "seven",
            " two words ",
            "7",
            "NaN",
            "é",
            "中文 🙂 ế\u{10FFFF}",
            "a\nb\0",
        ] {
            text_and_back(text(key), key);
            assert_eq!(String::from_text(key), Some(text(key)));
        }
    }

    // The distance of the number keys

    /// What every distance promises, on keys in rising order: zero to
    /// itself, the same in both directions, and never lower further away.
    fn check_distances<K: NumberKey>(keys: &[K], zero: K::Distance) {
        for (at, key) in keys.iter().enumerate() {
            assert_eq!(key.distance(key), zero, "{key:?} to itself");
            for (other_at, other) in keys.iter().enumerate() {
                let distance = key.distance(other);
                assert_eq!(distance, other.distance(key), "{key:?} and {other:?}");
                assert!(distance >= zero);
                assert_eq!(distance == zero, at == other_at, "{key:?} and {other:?}");
            }
            // Going away from the key, upwards and downwards.
            for two in keys[at..].windows(2) {
                assert!(key.distance(&two[0]) <= key.distance(&two[1]));
            }
            for two in keys[..=at].windows(2) {
                assert!(key.distance(&two[0]) >= key.distance(&two[1]));
            }
        }
    }

    #[test]
    fn the_distance_of_u64_keys_is_the_exact_difference() {
        assert_eq!(7u64.distance(&7), 0);
        assert_eq!(3u64.distance(&10), 7);
        assert_eq!(10u64.distance(&3), 7);
        assert_eq!(u64::MIN.distance(&u64::MIN), 0);
        assert_eq!(u64::MAX.distance(&u64::MAX), 0);
        assert_eq!(u64::MIN.distance(&u64::MAX), u64::MAX);
        assert_eq!(u64::MAX.distance(&u64::MIN), u64::MAX);
        assert_eq!(u64::MAX.distance(&(u64::MAX - 1)), 1);
        check_distances::<u64>(&[0, 1, 2, 1 << 40, u64::MAX - 1, u64::MAX], 0);
    }

    #[test]
    fn the_distance_of_i64_keys_is_the_exact_difference_as_a_u64() {
        assert_eq!((-7i64).distance(&-7), 0);
        assert_eq!((-3i64).distance(&4), 7);
        assert_eq!(4i64.distance(&-3), 7);
        assert_eq!((-10i64).distance(&-3), 7);
        assert_eq!(i64::MIN.distance(&i64::MIN), 0);
        assert_eq!(i64::MAX.distance(&i64::MAX), 0);
        assert_eq!(i64::MIN.distance(&i64::MAX), u64::MAX);
        assert_eq!(i64::MAX.distance(&i64::MIN), u64::MAX);
        assert_eq!(i64::MIN.distance(&0), 1 << 63);
        assert_eq!(0i64.distance(&i64::MAX), (1 << 63) - 1);
        let keys = [i64::MIN, i64::MIN + 1, -2, 0, 1, i64::MAX - 1, i64::MAX];
        check_distances::<i64>(&keys, 0);
    }

    #[test]
    fn the_distance_of_float_keys_is_the_difference_never_below_zero() {
        assert_eq!(float(2.5).distance(&float(2.5)), float(0.0));
        assert_eq!(float(-1.5).distance(&float(2.0)), float(3.5));
        assert_eq!(float(2.0).distance(&float(-1.5)), float(3.5));
        assert_eq!(float(-4.0).distance(&float(-1.0)), float(3.0));
        // The distance is the key 0.0, not -0.0.
        assert_eq!(bytes_of(&float(2.5).distance(&float(2.5))), [0; 8]);
        assert_eq!(
            bytes_of(&float(1.0).distance(&float(3.0))),
            bytes_of(&float(2.0))
        );
    }

    #[test]
    fn the_distance_of_float_keys_at_the_lowest_and_highest_number() {
        let (lowest, highest) = (float(f64::MIN), float(f64::MAX));
        assert_eq!(lowest.distance(&lowest), float(0.0));
        assert_eq!(highest.distance(&highest), float(0.0));
        assert_eq!(float(0.0).distance(&highest), highest);
        assert_eq!(lowest.distance(&float(0.0)), highest);
        // Further apart than an `f64` can say: infinite, in both directions.
        assert_eq!(lowest.distance(&highest), float(f64::INFINITY));
        assert_eq!(highest.distance(&lowest), float(f64::INFINITY));
    }

    #[test]
    fn the_distance_of_float_keys_with_the_infinities() {
        let (below, above) = (float(f64::NEG_INFINITY), float(f64::INFINITY));
        assert_eq!(above.distance(&above), float(0.0));
        assert_eq!(below.distance(&below), float(0.0));
        assert_eq!(above.distance(&below), above);
        assert_eq!(below.distance(&above), above);
        for number in [f64::MIN, -1.0, 0.0, 5e-324, 1.0, f64::MAX] {
            let key = float(number);
            assert_eq!(above.distance(&key), above, "{number}");
            assert_eq!(key.distance(&above), above, "{number}");
            assert_eq!(below.distance(&key), above, "{number}");
            assert_eq!(key.distance(&below), above, "{number}");
        }
    }

    #[test]
    fn the_distance_of_float_keys_with_the_two_zeros() {
        let (plus, minus) = (float(0.0), float(-0.0));
        assert_eq!(plus.distance(&minus), float(0.0));
        assert_eq!(minus.distance(&plus), float(0.0));
        assert_eq!(minus.distance(&minus), float(0.0));
        assert_eq!(bytes_of(&minus.distance(&minus)), [0; 8]);
        assert_eq!(minus.distance(&float(1.5)), float(1.5));
        assert_eq!(float(-1.5).distance(&minus), float(1.5));
    }

    #[test]
    fn the_distances_of_float_keys_keep_their_promises() {
        let keys = [
            f64::NEG_INFINITY,
            f64::MIN,
            -1.5,
            -5e-324,
            0.0,
            5e-324,
            0.1,
            0.25,
            1e300,
            f64::MAX,
            f64::INFINITY,
        ]
        .map(float);
        check_distances(&keys, float(0.0));
    }

    #[test]
    fn the_number_keys_name_their_distance() {
        fn distance_of<K: NumberKey<Distance = D>, D: Ord + Clone + fmt::Debug>() {}
        distance_of::<u64, u64>();
        distance_of::<i64, u64>();
        distance_of::<FloatKey, FloatKey>();
    }
}
