//! The key types through the public API: a key of each of the four types
//! is written to bytes and read back, and says which type it is.

use pli_engine::{FloatKey, Key, KeyError, KeyType};

/// Writes `key`, checks how many bytes it took, and reads it back.
fn round_trip<K: Key>(key: K, key_type: KeyType, length: usize) {
    assert_eq!(K::TYPE, key_type);
    let mut bytes = Vec::new();
    key.write_to(&mut bytes);
    assert_eq!(bytes.len(), length);
    assert_eq!(K::read_from(&bytes), Ok((key, length)));
    assert_eq!(
        K::read_from(&bytes[..length - 1]).err(),
        Some(KeyError::Truncated)
    );
}

#[test]
fn a_key_of_each_type_is_written_and_read_back() {
    round_trip(7_u64, KeyType::U64, 8);
    round_trip(-7_i64, KeyType::I64, 8);
    round_trip(FloatKey::new(-7.5).expect("a number"), KeyType::Float, 8);
    round_trip("seven é".to_string(), KeyType::Text, 4 + 8);
}

#[test]
fn not_a_number_is_no_key_and_the_key_types_have_tags_and_names() {
    assert_eq!(FloatKey::new(f64::NAN), None);
    assert_eq!(FloatKey::new(-0.0).map(|key| key.get().to_bits()), Some(0));

    let types = [KeyType::U64, KeyType::I64, KeyType::Float, KeyType::Text];
    assert_eq!(types.map(KeyType::tag), [1, 2, 3, 4]);
    assert_eq!(types.map(KeyType::name), ["u64", "i64", "float", "text"]);
    for key_type in types {
        assert_eq!(KeyType::from_tag(key_type.tag()), Some(key_type));
        assert_eq!(KeyType::from_name(key_type.name()), Some(key_type));
    }
    assert_eq!(KeyType::from_tag(0), None);
    assert_eq!(KeyType::from_name("f64"), None);
}
