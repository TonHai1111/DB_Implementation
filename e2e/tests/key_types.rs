//! The four key types, through the public interface of `pli-engine` only:
//! some thousands of keys of each type from a fixed seed. All keys of a
//! type are written one after the other into one list of bytes and read
//! back in order, and a sort of the keys by `Ord` is checked against a
//! sort of the plain values.

use std::cmp::Ordering;

use pli_engine::{FloatKey, Key, KeyError, KeyType};

/// How many keys of each type the test makes.
const KEYS: usize = 5000;

/// A small generator of numbers that look random and are the same on every
/// run, so the test needs no dependency.
struct Numbers(u64);

impl Numbers {
    /// The next number, with all 64 bits in use.
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, limit: u64) -> u64 {
        self.next() % limit
    }
}

/// Writes all keys into one list of bytes, reads them back in order, and
/// checks that the same keys come out and that no byte is left.
fn written_and_read_back<K: Key>(keys: &[K]) {
    let mut bytes = Vec::new();
    for key in keys {
        key.write_to(&mut bytes);
    }

    let mut at = 0;
    let mut read = Vec::with_capacity(keys.len());
    for _ in keys {
        let (key, taken) = K::read_from(&bytes[at..]).expect("a key is read");
        assert!(taken > 0);
        at += taken;
        read.push(key);
    }
    assert_eq!(at, bytes.len(), "every byte is read");
    assert!(read == keys, "the keys read are the keys written");

    // Nothing is left, so one more read finds the end of the bytes.
    assert_eq!(K::read_from(&bytes[at..]).err(), Some(KeyError::Truncated));
}

/// Sorts the keys by `Ord` and the plain values by `plain_order`, and
/// checks that both give the same list.
fn sorted_as_the_plain_values<K: Key, V: Clone>(
    keys: &[K],
    value_of: impl Fn(&K) -> V,
    plain_order: impl Fn(&V, &V) -> Ordering,
) {
    let mut sorted_keys = keys.to_vec();
    sorted_keys.sort();

    let mut values: Vec<V> = keys.iter().map(&value_of).collect();
    values.sort_by(&plain_order);

    assert_eq!(sorted_keys.len(), values.len());
    for (key, value) in sorted_keys.iter().zip(&values) {
        assert_eq!(plain_order(&value_of(key), value), Ordering::Equal);
    }
    // The order of two keys next to each other is the order of their
    // values, so equal values are equal keys and no two are swapped.
    for pair in sorted_keys.windows(2) {
        assert_eq!(
            pair[0].cmp(&pair[1]),
            plain_order(&value_of(&pair[0]), &value_of(&pair[1]))
        );
    }
}

fn u64_keys() -> Vec<u64> {
    let mut numbers = Numbers(1);
    let mut keys = vec![u64::MIN, u64::MAX];
    while keys.len() < KEYS {
        // Small numbers too, so that some keys are equal.
        let key = match numbers.below(4) {
            0 => numbers.below(100),
            _ => numbers.next(),
        };
        keys.push(key);
    }
    keys
}

fn i64_keys() -> Vec<i64> {
    let mut numbers = Numbers(2);
    let mut keys = vec![i64::MIN, -1, 0, i64::MAX];
    while keys.len() < KEYS {
        let key = match numbers.below(4) {
            0 => numbers.below(100) as i64 - 50,
            _ => numbers.next() as i64,
        };
        keys.push(key);
    }
    keys
}

fn float_keys() -> Vec<FloatKey> {
    let mut numbers = Numbers(3);
    let mut keys: Vec<FloatKey> = [
        f64::NEG_INFINITY,
        f64::MIN,
        -0.0,
        0.0,
        f64::MIN_POSITIVE,
        f64::MAX,
        f64::INFINITY,
    ]
    .into_iter()
    .map(|number| FloatKey::new(number).expect("a number"))
    .collect();
    while keys.len() < KEYS {
        let number = match numbers.below(4) {
            // Small numbers with a fraction, some of them equal.
            0 => (numbers.below(200) as f64 - 100.0) / 4.0,
            // Any bits: numbers of every size and sign, and now and then
            // a "not a number", which is no key and is left out.
            _ => f64::from_bits(numbers.next()),
        };
        match FloatKey::new(number) {
            Some(key) => keys.push(key),
            None => assert!(number.is_nan()),
        }
    }
    keys
}

fn text_keys() -> Vec<String> {
    // Characters of one, two, three and four bytes in UTF-8.
    const CHARACTERS: [char; 12] = [
        'a',
        'b',
        'z',
        'A',
        ' ',
        '0',
        'é',
        'ß',
        'ế',
        '中',
        '🙂',
        '\u{10FFFF}',
    ];
    let mut numbers = Numbers(4);
    let mut keys = vec![String::new()];
    while keys.len() < KEYS {
        let length = numbers.below(12);
        let key: String = (0..length)
            .map(|_| CHARACTERS[numbers.below(CHARACTERS.len() as u64) as usize])
            .collect();
        keys.push(key);
    }
    keys
}

#[test]
fn each_key_type_says_which_it_is() {
    assert_eq!(<u64 as Key>::TYPE, KeyType::U64);
    assert_eq!(<i64 as Key>::TYPE, KeyType::I64);
    assert_eq!(<FloatKey as Key>::TYPE, KeyType::Float);
    assert_eq!(<String as Key>::TYPE, KeyType::Text);

    for key_type in [KeyType::U64, KeyType::I64, KeyType::Float, KeyType::Text] {
        assert_eq!(KeyType::from_tag(key_type.tag()), Some(key_type));
        assert_eq!(KeyType::from_name(key_type.name()), Some(key_type));
    }
}

#[test]
fn thousands_of_u64_keys_are_read_back_and_sorted_by_value() {
    let keys = u64_keys();
    written_and_read_back(&keys);
    sorted_as_the_plain_values(&keys, |key| *key, |a, b| a.cmp(b));
}

#[test]
fn thousands_of_i64_keys_are_read_back_and_sorted_by_value() {
    let keys = i64_keys();
    assert!(keys.iter().any(|key| *key < 0) && keys.iter().any(|key| *key > 0));
    written_and_read_back(&keys);
    sorted_as_the_plain_values(&keys, |key| *key, |a, b| a.cmp(b));
}

#[test]
fn thousands_of_float_keys_are_read_back_and_sorted_by_value() {
    let keys = float_keys();
    written_and_read_back(&keys);
    sorted_as_the_plain_values(&keys, |key| key.get(), |a, b| a.total_cmp(b));

    // The keys read back hold the very same numbers, bit for bit.
    let mut bytes = Vec::new();
    for key in &keys {
        key.write_to(&mut bytes);
    }
    assert_eq!(bytes.len(), keys.len() * 8);
    for (key, eight) in keys.iter().zip(bytes.chunks(8)) {
        let (read, taken) = FloatKey::read_from(eight).expect("a key is read");
        assert_eq!(taken, 8);
        assert_eq!(read.get().to_bits(), key.get().to_bits());
    }
}

#[test]
fn thousands_of_text_keys_are_read_back_and_sorted_by_their_bytes() {
    let keys = text_keys();
    assert!(keys.iter().any(|key| key.len() > key.chars().count()));
    written_and_read_back(&keys);
    sorted_as_the_plain_values(
        &keys,
        |key| key.as_bytes().to_vec(),
        |a, b| a.as_slice().cmp(b.as_slice()),
    );
}
