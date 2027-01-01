//! The four key types, through the public interface of `pli-engine` only:
//! some thousands of keys of each type from a fixed seed. All keys of a
//! type are written one after the other into one list of bytes and read
//! back in order, and a sort of the keys by `Ord` is checked against a
//! sort of the plain values. Some thousands of intervals of each type are
//! made of the same keys, and what they contain and overlap is checked
//! against a direct comparison of their ends. And every key is turned into
//! text and read back from the text, which gives the same key.

use std::cmp::Ordering;

use pli_engine::{FloatKey, Interval, Key, KeyError, KeyType};

/// How many keys of each type the test makes.
const KEYS: usize = 5000;

/// How many intervals of each type the test makes.
const INTERVALS: usize = 4000;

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

/// Turns every key into text and reads it back from the text, and checks
/// that the same key comes out, with the same bytes.
fn as_text_and_back<K: Key>(keys: &[K]) {
    for key in keys {
        let text = key.to_text();
        let back = K::from_text(&text);
        assert!(
            back.as_ref() == Some(key),
            "{key:?} as text is {text:?}, which is read as {back:?}"
        );
        let back = back.expect("a key");
        let (mut written, mut read) = (Vec::new(), Vec::new());
        key.write_to(&mut written);
        back.write_to(&mut read);
        assert_eq!(written, read, "{key:?} as text is {text:?}");
    }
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

/// Makes `INTERVALS` intervals with ends among `keys`, from the seed, and
/// checks `new`, `low`, `high`, `contains` and `overlaps` against a
/// comparison of the plain values of the ends by `plain_order`.
fn intervals_as_their_ends_say<K: Key, V>(
    keys: &[K],
    seed: u64,
    value_of: impl Fn(&K) -> V,
    plain_order: impl Fn(&V, &V) -> Ordering,
) {
    let at_most = |a: &K, b: &K| plain_order(&value_of(a), &value_of(b)) != Ordering::Greater;

    // In rising order, so that two keys near each other in the list are
    // near each other in the order, and short intervals can be made.
    let mut sorted = keys.to_vec();
    sorted.sort();
    let count = sorted.len() as u64;

    let mut numbers = Numbers(seed);
    let mut intervals: Vec<Interval<K>> = Vec::with_capacity(INTERVALS);
    let (mut rejected, mut single) = (0, 0);
    let (mut inside, mut outside) = (0, 0);
    let (mut shared, mut apart) = (0, 0);

    while intervals.len() < INTERVALS {
        // Two ends: any two keys, or two keys close together, or one key.
        let first = numbers.below(count) as usize;
        let second = match numbers.below(8) {
            0 => first,
            1..=4 => (first + numbers.below(40) as usize).min(sorted.len() - 1),
            _ => numbers.below(count) as usize,
        };
        // Now and then the ends are given the wrong way round.
        let (low, high) = match numbers.below(5) {
            0 => (&sorted[first.max(second)], &sorted[first.min(second)]),
            _ => (&sorted[first.min(second)], &sorted[first.max(second)]),
        };

        let made = Interval::new(low.clone(), high.clone());
        assert_eq!(made.is_some(), at_most(low, high), "{low:?} to {high:?}");
        let Some(interval) = made else {
            rejected += 1;
            continue;
        };
        assert!(interval.low() == low && interval.high() == high);
        assert_eq!(interval, interval.clone());
        if at_most(high, low) {
            single += 1;
        }

        // The ends, the keys next to the ends in the order, and other keys.
        let low_at = sorted.partition_point(|key| key < low);
        let high_at = sorted.partition_point(|key| key <= high);
        let mut probes = vec![low, high, &sorted[low_at.saturating_sub(1)]];
        probes.push(&sorted[high_at.min(sorted.len() - 1)]);
        for _ in 0..6 {
            probes.push(&sorted[numbers.below(count) as usize]);
        }
        for key in probes {
            let expected = at_most(low, key) && at_most(key, high);
            assert_eq!(interval.contains(key), expected, "{key:?} in {interval:?}");
            match expected {
                true => inside += 1,
                false => outside += 1,
            }
        }
        assert!(interval.contains(low) && interval.contains(high));

        // Against itself, the interval before it, and a few made earlier.
        assert!(interval.overlaps(&interval));
        let mut others = Vec::new();
        if let Some(last) = intervals.last() {
            others.push(last);
            for _ in 0..6 {
                others.push(&intervals[numbers.below(intervals.len() as u64) as usize]);
            }
        }
        for other in others {
            let expected = at_most(low, other.high()) && at_most(other.low(), high);
            assert_eq!(
                interval.overlaps(other),
                expected,
                "{interval:?}, {other:?}"
            );
            assert_eq!(
                other.overlaps(&interval),
                expected,
                "{other:?}, {interval:?}"
            );
            match expected {
                true => shared += 1,
                false => apart += 1,
            }
        }

        intervals.push(interval);
    }

    // Every case was met many times, so no check above was an empty one.
    for (case, times) in [
        ("low above high", rejected),
        ("an interval of one key", single),
        ("a key inside", inside),
        ("a key outside", outside),
        ("intervals that overlap", shared),
        ("intervals apart", apart),
    ] {
        assert!(times >= 100, "{case}: {times} times");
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

#[test]
fn thousands_of_keys_of_each_type_are_the_same_after_text_and_back() {
    let u64_keys = u64_keys();
    let i64_keys = i64_keys();
    let float_keys = float_keys();
    let text_keys = text_keys();
    for count in [
        u64_keys.len(),
        i64_keys.len(),
        float_keys.len(),
        text_keys.len(),
    ] {
        assert_eq!(count, KEYS);
    }

    as_text_and_back(&u64_keys);
    as_text_and_back(&i64_keys);
    as_text_and_back(&float_keys);
    as_text_and_back(&text_keys);

    // The text of a whole number is its decimal digits, and the text of a
    // text key is the key.
    assert_eq!(u64::MAX.to_text(), "18446744073709551615");
    assert_eq!(i64::MIN.to_text(), "-9223372036854775808");
    assert!(text_keys.iter().all(|key| &key.to_text() == key));
    assert_eq!(FloatKey::from_text("nan"), None);
    assert_eq!(u64::from_text("-1"), None);
}

#[test]
fn thousands_of_u64_intervals_contain_and_overlap_as_their_ends_say() {
    intervals_as_their_ends_say(&u64_keys(), 11, |key| *key, |a, b| a.cmp(b));
}

#[test]
fn thousands_of_i64_intervals_contain_and_overlap_as_their_ends_say() {
    intervals_as_their_ends_say(&i64_keys(), 12, |key| *key, |a, b| a.cmp(b));
}

#[test]
fn thousands_of_float_intervals_contain_and_overlap_as_their_ends_say() {
    let keys = float_keys();
    // Every key is a number, so the plain `<=` of `f64` orders them all.
    let plain = |a: &f64, b: &f64| a.partial_cmp(b).expect("no key is not a number");
    intervals_as_their_ends_say(&keys, 13, |key| key.get(), plain);
}

#[test]
fn thousands_of_text_intervals_contain_and_overlap_as_their_ends_say() {
    intervals_as_their_ends_say(
        &text_keys(),
        14,
        |key| key.as_bytes().to_vec(),
        |a, b| a.as_slice().cmp(b.as_slice()),
    );
}

#[test]
fn an_interval_that_names_no_key_type_is_one_of_u64() {
    let plain: Interval = Interval::new(3, 9).expect("3 <= 9");
    let named: Interval<u64> = plain;
    // Still there after the line above: an interval of `u64` is `Copy`.
    assert_eq!(plain, named);
    assert_eq!((*plain.low(), *plain.high()), (3u64, 9u64));
}
