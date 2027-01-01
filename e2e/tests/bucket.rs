//! The bucket as a store will use it: fill it with puts, read the range of
//! its keys when it is full, and look keys up in it. Once by hand with `u64`
//! keys, and once each with text keys and with floating-point keys from a
//! fixed seed.

use std::collections::BTreeMap;

use pli_engine::{Bucket, FloatKey, Interval, Key};

#[test]
fn a_store_fills_a_bucket_reads_its_interval_and_looks_keys_up() {
    let capacity = 6;
    let mut bucket = Bucket::new(capacity);
    let puts: [(u64, &[u8]); 7] = [
        (500, b"five hundred"),
        (120, b"one hundred and twenty"),
        (900, b"nine hundred"),
        (120, b"one hundred and twenty, again"),
        (300, b""),
        (500, b"five hundred, again"),
        (7, b"does not fit"),
    ];

    // The store gives every put the next sequence number and stops at the
    // first put that does not fit: that is when it would write the bucket out.
    let mut held = 0;
    for (sequence, (key, value)) in (1u64..).zip(puts) {
        if bucket.is_full() {
            assert!(bucket.insert(key, sequence, value).is_err());
            break;
        }
        bucket.insert(key, sequence, value).expect("room");
        held += 1;
    }
    assert_eq!(held, capacity);
    assert_eq!(bucket.len(), capacity);

    // The range the store would put into its index.
    let range = bucket.interval().expect("a full bucket has a range");
    assert_eq!(range, Interval::new(120, 900).expect("120 <= 900"));
    assert_eq!((*range.low(), *range.high()), (120, 900));

    // A lookup skips the bucket when its range cannot hold the key, and gets
    // the newest value otherwise.
    let lookup = |key: u64| {
        if !range.contains(&key) {
            return None;
        }
        let newest = bucket.get(&key)?;
        newest.value().map(|value| value.to_vec())
    };
    assert_eq!(lookup(120), Some(b"one hundred and twenty, again".to_vec()));
    assert_eq!(lookup(500), Some(b"five hundred, again".to_vec()));
    assert_eq!(lookup(300), Some(Vec::new()));
    assert_eq!(lookup(900), Some(b"nine hundred".to_vec()));
    assert_eq!(lookup(400), None);
    assert_eq!(lookup(7), None);
    assert_eq!(bucket.get(&500).map(|entry| entry.sequence()), Some(6));

    // What the store would write to disk: every entry, in arrival order.
    let written: Vec<(u64, u64)> = bucket
        .entries()
        .iter()
        .map(|entry| (*entry.key(), entry.sequence()))
        .collect();
    assert_eq!(
        written,
        [(500, 1), (120, 2), (900, 3), (120, 4), (300, 5), (500, 6)]
    );
}

/// How many entries the buckets of the tests from a seed hold.
const ENTRIES: usize = 2000;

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

/// Fills a bucket of `ENTRIES` entries with keys that `make_key` makes from
/// the seed, checks its interval against the lowest and the highest key by
/// `plain_order`, a comparison of the plain values of two keys, and looks
/// every key up. `absent` are keys that `make_key` never makes.
fn fill_check_the_interval_and_look_every_key_up<K: Key>(
    seed: u64,
    mut make_key: impl FnMut(&mut Numbers) -> K,
    plain_order: impl Fn(&K, &K) -> std::cmp::Ordering,
    absent: &[K],
) {
    let mut numbers = Numbers(seed);
    let mut bucket: Bucket<K> = Bucket::new(ENTRIES);
    assert_eq!(bucket.interval(), None);

    // What was put, in arrival order, and the newest entry of every key:
    // its sequence number and its value, `None` for a delete.
    let mut arrived: Vec<(K, u64, Option<Vec<u8>>)> = Vec::with_capacity(ENTRIES);
    let mut expected: BTreeMap<K, (u64, Option<Vec<u8>>)> = BTreeMap::new();
    let mut deletes = 0;
    let mut put_again = 0;

    for sequence in 1..=ENTRIES as u64 {
        // One entry in five is of a key that is already there, and one in
        // eight is a delete.
        let key = if !arrived.is_empty() && numbers.below(5) == 0 {
            arrived[numbers.below(arrived.len() as u64) as usize]
                .0
                .clone()
        } else {
            make_key(&mut numbers)
        };
        let value = if numbers.below(8) == 0 {
            None
        } else {
            let length = numbers.below(12) as usize;
            Some(numbers.next().to_le_bytes().repeat(2)[..length].to_vec())
        };

        assert!(!bucket.is_full());
        match &value {
            Some(value) => bucket.insert(key.clone(), sequence, value).expect("room"),
            None => {
                deletes += 1;
                bucket.delete(key.clone(), sequence).expect("room")
            }
        }
        if expected
            .insert(key.clone(), (sequence, value.clone()))
            .is_some()
        {
            put_again += 1;
        }
        arrived.push((key, sequence, value));
    }

    // The bucket is full: one more entry is refused and changes nothing.
    assert!(bucket.is_full());
    assert_eq!(bucket.len(), ENTRIES);
    let one_more = arrived[0].0.clone();
    assert!(bucket
        .insert(one_more.clone(), ENTRIES as u64 + 1, b"x")
        .is_err());
    assert!(bucket.delete(one_more, ENTRIES as u64 + 1).is_err());
    assert_eq!(bucket.len(), ENTRIES);

    // The test means something only if keys came again and were deleted.
    assert!(deletes > ENTRIES / 20, "{deletes} deletes");
    assert!(put_again > ENTRIES / 20, "{put_again} keys came again");
    assert!(expected.len() > ENTRIES / 2, "{} keys", expected.len());

    // The interval against the lowest and the highest key, found by a
    // comparison of the plain values and not by the order of the key type.
    let mut lowest = &arrived[0].0;
    let mut highest = &arrived[0].0;
    for (key, _, _) in &arrived {
        if plain_order(key, lowest).is_lt() {
            lowest = key;
        }
        if plain_order(key, highest).is_gt() {
            highest = key;
        }
    }
    let range = bucket.interval().expect("a full bucket has a range");
    assert!(plain_order(range.low(), lowest).is_eq());
    assert!(plain_order(range.high(), highest).is_eq());
    assert_eq!(
        Some(range.clone()),
        Interval::new(lowest.clone(), highest.clone())
    );

    // Every key is looked up: it is in the range, and `get` returns its
    // newest entry, a put with its value or a delete.
    for (key, (sequence, value)) in &expected {
        assert!(range.contains(key));
        let newest = bucket.get(key).expect("an entry");
        assert_eq!(newest.key(), key);
        assert_eq!(newest.sequence(), *sequence);
        assert_eq!(newest.value(), value.as_deref());
        assert_eq!(newest.is_delete(), value.is_none());
    }
    for key in absent {
        assert!(!expected.contains_key(key));
        assert!(bucket.get(key).is_none());
    }

    // What the store would write to disk: every entry, in arrival order.
    assert_eq!(bucket.entries().len(), arrived.len());
    for (entry, (key, sequence, value)) in bucket.entries().iter().zip(&arrived) {
        assert_eq!(entry.key(), key);
        assert_eq!(entry.sequence(), *sequence);
        assert_eq!(entry.value(), value.as_deref());
    }
}

#[test]
fn a_bucket_of_text_keys_is_filled_has_its_interval_and_finds_every_key() {
    // Texts of 0 to 11 characters: letters, a space, and characters that
    // take two, three and four bytes in UTF-8. The empty text is put first,
    // so that it is always among the keys.
    const CHARACTERS: [char; 10] = [
        'a',
        'b',
        'z',
        'A',
        'Z',
        ' ',
        '\u{e9}',
        '\u{4e2d}',
        '\u{1f600}',
        '0',
    ];
    let mut first = true;
    let make_key = |numbers: &mut Numbers| {
        if std::mem::take(&mut first) {
            return String::new();
        }
        let length = numbers.below(12);
        (0..length)
            .map(|_| CHARACTERS[numbers.below(CHARACTERS.len() as u64) as usize])
            .collect::<String>()
    };
    fill_check_the_interval_and_look_every_key_up(
        0x7E87_0108,
        make_key,
        // The order of text keys is the order of their bytes in UTF-8.
        |a: &String, b: &String| a.as_bytes().cmp(b.as_bytes()),
        &["c".to_string(), "abc!".to_string(), "\u{0}".to_string()],
    );
}

#[test]
fn a_bucket_of_float_keys_is_filled_has_its_interval_and_finds_every_key() {
    let float = |number: f64| FloatKey::new(number).expect("a number");
    // Numbers of every size and both signs, from the bits of a `u64`, with
    // whole numbers, both zeros and both infinities among them. The two
    // infinities are put first, so that they are always among the keys.
    let mut made = 0;
    let make_key = |numbers: &mut Numbers| {
        made += 1;
        match made {
            1 => return float(f64::INFINITY),
            2 => return float(f64::NEG_INFINITY),
            _ => {}
        }
        match numbers.below(10) {
            0 => float(numbers.below(200) as f64 - 100.0),
            1 => float(if numbers.below(2) == 0 { 0.0 } else { -0.0 }),
            2 => float(numbers.below(1000) as f64 / 8.0 - 60.0),
            _ => loop {
                if let Some(key) = FloatKey::new(f64::from_bits(numbers.next())) {
                    break key;
                }
            },
        }
    };
    fill_check_the_interval_and_look_every_key_up(
        0xF10A_0108,
        make_key,
        // No key is "not a number", so the numbers always compare.
        |a: &FloatKey, b: &FloatKey| a.get().partial_cmp(&b.get()).expect("numbers"),
        &[float(0.001), float(-100.5), float(1e300 + 1e290)],
    );
}
