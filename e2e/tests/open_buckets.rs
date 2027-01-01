//! The open buckets, through the public interface of `pli-engine` only:
//! some tens of thousands of text keys, and the same number of
//! floating-point keys, from a fixed seed, go through an `OpenBuckets`
//! with a small capacity. The test keeps a model of its own, a sorted list
//! of starts, and checks that every full bucket that is handed out holds
//! only keys of the range it owned at that moment, that the number of open
//! buckets never passes the highest number, and that every key that was
//! sent is in exactly one bucket, handed out or still open.

use pli_engine::{Bucket, FloatKey, Key, OpenBuckets};

/// How many keys of each type the test sends.
const KEYS: usize = 40_000;

/// The capacity of every open bucket.
const CAPACITY: usize = 16;

/// The highest number of open buckets.
const MAX_OPEN: usize = 48;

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

/// The model: the starts of every open bucket but the first, in ascending
/// order. The bucket at `at` owns the keys from `starts[at - 1]` up to the
/// key below `starts[at]`; the first has no lower end and the last no
/// upper end.
struct Model<K> {
    starts: Vec<K>,
}

impl<K: Key> Model<K> {
    /// The position of the bucket that owns `key`, found by looking at
    /// every start.
    fn owner(&self, key: &K) -> usize {
        self.starts.iter().filter(|&start| start <= key).count()
    }

    /// True when the bucket at `at` owns `key`.
    fn owns(&self, at: usize, key: &K) -> bool {
        let not_below = at == 0 || &self.starts[at - 1] <= key;
        let not_above = at == self.starts.len() || key < &self.starts[at];
        not_below && not_above
    }

    /// What a full bucket at `at` that held `keys` does to the ranges.
    fn full(&mut self, at: usize, keys: &[K]) {
        if self.starts.len() + 1 >= MAX_OPEN {
            return;
        }
        let mut sorted = keys.to_vec();
        sorted.sort();
        let lowest = &sorted[0];
        let middle = &sorted[sorted.len() / 2];
        let start = if middle > lowest {
            Some(middle)
        } else {
            sorted.iter().find(|&key| key > lowest)
        };
        if let Some(start) = start {
            self.starts.insert(at, start.clone());
        }
    }
}

/// Sends `KEYS` keys from `make_key` through an `OpenBuckets`, most as
/// puts and some as deletes, and checks every step against the model.
/// Returns the number of open buckets at the end.
fn send_and_check<K: Key>(seed: u64, mut make_key: impl FnMut(&mut Numbers) -> K) -> usize {
    let mut numbers = Numbers(seed);
    let mut open = OpenBuckets::<K>::new(MAX_OPEN, CAPACITY);
    let mut model = Model { starts: Vec::new() };
    assert_eq!(open.count(), 1);

    // The key that was sent with each sequence number, whether it was a
    // delete, and in how many buckets the entry was found.
    let mut sent: Vec<(K, bool, u32)> = Vec::with_capacity(KEYS);
    // Checks that `bucket` holds only what was sent, and counts it.
    let found = |sent: &mut Vec<(K, bool, u32)>, bucket: &Bucket<K>| {
        for entry in bucket.entries() {
            let (key, is_delete, times) = &mut sent[entry.sequence() as usize - 1];
            assert!(entry.key() == key, "the entry has the key that was sent");
            assert_eq!(entry.is_delete(), *is_delete);
            if !*is_delete {
                assert_eq!(entry.value(), Some(&entry.sequence().to_le_bytes()[..]));
            }
            *times += 1;
        }
    };

    let mut handed_out = 0;
    let mut splits = 0;
    for sequence in 1..=KEYS as u64 {
        let key = make_key(&mut numbers);
        let is_delete = numbers.below(10) == 0;
        sent.push((key.clone(), is_delete, 0));

        let at = model.owner(&key);
        assert_eq!(open.owner(&key), at);
        assert!(model.owns(at, &key));
        let full = if is_delete {
            open.delete(key, sequence)
        } else {
            open.put(key, sequence, &sequence.to_le_bytes())
        }
        .expect("no open bucket is left full");

        if let Some(full) = full {
            // The bucket holds only keys of the range it owned when it
            // was handed out, which is the range before the split.
            assert_eq!(full.len(), CAPACITY);
            let keys: Vec<K> = full.entries().iter().map(|e| e.key().clone()).collect();
            assert!(keys.iter().all(|key| model.owns(at, key)));
            found(&mut sent, &full);
            handed_out += 1;

            let before = model.starts.len();
            model.full(at, &keys);
            splits += model.starts.len() - before;
        }

        assert!(open.count() <= MAX_OPEN);
        assert_eq!(open.count(), model.starts.len() + 1);
        assert!(open.starts() == model.starts, "the starts are the model's");
        assert!(open.buckets().iter().all(|bucket| !bucket.is_full()));
    }
    assert!(model.starts.windows(2).all(|pair| pair[0] < pair[1]));
    assert_eq!(splits, open.count() - 1);

    // The buckets that are still open hold only keys of their ranges.
    let mut still_open = 0;
    for (at, bucket) in open.buckets().iter().enumerate() {
        assert!(bucket.entries().iter().all(|e| model.owns(at, e.key())));
        still_open += bucket.len();
    }
    assert_eq!(handed_out * CAPACITY + still_open, KEYS);

    // A save point takes them, and then every key that was sent has been
    // handed out exactly once.
    let taken = open.take_all();
    assert_eq!(taken.iter().map(Bucket::len).sum::<usize>(), still_open);
    for bucket in &taken {
        found(&mut sent, bucket);
    }
    assert!(sent.iter().all(|(_, _, times)| *times == 1));
    assert!(open.buckets().iter().all(|bucket| bucket.is_empty()));
    assert!(open.starts() == model.starts);

    // Made again from the starts, with a lower highest number: every key
    // has the owner it had.
    let again = OpenBuckets::from_starts(open.starts().to_vec(), 2, CAPACITY).expect("starts");
    assert_eq!(again.count(), open.count());
    for (key, _, _) in sent.iter().step_by(97) {
        assert_eq!(again.owner(key), model.owner(key));
    }
    open.count()
}

#[test]
fn text_keys_go_to_their_owners_and_full_buckets_hold_keys_of_their_range() {
    // Texts of 0 to 7 characters: letters, a space, and characters that
    // take two, three and four bytes in UTF-8. One key in eight is one of
    // a few short texts, so that many keys are equal and some buckets
    // hold one key only.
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
    const OFTEN: [&str; 4] = ["", "a", "zz", "\u{1f600}"];
    let make_key = |numbers: &mut Numbers| {
        if numbers.below(8) == 0 {
            return OFTEN[numbers.below(OFTEN.len() as u64) as usize].to_string();
        }
        let length = numbers.below(8);
        (0..length)
            .map(|_| CHARACTERS[numbers.below(CHARACTERS.len() as u64) as usize])
            .collect::<String>()
    };
    let open_buckets = send_and_check(0x0112_7E87, make_key);
    assert_eq!(open_buckets, MAX_OPEN, "the highest number is reached");
}

#[test]
fn float_keys_go_to_their_owners_and_full_buckets_hold_keys_of_their_range() {
    let float = |number: f64| FloatKey::new(number).expect("a number");
    // Numbers of every size and both signs, from the bits of a `u64`, with
    // whole numbers, both zeros and both infinities among them, many of
    // them several times.
    let make_key = |numbers: &mut Numbers| match numbers.below(16) {
        0 => float(numbers.below(200) as f64 - 100.0),
        1 => float(0.0),
        2 => float(-0.0),
        3 => float(f64::INFINITY),
        4 => float(f64::NEG_INFINITY),
        _ => loop {
            if let Some(key) = FloatKey::new(f64::from_bits(numbers.next())) {
                break key;
            }
        },
    };
    let open_buckets = send_and_check(0x0112_F10A, make_key);
    assert_eq!(open_buckets, MAX_OPEN, "the highest number is reached");
}
