//! The check that a store agrees with a plain map, made before the store
//! is timed.
//!
//! A store runs a fixed workload, worked out from the seed, and every
//! answer is compared with the answer of a `BTreeMap` that got the same
//! puts. Numbers of a store that returns wrong or missing data would say
//! nothing, so such a store is not timed.

use std::collections::{BTreeMap, HashSet};
use std::path::Path;

use pli_bench::Pattern;

use crate::rng::Rng;
use crate::store::KvStore;

/// How many scans of a key range the check makes, next to the scan of
/// every key. Every fourth is of a range with no key in it.
const SCANS: usize = 16;

/// The highest number of keys the range of a scan covers.
const WIDEST_SCAN: u64 = 50;

/// A value of the check has one byte and up to this many more.
const LONGEST_VALUE_TAIL: u64 = 31;

/// How many bytes of a value are shown before it is shortened.
const SHOWN_BYTES: usize = 16;

/// How many entries of a scan are shown, from the first that differs.
const SHOWN_ENTRIES: usize = 3;

/// The first answer of a store that is not the answer of the plain map.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Difference {
    /// The name of the store.
    pub(crate) store: String,
    /// The operation: `get` or `scan`, with `after the reopen` when the
    /// store was closed and opened again before it.
    pub(crate) operation: String,
    /// What was asked for: `the key K` or `the range L to H`.
    pub(crate) subject: String,
    /// The answer of the plain map, shortened when it is long.
    pub(crate) expected: String,
    /// The answer of the store, shortened when it is long.
    pub(crate) answer: String,
}

impl Difference {
    /// The difference as text of three lines: which store, which operation
    /// and which key or range, and then both answers.
    pub(crate) fn message(&self) -> String {
        let (map, store) = ("the plain map:", format!("{}:", self.store));
        let width = map.len().max(store.len());
        format!(
            "the store {} differs from the plain map: {} of {}\n  \
             {map:<width$} {}\n  {store:<width$} {}\n",
            self.store, self.operation, self.subject, self.expected, self.answer
        )
    }
}

/// The workload of the check. The same seed and the same number of keys
/// give the same check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Check {
    /// The puts in their order: every key once, and then some of the keys
    /// again, each with another value.
    pub(crate) puts: Vec<(u64, Vec<u8>)>,
    /// The keys that are looked up: those that were put, each followed by
    /// a key that was not.
    pub(crate) lookups: Vec<u64>,
    /// The ranges that are scanned, both ends included: first every key,
    /// then ranges with some keys and ranges with none.
    pub(crate) scans: Vec<(u64, u64)>,
}

impl Check {
    /// The check with `keys` keys for `seed`. The keys are those of the
    /// random pattern of `pli_bench::keys`.
    pub(crate) fn new(seed: u64, keys: usize) -> Check {
        let keys = pli_bench::keys(Pattern::Random, keys, seed);
        let mut sorted = keys.clone();
        sorted.sort_unstable();
        // Random numbers of the check alone.
        let mut rng = Rng::new(seed ^ 0xC4EC_C4EC_C4EC_C4EC);

        // A value starts with the number of its round, so the second value
        // of a key is never its first.
        let mut value = |round: u8| {
            let mut value = vec![round];
            for _ in 0..rng.below(LONGEST_VALUE_TAIL + 1) {
                value.push(rng.next() as u8);
            }
            value
        };
        let mut puts: Vec<(u64, Vec<u8>)> = keys.iter().map(|&key| (key, value(0))).collect();
        // Every third key is put again, the last of them first.
        let again: Vec<u64> = keys.iter().copied().step_by(3).rev().collect();
        puts.extend(again.into_iter().map(|key| (key, value(1))));

        let put: HashSet<u64> = keys.iter().copied().collect();
        // A key that was not put is looked for where the keys are: from 0
        // to just above the highest key.
        let miss_bound = sorted
            .last()
            .map_or(1, |&highest| highest.saturating_add(2));
        let mut lookups = Vec::new();
        for &key in &keys {
            lookups.push(key);
            lookups.push(loop {
                let key = rng.below(miss_bound);
                if !put.contains(&key) {
                    break key;
                }
            });
        }

        // With no key, the scan of every key is the scan of an empty range.
        let mut scans = vec![(0, u64::MAX)];
        if let Some(&highest) = sorted.last() {
            let count = sorted.len() as u64;
            for scan in 0..SCANS {
                let first = rng.below(count) as usize;
                if scan % 4 == 3 {
                    // An empty range: between two keys next to each other,
                    // or above the highest key.
                    let low = sorted[first].saturating_add(1);
                    match sorted.get(first + 1) {
                        Some(&next) if next > low => scans.push((low, next - 1)),
                        _ => scans.push((highest.saturating_add(1), u64::MAX)),
                    }
                } else {
                    let width = 1 + rng.below(count.min(WIDEST_SCAN)) as usize;
                    let last = (first + width - 1).min(sorted.len() - 1);
                    scans.push((sorted[first], sorted[last]));
                }
            }
        }

        Check {
            puts,
            lookups,
            scans,
        }
    }

    /// Runs the check against `store`, which is closed, on `folder`: open,
    /// the puts, the lookups, the scans, close, open again, and the
    /// lookups and the scans once more. Every answer is compared with the
    /// answer of a `BTreeMap` that got the same puts.
    ///
    /// Returns the first answer that differs, at which the check stops, or
    /// `None` when the store agreed in everything. An error of the store is
    /// an error here.
    pub(crate) fn run(
        &self,
        store: &mut dyn KvStore,
        folder: &Path,
    ) -> Result<Option<Difference>, String> {
        let mut map = BTreeMap::new();
        store.open(folder)?;
        for (key, value) in &self.puts {
            store.put(*key, value)?;
            map.insert(*key, value.clone());
        }
        if let Some(difference) = self.compare(store, &map, "")? {
            // The store is left out anyway: an error of its close would
            // only hide the difference.
            let _ = store.close();
            return Ok(Some(difference));
        }
        store.close()?;
        store.open(folder)?;
        let difference = self.compare(store, &map, " after the reopen")?;
        if difference.is_some() {
            let _ = store.close();
        } else {
            store.close()?;
        }
        Ok(difference)
    }

    /// The lookups and the scans against the open `store`, each answer
    /// compared with that of `map`. Stops at the first that differs.
    fn compare(
        &self,
        store: &mut dyn KvStore,
        map: &BTreeMap<u64, Vec<u8>>,
        phase: &str,
    ) -> Result<Option<Difference>, String> {
        for &key in &self.lookups {
            let answer = store.get(key)?;
            let expected = map.get(&key);
            if answer.as_ref() != expected {
                return Ok(Some(Difference {
                    store: store.name().to_string(),
                    operation: format!("get{phase}"),
                    subject: format!("the key {key}"),
                    expected: shown_answer(expected.map(Vec::as_slice)),
                    answer: shown_answer(answer.as_deref()),
                }));
            }
        }
        for &(low, high) in &self.scans {
            let answer = store.scan(low, high)?;
            let expected: Vec<(u64, Vec<u8>)> = if low > high {
                Vec::new()
            } else {
                map.range(low..=high)
                    .map(|(&key, value)| (key, value.clone()))
                    .collect()
            };
            if answer != expected {
                // The first place where the two lists differ: both are
                // shown from there.
                let place = answer
                    .iter()
                    .zip(&expected)
                    .position(|(one, other)| one != other)
                    .unwrap_or(answer.len().min(expected.len()));
                return Ok(Some(Difference {
                    store: store.name().to_string(),
                    operation: format!("scan{phase}"),
                    subject: format!("the range {low} to {high}"),
                    expected: shown_entries(&expected, place),
                    answer: shown_entries(&answer, place),
                }));
            }
        }
        Ok(None)
    }
}

/// A value as text: its size and its bytes in hexadecimal, the first ones
/// only when it is long.
fn shown_value(value: &[u8]) -> String {
    let bytes: String = value
        .iter()
        .take(SHOWN_BYTES)
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let more = if value.len() > SHOWN_BYTES { "..." } else { "" };
    format!("{} bytes {bytes}{more}", value.len())
}

/// The answer of a lookup as text.
fn shown_answer(answer: Option<&[u8]>) -> String {
    match answer {
        Some(value) => format!("a value of {}", shown_value(value)),
        None => "nothing".to_string(),
    }
}

/// The answer of a scan as text: how many entries, and the first few from
/// `place`, which is where it differs from the other answer.
fn shown_entries(entries: &[(u64, Vec<u8>)], place: usize) -> String {
    let count = entries.len();
    if place >= count {
        return format!("{count} entries, no entry {}", place + 1);
    }
    let shown: Vec<String> = entries[place..]
        .iter()
        .take(SHOWN_ENTRIES)
        .map(|(key, value)| format!("key {key} with {}", shown_value(value)))
        .collect();
    let more = if count - place > SHOWN_ENTRIES {
        "; ..."
    } else {
        ""
    };
    format!(
        "{count} entries, from entry {}: {}{more}",
        place + 1,
        shown.join("; ")
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::faulty::FaultyStore;
    use crate::memory::MemoryStore;
    use crate::pli::PliStore;
    use crate::redb::RedbStore;

    const KEYS: usize = 200;
    const SEED: u64 = 5;

    fn nowhere() -> &'static Path {
        Path::new("no-such-folder")
    }

    /// What the plain map holds after the puts of `check`.
    fn map_of(check: &Check) -> BTreeMap<u64, Vec<u8>> {
        check.puts.iter().cloned().collect()
    }

    #[test]
    fn the_same_seed_gives_the_same_check_and_another_seed_another() {
        assert_eq!(Check::new(SEED, KEYS), Check::new(SEED, KEYS));
        let (one, other) = (Check::new(SEED, KEYS), Check::new(SEED + 1, KEYS));
        assert_ne!(one.puts, other.puts);
        assert_ne!(one.lookups, other.lookups);
        assert_ne!(one.scans, other.scans);
    }

    #[test]
    fn the_puts_are_every_key_and_then_some_keys_again_with_other_values() {
        let check = Check::new(SEED, KEYS);
        let (first, again) = check.puts.split_at(KEYS);
        let keys: Vec<u64> = first.iter().map(|(key, _)| *key).collect();
        assert_eq!(keys, pli_bench::keys(Pattern::Random, KEYS, SEED));
        // A third of the keys, and not all of them.
        assert_eq!(again.len(), KEYS.div_ceil(3));
        let first: BTreeMap<u64, Vec<u8>> = first.iter().cloned().collect();
        for (key, value) in again {
            let before = first.get(key).expect("a key that was put before");
            assert_ne!(before, value, "{key}");
        }
        // The values are not all of one size, and none is long.
        let sizes: HashSet<usize> = check.puts.iter().map(|(_, value)| value.len()).collect();
        assert!(sizes.len() > 10, "{sizes:?}");
        assert!(sizes.iter().all(|&size| (1..=32).contains(&size)));
    }

    #[test]
    fn the_lookups_are_of_every_key_that_is_there_and_of_as_many_that_are_not() {
        let check = Check::new(SEED, KEYS);
        let map = map_of(&check);
        assert_eq!(check.lookups.len(), 2 * KEYS);
        let there: HashSet<u64> = check
            .lookups
            .iter()
            .copied()
            .filter(|key| map.contains_key(key))
            .collect();
        assert_eq!(there.len(), KEYS);
        let not_there = check
            .lookups
            .iter()
            .filter(|key| !map.contains_key(key))
            .count();
        assert_eq!(not_there, KEYS);
    }

    #[test]
    fn the_scans_are_of_every_key_of_ranges_with_keys_and_of_empty_ranges() {
        let check = Check::new(SEED, KEYS);
        let map = map_of(&check);
        assert_eq!(check.scans.len(), 1 + SCANS);
        assert_eq!(check.scans[0], (0, u64::MAX));
        let sizes: Vec<usize> = check.scans[1..]
            .iter()
            .map(|&(low, high)| {
                assert!(low <= high);
                map.range(low..=high).count()
            })
            .collect();
        assert_eq!(sizes.iter().filter(|&&size| size == 0).count(), SCANS / 4);
        assert!(sizes.iter().all(|&size| size <= WIDEST_SCAN as usize));
        // Not the same number of keys every time.
        let different: HashSet<usize> = sizes.into_iter().collect();
        assert!(different.len() > 4, "{different:?}");
    }

    #[test]
    fn a_check_with_one_key_and_with_no_key() {
        let one = Check::new(SEED, 1);
        // The one key is put, and put again.
        assert_eq!(one.puts.len(), 2);
        assert_eq!(one.lookups.len(), 2);
        assert_eq!(one.scans.len(), 1 + SCANS);
        assert_eq!(one.run(&mut MemoryStore::new(), nowhere()), Ok(None));

        let none = Check::new(SEED, 0);
        assert!(none.puts.is_empty());
        assert!(none.lookups.is_empty());
        assert_eq!(none.scans, [(0, u64::MAX)]);
        assert_eq!(none.run(&mut MemoryStore::new(), nowhere()), Ok(None));
    }

    #[test]
    fn a_correct_store_agrees_and_is_left_closed_with_the_data_of_the_check() {
        let check = Check::new(SEED, KEYS);
        let mut memory = MemoryStore::new();
        assert_eq!(check.run(&mut memory, nowhere()), Ok(None));
        memory.open(nowhere()).expect("the check closed the store");
        let entries: Vec<(u64, Vec<u8>)> = map_of(&check).into_iter().collect();
        assert_eq!(memory.scan(0, u64::MAX), Ok(entries));

        // This project's store, with buckets so small that bucket files
        // are written and keys that are put again are in several.
        let folder = tempfile::tempdir().expect("a temporary folder");
        let mut pli = PliStore::new(16, 4);
        assert_eq!(check.run(&mut pli, folder.path()), Ok(None));
        assert!(folder.path().join("bucket-000001").is_file());
        pli.open(folder.path()).expect("the check closed the store");
        pli.close().expect("close");

        // redb, in a folder of its own.
        let folder = tempfile::tempdir().expect("a temporary folder");
        let mut redb = RedbStore::new();
        assert_eq!(check.run(&mut redb, folder.path()), Ok(None));
        redb.open(folder.path())
            .expect("the check closed the store");
        let entries: Vec<(u64, Vec<u8>)> = map_of(&check).into_iter().collect();
        assert_eq!(redb.scan(0, u64::MAX), Ok(entries));
        redb.close().expect("close");
    }

    #[cfg(feature = "rocksdb")]
    #[test]
    fn rocksdb_agrees_and_is_left_closed_with_the_data_of_the_check() {
        let check = Check::new(SEED, KEYS);
        let folder = tempfile::tempdir().expect("a temporary folder");
        let mut rocksdb = crate::rocksdb::RocksdbStore::new();
        assert_eq!(check.run(&mut rocksdb, folder.path()), Ok(None));
        rocksdb
            .open(folder.path())
            .expect("the check closed the store");
        let entries: Vec<(u64, Vec<u8>)> = map_of(&check).into_iter().collect();
        assert_eq!(rocksdb.scan(0, u64::MAX), Ok(entries));
        rocksdb.close().expect("close");
    }

    /// How a store of the tests is wrong.
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Fault {
        /// The first key that was put is not kept.
        MissingKey,
        /// A key that was never put is there.
        ExtraKey,
        /// A scan returns its entries from the highest key down.
        WrongOrder,
        /// The store is empty when it is opened again.
        LostAtReopen,
    }

    /// The plain map with one fault.
    struct Wrong {
        fault: Fault,
        map: BTreeMap<u64, Vec<u8>>,
        first_key: Option<u64>,
        opened: u32,
    }

    impl Wrong {
        fn new(fault: Fault) -> Wrong {
            Wrong {
                fault,
                map: BTreeMap::new(),
                first_key: None,
                opened: 0,
            }
        }
    }

    /// A key no check puts: the keys of the check are below 2^40.
    const EXTRA_KEY: u64 = 1 << 50;

    impl KvStore for Wrong {
        fn name(&self) -> &'static str {
            "wrong"
        }
        fn settings(&self) -> String {
            String::new()
        }
        fn open(&mut self, _: &Path) -> Result<(), String> {
            self.opened += 1;
            if self.fault == Fault::LostAtReopen && self.opened > 1 {
                self.map.clear();
            }
            if self.fault == Fault::ExtraKey {
                self.map.insert(EXTRA_KEY, b"extra".to_vec());
            }
            Ok(())
        }
        fn put(&mut self, key: u64, value: &[u8]) -> Result<(), String> {
            let first = *self.first_key.get_or_insert(key);
            if self.fault == Fault::MissingKey && key == first {
                return Ok(());
            }
            self.map.insert(key, value.to_vec());
            Ok(())
        }
        fn get(&mut self, key: u64) -> Result<Option<Vec<u8>>, String> {
            Ok(self.map.get(&key).cloned())
        }
        fn scan(&mut self, low: u64, high: u64) -> Result<Vec<(u64, Vec<u8>)>, String> {
            let mut entries: Vec<(u64, Vec<u8>)> = self
                .map
                .range(low..=high)
                .map(|(&key, value)| (key, value.clone()))
                .collect();
            if self.fault == Fault::WrongOrder {
                entries.reverse();
            }
            Ok(entries)
        }
        fn close(&mut self) -> Result<(), String> {
            Ok(())
        }
    }

    fn difference_of(store: &mut dyn KvStore) -> (Check, Difference) {
        let check = Check::new(SEED, KEYS);
        let difference = check
            .run(store, nowhere())
            .expect("no error of the store")
            .expect("a difference");
        (check, difference)
    }

    #[test]
    fn a_wrong_value_is_found_at_the_lookup_of_its_key() {
        let (check, difference) = difference_of(&mut FaultyStore::new());
        let key = check.puts[0].0;
        assert_eq!(difference.store, "faulty");
        assert_eq!(difference.operation, "get");
        assert_eq!(difference.subject, format!("the key {key}"));
        assert!(difference.expected.starts_with("a value of "));
        assert!(difference.answer.starts_with("a value of "));
        assert_ne!(difference.expected, difference.answer);
    }

    #[test]
    fn a_missing_key_is_found_at_the_lookup_of_that_key() {
        let (check, difference) = difference_of(&mut Wrong::new(Fault::MissingKey));
        let key = check.puts[0].0;
        assert_eq!(difference.store, "wrong");
        assert_eq!(difference.operation, "get");
        assert_eq!(difference.subject, format!("the key {key}"));
        assert!(difference.expected.starts_with("a value of "));
        assert_eq!(difference.answer, "nothing");
    }

    #[test]
    fn a_key_that_should_not_be_there_is_found_at_the_scan_of_every_key() {
        let (_, difference) = difference_of(&mut Wrong::new(Fault::ExtraKey));
        assert_eq!(difference.operation, "scan");
        assert_eq!(difference.subject, format!("the range 0 to {}", u64::MAX));
        // The key is above every other, so the plain map has no entry at
        // its place.
        assert_eq!(difference.expected, "200 entries, no entry 201");
        assert_eq!(
            difference.answer,
            format!("201 entries, from entry 201: key {EXTRA_KEY} with 5 bytes 6578747261")
        );
    }

    #[test]
    fn a_scan_in_the_wrong_order_is_found_at_its_first_entry() {
        let (check, difference) = difference_of(&mut Wrong::new(Fault::WrongOrder));
        let map = map_of(&check);
        let (lowest, highest) = (
            map.keys().next().expect("a key"),
            map.keys().next_back().expect("a key"),
        );
        assert_eq!(difference.operation, "scan");
        assert_eq!(difference.subject, format!("the range 0 to {}", u64::MAX));
        // Both answers have every entry; they are shown from the first.
        let start = format!("200 entries, from entry 1: key {lowest} with ");
        assert!(difference.expected.starts_with(&start), "{difference:?}");
        let start = format!("200 entries, from entry 1: key {highest} with ");
        assert!(difference.answer.starts_with(&start), "{difference:?}");
        // Shortened: three entries of the 200.
        assert_eq!(difference.answer.matches("key ").count(), 3);
        assert!(difference.answer.ends_with("; ..."), "{difference:?}");
    }

    #[test]
    fn data_that_is_lost_at_the_reopen_is_found_after_the_reopen() {
        let (check, difference) = difference_of(&mut Wrong::new(Fault::LostAtReopen));
        let key = check.lookups[0];
        assert_eq!(difference.operation, "get after the reopen");
        assert_eq!(difference.subject, format!("the key {key}"));
        assert!(difference.expected.starts_with("a value of "));
        assert_eq!(difference.answer, "nothing");
    }

    #[test]
    fn the_check_stops_at_the_first_answer_that_differs() {
        /// Counts the lookups and the scans of the store inside.
        struct Counting(FaultyStore, u32, u32);
        impl KvStore for Counting {
            fn name(&self) -> &'static str {
                self.0.name()
            }
            fn settings(&self) -> String {
                self.0.settings()
            }
            fn open(&mut self, folder: &Path) -> Result<(), String> {
                self.0.open(folder)
            }
            fn put(&mut self, key: u64, value: &[u8]) -> Result<(), String> {
                self.0.put(key, value)
            }
            fn get(&mut self, key: u64) -> Result<Option<Vec<u8>>, String> {
                self.1 += 1;
                self.0.get(key)
            }
            fn scan(&mut self, low: u64, high: u64) -> Result<Vec<(u64, Vec<u8>)>, String> {
                self.2 += 1;
                self.0.scan(low, high)
            }
            fn close(&mut self) -> Result<(), String> {
                self.0.close()
            }
        }
        let mut store = Counting(FaultyStore::new(), 0, 0);
        difference_of(&mut store);
        // The wrong key is the first that is looked up.
        assert_eq!((store.1, store.2), (1, 0));
        // The store was closed.
        store.open(nowhere()).expect("open again");
    }

    #[test]
    fn a_long_answer_is_shortened() {
        assert_eq!(shown_answer(None), "nothing");
        assert_eq!(shown_answer(Some(&[])), "a value of 0 bytes ");
        assert_eq!(shown_answer(Some(&[0, 0xAB])), "a value of 2 bytes 00ab");
        let long: Vec<u8> = (0..40).collect();
        assert_eq!(
            shown_answer(Some(&long[..16])),
            "a value of 16 bytes 000102030405060708090a0b0c0d0e0f"
        );
        assert_eq!(
            shown_answer(Some(&long)),
            "a value of 40 bytes 000102030405060708090a0b0c0d0e0f..."
        );

        let entries: Vec<(u64, Vec<u8>)> = (1..=9).map(|key| (key, vec![key as u8])).collect();
        assert_eq!(shown_entries(&[], 0), "0 entries, no entry 1");
        assert_eq!(
            shown_entries(&entries, 6),
            "9 entries, from entry 7: key 7 with 1 bytes 07; key 8 with 1 bytes 08; \
             key 9 with 1 bytes 09"
        );
        assert_eq!(
            shown_entries(&entries, 5),
            "9 entries, from entry 6: key 6 with 1 bytes 06; key 7 with 1 bytes 07; \
             key 8 with 1 bytes 08; ..."
        );
    }

    #[test]
    fn the_message_names_the_store_the_operation_and_the_key_and_has_both_answers() {
        let difference = Difference {
            store: "faulty".to_string(),
            operation: "get after the reopen".to_string(),
            subject: "the key 17".to_string(),
            expected: "a value of 2 bytes 00ab".to_string(),
            answer: "nothing".to_string(),
        };
        assert_eq!(
            difference.message(),
            "the store faulty differs from the plain map: get after the reopen of the key 17\n  \
             the plain map: a value of 2 bytes 00ab\n  \
             faulty:        nothing\n"
        );
    }

    #[test]
    fn an_error_of_the_store_is_an_error_of_the_check() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        // A bucket capacity the store refuses.
        let error = Check::new(SEED, KEYS)
            .run(&mut PliStore::new(0, 4), folder.path())
            .expect_err("no capacity");
        assert!(error.contains("bucket capacity"), "{error}");
    }
}
