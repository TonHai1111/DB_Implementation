//! The workload: the keys, the values, the lookups and the scans of a run,
//! and one run of them against one store.
//!
//! Everything follows from the configuration alone, so every store gets
//! the same work, and the exact counts of a run are the same on every
//! machine.

use std::collections::HashSet;
use std::path::Path;
use std::time::{Duration, Instant};

use crate::args::Config;
use crate::rng::Rng;
use crate::spread::Spread;
use crate::store::KvStore;
use crate::system::{self, Meter};
use crate::table::Measured;

/// The scans of one width.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Scans {
    /// The width in keys, as it was asked for.
    pub(crate) width: usize,
    /// The key ranges, both ends included. Each covers `width` of the keys
    /// that are put, or all of them when there are fewer.
    pub(crate) ranges: Vec<(u64, u64)>,
}

/// What a run does with every store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Workload {
    seed: u64,
    value_size: usize,
    /// The keys in the order they are put: those of `pli_bench::keys`. No
    /// key is there twice.
    pub(crate) keys: Vec<u64>,
    /// The keys that are looked up, in their order. Every second one was
    /// put, chosen at random; the others were certainly not put.
    pub(crate) lookups: Vec<u64>,
    /// The scans, one list for each width, in the order of the widths.
    pub(crate) scans: Vec<Scans>,
}

impl Workload {
    /// The workload of `config`. The same configuration gives the same
    /// workload.
    pub(crate) fn new(config: &Config) -> Workload {
        let keys = pli_bench::keys(config.pattern, config.keys, config.seed);
        let mut sorted = keys.clone();
        sorted.sort_unstable();
        // The lookups and the scans get random numbers of their own, so
        // they do not follow the order the keys were put in.
        let mut rng = Rng::new(!config.seed);

        let put: HashSet<u64> = keys.iter().copied().collect();
        // A key that was not put is looked for where the keys are: from 0
        // to just above the highest key.
        let miss_bound = sorted
            .last()
            .map_or(1, |&highest| highest.saturating_add(2));
        let lookups = (0..config.lookups)
            .map(|lookup| {
                if lookup % 2 == 1 && !keys.is_empty() {
                    keys[rng.below(keys.len() as u64) as usize]
                } else {
                    loop {
                        let key = rng.below(miss_bound);
                        if !put.contains(&key) {
                            break key;
                        }
                    }
                }
            })
            .collect();

        let scans = config
            .scan_widths
            .iter()
            .map(|&asked| {
                let width = asked.min(sorted.len());
                let count = if width == 0 { 0 } else { config.scans };
                let ranges = (0..count)
                    .map(|_| {
                        let first = rng.below((sorted.len() - width + 1) as u64) as usize;
                        (sorted[first], sorted[first + width - 1])
                    })
                    .collect();
                Scans {
                    width: asked,
                    ranges,
                }
            })
            .collect();

        Workload {
            seed: config.seed,
            value_size: config.value_size,
            keys,
            lookups,
            scans,
        }
    }

    /// Writes the value of `key` into `value`: bytes worked out from the
    /// key and the seed, as many as `value` holds.
    fn fill_value(&self, key: u64, value: &mut [u8]) {
        let mut rng = Rng::new(Rng::new(self.seed).next() ^ key);
        for chunk in value.chunks_mut(8) {
            let bytes = rng.next().to_le_bytes();
            chunk.copy_from_slice(&bytes[..chunk.len()]);
        }
    }

    /// The value of `key`: `value_size` bytes worked out from the key and
    /// the seed.
    #[cfg(test)]
    pub(crate) fn value(&self, key: u64) -> Vec<u8> {
        let mut value = vec![0; self.value_size];
        self.fill_value(key, &mut value);
        value
    }

    /// Runs the workload against `store`, which is closed, on `folder`:
    /// open, put every key with its value, close, open again, the lookups,
    /// the scans, close.
    ///
    /// The time of the puts has the time of the close in it, which is when
    /// a store may write what it still holds in memory. It also has the
    /// time to work the values out, and the time of the lookups has the
    /// time to check each answer; both are the same for every store.
    ///
    /// Every lookup and every scan is timed on its own as well: the call
    /// of the store and nothing else. The times of the lookups that found
    /// their key, of those that found nothing and of the scans of each
    /// width are each reported as a spread, by the rule of `crate::spread`.
    ///
    /// A lookup that returns a value other than the one worked out from its
    /// key is an error: no numbers are reported for a store that answers
    /// wrongly.
    ///
    /// What the run cost is measured too. The bytes on disk are the sizes
    /// of the files in `folder` after the last close. The bytes written are
    /// those `meter` counts from the first put to the end of the close
    /// after the puts, and the most memory is what `meter` gives at the
    /// end. Both are for the whole process, so they are those of the store
    /// only when the process runs nothing else.
    pub(crate) fn run(
        &self,
        store: &mut dyn KvStore,
        folder: &Path,
        meter: Meter,
    ) -> Result<Measured, String> {
        let name = store.name();
        let mut value = vec![0; self.value_size];

        store.open(folder)?;
        let written_before = (meter.bytes_written)();
        let started = Instant::now();
        for &key in &self.keys {
            self.fill_value(key, &mut value);
            store.put(key, &value)?;
        }
        store.close()?;
        let put_time = started.elapsed();
        let bytes_written = match (written_before, (meter.bytes_written)()) {
            (Some(before), Some(after)) => after.checked_sub(before),
            _ => None,
        };

        store.open(folder)?;
        let (mut found, mut not_found) = (0, 0);
        // The time of every lookup on its own: of the call of the store
        // only, without the check of the answer.
        let (mut found_times, mut not_found_times) = (Vec::new(), Vec::new());
        let started = Instant::now();
        for &key in &self.lookups {
            let asked = Instant::now();
            let answer = store.get(key)?;
            let time = asked.elapsed();
            match answer {
                Some(answer) => {
                    self.fill_value(key, &mut value);
                    if answer != value {
                        return Err(format!(
                            "the store {name} returned a wrong value for the key {key}"
                        ));
                    }
                    found += 1;
                    found_times.push(time);
                }
                None => {
                    not_found += 1;
                    not_found_times.push(time);
                }
            }
        }
        let lookup_time = started.elapsed();

        let mut scan_entries = Vec::new();
        let mut average_scan_times = Vec::new();
        let mut scan_times = Vec::new();
        for scans in &self.scans {
            let mut entries = 0;
            // The time of every scan on its own.
            let mut times = Vec::with_capacity(scans.ranges.len());
            let started = Instant::now();
            for &(low, high) in &scans.ranges {
                let asked = Instant::now();
                let answer = store.scan(low, high)?;
                times.push(asked.elapsed());
                entries += answer.len() as u64;
            }
            let scan_time = started.elapsed();
            scan_entries.push(entries);
            average_scan_times.push(if scans.ranges.is_empty() {
                Duration::ZERO
            } else {
                scan_time.div_f64(scans.ranges.len() as f64)
            });
            scan_times.push(Spread::of(times));
        }
        store.close()?;

        Ok(Measured {
            store: name.to_string(),
            keys_put: self.keys.len() as u64,
            lookups_found: found,
            lookups_not_found: not_found,
            scan_entries,
            puts_per_second: per_second(self.keys.len(), put_time),
            lookups_per_second: per_second(self.lookups.len(), lookup_time),
            average_scan_times,
            found_times: Spread::of(found_times),
            not_found_times: Spread::of(not_found_times),
            scan_times,
            bytes_stored: self.keys.len() as u64 * (KEY_SIZE + self.value_size as u64),
            bytes_on_disk: system::bytes_on_disk(folder)?,
            bytes_written,
            most_memory: (meter.most_memory)(),
        })
    }
}

/// The bytes of a key, as they are counted in the bytes stored.
const KEY_SIZE: u64 = 8;

/// How many of `count` operations there were in a second. 0 for none.
fn per_second(count: usize, time: Duration) -> f64 {
    if count == 0 {
        return 0.0;
    }
    // A time too short to measure counts as one nanosecond.
    count as f64 / time.as_secs_f64().max(1e-9)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::MemoryStore;
    use crate::pli::PliStore;
    use crate::redb::RedbStore;
    use pli_bench::Pattern;

    fn config(pattern: Pattern) -> Config {
        Config {
            keys: 300,
            pattern,
            seed: 7,
            value_size: 20,
            lookups: 51,
            scans: 6,
            scan_widths: vec![9, 40, 1_000],
            bucket_capacity: 16,
            open_buckets: 4,
            ..Config::default()
        }
    }

    #[test]
    fn the_same_seed_gives_the_same_keys_lookups_and_scans() {
        for pattern in Pattern::ALL {
            let one = Workload::new(&config(pattern));
            let two = Workload::new(&config(pattern));
            assert_eq!(one, two, "{pattern}");
            assert_eq!(one.keys.len(), 300);
            assert_eq!(one.lookups.len(), 51);
            assert_eq!(one.scans.len(), 3);
        }
    }

    #[test]
    fn another_seed_gives_other_keys_lookups_and_scans() {
        for pattern in Pattern::ALL {
            let one = Workload::new(&config(pattern));
            let two = Workload::new(&Config {
                seed: 8,
                ..config(pattern)
            });
            assert_ne!(one.keys, two.keys, "{pattern}");
            assert_ne!(one.lookups, two.lookups, "{pattern}");
            assert_ne!(one.scans, two.scans, "{pattern}");
        }
    }

    #[test]
    fn the_keys_are_those_of_pli_bench() {
        for pattern in Pattern::ALL {
            let workload = Workload::new(&config(pattern));
            assert_eq!(workload.keys, pli_bench::keys(pattern, 300, 7), "{pattern}");
        }
    }

    #[test]
    fn half_of_the_lookups_are_for_keys_that_were_put_and_half_are_not() {
        for pattern in Pattern::ALL {
            let workload = Workload::new(&config(pattern));
            let put: HashSet<u64> = workload.keys.iter().copied().collect();
            let hits = workload
                .lookups
                .iter()
                .filter(|key| put.contains(key))
                .count();
            // 51 lookups: 25 for keys that were put, 26 for the others.
            assert_eq!(hits, 25, "{pattern}");
            // They take turns, and the keys that were put are not always
            // the same one.
            for (place, key) in workload.lookups.iter().enumerate() {
                assert_eq!(put.contains(key), place % 2 == 1, "{pattern}");
            }
            let different: HashSet<u64> = workload.lookups.iter().copied().collect();
            assert!(different.len() > 40, "{pattern}");
        }
    }

    #[test]
    fn with_no_keys_every_lookup_is_for_a_key_that_was_not_put_and_no_scan_runs() {
        let workload = Workload::new(&Config {
            keys: 0,
            ..config(Pattern::Random)
        });
        assert!(workload.keys.is_empty());
        assert_eq!(workload.lookups.len(), 51);
        assert!(workload.scans.iter().all(|scans| scans.ranges.is_empty()));
        let widths: Vec<usize> = workload.scans.iter().map(|scans| scans.width).collect();
        assert_eq!(widths, [9, 40, 1_000]);
    }

    #[test]
    fn every_scan_covers_its_width_of_the_keys_or_all_of_them() {
        for pattern in Pattern::ALL {
            let workload = Workload::new(&config(pattern));
            for (scans, covered) in workload.scans.iter().zip([9, 40, 300]) {
                assert_eq!(scans.ranges.len(), 6, "{pattern}");
                for &(low, high) in &scans.ranges {
                    let inside = workload
                        .keys
                        .iter()
                        .filter(|&&key| low <= key && key <= high)
                        .count();
                    assert_eq!(inside, covered, "{pattern}, width {}", scans.width);
                }
            }
            // Not the same range every time.
            let ranges: HashSet<(u64, u64)> = workload.scans[0].ranges.iter().copied().collect();
            assert!(ranges.len() > 1, "{pattern}");
        }
    }

    #[test]
    fn a_value_has_the_size_asked_for_and_follows_from_the_key_and_the_seed() {
        let workload = Workload::new(&config(Pattern::Sequential));
        assert_eq!(workload.value(5).len(), 20);
        assert_eq!(workload.value(5), workload.value(5));
        assert_ne!(workload.value(5), workload.value(6));
        let other_seed = Workload::new(&Config {
            seed: 8,
            ..config(Pattern::Sequential)
        });
        assert_ne!(workload.value(5), other_seed.value(5));
        // A longer value starts with the shorter one, and no size is
        // refused.
        for value_size in [0, 1, 8, 9, 100] {
            let sized = Workload::new(&Config {
                value_size,
                ..config(Pattern::Sequential)
            });
            let value = sized.value(5);
            assert_eq!(value.len(), value_size);
            let shared = value_size.min(20);
            assert_eq!(value[..shared], workload.value(5)[..shared]);
        }
    }

    #[test]
    fn a_run_gives_the_same_exact_counts_for_every_store() {
        for pattern in Pattern::ALL {
            let workload = Workload::new(&config(pattern));
            let folder = tempfile::tempdir().expect("a temporary folder");
            let pli = workload
                .run(&mut PliStore::new(16, 4), folder.path(), Meter::NOTHING)
                .expect("run");
            let memory = workload
                .run(&mut MemoryStore::new(), folder.path(), Meter::NOTHING)
                .expect("run");
            assert_eq!(pli.store, "pli");
            let redb = workload
                .run(&mut RedbStore::new(), folder.path(), Meter::NOTHING)
                .expect("run");
            assert_eq!(memory.store, "memory");
            assert_eq!(redb.store, "redb");
            for measured in [&pli, &memory, &redb] {
                assert_eq!(measured.keys_put, 300, "{pattern}");
                assert_eq!(measured.lookups_found, 25, "{pattern}");
                assert_eq!(measured.lookups_not_found, 26, "{pattern}");
                assert_eq!(measured.scan_entries, [6 * 9, 6 * 40, 6 * 300]);
                assert_eq!(measured.average_scan_times.len(), 3);
                assert!(measured.puts_per_second > 0.0);
                assert!(measured.lookups_per_second > 0.0);
            }
        }
    }

    /// The spread is of `count` times, and its three times are in order.
    /// Their values depend on the machine and are not checked.
    fn assert_spread(spread: &Spread, count: u64, what: &str) {
        assert_eq!(spread.count, count, "{what}");
        assert!(spread.median <= spread.ninety_nine, "{what}: {spread:?}");
        assert!(spread.ninety_nine <= spread.longest, "{what}: {spread:?}");
    }

    #[test]
    fn every_lookup_and_every_scan_is_timed_on_its_own() {
        for pattern in Pattern::ALL {
            let workload = Workload::new(&config(pattern));
            let folder = tempfile::tempdir().expect("a temporary folder");
            let stores: [(&str, Box<dyn KvStore>); 3] = [
                ("pli", Box::new(PliStore::new(16, 4))),
                ("memory", Box::new(MemoryStore::new())),
                ("redb", Box::new(RedbStore::new())),
            ];
            for (name, mut store) in stores {
                let of_store = folder.path().join(name);
                std::fs::create_dir(&of_store).expect("a folder");
                let measured = workload
                    .run(store.as_mut(), &of_store, Meter::NOTHING)
                    .expect("run");
                let what = format!("{pattern}, {name}");
                // As many times as lookups of each kind: 25 and 26 of 51.
                assert_spread(&measured.found_times, 25, &what);
                assert_spread(&measured.not_found_times, 26, &what);
                assert_eq!(measured.found_times.count, measured.lookups_found);
                assert_eq!(measured.not_found_times.count, measured.lookups_not_found);
                // As many times as scans of each width: 6.
                assert_eq!(measured.scan_times.len(), 3, "{what}");
                for spread in &measured.scan_times {
                    assert_spread(spread, 6, &what);
                }
            }
        }
    }

    #[test]
    fn a_run_leaves_the_store_closed_with_every_key_and_its_value() {
        let workload = Workload::new(&config(Pattern::Random));
        let folder = tempfile::tempdir().expect("a temporary folder");
        let mut store = PliStore::new(16, 4);
        workload
            .run(&mut store, folder.path(), Meter::NOTHING)
            .expect("run");
        store.open(folder.path()).expect("the run closed the store");
        let entries = store.scan(0, u64::MAX).expect("scan");
        assert_eq!(entries.len(), 300);
        for (key, value) in entries {
            assert_eq!(value, workload.value(key));
        }
        store.close().expect("close");
    }

    #[test]
    fn a_run_with_nothing_to_do_counts_nothing() {
        let workload = Workload::new(&Config {
            keys: 0,
            lookups: 0,
            scans: 0,
            ..config(Pattern::Drifting)
        });
        let measured = workload
            .run(
                &mut MemoryStore::new(),
                Path::new("no-such-folder"),
                Meter::NOTHING,
            )
            .expect("run");
        assert_eq!(measured.keys_put, 0);
        assert_eq!(measured.lookups_found, 0);
        assert_eq!(measured.lookups_not_found, 0);
        assert_eq!(measured.scan_entries, [0, 0, 0]);
        assert_eq!(measured.puts_per_second, 0.0);
        assert_eq!(measured.lookups_per_second, 0.0);
        assert_eq!(measured.average_scan_times, [Duration::ZERO; 3]);
        // Nothing was timed.
        assert_eq!(measured.found_times, Spread::NOTHING);
        assert_eq!(measured.not_found_times, Spread::NOTHING);
        assert_eq!(measured.scan_times, [Spread::NOTHING; 3]);
    }

    /// A store that answers every lookup with the same bytes.
    struct Wrong(MemoryStore);

    impl KvStore for Wrong {
        fn name(&self) -> &'static str {
            "wrong"
        }
        fn settings(&self) -> String {
            String::new()
        }
        fn open(&mut self, folder: &Path) -> Result<(), String> {
            self.0.open(folder)
        }
        fn put(&mut self, key: u64, value: &[u8]) -> Result<(), String> {
            self.0.put(key, value)
        }
        fn get(&mut self, key: u64) -> Result<Option<Vec<u8>>, String> {
            Ok(self.0.get(key)?.map(|_| b"wrong".to_vec()))
        }
        fn scan(&mut self, low: u64, high: u64) -> Result<Vec<(u64, Vec<u8>)>, String> {
            self.0.scan(low, high)
        }
        fn close(&mut self) -> Result<(), String> {
            self.0.close()
        }
    }

    #[test]
    fn an_answer_that_is_not_the_value_of_its_key_is_an_error() {
        let workload = Workload::new(&config(Pattern::Sequential));
        let error = workload
            .run(
                &mut Wrong(MemoryStore::new()),
                Path::new("no-such-folder"),
                Meter::NOTHING,
            )
            .expect_err("a wrong answer");
        assert!(error.contains("the store wrong returned a wrong value for the key"));
    }

    #[test]
    fn an_error_of_the_store_ends_the_run() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let workload = Workload::new(&config(Pattern::Sequential));
        // A bucket capacity the store refuses.
        let error = workload
            .run(&mut PliStore::new(0, 4), folder.path(), Meter::NOTHING)
            .expect_err("no capacity");
        assert!(error.contains("bucket capacity"), "{error}");
    }

    /// The sizes of the files in `folder`, each asked for its own size.
    fn sizes_of_files(folder: &Path) -> u64 {
        std::fs::read_dir(folder)
            .expect("read the folder")
            .map(|entry| entry.expect("an entry").path())
            .map(|path| std::fs::metadata(path).expect("the file").len())
            .sum()
    }

    #[test]
    fn the_bytes_on_disk_are_the_sizes_of_the_files_the_store_left() {
        let workload = Workload::new(&config(Pattern::Random));
        let folder = tempfile::tempdir().expect("a temporary folder");
        let (of_pli, of_memory, of_redb) = (
            folder.path().join("pli"),
            folder.path().join("memory"),
            folder.path().join("redb"),
        );
        for folder in [&of_pli, &of_memory, &of_redb] {
            std::fs::create_dir(folder).expect("a folder");
        }
        let pli = workload
            .run(&mut PliStore::new(16, 4), &of_pli, Meter::NOTHING)
            .expect("run");
        let memory = workload
            .run(&mut MemoryStore::new(), &of_memory, Meter::NOTHING)
            .expect("run");
        let redb = workload
            .run(&mut RedbStore::new(), &of_redb, Meter::NOTHING)
            .expect("run");
        assert_eq!(pli.bytes_on_disk, sizes_of_files(&of_pli));
        assert_eq!(redb.bytes_on_disk, sizes_of_files(&of_redb));
        // 300 keys of 8 bytes with values of 20 bytes are in the files.
        assert!(pli.bytes_on_disk >= 300 * 28, "{}", pli.bytes_on_disk);
        assert!(redb.bytes_on_disk >= 300 * 28, "{}", redb.bytes_on_disk);
        // The plain map wrote nothing.
        assert_eq!(memory.bytes_on_disk, 0);
        for measured in [&pli, &memory, &redb] {
            assert_eq!(measured.bytes_stored, 300 * 28);
        }
    }

    #[test]
    fn a_meter_that_measures_nothing_gives_no_bytes_written_and_no_memory() {
        let workload = Workload::new(&config(Pattern::Sequential));
        let folder = tempfile::tempdir().expect("a temporary folder");
        let measured = workload
            .run(&mut PliStore::new(16, 4), folder.path(), Meter::NOTHING)
            .expect("run");
        assert_eq!(measured.bytes_written, None);
        assert_eq!(measured.most_memory, None);
    }

    #[test]
    fn the_bytes_written_are_those_of_the_puts_and_the_close_after_them() {
        use std::cell::Cell;
        thread_local! {
            /// How often the meter was asked for the bytes written.
            static ASKED: Cell<u64> = const { Cell::new(0) };
        }
        // 1,000 bytes were written before the run, and 4,500 more by the
        // time it asks again. The memory is asked for once.
        let meter = Meter {
            bytes_written: || {
                let asked = ASKED.with(|asked| asked.replace(asked.get() + 1));
                Some([1_000, 5_500][asked as usize])
            },
            most_memory: || Some(77 * 1024),
        };
        let workload = Workload::new(&config(Pattern::Sequential));
        let measured = workload
            .run(&mut MemoryStore::new(), Path::new("no-such-folder"), meter)
            .expect("run");
        assert_eq!(measured.bytes_written, Some(4_500));
        assert_eq!(measured.most_memory, Some(77 * 1024));
        assert_eq!(ASKED.with(Cell::get), 2);

        // A count that cannot be read at the end is no number, not a guess.
        let meter = Meter {
            bytes_written: || match ASKED.with(|asked| asked.replace(asked.get() + 1)) {
                2 => Some(9_000),
                _ => None,
            },
            most_memory: || None,
        };
        let measured = workload
            .run(&mut MemoryStore::new(), Path::new("no-such-folder"), meter)
            .expect("run");
        assert_eq!(measured.bytes_written, None);
    }

    #[test]
    fn on_linux_the_system_counts_at_least_the_bytes_that_were_stored() {
        // The count is of the whole process, and other tests write too: it
        // can be more than the store wrote, and never less.
        let workload = Workload::new(&config(Pattern::Random));
        let folder = tempfile::tempdir().expect("a temporary folder");
        let measured = workload
            .run(&mut PliStore::new(16, 4), folder.path(), Meter::SYSTEM)
            .expect("run");
        let readable = |name: &str| std::fs::read_to_string(format!("/proc/self/{name}")).is_ok();
        if cfg!(target_os = "linux") && readable("io") && readable("status") {
            let written = measured.bytes_written.expect("measured on Linux");
            assert!(written >= measured.bytes_stored, "{written}");
            assert!(measured.most_memory.expect("measured on Linux") > 0);
        } else if !cfg!(target_os = "linux") {
            assert_eq!(measured.bytes_written, None);
            assert_eq!(measured.most_memory, None);
        }
    }
}
