//! One run of the performance program.

use std::collections::HashSet;
use std::fs;
use std::io;
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

use pli_local::{FloatKey, Interval, KeyType, Options, Store};

use crate::key_type::BenchKey;
use crate::keys::keys;
use crate::rng::Rng;
use crate::{Config, Error, Report};

/// What the name of every bucket file of the store starts with.
const BUCKET_FILE_PREFIX: &str = "bucket-";

/// Mixed into the seed for the choice of the keys that are deleted, so that
/// the choice does not follow the keys or the lookups.
const DELETES_SEED: u64 = 0xDE1E_7ED0_DE1E_7ED0;

/// Mixed into the seed for the keys of the nearest searches, so that they
/// do not follow the keys, the deletes, the lookups or the scans.
const NEAREST_SEED: u64 = 0x0EA2_E570_0EA2_E570;

/// The nearest search of a store of the key type `K`: [`Store::nearest`].
type Nearest<K> = fn(&Store<K>, &K, usize) -> Result<Vec<(K, Vec<u8>)>, pli_local::Error>;

/// Runs the workload of `config` on a new store in `folder`, and returns
/// what it counted and how long it took.
///
/// One run: open a store on the folder, put the keys, delete some of them,
/// close, reopen, run the lookups, run the scans, close. The store has the
/// bucket capacity of the configuration and the default number of open
/// buckets, and it forces every put and delete to disk when the
/// configuration says so. Its keys are of the key type of the
/// configuration: the patterns make numbers, and every number that goes to
/// the store is turned into a key by the rule of the type, which keeps the
/// order of the numbers, so the run is the same for every key type. The
/// key is made at the call of the store, inside the time that is measured:
/// it is part of what a key type costs. The value of a key is its number,
/// as eight bytes.
///
/// With one writer thread the keys are put one after the other, in the
/// order of the pattern. With more, writer `w` of `n` puts every `n`th key
/// from the `w`th on, so every key is put once and the order the keys reach
/// the store in depends on timing. The deletes follow from one thread:
/// `deletes` of the keys, each one once, chosen at random from the seed.
///
/// Every lookup looks for one of the keys of the pattern, chosen at random.
/// It finds the key, or does not find it when the key was deleted. With
/// reader threads, reader `r` of `n` runs every `n`th lookup from the `r`th
/// on, and one more thread puts keys at the same time: the keys of the
/// pattern again, each moved up above the highest of them. They are new
/// keys above every key from before, and so are their bucket files, so what
/// a lookup finds and the files it reads do not depend on timing. Without
/// reader threads the lookups run one after the other and nothing is put.
///
/// Every scan covers `scan_width` of the keys the store holds then, from a
/// key chosen at random up to the key that many places above it in key
/// order, so it returns that many entries; with fewer keys than that it
/// covers all of them. The bucket files the lookups and the scans read
/// are counted by the store, and reported as an average for one lookup and
/// for one scan. The times the log was written to and forced to disk are
/// counted by the store too.
///
/// The nearest searches follow the scans, on a store of number keys, one
/// after the other in this thread, whatever the writer and reader threads
/// were. Each asks for the `nearest_k` keys nearest to a key of its own:
/// a number chosen at random from the seed, from the lowest key that was
/// put up to the highest, which need not be a key of the store. So a
/// search returns `nearest_k` keys, or all keys when the store holds
/// fewer. The bucket files the searches read are counted by the store and
/// reported as an average for one search. A store of text keys has no
/// nearest search, and a store no key was put into is not searched.
///
/// The folder must be missing or empty. It holds the closed store when the
/// run is over. A bucket capacity of 0 is an error of the store, and a
/// configuration that [`Config::check`] refuses is an error.
pub fn run(config: &Config, folder: &Path) -> Result<Report, Error> {
    match config.key_type {
        KeyType::U64 => run_with_keys::<u64>(config, folder, Some(Store::nearest)),
        KeyType::I64 => run_with_keys::<i64>(config, folder, Some(Store::nearest)),
        KeyType::Float => run_with_keys::<FloatKey>(config, folder, Some(Store::nearest)),
        KeyType::Text => run_with_keys::<String>(config, folder, None),
    }
}

/// [`run`] on a store of the key type `K`, which is the key type of the
/// configuration. `nearest` is the nearest search of the store, or `None`
/// for a key type that has none: then no nearest search runs.
fn run_with_keys<K: BenchKey>(
    config: &Config,
    folder: &Path,
    nearest: Option<Nearest<K>>,
) -> Result<Report, Error> {
    config.check().map_err(Error::BadConfig)?;
    match fs::read_dir(folder) {
        Ok(mut entries) => {
            if entries.next().is_some() {
                return Err(Error::FolderNotEmpty);
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let options = Options {
        bucket_capacity: config.bucket_capacity,
        sync_writes: config.sync_writes,
        ..Options::default()
    };
    let keys = keys(config.pattern, config.keys, config.seed);
    let deleted = keys_to_delete(&keys, config.deletes, config.seed);
    // The keys that are put beside the lookups: above every key of before.
    let more_keys: Vec<u64> = match keys.iter().max() {
        Some(highest) if config.readers > 0 => keys.iter().map(|key| key + highest + 1).collect(),
        _ => Vec::new(),
    };

    // Put the keys, delete, and close.
    let store = Store::<K>::open_with(folder, options)?;
    let started = Instant::now();
    if config.writers == 1 {
        put_all(&store, keys.iter().copied())?;
    } else {
        thread::scope(|scope| {
            let writers: Vec<_> = (0..config.writers)
                .map(|writer| {
                    let keys = every_nth(&keys, writer, config.writers);
                    let store = &store;
                    scope.spawn(move || put_all(store, keys))
                })
                .collect();
            writers.into_iter().try_for_each(joined)
        })?;
    }
    let mut put_time = started.elapsed();
    let started = Instant::now();
    for &key in &deleted {
        store.delete(K::from_number(key))?;
    }
    let delete_time = started.elapsed();
    // The counts are those of this store: they start again at the reopen.
    let before_reopen = store.counts();
    let started = Instant::now();
    store.close()?;
    put_time += started.elapsed();

    // Reopen. The lookups and the scans get random numbers of their own, so
    // they do not follow the order the keys were put in.
    let store = Store::<K>::open_with(folder, options)?;
    let entries_recovered = store.counts().log_records_applied;
    let mut rng = Rng::new(!config.seed);

    let lookups = if keys.is_empty() { 0 } else { config.lookups };
    let looked_up: Vec<u64> = (0..lookups)
        .map(|_| keys[rng.below(keys.len() as u64) as usize])
        .collect();
    let started = Instant::now();
    let (found, lookup_time) = if config.readers == 0 {
        let found = look_up(&store, looked_up.iter().copied())?;
        (found, started.elapsed())
    } else {
        thread::scope(|scope| {
            let store = &store;
            let writer = scope.spawn(|| put_all(store, more_keys.iter().copied()));
            let readers: Vec<_> = (0..config.readers)
                .map(|reader| {
                    let keys = every_nth(&looked_up, reader, config.readers);
                    scope.spawn(move || look_up(store, keys))
                })
                .collect();
            let mut found = Found::default();
            for reader in readers {
                let of_reader = joined(reader)?;
                found.found += of_reader.found;
                found.not_found += of_reader.not_found;
            }
            // The time of the lookups: the writer can end before or after.
            let lookup_time = started.elapsed();
            joined(writer)?;
            Ok::<_, Error>((found, lookup_time))
        })?
    };
    let files_read_by_lookups = store.counts().files_read_by_get;

    // The keys the store holds now, in key order.
    let gone: HashSet<u64> = deleted.iter().copied().collect();
    let mut sorted: Vec<u64> = keys
        .iter()
        .chain(&more_keys)
        .copied()
        .filter(|key| !gone.contains(key))
        .collect();
    sorted.sort_unstable();
    let width = config.scan_width.min(sorted.len());
    let scans = if width == 0 { 0 } else { config.scans };
    let mut scan_entries = 0;
    let started = Instant::now();
    for _ in 0..scans {
        let first = rng.below((sorted.len() - width + 1) as u64) as usize;
        let range = Interval::new(
            K::from_number(sorted[first]),
            K::from_number(sorted[first + width - 1]),
        )
        .expect("the keys are sorted");
        scan_entries += store.scan(range)?.len() as u64;
    }
    let scan_time = started.elapsed();

    // The nearest searches, between the lowest and the highest key put.
    let put = || keys.iter().chain(&more_keys).copied();
    let searched = match (nearest, put().min(), put().max()) {
        (Some(_), Some(lowest), Some(highest)) => {
            nearest_keys(lowest, highest, config.nearest_searches(), config.seed)
        }
        _ => Vec::new(),
    };
    let mut nearest_keys_found = 0;
    let started = Instant::now();
    if let Some(nearest) = nearest {
        for &key in &searched {
            let found = nearest(&store, &K::from_number(key), config.nearest_k)?;
            nearest_keys_found += found.len() as u64;
        }
    }
    let nearest_time = started.elapsed();
    let after_reopen = store.counts();
    let log_bytes_before_close = store.stats()?.log_bytes;
    store.close()?;

    let mut bucket_files = 0;
    let mut bytes_on_disk = 0;
    for entry in fs::read_dir(folder)? {
        let entry = entry?;
        bytes_on_disk += entry.metadata()?.len();
        if entry
            .file_name()
            .to_string_lossy()
            .starts_with(BUCKET_FILE_PREFIX)
        {
            bucket_files += 1;
        }
    }

    Ok(Report {
        config: *config,
        keys_put: (keys.len() + more_keys.len()) as u64,
        keys_deleted: deleted.len() as u64,
        lookups_found: found.found,
        lookups_not_found: found.not_found,
        scan_entries,
        bucket_files,
        bytes_on_disk,
        files_read_per_lookup: average(files_read_by_lookups, lookups),
        files_read_per_scan: average(after_reopen.files_read_by_scan, scans),
        log_written_to: before_reopen.log_written_to + after_reopen.log_written_to,
        log_forced_to_disk: before_reopen.log_forced_to_disk + after_reopen.log_forced_to_disk,
        log_bytes_before_close,
        entries_recovered,
        nearest_keys_found,
        files_read_per_nearest: average(after_reopen.files_read_by_nearest, searched.len()),
        puts_per_second: per_second(keys.len(), put_time),
        deletes_per_second: per_second(deleted.len(), delete_time),
        lookups_per_second: per_second(lookups, lookup_time),
        average_scan_time: average_time(scan_time, scans),
        average_nearest_time: average_time(nearest_time, searched.len()),
    })
}

/// What lookups counted.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Found {
    /// The lookups that found their key, with the value put for it.
    found: u64,
    /// The lookups that found nothing under their key.
    not_found: u64,
}

/// The keys that are deleted: `count` of `keys`, each one once, chosen at
/// random from the seed, in the order they are deleted. `count` must not be
/// above the number of keys.
fn keys_to_delete(keys: &[u64], count: usize, seed: u64) -> Vec<u64> {
    let mut rng = Rng::new(seed ^ DELETES_SEED);
    let mut left = keys.to_vec();
    (0..count)
        .map(|_| left.swap_remove(rng.below(left.len() as u64) as usize))
        .collect()
}

/// The keys of the nearest searches: `count` numbers chosen at random from
/// the seed, each from `lowest` up to `highest`, both among them. The same
/// seed gives the same keys. `lowest` must not be above `highest`.
fn nearest_keys(lowest: u64, highest: u64, count: usize, seed: u64) -> Vec<u64> {
    let mut rng = Rng::new(seed ^ NEAREST_SEED);
    (0..count)
        .map(|_| match (highest - lowest).checked_add(1) {
            Some(range) => lowest + rng.below(range),
            // From the lowest u64 to the highest: every number.
            None => rng.next(),
        })
        .collect()
}

/// Every `step`th item of the list, from the one at `first` on. The lists
/// of `first` from 0 up to `step` hold every item once between them.
fn every_nth(list: &[u64], first: usize, step: usize) -> impl Iterator<Item = u64> + '_ {
    list.iter().copied().skip(first).step_by(step)
}

/// Puts the keys, each with its value, one after the other.
fn put_all<K: BenchKey>(store: &Store<K>, keys: impl Iterator<Item = u64>) -> Result<(), Error> {
    for key in keys {
        store.put(K::from_number(key), &value_of(key))?;
    }
    Ok(())
}

/// Looks the keys up, one after the other, and counts what was found.
fn look_up<K: BenchKey>(store: &Store<K>, keys: impl Iterator<Item = u64>) -> Result<Found, Error> {
    let mut found = Found::default();
    for key in keys {
        match store.get(&K::from_number(key))? {
            Some(value) if value == value_of(key) => found.found += 1,
            Some(_) => {}
            None => found.not_found += 1,
        }
    }
    Ok(found)
}

/// Waits for a thread of the run and returns what it returned. A panic of
/// the thread goes on in this one.
fn joined<T>(thread: thread::ScopedJoinHandle<'_, Result<T, Error>>) -> Result<T, Error> {
    thread
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}

/// The value that is put for the key of the number `key`.
fn value_of(key: u64) -> [u8; 8] {
    key.to_le_bytes()
}

/// The average of `total` over `count` things. 0 when there was nothing.
fn average(total: u64, count: usize) -> f64 {
    if count == 0 {
        0.0
    } else {
        total as f64 / count as f64
    }
}

/// The average time of one of `count` things that took `time` together. No
/// time when there was nothing.
fn average_time(time: Duration, count: usize) -> Duration {
    if count == 0 {
        Duration::ZERO
    } else {
        time.div_f64(count as f64)
    }
}

/// How many of `count` things were done in one second, when all of them
/// took `time`. 0 when nothing was done or no time was measured.
fn per_second(count: usize, time: Duration) -> f64 {
    if count == 0 || time.is_zero() {
        0.0
    } else {
        count as f64 / time.as_secs_f64()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Pattern;

    fn config(pattern: Pattern) -> Config {
        Config {
            keys: 250,
            pattern,
            seed: 11,
            bucket_capacity: 16,
            lookups: 40,
            scans: 6,
            scan_width: 9,
            sync_writes: false,
            deletes: 0,
            writers: 1,
            readers: 0,
            key_type: KeyType::U64,
            nearest: Some(0),
            nearest_k: 5,
        }
    }

    /// The same run with 12 nearest searches for 5 keys each.
    fn searching(pattern: Pattern) -> Config {
        Config {
            nearest: Some(12),
            ..config(pattern)
        }
    }

    fn folder() -> tempfile::TempDir {
        tempfile::tempdir().expect("a temporary folder")
    }

    #[test]
    fn run_counts_what_the_configuration_asks_for_in_every_pattern() {
        for pattern in Pattern::ALL {
            let folder = folder();
            let config = config(pattern);
            let report = run(&config, folder.path()).expect("run");
            assert_eq!(report.config, config);
            assert_eq!(report.keys_put, 250);
            assert_eq!(report.lookups_found, 40);
            assert_eq!(report.scan_entries, 6 * 9);
            // 250 keys in buckets of 16: at most 15 buckets get full, and
            // the last close writes every open bucket that holds entries,
            // at most 16 of them. No fewer than 16 files hold 250 keys.
            assert_eq!(report.bucket_files, bucket_files_in(folder.path()));
            assert!((16..=31).contains(&report.bucket_files), "{pattern}");
            // Every key is in a file, and no lookup or scan reads more
            // files than there are.
            let files = report.bucket_files as f64;
            assert!((1.0..=files).contains(&report.files_read_per_lookup));
            assert!((1.0..=files).contains(&report.files_read_per_scan));
            assert_eq!(report.log_forced_to_disk, 0);
        }
    }

    #[test]
    fn with_sync_writes_the_log_is_forced_to_disk_once_for_every_put() {
        for pattern in Pattern::ALL {
            let with = Config {
                sync_writes: true,
                ..config(pattern)
            };
            let forced = run(&with, folder().path()).expect("run");
            assert_eq!(forced.config, with);
            assert_eq!(forced.log_forced_to_disk, 250, "{pattern}");

            // Every other count is that of the run without the option.
            let plain = run(&config(pattern), folder().path()).expect("run");
            assert_eq!(plain.log_forced_to_disk, 0, "{pattern}");
            assert_eq!(forced.keys_put, plain.keys_put);
            assert_eq!(forced.lookups_found, plain.lookups_found);
            assert_eq!(forced.scan_entries, plain.scan_entries);
            assert_eq!(forced.bucket_files, plain.bucket_files);
            assert_eq!(forced.bytes_on_disk, plain.bytes_on_disk);
            assert_eq!(forced.files_read_per_lookup, plain.files_read_per_lookup);
            assert_eq!(forced.files_read_per_scan, plain.files_read_per_scan);
        }
    }

    /// The bucket files in the folder.
    fn bucket_files_in(folder: &Path) -> u64 {
        fs::read_dir(folder)
            .expect("read the folder")
            .map(|entry| entry.expect("an entry").file_name())
            .filter(|name| name.to_string_lossy().starts_with(BUCKET_FILE_PREFIX))
            .count() as u64
    }

    #[test]
    fn ascending_keys_fill_one_bucket_after_the_other() {
        // The keys of a full bucket are all below the keys that follow, so
        // after every split the next keys all go to the upper half: 15 full
        // buckets of 16 and one with the last 10 keys.
        let folder = folder();
        let report = run(&config(Pattern::Sequential), folder.path()).expect("run");
        assert_eq!(report.bucket_files, 16);
        // No two files hold keys in the same range, so a lookup reads the
        // one file that holds its key.
        assert_eq!(report.files_read_per_lookup, 1.0);
        // A scan of 9 keys next to each other reads one file, or two when
        // it crosses from one file to the next.
        assert!((1.0..=2.0).contains(&report.files_read_per_scan));
    }

    #[test]
    fn the_files_read_are_the_ones_the_store_counts() {
        // The same lookups and scans again, on the store the run left.
        let folder = folder();
        let config = config(Pattern::Random);
        let report = run(&config, folder.path()).expect("run");

        let keys = keys(config.pattern, config.keys, config.seed);
        let mut sorted = keys.clone();
        sorted.sort_unstable();
        let store = Store::open(folder.path()).expect("open the store of the run");
        let mut rng = Rng::new(!config.seed);
        for _ in 0..config.lookups {
            let key = keys[rng.below(keys.len() as u64) as usize];
            store.get(&key).expect("get");
        }
        for _ in 0..config.scans {
            let first = rng.below((sorted.len() - config.scan_width + 1) as u64) as usize;
            let last = sorted[first + config.scan_width - 1];
            let range = Interval::new(sorted[first], last).expect("the keys are sorted");
            store.scan(range).expect("scan");
        }
        let counts = store.counts();
        assert_eq!(
            report.files_read_per_lookup,
            counts.files_read_by_get as f64 / 40.0
        );
        assert_eq!(
            report.files_read_per_scan,
            counts.files_read_by_scan as f64 / 6.0
        );
        assert_eq!(report.bucket_files, counts.bucket_files);
    }

    #[test]
    fn average_is_zero_when_there_was_nothing() {
        assert_eq!(average(7, 0), 0.0);
        assert_eq!(average(7, 2), 3.5);
        assert_eq!(average(0, 2), 0.0);
    }

    #[test]
    fn run_leaves_a_closed_store_with_the_keys_of_the_pattern() {
        let folder = folder();
        let config = config(Pattern::Drifting);
        let report = run(&config, folder.path()).expect("run");

        let store = Store::open(folder.path()).expect("open the store of the run");
        let everything = Interval::new(0, u64::MAX).expect("low <= high");
        let entries = store.scan(everything).expect("scan");
        let mut expected = keys(Pattern::Drifting, 250, 11);
        expected.sort_unstable();
        let found: Vec<u64> = entries.iter().map(|(key, _)| *key).collect();
        assert_eq!(found, expected);
        for (key, value) in entries {
            assert_eq!(value, key.to_le_bytes());
        }

        let on_disk: u64 = fs::read_dir(folder.path())
            .expect("read the folder")
            .map(|entry| entry.expect("an entry").metadata().expect("metadata").len())
            .sum();
        assert_eq!(report.bytes_on_disk, on_disk);
    }

    #[test]
    fn the_same_configuration_gives_the_same_counts() {
        let config = config(Pattern::Random);
        let one = run(&config, folder().path()).expect("run");
        let two = run(&config, folder().path()).expect("run");
        assert_eq!(one.bytes_on_disk, two.bytes_on_disk);
        assert_eq!(one.scan_entries, two.scan_entries);
        assert_eq!(one.lookups_found, two.lookups_found);
        assert_eq!(one.bucket_files, two.bucket_files);
        assert_eq!(one.files_read_per_lookup, two.files_read_per_lookup);
        assert_eq!(one.files_read_per_scan, two.files_read_per_scan);
    }

    #[test]
    fn a_scan_wider_than_the_store_covers_all_keys() {
        let mut config = config(Pattern::Sequential);
        config.keys = 5;
        config.scan_width = 9;
        let report = run(&config, folder().path()).expect("run");
        assert_eq!(report.scan_entries, 6 * 5);
        assert_eq!(report.bucket_files, 1);
    }

    #[test]
    fn a_run_with_no_keys_finds_nothing() {
        let mut config = config(Pattern::Random);
        config.keys = 0;
        let report = run(&config, folder().path()).expect("run");
        assert_eq!(report.keys_put, 0);
        assert_eq!(report.lookups_found, 0);
        assert_eq!(report.scan_entries, 0);
        assert_eq!(report.bucket_files, 0);
        assert_eq!(report.files_read_per_lookup, 0.0);
        assert_eq!(report.files_read_per_scan, 0.0);
        assert_eq!(report.lookups_per_second, 0.0);
        assert_eq!(report.average_scan_time, Duration::ZERO);
    }

    #[test]
    fn a_run_with_no_lookups_and_no_scans_only_puts() {
        let mut config = config(Pattern::Sequential);
        config.lookups = 0;
        config.scans = 0;
        let report = run(&config, folder().path()).expect("run");
        assert_eq!(report.keys_put, 250);
        assert_eq!(report.lookups_found, 0);
        assert_eq!(report.scan_entries, 0);
        assert_eq!(report.bucket_files, 16);
        assert_eq!(report.files_read_per_lookup, 0.0);
        assert_eq!(report.files_read_per_scan, 0.0);
    }

    #[test]
    fn run_makes_a_missing_folder() {
        let parent = folder();
        let missing = parent.path().join("run");
        run(&config(Pattern::Sequential), &missing).expect("run");
        assert!(missing.join("bucket-000001").is_file());
    }

    #[test]
    fn run_refuses_a_folder_that_is_not_empty_and_changes_nothing_in_it() {
        let folder = folder();
        let config = config(Pattern::Sequential);
        run(&config, folder.path()).expect("the first run");
        let files = || {
            fs::read_dir(folder.path())
                .expect("read the folder")
                .count()
        };
        let before = files();
        let again = run(&config, folder.path());
        assert!(matches!(again, Err(Error::FolderNotEmpty)));
        assert_eq!(files(), before);
    }

    #[test]
    fn a_bucket_capacity_of_zero_is_the_error_of_the_store() {
        let mut config = config(Pattern::Sequential);
        config.bucket_capacity = 0;
        let result = run(&config, folder().path());
        assert!(matches!(
            result,
            Err(Error::Store(pli_local::Error::ZeroBucketCapacity))
        ));
    }

    #[test]
    fn without_the_new_options_nothing_is_deleted_and_the_log_is_written_once_for_every_put() {
        for pattern in Pattern::ALL {
            let report = run(&config(pattern), folder().path()).expect("run");
            assert_eq!(report.keys_deleted, 0);
            assert_eq!(report.lookups_not_found, 0);
            assert_eq!(report.log_written_to, 250, "{pattern}");
            // The reopened store wrote nothing: its log is only a header.
            assert_eq!(report.log_bytes_before_close, 13, "{pattern}");
            assert_eq!(report.entries_recovered, 0, "{pattern}");
            assert_eq!(report.deletes_per_second, 0.0);
        }
    }

    #[test]
    fn the_keys_to_delete_are_keys_of_the_run_each_one_once_and_follow_the_seed() {
        let keys = keys(Pattern::Random, 250, 11);
        let deleted = keys_to_delete(&keys, 100, 11);
        assert_eq!(deleted.len(), 100);
        let different: HashSet<u64> = deleted.iter().copied().collect();
        assert_eq!(different.len(), 100);
        assert!(deleted.iter().all(|key| keys.contains(key)));
        assert_eq!(deleted, keys_to_delete(&keys, 100, 11));
        assert_ne!(deleted, keys_to_delete(&keys, 100, 12));
        // Not the first keys that were put, and not the lowest.
        assert_ne!(different, keys[..100].iter().copied().collect());
        let mut sorted = keys.clone();
        sorted.sort_unstable();
        assert_ne!(different, sorted[..100].iter().copied().collect());

        assert!(keys_to_delete(&keys, 0, 11).is_empty());
        let mut all = keys_to_delete(&keys, 250, 11);
        all.sort_unstable();
        assert_eq!(all, sorted);
    }

    #[test]
    fn deleted_keys_are_not_found_and_every_count_is_exact() {
        for pattern in Pattern::ALL {
            let folder = folder();
            let config = Config {
                deletes: 100,
                ..config(pattern)
            };
            let report = run(&config, folder.path()).expect("run");
            assert_eq!(report.keys_put, 250);
            assert_eq!(report.keys_deleted, 100);

            // The same lookups again, counted here.
            let keys = keys(pattern, 250, 11);
            let gone: HashSet<u64> = keys_to_delete(&keys, 100, 11).into_iter().collect();
            let mut rng = Rng::new(!config.seed);
            let not_found = (0..40)
                .filter(|_| gone.contains(&keys[rng.below(250) as usize]))
                .count() as u64;
            assert!(not_found > 0, "{pattern}");
            assert_eq!(report.lookups_not_found, not_found, "{pattern}");
            assert_eq!(report.lookups_found, 40 - not_found, "{pattern}");
            // A scan covers 9 of the 150 keys that are left.
            assert_eq!(report.scan_entries, 6 * 9, "{pattern}");
            // One write to the log for every put and every delete.
            assert_eq!(report.log_written_to, 350, "{pattern}");
            assert_eq!(report.log_forced_to_disk, 0, "{pattern}");

            // The store holds the keys that were not deleted.
            let store = Store::open(folder.path()).expect("open the store of the run");
            let everything = Interval::new(0, u64::MAX).expect("low <= high");
            let left: Vec<u64> = store
                .scan(everything)
                .expect("scan")
                .into_iter()
                .map(|(key, _)| key)
                .collect();
            let mut expected: Vec<u64> = keys.into_iter().filter(|k| !gone.contains(k)).collect();
            expected.sort_unstable();
            assert_eq!(left, expected, "{pattern}");

            // Twice the same run, twice the same counts.
            let again = run(&config, self::folder().path()).expect("run");
            assert_eq!(again.bucket_files, report.bucket_files);
            assert_eq!(again.bytes_on_disk, report.bytes_on_disk);
            assert_eq!(again.files_read_per_lookup, report.files_read_per_lookup);
            assert_eq!(again.files_read_per_scan, report.files_read_per_scan);
        }
    }

    #[test]
    fn with_every_key_deleted_no_lookup_finds_its_key_and_no_scan_runs() {
        let config = Config {
            deletes: 250,
            ..config(Pattern::Drifting)
        };
        let report = run(&config, folder().path()).expect("run");
        assert_eq!(report.keys_deleted, 250);
        assert_eq!(report.lookups_found, 0);
        assert_eq!(report.lookups_not_found, 40);
        assert_eq!(report.scan_entries, 0);
        assert_eq!(report.files_read_per_scan, 0.0);
    }

    #[test]
    fn several_writers_put_every_key_once() {
        for writers in [2, 4, 7, 256] {
            let folder = folder();
            let config = Config {
                writers,
                ..config(Pattern::Random)
            };
            let report = run(&config, folder.path()).expect("run");
            assert_eq!(report.keys_put, 250, "{writers}");
            assert_eq!(report.lookups_found, 40, "{writers}");
            assert_eq!(report.lookups_not_found, 0, "{writers}");
            assert_eq!(report.scan_entries, 6 * 9, "{writers}");
            // Writes that wait together share one write to the log.
            assert!((1..=250).contains(&report.log_written_to), "{writers}");
            assert_eq!(report.log_forced_to_disk, 0, "{writers}");

            let store = Store::open(folder.path()).expect("open the store of the run");
            let everything = Interval::new(0, u64::MAX).expect("low <= high");
            let found: Vec<u64> = store
                .scan(everything)
                .expect("scan")
                .into_iter()
                .map(|(key, _)| key)
                .collect();
            let mut expected = keys(Pattern::Random, 250, 11);
            expected.sort_unstable();
            assert_eq!(found, expected, "{writers}");
        }
    }

    #[test]
    fn every_nth_gives_each_item_to_one_thread() {
        let list: Vec<u64> = (0..10).collect();
        assert_eq!(every_nth(&list, 0, 1).collect::<Vec<_>>(), list);
        assert_eq!(every_nth(&list, 0, 4).collect::<Vec<_>>(), [0, 4, 8]);
        assert_eq!(every_nth(&list, 3, 4).collect::<Vec<_>>(), [3, 7]);
        for step in [1, 2, 3, 10, 25] {
            let mut all: Vec<u64> = (0..step)
                .flat_map(|first| every_nth(&list, first, step))
                .collect();
            all.sort_unstable();
            assert_eq!(all, list, "{step}");
        }
    }

    #[test]
    fn writers_deletes_and_sync_writes_work_together() {
        let config = Config {
            writers: 4,
            deletes: 100,
            sync_writes: true,
            ..config(Pattern::Drifting)
        };
        let report = run(&config, folder().path()).expect("run");
        assert_eq!(report.keys_put, 250);
        assert_eq!(report.keys_deleted, 100);
        assert_eq!(report.lookups_found + report.lookups_not_found, 40);
        assert_eq!(report.scan_entries, 6 * 9);
        // The deletes come from one thread, one write to the log for each.
        // The puts can share writes, and every write is forced once.
        assert!((101..=350).contains(&report.log_written_to));
        assert_eq!(report.log_forced_to_disk, report.log_written_to);

        // What is found does not depend on the writers.
        let one = Config {
            writers: 1,
            ..config
        };
        let one = run(&one, folder().path()).expect("run");
        assert_eq!(one.lookups_not_found, report.lookups_not_found);
        assert_eq!(one.log_written_to, 350);
        assert_eq!(one.log_forced_to_disk, 350);
    }

    #[test]
    fn readers_find_every_key_while_a_thread_puts_as_many_keys_again() {
        for pattern in Pattern::ALL {
            let plain = run(&config(pattern), folder().path()).expect("run");
            for readers in [1, 4] {
                let folder = folder();
                let config = Config {
                    readers,
                    ..config(pattern)
                };
                let report = run(&config, folder.path()).expect("run");
                assert_eq!(report.keys_put, 500, "{pattern}");
                assert_eq!(report.lookups_found, 40, "{pattern}");
                assert_eq!(report.lookups_not_found, 0, "{pattern}");
                assert_eq!(report.scan_entries, 6 * 9, "{pattern}");
                // The new keys are above the keys from before, and so are
                // their files: a lookup reads the files it read without them.
                assert_eq!(report.files_read_per_lookup, plain.files_read_per_lookup);
                // One thread put the 250 new keys: one write to the log for
                // each, and a record of 33 bytes behind the header of 13.
                assert_eq!(report.log_written_to, 500, "{pattern}");
                assert_eq!(report.log_bytes_before_close, 13 + 250 * 33);
                assert_eq!(report.entries_recovered, 0);

                // The store holds the keys and the same keys moved up.
                let mut expected = keys(pattern, 250, 11);
                let up = expected.iter().max().expect("a key") + 1;
                expected.extend(expected.clone().iter().map(|key| key + up));
                expected.sort_unstable();
                let store = Store::open(folder.path()).expect("open the store");
                let everything = Interval::new(0, u64::MAX).expect("low <= high");
                let entries = store.scan(everything).expect("scan");
                let found: Vec<u64> = entries.iter().map(|(key, _)| *key).collect();
                assert_eq!(found, expected, "{pattern}");
                for (key, value) in entries {
                    assert_eq!(value, key.to_le_bytes());
                }
            }
        }
    }

    #[test]
    fn readers_do_not_find_a_deleted_key_whatever_the_timing() {
        let deletes = Config {
            deletes: 100,
            sync_writes: true,
            ..config(Pattern::Random)
        };
        let plain = run(&deletes, folder().path()).expect("run");
        let config = Config {
            readers: 3,
            ..deletes
        };
        let report = run(&config, folder().path()).expect("run");
        assert!(plain.lookups_not_found > 0);
        assert_eq!(report.lookups_not_found, plain.lookups_not_found);
        assert_eq!(report.lookups_found, plain.lookups_found);
        assert_eq!(report.files_read_per_lookup, plain.files_read_per_lookup);
        assert_eq!(report.log_forced_to_disk, 250 + 100 + 250);
    }

    #[test]
    fn readers_on_a_store_with_no_keys_look_nothing_up() {
        let config = Config {
            keys: 0,
            readers: 2,
            ..config(Pattern::Sequential)
        };
        let report = run(&config, folder().path()).expect("run");
        assert_eq!(report.keys_put, 0);
        assert_eq!(report.lookups_found, 0);
        assert_eq!(report.log_written_to, 0);
    }

    #[test]
    fn a_wrong_configuration_is_refused_before_the_folder_is_touched() {
        let parent = folder();
        let missing = parent.path().join("run");
        let wrong = [
            (
                Config {
                    deletes: 251,
                    ..config(Pattern::Sequential)
                },
                "cannot delete 251 keys of 250",
            ),
            (
                Config {
                    writers: 0,
                    ..config(Pattern::Sequential)
                },
                "--writers must be at least 1",
            ),
            (
                Config {
                    readers: 257,
                    ..config(Pattern::Sequential)
                },
                "--readers must not be above 256",
            ),
        ];
        for (config, reason) in wrong {
            let error = run(&config, &missing).expect_err("a wrong configuration");
            assert!(matches!(error, Error::BadConfig(_)), "{error}");
            assert!(error.to_string().contains(reason), "{error}");
            assert!(!missing.exists());
        }
    }

    /// The counts of a report that do not depend on the bytes of a key.
    fn counts_of_any_key_type(report: &Report) -> [u64; 11] {
        [
            report.keys_put,
            report.keys_deleted,
            report.lookups_found,
            report.lookups_not_found,
            report.scan_entries,
            report.bucket_files,
            report.files_read_per_lookup.to_bits(),
            report.files_read_per_scan.to_bits(),
            report.log_written_to,
            report.log_forced_to_disk,
            report.entries_recovered,
        ]
    }

    #[test]
    fn a_run_counts_the_same_for_every_key_type() {
        for pattern in Pattern::ALL {
            // Deletes too, so that lookups find nothing and scans skip keys.
            let of = |key_type| {
                let config = Config {
                    deletes: 100,
                    key_type,
                    ..config(pattern)
                };
                let report = run(&config, folder().path()).expect("run");
                assert_eq!(report.config, config);
                report
            };
            let u64_keys = of(KeyType::U64);
            assert!(u64_keys.lookups_not_found > 0, "{pattern}");
            for key_type in [KeyType::I64, KeyType::Float, KeyType::Text] {
                let name = key_type.name();
                let report = of(key_type);
                assert_eq!(
                    counts_of_any_key_type(&report),
                    counts_of_any_key_type(&u64_keys),
                    "{pattern} {name}"
                );
                // Without reader threads the log is its header at the end.
                assert_eq!(report.log_bytes_before_close, 13, "{pattern} {name}");
                if key_type == KeyType::Text {
                    // A text key is 4 bytes of length and 20 digits, where
                    // a number key is 8 bytes: 16 more for each of the 350
                    // entries, and for the starts of the open buckets.
                    let more = report.bytes_on_disk - u64_keys.bytes_on_disk;
                    assert!(more >= 350 * 16, "{pattern} {more}");
                } else {
                    assert_eq!(report.bytes_on_disk, u64_keys.bytes_on_disk, "{name}");
                }
            }
        }
    }

    #[test]
    fn a_run_leaves_a_store_of_its_key_type_with_the_keys_of_the_rule() {
        let numbers = {
            let mut numbers = keys(Pattern::Random, 250, 11);
            numbers.sort_unstable();
            numbers
        };
        fn keys_left<K: BenchKey>(key_type: KeyType, numbers: &[u64]) {
            assert_eq!(K::TYPE, key_type);
            let folder = folder();
            let config = Config {
                key_type,
                ..config(Pattern::Random)
            };
            run(&config, folder.path()).expect("run");
            assert_eq!(
                pli_local::key_type(folder.path()).expect("a store"),
                key_type
            );
            // A store of another key type does not open on the folder.
            if key_type != KeyType::U64 {
                assert!(Store::<u64>::open(folder.path()).is_err());
            }
            let store = Store::<K>::open(folder.path()).expect("open the store");
            let lowest = K::from_number(0);
            let highest = K::from_number(u64::MAX >> 12);
            let everything = Interval::new(lowest, highest).expect("low <= high");
            let entries = store.scan(everything).expect("scan");
            // In key order they are the numbers in their order.
            assert_eq!(entries.len(), numbers.len());
            for ((key, value), &number) in entries.iter().zip(numbers) {
                assert!(*key == K::from_number(number), "{number}");
                assert_eq!(value, &number.to_le_bytes());
            }
        }
        keys_left::<u64>(KeyType::U64, &numbers);
        keys_left::<i64>(KeyType::I64, &numbers);
        keys_left::<FloatKey>(KeyType::Float, &numbers);
        keys_left::<String>(KeyType::Text, &numbers);
    }

    #[test]
    fn readers_work_with_every_key_type_and_the_log_holds_the_bytes_of_the_keys() {
        for (key_type, record) in [
            (KeyType::U64, 33),
            (KeyType::I64, 33),
            (KeyType::Float, 33),
            // 4 bytes of length and 20 digits in the place of 8 bytes.
            (KeyType::Text, 49),
        ] {
            let config = Config {
                readers: 2,
                key_type,
                ..config(Pattern::Drifting)
            };
            let report = run(&config, folder().path()).expect("run");
            let name = key_type.name();
            assert_eq!(report.keys_put, 500, "{name}");
            assert_eq!(report.lookups_found, 40, "{name}");
            assert_eq!(report.scan_entries, 6 * 9, "{name}");
            assert_eq!(report.log_written_to, 500, "{name}");
            assert_eq!(report.log_bytes_before_close, 13 + 250 * record, "{name}");
        }
    }

    #[test]
    fn float_keys_that_can_be_too_high_are_refused_before_the_folder_is_touched() {
        let parent = folder();
        let missing = parent.path().join("run");
        let config = Config {
            keys: 90_071_992_547_395,
            key_type: KeyType::Float,
            ..config(Pattern::Drifting)
        };
        let error = run(&config, &missing).expect_err("a key of 2^53 or more");
        assert!(matches!(error, Error::BadConfig(_)), "{error}");
        assert!(error.to_string().contains("not all exact as an f64"));
        assert!(!missing.exists());
    }

    #[test]
    fn per_second_is_zero_when_nothing_was_done_or_measured() {
        assert_eq!(per_second(0, Duration::from_secs(1)), 0.0);
        assert_eq!(per_second(10, Duration::ZERO), 0.0);
        assert_eq!(per_second(10, Duration::from_millis(500)), 20.0);
    }

    #[test]
    fn the_keys_of_the_nearest_searches_follow_the_seed_and_lie_between_the_two_keys() {
        let (lowest, highest) = (1_000, 1_250);
        let searched = nearest_keys(lowest, highest, 500, 11);
        assert_eq!(searched.len(), 500);
        assert!(searched.iter().all(|key| (lowest..=highest).contains(key)));
        assert_eq!(searched, nearest_keys(lowest, highest, 500, 11));
        assert_ne!(searched, nearest_keys(lowest, highest, 500, 12));
        // All over the range, both ends among them.
        assert!(searched.contains(&lowest));
        assert!(searched.contains(&highest));
        let different: HashSet<u64> = searched.iter().copied().collect();
        assert!(different.len() > 200, "{}", different.len());
        // Not the keys of the deletes or of the pattern for the same seed.
        assert_ne!(searched[..5], keys(Pattern::Random, 5, 11));

        assert!(nearest_keys(lowest, highest, 0, 11).is_empty());
        assert_eq!(nearest_keys(7, 7, 3, 11), [7, 7, 7]);
        // The whole range of the numbers does not overflow.
        let anywhere = nearest_keys(0, u64::MAX, 50, 11);
        assert_eq!(anywhere, nearest_keys(0, u64::MAX, 50, 11));
        assert!(anywhere.iter().any(|&key| key > u64::MAX / 2));
        assert!(anywhere.iter().any(|&key| key < u64::MAX / 2));
    }

    #[test]
    fn the_nearest_searches_of_a_run_find_k_keys_each() {
        for pattern in Pattern::ALL {
            let folder = folder();
            let config = searching(pattern);
            let report = run(&config, folder.path()).expect("run");
            // 12 searches for 5 keys each, on a store of 250 keys.
            assert_eq!(report.nearest_keys_found, 12 * 5, "{pattern}");
            let files = report.bucket_files as f64;
            assert!(report.files_read_per_nearest >= 1.0, "{pattern}");
            assert!(report.files_read_per_nearest < files, "{pattern}");

            // The same searches again, on the store the run left: between
            // the lowest and the highest key, and the files as counted.
            let keys = keys(pattern, 250, 11);
            let lowest = *keys.iter().min().expect("a key");
            let highest = *keys.iter().max().expect("a key");
            let store = Store::<u64>::open(folder.path()).expect("open the store");
            for key in nearest_keys(lowest, highest, 12, 11) {
                assert!((lowest..=highest).contains(&key));
                assert_eq!(store.nearest(&key, 5).expect("nearest").len(), 5);
            }
            let read = store.counts().files_read_by_nearest;
            assert_eq!(report.files_read_per_nearest, read as f64 / 12.0);

            let again = run(&config, self::folder().path()).expect("run");
            assert_eq!(again.nearest_keys_found, report.nearest_keys_found);
            assert_eq!(again.files_read_per_nearest, report.files_read_per_nearest);
        }
    }

    #[test]
    fn ascending_keys_keep_a_nearest_search_to_a_few_files() {
        // 16 files, each with 16 keys next to each other: the 5 nearest
        // keys are in the file of the key or in that and a file beside it.
        let report = run(&searching(Pattern::Sequential), folder().path()).expect("run");
        assert_eq!(report.bucket_files, 16);
        assert!((1.0..=2.0).contains(&report.files_read_per_nearest));
    }

    #[test]
    fn the_nearest_searches_count_the_same_for_the_three_number_key_types() {
        for pattern in Pattern::ALL {
            let of = |key_type| {
                let config = Config {
                    deletes: 100,
                    key_type,
                    ..searching(pattern)
                };
                run(&config, folder().path()).expect("run")
            };
            let u64_keys = of(KeyType::U64);
            assert_eq!(u64_keys.nearest_keys_found, 12 * 5, "{pattern}");
            for key_type in [KeyType::I64, KeyType::Float] {
                let report = of(key_type);
                let name = key_type.name();
                assert_eq!(report.nearest_keys_found, 60, "{pattern} {name}");
                assert_eq!(
                    report.files_read_per_nearest, u64_keys.files_read_per_nearest,
                    "{pattern} {name}"
                );
            }
        }
    }

    #[test]
    fn a_search_for_more_keys_than_the_store_holds_finds_all_of_them() {
        // 250 keys, 240 of them deleted: every search finds the 10 left.
        let config = Config {
            deletes: 240,
            nearest_k: 50,
            ..searching(Pattern::Drifting)
        };
        let report = run(&config, folder().path()).expect("run");
        assert_eq!(report.nearest_keys_found, 12 * 10);
    }

    #[test]
    fn no_nearest_search_runs_without_keys_without_searches_or_on_text_keys() {
        let none = |config: Config| {
            let report = run(&config, folder().path()).expect("run");
            assert_eq!(report.nearest_keys_found, 0);
            assert_eq!(report.files_read_per_nearest, 0.0);
            assert_eq!(report.average_nearest_time, Duration::ZERO);
            report
        };
        none(Config {
            keys: 0,
            ..searching(Pattern::Random)
        });
        none(Config {
            nearest: Some(0),
            ..searching(Pattern::Random)
        });
        none(config(Pattern::Random));
        // Text keys have no nearest search: none runs when none is asked
        // for, and a number above 0 is refused.
        for nearest in [None, Some(0)] {
            let report = none(Config {
                key_type: KeyType::Text,
                nearest,
                ..searching(Pattern::Random)
            });
            assert_eq!(report.config.nearest_searches(), 0);
        }
        let text = Config {
            key_type: KeyType::Text,
            ..searching(Pattern::Random)
        };
        let error = run(&text, folder().path()).expect_err("text keys");
        assert!(matches!(error, Error::BadConfig(_)), "{error}");
        assert!(error
            .to_string()
            .contains("the nearest search needs number keys"));
    }

    #[test]
    fn the_nearest_searches_find_their_keys_whatever_the_threads_are() {
        // With reader threads as many keys again are put, above the keys
        // from before: the searches lie between the lowest and the highest
        // of all of them, and each still finds its 5 keys.
        for (writers, readers, put) in [(1, 0, 250), (4, 0, 250), (1, 3, 500), (4, 3, 500)] {
            let config = Config {
                writers,
                readers,
                ..searching(Pattern::Drifting)
            };
            let report = run(&config, folder().path()).expect("run");
            assert_eq!(report.keys_put, put, "{writers} {readers}");
            assert_eq!(report.scan_entries, 6 * 9, "{writers} {readers}");
            assert_eq!(report.nearest_keys_found, 12 * 5, "{writers} {readers}");
            assert!(report.files_read_per_nearest > 0.0, "{writers} {readers}");
        }
    }

    #[test]
    fn average_time_is_no_time_when_there_was_nothing() {
        assert_eq!(average_time(Duration::from_secs(3), 0), Duration::ZERO);
        let one = average_time(Duration::from_secs(3), 2);
        assert_eq!(one, Duration::from_millis(1_500));
    }
}
