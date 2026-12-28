//! The comparison program at a small size: one run of each load pattern
//! with this project's store, the plain map and redb, through the library
//! function of `pli-compare`, on a temporary folder. With the feature
//! `rocksdb` of this crate, which turns on the one of `pli-compare`, the
//! runs include RocksDB as a fourth store.
//!
//! The bucket capacity is small, so the store writes bucket files. The
//! table must have a row for each store, three or four, every exact count
//! must be equal for all of them, and it must equal a value worked out here
//! from the configuration. Every store must pass the check that the stores agree,
//! which runs before a store is timed. No timing is checked against a
//! value: timings are reported and never fail anything.
//!
//! Every lookup and every scan is timed on its own, and the table gives
//! how the times are spread: for the lookups that found their key, for
//! those that found nothing and for the scans of each width, the median,
//! the time that 99 in 100 are at or below, and the longest. What does not
//! depend on the machine is checked for every store: there are as many
//! times as lookups and as scans, the median is not above the time of 99
//! in 100, and that time is not above the longest.
//!
//! Every store runs in the one process of the test, with `--in-process`:
//! the test program is not `pli-compare` and cannot be started again for a
//! store. So the bytes on disk of each store must be the sizes of the files
//! in its folder, and the bytes written and the memory must say "not
//! measured". The run with a process for each store is in
//! `compare/tests/program.rs`.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use pli_bench::Pattern;
use pli_local::{Interval, Options, Store};

const KEYS: u64 = 1_000;
const SEED: u64 = 11;
/// Not a divisor of the number of keys, so the last bucket is partly filled.
const BUCKET_CAPACITY: u64 = 64;
const OPEN_BUCKETS: u64 = 4;
const VALUE_SIZE: u64 = 40;
/// An odd number: the half that is left over looks for a key that was not
/// put.
const LOOKUPS: u64 = 201;
const SCANS: u64 = 20;
/// The last width is above the number of keys: such a scan covers them all.
const SCAN_WIDTHS: [u64; 3] = [10, 150, 5_000];
/// The keys of the check that every store must pass before it is timed.
const CHECK_KEYS: u64 = 300;

/// The stores of the runs, in the order of the table: three without the
/// feature `rocksdb`.
#[cfg(not(feature = "rocksdb"))]
const STORES: [&str; 3] = ["pli", "memory", "redb"];

/// The stores of the runs, in the order of the table: four with the
/// feature `rocksdb`.
#[cfg(feature = "rocksdb")]
const STORES: [&str; 4] = ["pli", "memory", "redb", "rocksdb"];

/// The columns with the exact counts, and the value each must have.
fn expected_counts() -> Vec<(String, u64)> {
    let mut counts = vec![
        ("keys put".to_string(), KEYS),
        // Every second lookup is for a key that was put.
        ("lookups found".to_string(), LOOKUPS / 2),
        ("lookups not found".to_string(), LOOKUPS - LOOKUPS / 2),
    ];
    for width in SCAN_WIDTHS {
        // A scan covers its width of the keys, or all of them.
        counts.push((format!("scan {width} entries"), SCANS * width.min(KEYS)));
    }
    // One time is measured for each lookup and for each scan.
    counts.push(("found times".to_string(), LOOKUPS / 2));
    counts.push(("not found times".to_string(), LOOKUPS - LOOKUPS / 2));
    for width in SCAN_WIDTHS {
        counts.push((format!("scan {width} times"), SCANS));
    }
    counts
}

/// What is timed one by one, as the headings say it: the lookups that
/// found their key, those that found nothing, and the scans of each width.
fn timed_one_by_one() -> Vec<String> {
    let mut timed = vec!["found".to_string(), "not found".to_string()];
    timed.extend(SCAN_WIDTHS.map(|width| format!("scan {width}")));
    timed
}

/// The cells of one line of the table. Two spaces or more stand between two
/// columns, and a heading has single spaces inside.
fn cells(line: &str) -> Vec<String> {
    line.split("  ")
        .map(str::trim)
        .filter(|cell| !cell.is_empty())
        .map(String::from)
        .collect()
}

/// The table of a run: for each store, in the order of the rows, its name
/// and its cells by heading.
fn rows(output: &str) -> Vec<(String, BTreeMap<String, String>)> {
    let mut lines = output.lines().skip_while(|line| !line.starts_with("store"));
    let headings = cells(lines.next().expect("the line of headings"));
    let dashes = lines.next().expect("the line of dashes");
    assert!(dashes.chars().all(|c| c == '-' || c == ' '), "{output}");
    // The table ends at the first empty line.
    lines
        .take_while(|line| !line.is_empty())
        .map(|line| {
            let row = cells(line);
            assert_eq!(row.len(), headings.len(), "{output}");
            let by_heading = headings.iter().cloned().zip(row.iter().cloned()).collect();
            (row[0].clone(), by_heading)
        })
        .collect()
}

/// The sizes of all files in `folder`, each file asked for its own size.
fn sizes_of_files(folder: &Path) -> u64 {
    fs::read_dir(folder)
        .expect("read the folder")
        .map(|entry| entry.expect("an entry").path())
        .map(|path| {
            let metadata = fs::metadata(&path).expect("the file");
            assert!(metadata.is_file(), "{}", path.display());
            metadata.len()
        })
        .sum()
}

fn bucket_files(folder: &Path) -> usize {
    fs::read_dir(folder)
        .expect("read the folder")
        .map(|entry| entry.expect("an entry").file_name())
        .filter(|name| name.to_string_lossy().starts_with("bucket-"))
        .count()
}

fn small_run(pattern: Pattern) {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let base = folder.path().join("run");
    let widths: Vec<String> = SCAN_WIDTHS.iter().map(u64::to_string).collect();
    let arguments: Vec<String> = [
        "--in-process",
        "--stores",
        &STORES.join(","),
        "--check-keys",
        &CHECK_KEYS.to_string(),
        "--keys",
        &KEYS.to_string(),
        "--pattern",
        pattern.name(),
        "--seed",
        &SEED.to_string(),
        "--value-size",
        &VALUE_SIZE.to_string(),
        "--lookups",
        &LOOKUPS.to_string(),
        "--scans",
        &SCANS.to_string(),
        "--scan-widths",
        &widths.join(","),
        "--bucket-capacity",
        &BUCKET_CAPACITY.to_string(),
        "--open-buckets",
        &OPEN_BUCKETS.to_string(),
        "--folder",
        base.to_str().expect("a path that is text"),
    ]
    .map(String::from)
    .to_vec();

    let (mut output, mut error_output) = (Vec::new(), Vec::new());
    let code = pli_compare::run(&arguments, &mut output, &mut error_output);
    let output = String::from_utf8(output).expect("text");
    assert_eq!(String::from_utf8(error_output).expect("text"), "");
    assert_eq!(code, 0, "{pattern}");

    // The settings of the stores come before the table.
    let pli_settings =
        format!("settings of pli: bucket capacity {BUCKET_CAPACITY}, open buckets {OPEN_BUCKETS},");
    assert!(output.contains(&pli_settings), "{output}");
    assert!(output.contains("settings of memory: "), "{output}");
    // redb says which version it is and how safe a write is.
    let redb_settings = output
        .lines()
        .find(|line| line.starts_with("settings of redb: redb "))
        .expect("the settings of redb");
    assert!(
        redb_settings.contains("does not force it to disk; close makes everything durable"),
        "{output}"
    );
    assert!(
        redb_settings.contains("lost if the program ends without close, which is weaker than pli"),
        "{output}"
    );
    // RocksDB says which version it is and which choices were made.
    #[cfg(feature = "rocksdb")]
    {
        let settings = output
            .lines()
            .find(|line| line.starts_with("settings of rocksdb: RocksDB "))
            .expect("the settings of rocksdb");
        for choice in [
            "the default options of RocksDB with two changes",
            "compression is off",
            "its 8 bytes with the highest byte first",
            "the log of RocksDB is on, and no write is forced to disk",
            "both included",
        ] {
            assert!(settings.contains(choice), "{choice}: {output}");
        }
    }

    // Every store passed the check that the stores agree: none was left
    // out, so each has a row of numbers. The check of each store had a
    // folder of its own, and redb wrote its file there.
    assert!(!output.contains("differs"), "{output}");
    assert!(!output.contains("left out"), "{output}");
    assert!(!output.contains("result:"), "{output}");
    assert!(base.join("redb-check").join("store.redb").is_file());
    #[cfg(feature = "rocksdb")]
    assert!(base.join("rocksdb-check").join("CURRENT").is_file());

    // The rows, three or four, in the order of --stores.
    let rows = rows(&output);
    let names: Vec<&str> = rows.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names, STORES, "{output}");
    #[cfg(not(feature = "rocksdb"))]
    assert_eq!(rows.len(), 3, "{output}");
    #[cfg(feature = "rocksdb")]
    assert_eq!(rows.len(), 4, "{output}");
    let pli = &rows[0].1;

    // Every exact count is equal for all the stores, and is the value
    // worked out here.
    for (heading, expected) in expected_counts() {
        let of_pli = pli.get(&heading).expect("the column");
        for (name, row) in &rows[1..] {
            let of_other = row.get(&heading).expect("the column");
            assert_eq!(of_pli, of_other, "{pattern}, {heading}, {name}");
        }
        assert_eq!(of_pli, &expected.to_string(), "{pattern}, {heading}");
    }
    // The timings are there and are numbers. Their values are not checked.
    let mut timings = vec!["puts/s".to_string(), "lookups/s".to_string()];
    timings.extend(SCAN_WIDTHS.map(|width| format!("scan {width} (us)")));
    for what in timed_one_by_one() {
        timings
            .extend(["median", "99 in 100", "longest"].map(|value| format!("{what} {value} (us)")));
    }
    assert_eq!(pli.len(), 1 + timings.len() + 3 + expected_counts().len());
    for heading in timings {
        for (_, row) in &rows {
            let timing = row.get(&heading).expect("the column");
            assert!(timing.parse::<f64>().is_ok(), "{heading}: {timing}");
        }
    }

    // How the times are spread, for every store: as many times as there
    // were lookups of the kind or scans of the width, and the three times
    // in order. How long they are depends on the machine and is not
    // checked.
    for (name, row) in &rows {
        for what in timed_one_by_one() {
            let time = |value: &str| -> f64 {
                let heading = format!("{what} {value} (us)");
                let cell = row.get(&heading).expect("the column");
                cell.parse().expect("a time")
            };
            let (median, most, longest) = (time("median"), time("99 in 100"), time("longest"));
            assert!(median <= most, "{pattern}, {name}, {what}: {output}");
            assert!(most <= longest, "{pattern}, {name}, {what}: {output}");
        }
        // The times of the lookups are as many as the lookups that found
        // their key and that found nothing, and those of the scans of a
        // width as many as the scans.
        let count = |heading: &str| -> u64 {
            let cell = row.get(heading).expect("the column");
            cell.parse().expect("a count")
        };
        assert_eq!(count("found times"), count("lookups found"), "{name}");
        assert_eq!(
            count("not found times"),
            count("lookups not found"),
            "{name}"
        );
        assert_eq!(
            count("found times") + count("not found times"),
            LOOKUPS,
            "{pattern}, {name}"
        );
        for width in SCAN_WIDTHS {
            let heading = format!("scan {width} times");
            assert_eq!(count(&heading), SCANS, "{pattern}, {name}");
        }
    }

    // What was measured from the system. The bytes on disk of each store
    // are the sizes of the files in its folder, which was kept: every key
    // and value is there for the stores on disk, and the plain map has no
    // file. The bytes written and the memory are not measured in one
    // process for all stores, and the table says so: it shows no number.
    for (name, row) in &rows {
        let on_disk = sizes_of_files(&base.join(name));
        let said = row.get("bytes on disk").expect("the column");
        assert_eq!(said, &on_disk.to_string(), "{pattern}, {name}");
        if name == "memory" {
            assert_eq!(on_disk, 0, "{pattern}");
        } else {
            assert!(on_disk >= KEYS * (8 + VALUE_SIZE), "{pattern}, {name}");
        }
        for heading in ["written per stored byte", "most memory (KiB)"] {
            let said = row.get(heading).expect("the column");
            assert_eq!(said, "not measured", "{pattern}, {name}, {heading}");
        }
    }
    // The table says which numbers are of which kind.
    for kind in [
        "timings, which change from run to run: puts/s, lookups/s, found median (us), ",
        "measured from the system: bytes on disk, written per stored byte, most memory (KiB)",
        "exact counts, the same in every run: keys put, lookups found, lookups not found, ",
    ] {
        assert!(
            output.lines().any(|line| line.starts_with(kind)),
            "{kind}: {output}"
        );
    }

    // The store of this project wrote bucket files: every key is in one,
    // so there are at least as many as full buckets. The plain map wrote
    // nothing, and redb wrote its one file.
    let of_pli = base.join("pli");
    assert!(bucket_files(&of_pli) as u64 >= KEYS.div_ceil(BUCKET_CAPACITY));
    assert_eq!(fs::read_dir(base.join("memory")).expect("read").count(), 0);
    let of_redb: Vec<_> = fs::read_dir(base.join("redb"))
        .expect("read")
        .map(|entry| entry.expect("an entry").file_name())
        .collect();
    assert_eq!(of_redb, ["store.redb"]);
    // RocksDB wrote its files: the one that names the current list of
    // files is among them.
    #[cfg(feature = "rocksdb")]
    assert!(base.join("rocksdb").join("CURRENT").is_file());

    // The store the run left holds the keys of pli-bench for this pattern
    // and seed, each with a value of the size asked for.
    let mut keys = pli_bench::keys(pattern, KEYS as usize, SEED);
    keys.sort_unstable();
    let store = Store::open_existing_with(
        &of_pli,
        Options {
            bucket_capacity: BUCKET_CAPACITY as usize,
            max_open_buckets: OPEN_BUCKETS as usize,
            ..Options::default()
        },
    )
    .expect("open the store of the run");
    let everything = Interval::new(0, u64::MAX).expect("a range");
    let entries = store.scan(everything).expect("scan");
    let stored: Vec<u64> = entries.iter().map(|(key, _)| *key).collect();
    assert_eq!(stored, keys, "{pattern}");
    assert!(entries
        .iter()
        .all(|(_, value)| value.len() as u64 == VALUE_SIZE));
    store.close().expect("close");
}

#[test]
fn a_small_run_of_the_sequential_pattern() {
    small_run(Pattern::Sequential);
}

#[test]
fn a_small_run_of_the_random_pattern() {
    small_run(Pattern::Random);
}

#[test]
fn a_small_run_of_the_drifting_pattern() {
    small_run(Pattern::Drifting);
}
