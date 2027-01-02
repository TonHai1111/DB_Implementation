//! The performance program through its public API: one run from a
//! configuration, and the report as a table.

use pli_bench::{run, Config, Error, Pattern, Report};

#[test]
fn a_run_reports_exact_counts_and_prints_them_in_its_table() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let config = Config {
        keys: 300,
        pattern: "random".parse().expect("a pattern"),
        seed: 5,
        bucket_capacity: 50,
        lookups: 30,
        scans: 4,
        scan_width: 25,
        sync_writes: false,
        deletes: 0,
        writers: 1,
        readers: 0,
        key_type: pli_bench::KeyType::U64,
        nearest: Some(9),
        nearest_k: 4,
    };
    let report: Report = run(&config, &folder.path().join("store")).expect("run");
    assert_eq!(report.config.pattern, Pattern::Random);
    assert_eq!(report.keys_put, 300);
    assert_eq!(report.lookups_found, 30);
    assert_eq!(report.scan_entries, 100);
    assert_eq!(report.log_forced_to_disk, 0);
    // 300 keys in buckets of 50: at most 6 buckets get full, each of them
    // can split a range in two, and the last close writes every open bucket
    // that holds entries, at most 7 of them. No fewer than 6 files hold 300
    // keys.
    assert!((6..=13).contains(&report.bucket_files));
    // After the reopen every key is in a bucket file.
    let files = report.bucket_files as f64;
    assert!((1.0..=files).contains(&report.files_read_per_lookup));
    assert!((1.0..=files).contains(&report.files_read_per_scan));
    // 9 nearest searches for 4 keys each.
    assert_eq!(report.nearest_keys_found, 36);
    assert!((1.0..files).contains(&report.files_read_per_nearest));

    let table = report.to_string();
    assert_eq!(table.lines().count(), 36);
    let row = |measure: &str| {
        let line = table
            .lines()
            .find(|line| line.contains(measure))
            .unwrap_or_else(|| panic!("no row {measure}"));
        line.split_whitespace().last().expect("a value").to_string()
    };
    assert_eq!(row("pattern"), "random");
    assert_eq!(row("keys put"), "300");
    assert_eq!(row("lookups found"), "30");
    assert_eq!(row("scan entries"), "100");
    assert_eq!(row("bucket files"), report.bucket_files.to_string());
    let lookup = format!("{:.3}", report.files_read_per_lookup);
    assert_eq!(row("files per lookup"), lookup);
    let scan = format!("{:.3}", report.files_read_per_scan);
    assert_eq!(row("files per scan"), scan);
    assert_eq!(row("bytes on disk"), report.bytes_on_disk.to_string());
    assert_eq!(row("sync writes"), "off");
    assert_eq!(row("log forced to disk"), "0");
    // The rows of the options that were not given.
    assert_eq!(row("deletes "), "0");
    assert_eq!(row("writer threads"), "1");
    assert_eq!(row("reader threads"), "0");
    assert_eq!(row("keys deleted"), "0");
    assert_eq!(row("lookups not found"), "0");
    assert_eq!(row("log written to"), "300");
    assert_eq!(row("log bytes at close"), "13");
    assert_eq!(row("entries recovered"), "0");
    assert_eq!(row("nearest searches"), "9");
    assert_eq!(row("nearest k "), "4");
    assert_eq!(row("nearest keys found"), "36");
    let nearest = format!("{:.3}", report.files_read_per_nearest);
    assert_eq!(row("files per nearest"), nearest);
    assert!(table.contains("timing      average nearest (us)  "));
    assert!(!table.contains("by timing"));
}

/// The value of a row of the table, and the kind of the row.
fn row(table: &str, measure: &str) -> (String, String) {
    let line = table.lines().find(|line| line.contains(measure));
    let line = line.unwrap_or_else(|| panic!("no row {measure}"));
    let value = line.split_whitespace().last().expect("a value");
    let kind = line[..10].trim_end();
    (kind.to_string(), value.to_string())
}

fn small() -> Config {
    Config {
        keys: 300,
        pattern: Pattern::Drifting,
        seed: 5,
        bucket_capacity: 50,
        lookups: 60,
        scans: 4,
        scan_width: 25,
        ..Config::default()
    }
}

#[test]
fn a_run_with_deletes_reports_the_lookups_found_and_not_found() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let config = Config {
        deletes: 150,
        ..small()
    };
    let report = run(&config, folder.path()).expect("run");
    assert_eq!(report.keys_put, 300);
    assert_eq!(report.keys_deleted, 150);
    // Half of the keys are gone: some lookups find their key, some do not.
    assert_eq!(report.lookups_found + report.lookups_not_found, 60);
    assert!(report.lookups_found > 0);
    assert!(report.lookups_not_found > 0);
    // A scan covers 25 of the 150 keys that are left.
    assert_eq!(report.scan_entries, 100);
    assert_eq!(report.log_written_to, 450);
    assert_eq!(report.log_forced_to_disk, 0);

    // The same configuration gives the same counts again.
    let again = tempfile::tempdir().expect("a temporary folder");
    let again = run(&config, again.path()).expect("run");
    assert_eq!(again.lookups_not_found, report.lookups_not_found);
    assert_eq!(again.bucket_files, report.bucket_files);
    assert_eq!(again.bytes_on_disk, report.bytes_on_disk);
    assert_eq!(again.files_read_per_lookup, report.files_read_per_lookup);
    assert_eq!(again.files_read_per_scan, report.files_read_per_scan);

    let table = report.to_string();
    let count = |value: u64| ("count".to_string(), value.to_string());
    let setting = ("setting".to_string(), "150".to_string());
    assert_eq!(row(&table, "deletes "), setting);
    assert_eq!(row(&table, "keys deleted"), count(150));
    assert_eq!(row(&table, "lookups found"), count(report.lookups_found));
    let not_found = count(report.lookups_not_found);
    assert_eq!(row(&table, "lookups not found"), not_found);
    assert_eq!(row(&table, "log written to"), count(450));
}

#[test]
fn a_run_with_four_writers_puts_every_key_once_and_marks_what_depends_on_timing() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let config = Config {
        writers: 4,
        ..small()
    };
    let report = run(&config, folder.path()).expect("run");
    assert_eq!(report.keys_put, 300);
    assert_eq!(report.lookups_found, 60);
    assert_eq!(report.lookups_not_found, 0);
    assert_eq!(report.scan_entries, 100);
    assert!((1..=300).contains(&report.log_written_to));

    let table = report.to_string();
    let count = |value: u64| ("count".to_string(), value.to_string());
    assert_eq!(row(&table, "writer threads").1, "4");
    assert_eq!(row(&table, "keys put"), count(300));
    assert_eq!(row(&table, "lookups found"), count(60));
    assert_eq!(row(&table, "scan entries"), count(100));
    assert_eq!(row(&table, "log written to").0, "by timing");
    assert_eq!(row(&table, "log forced to disk").0, "by timing");
    assert_eq!(row(&table, "bucket files").0, "by timing");
}

#[test]
fn a_run_with_four_readers_finds_every_key_beside_a_writing_thread() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let config = Config {
        readers: 4,
        ..small()
    };
    let report = run(&config, folder.path()).expect("run");
    // The 300 keys, and 300 more beside the lookups.
    assert_eq!(report.keys_put, 600);
    assert_eq!(report.lookups_found, 60);
    assert_eq!(report.lookups_not_found, 0);
    assert_eq!(report.scan_entries, 100);
    assert_eq!(report.log_written_to, 600);
    // The records of the 300 new keys, 33 bytes each, behind the header.
    assert_eq!(report.log_bytes_before_close, 13 + 300 * 33);
    assert_eq!(report.entries_recovered, 0);

    let table = report.to_string();
    let count = |value: u64| ("count".to_string(), value.to_string());
    assert_eq!(row(&table, "reader threads").1, "4");
    assert_eq!(row(&table, "keys put"), count(600));
    assert_eq!(row(&table, "log bytes at close"), count(9_913));
    assert_eq!(row(&table, "entries recovered"), count(0));
    assert!(!table.contains("by timing"));
}

#[test]
fn a_run_with_writers_deletes_and_sync_writes_together_works() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let config = Config {
        writers: 3,
        deletes: 100,
        sync_writes: true,
        readers: 2,
        ..small()
    };
    let report = run(&config, folder.path()).expect("run");
    assert_eq!(report.keys_put, 600);
    assert_eq!(report.keys_deleted, 100);
    assert_eq!(report.lookups_found + report.lookups_not_found, 60);
    assert_eq!(report.scan_entries, 100);
    // 100 deletes and 300 puts from one thread each, one write for each;
    // the 300 puts of the three writers can share writes.
    assert!((401..=700).contains(&report.log_written_to));
    assert_eq!(report.log_forced_to_disk, report.log_written_to);
}

#[test]
fn a_wrong_value_is_refused_by_run_with_a_clear_message() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("store");
    let refused = |config: Config| {
        let error = run(&config, &path).expect_err("a wrong value");
        assert!(matches!(error, Error::BadConfig(_)));
        assert!(!path.exists());
        error.to_string()
    };
    let message = refused(Config {
        deletes: 301,
        ..small()
    });
    assert!(
        message.contains("cannot delete 301 keys of 300"),
        "{message}"
    );
    let message = refused(Config {
        writers: 0,
        ..small()
    });
    assert!(
        message.contains("--writers must be at least 1"),
        "{message}"
    );
    let message = refused(Config {
        readers: pli_bench::MAX_THREADS + 1,
        ..small()
    });
    assert!(message.contains("--readers must not be above 256"));
}

/// Runs the program `pli-bench` itself with these arguments.
fn program(arguments: &[&str]) -> std::process::Output {
    std::process::Command::new(env!("CARGO_BIN_EXE_pli-bench"))
        .args(arguments)
        .output()
        .expect("run pli-bench")
}

#[test]
fn the_program_takes_the_new_options_and_prints_their_rows() {
    let output = program(&[
        "--keys",
        "200",
        "--bucket-capacity",
        "32",
        "--lookups",
        "50",
        "--scans",
        "3",
        "--scan-width",
        "10",
        "--deletes",
        "80",
        "--writers",
        "2",
        "--readers",
        "2",
        "--sync-writes",
    ]);
    assert!(output.status.success(), "{output:?}");
    let table = String::from_utf8(output.stdout).expect("text");
    assert_eq!(table.lines().count(), 36, "{table}");
    let count = |value: u64| ("count".to_string(), value.to_string());
    // Without the two options of the nearest search: 100 searches for 10
    // keys each, in one thread, whatever the writers and the readers are.
    assert_eq!(row(&table, "nearest searches").1, "100");
    assert_eq!(row(&table, "nearest k ").1, "10");
    assert_eq!(row(&table, "nearest keys found"), count(1_000));
    assert_eq!(row(&table, "files per nearest").0, "by timing");
    assert_eq!(row(&table, "deletes ").1, "80");
    assert_eq!(row(&table, "writer threads").1, "2");
    assert_eq!(row(&table, "reader threads").1, "2");
    assert_eq!(row(&table, "keys put"), count(400));
    assert_eq!(row(&table, "keys deleted"), count(80));
    assert_eq!(row(&table, "scan entries"), count(30));
    assert_eq!(row(&table, "log bytes at close"), count(13 + 200 * 33));
    assert_eq!(row(&table, "entries recovered"), count(0));
    let found: u64 = row(&table, "lookups found").1.parse().expect("a number");
    let not_found: u64 = row(&table, "lookups not found").1.parse().expect("number");
    assert_eq!(found + not_found, 50);
    assert_eq!(row(&table, "log written to").0, "by timing");
    assert_eq!(row(&table, "log forced to disk").0, "by timing");
}

#[test]
fn the_program_refuses_a_wrong_value_with_a_clear_message() {
    for (arguments, message) in [
        (vec!["--writers", "0"], "--writers must be at least 1"),
        (
            vec!["--writers", "four"],
            "\"four\" of --writers is not a number",
        ),
        (vec!["--readers", "1000"], "--readers must not be above 256"),
        (
            vec!["--readers", "-1"],
            "\"-1\" of --readers is not a number",
        ),
        (
            vec!["--keys", "10", "--deletes", "11"],
            "cannot delete 11 keys of 10: --deletes must not be above --keys",
        ),
        (vec!["--deletes", "x"], "\"x\" of --deletes is not a number"),
        (vec!["--deletes"], "the option --deletes needs a value"),
        (
            vec!["--nearest", "some"],
            "\"some\" of --nearest is not a number",
        ),
        (vec!["--nearest"], "the option --nearest needs a value"),
        (
            vec!["--nearest-k", "-3"],
            "\"-3\" of --nearest-k is not a number",
        ),
        (vec!["--nearest-k", "0"], "--nearest-k must be at least 1"),
        (
            vec!["--key-type", "text", "--nearest", "5"],
            "the nearest search needs number keys",
        ),
        (
            vec!["--key-type"],
            "--key-type has no key type after it: it takes u64, i64, float or text",
        ),
        (
            vec!["--key-type", "string"],
            "unknown key type \"string\": --key-type takes u64, i64, float or text",
        ),
        (
            vec![
                "--key-type",
                "float",
                "--pattern",
                "drifting",
                "--keys",
                "90071992547395",
            ],
            "the numbers from 2^53 = 9007199254740992 on are not all exact as an f64",
        ),
    ] {
        let output = program(&arguments);
        assert_eq!(output.status.code(), Some(2), "{arguments:?}");
        assert!(output.stdout.is_empty(), "{arguments:?}");
        let said = String::from_utf8(output.stderr).expect("text");
        assert!(said.contains(message), "{arguments:?}: {said}");
    }
}

#[test]
fn a_run_with_sync_writes_reports_one_forcing_of_the_log_for_every_put() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let config = Config {
        keys: 120,
        bucket_capacity: 50,
        lookups: 10,
        scans: 2,
        scan_width: 5,
        sync_writes: true,
        ..Config::default()
    };
    let report = run(&config, folder.path()).expect("run");
    assert!(report.config.sync_writes);
    assert_eq!(report.keys_put, 120);
    assert_eq!(report.log_forced_to_disk, 120);
    assert_eq!(report.lookups_found, 10);
    assert_eq!(report.scan_entries, 10);

    let table = report.to_string();
    let value_of = |measure: &str| {
        let line = table.lines().find(|line| line.contains(measure));
        let line = line.unwrap_or_else(|| panic!("no row {measure}"));
        line.split_whitespace().last().expect("a value").to_string()
    };
    assert_eq!(value_of("sync writes"), "on");
    assert_eq!(value_of("log forced to disk"), "120");
}

#[test]
fn a_second_run_on_the_same_folder_is_refused() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let config = Config {
        keys: 10,
        ..Config::default()
    };
    run(&config, folder.path()).expect("the first run");
    assert!(matches!(
        run(&config, folder.path()),
        Err(Error::FolderNotEmpty)
    ));
}

#[test]
fn the_public_key_generator_gives_the_keys_a_run_puts() {
    use pli_local::{Interval, Store};

    for pattern in Pattern::ALL {
        let keys = pli_bench::keys(pattern, 200, 5);
        assert_eq!(keys.len(), 200, "{pattern}");
        // The same pattern, count and seed give the same keys.
        assert_eq!(keys, pli_bench::keys(pattern, 200, 5), "{pattern}");
        assert_ne!(keys, pli_bench::keys(pattern, 200, 6), "{pattern}");

        // They are the keys of a run with that pattern, count and seed.
        let folder = tempfile::tempdir().expect("a temporary folder");
        let config = Config {
            keys: 200,
            pattern,
            seed: 5,
            ..Config::default()
        };
        run(&config, folder.path()).expect("run");
        let store = Store::open_existing(folder.path()).expect("the store of the run");
        let everything = Interval::new(0, u64::MAX).expect("a range");
        let stored: Vec<u64> = store
            .scan(everything)
            .expect("scan")
            .into_iter()
            .map(|(key, _)| key)
            .collect();
        let mut sorted = keys;
        sorted.sort_unstable();
        assert_eq!(stored, sorted, "{pattern}");
    }
}

#[test]
fn the_program_takes_each_key_type_and_prints_its_row() {
    let small = [
        "--keys",
        "200",
        "--bucket-capacity",
        "32",
        "--lookups",
        "50",
        "--scans",
        "3",
        "--scan-width",
        "10",
        "--deletes",
        "80",
    ];
    let table_of = |more: &[&str]| {
        let output = program(&[&small[..], more].concat());
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).expect("text")
    };
    // Without the option the keys are u64.
    let plain = table_of(&[]);
    assert_eq!(row(&plain, "key type"), ("setting".into(), "u64".into()));
    assert_eq!(plain.lines().count(), 36, "{plain}");
    for name in ["u64", "i64", "float", "text"] {
        let table = table_of(&["--key-type", name]);
        assert_eq!(row(&table, "key type"), ("setting".into(), name.into()));
        // Every count that does not hold the bytes of a key is the same,
        // but for the two of the nearest searches with text keys, which
        // have no nearest search.
        let of_nearest = |row: &str| name == "text" && row.contains("nearest");
        for (of_type, of_u64) in table.lines().zip(plain.lines()) {
            if of_type.starts_with("count")
                && !of_type.contains("bytes on disk")
                && !of_nearest(of_type)
            {
                assert_eq!(of_type, of_u64, "{name}");
            }
        }
        // 100 searches for 10 keys each on number keys, none on text keys.
        let searches = if name == "text" { 0 } else { 100 };
        let setting = ("setting".into(), searches.to_string());
        assert_eq!(row(&table, "nearest searches"), setting, "{name}");
        let found = ("count".into(), (searches * 10).to_string());
        assert_eq!(row(&table, "nearest keys found"), found, "{name}");
        let bytes = |table: &str| row(table, "bytes on disk").1.parse::<u64>().expect("bytes");
        if name == "text" {
            assert!(bytes(&table) > bytes(&plain));
        } else {
            assert_eq!(bytes(&table), bytes(&plain), "{name}");
        }
    }
}

#[test]
fn the_program_takes_the_options_of_the_nearest_search_and_prints_their_rows() {
    let table_of = |more: &[&str]| {
        let small = ["--keys", "200", "--bucket-capacity", "32", "--pattern"];
        let output = program(&[&small[..], more].concat());
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).expect("text")
    };
    let count = |value: &str| ("count".to_string(), value.to_string());
    for pattern in ["sequential", "random", "drifting"] {
        let table = table_of(&[pattern, "--nearest", "20", "--nearest-k", "3"]);
        assert_eq!(row(&table, "nearest searches").1, "20", "{pattern}");
        assert_eq!(row(&table, "nearest k ").1, "3", "{pattern}");
        assert_eq!(row(&table, "nearest keys found"), count("60"));
        let (kind, files) = row(&table, "files per nearest");
        assert_eq!(kind, "count", "{pattern}");
        assert!(files.parse::<f64>().expect("a number") >= 1.0, "{files}");
        let (kind, time) = row(&table, "average nearest (us)");
        assert_eq!(kind, "timing", "{pattern}");
        assert!(time.parse::<f64>().expect("a number") >= 0.0, "{time}");

        // The same options make the same searches, and another seed others.
        let again = table_of(&[pattern, "--nearest", "20", "--nearest-k", "3"]);
        assert_eq!(row(&again, "files per nearest").1, files, "{pattern}");

        // No search, and a count of 0 in both rows.
        let table = table_of(&[pattern, "--nearest", "0"]);
        assert_eq!(row(&table, "nearest searches").1, "0", "{pattern}");
        assert_eq!(row(&table, "nearest keys found"), count("0"));
        assert_eq!(row(&table, "files per nearest"), count("0.000"));
    }
}
