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

    let table = report.to_string();
    assert_eq!(table.lines().count(), 21);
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
