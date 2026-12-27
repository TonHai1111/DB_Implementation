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
    };
    let report: Report = run(&config, &folder.path().join("store")).expect("run");
    assert_eq!(report.config.pattern, Pattern::Random);
    assert_eq!(report.keys_put, 300);
    assert_eq!(report.lookups_found, 30);
    assert_eq!(report.scan_entries, 100);
    assert_eq!(report.bucket_files, 6);

    let table = report.to_string();
    assert_eq!(table.lines().count(), 17);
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
    assert_eq!(row("bucket files"), "6");
    assert_eq!(row("bytes on disk"), report.bytes_on_disk.to_string());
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
