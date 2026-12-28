//! The real program `pli-compare`, run as a process: its output, its error
//! output and its exit code.

use std::fs;
use std::path::Path;
use std::process::{Command, Output};

/// Runs the program `pli-compare` with these arguments and waits for its
/// end.
fn pli_compare(arguments: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_pli-compare"))
        .args(arguments)
        .output()
        .expect("run the program pli-compare")
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8(bytes.to_vec()).expect("text")
}

/// The cells of one line of the table, which are two spaces or more apart.
fn cells(line: &str) -> Vec<&str> {
    line.split("  ")
        .map(str::trim)
        .filter(|cell| !cell.is_empty())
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

/// The names of what is in `folder`, sorted.
fn names_in(folder: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(folder)
        .expect("read the folder")
        .map(|entry| entry.expect("an entry").file_name())
        .map(|name| name.to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// Whether this system gives the bytes written and the memory of a process:
/// Linux, when the two files can be read.
fn the_system_measures() -> bool {
    cfg!(target_os = "linux")
        && fs::read_to_string("/proc/self/io").is_ok_and(|text| text.contains("wchar:"))
        && fs::read_to_string("/proc/self/status").is_ok_and(|text| text.contains("VmHWM:"))
}

#[test]
fn a_small_run_with_the_three_stores_prints_their_settings_and_one_row_for_each() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let base = folder.path().join("run");
    let run = pli_compare(&[
        "--stores",
        "pli,memory,redb",
        "--keys",
        "300",
        "--pattern",
        "drifting",
        "--seed",
        "3",
        "--value-size",
        "32",
        "--lookups",
        "40",
        "--scans",
        "5",
        "--scan-widths",
        "4,25",
        "--bucket-capacity",
        "32",
        "--open-buckets",
        "4",
        "--folder",
        base.to_str().expect("a path that is text"),
    ]);
    assert_eq!(text(&run.stderr), "");
    assert_eq!(run.status.code(), Some(0));
    let output = text(&run.stdout);
    let lines: Vec<&str> = output.lines().collect();
    assert_eq!(lines.len(), 14, "{output}");
    assert_eq!(
        lines[0],
        "workload: pattern drifting, keys 300, seed 3, value size 32, lookups 40, \
         scans 5 of each width, scan widths 4,25"
    );
    assert!(
        lines[1].starts_with("settings of pli: bucket capacity 32, open buckets 4,"),
        "{output}"
    );
    assert!(lines[2].starts_with("settings of memory: "), "{output}");
    assert!(lines[3].starts_with("settings of redb: redb "), "{output}");
    assert_eq!(lines[4], "");
    for heading in [
        "store",
        "puts/s",
        "lookups/s",
        "found median (us)",
        "found 99 in 100 (us)",
        "found longest (us)",
        "not found median (us)",
        "not found 99 in 100 (us)",
        "not found longest (us)",
        "scan 4 (us)",
        "scan 4 median (us)",
        "scan 4 99 in 100 (us)",
        "scan 4 longest (us)",
        "scan 25 (us)",
        "scan 25 median (us)",
        "scan 25 99 in 100 (us)",
        "scan 25 longest (us)",
        "keys put",
        "lookups found",
        "lookups not found",
        "scan 4 entries",
        "scan 25 entries",
    ] {
        assert!(lines[5].contains(heading), "{heading}: {output}");
    }
    let headings = cells(lines[5]);
    assert_eq!(
        headings[17..20],
        [
            "bytes on disk",
            "written per stored byte",
            "most memory (KiB)"
        ]
    );
    // Each store ran in a process of its own, and there is one row for
    // each: the name, sixteen timings, what was measured from the system,
    // and the exact counts: 300 keys, 20 lookups of each kind, 5 scans of
    // 4 and of 25 entries, and the times that were measured: one for each
    // lookup and each scan.
    for (row, name) in lines[7..10].iter().zip(["pli", "memory", "redb"]) {
        let cells = cells(row);
        assert_eq!(cells.len(), 29, "{output}");
        assert_eq!(cells[0], name);
        assert_eq!(
            cells[20..],
            ["300", "20", "20", "20", "125", "20", "20", "5", "5"]
        );
        // The spreads came through the result file of the process: each
        // has its three times, in order. The first of the lookups is at 3,
        // and that of a width comes after the average of the width.
        for first in [3, 6, 10, 14] {
            assert!(headings[first].ends_with(" median (us)"), "{output}");
            let times: Vec<f64> = cells[first..first + 3]
                .iter()
                .map(|cell| cell.parse().expect("a time"))
                .collect();
            assert!(times[0] <= times[1], "{name}, {}", headings[first]);
            assert!(times[1] <= times[2], "{name}, {}", headings[first]);
        }
        // The bytes on disk are the sizes of the files in the folder of
        // the store, which was kept.
        let on_disk = sizes_of_files(&base.join(name));
        assert_eq!(cells[17], on_disk.to_string(), "{name}: {output}");
        // 300 keys of 8 bytes with values of 32 bytes.
        let stored = 300 * (8 + 32);
        if name == "memory" {
            assert_eq!(on_disk, 0);
        } else {
            assert!(on_disk >= stored, "{name}: {on_disk}");
        }
        if the_system_measures() {
            // The process of the plain map wrote nothing while it loaded.
            // A store on disk wrote every byte it was given at least once.
            let written: f64 = cells[18].parse().expect("a number");
            if name == "memory" {
                assert_eq!(cells[18], "0.00");
            } else {
                assert!(written >= 1.0, "{name}: {output}");
            }
            let memory: u64 = cells[19].parse().expect("a number");
            assert!(memory > 0, "{name}: {output}");
        } else {
            // Never a made-up number.
            assert_eq!(cells[18..20], ["not measured", "not measured"], "{output}");
        }
    }
    // Under the table: which numbers are timings, which are measured from
    // the system and which are exact counts.
    assert_eq!(lines[10], "");
    assert_eq!(
        lines[11],
        "timings, which change from run to run: puts/s, lookups/s, \
         found median (us), found 99 in 100 (us), found longest (us), \
         not found median (us), not found 99 in 100 (us), not found longest (us), \
         scan 4 (us), scan 4 median (us), scan 4 99 in 100 (us), scan 4 longest (us), \
         scan 25 (us), scan 25 median (us), scan 25 99 in 100 (us), scan 25 longest (us)"
    );
    assert_eq!(
        lines[12],
        "measured from the system: bytes on disk, written per stored byte, most memory (KiB)"
    );
    assert_eq!(
        lines[13],
        "exact counts, the same in every run: keys put, lookups found, lookups not found, \
         scan 4 entries, scan 25 entries, found times, not found times, scan 4 times, \
         scan 25 times"
    );
    // Each store has its two folders, and no result file is left.
    assert_eq!(
        names_in(&base),
        [
            "memory",
            "memory-check",
            "pli",
            "pli-check",
            "redb",
            "redb-check"
        ]
    );
    // The folder that was named is kept, with the store of this project.
    assert!(base.join("pli").join("store-list").is_file());
    // So is the folder of redb, with its one file.
    assert!(base.join("redb").join("store.redb").is_file());
}

#[test]
fn a_store_whose_process_fails_is_reported_as_failed_and_the_others_are_reported() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let base = folder.path().join("run");
    // The folder of the plain map holds something already. Its process
    // refuses it and fails; the processes of the other stores do not.
    fs::create_dir_all(base.join("memory")).expect("a folder");
    fs::write(base.join("memory").join("left"), "over").expect("write");
    let run = pli_compare(&[
        "--stores",
        "pli,memory,redb",
        "--keys",
        "100",
        "--lookups",
        "10",
        "--scans",
        "2",
        "--scan-widths",
        "5",
        "--bucket-capacity",
        "16",
        "--folder",
        base.to_str().expect("a path that is text"),
    ]);
    assert_eq!(run.status.code(), Some(1));
    let result = "1 store failed: memory";
    assert_eq!(text(&run.stderr), format!("pli-compare: {result}\n"));
    let output = text(&run.stdout);
    let lines: Vec<&str> = output.lines().collect();
    assert_eq!(lines.len(), 16, "{output}");
    let headings = cells(lines[5]);
    // The stores before and after the one that failed are in the table
    // with their numbers.
    for (row, name) in [(lines[7], "pli"), (lines[9], "redb")] {
        let cells = cells(row);
        assert_eq!(cells.len(), headings.len(), "{output}");
        assert_eq!(cells[0], name);
        assert_eq!(
            cells[cells.len() - 7..],
            ["100", "5", "5", "10", "5", "5", "2"]
        );
        assert_eq!(cells[13], sizes_of_files(&base.join(name)).to_string());
    }
    // The row of the store that failed says so, with the reason.
    let failed = cells(lines[8]);
    assert_eq!(failed.len(), 2, "{output}");
    assert_eq!(failed[0], "memory");
    assert!(
        failed[1].starts_with("failed: its process ended with the exit code 1: the folder "),
        "{output}"
    );
    assert!(
        failed[1].ends_with("is not empty: every store of a run needs a new folder"),
        "{output}"
    );
    assert_eq!(lines[14], "");
    assert_eq!(lines[15], format!("result: {result}"));
    // What was in the folder is still there, and nothing else.
    assert_eq!(names_in(&base.join("memory")), ["left"]);
}

#[test]
fn in_one_process_the_bytes_written_and_the_memory_are_not_measured() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let base = folder.path().join("run");
    let run = pli_compare(&[
        "--in-process",
        "--keys",
        "100",
        "--lookups",
        "10",
        "--scans",
        "2",
        "--scan-widths",
        "5",
        "--bucket-capacity",
        "16",
        "--folder",
        base.to_str().expect("a path that is text"),
    ]);
    assert_eq!(text(&run.stderr), "");
    assert_eq!(run.status.code(), Some(0));
    let output = text(&run.stdout);
    let lines: Vec<&str> = output.lines().collect();
    // The stores of the default list: RocksDB is the fourth of a program
    // built with it. The rows come after the workload, a line of settings
    // for each store, an empty line, the headings and the dashes.
    #[cfg(not(feature = "rocksdb"))]
    let stores = ["pli", "memory", "redb"];
    #[cfg(feature = "rocksdb")]
    let stores = ["pli", "memory", "redb", "rocksdb"];
    let first = stores.len() + 4;
    assert_eq!(lines[first + stores.len()], "", "{output}");
    for (row, name) in lines[first..first + stores.len()].iter().zip(stores) {
        let cells = cells(row);
        assert_eq!(cells.len(), 23, "{output}");
        assert_eq!(cells[0], name);
        assert_eq!(cells[13], sizes_of_files(&base.join(name)).to_string());
        assert_eq!(cells[14..16], ["not measured", "not measured"], "{output}");
    }
}

#[test]
fn help_prints_the_usage_text_with_every_option() {
    let help = pli_compare(&["--help"]);
    assert_eq!(help.status.code(), Some(0));
    assert_eq!(text(&help.stderr), "");
    let usage = text(&help.stdout);
    assert!(usage.starts_with("Usage: pli-compare "), "{usage}");
    for option in [
        "--stores",
        "--check-keys",
        "--keys",
        "--pattern",
        "--seed",
        "--value-size",
        "--lookups",
        "--scans",
        "--scan-widths",
        "--folder",
        "--bucket-capacity",
        "--open-buckets",
        "--in-process",
        "--result-file",
        "--help",
    ] {
        assert!(usage.contains(option), "{option}");
    }
    // The default list has RocksDB when the program is built with it.
    #[cfg(not(feature = "rocksdb"))]
    assert!(usage.contains("[pli,memory,redb]"), "{usage}");
    #[cfg(feature = "rocksdb")]
    assert!(usage.contains("[pli,memory,redb,rocksdb]"), "{usage}");
}

#[test]
fn an_unknown_store_name_is_one_line_on_the_error_output_and_the_exit_code_is_2() {
    let run = pli_compare(&["--stores", "pli,leveldb"]);
    assert_eq!(run.status.code(), Some(2));
    assert_eq!(text(&run.stdout), "");
    #[cfg(not(feature = "rocksdb"))]
    let names = "pli or memory or redb or faulty";
    #[cfg(feature = "rocksdb")]
    let names = "pli or memory or redb or rocksdb or faulty";
    assert_eq!(
        text(&run.stderr),
        format!("pli-compare: unknown store \"leveldb\": use {names}\n")
    );
}

/// The program without RocksDB knows the name, and says how to get it.
#[cfg(not(feature = "rocksdb"))]
#[test]
fn the_store_rocksdb_in_a_program_built_without_it_is_one_line_and_the_exit_code_is_2() {
    let run = pli_compare(&["--stores", "pli,rocksdb"]);
    assert_eq!(run.status.code(), Some(2));
    assert_eq!(text(&run.stdout), "");
    assert_eq!(
        text(&run.stderr),
        "pli-compare: the store \"rocksdb\" is not in this program, which was built without \
         RocksDB: build it with cargo build --release -p pli-compare --features rocksdb\n"
    );
}

/// The program with RocksDB: the default list has four stores, each in a
/// process of its own, and all four agree.
#[cfg(feature = "rocksdb")]
#[test]
fn the_default_stores_of_a_program_built_with_rocksdb_are_four_and_all_agree() {
    let run = pli_compare(&[
        "--keys",
        "300",
        "--lookups",
        "20",
        "--scans",
        "3",
        "--scan-widths",
        "5,50",
        "--value-size",
        "16",
        "--bucket-capacity",
        "16",
        "--check-keys",
        "100",
    ]);
    assert_eq!(text(&run.stderr), "");
    assert_eq!(run.status.code(), Some(0));
    let output = text(&run.stdout);
    let lines: Vec<&str> = output.lines().collect();
    assert!(
        lines[4].starts_with("settings of rocksdb: RocksDB "),
        "{output}"
    );
    assert_eq!(lines[5], "");
    let counts = |row: &str| -> Vec<String> {
        let cells: Vec<&str> = row.split_whitespace().collect();
        cells[cells.len() - 9..]
            .iter()
            .map(|cell| cell.to_string())
            .collect()
    };
    for (row, name) in lines[8..12]
        .iter()
        .zip(["pli", "memory", "redb", "rocksdb"])
    {
        assert!(row.starts_with(&format!("{name} ")), "{output}");
        assert_eq!(
            counts(row),
            ["300", "10", "10", "15", "150", "10", "10", "3", "3"],
            "{output}"
        );
    }
    assert_eq!(lines[12], "");
    assert!(!output.contains("left out"), "{output}");
    assert!(!output.contains("failed"), "{output}");
}

#[test]
fn a_wrong_option_and_a_wrong_value_have_the_exit_code_2_too() {
    for arguments in [
        vec!["--speed", "5"],
        vec!["--keys", "many"],
        vec!["--scan-widths", "10,wide"],
        vec!["--keys"],
    ] {
        let run = pli_compare(&arguments);
        assert_eq!(run.status.code(), Some(2), "{arguments:?}");
        assert_eq!(text(&run.stdout), "", "{arguments:?}");
        let message = text(&run.stderr);
        assert!(message.starts_with("pli-compare: "), "{message}");
        assert_eq!(message.lines().count(), 1, "{message}");
    }
}

#[test]
fn a_store_that_differs_from_the_plain_map_is_left_out_and_the_exit_code_is_1() {
    let run = pli_compare(&[
        "--stores",
        "memory,faulty",
        "--check-keys",
        "20",
        "--keys",
        "100",
        "--lookups",
        "10",
        "--scans",
        "2",
        "--scan-widths",
        "5",
    ]);
    assert_eq!(run.status.code(), Some(1));
    assert_eq!(
        text(&run.stderr),
        "pli-compare: 1 store was left out because its answers differ from the plain map: \
         faulty\n"
    );
    let output = text(&run.stdout);
    assert!(
        output.contains("the store faulty differs from the plain map: get of the key "),
        "{output}"
    );
    assert!(
        output.contains("\nfaulty  left out: its answers differ from the plain map\n"),
        "{output}"
    );
    let memory = output
        .lines()
        .find(|line| line.starts_with("memory "))
        .expect("the row of memory");
    let cells: Vec<&str> = memory.split_whitespace().collect();
    assert_eq!(
        cells[cells.len() - 7..],
        ["100", "5", "5", "10", "5", "5", "2"]
    );
}
