//! The real program `pli-compare`, run as a process: its output, its error
//! output and its exit code.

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
    assert_eq!(lines.len(), 10, "{output}");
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
        "scan 4 (us)",
        "scan 25 (us)",
        "keys put",
        "lookups found",
        "lookups not found",
        "scan 4 entries",
        "scan 25 entries",
    ] {
        assert!(lines[5].contains(heading), "{heading}: {output}");
    }
    // Each row: the name, four timings, and the exact counts: 300 keys, 20
    // lookups of each kind, and 5 scans of 4 and of 25 entries.
    for (row, name) in lines[7..].iter().zip(["pli", "memory", "redb"]) {
        let cells: Vec<&str> = row.split_whitespace().collect();
        assert_eq!(cells.len(), 10, "{output}");
        assert_eq!(cells[0], name);
        assert_eq!(cells[5..], ["300", "20", "20", "20", "125"]);
    }
    // The folder that was named is kept, with the store of this project.
    assert!(base.join("pli").join("store-list").is_file());
    // So is the folder of redb, with its one file.
    assert!(base.join("redb").join("store.redb").is_file());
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
        "--help",
    ] {
        assert!(usage.contains(option), "{option}");
    }
    assert!(usage.contains("[pli,memory,redb]"), "{usage}");
}

#[test]
fn an_unknown_store_name_is_one_line_on_the_error_output_and_the_exit_code_is_2() {
    let run = pli_compare(&["--stores", "pli,leveldb"]);
    assert_eq!(run.status.code(), Some(2));
    assert_eq!(text(&run.stdout), "");
    assert_eq!(
        text(&run.stderr),
        "pli-compare: unknown store \"leveldb\": use pli or memory or redb or faulty\n"
    );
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
    assert_eq!(cells[cells.len() - 4..], ["100", "5", "5", "10"]);
}
