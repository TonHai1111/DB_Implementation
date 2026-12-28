//! The stores must agree: a small run of the comparison program with this
//! project's store, the plain map and the store that answers wrongly on
//! purpose, through the library function of `pli-compare`, on a temporary
//! folder.
//!
//! Before a store is timed, its answers to a fixed workload are compared
//! with those of a plain map. The faulty store returns a wrong value for
//! the first key that is put, so it must be left out, with a message that
//! names the operation and the key. The other two must be in the table
//! with their exact counts, and the result must say that one store was
//! left out.

use std::fs;

use pli_bench::Pattern;

const SEED: u64 = 23;
const CHECK_KEYS: usize = 300;
const KEYS: u64 = 500;
/// So small that the check and the run write bucket files.
const BUCKET_CAPACITY: u64 = 32;
const LOOKUPS: u64 = 60;
const SCANS: u64 = 8;
const SCAN_WIDTH: u64 = 25;

/// The cells of one line of the table. Two spaces or more stand between two
/// columns, and a heading has single spaces inside.
fn cells(line: &str) -> Vec<String> {
    line.split("  ")
        .map(str::trim)
        .filter(|cell| !cell.is_empty())
        .map(String::from)
        .collect()
}

#[test]
fn a_store_that_answers_wrongly_is_left_out_and_the_others_are_reported() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let base = folder.path().join("run");
    let arguments: Vec<String> = [
        "--in-process",
        "--stores",
        "pli,faulty,memory",
        "--check-keys",
        &CHECK_KEYS.to_string(),
        "--keys",
        &KEYS.to_string(),
        "--pattern",
        "random",
        "--seed",
        &SEED.to_string(),
        "--value-size",
        "24",
        "--lookups",
        &LOOKUPS.to_string(),
        "--scans",
        &SCANS.to_string(),
        "--scan-widths",
        &SCAN_WIDTH.to_string(),
        "--bucket-capacity",
        &BUCKET_CAPACITY.to_string(),
        "--open-buckets",
        "4",
        "--folder",
        base.to_str().expect("a path that is text"),
    ]
    .map(String::from)
    .to_vec();

    let (mut output, mut error_output) = (Vec::new(), Vec::new());
    let code = pli_compare::run(&arguments, &mut output, &mut error_output);
    let output = String::from_utf8(output).expect("text");
    let error_output = String::from_utf8(error_output).expect("text");

    // The result: one store was left out, on both outputs, and the exit
    // code is 1.
    let result = "1 store was left out because its answers differ from the plain map: faulty";
    assert_eq!(code, 1, "{output}");
    assert_eq!(error_output, format!("pli-compare: {result}\n"));
    assert_eq!(output.lines().last(), Some(&*format!("result: {result}")));

    // The message names the store, the operation and the key, and shows
    // both answers. The keys of the check are those of the random pattern
    // for the seed, and the faulty store is wrong for the first of them.
    let wrong_key = pli_bench::keys(Pattern::Random, CHECK_KEYS, SEED)[0];
    let message =
        format!("the store faulty differs from the plain map: get of the key {wrong_key}\n");
    let after = output.split(&message).nth(1).expect(&message);
    let mut answers = after.lines();
    let of_map = answers.next().expect("the answer of the plain map");
    let of_faulty = answers.next().expect("the answer of the faulty store");
    let of_map = of_map.strip_prefix("  the plain map: a value of ");
    let of_faulty = of_faulty.strip_prefix("  faulty:        a value of ");
    assert!(of_map.is_some() && of_faulty.is_some(), "{output}");
    assert_ne!(of_map, of_faulty, "{output}");
    // No other store differs.
    assert_eq!(output.matches("differs from the plain map").count(), 1);

    // The table: the three stores in the order of --stores. The faulty
    // one has no numbers; the other two have every exact count.
    let mut lines = output.lines().skip_while(|line| !line.starts_with("store"));
    let headings = cells(lines.next().expect("the line of headings"));
    lines.next().expect("the line of dashes");
    let rows: Vec<Vec<String>> = lines.take(3).map(cells).collect();
    let names: Vec<&str> = rows.iter().map(|row| row[0].as_str()).collect();
    assert_eq!(names, ["pli", "faulty", "memory"], "{output}");
    assert_eq!(
        rows[1][1..],
        ["left out: its answers differ from the plain map"],
        "{output}"
    );
    let expected = [
        ("keys put", KEYS),
        ("lookups found", LOOKUPS / 2),
        ("lookups not found", LOOKUPS / 2),
        (&*format!("scan {SCAN_WIDTH} entries"), SCANS * SCAN_WIDTH),
    ];
    for row in [&rows[0], &rows[2]] {
        assert_eq!(row.len(), headings.len(), "{output}");
        for (heading, count) in &expected {
            let column = headings
                .iter()
                .position(|name| name == heading)
                .expect("the column");
            assert_eq!(row[column], count.to_string(), "{}: {heading}", row[0]);
        }
    }

    // Each store was checked in a folder of its own, and the two that
    // agreed were timed in another. The faulty store was not timed.
    let bucket_files = |name: &str| {
        fs::read_dir(base.join(name))
            .expect("read the folder")
            .map(|entry| entry.expect("an entry").file_name())
            .filter(|name| name.to_string_lossy().starts_with("bucket-"))
            .count() as u64
    };
    assert!(bucket_files("pli-check") >= CHECK_KEYS as u64 / BUCKET_CAPACITY);
    assert!(bucket_files("pli") >= KEYS / BUCKET_CAPACITY);
    assert!(base.join("memory-check").is_dir());
    assert!(base.join("memory").is_dir());
    assert!(base.join("faulty-check").is_dir());
    assert!(!base.join("faulty").exists());
}

#[test]
fn stores_that_agree_are_all_timed_and_the_exit_code_is_0() {
    let arguments: Vec<String> = [
        "--in-process",
        "--stores",
        "pli,memory,redb",
        "--check-keys",
        "300",
        "--keys",
        "500",
        "--bucket-capacity",
        "32",
        "--lookups",
        "60",
        "--scans",
        "8",
        "--scan-widths",
        "25",
    ]
    .map(String::from)
    .to_vec();
    let (mut output, mut error_output) = (Vec::new(), Vec::new());
    let code = pli_compare::run(&arguments, &mut output, &mut error_output);
    let output = String::from_utf8(output).expect("text");
    assert_eq!(String::from_utf8(error_output).expect("text"), "");
    assert_eq!(code, 0);
    assert!(!output.contains("left out"), "{output}");
    assert!(!output.contains("differs"), "{output}");
    assert!(output.lines().any(|line| line.starts_with("pli ")));
    assert!(output.lines().any(|line| line.starts_with("memory ")));
    assert!(output.lines().any(|line| line.starts_with("redb ")));
}
