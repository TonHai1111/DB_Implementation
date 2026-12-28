//! The command-line program `pli`, end to end: a whole session on a
//! temporary folder through the library function of `pli-cli`, every
//! command in its own run, as a person at a terminal would type them. Then
//! one byte of a bucket file is damaged, and `check` reports it.

use std::fs;
use std::path::Path;

/// Runs `pli` with these arguments: the exit code, the output and the
/// error output.
fn pli(arguments: &[&str]) -> (u8, String, String) {
    let arguments: Vec<String> = arguments.iter().map(|word| word.to_string()).collect();
    let (mut output, mut error_output) = (Vec::new(), Vec::new());
    let code = pli_cli::run(&arguments, &mut output, &mut error_output);
    (
        code,
        String::from_utf8(output).expect("text"),
        String::from_utf8(error_output).expect("text"),
    )
}

/// Runs a command that must do its work and print nothing on the error
/// output. Returns what it printed.
fn done(arguments: &[&str]) -> String {
    let (code, output, error_output) = pli(arguments);
    assert_eq!((code, error_output.as_str()), (0, ""), "{arguments:?}");
    output
}

/// The name and the bytes of every file in the folder, sorted by name.
fn contents(folder: &Path) -> Vec<(String, Vec<u8>)> {
    let mut files: Vec<(String, Vec<u8>)> = fs::read_dir(folder)
        .expect("read the folder")
        .map(|entry| entry.expect("a folder entry"))
        .map(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            (name, fs::read(entry.path()).expect("read a file"))
        })
        .collect();
    files.sort();
    files
}

/// The number in the line of `stats` with this name.
fn stat(stats: &str, name: &str) -> u64 {
    let line = stats
        .lines()
        .find_map(|line| line.strip_prefix(&format!("{name}: ")))
        .unwrap_or_else(|| panic!("no line {name:?} in {stats:?}"));
    line.parse().expect("a number")
}

#[test]
fn a_whole_session_and_a_check_of_a_damaged_store() {
    let temporary = tempfile::tempdir().expect("a temporary folder");
    // The folder is not there yet: the first put makes the store.
    let folder = temporary.path().join("store");
    let store = folder.to_str().expect("a path that is text");

    // No command but put and delete makes a store.
    for arguments in [
        vec!["get", store, "1"],
        vec!["scan", store, "0", "9"],
        vec!["stats", store],
        vec!["check", store],
    ] {
        let (code, output, error_output) = pli(&arguments);
        assert_eq!((code, output.as_str()), (2, ""), "{arguments:?}");
        assert!(error_output.contains("there is no store"), "{error_output}");
    }
    assert!(!folder.exists());

    // Puts and gets.
    let highest = "18446744073709551615";
    for (key, value) in [
        ("20", "twenty"),
        ("10", "ten"),
        ("30", "thirty"),
        ("0", "zero"),
        (highest, "the highest key"),
        ("40", "forty"),
    ] {
        assert_eq!(done(&["put", store, key, value]), "");
    }
    assert_eq!(done(&["get", store, "10"]), "ten\n");
    assert_eq!(done(&["get", store, "0"]), "zero\n");
    assert_eq!(done(&["get", store, highest]), "the highest key\n");
    assert_eq!(
        pli(&["get", store, "11"]),
        (1, String::new(), String::new())
    );

    // A key put again, and a delete.
    done(&["put", store, "20", "twenty, again"]);
    assert_eq!(done(&["get", store, "20"]), "twenty, again\n");
    assert_eq!(done(&["delete", store, "30"]), "");
    assert_eq!(
        pli(&["get", store, "30"]),
        (1, String::new(), String::new())
    );

    // Scans.
    assert_eq!(
        done(&["scan", store, "0", highest]),
        "0\tzero\n\
         10\tten\n\
         20\ttwenty, again\n\
         40\tforty\n\
         18446744073709551615\tthe highest key\n"
    );
    assert_eq!(
        done(&["scan", store, "10", "30"]),
        "10\tten\n20\ttwenty, again\n"
    );
    assert_eq!(done(&["scan", store, "21", "39"]), "");

    // A value that is not text, given and read with --hex.
    assert_eq!(done(&["put", "--hex", store, "50", "00ff80"]), "");
    assert_eq!(done(&["get", "--hex", store, "50"]), "00ff80\n");
    assert_eq!(done(&["get", "--hex", store, "10"]), "74656e\n");
    assert_eq!(
        done(&["scan", "--hex", store, "40", "50"]),
        "40\t666f727479\n50\t00ff80\n"
    );
    // Without --hex it is refused, by get and by a scan that meets it.
    for arguments in [vec!["get", store, "50"], vec!["scan", store, "0", highest]] {
        let (code, output, error_output) = pli(&arguments);
        assert_eq!((code, output.as_str()), (2, ""), "{arguments:?}");
        assert!(error_output.contains("--hex"), "{error_output}");
    }

    // An error changes nothing and has the exit code 2.
    let (code, output, error_output) = pli(&["put", store, "sixty", "60"]);
    assert_eq!((code, output.as_str()), (2, ""));
    assert_eq!(error_output.lines().count(), 1, "{error_output}");

    // Stats: 9 writes, each closed into its own bucket file.
    let stats = done(&["stats", store]);
    assert_eq!(stats.lines().count(), 6, "{stats}");
    assert_eq!(stat(&stats, "bucket files"), 9);
    assert_eq!(stat(&stats, "open buckets"), 1);
    assert_eq!(stat(&stats, "entries in memory"), 0);
    assert_eq!(stat(&stats, "next sequence number"), 10);
    let files = contents(&folder);
    let bytes: usize = files.iter().map(|(_, bytes)| bytes.len()).sum();
    assert_eq!(stat(&stats, "bytes on disk"), bytes as u64);
    let log = fs::metadata(folder.join("store-log")).expect("the log");
    assert_eq!(stat(&stats, "log bytes"), log.len());

    // Check on the sound store: it says so, and changes nothing.
    let before = contents(&folder);
    assert_eq!(
        done(&["check", store]),
        "the store is sound: no problem found\n"
    );
    assert_eq!(contents(&folder), before);

    // One damaged byte in a bucket file: the last byte of the value of the
    // key 10, which is the byte before the four of the checksum.
    let damaged = folder.join("bucket-000002");
    let mut bytes = fs::read(&damaged).expect("read the bucket file");
    let last_of_value = bytes.len() - 5;
    assert_eq!(bytes[last_of_value], b'n');
    bytes[last_of_value] ^= 0x01;
    fs::write(&damaged, bytes).expect("write the bucket file");

    let before = contents(&folder);
    let (code, output, error_output) = pli(&["check", store]);
    assert_eq!(code, 1);
    assert_eq!(error_output, "");
    let lines: Vec<&str> = output.lines().collect();
    assert_eq!(lines.len(), 2, "{output}");
    assert!(lines[0].starts_with("bucket-000002: "), "{output}");
    assert!(lines[0].contains("checksum does not match"), "{output}");
    assert_eq!(lines[1], "the store is damaged: 1 problem found");
    assert_eq!(contents(&folder), before);

    // The keys in the other bucket files are still read.
    assert_eq!(done(&["get", store, "40"]), "forty\n");
}
