//! The commands of `pli` on a store: each opens the store, does its work
//! and closes it.

use std::fmt::Write as _;
use std::path::Path;

use pli_local::{check, Error, Store};

use crate::args::Command;
use crate::hex;

/// What a command prints, and its exit code.
pub(crate) type Outcome = (String, u8);

/// Runs a command on its store. An error is a message of one line.
///
/// `put` and `delete` make a new store in an empty or missing folder. The
/// other commands never make one: on a folder with no store they fail.
pub(crate) fn execute(command: &Command) -> Result<Outcome, String> {
    match command {
        Command::Put { folder, key, value } => {
            let store = Store::open(folder).map_err(|error| failed(folder, error))?;
            let put = store.put(*key, value);
            finish(folder, store, put)?;
            Ok((String::new(), 0))
        }
        Command::Delete { folder, key } => {
            let store = Store::open(folder).map_err(|error| failed(folder, error))?;
            let deleted = store.delete(*key);
            finish(folder, store, deleted)?;
            Ok((String::new(), 0))
        }
        Command::Get { folder, key, hex } => {
            let store = Store::open_existing(folder).map_err(|error| failed(folder, error))?;
            let value = store.get(key);
            match finish(folder, store, value)? {
                Some(value) => Ok((format!("{}\n", text(*key, &value, *hex)?), 0)),
                None => Ok((String::new(), 1)),
            }
        }
        Command::Scan { folder, range, hex } => {
            let store = Store::open_existing(folder).map_err(|error| failed(folder, error))?;
            let entries = store.scan(*range);
            let mut lines = String::new();
            for (key, value) in finish(folder, store, entries)? {
                let _ = writeln!(lines, "{key}\t{}", text(key, &value, *hex)?);
            }
            Ok((lines, 0))
        }
        Command::Stats { folder } => {
            let store = Store::open_existing(folder).map_err(|error| failed(folder, error))?;
            let stats = store.stats();
            let stats = finish(folder, store, stats)?;
            let lines = format!(
                "bucket files: {}\n\
                 bytes on disk: {}\n\
                 open buckets: {}\n\
                 entries in memory: {}\n\
                 log bytes: {}\n\
                 next sequence number: {}\n",
                stats.bucket_files,
                stats.bytes_on_disk,
                stats.open_buckets,
                stats.entries_in_memory,
                stats.log_bytes,
                stats.next_sequence,
            );
            Ok((lines, 0))
        }
        Command::Check { folder } => {
            // The store is not opened: the check only reads the folder.
            let problems = check(folder).map_err(|error| failed(folder, error))?;
            let mut lines = String::new();
            for problem in &problems {
                let _ = writeln!(lines, "{problem}");
            }
            match problems.len() {
                0 => lines.push_str("the store is sound: no problem found\n"),
                1 => lines.push_str("the store is damaged: 1 problem found\n"),
                count => {
                    let _ = writeln!(lines, "the store is damaged: {count} problems found");
                }
            }
            Ok((lines, if problems.is_empty() { 0 } else { 1 }))
        }
        Command::Help | Command::Version => Ok((String::new(), 0)),
    }
}

/// Closes the store after the work of a command, and returns what the work
/// returned. The store is closed when the work failed too, and the error of
/// the work is the one reported then.
fn finish<T>(folder: &Path, store: Store, worked: Result<T, Error>) -> Result<T, String> {
    let closed = store.close();
    let value = worked.map_err(|error| failed(folder, error))?;
    closed.map_err(|error| failed(folder, error))?;
    Ok(value)
}

/// The message of a store error, with the folder at its start.
fn failed(folder: &Path, error: Error) -> String {
    format!("{}: {error}", folder.display())
}

/// The value as it is printed: as hexadecimal digits with `hex`, and as
/// text without. A value that is not valid UTF-8 is refused without `hex`.
fn text(key: u64, value: &[u8], hex: bool) -> Result<String, String> {
    if hex {
        return Ok(hex::encode(value));
    }
    String::from_utf8(value.to_vec()).map_err(|_| {
        format!("the value of the key {key} is not valid UTF-8 text: print it with --hex")
    })
}

#[cfg(test)]
mod tests {
    use crate::run;
    use pli_local::{Options, Store};
    use std::fs;
    use std::path::Path;

    /// Runs `pli` with these arguments: the exit code, the output and the
    /// error output.
    fn pli(arguments: &[&str]) -> (u8, String, String) {
        let arguments: Vec<String> = arguments.iter().map(|word| word.to_string()).collect();
        let (mut output, mut error_output) = (Vec::new(), Vec::new());
        let code = run(&arguments, &mut output, &mut error_output);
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

    /// Runs a command that must fail with the exit code 2, nothing on the
    /// output and one line on the error output. Returns that line.
    fn error(arguments: &[&str]) -> String {
        let (code, output, error_output) = pli(arguments);
        assert_eq!((code, output.as_str()), (2, ""), "{arguments:?}");
        assert!(error_output.starts_with("pli: "), "{error_output}");
        assert!(error_output.ends_with('\n'), "{error_output}");
        assert_eq!(error_output.lines().count(), 1, "{error_output}");
        error_output
    }

    fn folder() -> tempfile::TempDir {
        tempfile::tempdir().expect("a temporary folder")
    }

    fn path(folder: &Path) -> &str {
        folder.to_str().expect("a path that is text")
    }

    /// The names of the files in the folder, sorted.
    fn files(folder: &Path) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(folder)
            .expect("read the folder")
            .map(|entry| entry.expect("a folder entry").file_name())
            .map(|name| name.to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn put_stores_a_value_and_get_prints_it_with_a_line_end() {
        let folder = folder();
        let store = path(folder.path());
        assert_eq!(done(&["put", store, "7", "seven"]), "");
        assert_eq!(done(&["get", store, "7"]), "seven\n");
        assert_eq!(done(&["put", store, "7", "a new value"]), "");
        assert_eq!(done(&["get", store, "7"]), "a new value\n");
        assert_eq!(done(&["put", store, "8", ""]), "");
        assert_eq!(done(&["get", store, "8"]), "\n");
    }

    #[test]
    fn put_makes_a_store_in_a_missing_folder() {
        let folder = folder();
        let missing = folder.path().join("new").join("store");
        done(&["put", path(&missing), "1", "one"]);
        assert_eq!(done(&["get", path(&missing), "1"]), "one\n");
    }

    #[test]
    fn get_of_a_key_that_is_not_there_prints_nothing_and_the_code_is_1() {
        let folder = folder();
        let store = path(folder.path());
        done(&["put", store, "7", "seven"]);
        assert_eq!(pli(&["get", store, "8"]), (1, String::new(), String::new()));
        assert_eq!(
            pli(&["get", "--hex", store, "8"]),
            (1, String::new(), String::new())
        );
    }

    #[test]
    fn delete_removes_a_key_and_makes_a_store_in_a_missing_folder() {
        let folder = folder();
        let store = path(folder.path());
        done(&["put", store, "7", "seven"]);
        assert_eq!(done(&["delete", store, "7"]), "");
        assert_eq!(pli(&["get", store, "7"]).0, 1);
        // A key that is not there is deleted without an error.
        assert_eq!(done(&["delete", store, "99"]), "");

        let missing = folder.path().join("new");
        assert_eq!(done(&["delete", path(&missing), "1"]), "");
        assert_eq!(pli(&["get", path(&missing), "1"]).0, 1);
    }

    #[test]
    fn scan_prints_the_keys_of_the_range_ascending_with_a_tab_and_the_value() {
        let folder = folder();
        let store = path(folder.path());
        for (key, value) in [
            ("30", "thirty"),
            ("10", "ten"),
            ("20", "twenty"),
            ("40", "x"),
        ] {
            done(&["put", store, key, value]);
        }
        done(&["delete", store, "40"]);
        assert_eq!(
            done(&["scan", store, "0", "18446744073709551615"]),
            "10\tten\n20\ttwenty\n30\tthirty\n"
        );
        assert_eq!(done(&["scan", store, "10", "20"]), "10\tten\n20\ttwenty\n");
        assert_eq!(done(&["scan", store, "11", "19"]), "");
    }

    #[test]
    fn with_hex_a_value_is_given_and_printed_as_hexadecimal_digits() {
        let folder = folder();
        let store = path(folder.path());
        done(&["put", "--hex", store, "1", "00FF10"]);
        done(&["put", store, "2", "abc"]);
        assert_eq!(done(&["get", "--hex", store, "1"]), "00ff10\n");
        assert_eq!(done(&["get", "--hex", store, "2"]), "616263\n");
        assert_eq!(
            done(&["scan", "--hex", store, "0", "9"]),
            "1\t00ff10\n2\t616263\n"
        );
        // Hexadecimal digits that are text are read back as text.
        done(&["put", "--hex", store, "3", "68656c6c6f"]);
        assert_eq!(done(&["get", store, "3"]), "hello\n");
    }

    #[test]
    fn without_hex_a_value_that_is_not_text_is_refused_with_a_message_that_names_hex() {
        let folder = folder();
        let store = path(folder.path());
        done(&["put", store, "1", "text"]);
        done(&["put", "--hex", store, "2", "ff00"]);
        let message = error(&["get", store, "2"]);
        assert!(message.contains("--hex"), "{message}");
        assert!(message.contains("the key 2"), "{message}");
        // The scan prints no line, not even the one of the key before.
        let message = error(&["scan", store, "0", "9"]);
        assert!(message.contains("--hex"), "{message}");
        assert!(message.contains("the key 2"), "{message}");
        assert_eq!(done(&["scan", store, "0", "1"]), "1\ttext\n");
    }

    #[test]
    fn stats_prints_the_six_numbers_with_their_names() {
        let folder = folder();
        let store = path(folder.path());
        done(&["put", store, "1", "one"]);
        done(&["put", store, "2", "two"]);
        done(&["delete", store, "1"]);
        let bytes: u64 = files(folder.path())
            .iter()
            .map(|name| {
                fs::metadata(folder.path().join(name))
                    .expect("a file")
                    .len()
            })
            .sum();
        let log = fs::metadata(folder.path().join("store-log"))
            .expect("the log")
            .len();
        assert_eq!(
            done(&["stats", store]),
            format!(
                "bucket files: 3\n\
                 bytes on disk: {bytes}\n\
                 open buckets: 1\n\
                 entries in memory: 0\n\
                 log bytes: {log}\n\
                 next sequence number: 4\n"
            )
        );
    }

    #[test]
    fn stats_counts_the_entries_that_wait_in_memory_after_a_store_was_dropped() {
        let folder = folder();
        let store = Store::<u64>::open(folder.path()).expect("open the store");
        store.put(1, b"one").expect("put");
        store.put(2, b"two").expect("put");
        drop(store);
        let output = done(&["stats", path(folder.path())]);
        assert!(output.contains("bucket files: 0\n"), "{output}");
        assert!(output.contains("entries in memory: 2\n"), "{output}");
        assert!(output.contains("next sequence number: 3\n"), "{output}");
    }

    #[test]
    fn check_of_a_sound_store_says_so_and_changes_nothing() {
        let folder = folder();
        let store = path(folder.path());
        done(&["put", store, "1", "one"]);
        done(&["put", store, "2", "two"]);
        let before = files(folder.path());
        assert_eq!(
            done(&["check", store]),
            "the store is sound: no problem found\n"
        );
        assert_eq!(files(folder.path()), before);
    }

    #[test]
    fn check_reports_every_problem_on_a_line_and_the_code_is_1() {
        let folder = folder();
        let options = Options {
            bucket_capacity: 2,
            max_open_buckets: 1,
            ..Options::default()
        };
        let store = Store::<u64>::open_with(folder.path(), options).expect("open the store");
        for key in [10, 20, 30, 40, 50, 60, 70, 80] {
            store.put(key, b"value").expect("put");
        }
        store.close().expect("close");
        let file = |name: &str| folder.path().join(name);

        // A checksum that does not match: the last byte of a value.
        let mut bytes = fs::read(file("bucket-000001")).expect("read");
        let last_of_value = bytes.len() - 5;
        bytes[last_of_value] ^= 0x01;
        fs::write(file("bucket-000001"), &bytes).expect("write");
        let (code, output, error_output) = pli(&["check", path(folder.path())]);
        assert_eq!((code, error_output.as_str()), (1, ""));
        let lines: Vec<&str> = output.lines().collect();
        assert_eq!(lines.len(), 2, "{output}");
        assert!(lines[0].starts_with("bucket-000001: "), "{output}");
        assert!(lines[0].contains("checksum does not match"), "{output}");
        assert_eq!(lines[1], "the store is damaged: 1 problem found");

        // A file that is cut short, a file that is missing, and a file with
        // a key outside its range.
        fs::write(file("bucket-000002"), &bytes[..20]).expect("write");
        fs::remove_file(file("bucket-000003")).expect("remove");
        fs::remove_file(file("bucket-000004")).expect("remove");
        fs::copy(file("bucket-000001"), file("bucket-000004")).expect("copy");
        bytes[last_of_value] ^= 0x01;
        fs::write(file("bucket-000004"), &bytes).expect("write");
        let (code, output, error_output) = pli(&["check", path(folder.path())]);
        assert_eq!((code, error_output.as_str()), (1, ""));
        let lines: Vec<&str> = output.lines().collect();
        assert_eq!(lines.len(), 5, "{output}");
        assert!(lines[0].contains("checksum does not match"), "{output}");
        assert!(lines[1].starts_with("bucket-000002: "), "{output}");
        assert!(lines[1].contains("cut short"), "{output}");
        assert!(lines[2].starts_with("bucket-000003: "), "{output}");
        assert!(lines[2].contains("missing"), "{output}");
        assert!(lines[3].starts_with("bucket-000004: "), "{output}");
        assert!(lines[3].contains("the key 10 is outside"), "{output}");
        assert_eq!(lines[4], "the store is damaged: 4 problems found");
    }

    #[test]
    fn get_scan_stats_and_check_never_make_a_store() {
        let folder = folder();
        let missing = folder.path().join("none");
        for store in [folder.path(), missing.as_path()] {
            let store = path(store);
            for arguments in [
                vec!["get", store, "1"],
                vec!["scan", store, "0", "9"],
                vec!["stats", store],
                vec!["check", store],
            ] {
                let message = error(&arguments);
                assert!(message.contains("there is no store"), "{message}");
                assert!(message.contains(store), "{message}");
            }
        }
        assert_eq!(files(folder.path()), Vec::<String>::new());
        assert!(!missing.exists());
    }

    #[test]
    fn a_store_that_is_in_use_is_an_error_for_every_command() {
        let folder = folder();
        let held = Store::<u64>::open(folder.path()).expect("open the store");
        let store = path(folder.path());
        for arguments in [
            vec!["put", store, "1", "one"],
            vec!["get", store, "1"],
            vec!["delete", store, "1"],
            vec!["scan", store, "0", "9"],
            vec!["stats", store],
            vec!["check", store],
        ] {
            let message = error(&arguments);
            assert!(message.contains("the store is in use"), "{message}");
        }
        held.close().expect("close");
        done(&["put", store, "1", "one"]);
    }

    #[test]
    fn a_store_that_cannot_be_opened_is_an_error() {
        let folder = folder();
        let store = path(folder.path());
        done(&["put", store, "1", "one"]);
        fs::write(folder.path().join("store-list"), b"PLISTORE").expect("damage the list");
        for arguments in [
            vec!["put", store, "2", "two"],
            vec!["get", store, "1"],
            vec!["delete", store, "1"],
            vec!["scan", store, "0", "9"],
            vec!["stats", store],
        ] {
            let message = error(&arguments);
            assert!(message.contains("the list is cut short"), "{message}");
        }
        // The check does not open the store: it reports the damage.
        let (code, output, _) = pli(&["check", store]);
        assert_eq!(code, 1);
        assert!(
            output.contains("store-list: the file is cut short"),
            "{output}"
        );
    }

    #[test]
    fn a_folder_that_is_a_file_is_an_error() {
        let folder = folder();
        let file = folder.path().join("a-file");
        fs::write(&file, b"not a folder").expect("write a file");
        let store = path(&file);
        for arguments in [
            vec!["put", store, "1", "one"],
            vec!["get", store, "1"],
            vec!["stats", store],
            vec!["check", store],
        ] {
            error(&arguments);
        }
    }

    #[test]
    fn get_reads_a_bucket_file_that_is_damaged_as_an_error() {
        let folder = folder();
        let store = path(folder.path());
        done(&["put", store, "1", "one"]);
        fs::write(folder.path().join("bucket-000001"), b"not a bucket file").expect("damage");
        let message = error(&["get", store, "1"]);
        assert!(message.contains("bucket file"), "{message}");
    }
}
