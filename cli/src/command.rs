//! The commands of `pli` on a store: each finds the key type of the store,
//! opens the store, does its work and closes it.

use std::fmt::Write as _;
use std::path::Path;

use pli_local::{check, key_type, Error, FloatKey, Interval, Key, KeyType, NumberKey, Store};

use crate::args::{Command, Work};
use crate::hex;

/// What a command prints, and its exit code.
pub(crate) type Outcome = (String, u8);

/// Runs a command on its store. An error is a message of one line.
///
/// The key type of a store is read from its folder, with
/// `pli_local::key_type`, and the keys of the command line are read as keys
/// of that type. A `--key-type` that names another key type than the store
/// has is an error, before anything in the folder is touched.
///
/// `put` and `delete` make a new store in an empty or missing folder, of
/// the key type `--key-type` names, and of `u64` keys without the option.
/// The other commands never make one: on a folder with no store they fail.
///
/// `nearest` works on a store of number keys only. On a store of text keys
/// it is an error, and the store is not opened.
pub(crate) fn execute(command: &Command) -> Result<Outcome, String> {
    let Command::OnStore {
        folder,
        key_type: named,
        work,
    } = command
    else {
        return Ok((String::new(), 0));
    };
    let found = key_type(folder);
    if let (Ok(found), Some(named)) = (&found, named) {
        if found != named {
            return Err(format!(
                "{}: the store has keys of the type {}, not of the type {} that --key-type names",
                folder.display(),
                found.name(),
                named.name()
            ));
        }
    }
    if matches!(work, Work::Check) {
        // The check finds the key type itself, and reports a folder whose
        // key type cannot be told as a problem or as its own error.
        return check_store(folder);
    }
    let key_type = match found {
        Ok(found) => found,
        // No store yet: put and delete make one.
        Err(Error::NoStore) if matches!(work, Work::Put { .. } | Work::Delete { .. }) => {
            named.unwrap_or(KeyType::U64)
        }
        Err(error) => return Err(failed(folder, error)),
    };
    if let Work::Nearest { key, count, hex } = work {
        // Only a number key has a distance, so this is not work for a
        // store of any key type, as the work of `work_on` is.
        return match key_type {
            KeyType::U64 => nearest_of::<u64>(folder, key, *count, *hex),
            KeyType::I64 => nearest_of::<i64>(folder, key, *count, *hex),
            KeyType::Float => nearest_of::<FloatKey>(folder, key, *count, *hex),
            KeyType::Text => Err(no_nearest(folder, key_type)),
        };
    }
    match key_type {
        KeyType::U64 => work_on::<u64>(folder, work),
        KeyType::I64 => work_on::<i64>(folder, work),
        KeyType::Float => work_on::<FloatKey>(folder, work),
        KeyType::Text => work_on::<String>(folder, work),
    }
}

/// Does the work of a command on the store of keys of the type `K` in
/// `folder`. Every key of the command line is read before the store is
/// opened, so text that is not a key changes nothing in the folder.
fn work_on<K: Key>(folder: &Path, work: &Work) -> Result<Outcome, String> {
    match work {
        Work::Put { key, value } => {
            let key = read_key::<K>(key)?;
            let store = Store::<K>::open(folder).map_err(|error| failed(folder, error))?;
            let put = store.put(key, value);
            finish(folder, store, put)?;
            Ok((String::new(), 0))
        }
        Work::Delete { key } => {
            let key = read_key::<K>(key)?;
            let store = Store::<K>::open(folder).map_err(|error| failed(folder, error))?;
            let deleted = store.delete(key);
            finish(folder, store, deleted)?;
            Ok((String::new(), 0))
        }
        Work::Get { key, hex } => {
            let key = read_key::<K>(key)?;
            let store = Store::<K>::open_existing(folder).map_err(|error| failed(folder, error))?;
            let value = store.get(&key);
            match finish(folder, store, value)? {
                Some(value) => Ok((format!("{}\n", text(&key, &value, *hex)?), 0)),
                None => Ok((String::new(), 1)),
            }
        }
        Work::Scan { low, high, hex } => {
            let (low, high) = (read_key::<K>(low)?, read_key::<K>(high)?);
            let range = Interval::new(low.clone(), high.clone()).ok_or_else(|| {
                format!(
                    "the low key {} of the range is above its high key {}",
                    printed(&low),
                    printed(&high)
                )
            })?;
            let store = Store::<K>::open_existing(folder).map_err(|error| failed(folder, error))?;
            let entries = store.scan(range);
            let mut lines = String::new();
            for (key, value) in finish(folder, store, entries)? {
                let _ = writeln!(lines, "{}\t{}", printed(&key), text(&key, &value, *hex)?);
            }
            Ok((lines, 0))
        }
        Work::Stats => {
            let store = Store::<K>::open_existing(folder).map_err(|error| failed(folder, error))?;
            let stats = store.stats();
            let stats = finish(folder, store, stats)?;
            let lines = format!(
                "key type: {}\n\
                 bucket files: {}\n\
                 bytes on disk: {}\n\
                 open buckets: {}\n\
                 entries in memory: {}\n\
                 log bytes: {}\n\
                 next sequence number: {}\n",
                K::TYPE.name(),
                stats.bucket_files,
                stats.bytes_on_disk,
                stats.open_buckets,
                stats.entries_in_memory,
                stats.log_bytes,
                stats.next_sequence,
            );
            Ok((lines, 0))
        }
        // The nearest search is not for every key type: `execute` hands
        // it to `nearest_of` for a store of number keys.
        Work::Nearest { .. } => Err(no_nearest(folder, K::TYPE)),
        // The check is not the work of a store that is open: `execute`
        // hands it to `check_store`.
        Work::Check => check_store(folder),
    }
}

/// Prints the `count` keys nearest to the key in `key` of the store of
/// number keys of the type `K` in `folder`, in the order `Store::nearest`
/// gives them, each on a line as `scan` prints it.
fn nearest_of<K: NumberKey>(
    folder: &Path,
    key: &str,
    count: usize,
    hex: bool,
) -> Result<Outcome, String> {
    let key = read_key::<K>(key)?;
    let store = Store::<K>::open_existing(folder).map_err(|error| failed(folder, error))?;
    let entries = store.nearest(&key, count);
    let mut lines = String::new();
    for (key, value) in finish(folder, store, entries)? {
        let _ = writeln!(lines, "{}\t{}", printed(&key), text(&key, &value, hex)?);
    }
    Ok((lines, 0))
}

/// The message of `nearest` on a store whose keys are no numbers.
fn no_nearest(folder: &Path, key_type: KeyType) -> String {
    format!(
        "{}: the nearest search needs a store of number keys, of the type u64, i64 or float: \
         the store has keys of the type {}",
        folder.display(),
        key_type.name()
    )
}

/// Checks the store in `folder` for damage and prints every problem.
fn check_store(folder: &Path) -> Result<Outcome, String> {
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

/// The key of the type `K` in `text`, as `Key::from_text` reads it. The
/// error names the text and the key type, and says how a key is written.
fn read_key<K: Key>(text: &str) -> Result<K, String> {
    K::from_text(text).ok_or_else(|| {
        let written = match K::TYPE {
            KeyType::U64 => "a whole number from 0 to 18446744073709551615",
            KeyType::I64 => "a whole number from -9223372036854775808 to 9223372036854775807",
            KeyType::Float => "a number such as 1.5, -2, 1e10, inf or -inf",
            KeyType::Text => "any text",
        };
        format!(
            "the key {text:?} is not a key of the type {}, which is {written}",
            K::TYPE.name()
        )
    })
}

/// The key as a line of output has it: the text `Key::to_text` gives, with
/// a tab as `\t`, a line feed as `\n`, a carriage return as `\r` and a
/// backslash as `\\`. Only a text key can hold one of these. So a line is
/// always one key, a tab and the value.
fn printed<K: Key>(key: &K) -> String {
    let mut printed = String::new();
    for character in key.to_text().chars() {
        match character {
            '\t' => printed.push_str("\\t"),
            '\n' => printed.push_str("\\n"),
            '\r' => printed.push_str("\\r"),
            '\\' => printed.push_str("\\\\"),
            other => printed.push(other),
        }
    }
    printed
}

/// Closes the store after the work of a command, and returns what the work
/// returned. The store is closed when the work failed too, and the error of
/// the work is the one reported then.
fn finish<K: Key, T>(
    folder: &Path,
    store: Store<K>,
    worked: Result<T, Error>,
) -> Result<T, String> {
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
fn text<K: Key>(key: &K, value: &[u8], hex: bool) -> Result<String, String> {
    if hex {
        return Ok(hex::encode(value));
    }
    String::from_utf8(value.to_vec()).map_err(|_| {
        format!(
            "the value of the key {} is not valid UTF-8 text: print it with --hex",
            printed(key)
        )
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
    fn stats_prints_the_key_type_and_the_six_numbers_with_their_names() {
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
                "key type: u64\n\
                 bucket files: 3\n\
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
                vec!["nearest", store, "0", "9"],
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
            vec!["nearest", store, "0", "9"],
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
            vec!["nearest", store, "0", "9"],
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

    /// The name and the bytes of every file in the folder, sorted by name.
    fn contents(folder: &Path) -> Vec<(String, Vec<u8>)> {
        files(folder)
            .into_iter()
            .map(|name| {
                let bytes = fs::read(folder.join(&name)).expect("read a file");
                (name, bytes)
            })
            .collect()
    }

    /// One key of each key type, as it is written on a command line, a
    /// second key above it, and a text that is not a key of the type.
    /// Every text is a text key.
    const KEYS: [(&str, &str, &str, Option<&str>); 4] = [
        ("u64", "7", "18446744073709551615", Some("-1")),
        ("i64", "-5", "9223372036854775807", Some("1.5")),
        ("float", "-inf", "1.5", Some("nan")),
        ("text", "-a key", "b\u{e9}ta", None),
    ];

    #[test]
    fn put_with_the_option_makes_a_store_of_each_key_type() {
        for (name, key, _, _) in KEYS {
            let folder = folder();
            let missing = folder.path().join("new");
            let store = path(&missing);
            done(&["put", "--key-type", name, store, key, "value"]);
            assert_eq!(
                pli_local::key_type(&missing).expect("the key type").name(),
                name
            );
            // Later commands read the key type from the store.
            assert_eq!(done(&["get", store, key]), "value\n");
            let stats = done(&["stats", store]);
            assert!(stats.starts_with(&format!("key type: {name}\n")), "{stats}");
            assert_eq!(stats.lines().count(), 7, "{stats}");
        }
    }

    #[test]
    fn delete_with_the_option_makes_a_store_of_the_named_key_type() {
        let folder = folder();
        let store = path(folder.path());
        done(&["delete", "--key-type", "text", store, "a key"]);
        assert_eq!(
            pli_local::key_type(folder.path()).expect("the key type"),
            pli_local::KeyType::Text
        );
        done(&["put", store, "a key", "value"]);
        assert_eq!(done(&["get", store, "a key"]), "value\n");
    }

    #[test]
    fn without_the_option_put_and_delete_make_a_store_of_u64_keys() {
        let folder = folder();
        for (name, arguments) in [("a", vec!["put", "1", "one"]), ("b", vec!["delete", "1"])] {
            let new = folder.path().join(name);
            let mut line = vec![arguments[0], path(&new)];
            line.extend(&arguments[1..]);
            done(&line);
            assert_eq!(
                pli_local::key_type(&new).expect("the key type"),
                pli_local::KeyType::U64
            );
        }
    }

    #[test]
    fn the_option_without_a_name_or_with_an_unknown_name_is_an_error_with_the_four_names() {
        let folder = folder();
        let missing = folder.path().join("new");
        let store = path(&missing);
        for arguments in [
            vec!["put", store, "1", "one", "--key-type"],
            vec!["put", "--key-type", "string", store, "1", "one"],
            vec!["get", "--key-type", "TEXT", store, "1"],
        ] {
            let message = error(&arguments);
            assert!(message.contains("--key-type"), "{message}");
            assert!(message.contains("u64, i64, float or text"), "{message}");
        }
        assert!(!missing.exists());
    }

    #[test]
    fn the_option_on_a_folder_with_no_store_fails_as_without_it_for_all_but_put_and_delete() {
        let folder = folder();
        let missing = folder.path().join("none");
        for store in [folder.path(), missing.as_path()] {
            let store = path(store);
            for arguments in [
                vec!["get", store, "1"],
                vec!["scan", store, "0", "9"],
                vec!["nearest", store, "0", "9"],
                vec!["stats", store],
                vec!["check", store],
            ] {
                let without = error(&arguments);
                assert!(without.contains("there is no store"), "{without}");
                let mut with_option = arguments.clone();
                with_option.extend(["--key-type", "text"]);
                assert_eq!(error(&with_option), without);
            }
        }
        assert_eq!(files(folder.path()), Vec::<String>::new());
        assert!(!missing.exists());
    }

    #[test]
    fn a_key_of_each_type_is_read_from_the_command_line() {
        for (name, key, above, _) in KEYS {
            let folder = folder();
            let store = path(folder.path());
            done(&["put", "--key-type", name, store, key, "low"]);
            done(&["put", store, above, "high"]);
            done(&["put", store, key, "low, again"]);
            assert_eq!(done(&["get", store, key]), "low, again\n");
            assert_eq!(
                done(&["scan", store, key, above]),
                format!("{key}\tlow, again\n{above}\thigh\n")
            );
            assert_eq!(
                done(&["scan", store, above, above]),
                format!("{above}\thigh\n")
            );
            done(&["delete", store, key]);
            assert_eq!(pli(&["get", store, key]).0, 1, "{name}");
            // The low end of a range above its high end is refused.
            let message = error(&["scan", store, above, key]);
            assert!(message.contains(&format!("low key {above}")), "{message}");
            assert!(message.contains(&format!("high key {key}")), "{message}");
        }
    }

    #[test]
    fn a_key_is_read_as_key_from_text_reads_it() {
        let folder = folder();
        let (unsigned, signed, float) = (
            folder.path().join("u64"),
            folder.path().join("i64"),
            folder.path().join("float"),
        );
        // Each is another way to write a key that is there.
        done(&["put", path(&unsigned), "1", "one"]);
        assert_eq!(done(&["get", path(&unsigned), "+1"]), "one\n");
        done(&["put", "--key-type", "i64", path(&signed), "-0", "zero"]);
        assert_eq!(done(&["scan", path(&signed), "-1", "+1"]), "0\tzero\n");
        done(&["put", "--key-type", "float", path(&float), "1e3", "a"]);
        done(&["put", path(&float), "-0", "zero"]);
        done(&["put", path(&float), "inf", "the highest"]);
        assert_eq!(done(&["get", path(&float), "1000.0"]), "a\n");
        assert_eq!(
            done(&["scan", path(&float), "-inf", "inf"]),
            "0\tzero\n1000\ta\ninf\tthe highest\n"
        );
    }

    #[test]
    fn text_that_is_not_a_key_of_the_type_is_an_error_that_names_the_text_and_the_type() {
        for (name, key, above, not_a_key) in KEYS {
            let Some(not_a_key) = not_a_key else { continue };
            let folder = folder();
            let missing = folder.path().join("new");
            let store = path(&missing);
            // On a folder with no store, nothing is made.
            let message = error(&["put", "--key-type", name, store, not_a_key, "v"]);
            assert!(message.contains(&format!("{not_a_key:?}")), "{message}");
            assert!(
                message.contains(&format!("not a key of the type {name}")),
                "{message}"
            );
            assert!(!missing.exists());

            done(&["put", "--key-type", name, store, key, "value"]);
            let before = contents(&missing);
            for arguments in [
                vec!["put", store, not_a_key, "v"],
                vec!["get", store, not_a_key],
                vec!["delete", store, not_a_key],
                vec!["scan", store, not_a_key, above],
                vec!["scan", store, key, not_a_key],
            ] {
                let message = error(&arguments);
                assert!(message.contains(&format!("{not_a_key:?}")), "{message}");
                assert!(
                    message.contains(&format!("not a key of the type {name}")),
                    "{message}"
                );
            }
            assert_eq!(contents(&missing), before);
        }
    }

    #[test]
    fn more_texts_that_are_no_keys_of_their_type_are_refused() {
        let folder = folder();
        for (name, texts) in [
            (
                "u64",
                vec!["seven", "-1", "1.5", "0x10", "18446744073709551616", ""],
            ),
            (
                "i64",
                vec!["seven", "1.5", "9223372036854775808", "--5", ""],
            ),
            ("float", vec!["seven", "nan", "NaN", "1,5", ""]),
        ] {
            let new = folder.path().join(name);
            let store = path(&new);
            for text in texts {
                let message = error(&["put", "--key-type", name, store, "--", text, "v"]);
                assert!(
                    message.contains(&format!("not a key of the type {name}")),
                    "{message}"
                );
            }
            assert!(!new.exists());
        }
    }

    #[test]
    fn scan_prints_a_tab_a_line_end_and_a_backslash_of_a_text_key_escaped() {
        let folder = folder();
        let store = path(folder.path());
        for (key, value) in [
            ("a\tb", "a tab"),
            ("c\nd", "a line feed"),
            ("e\rf", "a carriage return"),
            ("g\\h", "a backslash"),
            ("i\\tj", "a backslash and a t"),
            ("k\r\nl", "a line end of two characters"),
            ("plain", "none of them"),
        ] {
            done(&["put", "--key-type", "text", store, key, value]);
            // The key is read as it is typed: only the output is escaped.
            assert_eq!(done(&["get", store, key]), format!("{value}\n"));
        }
        let output = done(&["scan", store, "", "z"]);
        assert_eq!(
            output,
            "a\\tb\ta tab\n\
             c\\nd\ta line feed\n\
             e\\rf\ta carriage return\n\
             g\\\\h\ta backslash\n\
             i\\\\tj\ta backslash and a t\n\
             k\\r\\nl\ta line end of two characters\n\
             plain\tnone of them\n"
        );
        // A line is always one key, a tab and the value.
        for line in output.lines() {
            assert_eq!(line.matches('\t').count(), 1, "{line:?}");
            assert!(!line.contains('\r'), "{line:?}");
        }
        assert_eq!(output.lines().count(), 7);
    }

    #[test]
    fn a_message_names_a_text_key_escaped_on_one_line() {
        let folder = folder();
        let store = path(folder.path());
        done(&["put", "--hex", "--key-type", "text", store, "a\tb\nc", "ff"]);
        let message = error(&["get", store, "a\tb\nc"]);
        assert!(message.contains("the key a\\tb\\nc is not"), "{message}");
        assert!(!message.contains('\t'), "{message}");
    }

    #[test]
    fn the_option_that_names_the_key_type_of_the_store_is_taken_by_every_command() {
        for (name, key, above, _) in KEYS {
            let folder = folder();
            let store = path(folder.path());
            done(&["put", "--key-type", name, store, key, "value"]);
            done(&["put", "--key-type", name, store, above, "above"]);
            assert_eq!(done(&["get", "--key-type", name, store, key]), "value\n");
            assert_eq!(
                done(&["scan", "--key-type", name, store, above, above]),
                format!("{above}\tabove\n")
            );
            done(&["delete", "--key-type", name, store, above]);
            let stats = done(&["stats", "--key-type", name, store]);
            assert!(stats.contains(&format!("key type: {name}\n")), "{stats}");
            assert_eq!(
                done(&["check", "--key-type", name, store]),
                "the store is sound: no problem found\n"
            );
        }
    }

    #[test]
    fn the_option_that_differs_from_the_key_type_of_the_store_is_an_error_and_changes_nothing() {
        for (name, key, _, _) in KEYS {
            let folder = folder();
            let store = path(folder.path());
            done(&["put", "--key-type", name, store, key, "value"]);
            let before = contents(folder.path());
            for (other, _, _, _) in KEYS {
                if other == name {
                    continue;
                }
                for arguments in [
                    vec!["put", store, "1", "one"],
                    vec!["get", store, "1"],
                    vec!["delete", store, "1"],
                    vec!["scan", store, "0", "9"],
                    vec!["nearest", store, "0", "9"],
                    vec!["stats", store],
                    vec!["check", store],
                ] {
                    let mut arguments = arguments;
                    arguments.extend(["--key-type", other]);
                    let message = error(&arguments);
                    assert!(
                        message.contains(&format!("keys of the type {name},")),
                        "{message}"
                    );
                    assert!(
                        message.contains(&format!("not of the type {other} ")),
                        "{message}"
                    );
                    assert!(message.contains(store), "{message}");
                }
            }
            assert_eq!(contents(folder.path()), before);
            assert_eq!(done(&["get", store, key]), "value\n");
        }
    }

    /// A store of the key type `name` in a new folder under `folder`, with
    /// these keys, each with the value `v` and the key as it was written.
    fn store_of(folder: &Path, name: &str, keys: &[&str]) -> std::path::PathBuf {
        let new = folder.join(name);
        for key in keys {
            let value = format!("v{key}");
            done(&["put", "--key-type", name, path(&new), "--", key, &value]);
        }
        new
    }

    #[test]
    fn nearest_prints_the_nearest_keys_first_each_with_a_tab_and_the_value() {
        let folder = folder();
        let new = store_of(folder.path(), "u64", &["10", "20", "30", "40", "50"]);
        let store = path(&new);
        // A key that is in the store is the nearest to itself.
        assert_eq!(
            done(&["nearest", store, "30", "3"]),
            "30\tv30\n20\tv20\n40\tv40\n"
        );
        // A key that is not: 20 is nearer to 24 than 30 is.
        assert_eq!(done(&["nearest", store, "24", "2"]), "20\tv20\n30\tv30\n");
        // Of two keys at the same distance, the lower one is first.
        assert_eq!(done(&["nearest", store, "25", "1"]), "20\tv20\n");
        assert_eq!(done(&["nearest", store, "0", "1"]), "10\tv10\n");
        // A deleted key is not among them.
        done(&["delete", store, "30"]);
        assert_eq!(done(&["nearest", store, "30", "2"]), "20\tv20\n40\tv40\n");
    }

    #[test]
    fn nearest_works_on_a_store_of_each_of_the_three_number_key_types() {
        let folder = folder();
        let highest = "18446744073709551615";
        let new = store_of(folder.path(), "u64", &["0", "7", highest]);
        assert_eq!(
            done(&["nearest", path(&new), highest, "2"]),
            format!("{highest}\tv{highest}\n7\tv7\n")
        );
        let new = store_of(folder.path(), "i64", &["-10", "-3", "4", "9"]);
        assert_eq!(
            done(&["nearest", path(&new), "-1", "3"]),
            "-3\tv-3\n4\tv4\n-10\tv-10\n"
        );
        assert_eq!(done(&["nearest", path(&new), "+0", "1"]), "-3\tv-3\n");
        let new = store_of(folder.path(), "float", &["-2.5", "0.25", "1.5", "1e3"]);
        assert_eq!(
            done(&["nearest", path(&new), "1", "3"]),
            "1.5\tv1.5\n0.25\tv0.25\n-2.5\tv-2.5\n"
        );
        assert_eq!(done(&["nearest", path(&new), "9e2", "1"]), "1000\tv1e3\n");
    }

    #[test]
    fn nearest_on_a_store_of_text_keys_is_an_error_that_names_the_key_type() {
        let folder = folder();
        let new = store_of(folder.path(), "text", &["alice", "bob"]);
        let before = contents(&new);
        for arguments in [
            vec!["nearest", path(&new), "alice", "1"],
            vec!["nearest", "--hex", path(&new), "7", "0"],
            vec!["nearest", "--key-type", "text", path(&new), "bob", "2"],
        ] {
            let message = error(&arguments);
            assert!(
                message.contains("the nearest search needs a store of number keys"),
                "{message}"
            );
            assert!(message.contains("keys of the type text"), "{message}");
            assert!(message.contains(path(&new)), "{message}");
        }
        assert_eq!(contents(&new), before);
    }

    #[test]
    fn nearest_reads_its_key_as_a_key_of_the_key_type_of_the_store() {
        for (name, key, _, not_a_key) in KEYS {
            let Some(not_a_key) = not_a_key else { continue };
            let folder = folder();
            let new = store_of(folder.path(), name, &[key]);
            let before = contents(&new);
            let message = error(&["nearest", path(&new), "--", not_a_key, "1"]);
            assert!(message.contains(&format!("{not_a_key:?}")), "{message}");
            assert!(
                message.contains(&format!("not a key of the type {name}")),
                "{message}"
            );
            assert_eq!(contents(&new), before);
        }
    }

    #[test]
    fn nearest_with_a_count_that_is_not_a_number_is_an_error_that_names_it() {
        let folder = folder();
        let new = store_of(folder.path(), "u64", &["1"]);
        let before = contents(&new);
        for count in ["three", "-1", "1.5"] {
            let message = error(&["nearest", path(&new), "1", count]);
            assert!(
                message.contains(&format!("the count {count:?} is not a whole number")),
                "{message}"
            );
        }
        assert_eq!(contents(&new), before);
    }

    #[test]
    fn nearest_with_hex_prints_values_as_hexadecimal_digits_and_refuses_bytes_without() {
        let folder = folder();
        let new = store_of(folder.path(), "i64", &["-1"]);
        let store = path(&new);
        done(&["put", "--hex", store, "2", "ff00"]);
        assert_eq!(
            done(&["nearest", "--hex", store, "0", "2"]),
            "-1\t762d31\n2\tff00\n"
        );
        // Without it no line is printed, not even the one of the key before.
        let message = error(&["nearest", store, "0", "2"]);
        assert!(message.contains("--hex"), "{message}");
        assert!(message.contains("the key 2"), "{message}");
        assert_eq!(done(&["nearest", store, "0", "1"]), "-1\tv-1\n");
    }

    #[test]
    fn nearest_with_a_count_above_the_keys_prints_all_and_a_count_of_0_nothing() {
        let folder = folder();
        let new = store_of(folder.path(), "u64", &["10", "20", "30"]);
        let store = path(&new);
        assert_eq!(
            done(&["nearest", store, "21", "4"]),
            "20\tv20\n30\tv30\n10\tv10\n"
        );
        assert_eq!(
            done(&["nearest", store, "21", "99999999999999999999999999"]),
            "20\tv20\n30\tv30\n10\tv10\n"
        );
        assert_eq!(done(&["nearest", store, "21", "0"]), "");
        // A store with no key at all.
        for key in ["10", "20", "30"] {
            done(&["delete", store, key]);
        }
        assert_eq!(done(&["nearest", store, "21", "4"]), "");
    }

    #[test]
    fn nearest_with_an_argument_missing_or_one_too_many_is_an_error() {
        let folder = folder();
        let new = store_of(folder.path(), "u64", &["1"]);
        let store = path(&new);
        let message = error(&["nearest", store, "1"]);
        assert!(message.contains("<count> is missing"), "{message}");
        let message = error(&["nearest", store, "1", "1", "more"]);
        assert!(message.contains("\"more\" is one too many"), "{message}");
        assert_eq!(done(&["nearest", store, "1", "1"]), "1\tv1\n");
    }

    #[test]
    fn a_store_dropped_before_its_first_save_point_tells_its_key_type_from_the_log() {
        let folder = folder();
        let store = Store::<String>::open(folder.path()).expect("open the store");
        store.put("a key".to_string(), b"value").expect("put");
        drop(store);
        let store = path(folder.path());
        let message = error(&["get", "--key-type", "u64", store, "1"]);
        assert!(message.contains("keys of the type text,"), "{message}");
        assert_eq!(done(&["get", store, "a key"]), "value\n");
    }
}
