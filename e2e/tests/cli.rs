//! The command-line program `pli`, end to end: a whole session on a
//! temporary folder through the library function of `pli-cli`, every
//! command in its own run, as a person at a terminal would type them. Then
//! one byte of a bucket file is damaged, and `check` reports it. Three more
//! sessions work on a store of text keys, on one of signed whole numbers
//! and on one of floating-point keys, each made with `--key-type`.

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

/// Runs a command that must fail with the exit code 2, nothing on the
/// output and one line on the error output, and must change no file of the
/// folder. Returns that line.
fn refused(folder: &Path, arguments: &[&str]) -> String {
    let before = contents(folder);
    let (code, output, error_output) = pli(arguments);
    assert_eq!((code, output.as_str()), (2, ""), "{arguments:?}");
    assert!(error_output.starts_with("pli: "), "{error_output}");
    assert!(error_output.ends_with('\n'), "{error_output}");
    assert_eq!(error_output.lines().count(), 1, "{error_output}");
    assert_eq!(contents(folder), before, "{arguments:?}");
    error_output
}

/// Runs `check`, which must find the store sound and change nothing.
fn sound(folder: &Path, store: &str) {
    let before = contents(folder);
    assert_eq!(
        done(&["check", store]),
        "the store is sound: no problem found\n"
    );
    assert_eq!(contents(folder), before);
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
    assert_eq!(stats.lines().count(), 7, "{stats}");
    assert_eq!(stats.lines().next(), Some("key type: u64"));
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

#[test]
fn a_session_on_a_store_of_text_keys() {
    let temporary = tempfile::tempdir().expect("a temporary folder");
    let folder = temporary.path().join("store");
    let store = folder.to_str().expect("a path that is text");

    // The key type is named once, when the first put makes the store.
    assert_eq!(
        done(&["put", "--key-type", "text", store, "cherry", "red"]),
        ""
    );
    // More puts without the option: the key type is read from the store.
    for (key, value) in [
        ("apple", "green"),
        ("banana", "yellow"),
        ("date", "brown"),
        ("Apple", "an upper case letter"),
        ("42", "a number is text too"),
        ("-5", "and so is this"),
        ("", "the empty text"),
        ("\u{e9}clair", "not ASCII"),
        ("two words", "a space"),
        ("tab\there", "a tab"),
        ("line\nend", "a line feed"),
        ("back\\slash", "a backslash"),
    ] {
        assert_eq!(done(&["put", store, key, value]), "");
    }

    // Gets.
    assert_eq!(done(&["get", store, "cherry"]), "red\n");
    assert_eq!(done(&["get", store, "42"]), "a number is text too\n");
    assert_eq!(done(&["get", store, "-5"]), "and so is this\n");
    assert_eq!(done(&["get", store, ""]), "the empty text\n");
    assert_eq!(done(&["get", store, "tab\there"]), "a tab\n");
    assert_eq!(
        pli(&["get", store, "cherries"]),
        (1, String::new(), String::new())
    );
    assert_eq!(
        done(&["get", "--key-type", "text", store, "apple"]),
        "green\n"
    );

    // A scan between two texts, in the order of the bytes of the keys.
    assert_eq!(
        done(&["scan", store, "apple", "cherry"]),
        "apple\tgreen\n\
         back\\\\slash\ta backslash\n\
         banana\tyellow\n\
         cherry\tred\n"
    );
    // Every key: a tab and a line feed in a key are printed escaped, so a
    // line is one key, a tab and the value.
    let all = done(&["scan", store, "", "\u{10ffff}"]);
    assert_eq!(
        all,
        "\tthe empty text\n\
         -5\tand so is this\n\
         42\ta number is text too\n\
         Apple\tan upper case letter\n\
         apple\tgreen\n\
         back\\\\slash\ta backslash\n\
         banana\tyellow\n\
         cherry\tred\n\
         date\tbrown\n\
         line\\nend\ta line feed\n\
         tab\\there\ta tab\n\
         two words\ta space\n\
         \u{e9}clair\tnot ASCII\n"
    );
    for line in all.lines() {
        assert_eq!(line.matches('\t').count(), 1, "{line:?}");
    }

    // A delete.
    assert_eq!(done(&["delete", store, "banana"]), "");
    assert_eq!(
        pli(&["get", store, "banana"]),
        (1, String::new(), String::new())
    );
    assert_eq!(
        done(&["scan", store, "b", "c"]),
        "back\\\\slash\ta backslash\n"
    );

    // Another key type than the store has: both are named, nothing changes.
    for arguments in [
        vec!["put", "--key-type", "u64", store, "1", "one"],
        vec!["get", "--key-type", "i64", store, "1"],
        vec!["delete", "--key-type", "float", store, "1"],
        vec!["scan", "--key-type", "u64", store, "0", "9"],
        vec!["stats", "--key-type", "u64", store],
        vec!["check", "--key-type", "u64", store],
    ] {
        let line = refused(&folder, &arguments);
        assert!(line.contains("keys of the type text"), "{line}");
        assert!(line.contains(&format!("type {} ", arguments[2])), "{line}");
    }
    // Every text is a key of the type text, so no text on the command
    // line is refused as a key. What is no text key is an argument that is
    // not text: bytes that are not UTF-8, which only Unix lets a test pass.
    #[cfg(unix)]
    {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;

        let arguments = [
            OsString::from("put"),
            OsString::from(store),
            OsString::from_vec(vec![b'a', 0xff]),
            OsString::from("value"),
        ];
        let before = contents(&folder);
        let (mut output, mut error_output) = (Vec::new(), Vec::new());
        let code = pli_cli::run(&arguments, &mut output, &mut error_output);
        assert_eq!(code, 2);
        assert!(output.is_empty());
        assert_eq!(
            String::from_utf8(error_output).expect("text"),
            "pli: the argument 3 is not valid UTF-8 text\n"
        );
        assert_eq!(contents(&folder), before);
    }
    // And a range of text keys with its low end above its high end.
    let line = refused(&folder, &["scan", store, "b", "a"]);
    assert!(line.contains("low key b"), "{line}");
    assert!(line.contains("high key a"), "{line}");
    // A name that is no key type.
    let line = refused(&folder, &["get", "--key-type", "string", store, "apple"]);
    assert!(line.contains("\"string\""), "{line}");
    assert!(line.contains("u64, i64, float or text"), "{line}");

    // Stats, with the line of the key type: 14 writes.
    let stats = done(&["stats", store]);
    assert_eq!(stats.lines().count(), 7, "{stats}");
    assert!(
        stats.lines().any(|line| line == "key type: text"),
        "{stats}"
    );
    assert_eq!(stat(&stats, "bucket files"), 14);
    assert_eq!(stat(&stats, "next sequence number"), 15);

    sound(&folder, store);
}

#[test]
fn a_session_on_a_store_of_signed_whole_numbers() {
    let temporary = tempfile::tempdir().expect("a temporary folder");
    let folder = temporary.path().join("store");
    let store = folder.to_str().expect("a path that is text");
    let (lowest, highest) = ("-9223372036854775808", "9223372036854775807");

    // A key below zero is a key and not an option.
    assert_eq!(
        done(&["put", "--key-type", "i64", store, "-5", "minus five"]),
        ""
    );
    for (key, value) in [
        ("7", "seven"),
        ("-10", "minus ten"),
        ("0", "zero"),
        ("10", "ten"),
        ("-1", "minus one"),
        ("-11", "minus eleven"),
        ("11", "eleven"),
        (lowest, "the lowest key"),
        (highest, "the highest key"),
    ] {
        assert_eq!(done(&["put", store, key, value]), "");
    }
    assert_eq!(done(&["get", store, "-5"]), "minus five\n");
    assert_eq!(done(&["get", store, lowest]), "the lowest key\n");
    assert_eq!(pli(&["get", store, "5"]), (1, String::new(), String::new()));

    // The lines of a scan are in the order of the numbers, not of the text.
    assert_eq!(
        done(&["scan", store, "-10", "10"]),
        "-10\tminus ten\n\
         -5\tminus five\n\
         -1\tminus one\n\
         0\tzero\n\
         7\tseven\n\
         10\tten\n"
    );
    assert_eq!(done(&["delete", store, "-1"]), "");
    assert_eq!(
        done(&["scan", store, lowest, highest]),
        "-9223372036854775808\tthe lowest key\n\
         -11\tminus eleven\n\
         -10\tminus ten\n\
         -5\tminus five\n\
         0\tzero\n\
         7\tseven\n\
         10\tten\n\
         11\televen\n\
         9223372036854775807\tthe highest key\n"
    );
    assert_eq!(done(&["scan", store, "-4", "-1"]), "");

    // Another key type than the store has.
    let line = refused(&folder, &["put", "--key-type", "u64", store, "5", "five"]);
    assert!(line.contains("keys of the type i64"), "{line}");
    assert!(line.contains("type u64 "), "{line}");
    let line = refused(&folder, &["scan", "--key-type", "text", store, "-10", "10"]);
    assert!(line.contains("keys of the type i64"), "{line}");
    assert!(line.contains("type text "), "{line}");
    // Keys that are not of the type.
    for arguments in [
        vec!["put", store, "1.5", "a fraction"],
        vec!["get", store, "five"],
        vec!["delete", store, "9223372036854775808"],
        vec!["scan", store, "-inf", "10"],
    ] {
        let line = refused(&folder, &arguments);
        assert!(line.contains(&format!("{:?}", arguments[2])), "{line}");
        assert!(line.contains("not a key of the type i64"), "{line}");
    }

    let stats = done(&["stats", store]);
    assert!(stats.lines().any(|line| line == "key type: i64"), "{stats}");
    assert_eq!(stat(&stats, "next sequence number"), 12);
    sound(&folder, store);
}

#[test]
fn a_session_on_a_store_of_floating_point_keys() {
    let temporary = tempfile::tempdir().expect("a temporary folder");
    let folder = temporary.path().join("store");
    let store = folder.to_str().expect("a path that is text");

    assert_eq!(
        done(&["put", "--key-type", "float", store, "1.5", "one and a half"]),
        ""
    );
    for (key, value) in [
        ("-inf", "the lowest key"),
        ("inf", "the highest key"),
        ("-2.25", "below zero"),
        ("0", "zero"),
        ("1e3", "a thousand"),
        ("0.1", "a tenth"),
        ("-1e-3", "a small one below zero"),
        ("3", "three"),
    ] {
        assert_eq!(done(&["put", store, key, value]), "");
    }
    assert_eq!(done(&["get", store, "1.5"]), "one and a half\n");
    assert_eq!(done(&["get", store, "-inf"]), "the lowest key\n");
    // One number, written in other ways.
    assert_eq!(done(&["get", store, "1000"]), "a thousand\n");
    assert_eq!(done(&["get", store, "1.50"]), "one and a half\n");
    assert_eq!(done(&["get", store, "-0"]), "zero\n");
    assert_eq!(
        pli(&["get", store, "1.6"]),
        (1, String::new(), String::new())
    );

    // A scan prints the keys in the order of the numbers.
    assert_eq!(
        done(&["scan", store, "-inf", "inf"]),
        "-inf\tthe lowest key\n\
         -2.25\tbelow zero\n\
         -0.001\ta small one below zero\n\
         0\tzero\n\
         0.1\ta tenth\n\
         1.5\tone and a half\n\
         3\tthree\n\
         1000\ta thousand\n\
         inf\tthe highest key\n"
    );
    assert_eq!(done(&["delete", store, "0.1"]), "");
    assert_eq!(
        done(&["scan", store, "-0.5", "2.5"]),
        "-0.001\ta small one below zero\n\
         0\tzero\n\
         1.5\tone and a half\n"
    );

    // Another key type than the store has.
    let line = refused(&folder, &["get", "--key-type", "i64", store, "3"]);
    assert!(line.contains("keys of the type float"), "{line}");
    assert!(line.contains("type i64 "), "{line}");
    let line = refused(&folder, &["delete", "--key-type", "text", store, "3"]);
    assert!(line.contains("keys of the type float"), "{line}");
    assert!(line.contains("type text "), "{line}");
    // Keys that are not of the type: "not a number" is none.
    for (arguments, key) in [
        (vec!["put", store, "nan", "not a number"], "nan"),
        (vec!["get", store, "one"], "one"),
        (vec!["delete", store, "1,5"], "1,5"),
        (vec!["scan", store, "0", "NaN"], "NaN"),
    ] {
        let line = refused(&folder, &arguments);
        assert!(line.contains(&format!("{key:?}")), "{line}");
        assert!(line.contains("not a key of the type float"), "{line}");
    }

    let stats = done(&["stats", store]);
    assert!(
        stats.lines().any(|line| line == "key type: float"),
        "{stats}"
    );
    assert_eq!(stat(&stats, "next sequence number"), 11);
    sound(&folder, store);
}
