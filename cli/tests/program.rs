//! The real program `pli`, run as a process: its output, its error output
//! and its exit code.

use std::path::Path;
use std::process::{Command, Output};

/// Runs the program `pli` with these arguments and waits for its end.
fn pli(arguments: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_pli"))
        .args(arguments)
        .output()
        .expect("run the program pli")
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8(bytes.to_vec()).expect("text")
}

fn path(folder: &Path) -> &str {
    folder.to_str().expect("a path that is text")
}

#[test]
fn a_put_and_a_get_in_two_separate_runs() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let store = folder.path().join("store");
    let put = pli(&["put", path(&store), "42", "forty-two"]);
    assert_eq!(put.status.code(), Some(0));
    assert_eq!(text(&put.stdout), "");
    assert_eq!(text(&put.stderr), "");

    let get = pli(&["get", path(&store), "42"]);
    assert_eq!(get.status.code(), Some(0));
    assert_eq!(get.stdout, b"forty-two\n");
    assert_eq!(text(&get.stderr), "");
}

#[test]
fn a_missing_key_prints_nothing_and_the_exit_code_is_1() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let store = path(folder.path());
    assert_eq!(pli(&["put", store, "1", "one"]).status.code(), Some(0));
    let get = pli(&["get", store, "2"]);
    assert_eq!(get.status.code(), Some(1));
    assert_eq!(text(&get.stdout), "");
    assert_eq!(text(&get.stderr), "");
}

#[test]
fn an_error_is_one_line_on_the_error_output_and_the_exit_code_is_2() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let store = path(folder.path());
    for arguments in [
        vec!["get", store, "not-a-number"],
        vec!["get", store, "1"],
        vec!["frobnicate", store],
        vec![],
    ] {
        let run = pli(&arguments);
        assert_eq!(run.status.code(), Some(2), "{arguments:?}");
        assert_eq!(text(&run.stdout), "", "{arguments:?}");
        let message = text(&run.stderr);
        assert!(message.starts_with("pli: "), "{message}");
        assert_eq!(message.lines().count(), 1, "{message}");
    }
    // The folder had no store, and no command made one.
    assert_eq!(
        std::fs::read_dir(folder.path())
            .expect("read the folder")
            .count(),
        0
    );
}

#[test]
fn help_prints_the_usage_text_and_version_the_version() {
    let help = pli(&["--help"]);
    assert_eq!(help.status.code(), Some(0));
    let usage = text(&help.stdout);
    assert!(usage.starts_with("Usage: pli "), "{usage}");
    for command in [
        "put", "get", "delete", "scan", "nearest", "stats", "check", "--hex",
    ] {
        assert!(usage.contains(command), "{command}");
    }
    assert_eq!(text(&help.stderr), "");

    let version = pli(&["--version"]);
    assert_eq!(version.status.code(), Some(0));
    assert_eq!(
        text(&version.stdout).trim_end(),
        format!("pli {}", env!("CARGO_PKG_VERSION"))
    );
}

#[cfg(unix)]
#[test]
fn an_argument_that_is_not_utf8_is_an_error_with_exit_code_2() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;

    let folder = tempfile::tempdir().expect("a temporary folder");
    let store = folder.path().join("store");
    let not_text = OsStr::from_bytes(b"\xff");
    let as_value = [
        OsStr::new("put"),
        store.as_os_str(),
        OsStr::new("1"),
        not_text,
    ];
    let as_folder = [
        OsStr::new("put"),
        not_text,
        OsStr::new("1"),
        OsStr::new("one"),
    ];
    for arguments in [as_value, as_folder] {
        let run = Command::new(env!("CARGO_BIN_EXE_pli"))
            .args(arguments)
            .current_dir(folder.path())
            .output()
            .expect("run the program pli");
        assert_eq!(run.status.code(), Some(2), "{arguments:?}");
        assert_eq!(text(&run.stdout), "", "{arguments:?}");
        let message = text(&run.stderr);
        assert!(message.starts_with("pli: "), "{message}");
        assert!(message.contains("UTF-8"), "{message}");
        assert_eq!(message.lines().count(), 1, "{message}");
    }
    // No store was made.
    assert!(!store.exists());
    assert_eq!(
        std::fs::read_dir(folder.path())
            .expect("read the folder")
            .count(),
        0
    );
}

#[test]
fn a_store_of_signed_keys_takes_a_negative_number_as_a_key_and_not_as_an_option() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let store = folder.path().join("store");
    let put = pli(&["put", "--key-type", "i64", path(&store), "-5", "minus five"]);
    assert_eq!(put.status.code(), Some(0));
    assert_eq!(text(&put.stderr), "");

    let get = pli(&["get", path(&store), "-5"]);
    assert_eq!(get.status.code(), Some(0));
    assert_eq!(text(&get.stdout).trim_end(), "minus five");

    let scan = pli(&["scan", path(&store), "-10", "10"]);
    assert_eq!(scan.status.code(), Some(0));
    assert_eq!(text(&scan.stdout).trim_end(), "-5\tminus five");

    // Another key type than the store has, and no key type at all.
    for arguments in [
        vec!["get", "--key-type", "text", path(&store), "-5"],
        vec!["get", path(&store), "-5", "--key-type"],
        vec!["get", "--key-type", "number", path(&store), "-5"],
    ] {
        let output = pli(&arguments);
        assert_eq!(output.status.code(), Some(2), "{arguments:?}");
        assert_eq!(text(&output.stdout), "");
        let error_output = text(&output.stderr);
        assert!(error_output.starts_with("pli: "), "{error_output}");
        assert_eq!(error_output.lines().count(), 1, "{error_output}");
    }
}
