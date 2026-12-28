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
    for command in ["put", "get", "delete", "scan", "stats", "check", "--hex"] {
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
