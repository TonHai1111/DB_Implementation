//! One store in a process of its own: the program is started again, does
//! the check and the timed run of that store, and hands its result back in
//! a file.
//!
//! In one shared process the memory and the bytes written of one store
//! cannot be told from those of the others.

use std::ffi::OsString;
use std::fs;
use std::io;
use std::path::Path;
use std::process::{Command, Stdio};

use crate::outcome::{self, Outcome};

/// Starts `program` with `arguments`, waits for its end and reads the
/// result it left in `result_file`. The file is removed, before and after:
/// a result is never one of an earlier run.
///
/// An error is the reason the store has no result, in one line: the
/// program cannot be started, it ended with a failure, in which case what
/// it wrote to its error output is part of the reason, it ended without a
/// result, or its result cannot be read.
pub(crate) fn run(
    program: &Path,
    arguments: &[OsString],
    result_file: &Path,
) -> Result<Outcome, String> {
    remove(result_file)?;
    let ended = Command::new(program)
        .args(arguments)
        .stdin(Stdio::null())
        .output()
        .map_err(|error| format!("its process cannot be started: {error}"))?;
    let text = fs::read_to_string(result_file);
    remove(result_file)?;

    if !ended.status.success() {
        let how = match ended.status.code() {
            Some(code) => format!("the exit code {code}"),
            // Ended by the system, for example by a signal.
            None => ended.status.to_string(),
        };
        let said = String::from_utf8_lossy(&ended.stderr);
        let said: Vec<&str> = said
            .lines()
            .map(|line| line.trim().trim_start_matches("pli-compare: "))
            .filter(|line| !line.is_empty())
            .collect();
        return Err(if said.is_empty() {
            format!("its process ended with {how}")
        } else {
            format!("its process ended with {how}: {}", said.join("; "))
        });
    }
    match text {
        Ok(text) => {
            outcome::read(&text).map_err(|error| format!("its result cannot be read: {error}"))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            Err("its process ended without a result".to_string())
        }
        Err(error) => Err(format!("its result cannot be read: {error}")),
    }
}

/// Removes the result file. It is no error when there is none.
fn remove(result_file: &Path) -> Result<(), String> {
    match fs::remove_file(result_file) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(format!(
            "its result file {} cannot be removed: {error}",
            result_file.display()
        )),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::env;

    /// The program of these tests. It is not `pli-compare`: it knows
    /// nothing of a result file, and it refuses an option it does not know.
    fn this_program() -> std::path::PathBuf {
        env::current_exe().expect("the path of the test program")
    }

    fn arguments(line: &str) -> Vec<OsString> {
        line.split_whitespace().map(OsString::from).collect()
    }

    #[test]
    fn a_child_that_fails_gives_the_reason_with_its_exit_code_and_what_it_said() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let result_file = folder.path().join("result");
        let error = run(
            &this_program(),
            &arguments("--no-such-option-of-a-test-program"),
            &result_file,
        )
        .expect_err("a child that fails");
        assert!(
            error.starts_with("its process ended with the exit code "),
            "{error}"
        );
        // What the child wrote to its error output is the rest.
        assert!(
            error.contains("no-such-option-of-a-test-program"),
            "{error}"
        );
        assert_eq!(error.lines().count(), 1, "{error}");
    }

    #[test]
    fn a_child_that_fails_has_no_result_even_when_a_file_is_there() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let result_file = folder.path().join("result");
        // A whole result, left by an earlier run.
        let earlier = Outcome::LeftOut {
            store: "pli".to_string(),
            message: String::new(),
        };
        fs::write(&result_file, outcome::write(&earlier)).expect("write");
        let error = run(
            &this_program(),
            &arguments("--no-such-option-of-a-test-program"),
            &result_file,
        )
        .expect_err("a child that fails");
        assert!(error.starts_with("its process ended with the exit code "));
        assert!(!result_file.exists());
    }

    #[test]
    fn a_child_that_ends_without_a_result_gives_that_reason() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let result_file = folder.path().join("result");
        // The result of an earlier run is not taken for the one of this.
        let earlier = Outcome::LeftOut {
            store: "pli".to_string(),
            message: String::new(),
        };
        fs::write(&result_file, outcome::write(&earlier)).expect("write");
        // The test program lists its tests and ends with the exit code 0.
        let error =
            run(&this_program(), &arguments("--list"), &result_file).expect_err("no result");
        assert_eq!(error, "its process ended without a result");
    }

    #[test]
    fn a_program_that_cannot_be_started_gives_that_reason() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let error = run(
            &folder.path().join("no-such-program"),
            &[],
            &folder.path().join("result"),
        )
        .expect_err("no program");
        assert!(
            error.starts_with("its process cannot be started: "),
            "{error}"
        );
    }
}
