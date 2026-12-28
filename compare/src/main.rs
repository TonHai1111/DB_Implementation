//! The program `pli-compare`: hands the command line, the standard output
//! and the error output to [`pli_compare::run`] and ends with the exit code
//! it returns.

use std::env;
use std::io;
use std::process::ExitCode;

fn main() -> ExitCode {
    // Not `env::args`, which panics on an argument that is not UTF-8. Such
    // an argument is read with its bad bytes replaced.
    let arguments: Vec<String> = env::args_os()
        .skip(1)
        .map(|argument| argument.to_string_lossy().into_owned())
        .collect();
    ExitCode::from(pli_compare::run(
        &arguments,
        &mut io::stdout(),
        &mut io::stderr(),
    ))
}
