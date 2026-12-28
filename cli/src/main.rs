//! The program `pli`: hands the command line, the standard output and the
//! error output to [`pli_cli::run`] and ends with the exit code it returns.

use std::env;
use std::ffi::OsString;
use std::io;
use std::process::ExitCode;

fn main() -> ExitCode {
    // Not `env::args`, which panics on an argument that is not UTF-8.
    let arguments: Vec<OsString> = env::args_os().skip(1).collect();
    ExitCode::from(pli_cli::run(
        &arguments,
        &mut io::stdout(),
        &mut io::stderr(),
    ))
}
