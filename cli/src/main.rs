//! The program `pli`: hands the command line, the standard output and the
//! error output to [`pli_cli::run`] and ends with the exit code it returns.

use std::env;
use std::io;
use std::process::ExitCode;

fn main() -> ExitCode {
    let arguments: Vec<String> = env::args().skip(1).collect();
    ExitCode::from(pli_cli::run(
        &arguments,
        &mut io::stdout(),
        &mut io::stderr(),
    ))
}
