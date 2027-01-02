//! The command-line program `pli`: the portable PLI key-value store from a
//! terminal.
//!
//! The crate is a library with one public function, [`run`], and the
//! program `pli`, whose `main` only calls it. So a test runs a whole
//! command without starting a process.

mod args;
mod command;
mod hex;

use std::ffi::OsStr;
use std::io::Write;

/// What `pli --help` prints.
const USAGE: &str = "\
Usage: pli [--key-type <type>] [--hex] <command> <folder> [arguments]

Uses the PLI key-value store in <folder> from a terminal. Every command
opens the store, does its work and closes it.

Commands:
  put <folder> <key> <value>   store the value under the key
  get <folder> <key>           print the value of the key and a line end;
                               for a key that is not there print nothing,
                               and the exit code is 1
  delete <folder> <key>        delete the key
  scan <folder> <low> <high>   print one line for each key from <low> to
                               <high>, ascending: the key, a tab, the value
  nearest <folder> <key> <count>
                               print one line for each of the <count> keys
                               nearest to <key>, as scan prints a line:
                               nearest first, and of two keys at the same
                               distance the lower one first; only
                               for stores of the key types u64, i64 and float
  stats <folder>               print what the store holds, and its key type
  check <folder>               read every file of the store and print every
                               problem found, one per line, and a last line
                               that says whether the store is sound; the
                               exit code is 1 for a damaged store; nothing
                               in the folder is changed

put and delete make a new store in an empty or missing folder. The other
commands fail on a folder with no store. A value is text.

A store has one key type, named with --key-type when the store is made.
Every later command reads the key type from the store. The four key types,
and how a key of each is written:
  u64      a whole number from 0 to 18446744073709551615, such as 42;
           the key type of a store made without --key-type
  i64      a whole number from -9223372036854775808 to 9223372036854775807,
           such as -5
  float    a floating-point number, such as 1.5, -2, 1e10, inf or -inf;
           \"not a number\" is no key, and -0 is the key 0
  text     any text, such as alice; the order of text keys is the order of
           their bytes in UTF-8
A key that starts with one - is a key, not an option. scan and nearest print
a key as it is written here. In a text key scan prints a tab as \\t, a line
feed as \\n, a carriage return as \\r and a backslash as \\\\, so a line is
always one key, a tab and the value. A key on the command line is taken as
it is typed.

Options:
  --key-type <type>
               the key type of the store: u64, i64, float or text. put and
               delete make a new store of this key type. On a folder that
               holds a store the option is not needed, and a command with
               another key type than the store has fails and changes
               nothing.
  --hex        put takes the value as hexadecimal digits, two for a byte;
               get, scan and nearest print values that way. Without it,
               they refuse a value that is not valid UTF-8 text.
  --           what follows is no option, so a value or a key can start
               with --
  --help       print this text
  --version    print the version

Exit codes: 0 done; 1 the key is not there (get), or the store is damaged
(check); 2 an error, with one line on the error output.
";

/// Runs one command of `pli` and returns the exit code of the program.
///
/// `arguments` is the command line without the name of the program, as
/// `String`s or as the `OsString`s of `std::env::args_os`.
/// `output` gets what the command prints, and `error_output` gets the
/// message of an error, as one line that starts with `pli: `.
///
/// The exit code is 0 when the command did its work. It is 1 when `get`
/// found no value for the key, and when `check` found the store damaged.
/// It is 2 for an error: a wrong command, a missing or extra argument, a
/// key that is not a key of the key type of the store, a count of `nearest`
/// that is not a whole number from 0 up, `nearest` on a store of text keys,
/// a `--key-type` that names no key type or another one than the store has,
/// a store that is in use, a store that cannot be opened, an argument that
/// is not valid UTF-8 text, and anything else that kept the command from
/// its work. Then nothing was written to `output`.
pub fn run<A: AsRef<OsStr>>(
    arguments: &[A],
    output: &mut dyn Write,
    error_output: &mut dyn Write,
) -> u8 {
    let result = text_arguments(arguments).and_then(|arguments| args::parse(&arguments));
    let result = result.and_then(|command| match command {
        args::Command::Help => Ok((USAGE.to_string(), 0)),
        args::Command::Version => Ok((format!("pli {}\n", env!("CARGO_PKG_VERSION")), 0)),
        command => command::execute(&command),
    });
    let result = result.and_then(|(text, code)| {
        output
            .write_all(text.as_bytes())
            .and_then(|()| output.flush())
            .map_err(|error| format!("the output cannot be written: {error}"))?;
        Ok(code)
    });
    match result {
        Ok(code) => code,
        Err(message) => {
            // An argument or a folder name in the message can hold a line
            // end: it is escaped, so the message stays one line.
            let message = message.replace('\n', "\\n").replace('\r', "\\r");
            // Nothing more can be done when this fails too.
            let _ = writeln!(error_output, "pli: {message}");
            2
        }
    }
}

/// The arguments as text. One that is not valid UTF-8 is an error that
/// gives its place on the command line, counted from 1.
fn text_arguments<A: AsRef<OsStr>>(arguments: &[A]) -> Result<Vec<String>, String> {
    arguments
        .iter()
        .enumerate()
        .map(|(index, argument)| match argument.as_ref().to_str() {
            Some(text) => Ok(text.to_string()),
            None => Err(format!(
                "the argument {} is not valid UTF-8 text",
                index + 1
            )),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;

    fn run_line(line: &str) -> (u8, String, String) {
        let arguments: Vec<String> = line.split_whitespace().map(String::from).collect();
        let (mut output, mut error_output) = (Vec::new(), Vec::new());
        let code = run(&arguments, &mut output, &mut error_output);
        (
            code,
            String::from_utf8(output).expect("text"),
            String::from_utf8(error_output).expect("text"),
        )
    }

    #[test]
    fn help_prints_the_usage_text_with_every_command() {
        let (code, output, error_output) = run_line("--help");
        assert_eq!(code, 0);
        assert_eq!(output, USAGE);
        assert_eq!(error_output, "");
        for word in [
            "put <folder> <key> <value>",
            "get <folder> <key>",
            "delete <folder> <key>",
            "scan <folder> <low> <high>",
            "nearest <folder> <key> <count>",
            "nearest first",
            "for stores of the key types u64, i64 and float",
            "stats <folder>",
            "check <folder>",
            "--hex",
            "--key-type <type>",
            "u64, i64, float or text",
            "u64      a whole number from 0 to 18446744073709551615",
            "i64      a whole number from -9223372036854775808 to 9223372036854775807",
            "float    a floating-point number, such as 1.5, -2, 1e10, inf or -inf",
            "text     any text",
            "a tab as \\t",
            "--help",
            "--version",
        ] {
            assert!(output.contains(word), "{word}");
        }
    }

    #[test]
    fn version_prints_the_name_and_the_version() {
        let (code, output, error_output) = run_line("--version");
        assert_eq!(code, 0);
        assert_eq!(output, format!("pli {}\n", env!("CARGO_PKG_VERSION")));
        assert_eq!(error_output, "");
    }

    #[test]
    fn an_error_of_the_command_line_is_one_line_on_the_error_output_and_code_2() {
        for line in ["", "push f 1 v", "get f", "get f 1 more", "get f seven"] {
            let (code, output, error_output) = run_line(line);
            assert_eq!(code, 2, "{line}");
            assert_eq!(output, "", "{line}");
            assert!(error_output.starts_with("pli: "), "{error_output}");
            assert!(error_output.ends_with('\n'), "{error_output}");
            assert_eq!(error_output.lines().count(), 1, "{error_output}");
        }
    }

    #[test]
    fn an_error_with_a_line_end_in_an_argument_is_still_one_line() {
        let option_like = [
            "put",
            "folder-that-is-never-made",
            "1",
            "---\ntitle: x\r\n---",
        ];
        let folder_name = ["get", "no\nfolder\rhere", "1"];
        for (arguments, escaped) in [
            (&option_like[..], "---\\ntitle: x\\r\\n---"),
            (&folder_name[..], "no\\nfolder\\rhere"),
        ] {
            let (mut output, mut error_output) = (Vec::new(), Vec::new());
            let code = run(arguments, &mut output, &mut error_output);
            let error_output = String::from_utf8(error_output).expect("text");
            assert_eq!(code, 2, "{error_output}");
            assert!(output.is_empty());
            assert!(error_output.starts_with("pli: "), "{error_output}");
            assert!(error_output.ends_with('\n'), "{error_output}");
            assert_eq!(error_output.lines().count(), 1, "{error_output}");
            assert!(!error_output.contains('\r'), "{error_output}");
            assert!(error_output.contains(escaped), "{error_output}");
        }
        assert!(!std::path::Path::new("folder-that-is-never-made").exists());
    }

    /// An output that cannot be written to.
    struct Closed;

    impl Write for Closed {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(io::Error::new(io::ErrorKind::BrokenPipe, "closed"))
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[cfg(unix)]
    #[test]
    fn an_argument_that_is_not_utf8_is_an_error_that_says_which() {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;

        let arguments = [
            OsString::from("put"),
            OsString::from("folder-that-is-never-made"),
            OsString::from("1"),
            OsString::from_vec(vec![b'a', 0xff]),
        ];
        let (mut output, mut error_output) = (Vec::new(), Vec::new());
        let code = run(&arguments, &mut output, &mut error_output);
        assert_eq!(code, 2);
        assert!(output.is_empty());
        assert_eq!(
            String::from_utf8(error_output).expect("text"),
            "pli: the argument 4 is not valid UTF-8 text\n"
        );
        assert!(!std::path::Path::new("folder-that-is-never-made").exists());
    }

    #[test]
    fn an_output_that_cannot_be_written_is_an_error() {
        let mut error_output = Vec::new();
        let code = run(&["--help".to_string()], &mut Closed, &mut error_output);
        assert_eq!(code, 2);
        let error_output = String::from_utf8(error_output).expect("text");
        assert!(error_output.starts_with("pli: the output cannot be written"));
    }
}
