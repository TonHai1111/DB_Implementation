//! The performance program: reads a configuration from the command line,
//! runs it and prints the report as one table.

use std::env;
use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;

use pli_bench::{run, Config};

const USAGE: &str = "\
Usage: pli-bench [OPTIONS]

Puts keys into a new store, closes it, opens it again, looks keys up and
scans key ranges. Prints the counts and the timings as one table.

Options:
  --keys <N>             the number of keys to put            [100000]
  --pattern <NAME>       sequential, random or drifting       [sequential]
  --seed <N>             the seed of the random numbers       [1]
  --bucket-capacity <N>  the entries a bucket holds           [1000]
  --lookups <N>          the number of point lookups          [1000]
  --scans <N>            the number of scans                  [100]
  --scan-width <N>       the width of a scan in keys          [100]
  --sync-writes          force every put to disk before it is confirmed:
                         safe from a power cut, and slower
  --folder <PATH>        a missing or empty folder for the store; it is
                         kept. Without it the store is in a temporary
                         folder that is removed after the run.
  --help                 print this text
";

/// What the command line asks for.
#[derive(Debug, PartialEq)]
enum Command {
    /// Run this configuration, in this folder if one is named.
    Run(Config, Option<PathBuf>),
    /// Print the usage text.
    Help,
}

/// Reads the command line, without the name of the program. Every option
/// that is not there keeps its default.
fn parse(arguments: &[String]) -> Result<Command, String> {
    let mut config = Config::default();
    let mut folder = None;
    let mut arguments = arguments.iter();
    while let Some(option) = arguments.next() {
        if option == "--help" {
            return Ok(Command::Help);
        }
        // The one option with no value.
        if option == "--sync-writes" {
            config.sync_writes = true;
            continue;
        }
        let Some(value) = arguments.next() else {
            return Err(format!("the option {option} needs a value"));
        };
        let bad = |_| format!("the value {value:?} of {option} is not a number");
        match option.as_str() {
            "--keys" => config.keys = value.parse().map_err(bad)?,
            "--pattern" => config.pattern = value.parse()?,
            "--seed" => config.seed = value.parse().map_err(bad)?,
            "--bucket-capacity" => config.bucket_capacity = value.parse().map_err(bad)?,
            "--lookups" => config.lookups = value.parse().map_err(bad)?,
            "--scans" => config.scans = value.parse().map_err(bad)?,
            "--scan-width" => config.scan_width = value.parse().map_err(bad)?,
            "--folder" => folder = Some(PathBuf::from(value)),
            _ => return Err(format!("unknown option {option}")),
        }
    }
    Ok(Command::Run(config, folder))
}

fn main() -> ExitCode {
    let arguments: Vec<String> = env::args().skip(1).collect();
    let (config, folder) = match parse(&arguments) {
        Ok(Command::Run(config, folder)) => (config, folder),
        Ok(Command::Help) => {
            print!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        Err(message) => {
            eprintln!("pli-bench: {message}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    // A folder of our own is removed after the run. A folder that was named
    // is kept.
    let temporary = folder.is_none();
    let folder =
        folder.unwrap_or_else(|| env::temp_dir().join(format!("pli-bench-{}", std::process::id())));
    let result = run(&config, &folder);
    if temporary {
        // Best effort: the report matters more than a folder that is left.
        let _ = fs::remove_dir_all(&folder);
    }
    match result {
        Ok(report) => {
            print!("{report}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("pli-bench: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pli_bench::Pattern;

    fn arguments(line: &str) -> Vec<String> {
        line.split_whitespace().map(String::from).collect()
    }

    #[test]
    fn no_argument_gives_the_default_configuration_and_no_folder() {
        assert_eq!(parse(&[]), Ok(Command::Run(Config::default(), None)));
    }

    #[test]
    fn every_option_is_read() {
        let line = "--keys 500 --pattern drifting --seed 9 --bucket-capacity 32 \
                    --lookups 70 --scans 8 --scan-width 12 --sync-writes \
                    --folder some/where";
        let expected = Config {
            keys: 500,
            pattern: Pattern::Drifting,
            seed: 9,
            bucket_capacity: 32,
            lookups: 70,
            scans: 8,
            scan_width: 12,
            sync_writes: true,
        };
        assert_eq!(
            parse(&arguments(line)),
            Ok(Command::Run(expected, Some(PathBuf::from("some/where"))))
        );
    }

    #[test]
    fn an_option_that_is_not_there_keeps_its_default() {
        let expected = Config {
            pattern: Pattern::Random,
            ..Config::default()
        };
        assert_eq!(
            parse(&arguments("--pattern random")),
            Ok(Command::Run(expected, None))
        );
    }

    #[test]
    fn sync_writes_takes_no_value_and_is_off_without_the_option() {
        let on = Config {
            keys: 5,
            sync_writes: true,
            ..Config::default()
        };
        let off = Config {
            keys: 5,
            ..Config::default()
        };
        assert_eq!(
            parse(&arguments("--sync-writes --keys 5")),
            Ok(Command::Run(on, None))
        );
        assert_eq!(
            parse(&arguments("--keys 5 --sync-writes")),
            Ok(Command::Run(on, None))
        );
        assert_eq!(parse(&arguments("--keys 5")), Ok(Command::Run(off, None)));
    }

    #[test]
    fn help_is_asked_for_anywhere_on_the_line() {
        assert_eq!(parse(&arguments("--help")), Ok(Command::Help));
        assert_eq!(parse(&arguments("--keys 5 --help")), Ok(Command::Help));
    }

    #[test]
    fn a_bad_command_line_is_refused_with_its_reason() {
        let error = |line: &str| parse(&arguments(line)).expect_err("a bad command line");
        assert!(error("--keys").contains("--keys needs a value"));
        assert!(error("--keys many").contains("\"many\" of --keys is not a number"));
        assert!(error("--seed -1").contains("is not a number"));
        assert!(error("--pattern zipf").contains("unknown load pattern"));
        assert!(error("--speed 5").contains("unknown option --speed"));
        assert!(error("extra").contains("needs a value"));
    }

    #[test]
    fn the_usage_text_names_every_option() {
        for option in [
            "--keys",
            "--pattern",
            "--seed",
            "--bucket-capacity",
            "--lookups",
            "--scans",
            "--scan-width",
            "--sync-writes",
            "--folder",
            "--help",
        ] {
            assert!(USAGE.contains(option), "{option}");
        }
    }
}
