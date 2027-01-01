//! The performance program: reads a configuration from the command line,
//! runs it and prints the report as one table.

use std::env;
use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;

use pli_bench::{run, Config, KeyType};

const USAGE: &str = "\
Usage: pli-bench [OPTIONS]

Puts keys into a new store, deletes some of them when asked to, closes it,
opens it again, looks keys up and scans key ranges. Prints the counts and
the timings as one table.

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
  --deletes <N>          the number of keys to delete after   [0]
                         the puts, chosen from the seed; at most --keys
  --writers <N>          the threads that put the keys; every [1]
                         key is still put once; 1 to 256
  --readers <N>          the threads that run the lookups     [0]
                         while one more thread puts as many keys again,
                         above the keys from before; 0 to 256, and with 0
                         the lookups run alone
  --key-type <NAME>      the key type of the store: u64, i64, [u64]
                         float or text. The keys of the pattern are
                         numbers; each becomes a key of the type by a rule
                         that keeps their order. float takes no
                         configuration that can make a key of 2^53 or more
  --folder <PATH>        a missing or empty folder for the store; it is
                         kept. Without it the store is in a temporary
                         folder that is removed after the run.
  --help                 print this text
";

/// The names `--key-type` takes, as an error message lists them.
const KEY_TYPE_NAMES: &str = "u64, i64, float or text";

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
            if option == "--key-type" {
                return Err(format!(
                    "the option --key-type has no key type after it: \
                     it takes {KEY_TYPE_NAMES}"
                ));
            }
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
            "--deletes" => config.deletes = value.parse().map_err(bad)?,
            "--writers" => config.writers = value.parse().map_err(bad)?,
            "--readers" => config.readers = value.parse().map_err(bad)?,
            "--key-type" => {
                config.key_type = KeyType::from_name(value).ok_or_else(|| {
                    format!("unknown key type {value:?}: --key-type takes {KEY_TYPE_NAMES}")
                })?
            }
            "--folder" => folder = Some(PathBuf::from(value)),
            _ => return Err(format!("unknown option {option}")),
        }
    }
    config.check()?;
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
                    --deletes 40 --writers 4 --readers 3 --key-type text \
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
            deletes: 40,
            writers: 4,
            readers: 3,
            key_type: KeyType::Text,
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
    fn a_wrong_value_of_a_new_option_is_refused_with_a_clear_message() {
        let error = |line: &str| parse(&arguments(line)).expect_err("a bad command line");
        assert!(error("--deletes some").contains("\"some\" of --deletes is not a number"));
        assert!(error("--writers -2").contains("\"-2\" of --writers is not a number"));
        assert!(error("--readers 1.5").contains("\"1.5\" of --readers is not a number"));
        assert!(error("--deletes").contains("--deletes needs a value"));
        assert!(error("--writers 0").contains("--writers must be at least 1"));
        assert!(error("--writers 257").contains("--writers must not be above 256"));
        assert!(error("--readers 257").contains("--readers must not be above 256"));
        // The deletes are checked against the keys wherever they stand.
        let too_many = "cannot delete 6 keys of 5";
        assert!(error("--keys 5 --deletes 6").contains(too_many));
        assert!(error("--deletes 6 --keys 5").contains(too_many));
        assert!(error("--deletes 100001").contains("--deletes must not be above --keys"));
    }

    #[test]
    fn the_new_options_take_their_lowest_and_highest_values() {
        let expected = Config {
            keys: 5,
            deletes: 5,
            writers: 256,
            readers: 0,
            ..Config::default()
        };
        assert_eq!(
            parse(&arguments("--keys 5 --deletes 5 --writers 256 --readers 0")),
            Ok(Command::Run(expected, None))
        );
    }

    #[test]
    fn the_option_key_type_is_read_with_each_of_the_four_names() {
        for (name, key_type) in [
            ("u64", KeyType::U64),
            ("i64", KeyType::I64),
            ("float", KeyType::Float),
            ("text", KeyType::Text),
        ] {
            let expected = Config {
                keys: 5,
                key_type,
                ..Config::default()
            };
            for line in [
                format!("--key-type {name} --keys 5"),
                format!("--keys 5 --key-type {name}"),
            ] {
                assert_eq!(
                    parse(&arguments(&line)),
                    Ok(Command::Run(expected, None)),
                    "{line}"
                );
            }
            assert!(USAGE.contains(name), "{name}");
        }
    }

    #[test]
    fn without_the_option_key_type_the_keys_are_u64() {
        let Ok(Command::Run(config, None)) = parse(&arguments("--keys 5")) else {
            panic!("a run");
        };
        assert_eq!(config.key_type, KeyType::U64);
        let Ok(Command::Run(config, None)) = parse(&[]) else {
            panic!("a run");
        };
        assert_eq!(config.key_type, KeyType::U64);
    }

    #[test]
    fn a_missing_or_unknown_key_type_is_refused_with_the_four_names() {
        let error = |line: &str| parse(&arguments(line)).expect_err("a bad command line");
        let names = "u64, i64, float or text";
        for line in ["--key-type", "--keys 5 --key-type"] {
            let message = error(line);
            assert!(message.contains("--key-type has no key type"), "{message}");
            assert!(message.contains(names), "{message}");
        }
        for name in ["string", "U64", "f64", "int", "8"] {
            let message = error(&format!("--key-type {name}"));
            assert!(message.contains("unknown key type"), "{message}");
            assert!(message.contains(&format!("{name:?}")), "{message}");
            assert!(message.contains(names), "{message}");
        }
        // The name is the argument after the option, whatever it is.
        assert!(error("--key-type --keys 5").contains("unknown key type \"--keys\""));
    }

    #[test]
    fn float_keys_with_a_configuration_that_is_too_high_are_refused() {
        let error = |line: &str| parse(&arguments(line)).expect_err("a bad command line");
        let too_many = "--pattern drifting --keys 90071992547395";
        let message = error(&format!("{too_many} --key-type float"));
        assert!(
            message.contains("--key-type float cannot take"),
            "{message}"
        );
        assert!(message.contains("not all exact as an f64"), "{message}");
        // Wherever the option stands, and not for another key type.
        assert!(error(&format!("--key-type float {too_many}")).contains("2^53"));
        for name in ["u64", "i64", "text"] {
            let line = format!("{too_many} --key-type {name}");
            assert!(matches!(parse(&arguments(&line)), Ok(Command::Run(..))));
        }
        let fits = "--pattern drifting --keys 90071992547394 --key-type float";
        assert!(matches!(parse(&arguments(fits)), Ok(Command::Run(..))));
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
            "--deletes",
            "--writers",
            "--readers",
            "--key-type",
            "--folder",
            "--help",
        ] {
            assert!(USAGE.contains(option), "{option}");
        }
    }
}
