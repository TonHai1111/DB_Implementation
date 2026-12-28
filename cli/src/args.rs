//! Reading the command line of `pli`, by hand.

use std::path::PathBuf;

use pli_local::Interval;

use crate::hex;

/// What the command line asks for.
#[derive(Debug, PartialEq)]
pub(crate) enum Command {
    /// Store the value under the key.
    Put {
        folder: PathBuf,
        key: u64,
        value: Vec<u8>,
    },
    /// Print the value of the key, as hexadecimal digits with `hex`.
    Get {
        folder: PathBuf,
        key: u64,
        hex: bool,
    },
    /// Delete the key.
    Delete { folder: PathBuf, key: u64 },
    /// Print the keys in the range with their values, the values as
    /// hexadecimal digits with `hex`.
    Scan {
        folder: PathBuf,
        range: Interval,
        hex: bool,
    },
    /// Print what the store holds.
    Stats { folder: PathBuf },
    /// Check the store for damage.
    Check { folder: PathBuf },
    /// Print the usage text.
    Help,
    /// Print the version.
    Version,
}

/// Reads the command line, without the name of the program. The message of
/// an error is one line.
///
/// An argument that starts with `--` is an option, wherever it stands:
/// `--hex`, `--help` or `--version`. After an argument that is only `--`,
/// nothing is an option, so a value can start with `--`.
pub(crate) fn parse(arguments: &[String]) -> Result<Command, String> {
    let mut hex = false;
    let mut words: Vec<&str> = Vec::new();
    let mut options_ended = false;
    for argument in arguments {
        if options_ended || !argument.starts_with("--") {
            words.push(argument);
            continue;
        }
        match argument.as_str() {
            "--" => options_ended = true,
            "--help" => return Ok(Command::Help),
            "--version" => return Ok(Command::Version),
            "--hex" => hex = true,
            _ => return Err(format!("unknown option {argument}: see pli --help")),
        }
    }
    let Some((&name, given)) = words.split_first() else {
        return Err("no command: see pli --help".to_string());
    };
    let (names, takes_hex): (&[&str], bool) = match name {
        "put" => (&["<folder>", "<key>", "<value>"], true),
        "get" => (&["<folder>", "<key>"], true),
        "delete" => (&["<folder>", "<key>"], false),
        "scan" => (&["<folder>", "<low>", "<high>"], true),
        "stats" | "check" => (&["<folder>"], false),
        _ => return Err(format!("unknown command {name:?}: see pli --help")),
    };
    let usage = format!("pli {name} {}", names.join(" "));
    if let Some(missing) = names.get(given.len()) {
        return Err(format!("the argument {missing} is missing: {usage}"));
    }
    if let Some(extra) = given.get(names.len()) {
        return Err(format!("the argument {extra:?} is one too many: {usage}"));
    }
    if hex && !takes_hex {
        return Err(format!("the command {name} takes no --hex: {usage}"));
    }
    let folder = PathBuf::from(given[0]);
    Ok(match name {
        "put" => Command::Put {
            folder,
            key: key(given[1])?,
            value: if hex {
                hex::decode(given[2]).ok_or_else(|| {
                    format!(
                        "the value {:?} is not hexadecimal digits, two for each byte",
                        given[2]
                    )
                })?
            } else {
                given[2].as_bytes().to_vec()
            },
        },
        "get" => Command::Get {
            folder,
            key: key(given[1])?,
            hex,
        },
        "delete" => Command::Delete {
            folder,
            key: key(given[1])?,
        },
        "scan" => {
            let (low, high) = (key(given[1])?, key(given[2])?);
            let range = Interval::new(low, high).ok_or_else(|| {
                format!("the low key {low} of the range is above its high key {high}")
            })?;
            Command::Scan { folder, range, hex }
        }
        "stats" => Command::Stats { folder },
        _ => Command::Check { folder },
    })
}

/// The key in `text`: a whole number from 0 to the highest `u64`, in
/// decimal digits only.
fn key(text: &str) -> Result<u64, String> {
    let only_digits = !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit());
    text.parse().ok().filter(|_| only_digits).ok_or_else(|| {
        format!(
            "the key {text:?} is not a whole number from 0 to {}",
            u64::MAX
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_line(line: &str) -> Result<Command, String> {
        let arguments: Vec<String> = line.split_whitespace().map(String::from).collect();
        parse(&arguments)
    }

    fn error_of(line: &str) -> String {
        let error = parse_line(line).expect_err("an error");
        assert!(!error.contains('\n'), "{error}");
        error
    }

    fn folder() -> PathBuf {
        PathBuf::from("some/folder")
    }

    #[test]
    fn put_is_read_with_its_folder_key_and_value() {
        assert_eq!(
            parse_line("put some/folder 7 seven"),
            Ok(Command::Put {
                folder: folder(),
                key: 7,
                value: b"seven".to_vec(),
            })
        );
    }

    #[test]
    fn a_value_is_taken_as_it_is_with_spaces_and_when_it_is_empty() {
        let arguments = ["put", "f", "1", "two words"].map(String::from);
        assert_eq!(
            parse(&arguments),
            Ok(Command::Put {
                folder: PathBuf::from("f"),
                key: 1,
                value: b"two words".to_vec(),
            })
        );
        let arguments = ["put", "f", "1", ""].map(String::from);
        assert_eq!(
            parse(&arguments),
            Ok(Command::Put {
                folder: PathBuf::from("f"),
                key: 1,
                value: Vec::new(),
            })
        );
    }

    #[test]
    fn put_with_hex_takes_the_value_as_hexadecimal_digits() {
        let expected = Ok(Command::Put {
            folder: folder(),
            key: 7,
            value: vec![0x00, 0xff, 0x10],
        });
        assert_eq!(parse_line("put --hex some/folder 7 00ff10"), expected);
        assert_eq!(parse_line("--hex put some/folder 7 00FF10"), expected);
        assert_eq!(parse_line("put some/folder 7 00ff10 --hex"), expected);
    }

    #[test]
    fn put_with_hex_refuses_a_value_that_is_not_hexadecimal() {
        for value in ["xyz", "abc", "0x10"] {
            let error = error_of(&format!("put --hex f 1 {value}"));
            assert!(error.contains("not hexadecimal"), "{error}");
            assert!(error.contains(value), "{error}");
        }
    }

    #[test]
    fn get_delete_stats_and_check_are_read() {
        assert_eq!(
            parse_line("get some/folder 7"),
            Ok(Command::Get {
                folder: folder(),
                key: 7,
                hex: false,
            })
        );
        assert_eq!(
            parse_line("get some/folder 7 --hex"),
            Ok(Command::Get {
                folder: folder(),
                key: 7,
                hex: true,
            })
        );
        assert_eq!(
            parse_line("delete some/folder 7"),
            Ok(Command::Delete {
                folder: folder(),
                key: 7,
            })
        );
        assert_eq!(
            parse_line("stats some/folder"),
            Ok(Command::Stats { folder: folder() })
        );
        assert_eq!(
            parse_line("check some/folder"),
            Ok(Command::Check { folder: folder() })
        );
    }

    #[test]
    fn scan_is_read_with_its_range() {
        let range = Interval::new(3, 9).expect("a range");
        assert_eq!(
            parse_line("scan some/folder 3 9"),
            Ok(Command::Scan {
                folder: folder(),
                range,
                hex: false,
            })
        );
        assert_eq!(
            parse_line("scan --hex some/folder 3 9"),
            Ok(Command::Scan {
                folder: folder(),
                range,
                hex: true,
            })
        );
    }

    #[test]
    fn a_scan_with_its_low_key_above_its_high_key_is_refused() {
        let error = error_of("scan f 9 3");
        assert!(error.contains("low key 9"), "{error}");
        assert!(error.contains("high key 3"), "{error}");
    }

    #[test]
    fn the_lowest_and_the_highest_key_are_read() {
        assert_eq!(
            parse_line("scan f 0 18446744073709551615"),
            Ok(Command::Scan {
                folder: PathBuf::from("f"),
                range: Interval::new(0, u64::MAX).expect("a range"),
                hex: false,
            })
        );
    }

    #[test]
    fn a_key_that_is_not_a_number_is_refused() {
        for key in ["seven", "-1", "+1", "1.5", "0x10", "18446744073709551616"] {
            for line in [
                format!("put f {key} v"),
                format!("get f {key}"),
                format!("delete f {key}"),
                format!("scan f {key} 9"),
                format!("scan f 0 {key}"),
            ] {
                let error = error_of(&line);
                assert!(error.contains("is not a whole number"), "{error}");
                assert!(error.contains(key), "{error}");
            }
        }
        let arguments = ["get", "f", ""].map(String::from);
        assert!(parse(&arguments).is_err());
    }

    #[test]
    fn help_and_version_are_read_wherever_they_stand() {
        assert_eq!(parse_line("--help"), Ok(Command::Help));
        assert_eq!(parse_line("get --help"), Ok(Command::Help));
        assert_eq!(parse_line("--version"), Ok(Command::Version));
    }

    #[test]
    fn no_command_and_a_wrong_command_are_refused() {
        assert!(error_of("").contains("no command"));
        let error = error_of("push f 1 v");
        assert!(error.contains("unknown command \"push\""), "{error}");
    }

    #[test]
    fn an_unknown_option_is_refused() {
        let error = error_of("get f 1 --json");
        assert!(error.contains("unknown option --json"), "{error}");
    }

    #[test]
    fn a_missing_argument_is_refused_and_named() {
        for (line, missing) in [
            ("put", "<folder>"),
            ("put f", "<key>"),
            ("put f 1", "<value>"),
            ("get f", "<key>"),
            ("delete f", "<key>"),
            ("scan f 1", "<high>"),
            ("stats", "<folder>"),
            ("check", "<folder>"),
        ] {
            let error = error_of(line);
            assert!(
                error.contains(&format!("the argument {missing} is missing")),
                "{error}"
            );
        }
    }

    #[test]
    fn an_extra_argument_is_refused_and_named() {
        for line in [
            "put f 1 v more",
            "get f 1 more",
            "delete f 1 more",
            "scan f 1 2 more",
            "stats f more",
            "check f more",
        ] {
            let error = error_of(line);
            assert!(error.contains("\"more\" is one too many"), "{error}");
        }
    }

    #[test]
    fn hex_is_refused_by_the_commands_that_have_no_value() {
        for line in ["delete --hex f 1", "stats --hex f", "check --hex f"] {
            let error = error_of(line);
            assert!(error.contains("takes no --hex"), "{error}");
        }
    }

    #[test]
    fn after_two_dashes_nothing_is_an_option() {
        assert_eq!(
            parse_line("put --hex f 1 -- 2d2d"),
            Ok(Command::Put {
                folder: PathBuf::from("f"),
                key: 1,
                value: b"--".to_vec(),
            })
        );
        assert_eq!(
            parse_line("put f 1 -- --help"),
            Ok(Command::Put {
                folder: PathBuf::from("f"),
                key: 1,
                value: b"--help".to_vec(),
            })
        );
    }
}
