//! Reading the command line of `pli`, by hand.

use std::path::PathBuf;

use pli_local::KeyType;

use crate::hex;

/// What the command line asks for.
#[derive(Debug, PartialEq)]
pub(crate) enum Command {
    /// Work on the store in `folder`. `key_type` is the key type that
    /// `--key-type` names, when the option is given.
    OnStore {
        folder: PathBuf,
        key_type: Option<KeyType>,
        work: Work,
    },
    /// Print the usage text.
    Help,
    /// Print the version.
    Version,
}

/// The work of a command on a store. A key is the text of the command
/// line: it is read as a key when the key type of the store is known.
#[derive(Debug, PartialEq)]
pub(crate) enum Work {
    /// Store the value under the key.
    Put { key: String, value: Vec<u8> },
    /// Print the value of the key, as hexadecimal digits with `hex`.
    Get { key: String, hex: bool },
    /// Delete the key.
    Delete { key: String },
    /// Print the keys from `low` to `high` with their values, the values
    /// as hexadecimal digits with `hex`.
    Scan {
        low: String,
        high: String,
        hex: bool,
    },
    /// Print the `count` keys nearest to the key with their values, the
    /// values as hexadecimal digits with `hex`.
    Nearest {
        key: String,
        count: usize,
        hex: bool,
    },
    /// Print what the store holds.
    Stats,
    /// Check the store for damage.
    Check,
}

/// The names `--key-type` takes, as an error message lists them.
const KEY_TYPE_NAMES: &str = "u64, i64, float or text";

/// Reads the command line, without the name of the program. The message of
/// an error is one line.
///
/// An argument that starts with `--` is an option, wherever it stands:
/// `--key-type`, `--hex`, `--help` or `--version`. The argument after
/// `--key-type` is the name of the key type. After an argument that is only
/// `--`, nothing is an option, so a value or a key can start with `--`. An
/// argument with one `-` at its start is no option, so `-5` is a key.
pub(crate) fn parse(arguments: &[String]) -> Result<Command, String> {
    let mut hex = false;
    let mut key_type = None;
    let mut words: Vec<&str> = Vec::new();
    let mut options_ended = false;
    let mut arguments = arguments.iter();
    while let Some(argument) = arguments.next() {
        if options_ended || !argument.starts_with("--") {
            words.push(argument);
            continue;
        }
        match argument.as_str() {
            "--" => options_ended = true,
            "--help" => return Ok(Command::Help),
            "--version" => return Ok(Command::Version),
            "--hex" => hex = true,
            "--key-type" => {
                let Some(name) = arguments.next() else {
                    return Err(format!(
                        "the option --key-type has no key type after it: \
                         it takes {KEY_TYPE_NAMES}"
                    ));
                };
                let named = KeyType::from_name(name).ok_or_else(|| {
                    format!("unknown key type {name:?}: --key-type takes {KEY_TYPE_NAMES}")
                })?;
                if key_type.replace(named).is_some() {
                    return Err("the option --key-type is given twice".to_string());
                }
            }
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
        "nearest" => (&["<folder>", "<key>", "<count>"], true),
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
    let work = match name {
        "put" => Work::Put {
            key: given[1].to_string(),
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
        "get" => Work::Get {
            key: given[1].to_string(),
            hex,
        },
        "delete" => Work::Delete {
            key: given[1].to_string(),
        },
        "scan" => Work::Scan {
            low: given[1].to_string(),
            high: given[2].to_string(),
            hex,
        },
        "nearest" => Work::Nearest {
            key: given[1].to_string(),
            count: read_count(given[2]).ok_or_else(|| {
                format!(
                    "the count {:?} is not a whole number from 0 up: {usage}",
                    given[2]
                )
            })?,
            hex,
        },
        "stats" => Work::Stats,
        _ => Work::Check,
    };
    Ok(Command::OnStore {
        folder: PathBuf::from(given[0]),
        key_type,
        work,
    })
}

/// The count in `text`: decimal digits and nothing else. A count above
/// the highest `usize` is read as that, since no store holds more keys.
fn read_count(text: &str) -> Option<usize> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    Some(text.parse().unwrap_or(usize::MAX))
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

    /// The command with this work on the folder `some/folder`, with no
    /// `--key-type`.
    fn on_store(work: Work) -> Result<Command, String> {
        Ok(Command::OnStore {
            folder: PathBuf::from("some/folder"),
            key_type: None,
            work,
        })
    }

    fn put(key: &str, value: &[u8]) -> Work {
        Work::Put {
            key: key.to_string(),
            value: value.to_vec(),
        }
    }

    fn get(key: &str, hex: bool) -> Work {
        Work::Get {
            key: key.to_string(),
            hex,
        }
    }

    fn scan(low: &str, high: &str, hex: bool) -> Work {
        Work::Scan {
            low: low.to_string(),
            high: high.to_string(),
            hex,
        }
    }

    fn nearest(key: &str, count: usize, hex: bool) -> Work {
        Work::Nearest {
            key: key.to_string(),
            count,
            hex,
        }
    }

    #[test]
    fn put_is_read_with_its_folder_key_and_value() {
        assert_eq!(
            parse_line("put some/folder 7 seven"),
            on_store(put("7", b"seven"))
        );
    }

    #[test]
    fn a_value_is_taken_as_it_is_with_spaces_and_when_it_is_empty() {
        let arguments = ["put", "some/folder", "1", "two words"].map(String::from);
        assert_eq!(parse(&arguments), on_store(put("1", b"two words")));
        let arguments = ["put", "some/folder", "1", ""].map(String::from);
        assert_eq!(parse(&arguments), on_store(put("1", b"")));
    }

    #[test]
    fn put_with_hex_takes_the_value_as_hexadecimal_digits() {
        let expected = || on_store(put("7", &[0x00, 0xff, 0x10]));
        assert_eq!(parse_line("put --hex some/folder 7 00ff10"), expected());
        assert_eq!(parse_line("--hex put some/folder 7 00FF10"), expected());
        assert_eq!(parse_line("put some/folder 7 00ff10 --hex"), expected());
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
        assert_eq!(parse_line("get some/folder 7"), on_store(get("7", false)));
        assert_eq!(
            parse_line("get some/folder 7 --hex"),
            on_store(get("7", true))
        );
        assert_eq!(
            parse_line("delete some/folder 7"),
            on_store(Work::Delete {
                key: "7".to_string()
            })
        );
        assert_eq!(parse_line("stats some/folder"), on_store(Work::Stats));
        assert_eq!(parse_line("check some/folder"), on_store(Work::Check));
    }

    #[test]
    fn scan_is_read_with_the_two_ends_of_its_range() {
        assert_eq!(
            parse_line("scan some/folder 3 9"),
            on_store(scan("3", "9", false))
        );
        assert_eq!(
            parse_line("scan --hex some/folder 3 9"),
            on_store(scan("3", "9", true))
        );
    }

    #[test]
    fn nearest_is_read_with_its_folder_key_and_count() {
        assert_eq!(
            parse_line("nearest some/folder 40 3"),
            on_store(nearest("40", 3, false))
        );
        assert_eq!(
            parse_line("nearest some/folder -1.5 0"),
            on_store(nearest("-1.5", 0, false))
        );
        for line in [
            "nearest --hex some/folder 40 3",
            "nearest some/folder 40 3 --hex",
        ] {
            assert_eq!(parse_line(line), on_store(nearest("40", 3, true)), "{line}");
        }
    }

    #[test]
    fn a_count_above_what_a_store_can_hold_is_read_as_the_highest_count() {
        assert_eq!(
            parse_line("nearest some/folder 40 99999999999999999999999999"),
            on_store(nearest("40", usize::MAX, false))
        );
    }

    #[test]
    fn a_count_that_is_not_a_whole_number_from_0_up_is_refused_and_named() {
        for count in ["three", "-1", "1.5", "+3", "3x", "0x10"] {
            let error = error_of(&format!("nearest f 40 {count}"));
            assert!(
                error.contains(&format!("the count {count:?} is not a whole number")),
                "{error}"
            );
        }
        let arguments = ["nearest", "f", "40", ""].map(String::from);
        let error = parse(&arguments).expect_err("an error");
        assert!(error.contains("the count \"\" is not"), "{error}");
    }

    #[test]
    fn a_key_is_kept_as_the_text_of_the_command_line() {
        // What the text is as a key is told when the key type of the
        // store is known.
        for key in ["seven", "+1", "1.5", "-inf", "18446744073709551616"] {
            assert_eq!(
                parse_line(&format!("get some/folder {key}")),
                on_store(get(key, false))
            );
        }
        let arguments = ["get", "some/folder", ""].map(String::from);
        assert_eq!(parse(&arguments), on_store(get("", false)));
    }

    #[test]
    fn a_negative_number_is_a_key_and_not_an_option() {
        assert_eq!(
            parse_line("put some/folder -5 v"),
            on_store(put("-5", b"v"))
        );
        assert_eq!(parse_line("get some/folder -5"), on_store(get("-5", false)));
        assert_eq!(
            parse_line("delete some/folder -5"),
            on_store(Work::Delete {
                key: "-5".to_string()
            })
        );
        assert_eq!(
            parse_line("scan some/folder -10 -1.5"),
            on_store(scan("-10", "-1.5", false))
        );
    }

    #[test]
    fn the_option_key_type_is_read_with_each_name_wherever_it_stands() {
        for (name, named) in [
            ("u64", KeyType::U64),
            ("i64", KeyType::I64),
            ("float", KeyType::Float),
            ("text", KeyType::Text),
        ] {
            for line in [
                format!("--key-type {name} put some/folder k v"),
                format!("put --key-type {name} some/folder k v"),
                format!("put some/folder k v --key-type {name}"),
            ] {
                assert_eq!(
                    parse_line(&line),
                    Ok(Command::OnStore {
                        folder: PathBuf::from("some/folder"),
                        key_type: Some(named),
                        work: put("k", b"v"),
                    }),
                    "{line}"
                );
            }
        }
    }

    #[test]
    fn every_command_on_a_store_takes_the_option_key_type() {
        for line in [
            "put f k v",
            "get f k",
            "delete f k",
            "scan f a b",
            "nearest f a 3",
            "stats f",
            "check f",
        ] {
            let command = parse_line(&format!("{line} --key-type text")).expect("a command");
            let Command::OnStore { key_type, .. } = command else {
                panic!("{line}: not a command on a store");
            };
            assert_eq!(key_type, Some(KeyType::Text), "{line}");
        }
    }

    #[test]
    fn the_option_key_type_without_a_name_is_refused_with_the_four_names() {
        for line in ["put f 1 v --key-type", "--key-type"] {
            let error = error_of(line);
            assert!(error.contains("--key-type"), "{error}");
            assert!(error.contains("u64, i64, float or text"), "{error}");
        }
    }

    #[test]
    fn the_option_key_type_with_an_unknown_name_is_refused_with_the_four_names() {
        for name in ["string", "U64", "u32", "--hex", ""] {
            let arguments = ["put", "--key-type", name, "f", "1", "v"].map(String::from);
            let error = parse(&arguments).expect_err("an error");
            assert!(!error.contains('\n'), "{error}");
            assert!(
                error.contains(&format!("unknown key type {name:?}")),
                "{error}"
            );
            assert!(error.contains("u64, i64, float or text"), "{error}");
        }
    }

    #[test]
    fn the_option_key_type_given_twice_is_refused() {
        let error = error_of("put f 1 v --key-type text --key-type text");
        assert!(error.contains("--key-type is given twice"), "{error}");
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
            ("nearest", "<folder>"),
            ("nearest f", "<key>"),
            ("nearest f 40", "<count>"),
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
            "nearest f 40 3 more",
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
            parse_line("put --hex some/folder 1 -- 2d2d"),
            on_store(put("1", b"--"))
        );
        assert_eq!(
            parse_line("put some/folder 1 -- --help"),
            on_store(put("1", b"--help"))
        );
        assert_eq!(
            parse_line("get some/folder -- --key-type"),
            on_store(get("--key-type", false))
        );
    }
}
