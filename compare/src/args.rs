//! The command line of `pli-compare`, read by hand.

use std::path::PathBuf;

use pli_bench::Pattern;

use crate::store::STORE_NAMES;

/// The configuration of one run. `Config::default()` gives the defaults of
/// the program.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Config {
    /// The names of the stores, in the order of the table. No name twice.
    pub(crate) stores: Vec<String>,
    /// The number of keys of the check that is made before a store is
    /// timed.
    pub(crate) check_keys: usize,
    /// The number of keys that are put. No key is put twice.
    pub(crate) keys: usize,
    /// The load pattern: the order and the place of the keys.
    pub(crate) pattern: Pattern,
    /// The seed of the random numbers. The same seed gives the same keys,
    /// values, lookups and scans.
    pub(crate) seed: u64,
    /// The size of every value in bytes.
    pub(crate) value_size: usize,
    /// The number of point lookups: half for keys that were put, half for
    /// keys that were not.
    pub(crate) lookups: usize,
    /// The number of scans of each width.
    pub(crate) scans: usize,
    /// The widths of the scans in keys. Each at least 1, none twice.
    pub(crate) scan_widths: Vec<usize>,
    /// For this project's store: the entries a bucket holds. At least 1.
    pub(crate) bucket_capacity: usize,
    /// For this project's store: the highest number of open buckets. At
    /// least 1.
    pub(crate) open_buckets: usize,
    /// The folder the folders of the stores are made in, and kept. Without
    /// it they are in a temporary folder that is removed after the run.
    pub(crate) folder: Option<PathBuf>,
    /// Every store runs in this one process. Without it the program starts
    /// itself again once for each store.
    pub(crate) in_process: bool,
    /// For the process of one store: the file its result is written to.
    /// Then there is one store and a folder, nothing is printed, and the
    /// store runs in this process.
    pub(crate) result_file: Option<PathBuf>,
}

impl Default for Config {
    fn default() -> Config {
        Config {
            stores: DEFAULT_STORES.map(String::from).to_vec(),
            check_keys: 1000,
            keys: 100_000,
            pattern: Pattern::Sequential,
            seed: 1,
            value_size: 100,
            lookups: 1000,
            scans: 100,
            scan_widths: vec![100, 10_000],
            bucket_capacity: 1000,
            open_buckets: 16,
            folder: None,
            in_process: false,
            result_file: None,
        }
    }
}

/// The stores of a run that names none, in a program built without the
/// feature `rocksdb`.
#[cfg(not(feature = "rocksdb"))]
const DEFAULT_STORES: [&str; 3] = ["pli", "memory", "redb"];

/// The stores of a run that names none, in a program built with the feature
/// `rocksdb`.
#[cfg(feature = "rocksdb")]
const DEFAULT_STORES: [&str; 4] = ["pli", "memory", "redb", "rocksdb"];

/// What the command line says for the store `rocksdb` in a program that was
/// built without it.
#[cfg(not(feature = "rocksdb"))]
fn built_without_rocksdb(name: &str) -> String {
    format!(
        "the store {name:?} is not in this program, which was built without RocksDB: \
         build it with cargo build --release -p pli-compare --features rocksdb"
    )
}

/// What the command line asks for.
#[derive(Debug, PartialEq)]
pub(crate) enum Command {
    /// Run this configuration.
    Run(Config),
    /// Print the usage text.
    Help,
}

/// Reads the command line, without the name of the program. Every option
/// that is not there keeps its default. An error is a message of one line.
pub(crate) fn parse(arguments: &[String]) -> Result<Command, String> {
    let mut config = Config::default();
    let mut arguments = arguments.iter();
    while let Some(option) = arguments.next() {
        if option == "--help" {
            return Ok(Command::Help);
        }
        if option == "--in-process" {
            // The one option without a value.
            config.in_process = true;
            continue;
        }
        let Some(value) = arguments.next() else {
            return Err(format!("the option {option} needs a value"));
        };
        let number = || {
            value
                .parse::<usize>()
                .map_err(|_| format!("the value {value:?} of {option} is not a number"))
        };
        match option.as_str() {
            "--stores" => config.stores = store_names(value)?,
            "--check-keys" => config.check_keys = number()?,
            "--keys" => config.keys = number()?,
            "--pattern" => config.pattern = value.parse()?,
            "--seed" => {
                config.seed = value
                    .parse()
                    .map_err(|_| format!("the value {value:?} of {option} is not a number"))?
            }
            "--value-size" => config.value_size = number()?,
            "--lookups" => config.lookups = number()?,
            "--scans" => config.scans = number()?,
            "--scan-widths" => config.scan_widths = scan_widths(value)?,
            "--bucket-capacity" => config.bucket_capacity = at_least_1(option, number()?)?,
            "--open-buckets" => config.open_buckets = at_least_1(option, number()?)?,
            "--folder" => config.folder = Some(PathBuf::from(value)),
            "--result-file" => config.result_file = Some(PathBuf::from(value)),
            _ => return Err(format!("unknown option {option}")),
        }
    }
    if config.result_file.is_some() && (config.stores.len() != 1 || config.folder.is_none()) {
        return Err("--result-file needs one store in --stores and a --folder".to_string());
    }
    Ok(Command::Run(config))
}

fn at_least_1(option: &str, number: usize) -> Result<usize, String> {
    if number == 0 {
        return Err(format!("{option} must be at least 1"));
    }
    Ok(number)
}

/// The parts of a list on the command line: `a,b,c`.
fn list<'a>(option: &str, value: &'a str) -> Result<Vec<&'a str>, String> {
    let parts: Vec<&str> = value.split(',').map(str::trim).collect();
    if parts.iter().any(|part| part.is_empty()) {
        return Err(format!(
            "the value {value:?} of {option} is not a list: write it as a,b,c"
        ));
    }
    Ok(parts)
}

/// The value of `--stores`: names of stores that exist, each once.
fn store_names(value: &str) -> Result<Vec<String>, String> {
    let mut names: Vec<String> = Vec::new();
    for name in list("--stores", value)? {
        #[cfg(not(feature = "rocksdb"))]
        if name == crate::store::NOT_BUILT {
            return Err(built_without_rocksdb(name));
        }
        if !STORE_NAMES.contains(&name) {
            return Err(format!(
                "unknown store {name:?}: use {}",
                STORE_NAMES.join(" or ")
            ));
        }
        if names.iter().any(|taken| taken == name) {
            return Err(format!("the store {name:?} is named twice in --stores"));
        }
        names.push(name.to_string());
    }
    Ok(names)
}

/// The value of `--scan-widths`: numbers from 1 up, each once.
fn scan_widths(value: &str) -> Result<Vec<usize>, String> {
    let mut widths = Vec::new();
    for part in list("--scan-widths", value)? {
        let width: usize = part
            .parse()
            .map_err(|_| format!("the width {part:?} in --scan-widths is not a number"))?;
        if width == 0 {
            return Err("a width in --scan-widths must be at least 1".to_string());
        }
        if widths.contains(&width) {
            return Err(format!("the width {width} is named twice in --scan-widths"));
        }
        widths.push(width);
    }
    Ok(widths)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn arguments(line: &str) -> Vec<String> {
        line.split_whitespace().map(String::from).collect()
    }

    fn error(line: &str) -> String {
        parse(&arguments(line)).expect_err("a bad command line")
    }

    #[test]
    fn no_argument_gives_the_default_configuration() {
        let Ok(Command::Run(config)) = parse(&[]) else {
            panic!("a run");
        };
        assert_eq!(config, Config::default());
        #[cfg(not(feature = "rocksdb"))]
        assert_eq!(config.stores, ["pli", "memory", "redb"]);
        #[cfg(feature = "rocksdb")]
        assert_eq!(config.stores, ["pli", "memory", "redb", "rocksdb"]);
        assert_eq!(config.check_keys, 1000);
        assert_eq!(config.keys, 100_000);
        assert_eq!(config.pattern, Pattern::Sequential);
        assert_eq!(config.seed, 1);
        assert_eq!(config.value_size, 100);
        assert_eq!(config.lookups, 1000);
        assert_eq!(config.scans, 100);
        assert_eq!(config.scan_widths, [100, 10_000]);
        assert_eq!(config.bucket_capacity, 1000);
        assert_eq!(config.open_buckets, 16);
        assert_eq!(config.folder, None);
        assert!(!config.in_process);
        assert_eq!(config.result_file, None);
    }

    #[test]
    fn every_option_is_read() {
        let line =
            "--stores memory,faulty,redb,pli --check-keys 77 --keys 500 --pattern drifting --seed 9 \
                    --value-size 24 --lookups 70 --scans 8 --scan-widths 3,12,5 \
                    --bucket-capacity 32 --open-buckets 4 --folder some/where --in-process";
        let expected = Config {
            stores: vec![
                "memory".to_string(),
                "faulty".to_string(),
                "redb".to_string(),
                "pli".to_string(),
            ],
            check_keys: 77,
            keys: 500,
            pattern: Pattern::Drifting,
            seed: 9,
            value_size: 24,
            lookups: 70,
            scans: 8,
            scan_widths: vec![3, 12, 5],
            bucket_capacity: 32,
            open_buckets: 4,
            folder: Some(PathBuf::from("some/where")),
            in_process: true,
            result_file: None,
        };
        assert_eq!(parse(&arguments(line)), Ok(Command::Run(expected)));
    }

    #[test]
    fn an_option_that_is_not_there_keeps_its_default() {
        let expected = Config {
            stores: vec!["memory".to_string()],
            ..Config::default()
        };
        assert_eq!(
            parse(&arguments("--stores memory")),
            Ok(Command::Run(expected))
        );
    }

    #[test]
    fn the_lowest_values_are_taken() {
        let line = "--check-keys 0 --keys 0 --seed 0 --value-size 0 --lookups 0 --scans 0 \
                    --scan-widths 1 --bucket-capacity 1 --open-buckets 1";
        let expected = Config {
            check_keys: 0,
            keys: 0,
            seed: 0,
            value_size: 0,
            lookups: 0,
            scans: 0,
            scan_widths: vec![1],
            bucket_capacity: 1,
            open_buckets: 1,
            ..Config::default()
        };
        assert_eq!(parse(&arguments(line)), Ok(Command::Run(expected)));
    }

    #[test]
    fn the_store_for_testing_the_check_is_never_in_the_default_list() {
        assert!(!Config::default().stores.iter().any(|name| name == "faulty"));
        assert!(STORE_NAMES.contains(&"faulty"));
    }

    #[test]
    fn help_is_asked_for_anywhere_on_the_line() {
        assert_eq!(parse(&arguments("--help")), Ok(Command::Help));
        assert_eq!(parse(&arguments("--keys 5 --help")), Ok(Command::Help));
    }

    #[test]
    fn a_wrong_option_is_refused_with_its_reason() {
        assert!(error("--speed 5").contains("unknown option --speed"));
        assert!(error("extra").contains("needs a value"));
        assert!(error("--keys").contains("--keys needs a value"));
        // An option of pli-bench that this program does not have.
        assert!(error("--scan-width 5").contains("unknown option --scan-width"));
    }

    #[test]
    fn a_wrong_value_is_refused_with_its_reason() {
        assert!(error("--keys many").contains("\"many\" of --keys is not a number"));
        assert!(error("--check-keys few").contains("\"few\" of --check-keys is not a number"));
        assert!(error("--seed -1").contains("\"-1\" of --seed is not a number"));
        assert!(error("--value-size 1.5").contains("of --value-size is not a number"));
        assert!(error("--lookups x").contains("of --lookups is not a number"));
        assert!(error("--scans x").contains("of --scans is not a number"));
        assert!(error("--pattern zipf").contains("unknown load pattern"));
        assert!(error("--bucket-capacity 0").contains("--bucket-capacity must be at least 1"));
        assert!(error("--open-buckets 0").contains("--open-buckets must be at least 1"));
        assert!(error("--open-buckets x").contains("of --open-buckets is not a number"));
    }

    #[cfg(not(feature = "rocksdb"))]
    #[test]
    fn the_store_rocksdb_is_refused_by_a_program_built_without_it() {
        let expected = "the store \"rocksdb\" is not in this program, which was built without \
                        RocksDB: build it with cargo build --release -p pli-compare \
                        --features rocksdb";
        assert_eq!(error("--stores rocksdb"), expected);
        assert_eq!(error("--stores pli,rocksdb"), expected);
        // Not the message of a name the program does not know.
        assert!(!expected.contains("unknown store"));
    }

    #[cfg(feature = "rocksdb")]
    #[test]
    fn the_store_rocksdb_is_read_by_a_program_built_with_it() {
        let Ok(Command::Run(config)) = parse(&arguments("--stores rocksdb,pli")) else {
            panic!("a run");
        };
        assert_eq!(config.stores, ["rocksdb", "pli"]);
    }

    #[test]
    fn a_wrong_list_of_scan_widths_is_refused_with_its_reason() {
        assert!(error("--scan-widths 10,wide").contains("\"wide\" in --scan-widths"));
        assert!(error("--scan-widths 10,0").contains("must be at least 1"));
        assert!(error("--scan-widths 10,,20").contains("is not a list"));
        assert!(error("--scan-widths ,").contains("is not a list"));
        assert!(error("--scan-widths 10,20,10").contains("10 is named twice"));
    }

    #[test]
    fn an_unknown_store_name_is_refused_with_the_names_that_exist() {
        let message = error("--stores pli,leveldb");
        assert!(message.contains("unknown store \"leveldb\""), "{message}");
        #[cfg(not(feature = "rocksdb"))]
        let names = "use pli or memory or redb or faulty";
        #[cfg(feature = "rocksdb")]
        let names = "use pli or memory or redb or rocksdb or faulty";
        assert!(message.ends_with(names), "{message}");
        assert!(error("--stores pli,").contains("is not a list"));
        assert!(error("--stores pli,memory,pli").contains("\"pli\" is named twice"));
    }

    #[test]
    fn in_process_takes_no_value_and_stands_anywhere_on_the_line() {
        for line in [
            "--in-process --keys 5",
            "--keys 5 --in-process",
            "--in-process --keys 5 --in-process",
        ] {
            let expected = Config {
                keys: 5,
                in_process: true,
                ..Config::default()
            };
            assert_eq!(
                parse(&arguments(line)),
                Ok(Command::Run(expected)),
                "{line}"
            );
        }
        // As the value of another option it is a value.
        assert!(error("--keys --in-process").contains("is not a number"));
    }

    #[test]
    fn the_process_of_one_store_is_given_its_store_its_folder_and_its_result_file() {
        let line = "--stores pli,memory --keys 5 --stores memory --folder base \
                    --result-file base/memory.result";
        let expected = Config {
            stores: vec!["memory".to_string()],
            keys: 5,
            folder: Some(PathBuf::from("base")),
            result_file: Some(PathBuf::from("base/memory.result")),
            ..Config::default()
        };
        assert_eq!(parse(&arguments(line)), Ok(Command::Run(expected)));

        let message = "--result-file needs one store in --stores and a --folder";
        assert_eq!(error("--result-file r --folder base"), message);
        assert_eq!(error("--result-file r --stores pli"), message);
        assert!(error("--result-file").contains("needs a value"));
    }
}
