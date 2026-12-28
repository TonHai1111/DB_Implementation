//! The comparison program `pli-compare`: one workload against several
//! key-value stores, and one table with a row for each.
//!
//! The crate is a library and the program `pli-compare`, whose `main` only
//! calls [`run`]. The program uses a store through the trait [`KvStore`]
//! and in no other way. There are three stores so far: [`PliStore`], this
//! project's store, [`MemoryStore`], a plain map in memory, and
//! [`RedbStore`], redb, a B-tree store from outside this project. A fourth,
//! `RocksdbStore`, RocksDB, is there when the crate is built with the Cargo
//! feature `rocksdb`, which is off by default: RocksDB is a large C++
//! program that is compiled from source, which takes minutes. A program
//! built without it answers the store name `rocksdb` with one line that
//! says so, and the exit code 2.
//!
//! Before a store is timed it runs a check, and every answer is compared
//! with the answer of a plain map. A store that differs is not timed: it is
//! left out, with a message that shows the first difference.
//! [`FaultyStore`] answers wrongly on purpose, for testing that check.
//!
//! By default each store runs in a process of its own: the program starts
//! itself again once for each store, and that process hands its result
//! back in a file. Then the bytes written and the memory of the process
//! are those of the one store. With `--in-process` every store runs in the
//! one process, and those two are not measured.

mod args;
mod check;
mod child;
mod faulty;
mod memory;
mod outcome;
mod pli;
mod redb;
mod rng;
#[cfg(feature = "rocksdb")]
mod rocksdb;
mod spread;
mod store;
mod system;
mod table;
mod workload;

use std::env;
use std::ffi::OsString;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

pub use faulty::FaultyStore;
pub use memory::MemoryStore;
pub use pli::PliStore;
pub use redb::RedbStore;
#[cfg(feature = "rocksdb")]
pub use rocksdb::RocksdbStore;
pub use store::KvStore;

use args::{Command, Config};
use check::Check;
use outcome::Outcome;
use system::Meter;
use table::Row;
use workload::Workload;

/// The default of `--stores` in the usage text.
#[cfg(not(feature = "rocksdb"))]
macro_rules! usage_of_the_default_stores {
    () => {
        "[pli,memory,redb]"
    };
}

/// The default of `--stores` in the usage text.
#[cfg(feature = "rocksdb")]
macro_rules! usage_of_the_default_stores {
    () => {
        "[pli,memory,redb,rocksdb]"
    };
}

/// What the usage text says about the store `rocksdb`.
#[cfg(not(feature = "rocksdb"))]
macro_rules! usage_of_rocksdb {
    () => {
        "                         rocksdb: RocksDB; not in this program,
                         which was built without it: build it with
                         --features rocksdb
"
    };
}

/// What the usage text says about the store `rocksdb`.
#[cfg(feature = "rocksdb")]
macro_rules! usage_of_rocksdb {
    () => {
        "                         rocksdb: RocksDB, an LSM tree written in
                         C++; its log is on, and no write is forced
                         to disk
"
    };
}

/// What `pli-compare --help` prints.
const USAGE: &str = concat!(
    "\
Usage: pli-compare [OPTIONS]

Runs the same workload against several key-value stores, one after the
other, each in a new folder of its own: open, put the keys, close, open
again, the lookups, the scans, close. Prints the settings of every store
and one table with a row for each store.

Each store runs in a process of its own: the program starts itself again
once for each store. So the bytes written and the most memory used, which
Linux counts for a whole process, are those of one store. A store whose
process fails has a row that says so, with the reason, and the other
stores are still run.

Before a store is timed it runs a check, in another new folder: puts, puts
again to some of the keys, lookups and scans, also after a close and an
open. Every answer is compared with the answer of a plain map. At the
first answer that differs the store is left out: the difference is
printed, the store is not timed, and its row in the table says so.

Options:
  --stores <LIST>        the stores, in the order of the table  ",
    usage_of_the_default_stores!(),
    "
                         pli: the store of this project
                         memory: a plain map in memory
                         redb: redb, a B-tree store written in Rust;
                         a put is not forced to disk, the close is
",
    usage_of_rocksdb!(),
    "\
                         faulty: the plain map with a wrong value for
                         one key; for testing the check, which must
                         leave it out
  --check-keys <N>       the number of keys of the check        [1000]
  --keys <N>             the number of keys to put              [100000]
  --pattern <NAME>       sequential, random or drifting         [sequential]
  --seed <N>             the seed of the random numbers         [1]
  --value-size <N>       the size of every value in bytes       [100]
  --lookups <N>          the number of point lookups: half for  [1000]
                         keys that were put, half for keys that
                         were not
  --scans <N>            the number of scans of each width      [100]
  --scan-widths <LIST>   the widths of the scans in keys        [100,10000]
  --bucket-capacity <N>  pli: the entries a bucket holds        [1000]
  --open-buckets <N>     pli: the highest number of open        [16]
                         buckets
  --folder <PATH>        a folder for the folders of the stores, two for
                         each, missing or empty: one named after the
                         store, and one with -check after the name for
                         its check; they are kept. Without it they are
                         in a temporary folder that is removed after the
                         run.
  --in-process           run every store in this one process. The bytes
                         written and the memory are then not measured.
  --result-file <PATH>   what the program gives the process of one store,
                         with one store in --stores and a --folder: the
                         result is written to this file and nothing is
                         printed
  --help                 print this text

A list is written as a,b,c.

The table says \"not measured\" for the bytes written and for the memory
with --in-process, on a system other than Linux, and when Linux does not
let the program read /proc/self/io or /proc/self/status.

Exit codes: 0 done, and every store agreed with the plain map; 1 a store
was left out because its answers differ, the process of a store failed, or
the run failed; 2 a wrong option, a wrong value or an unknown store name.
An error is one line on the error output.
"
);

/// Runs `pli-compare` and returns the exit code of the program.
///
/// `arguments` is the command line without the name of the program.
/// `output` gets the settings and the table, and `error_output` gets the
/// message of an error, as one line that starts with `pli-compare: `.
///
/// The exit code is 0 when the run was done and printed, and every store
/// agreed with the plain map in its check. It is 2 for a wrong command
/// line: a wrong option, a wrong value or an unknown store name; then no
/// store was opened and no folder was made. It is 1 when a store was left
/// out because its answers in the check differ: then the difference, the
/// table with the other stores and the result are written to `output`, and
/// the result is on `error_output` too. It is also 1 when the run itself
/// failed: a folder that is not empty, an error of a store, an output that
/// cannot be written; then, as with 2, nothing was written to `output`.
///
/// The library can be asked for either way of running the stores:
///
/// - With `--in-process` among the arguments every store runs in the
///   process of the caller. The bytes written and the memory are then not
///   measured.
/// - Without it each store runs in a process of its own: the program of
///   the caller, [`std::env::current_exe`], is started once for each store
///   with the arguments of this call and `--stores`, `--folder` and
///   `--result-file` for the one store after them, and its result is read
///   from that file. That program must hand its command line to this
///   function, as `pli-compare` does. A store whose process fails or ends
///   without a result has a row that says it failed, with the reason; the
///   other stores are still run, and the exit code is 1.
///
/// With `--result-file` this is the process of one store: it does the
/// check and the timed run, writes the result to the file and nothing to
/// `output`. The exit code is 0 when the file was written, also for a
/// store that was left out, which the file says.
pub fn run(arguments: &[String], output: &mut dyn Write, error_output: &mut dyn Write) -> u8 {
    let result = match args::parse(arguments) {
        Ok(Command::Help) => Ok((USAGE.to_string(), None)),
        Ok(Command::Run(config)) => {
            // The program of this process, to start again for each store.
            // Not asked for when it is not needed.
            let program = || {
                env::current_exe()
                    .map_err(|error| format!("the path of this program is not known: {error}"))
            };
            let printed = match (&config.result_file, &config.folder) {
                (Some(result_file), Some(base)) => {
                    one_store_to_file(&config, base, result_file).map(|()| (String::new(), None))
                }
                _ if config.in_process => compare(&config, arguments, None),
                _ => compare(&config, arguments, Some(&program)),
            };
            printed.map_err(|message| (1, message))
        }
        Err(message) => Err((2, message)),
    };
    let result = result.and_then(|(text, left_out)| {
        output
            .write_all(text.as_bytes())
            .and_then(|()| output.flush())
            .map_err(|error| (1, format!("the output cannot be written: {error}")))?;
        // The table is printed. A store that was left out is still an
        // error of the run.
        left_out.map_or(Ok(()), |message| Err((1, message)))
    });
    match result {
        Ok(()) => 0,
        Err((code, message)) => {
            // An argument or a folder name in the message can hold a line
            // end: it is escaped, so the message stays one line.
            let message = message.replace('\n', "\\n").replace('\r', "\\r");
            // Nothing more can be done when this fails too.
            let _ = writeln!(error_output, "pli-compare: {message}");
            code
        }
    }
}

/// Numbers the temporary folders of this process, so that two runs at the
/// same time, as in the tests, get a folder each.
static TEMPORARY_FOLDERS: AtomicU64 = AtomicU64::new(0);

/// What a run prints, and what it says about the stores that were left out
/// or that failed, when there is one.
type Printed = (String, Option<String>);

/// Gives the program that is started for each store, or the reason there is
/// none.
type Program<'a> = &'a dyn Fn() -> Result<PathBuf, String>;

/// One run: the check and the workload against every store of `config`.
/// Returns what the program prints.
///
/// With a `program` each store runs in a process of its own: the program
/// is started with `arguments`, the command line of this run, and the
/// options for the one store after them. Without one every store runs in
/// this process.
fn compare(
    config: &Config,
    arguments: &[String],
    program: Option<Program>,
) -> Result<Printed, String> {
    // A folder of our own is removed after the run. A folder that was
    // named is kept.
    let (base, temporary) = match &config.folder {
        Some(folder) => (folder.clone(), false),
        None => {
            let number = TEMPORARY_FOLDERS.fetch_add(1, Ordering::Relaxed);
            let name = format!("pli-compare-{}-{number}", std::process::id());
            (env::temp_dir().join(name), true)
        }
    };
    let result = compare_in(config, &base, arguments, program);
    if temporary {
        // Best effort: the table matters more than a folder that is left.
        let _ = fs::remove_dir_all(&base);
    }
    result
}

/// A new store of this name. There is one for the settings, one for the
/// check and one for the timed run: nothing of the check is in the store
/// that is timed.
fn new_store(name: &str, config: &Config) -> Result<Box<dyn KvStore>, String> {
    store::store_by_name(name, config).ok_or_else(|| format!("unknown store {name:?}"))
}

/// The check and then the timed run of the store `name`, in this process,
/// in two new folders inside `base`. A store that differs from the plain
/// map in the check is not timed.
fn one_store(config: &Config, base: &Path, name: &str, meter: Meter) -> Result<Outcome, String> {
    let check = Check::new(config.seed, config.check_keys);
    let folder = new_folder(base, &format!("{name}{CHECK_FOLDER_SUFFIX}"))?;
    if let Some(difference) = check.run(new_store(name, config)?.as_mut(), &folder)? {
        return Ok(Outcome::LeftOut {
            store: name.to_string(),
            message: difference.message(),
        });
    }
    let folder = new_folder(base, name)?;
    let workload = Workload::new(config);
    let measured = workload.run(new_store(name, config)?.as_mut(), &folder, meter)?;
    Ok(Outcome::Measured(Box::new(measured)))
}

/// The process of one store: [`one_store`] for the one store of `config`,
/// with the bytes written and the memory of this process measured, and the
/// result written to `result_file`.
fn one_store_to_file(config: &Config, base: &Path, result_file: &Path) -> Result<(), String> {
    let outcome = one_store(config, base, &config.stores[0], Meter::SYSTEM)?;
    fs::write(result_file, outcome::write(&outcome)).map_err(|error| {
        format!(
            "the result file {} cannot be written: {error}",
            result_file.display()
        )
    })
}

/// The store `name` in a process of its own: `program` is started with
/// the command line of this run and, after it, the one store, the folder
/// and the file for the result, which is inside `base` and is removed when
/// it was read. An error is the reason the store has no result.
fn one_store_in_a_process(
    program: Program,
    arguments: &[String],
    base: &Path,
    name: &str,
) -> Result<Outcome, String> {
    let result_file = base.join(format!("{name}{RESULT_FILE_SUFFIX}"));
    // The options of the one store come last: an option that is there
    // twice has the value that comes last.
    let mut of_child: Vec<OsString> = arguments.iter().map(OsString::from).collect();
    of_child.extend(["--stores".into(), name.into()]);
    of_child.extend(["--folder".into(), base.into()]);
    of_child.extend(["--result-file".into(), result_file.clone().into()]);
    match child::run(&program()?, &of_child, &result_file)? {
        Outcome::Measured(measured) if measured.store != name => Err(format!(
            "its result is the one of the store {:?}",
            measured.store
        )),
        Outcome::LeftOut { store, .. } if store != name => {
            Err(format!("its result is the one of the store {store:?}"))
        }
        outcome => Ok(outcome),
    }
}

/// The run of [`compare`], with the folders of each store inside `base`.
fn compare_in(
    config: &Config,
    base: &Path,
    arguments: &[String],
    program: Option<Program>,
) -> Result<Printed, String> {
    let widths: Vec<String> = config.scan_widths.iter().map(usize::to_string).collect();
    let mut text = format!(
        "workload: pattern {}, keys {}, seed {}, value size {}, lookups {}, \
         scans {} of each width, scan widths {}\n",
        config.pattern,
        config.keys,
        config.seed,
        config.value_size,
        config.lookups,
        config.scans,
        widths.join(",")
    );
    for name in &config.stores {
        let store = new_store(name, config)?;
        text.push_str(&format!(
            "settings of {}: {}\n",
            store.name(),
            store.settings()
        ));
    }
    text.push('\n');

    let mut rows = Vec::new();
    let mut left_out = Vec::new();
    let mut failed = Vec::new();
    for name in &config.stores {
        let outcome = match program {
            // In this process an error ends the run, and nothing of this
            // process is measured: it runs every store.
            None => one_store(config, base, name, Meter::NOTHING)?,
            // A process that fails is the failure of its store only.
            Some(program) => match one_store_in_a_process(program, arguments, base, name) {
                Ok(outcome) => outcome,
                Err(reason) => {
                    // The reason is part of a row: it stays one line.
                    let reason = reason.replace('\n', "\\n").replace('\r', "\\r");
                    rows.push(Row::Failed(name.clone(), reason));
                    failed.push(name.clone());
                    continue;
                }
            },
        };
        match outcome {
            Outcome::Measured(measured) => rows.push(Row::Measured(measured)),
            Outcome::LeftOut { message, .. } => {
                text.push_str(&message);
                text.push('\n');
                rows.push(Row::LeftOut(name.clone()));
                left_out.push(name.clone());
            }
        }
    }
    text.push_str(&table::table(&config.scan_widths, &rows));
    text.push('\n');
    text.push_str(&table::kinds(&config.scan_widths));

    let mut results = Vec::new();
    if !left_out.is_empty() {
        results.push(format!(
            "{} left out because {} differ from the plain map: {}",
            if left_out.len() == 1 {
                "1 store was".to_string()
            } else {
                format!("{} stores were", left_out.len())
            },
            if left_out.len() == 1 {
                "its answers"
            } else {
                "their answers"
            },
            left_out.join(", ")
        ));
    }
    if !failed.is_empty() {
        results.push(format!(
            "{} failed: {}",
            if failed.len() == 1 {
                "1 store".to_string()
            } else {
                format!("{} stores", failed.len())
            },
            failed.join(", ")
        ));
    }
    if results.is_empty() {
        return Ok((text, None));
    }
    let result = results.join("; ");
    text.push_str(&format!("\nresult: {result}\n"));
    Ok((text, Some(result)))
}

/// The result file of the process of a store has the name of the store
/// with this after it, in the folder of the run.
const RESULT_FILE_SUFFIX: &str = ".result";

/// The folder of the check of a store has the name of the store with this
/// after it.
const CHECK_FOLDER_SUFFIX: &str = "-check";

/// Makes the folder of one store inside `base`, named after the store. A
/// folder that holds something is refused: a run starts with new stores.
fn new_folder(base: &Path, name: &str) -> Result<PathBuf, String> {
    let folder = base.join(name);
    let failed = |error| format!("the folder {}: {error}", folder.display());
    fs::create_dir_all(&folder).map_err(failed)?;
    if fs::read_dir(&folder).map_err(failed)?.next().is_some() {
        return Err(format!(
            "the folder {} is not empty: every store of a run needs a new folder",
            folder.display()
        ));
    }
    Ok(folder)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;

    fn run_line(line: &str) -> (u8, String, String) {
        let arguments: Vec<String> = line.split_whitespace().map(String::from).collect();
        run_arguments(&arguments)
    }

    fn run_arguments(arguments: &[String]) -> (u8, String, String) {
        let (mut output, mut error_output) = (Vec::new(), Vec::new());
        let code = run(arguments, &mut output, &mut error_output);
        (
            code,
            String::from_utf8(output).expect("text"),
            String::from_utf8(error_output).expect("text"),
        )
    }

    /// A small run with every store in this process. The program of these
    /// tests is not `pli-compare`, so it cannot be started again for a
    /// store; `compare/tests/program.rs` does that with the real program.
    /// The stores are those of a program built without RocksDB.
    #[cfg(not(feature = "rocksdb"))]
    const SMALL: &str = "--keys 200 --lookups 20 --scans 3 --scan-widths 5,50 \
                         --value-size 16 --bucket-capacity 16 --in-process";

    /// The same small run in a program built with RocksDB, whose default
    /// list has a fourth store: the three are named, so that the tests of
    /// the three are the same in both programs. The run with the default
    /// list of this program is [`SMALL_WITH_ROCKSDB`].
    #[cfg(feature = "rocksdb")]
    const SMALL: &str = "--keys 200 --lookups 20 --scans 3 --scan-widths 5,50 \
                         --value-size 16 --bucket-capacity 16 --in-process \
                         --stores pli,memory,redb";

    /// A small run with the default list of a program built with RocksDB.
    #[cfg(feature = "rocksdb")]
    const SMALL_WITH_ROCKSDB: &str = "--keys 200 --lookups 20 --scans 3 --scan-widths 5,50 \
                                      --value-size 16 --bucket-capacity 16 --in-process";

    #[cfg(not(feature = "rocksdb"))]
    #[test]
    fn the_store_rocksdb_in_a_program_built_without_it_is_one_line_and_code_2() {
        for line in ["--stores rocksdb", "--stores pli,rocksdb,memory"] {
            let (code, output, error_output) = run_line(line);
            assert_eq!(code, 2, "{line}");
            assert_eq!(output, "", "{line}");
            assert_eq!(
                error_output,
                "pli-compare: the store \"rocksdb\" is not in this program, which was built \
                 without RocksDB: build it with cargo build --release -p pli-compare \
                 --features rocksdb\n",
                "{line}"
            );
        }
        // The help says it too, and the default list is without it.
        let (_, output, _) = run_line("--help");
        assert!(output.contains("rocksdb: RocksDB; not in this program,"));
        assert_eq!(Config::default().stores, ["pli", "memory", "redb"]);
    }

    #[cfg(feature = "rocksdb")]
    #[test]
    fn a_run_of_a_program_built_with_rocksdb_has_four_stores_by_default() {
        assert_eq!(
            Config::default().stores,
            ["pli", "memory", "redb", "rocksdb"]
        );
        let folder = tempfile::tempdir().expect("a temporary folder");
        let base = folder.path().join("run");
        let mut arguments: Vec<String> = SMALL_WITH_ROCKSDB
            .split_whitespace()
            .map(String::from)
            .collect();
        arguments.push("--folder".to_string());
        arguments.push(base.to_str().expect("a path that is text").to_string());
        let (code, output, error_output) = run_arguments(&arguments);
        assert_eq!(error_output, "");
        assert_eq!(code, 0);
        let lines: Vec<&str> = output.lines().collect();
        assert_eq!(lines.len(), 16, "{output}");
        assert!(lines[3].starts_with("settings of redb: redb "), "{output}");
        assert!(
            lines[4].starts_with("settings of rocksdb: RocksDB "),
            "{output}"
        );
        assert_eq!(lines[5], "");
        // Every store passed the check, and the exact counts of the four
        // rows are equal.
        assert!(!output.contains("left out"), "{output}");
        for (row, name) in lines[8..12]
            .iter()
            .zip(["pli", "memory", "redb", "rocksdb"])
        {
            assert!(row.starts_with(&format!("{name} ")), "{output}");
            let cells: Vec<&str> = row.split_whitespace().collect();
            assert_eq!(
                cells[cells.len() - 9..],
                ["200", "10", "10", "15", "150", "10", "10", "3", "3"],
                "{name}"
            );
        }
        assert_eq!(lines[12], "");
        // RocksDB wrote to its two folders: the check and the timed run.
        assert!(base.join("rocksdb").join("CURRENT").is_file());
        assert!(base.join("rocksdb-check").join("CURRENT").is_file());
        // The help names the store and has it in the default list.
        let (_, output, _) = run_line("--help");
        assert!(output.contains("rocksdb: RocksDB, an LSM tree written in"));
    }

    #[test]
    fn help_prints_the_usage_text_with_every_option_and_its_default() {
        let (code, output, error_output) = run_line("--help");
        assert_eq!(code, 0);
        assert_eq!(output, USAGE);
        assert_eq!(error_output, "");
        #[cfg(not(feature = "rocksdb"))]
        let stores =
            "--stores <LIST>        the stores, in the order of the table  [pli,memory,redb]";
        #[cfg(feature = "rocksdb")]
        let stores = "--stores <LIST>        the stores, in the order of the table  \
                      [pli,memory,redb,rocksdb]";
        for option in [
            stores,
            "--check-keys <N>       the number of keys of the check        [1000]",
            "--keys <N>             the number of keys to put              [100000]",
            "--pattern <NAME>       sequential, random or drifting         [sequential]",
            "--seed <N>             the seed of the random numbers         [1]",
            "--value-size <N>       the size of every value in bytes       [100]",
            "--lookups <N>          the number of point lookups: half for  [1000]",
            "--scans <N>            the number of scans of each width      [100]",
            "--scan-widths <LIST>   the widths of the scans in keys        [100,10000]",
            "--bucket-capacity <N>  pli: the entries a bucket holds        [1000]",
            "--open-buckets <N>     pli: the highest number of open        [16]",
            "--folder <PATH>",
            "--in-process ",
            "--result-file <PATH>",
            "--help",
        ] {
            assert!(output.contains(option), "{option}");
        }
    }

    #[test]
    fn the_defaults_in_the_usage_text_are_those_of_the_configuration() {
        let config = Config::default();
        let widths: Vec<String> = config.scan_widths.iter().map(usize::to_string).collect();
        for (option, default) in [
            ("--stores", config.stores.join(",")),
            ("--check-keys", config.check_keys.to_string()),
            ("--keys", config.keys.to_string()),
            ("--pattern", config.pattern.to_string()),
            ("--seed", config.seed.to_string()),
            ("--value-size", config.value_size.to_string()),
            ("--lookups", config.lookups.to_string()),
            ("--scans", config.scans.to_string()),
            ("--scan-widths", widths.join(",")),
            ("--bucket-capacity", config.bucket_capacity.to_string()),
            ("--open-buckets", config.open_buckets.to_string()),
        ] {
            let line = USAGE
                .lines()
                .find(|line| line.trim_start().starts_with(&format!("{option} ")))
                .expect("the line of the option");
            assert!(line.ends_with(&format!("[{default}]")), "{line}");
        }
    }

    #[test]
    fn a_run_prints_the_settings_of_every_store_and_then_the_table() {
        let (code, output, error_output) = run_line(SMALL);
        assert_eq!(error_output, "");
        assert_eq!(code, 0);
        let lines: Vec<&str> = output.lines().collect();
        assert_eq!(lines.len(), 14, "{output}");
        assert_eq!(
            lines[0],
            "workload: pattern sequential, keys 200, seed 1, value size 16, lookups 20, \
             scans 3 of each width, scan widths 5,50"
        );
        assert!(lines[1].starts_with("settings of pli: bucket capacity 16, open buckets 16,"));
        assert!(lines[2].starts_with("settings of memory: a BTreeMap"));
        assert!(lines[3].starts_with("settings of redb: redb "), "{output}");
        assert_eq!(lines[4], "");
        assert!(lines[5].starts_with("store "), "{output}");
        assert!(lines[6].starts_with("------"), "{output}");
        assert!(lines[7].starts_with("pli "), "{output}");
        assert!(lines[8].starts_with("memory "), "{output}");
        assert!(lines[9].starts_with("redb "), "{output}");
        // The exact counts close each row: keys put, lookups found and not
        // found, the entries of the scans of each width, and how many
        // times were measured: one for each lookup and each scan.
        for row in &lines[7..10] {
            let cells: Vec<&str> = row.split_whitespace().collect();
            assert_eq!(
                cells[cells.len() - 9..],
                ["200", "10", "10", "15", "150", "10", "10", "3", "3"]
            );
        }
        // Under the table: which columns are what.
        assert_eq!(lines[10], "");
        assert_eq!(
            lines[11],
            "timings, which change from run to run: puts/s, lookups/s, \
             found median (us), found 99 in 100 (us), found longest (us), \
             not found median (us), not found 99 in 100 (us), not found longest (us), \
             scan 5 (us), scan 5 median (us), scan 5 99 in 100 (us), scan 5 longest (us), \
             scan 50 (us), scan 50 median (us), scan 50 99 in 100 (us), scan 50 longest (us)"
        );
        assert_eq!(
            lines[12],
            "measured from the system: bytes on disk, written per stored byte, most memory (KiB)"
        );
        assert_eq!(
            lines[13],
            "exact counts, the same in every run: keys put, lookups found, lookups not found, \
             scan 5 entries, scan 50 entries, found times, not found times, scan 5 times, \
             scan 50 times"
        );
    }

    /// The cells of one line of the table, which are two spaces or more
    /// apart.
    fn cells(line: &str) -> Vec<&str> {
        line.split("  ")
            .map(str::trim)
            .filter(|cell| !cell.is_empty())
            .collect()
    }

    #[test]
    fn in_one_process_the_bytes_on_disk_are_measured_and_the_rest_is_not() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let base = folder.path().join("run");
        let mut arguments: Vec<String> = SMALL.split_whitespace().map(String::from).collect();
        arguments.push("--folder".to_string());
        arguments.push(base.to_str().expect("a path that is text").to_string());
        let (code, output, _) = run_arguments(&arguments);
        assert_eq!(code, 0);
        let lines: Vec<&str> = output.lines().collect();
        let headings = cells(lines[5]);
        let column = |heading: &str| {
            headings
                .iter()
                .position(|name| *name == heading)
                .expect("the heading")
        };
        for (row, name) in lines[7..10].iter().zip(["pli", "memory", "redb"]) {
            let row = cells(row);
            assert_eq!(row.len(), headings.len(), "{output}");
            let on_disk: u64 = fs::read_dir(base.join(name))
                .expect("the folder of the store")
                .map(|entry| entry.expect("an entry").path())
                .map(|path| fs::metadata(path).expect("the file").len())
                .sum();
            assert_eq!(row[column("bytes on disk")], on_disk.to_string(), "{name}");
            assert_eq!(row[column("written per stored byte")], "not measured");
            assert_eq!(row[column("most memory (KiB)")], "not measured");
        }
        // No result file was written or left.
        assert!(!base.join("pli.result").exists());
    }

    #[test]
    fn a_store_whose_process_fails_has_a_row_that_says_so_and_the_exit_code_is_1() {
        // Without --in-process the program of this process is started for
        // each store. Here that is the program of these tests, which
        // refuses the options and writes no result: every store fails.
        let line = SMALL.replace(" --in-process", "");
        let (code, output, error_output) = run_line(&line);
        assert_eq!(code, 1);
        let result = "3 stores failed: pli, memory, redb";
        assert_eq!(error_output, format!("pli-compare: {result}\n"));
        let lines: Vec<&str> = output.lines().collect();
        assert_eq!(lines.len(), 16, "{output}");
        // The settings and the headings are printed as ever, and each
        // store was tried: one failure does not end the run.
        assert!(lines[3].starts_with("settings of redb: "), "{output}");
        assert!(lines[5].starts_with("store "), "{output}");
        for (row, name) in lines[7..10].iter().zip(["pli", "memory", "redb"]) {
            let row = cells(row);
            assert_eq!(row.len(), 2, "{output}");
            assert_eq!(row[0], name);
            assert!(
                row[1].starts_with("failed: its process ended with the exit code "),
                "{output}"
            );
        }
        assert_eq!(lines[14], "");
        assert_eq!(lines[15], format!("result: {result}"));
    }

    #[test]
    fn a_program_that_cannot_be_started_fails_each_store_and_not_the_run() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let missing = folder.path().join("no-such-program");
        let Ok(Command::Run(config)) = args::parse(&["--stores".into(), "memory,pli".into()])
        else {
            panic!("a run");
        };
        let (text, result) = compare(&config, &[], Some(&|| Ok(missing.clone()))).expect("a table");
        assert_eq!(result.as_deref(), Some("2 stores failed: memory, pli"));
        assert!(
            text.contains("\nmemory  failed: its process cannot be started: "),
            "{text}"
        );
        assert!(
            text.contains("\npli     failed: its process cannot be started: "),
            "{text}"
        );

        // So does a program whose path is not known.
        let (text, result) =
            compare(&config, &[], Some(&|| Err("no path".to_string()))).expect("a table");
        assert_eq!(result.as_deref(), Some("2 stores failed: memory, pli"));
        assert!(text.contains("\nmemory  failed: no path\n"), "{text}");
    }

    #[test]
    fn the_process_of_one_store_writes_its_result_to_the_file_and_prints_nothing() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let base = folder.path().join("run");
        let result_file = folder.path().join("result");
        let child = |store: &str| {
            let mut arguments: Vec<String> = SMALL.split_whitespace().map(String::from).collect();
            for argument in ["--check-keys", "50", "--stores", store, "--folder"] {
                arguments.push(argument.to_string());
            }
            arguments.push(base.to_str().expect("a path that is text").to_string());
            arguments.push("--result-file".to_string());
            arguments.push(result_file.to_str().expect("text").to_string());
            let (code, output, error_output) = run_arguments(&arguments);
            assert_eq!((code, &*output, &*error_output), (0, "", ""), "{store}");
            outcome::read(&fs::read_to_string(&result_file).expect("the result file"))
                .expect("a result")
        };

        let Outcome::Measured(measured) = child("pli") else {
            panic!("pli agrees with the plain map");
        };
        assert_eq!(measured.store, "pli");
        assert_eq!(measured.keys_put, 200);
        assert_eq!(measured.scan_entries, [15, 150]);
        // The file carries the spreads: a time for each of the 10 lookups
        // of each kind and for each of the 3 scans of each width.
        let mut spreads = vec![measured.found_times, measured.not_found_times];
        spreads.extend(&measured.scan_times);
        let counts: Vec<u64> = spreads.iter().map(|spread| spread.count).collect();
        assert_eq!(counts, [10, 10, 3, 3]);
        for spread in spreads {
            assert!(spread.median <= spread.ninety_nine, "{spread:?}");
            assert!(spread.ninety_nine <= spread.longest, "{spread:?}");
        }
        assert_eq!(measured.bytes_stored, 200 * (8 + 16));
        assert!(measured.bytes_on_disk >= measured.bytes_stored);
        assert!(base.join("pli").join("store-list").is_file());
        assert!(base.join("pli-check").join("store-list").is_file());
        // This process is measured where the system says it.
        assert_eq!(
            measured.most_memory.is_some(),
            system::most_memory().is_some()
        );
        assert_eq!(
            measured.bytes_written.is_some(),
            system::bytes_written().is_some()
        );

        // A store that is left out is a result too, with its message, and
        // not a failure of the process.
        let Outcome::LeftOut { store, message } = child("faulty") else {
            panic!("faulty differs from the plain map");
        };
        assert_eq!(store, "faulty");
        assert!(
            message.starts_with("the store faulty differs from the plain map: get of the key "),
            "{message}"
        );
        assert_eq!(message.lines().count(), 3, "{message}");
        assert!(!base.join("faulty").exists());
    }

    #[test]
    fn the_process_of_one_store_that_fails_writes_no_result_and_has_the_exit_code_1() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let base = folder.path().join("run");
        let result_file = folder.path().join("result");
        // The folder of the store holds something: it is refused.
        fs::create_dir_all(base.join("memory")).expect("a folder");
        fs::write(base.join("memory").join("left"), "over").expect("write");
        let mut arguments: Vec<String> = SMALL.split_whitespace().map(String::from).collect();
        arguments.extend(["--stores", "memory", "--folder"].map(String::from));
        arguments.push(base.to_str().expect("a path that is text").to_string());
        arguments.push("--result-file".to_string());
        arguments.push(result_file.to_str().expect("text").to_string());
        let (code, output, error_output) = run_arguments(&arguments);
        assert_eq!(code, 1);
        assert_eq!(output, "");
        assert!(error_output.contains("is not empty"), "{error_output}");
        assert!(!result_file.exists());
    }

    #[test]
    fn the_stores_are_in_the_order_of_the_command_line() {
        let (code, output, _) = run_line(&format!("{SMALL} --stores memory,pli"));
        assert_eq!(code, 0);
        let lines: Vec<&str> = output.lines().collect();
        assert!(lines[1].starts_with("settings of memory: "), "{output}");
        assert!(lines[2].starts_with("settings of pli: "), "{output}");
        assert!(lines[6].starts_with("memory "), "{output}");
        assert!(lines[7].starts_with("pli "), "{output}");

        let (code, output, _) = run_line(&format!("{SMALL} --stores memory"));
        assert_eq!(code, 0);
        assert_eq!(output.lines().count(), 10, "{output}");
        assert!(!output.contains("pli"), "{output}");
    }

    #[test]
    fn the_exact_counts_are_the_same_in_every_run() {
        let counts = |output: &str| -> Vec<Vec<String>> {
            output
                .lines()
                .skip(7)
                .take(3)
                .map(|row| {
                    let cells: Vec<&str> = row.split_whitespace().collect();
                    cells[cells.len() - 9..]
                        .iter()
                        .map(|cell| cell.to_string())
                        .collect()
                })
                .collect()
        };
        let line = format!("{SMALL} --pattern random --seed 5");
        let (_, one, _) = run_line(&line);
        let (_, two, _) = run_line(&line);
        assert_eq!(counts(&one).len(), 3);
        assert_eq!(counts(&one), counts(&two));
        assert_eq!(counts(&one)[0], counts(&one)[1]);
        assert_eq!(counts(&one)[0], counts(&one)[2]);
    }

    #[test]
    fn a_named_folder_is_kept_with_a_folder_for_each_store() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let base = folder.path().join("run");
        // The path is one argument, whatever it holds.
        let mut arguments: Vec<String> = SMALL.split_whitespace().map(String::from).collect();
        arguments.push("--folder".to_string());
        arguments.push(base.to_str().expect("a path that is text").to_string());
        let (code, _, error_output) = run_arguments(&arguments);
        assert_eq!(error_output, "");
        assert_eq!(code, 0);
        let bucket_files = fs::read_dir(base.join("pli"))
            .expect("the folder of pli")
            .map(|entry| entry.expect("an entry").file_name())
            .filter(|name| name.to_string_lossy().starts_with("bucket-"))
            .count();
        assert!(bucket_files >= 200 / 16, "{bucket_files}");
        // The plain map has its folder too, and leaves it empty.
        let of_memory = fs::read_dir(base.join("memory")).expect("the folder of memory");
        assert_eq!(of_memory.count(), 0);
        // The check of each store had a folder of its own.
        assert!(base.join("pli-check").join("store-list").is_file());
        assert!(base.join("memory-check").is_dir());
        // redb has one file in each of its two folders.
        assert!(base.join("redb").join("store.redb").is_file());
        assert!(base.join("redb-check").join("store.redb").is_file());

        // A second run finds the store of the first: it is refused.
        let (code, output, error_output) = run_arguments(&arguments);
        assert_eq!(code, 1);
        assert_eq!(output, "");
        assert!(error_output.starts_with("pli-compare: the folder "));
        assert!(error_output.contains("is not empty"), "{error_output}");
        assert_eq!(error_output.lines().count(), 1, "{error_output}");
    }

    #[test]
    fn a_wrong_command_line_is_one_line_on_the_error_output_and_code_2() {
        for line in [
            "--speed 5",
            "--keys",
            "--keys many",
            "--pattern zipf",
            "--scan-widths 10,0",
            "--bucket-capacity 0",
            "--open-buckets 0",
            "--stores pli,leveldb",
            "--stores ,",
            "--check-keys few",
            "--result-file some/file",
        ] {
            let (code, output, error_output) = run_line(line);
            assert_eq!(code, 2, "{line}");
            assert_eq!(output, "", "{line}");
            assert!(error_output.starts_with("pli-compare: "), "{error_output}");
            assert!(error_output.ends_with('\n'), "{error_output}");
            assert_eq!(error_output.lines().count(), 1, "{error_output}");
        }
        let (_, _, error_output) = run_line("--stores pli,leveldb");
        #[cfg(not(feature = "rocksdb"))]
        let names = "pli or memory or redb or faulty";
        #[cfg(feature = "rocksdb")]
        let names = "pli or memory or redb or rocksdb or faulty";
        assert_eq!(
            error_output,
            format!("pli-compare: unknown store \"leveldb\": use {names}\n")
        );
    }

    #[test]
    fn an_error_with_a_line_end_in_an_argument_is_still_one_line() {
        let arguments = ["--stores".to_string(), "pli,x\ny\r".to_string()];
        let (mut output, mut error_output) = (Vec::new(), Vec::new());
        let code = run(&arguments, &mut output, &mut error_output);
        let error_output = String::from_utf8(error_output).expect("text");
        assert_eq!(code, 2);
        assert!(output.is_empty());
        assert_eq!(error_output.lines().count(), 1, "{error_output}");
        assert!(!error_output.contains('\r'), "{error_output}");
    }

    #[test]
    fn help_says_what_the_faulty_store_is_for() {
        let (_, output, _) = run_line("--help");
        let at = output.find("faulty: ").expect("the store in the help");
        let said: Vec<&str> = output[at..].split_whitespace().take(20).collect();
        let said = said.join(" ");
        assert!(
            said.starts_with(
                "faulty: the plain map with a wrong value for one key; \
                 for testing the check, which must leave it out"
            ),
            "{said}"
        );
    }

    #[test]
    fn a_store_that_differs_is_left_out_and_the_others_are_checked_and_timed() {
        let (code, output, error_output) = run_line(&format!(
            "{SMALL} --stores pli,faulty,memory --check-keys 50"
        ));
        let result = "1 store was left out because its answers differ from the plain map: faulty";
        assert_eq!(code, 1);
        assert_eq!(error_output, format!("pli-compare: {result}\n"));
        let key = pli_bench::keys(pli_bench::Pattern::Random, 50, 1)[0];
        let lines: Vec<&str> = output.lines().collect();
        assert_eq!(lines.len(), 20, "{output}");
        assert!(lines[3].starts_with("settings of memory: "), "{output}");
        assert_eq!(lines[4], "");
        // Which store, which operation and which key, and both answers.
        assert_eq!(
            lines[5],
            format!("the store faulty differs from the plain map: get of the key {key}")
        );
        assert!(lines[6].starts_with("  the plain map: a value of "));
        assert!(lines[7].starts_with("  faulty:        a value of "));
        assert_ne!(
            lines[6]["  the plain map: ".len()..],
            lines[7]["  faulty:        ".len()..]
        );
        assert_eq!(lines[8], "");
        assert!(lines[9].starts_with("store "), "{output}");
        assert!(lines[11].starts_with("pli "), "{output}");
        assert_eq!(
            lines[12],
            "faulty  left out: its answers differ from the plain map"
        );
        assert!(lines[13].starts_with("memory "), "{output}");
        // The other stores were timed as before.
        for row in [lines[11], lines[13]] {
            let cells: Vec<&str> = row.split_whitespace().collect();
            assert_eq!(
                cells[cells.len() - 9..],
                ["200", "10", "10", "15", "150", "10", "10", "3", "3"]
            );
        }
        assert_eq!(lines[14], "");
        assert!(lines[15].starts_with("timings, "), "{output}");
        assert_eq!(lines[18], "");
        assert_eq!(lines[19], format!("result: {result}"));
    }

    #[test]
    fn a_run_with_no_store_that_agrees_has_a_table_with_no_numbers() {
        let (code, output, error_output) = run_line(&format!("{SMALL} --stores faulty"));
        assert_eq!(code, 1);
        assert!(error_output.contains("1 store was left out"));
        assert!(output.contains("\nfaulty  left out: its answers differ"));
    }

    #[test]
    fn the_size_of_the_check_is_set_and_a_check_with_no_key_finds_nothing() {
        // With no key the faulty store has no wrong value to return.
        let (code, output, error_output) =
            run_line(&format!("{SMALL} --stores faulty --check-keys 0"));
        assert_eq!(error_output, "");
        assert_eq!(code, 0);
        assert!(!output.contains("left out"), "{output}");
    }

    #[test]
    fn the_check_leaves_nothing_in_the_store_that_is_timed() {
        // The plain map keeps its entries across a close: the timed run
        // gets a map of its own, with the keys of the run only.
        let folder = tempfile::tempdir().expect("a temporary folder");
        let base = folder.path().join("run");
        let mut arguments: Vec<String> = SMALL.split_whitespace().map(String::from).collect();
        arguments.push("--folder".to_string());
        arguments.push(base.to_str().expect("a path that is text").to_string());
        let (code, _, _) = run_arguments(&arguments);
        assert_eq!(code, 0);
        let mut store = PliStore::new(16, 16);
        store.open(&base.join("pli")).expect("open");
        assert_eq!(store.scan(0, u64::MAX).expect("scan").len(), 200);
        store.close().expect("close");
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

    #[test]
    fn an_output_that_cannot_be_written_is_an_error() {
        let mut error_output = Vec::new();
        let code = run(&["--help".to_string()], &mut Closed, &mut error_output);
        assert_eq!(code, 1);
        let error_output = String::from_utf8(error_output).expect("text");
        assert!(error_output.starts_with("pli-compare: the output cannot be written"));
    }
}
