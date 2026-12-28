//! The comparison program `pli-compare`: one workload against several
//! key-value stores, and one table with a row for each.
//!
//! The crate is a library and the program `pli-compare`, whose `main` only
//! calls [`run`]. The program uses a store through the trait [`KvStore`]
//! and in no other way. There are three stores so far: [`PliStore`], this
//! project's store, [`MemoryStore`], a plain map in memory, and
//! [`RedbStore`], redb, a B-tree store from outside this project.
//!
//! Before a store is timed it runs a check, and every answer is compared
//! with the answer of a plain map. A store that differs is not timed: it is
//! left out, with a message that shows the first difference.
//! [`FaultyStore`] answers wrongly on purpose, for testing that check.

mod args;
mod check;
mod faulty;
mod memory;
mod pli;
mod redb;
mod rng;
mod store;
mod table;
mod workload;

use std::env;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

pub use faulty::FaultyStore;
pub use memory::MemoryStore;
pub use pli::PliStore;
pub use redb::RedbStore;
pub use store::KvStore;

use args::{Command, Config};
use check::Check;
use table::Row;
use workload::Workload;

/// What `pli-compare --help` prints.
const USAGE: &str = "\
Usage: pli-compare [OPTIONS]

Runs the same workload against several key-value stores, one after the
other, each in a new folder of its own: open, put the keys, close, open
again, the lookups, the scans, close. Prints the settings of every store
and one table with a row for each store.

Before a store is timed it runs a check, in another new folder: puts, puts
again to some of the keys, lookups and scans, also after a close and an
open. Every answer is compared with the answer of a plain map. At the
first answer that differs the store is left out: the difference is
printed, the store is not timed, and its row in the table says so.

Options:
  --stores <LIST>        the stores, in the order of the table  [pli,memory,redb]
                         pli: the store of this project
                         memory: a plain map in memory
                         redb: redb, a B-tree store written in Rust;
                         a put is not forced to disk, the close is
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
  --help                 print this text

A list is written as a,b,c.

Exit codes: 0 done, and every store agreed with the plain map; 1 a store
was left out because its answers differ, or the run failed; 2 a wrong
option, a wrong value or an unknown store name. An error is one line on the
error output.
";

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
pub fn run(arguments: &[String], output: &mut dyn Write, error_output: &mut dyn Write) -> u8 {
    let result = match args::parse(arguments) {
        Ok(Command::Help) => Ok((USAGE.to_string(), None)),
        Ok(Command::Run(config)) => compare(&config).map_err(|message| (1, message)),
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

/// What a run prints, and what it says about the stores that were left out,
/// when there is one.
type Printed = (String, Option<String>);

/// One run: the check and the workload against every store of `config`.
/// Returns what the program prints.
fn compare(config: &Config) -> Result<Printed, String> {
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
    let result = compare_in(config, &base);
    if temporary {
        // Best effort: the table matters more than a folder that is left.
        let _ = fs::remove_dir_all(&base);
    }
    result
}

/// The run of [`compare`], with the folders of each store inside `base`.
fn compare_in(config: &Config, base: &Path) -> Result<Printed, String> {
    // A new store for the settings, for the check and for the timed run:
    // nothing of the check is in the store that is timed.
    let new_store = |name: &String| {
        store::store_by_name(name, config).ok_or_else(|| format!("unknown store {name:?}"))
    };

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
        let store = new_store(name)?;
        text.push_str(&format!(
            "settings of {}: {}\n",
            store.name(),
            store.settings()
        ));
    }
    text.push('\n');

    let check = Check::new(config.seed, config.check_keys);
    let workload = Workload::new(config);
    let mut rows = Vec::new();
    let mut left_out = Vec::new();
    for name in &config.stores {
        // First the check, in a folder of its own. A store that differs
        // from the plain map is not timed.
        let folder = new_folder(base, &format!("{name}{CHECK_FOLDER_SUFFIX}"))?;
        if let Some(difference) = check.run(new_store(name)?.as_mut(), &folder)? {
            text.push_str(&difference.message());
            text.push('\n');
            rows.push(Row::LeftOut(name.clone()));
            left_out.push(name.clone());
            continue;
        }
        let folder = new_folder(base, name)?;
        let measured = workload.run(new_store(name)?.as_mut(), &folder)?;
        rows.push(Row::Measured(measured));
    }
    text.push_str(&table::table(&config.scan_widths, &rows));

    if left_out.is_empty() {
        return Ok((text, None));
    }
    let result = format!(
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
    );
    text.push_str(&format!("\nresult: {result}\n"));
    Ok((text, Some(result)))
}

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

    const SMALL: &str = "--keys 200 --lookups 20 --scans 3 --scan-widths 5,50 \
                         --value-size 16 --bucket-capacity 16";

    #[test]
    fn help_prints_the_usage_text_with_every_option_and_its_default() {
        let (code, output, error_output) = run_line("--help");
        assert_eq!(code, 0);
        assert_eq!(output, USAGE);
        assert_eq!(error_output, "");
        for option in [
            "--stores <LIST>        the stores, in the order of the table  [pli,memory,redb]",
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
        assert_eq!(lines.len(), 10, "{output}");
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
        // found, and the entries of the scans of each width.
        for row in &lines[7..] {
            let cells: Vec<&str> = row.split_whitespace().collect();
            assert_eq!(cells[cells.len() - 5..], ["200", "10", "10", "15", "150"]);
        }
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
        assert_eq!(output.lines().count(), 6, "{output}");
        assert!(!output.contains("pli"), "{output}");
    }

    #[test]
    fn the_exact_counts_are_the_same_in_every_run() {
        let counts = |output: &str| -> Vec<Vec<String>> {
            output
                .lines()
                .skip(7)
                .map(|row| {
                    let cells: Vec<&str> = row.split_whitespace().collect();
                    cells[cells.len() - 5..]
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
        ] {
            let (code, output, error_output) = run_line(line);
            assert_eq!(code, 2, "{line}");
            assert_eq!(output, "", "{line}");
            assert!(error_output.starts_with("pli-compare: "), "{error_output}");
            assert!(error_output.ends_with('\n'), "{error_output}");
            assert_eq!(error_output.lines().count(), 1, "{error_output}");
        }
        let (_, _, error_output) = run_line("--stores pli,leveldb");
        assert_eq!(
            error_output,
            "pli-compare: unknown store \"leveldb\": use pli or memory or redb or faulty\n"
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
        assert_eq!(lines.len(), 16, "{output}");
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
            assert_eq!(cells[cells.len() - 5..], ["200", "10", "10", "15", "150"]);
        }
        assert_eq!(lines[14], "");
        assert_eq!(lines[15], format!("result: {result}"));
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
