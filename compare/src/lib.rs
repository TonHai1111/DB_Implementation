//! The comparison program `pli-compare`: one workload against several
//! key-value stores, and one table with a row for each.
//!
//! The crate is a library and the program `pli-compare`, whose `main` only
//! calls [`run`]. The program uses a store through the trait [`KvStore`]
//! and in no other way. There are two stores so far: [`PliStore`], this
//! project's store, and [`MemoryStore`], a plain map in memory.

mod args;
mod memory;
mod pli;
mod rng;
mod store;
mod table;
mod workload;

use std::env;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

pub use memory::MemoryStore;
pub use pli::PliStore;
pub use store::KvStore;

use args::{Command, Config};
use workload::Workload;

/// What `pli-compare --help` prints.
const USAGE: &str = "\
Usage: pli-compare [OPTIONS]

Runs the same workload against several key-value stores, one after the
other, each in a new folder of its own: open, put the keys, close, open
again, the lookups, the scans, close. Prints the settings of every store
and one table with a row for each store.

Options:
  --stores <LIST>        the stores, in the order of the table  [pli,memory]
                         pli: the store of this project
                         memory: a plain map in memory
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
  --folder <PATH>        a folder for the folders of the stores, one for
                         each, named after the store, missing or empty;
                         they are kept. Without it they are in a
                         temporary folder that is removed after the run.
  --help                 print this text

A list is written as a,b,c.

Exit codes: 0 done; 1 the run failed; 2 a wrong option, a wrong value or
an unknown store name. An error is one line on the error output.
";

/// Runs `pli-compare` and returns the exit code of the program.
///
/// `arguments` is the command line without the name of the program.
/// `output` gets the settings and the table, and `error_output` gets the
/// message of an error, as one line that starts with `pli-compare: `.
///
/// The exit code is 0 when the run was done and printed. It is 2 for a
/// wrong command line: a wrong option, a wrong value or an unknown store
/// name; then no store was opened and no folder was made. It is 1 when the
/// run itself failed: a folder that is not empty, an error of a store, an
/// answer of a store that is wrong, an output that cannot be written. With
/// 1 and with 2 nothing was written to `output`.
pub fn run(arguments: &[String], output: &mut dyn Write, error_output: &mut dyn Write) -> u8 {
    let result = match args::parse(arguments) {
        Ok(Command::Help) => Ok(USAGE.to_string()),
        Ok(Command::Run(config)) => compare(&config).map_err(|message| (1, message)),
        Err(message) => Err((2, message)),
    };
    let result = result.and_then(|text| {
        output
            .write_all(text.as_bytes())
            .and_then(|()| output.flush())
            .map_err(|error| (1, format!("the output cannot be written: {error}")))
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

/// One run: the workload against every store of `config`. Returns what the
/// program prints.
fn compare(config: &Config) -> Result<String, String> {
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

/// The run of [`compare`], with the folder of each store inside `base`.
fn compare_in(config: &Config, base: &Path) -> Result<String, String> {
    let mut stores = Vec::new();
    for name in &config.stores {
        let store =
            store::store_by_name(name, config).ok_or_else(|| format!("unknown store {name:?}"))?;
        stores.push(store);
    }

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
    for store in &stores {
        text.push_str(&format!(
            "settings of {}: {}\n",
            store.name(),
            store.settings()
        ));
    }
    text.push('\n');

    let workload = Workload::new(config);
    let mut rows = Vec::new();
    for store in &mut stores {
        let folder = new_folder(base, store.name())?;
        rows.push(workload.run(store.as_mut(), &folder)?);
    }
    text.push_str(&table::table(&config.scan_widths, &rows));
    Ok(text)
}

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
            "--stores <LIST>        the stores, in the order of the table  [pli,memory]",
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
        assert_eq!(lines.len(), 8, "{output}");
        assert_eq!(
            lines[0],
            "workload: pattern sequential, keys 200, seed 1, value size 16, lookups 20, \
             scans 3 of each width, scan widths 5,50"
        );
        assert!(lines[1].starts_with("settings of pli: bucket capacity 16, open buckets 16,"));
        assert!(lines[2].starts_with("settings of memory: a BTreeMap"));
        assert_eq!(lines[3], "");
        assert!(lines[4].starts_with("store "), "{output}");
        assert!(lines[5].starts_with("------"), "{output}");
        assert!(lines[6].starts_with("pli "), "{output}");
        assert!(lines[7].starts_with("memory "), "{output}");
        // The exact counts close each row: keys put, lookups found and not
        // found, and the entries of the scans of each width.
        for row in &lines[6..] {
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
                .skip(6)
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
        assert_eq!(counts(&one).len(), 2);
        assert_eq!(counts(&one), counts(&two));
        assert_eq!(counts(&one)[0], counts(&one)[1]);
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
            "pli-compare: unknown store \"leveldb\": use pli or memory\n"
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
