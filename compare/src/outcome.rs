//! What the check and the timed run of one store gave, and the result file
//! a process of one store hands it back in.
//!
//! The file is plain text, written and read here. The first line names the
//! format, the last is `end`, and each line between is a name, a space and
//! a value:
//!
//! ```text
//! pli-compare result 2
//! store pli
//! outcome measured
//! keys-put 200
//! lookups-found 10
//! lookups-not-found 10
//! scan-entries 15 150
//! puts-per-second 481822.5
//! lookups-per-second 2799.25
//! average-scan-nanoseconds 397200 853400
//! found-times 10 301200 912400 912400
//! not-found-times 10 15100 40200 40200
//! scan-times 5 380100 455000 455000 5 840300 901700 901700
//! bytes-stored 4800
//! bytes-on-disk 9131
//! bytes-written 12345
//! most-memory not-measured
//! end
//! ```
//!
//! A line of times is a spread: how many times were measured, then the
//! median, the time that 99 in 100 are at or below and the longest, in
//! nanoseconds. `scan-times` has these four numbers for each width in turn.
//!
//! A store that was left out has `outcome left-out` and then the message
//! of its difference, each line of it after `difference `.

use std::str::Lines;
use std::time::Duration;

use crate::spread::Spread;
use crate::table::Measured;

/// What the check and the timed run of one store gave.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Outcome {
    /// The store agreed with the plain map and was timed. In a box, so
    /// that an outcome is not as large as all the numbers of a store.
    Measured(Box<Measured>),
    /// The store was not timed: its answers in the check differ from those
    /// of the plain map.
    LeftOut {
        /// The name of the store.
        store: String,
        /// The message of the first difference: lines that each end with a
        /// line end.
        message: String,
    },
}

/// The first line of a result file.
const FIRST_LINE: &str = "pli-compare result 2";

/// The last line of a result file. A file without it was not written to its
/// end.
const LAST_LINE: &str = "end";

/// What stands in the place of a number that was not measured.
const NOT_MEASURED: &str = "not-measured";

/// The text of the result file of `outcome`.
pub(crate) fn write(outcome: &Outcome) -> String {
    let mut text = format!("{FIRST_LINE}\n");
    let mut line = |name: &str, value: String| text.push_str(&format!("{name} {value}\n"));
    let list = |numbers: Vec<String>| numbers.join(" ");
    let or_not = |number: Option<u64>| number.map_or(NOT_MEASURED.to_string(), |n| n.to_string());
    match outcome {
        Outcome::Measured(measured) => {
            line("store", measured.store.clone());
            line("outcome", "measured".to_string());
            line("keys-put", measured.keys_put.to_string());
            line("lookups-found", measured.lookups_found.to_string());
            line("lookups-not-found", measured.lookups_not_found.to_string());
            let entries = measured.scan_entries.iter().map(u64::to_string);
            line("scan-entries", list(entries.collect()));
            // A number with a fraction is printed with as many digits as it
            // takes to read the same number back.
            line("puts-per-second", measured.puts_per_second.to_string());
            line(
                "lookups-per-second",
                measured.lookups_per_second.to_string(),
            );
            let times = measured.average_scan_times.iter();
            line(
                "average-scan-nanoseconds",
                list(times.map(|time| time.as_nanos().to_string()).collect()),
            );
            line("found-times", list(spread(&measured.found_times)));
            line("not-found-times", list(spread(&measured.not_found_times)));
            let of_scans = measured.scan_times.iter().flat_map(spread);
            line("scan-times", list(of_scans.collect()));
            line("bytes-stored", measured.bytes_stored.to_string());
            line("bytes-on-disk", measured.bytes_on_disk.to_string());
            line("bytes-written", or_not(measured.bytes_written));
            line("most-memory", or_not(measured.most_memory));
        }
        Outcome::LeftOut { store, message } => {
            line("store", store.clone());
            line("outcome", "left-out".to_string());
            for part in message.lines() {
                line("difference", part.to_string());
            }
        }
    }
    text.push_str(LAST_LINE);
    text.push('\n');
    text
}

/// The four numbers of a spread, as they stand in a result file: the count,
/// then the median, the time of 99 in 100 and the longest in nanoseconds.
fn spread(spread: &Spread) -> Vec<String> {
    let mut numbers = vec![spread.count.to_string()];
    numbers.extend(
        [spread.median, spread.ninety_nine, spread.longest].map(|time| time.as_nanos().to_string()),
    );
    numbers
}

/// The outcome in the text of a result file. An error says what is wrong
/// with the text, in one line.
pub(crate) fn read(text: &str) -> Result<Outcome, String> {
    let mut lines = text.lines();
    if lines.next() != Some(FIRST_LINE) {
        return Err(format!("the first line is not {FIRST_LINE:?}"));
    }
    let store = value(&mut lines, "store")?.to_string();
    let outcome = match value(&mut lines, "outcome")? {
        "measured" => Outcome::Measured(Box::new(Measured {
            store,
            keys_put: number(&mut lines, "keys-put")?,
            lookups_found: number(&mut lines, "lookups-found")?,
            lookups_not_found: number(&mut lines, "lookups-not-found")?,
            scan_entries: numbers(&mut lines, "scan-entries")?,
            puts_per_second: number(&mut lines, "puts-per-second")?,
            lookups_per_second: number(&mut lines, "lookups-per-second")?,
            average_scan_times: numbers(&mut lines, "average-scan-nanoseconds")?
                .into_iter()
                .map(Duration::from_nanos)
                .collect(),
            found_times: one_spread(&mut lines, "found-times")?,
            not_found_times: one_spread(&mut lines, "not-found-times")?,
            scan_times: spreads(&mut lines, "scan-times")?,
            bytes_stored: number(&mut lines, "bytes-stored")?,
            bytes_on_disk: number(&mut lines, "bytes-on-disk")?,
            bytes_written: number_or_not(&mut lines, "bytes-written")?,
            most_memory: number_or_not(&mut lines, "most-memory")?,
        })),
        "left-out" => {
            let mut message = String::new();
            let mut ahead = lines.clone();
            while let Some(part) = ahead
                .next()
                .and_then(|line| line.strip_prefix("difference "))
            {
                message.push_str(part);
                message.push('\n');
                lines.next();
            }
            Outcome::LeftOut { store, message }
        }
        other => return Err(format!("unknown outcome {other:?}")),
    };
    match (lines.next(), lines.next()) {
        (Some(LAST_LINE), None) => Ok(outcome),
        (Some(LAST_LINE), Some(_)) => Err(format!("there is text after the line {LAST_LINE:?}")),
        (Some(line), _) => Err(format!("the line {line:?} where {LAST_LINE:?} must be")),
        (None, _) => Err(format!("the last line {LAST_LINE:?} is missing")),
    }
}

/// The value of the next line, which must have this name.
fn value<'a>(lines: &mut Lines<'a>, name: &str) -> Result<&'a str, String> {
    let line = lines
        .next()
        .ok_or_else(|| format!("the line {name:?} is missing"))?;
    line.strip_prefix(name)
        .and_then(|rest| match rest {
            "" => Some(""),
            _ => rest.strip_prefix(' '),
        })
        .ok_or_else(|| format!("the line {line:?} where {name:?} must be"))
}

/// The value of the next line as a number.
fn number<T: std::str::FromStr>(lines: &mut Lines, name: &str) -> Result<T, String> {
    let value = value(lines, name)?;
    value
        .parse()
        .map_err(|_| format!("the value {value:?} of {name:?} is not a number"))
}

/// The value of the next line as a list of numbers with spaces between.
fn numbers(lines: &mut Lines, name: &str) -> Result<Vec<u64>, String> {
    value(lines, name)?
        .split_whitespace()
        .map(|part| {
            part.parse()
                .map_err(|_| format!("the value {part:?} of {name:?} is not a number"))
        })
        .collect()
}

/// The value of the next line as spreads, four numbers each.
fn spreads(lines: &mut Lines, name: &str) -> Result<Vec<Spread>, String> {
    let numbers = numbers(lines, name)?;
    if numbers.len() % 4 != 0 {
        return Err(format!(
            "the value of {name:?} has {} numbers, which is not four for each spread",
            numbers.len()
        ));
    }
    Ok(numbers
        .chunks(4)
        .map(|four| Spread {
            count: four[0],
            median: Duration::from_nanos(four[1]),
            ninety_nine: Duration::from_nanos(four[2]),
            longest: Duration::from_nanos(four[3]),
        })
        .collect())
}

/// The value of the next line as one spread.
fn one_spread(lines: &mut Lines, name: &str) -> Result<Spread, String> {
    match spreads(lines, name)?.as_slice() {
        [spread] => Ok(*spread),
        other => Err(format!(
            "the value of {name:?} has {} spreads, not one",
            other.len()
        )),
    }
}

/// The value of the next line as a number, or nothing for a number that was
/// not measured.
fn number_or_not(lines: &mut Lines, name: &str) -> Result<Option<u64>, String> {
    let mut ahead = lines.clone();
    if value(&mut ahead, name)? == NOT_MEASURED {
        *lines = ahead;
        return Ok(None);
    }
    number(lines, name).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A spread of this count and of times of these nanoseconds.
    fn times(count: u64, median: u64, ninety_nine: u64, longest: u64) -> Spread {
        Spread {
            count,
            median: Duration::from_nanos(median),
            ninety_nine: Duration::from_nanos(ninety_nine),
            longest: Duration::from_nanos(longest),
        }
    }

    fn measured() -> Measured {
        Measured {
            store: "pli".to_string(),
            keys_put: 200,
            lookups_found: 10,
            lookups_not_found: 11,
            scan_entries: vec![15, 150],
            // Numbers that have no short form as text.
            puts_per_second: 481_822.123_456_789_1,
            lookups_per_second: 1.0 / 3.0,
            average_scan_times: vec![Duration::from_nanos(397_201), Duration::ZERO],
            found_times: times(10, 301_200, 912_400, 912_401),
            not_found_times: times(11, 15_100, 40_200, 40_200),
            scan_times: vec![times(5, 380_100, 455_000, 455_000), Spread::NOTHING],
            bytes_stored: 4_800,
            bytes_on_disk: 9_131,
            bytes_written: Some(12_345),
            most_memory: Some(4_096_000),
        }
    }

    fn left_out() -> Outcome {
        Outcome::LeftOut {
            store: "faulty".to_string(),
            message: "the store faulty differs from the plain map: get of the key 5\n  \
                      the plain map: a value of 16 bytes: 01 02\n  \
                      faulty:        a value of 16 bytes: 01 03\n"
                .to_string(),
        }
    }

    #[test]
    fn a_result_that_is_written_is_read_back_the_same() {
        let outcome = Outcome::Measured(Box::new(measured()));
        let text = write(&outcome);
        assert_eq!(read(&text), Ok(outcome));
        assert_eq!(
            text,
            "pli-compare result 2\n\
             store pli\n\
             outcome measured\n\
             keys-put 200\n\
             lookups-found 10\n\
             lookups-not-found 11\n\
             scan-entries 15 150\n\
             puts-per-second 481822.1234567891\n\
             lookups-per-second 0.3333333333333333\n\
             average-scan-nanoseconds 397201 0\n\
             found-times 10 301200 912400 912401\n\
             not-found-times 11 15100 40200 40200\n\
             scan-times 5 380100 455000 455000 0 0 0 0\n\
             bytes-stored 4800\n\
             bytes-on-disk 9131\n\
             bytes-written 12345\n\
             most-memory 4096000\n\
             end\n"
        );
    }

    #[test]
    fn what_was_not_measured_is_read_back_as_not_measured() {
        let outcome = Outcome::Measured(Box::new(Measured {
            bytes_written: None,
            most_memory: None,
            ..measured()
        }));
        let text = write(&outcome);
        assert!(text.contains("bytes-written not-measured\n"), "{text}");
        assert!(text.contains("most-memory not-measured\n"), "{text}");
        assert_eq!(read(&text), Ok(outcome));
    }

    #[test]
    fn a_result_with_nothing_done_is_read_back_the_same() {
        let outcome = Outcome::Measured(Box::new(Measured {
            store: "memory".to_string(),
            keys_put: 0,
            lookups_found: 0,
            lookups_not_found: 0,
            scan_entries: Vec::new(),
            puts_per_second: 0.0,
            lookups_per_second: 0.0,
            average_scan_times: Vec::new(),
            found_times: Spread::NOTHING,
            not_found_times: Spread::NOTHING,
            scan_times: Vec::new(),
            bytes_stored: 0,
            bytes_on_disk: 0,
            bytes_written: Some(0),
            most_memory: None,
        }));
        assert_eq!(read(&write(&outcome)), Ok(outcome));
    }

    #[test]
    fn the_result_of_a_store_that_was_left_out_is_read_back_with_its_message() {
        let outcome = left_out();
        let text = write(&outcome);
        assert_eq!(
            text,
            "pli-compare result 2\n\
             store faulty\n\
             outcome left-out\n\
             difference the store faulty differs from the plain map: get of the key 5\n\
             difference   the plain map: a value of 16 bytes: 01 02\n\
             difference   faulty:        a value of 16 bytes: 01 03\n\
             end\n"
        );
        assert_eq!(read(&text), Ok(outcome));
    }

    #[test]
    fn a_file_that_was_not_written_to_its_end_is_refused() {
        for outcome in [Outcome::Measured(Box::new(measured())), left_out()] {
            let text = write(&outcome);
            let lines: Vec<&str> = text.lines().collect();
            for kept in 0..lines.len() {
                let cut = lines[..kept].join("\n");
                assert!(read(&cut).is_err(), "{cut}");
            }
        }
        assert_eq!(
            read(""),
            Err("the first line is not \"pli-compare result 2\"".to_string())
        );
    }

    #[test]
    fn a_file_with_something_wrong_is_refused_with_the_reason() {
        let text = write(&Outcome::Measured(Box::new(measured())));
        let error = |from: &str, to: &str| {
            assert!(text.contains(from), "{from}");
            read(&text.replace(from, to)).expect_err("a wrong file")
        };
        assert!(error("result 2", "result 1").contains("the first line"));
        assert!(error("outcome measured", "outcome fine").contains("unknown outcome \"fine\""));
        assert!(error("keys-put 200", "keys-put many").contains("\"many\" of \"keys-put\""));
        assert!(error("keys-put 200", "keys-put -2").contains("is not a number"));
        assert!(error("keys-put 200\n", "").contains("where \"keys-put\" must be"));
        assert!(error("scan-entries 15 150", "scan-entries 15 x").contains("\"x\""));
        assert!(error("found-times 10 301200", "found-times 10 x").contains("\"x\""));
        assert!(error("found-times 10 ", "found-times ").contains("not four for each spread"));
        assert!(
            error("not-found-times 11 15100 40200 40200", "not-found-times")
                .contains("has 0 spreads, not one")
        );
        assert!(error("scan-times 5 ", "scan-times ").contains("has 7 numbers"));
        assert!(error("scan-times 5 380100", "scan-timing 5 380100").contains("must be"));
        assert!(error("bytes-written 12345", "bytes-written none").contains("\"none\""));
        assert!(error("most-memory 4096000", "most-memory").contains("is not a number"));
        assert!(error("end\n", "end\nmore\n").contains("after the line \"end\""));
        assert!(error("end\n", "keys-put 5\nend\n").contains("where \"end\" must be"));
        // A name that only starts like the one that is due.
        assert!(error("keys-put 200", "keys-putting 200").contains("must be"));
    }
}
