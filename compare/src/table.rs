//! What a run measured for each store, and the table it is printed as.

use std::time::Duration;

use crate::spread::Spread;

/// What one store did in a run: exact counts, timings and what the run
/// cost, measured from the system.
///
/// The counts follow from the configuration alone: they are the same for
/// every store, on every machine and in every run. The timings are not:
/// they are reported and never checked. What is measured from the system
/// depends on the store and on the system.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Measured {
    /// The name of the store.
    pub(crate) store: String,
    /// Count: the keys that were put.
    pub(crate) keys_put: u64,
    /// Count: the lookups that found their key, with the right value.
    pub(crate) lookups_found: u64,
    /// Count: the lookups that found nothing.
    pub(crate) lookups_not_found: u64,
    /// Count: the entries all scans of one width returned together, for
    /// each width in turn.
    pub(crate) scan_entries: Vec<u64>,
    /// Timing: puts for each second, with the time of the close after them
    /// counted in.
    pub(crate) puts_per_second: f64,
    /// Timing: lookups for each second.
    pub(crate) lookups_per_second: f64,
    /// Timing: the average time of one scan, for each width in turn.
    pub(crate) average_scan_times: Vec<Duration>,
    /// The spread of the times of the lookups that found their key, each
    /// timed on its own. Its count is `lookups_found`.
    pub(crate) found_times: Spread,
    /// The spread of the times of the lookups that found nothing.
    pub(crate) not_found_times: Spread,
    /// The spread of the times of the scans of one width, for each width
    /// in turn.
    pub(crate) scan_times: Vec<Spread>,
    /// Count: the bytes of the keys and the values that were put, 8 for
    /// each key. Not a column: the bytes written are divided by it.
    pub(crate) bytes_stored: u64,
    /// System: the sizes of all files in the folder of the store after the
    /// last close.
    pub(crate) bytes_on_disk: u64,
    /// System: the bytes the process wrote during the puts and the close
    /// after them. `None` when that was not measured.
    pub(crate) bytes_written: Option<u64>,
    /// System: the most memory the process used, in bytes. `None` when
    /// that was not measured.
    pub(crate) most_memory: Option<u64>,
}

/// The row of one store in the table.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Row {
    /// The store was timed: its counts and its timings. In a box, so that
    /// a row is not as large as all the numbers of a store.
    Measured(Box<Measured>),
    /// The store of this name was not timed, because its answers in the
    /// check differ from those of the plain map.
    LeftOut(String),
    /// The store of this name has no numbers, because its process failed or
    /// ended without a result. The second text is the reason, of one line.
    Failed(String, String),
}

/// What the row of a store that was left out says after the name.
const LEFT_OUT: &str = "left out: its answers differ from the plain map";

/// What a cell says when the system was not asked or gave no answer. Never
/// a number in its place.
pub(crate) const NOT_MEASURED: &str = "not measured";

/// What the cell of the bytes written says when no byte was stored: there
/// is nothing to divide by.
const NOTHING_STORED: &str = "nothing stored";

/// What the cell of a time says when no operation of its kind was timed:
/// there is no time to pick.
const NO_TIMES: &str = "no times";

/// The headings of the three times of a spread: the median, the time that
/// 99 in 100 are at or below, and the longest. `what` says of which
/// operations.
fn spread_headings(what: &str) -> [String; 3] {
    ["median", "99 in 100", "longest"].map(|value| format!("{what} {value} (us)"))
}

/// The three times of a spread, in microseconds, under the headings of
/// `spread_headings`.
fn spread_cells(spread: &Spread) -> [String; 3] {
    [spread.median, spread.ninety_nine, spread.longest].map(|time| {
        if spread.count == 0 {
            NO_TIMES.to_string()
        } else {
            format!("{:.3}", time.as_secs_f64() * 1_000_000.0)
        }
    })
}

/// The headings of the timings: the rate of the puts, then the rate of the
/// lookups with the spread of those that found their key and of those that
/// found nothing, then for each width the average time of a scan with the
/// spread next to it.
fn timing_headings(widths: &[usize]) -> Vec<String> {
    let mut headings = vec!["puts/s".to_string(), "lookups/s".to_string()];
    headings.extend(spread_headings("found"));
    headings.extend(spread_headings("not found"));
    for width in widths {
        headings.push(format!("scan {width} (us)"));
        headings.extend(spread_headings(&format!("scan {width}")));
    }
    headings
}

/// The headings of what is measured from the system.
fn system_headings() -> Vec<String> {
    [
        "bytes on disk",
        "written per stored byte",
        "most memory (KiB)",
    ]
    .map(String::from)
    .to_vec()
}

/// The headings of the exact counts.
fn count_headings(widths: &[usize]) -> Vec<String> {
    let mut headings = ["keys put", "lookups found", "lookups not found"]
        .map(String::from)
        .to_vec();
    headings.extend(widths.iter().map(|width| format!("scan {width} entries")));
    // How many times each spread is of.
    headings.extend(["found times", "not found times"].map(String::from));
    headings.extend(widths.iter().map(|width| format!("scan {width} times")));
    headings
}

/// What is printed under the table: three lines that say which columns are
/// timings, which are measured from the system and which are exact counts.
pub(crate) fn kinds(widths: &[usize]) -> String {
    format!(
        "timings, which change from run to run: {}\n\
         measured from the system: {}\n\
         exact counts, the same in every run: {}\n",
        timing_headings(widths).join(", "),
        system_headings().join(", "),
        count_headings(widths).join(", ")
    )
}

/// What stands between two columns. No heading and no value has two spaces
/// in a row, so a line can be split at them.
const GAP: &str = "  ";

/// The table of a run: a line of headings, a line of dashes, and one row
/// for each store, in the order given. First the name of the store, then
/// the timings, then what is measured from the system, then the exact
/// counts. `widths` are the widths of the scans; every row has timings and
/// counts for each. A time of a spread is in microseconds with three
/// places, so down to the nanosecond. The row of a store that was left out or that failed
/// has its name and, in place of the numbers, the reason.
pub(crate) fn table(widths: &[usize], rows: &[Row]) -> String {
    let mut headings = vec!["store".to_string()];
    headings.extend(timing_headings(widths));
    headings.extend(system_headings());
    headings.extend(count_headings(widths));

    let mut lines = vec![headings];
    for row in rows {
        let row = match row {
            Row::Measured(row) => row,
            Row::LeftOut(store) => {
                lines.push(vec![store.clone(), LEFT_OUT.to_string()]);
                continue;
            }
            Row::Failed(store, reason) => {
                lines.push(vec![store.clone(), format!("failed: {reason}")]);
                continue;
            }
        };
        let mut line = vec![
            row.store.clone(),
            format!("{:.0}", row.puts_per_second),
            format!("{:.0}", row.lookups_per_second),
        ];
        line.extend(spread_cells(&row.found_times));
        line.extend(spread_cells(&row.not_found_times));
        for (time, spread) in row.average_scan_times.iter().zip(&row.scan_times) {
            line.push(format!("{:.1}", time.as_secs_f64() * 1_000_000.0));
            line.extend(spread_cells(spread));
        }
        line.push(row.bytes_on_disk.to_string());
        line.push(match row.bytes_written {
            None => NOT_MEASURED.to_string(),
            Some(_) if row.bytes_stored == 0 => NOTHING_STORED.to_string(),
            Some(written) => format!("{:.2}", written as f64 / row.bytes_stored as f64),
        });
        line.push(match row.most_memory {
            None => NOT_MEASURED.to_string(),
            Some(bytes) => (bytes / 1024).to_string(),
        });
        line.extend(
            [row.keys_put, row.lookups_found, row.lookups_not_found].map(|count| count.to_string()),
        );
        line.extend(row.scan_entries.iter().map(u64::to_string));
        line.extend(
            [row.found_times.count, row.not_found_times.count].map(|count| count.to_string()),
        );
        line.extend(row.scan_times.iter().map(|spread| spread.count.to_string()));
        lines.push(line);
    }

    let columns = lines[0].len();
    let column_widths: Vec<usize> = (0..columns)
        .map(|column| {
            lines
                .iter()
                // The reason of a row without numbers is not in a column.
                .filter(|line| column == 0 || line.len() == columns)
                .filter_map(|line| line.get(column))
                .map(|cell| cell.chars().count())
                .max()
                .unwrap_or(0)
        })
        .collect();
    let dashes: Vec<String> = column_widths
        .iter()
        .map(|&width| "-".repeat(width))
        .collect();
    lines.insert(1, dashes);

    let mut text = String::new();
    for line in lines {
        if line.len() != columns {
            let width = column_widths[0];
            text.push_str(&format!("{:<width$}{GAP}{}\n", line[0], line[1]));
            continue;
        }
        let cells: Vec<String> = line
            .iter()
            .zip(&column_widths)
            .enumerate()
            .map(|(column, (cell, &width))| {
                // The names on the left, the numbers on the right.
                if column == 0 {
                    format!("{cell:<width$}")
                } else {
                    format!("{cell:>width$}")
                }
            })
            .collect();
        text.push_str(cells.join(GAP).trim_end());
        text.push('\n');
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Rows with made-up numbers.
    fn rows() -> Vec<Row> {
        measured()
            .into_iter()
            .map(|row| Row::Measured(Box::new(row)))
            .collect()
    }

    /// A spread of this count and of times of these nanoseconds.
    fn times(count: u64, median: u64, ninety_nine: u64, longest: u64) -> Spread {
        Spread {
            count,
            median: Duration::from_nanos(median),
            ninety_nine: Duration::from_nanos(ninety_nine),
            longest: Duration::from_nanos(longest),
        }
    }

    fn measured() -> Vec<Measured> {
        vec![
            Measured {
                store: "pli".to_string(),
                keys_put: 1_000,
                lookups_found: 100,
                lookups_not_found: 101,
                scan_entries: vec![200, 20_000],
                puts_per_second: 123_456.7,
                lookups_per_second: 2_345.2,
                average_scan_times: vec![
                    Duration::from_nanos(1_234_560),
                    Duration::from_nanos(98_765_432),
                ],
                found_times: times(100, 301_200, 912_400, 2_000_001),
                not_found_times: times(101, 15_100, 40_249, 40_250),
                scan_times: vec![
                    times(20, 1_200_000, 1_269_120, 1_300_000),
                    times(20, 98_000_000, 99_000_000, 99_999_999),
                ],
                bytes_stored: 100_000,
                bytes_on_disk: 123_000,
                bytes_written: Some(234_567),
                most_memory: Some(5_000 * 1024 + 1023),
            },
            Measured {
                store: "memory".to_string(),
                keys_put: 1_000,
                lookups_found: 100,
                lookups_not_found: 101,
                scan_entries: vec![200, 20_000],
                puts_per_second: 9_876_543.2,
                lookups_per_second: 12_345_678.9,
                average_scan_times: vec![Duration::from_nanos(1_500), Duration::ZERO],
                found_times: times(100, 45, 80, 12_345),
                not_found_times: times(101, 40, 40, 40),
                scan_times: vec![times(20, 1_400, 1_600, 1_601), times(20, 0, 0, 1)],
                bytes_stored: 100_000,
                bytes_on_disk: 0,
                bytes_written: None,
                most_memory: None,
            },
        ]
    }

    #[test]
    fn the_table_has_one_row_for_each_store_in_the_order_given() {
        let expected = "\
store    puts/s  lookups/s  found median (us)  found 99 in 100 (us)  found longest (us)  not found median (us)  not found 99 in 100 (us)  not found longest (us)  scan 10 (us)  scan 10 median (us)  scan 10 99 in 100 (us)  scan 10 longest (us)  scan 1000 (us)  scan 1000 median (us)  scan 1000 99 in 100 (us)  scan 1000 longest (us)  bytes on disk  written per stored byte  most memory (KiB)  keys put  lookups found  lookups not found  scan 10 entries  scan 1000 entries  found times  not found times  scan 10 times  scan 1000 times
------  -------  ---------  -----------------  --------------------  ------------------  ---------------------  ------------------------  ----------------------  ------------  -------------------  ----------------------  --------------------  --------------  ---------------------  ------------------------  ----------------------  -------------  -----------------------  -----------------  --------  -------------  -----------------  ---------------  -----------------  -----------  ---------------  -------------  ---------------
pli      123457       2345            301.200               912.400            2000.001                 15.100                    40.249                  40.250        1234.6             1200.000                1269.120              1300.000         98765.4              98000.000                 99000.000               99999.999         123000                     2.35               5000      1000            100                101              200              20000          100              101             20               20
memory  9876543   12345679              0.045                 0.080              12.345                  0.040                     0.040                   0.040           1.5                1.400                   1.600                 1.601             0.0                  0.000                     0.000                   0.001              0             not measured       not measured      1000            100                101              200              20000          100              101             20               20
";
        assert_eq!(table(&[10, 1000], &rows()), expected);

        let mut turned = rows();
        turned.reverse();
        let text = table(&[10, 1000], &turned);
        let names: Vec<&str> = text
            .lines()
            .skip(2)
            .map(|line| line.split(GAP).next().expect("a name"))
            .collect();
        assert_eq!(names, ["memory", "pli"]);
    }

    #[test]
    fn every_line_splits_into_the_same_columns() {
        let text = table(&[10, 1000], &rows());
        let cells = |line: &str| -> Vec<String> {
            line.split(GAP)
                .map(str::trim)
                .filter(|cell| !cell.is_empty())
                .map(String::from)
                .collect()
        };
        let lines: Vec<Vec<String>> = text.lines().map(cells).collect();
        assert_eq!(lines.len(), 4);
        assert!(lines.iter().all(|line| line.len() == 29));
        let column = lines[0]
            .iter()
            .position(|heading| heading == "scan 1000 entries")
            .expect("the heading");
        assert_eq!(lines[2][column], "20000");
        assert_eq!(lines[3][column], "20000");
    }

    #[test]
    fn a_table_with_one_width_and_with_no_row() {
        let mut row = measured().remove(0);
        row.scan_entries.truncate(1);
        row.average_scan_times.truncate(1);
        row.scan_times.truncate(1);
        let text = table(&[10], &[Row::Measured(Box::new(row))]);
        assert_eq!(text.lines().count(), 3);
        assert!(text.contains("scan 10 (us)"));
        assert!(text.contains("scan 10 median (us)"));
        assert!(!text.contains("scan 1000"));

        let empty = table(&[10], &[]);
        assert_eq!(empty.lines().count(), 2);
        assert!(empty.starts_with("store  puts/s"), "{empty}");
    }

    #[test]
    fn a_store_that_was_left_out_has_a_row_that_says_so() {
        let mut rows = rows();
        rows.insert(1, Row::LeftOut("faulty".to_string()));
        let expected = "\
store    puts/s  lookups/s  found median (us)  found 99 in 100 (us)  found longest (us)  not found median (us)  not found 99 in 100 (us)  not found longest (us)  scan 10 (us)  scan 10 median (us)  scan 10 99 in 100 (us)  scan 10 longest (us)  scan 1000 (us)  scan 1000 median (us)  scan 1000 99 in 100 (us)  scan 1000 longest (us)  bytes on disk  written per stored byte  most memory (KiB)  keys put  lookups found  lookups not found  scan 10 entries  scan 1000 entries  found times  not found times  scan 10 times  scan 1000 times
------  -------  ---------  -----------------  --------------------  ------------------  ---------------------  ------------------------  ----------------------  ------------  -------------------  ----------------------  --------------------  --------------  ---------------------  ------------------------  ----------------------  -------------  -----------------------  -----------------  --------  -------------  -----------------  ---------------  -----------------  -----------  ---------------  -------------  ---------------
pli      123457       2345            301.200               912.400            2000.001                 15.100                    40.249                  40.250        1234.6             1200.000                1269.120              1300.000         98765.4              98000.000                 99000.000               99999.999         123000                     2.35               5000      1000            100                101              200              20000          100              101             20               20
faulty  left out: its answers differ from the plain map
memory  9876543   12345679              0.045                 0.080              12.345                  0.040                     0.040                   0.040           1.5                1.400                   1.600                 1.601             0.0                  0.000                     0.000                   0.001              0             not measured       not measured      1000            100                101              200              20000          100              101             20               20
";
        assert_eq!(table(&[10, 1000], &rows), expected);

        // A long name widens the first column, and the reason does not
        // widen the second.
        let rows = [
            Row::LeftOut("a-long-name".to_string()),
            Row::Measured(Box::new(measured().remove(0))),
        ];
        let text = table(&[10, 1000], &rows);
        let lines: Vec<&str> = text.lines().collect();
        assert!(
            lines[0].starts_with("store        puts/s  lookups/s"),
            "{text}"
        );
        assert_eq!(
            lines[2],
            "a-long-name  left out: its answers differ from the plain map"
        );
        assert!(
            lines[3].starts_with("pli          123457       2345"),
            "{text}"
        );
    }

    #[test]
    fn a_store_that_failed_has_a_row_with_the_reason() {
        let mut rows = rows();
        rows.insert(
            1,
            Row::Failed(
                "redb".to_string(),
                "its process ended without a result".to_string(),
            ),
        );
        let text = table(&[10, 1000], &rows);
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 5);
        assert!(lines[2].starts_with("pli      123457"), "{text}");
        assert_eq!(
            lines[3],
            "redb    failed: its process ended without a result"
        );
        assert!(lines[4].starts_with("memory  9876543"), "{text}");
    }

    #[test]
    fn what_was_not_measured_says_so_and_is_never_a_number() {
        let cell = |row: Measured, heading: &str| -> String {
            let text = table(&[10, 1000], &[Row::Measured(Box::new(row))]);
            let lines: Vec<Vec<String>> = text
                .lines()
                .map(|line| {
                    line.split(GAP)
                        .map(str::trim)
                        .filter(|cell| !cell.is_empty())
                        .map(String::from)
                        .collect()
                })
                .collect();
            let column = lines[0]
                .iter()
                .position(|name| name == heading)
                .expect("the heading");
            lines[2][column].clone()
        };
        let (written, memory) = ("written per stored byte", "most memory (KiB)");
        let pli = || measured().remove(0);
        assert_eq!(cell(pli(), "bytes on disk"), "123000");
        // 234,567 bytes written for 100,000 bytes stored.
        assert_eq!(cell(pli(), written), "2.35");
        // Whole units of 1024 bytes: what is left over is dropped.
        assert_eq!(cell(pli(), memory), "5000");

        let mut row = pli();
        row.bytes_written = None;
        row.most_memory = None;
        assert_eq!(cell(row.clone(), written), NOT_MEASURED);
        assert_eq!(cell(row.clone(), memory), NOT_MEASURED);
        // The bytes on disk are measured on every system.
        assert_eq!(cell(row, "bytes on disk"), "123000");

        // A store that wrote nothing has the number 0, which was measured.
        let mut row = pli();
        row.bytes_written = Some(0);
        assert_eq!(cell(row, written), "0.00");

        // With no byte stored there is nothing to divide by.
        let mut row = pli();
        row.bytes_stored = 0;
        assert_eq!(cell(row.clone(), written), "nothing stored");
        row.bytes_written = None;
        assert_eq!(cell(row, written), NOT_MEASURED);
    }

    #[test]
    fn a_spread_is_next_to_its_rate_in_microseconds_and_no_times_says_so() {
        let cells = |row: Measured| -> Vec<(String, String)> {
            let text = table(&[10, 1000], &[Row::Measured(Box::new(row))]);
            let lines: Vec<Vec<String>> = text
                .lines()
                .map(|line| {
                    line.split(GAP)
                        .map(str::trim)
                        .filter(|cell| !cell.is_empty())
                        .map(String::from)
                        .collect()
                })
                .collect();
            lines[0]
                .iter()
                .cloned()
                .zip(lines[2].iter().cloned())
                .collect()
        };
        let pair = |heading: &str, cell: &str| (heading.to_string(), cell.to_string());
        let of_pli = cells(measured().remove(0));
        // The rate of the lookups, then the two spreads of the lookups.
        assert_eq!(
            of_pli[2..9],
            [
                pair("lookups/s", "2345"),
                pair("found median (us)", "301.200"),
                pair("found 99 in 100 (us)", "912.400"),
                pair("found longest (us)", "2000.001"),
                pair("not found median (us)", "15.100"),
                pair("not found 99 in 100 (us)", "40.249"),
                pair("not found longest (us)", "40.250"),
            ]
        );
        // The average of the scans of a width, then their spread.
        assert_eq!(
            of_pli[9..13],
            [
                pair("scan 10 (us)", "1234.6"),
                pair("scan 10 median (us)", "1200.000"),
                pair("scan 10 99 in 100 (us)", "1269.120"),
                pair("scan 10 longest (us)", "1300.000"),
            ]
        );
        // How many times each spread is of, with the exact counts.
        assert_eq!(
            of_pli[25..],
            [
                pair("found times", "100"),
                pair("not found times", "101"),
                pair("scan 10 times", "20"),
                pair("scan 1000 times", "20"),
            ]
        );

        // Where nothing was timed there is no time, and never a number.
        let mut row = measured().remove(0);
        row.found_times = Spread::NOTHING;
        row.scan_times[1] = Spread::NOTHING;
        let of_none = cells(row);
        for (heading, cell) in &of_none {
            let none = heading.starts_with("found ") || heading.starts_with("scan 1000 ");
            let time = heading.ends_with("median (us)")
                || heading.ends_with("99 in 100 (us)")
                || heading.ends_with("longest (us)");
            assert_eq!(cell == NO_TIMES, none && time, "{heading}: {cell}");
        }
        assert!(of_none.contains(&pair("found times", "0")));
        assert!(of_none.contains(&pair("scan 1000 times", "0")));
    }

    #[test]
    fn the_kinds_name_every_column_but_the_first_once() {
        let text = kinds(&[10, 1000]);
        assert_eq!(
            text,
            "timings, which change from run to run: puts/s, lookups/s, \
             found median (us), found 99 in 100 (us), found longest (us), \
             not found median (us), not found 99 in 100 (us), not found longest (us), \
             scan 10 (us), scan 10 median (us), scan 10 99 in 100 (us), scan 10 longest (us), \
             scan 1000 (us), scan 1000 median (us), scan 1000 99 in 100 (us), \
             scan 1000 longest (us)\n\
             measured from the system: bytes on disk, written per stored byte, \
             most memory (KiB)\n\
             exact counts, the same in every run: keys put, lookups found, \
             lookups not found, scan 10 entries, scan 1000 entries, found times, \
             not found times, scan 10 times, scan 1000 times\n"
        );
        let table = table(&[10, 1000], &rows());
        let headings: Vec<&str> = table
            .lines()
            .next()
            .expect("the headings")
            .split(GAP)
            .map(str::trim)
            .filter(|cell| !cell.is_empty())
            .skip(1)
            .collect();
        let named: Vec<&str> = text
            .lines()
            .flat_map(|line| line.split_once(": ").expect("a kind").1.split(", "))
            .collect();
        assert_eq!(named, headings);
    }
}
