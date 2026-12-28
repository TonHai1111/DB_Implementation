//! What a run measured for each store, and the table it is printed as.

use std::time::Duration;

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
    /// The store was timed: its counts and its timings.
    Measured(Measured),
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

/// The headings of the timings.
fn timing_headings(widths: &[usize]) -> Vec<String> {
    let mut headings = vec!["puts/s".to_string(), "lookups/s".to_string()];
    headings.extend(widths.iter().map(|width| format!("scan {width} (us)")));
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
/// counts. `widths` are the widths of the scans; every row has a timing and
/// a count for each. The row of a store that was left out or that failed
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
        line.extend(
            row.average_scan_times
                .iter()
                .map(|time| format!("{:.1}", time.as_secs_f64() * 1_000_000.0)),
        );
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
        measured().into_iter().map(Row::Measured).collect()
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
store    puts/s  lookups/s  scan 10 (us)  scan 1000 (us)  bytes on disk  written per stored byte  most memory (KiB)  keys put  lookups found  lookups not found  scan 10 entries  scan 1000 entries
------  -------  ---------  ------------  --------------  -------------  -----------------------  -----------------  --------  -------------  -----------------  ---------------  -----------------
pli      123457       2345        1234.6         98765.4         123000                     2.35               5000      1000            100                101              200              20000
memory  9876543   12345679           1.5             0.0              0             not measured       not measured      1000            100                101              200              20000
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
        assert!(lines.iter().all(|line| line.len() == 13));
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
        let text = table(&[10], &[Row::Measured(row)]);
        assert_eq!(text.lines().count(), 3);
        assert!(text.contains("scan 10 (us)"));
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
store    puts/s  lookups/s  scan 10 (us)  scan 1000 (us)  bytes on disk  written per stored byte  most memory (KiB)  keys put  lookups found  lookups not found  scan 10 entries  scan 1000 entries
------  -------  ---------  ------------  --------------  -------------  -----------------------  -----------------  --------  -------------  -----------------  ---------------  -----------------
pli      123457       2345        1234.6         98765.4         123000                     2.35               5000      1000            100                101              200              20000
faulty  left out: its answers differ from the plain map
memory  9876543   12345679           1.5             0.0              0             not measured       not measured      1000            100                101              200              20000
";
        assert_eq!(table(&[10, 1000], &rows), expected);

        // A long name widens the first column, and the reason does not
        // widen the second.
        let rows = [
            Row::LeftOut("a-long-name".to_string()),
            Row::Measured(measured().remove(0)),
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
            let text = table(&[10, 1000], &[Row::Measured(row)]);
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
    fn the_kinds_name_every_column_but_the_first_once() {
        let text = kinds(&[10, 1000]);
        assert_eq!(
            text,
            "timings, which change from run to run: puts/s, lookups/s, scan 10 (us), \
             scan 1000 (us)\n\
             measured from the system: bytes on disk, written per stored byte, \
             most memory (KiB)\n\
             exact counts, the same in every run: keys put, lookups found, \
             lookups not found, scan 10 entries, scan 1000 entries\n"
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
