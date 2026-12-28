//! What a run measured for each store, and the table it is printed as.

use std::time::Duration;

/// What one store did in a run: exact counts and timings.
///
/// The counts follow from the configuration alone: they are the same for
/// every store, on every machine and in every run. The timings are not:
/// they are reported and never checked.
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
}

/// The row of one store in the table.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Row {
    /// The store was timed: its counts and its timings.
    Measured(Measured),
    /// The store of this name was not timed, because its answers in the
    /// check differ from those of the plain map.
    LeftOut(String),
}

/// What the row of a store that was left out says after the name.
const LEFT_OUT: &str = "left out: its answers differ from the plain map";

/// What stands between two columns. No heading and no value has two spaces
/// in a row, so a line can be split at them.
const GAP: &str = "  ";

/// The table of a run: a line of headings, a line of dashes, and one row
/// for each store, in the order given. First the name of the store, then
/// the timings, then the exact counts. `widths` are the widths of the
/// scans; every row has a timing and a count for each. The row of a store
/// that was left out has its name and, in place of the numbers, the reason.
pub(crate) fn table(widths: &[usize], rows: &[Row]) -> String {
    let mut headings = vec![
        "store".to_string(),
        "puts/s".to_string(),
        "lookups/s".to_string(),
    ];
    headings.extend(widths.iter().map(|width| format!("scan {width} (us)")));
    headings.extend(["keys put", "lookups found", "lookups not found"].map(String::from));
    headings.extend(widths.iter().map(|width| format!("scan {width} entries")));

    let mut lines = vec![headings];
    for row in rows {
        let row = match row {
            Row::Measured(row) => row,
            Row::LeftOut(store) => {
                lines.push(vec![store.clone(), LEFT_OUT.to_string()]);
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
                // The reason of a row that was left out is not in a column.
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
            },
        ]
    }

    #[test]
    fn the_table_has_one_row_for_each_store_in_the_order_given() {
        let expected = "\
store    puts/s  lookups/s  scan 10 (us)  scan 1000 (us)  keys put  lookups found  lookups not found  scan 10 entries  scan 1000 entries
------  -------  ---------  ------------  --------------  --------  -------------  -----------------  ---------------  -----------------
pli      123457       2345        1234.6         98765.4      1000            100                101              200              20000
memory  9876543   12345679           1.5             0.0      1000            100                101              200              20000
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
        assert!(lines.iter().all(|line| line.len() == 10));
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
store    puts/s  lookups/s  scan 10 (us)  scan 1000 (us)  keys put  lookups found  lookups not found  scan 10 entries  scan 1000 entries
------  -------  ---------  ------------  --------------  --------  -------------  -----------------  ---------------  -----------------
pli      123457       2345        1234.6         98765.4      1000            100                101              200              20000
faulty  left out: its answers differ from the plain map
memory  9876543   12345679           1.5             0.0      1000            100                101              200              20000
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
}
