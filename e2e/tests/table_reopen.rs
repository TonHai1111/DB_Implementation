//! End to end: a table that is closed and opened again has its rows.
//!
//! Rows from a fixed seed, with missing values, are inserted into a table
//! of three projections, one indexed on an `int`, one on a `float` and one
//! on a `text` column. The table is closed and opened, and every
//! projection is checked against a list the test keeps of its own, through
//! `select` with and without a range. More rows are inserted, the table is
//! closed and opened again, and checked again.
//!
//! Then, each on a copy of the folder: a list with a changed byte is
//! refused and no file has changed; a removed column file is refused by
//! its name; a column file and a temporary file that the list does not
//! name are gone after an open; and rows that were inserted before a drop
//! without a close are there after the next open, from the log of the
//! table, with all rows from before the last close.

use std::cmp::Ordering;
use std::fs;
use std::path::Path;

use pli_columnar::{
    ColumnType, Description, End, Error, Options, Projection, Query, Row, Table, TableColumn,
    TableListError, Value,
};

/// Numbers from a fixed seed, the same on every run and every system.
struct Numbers(u64);

impl Numbers {
    fn next(&mut self) -> u64 {
        // SplitMix64.
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, limit: u64) -> u64 {
        self.next() % limit
    }
}

/// The rows of the first round and of the second.
const FIRST_ROWS: usize = 1500;
const MORE_ROWS: usize = 700;
const BUCKET_ROWS: usize = 40;
const MAX_OPEN_BUCKETS: usize = 6;
/// The ranges that are asked of each projection at every check.
const RANGES: usize = 40;

const OPTIONS: Options = Options {
    bucket_rows: BUCKET_ROWS,
    max_open_buckets: MAX_OPEN_BUCKETS,
    max_log_bytes: 64 * 1024 * 1024,
    sync_writes: false,
};

/// The columns of the table: `id`, `note`, `count`, `distance`, `vendor`
/// and `fare`.
fn description() -> Description {
    Description::new(
        [
            TableColumn::new("id", ColumnType::Int),
            TableColumn::new("note", ColumnType::Text),
            TableColumn::new("count", ColumnType::Int),
            TableColumn::new("distance", ColumnType::Float),
            TableColumn::new("vendor", ColumnType::Text),
            TableColumn::new("fare", ColumnType::Float),
        ],
        [
            Projection::new("by_id", ["id", "note"], "id"),
            // The indexed column is not the first of its projection.
            Projection::new("by_distance", ["count", "distance"], "distance"),
            Projection::new("by_vendor", ["vendor", "fare"], "vendor"),
        ],
    )
    .expect("a description")
}

/// A projection as the test sees it: the name of its indexed column, its
/// columns as positions in the table, in its order, and the position in
/// the table of the indexed one.
struct Shape {
    indexed: &'static str,
    columns: [usize; 2],
    indexed_at: usize,
}

const SHAPES: [Shape; 3] = [
    Shape {
        indexed: "id",
        columns: [0, 1],
        indexed_at: 0,
    },
    Shape {
        indexed: "distance",
        columns: [2, 3],
        indexed_at: 3,
    },
    Shape {
        indexed: "vendor",
        columns: [4, 5],
        indexed_at: 4,
    },
];

/// One row. The indexed values come in no order, and many rows have equal
/// ones. About one value in four of a column that is not indexed is
/// missing.
fn random_row(numbers: &mut Numbers) -> Vec<Value> {
    let or_missing = |numbers: &mut Numbers, value: Value| {
        if numbers.below(4) == 0 {
            Value::Missing
        } else {
            value
        }
    };
    let id = Value::Int(numbers.below(3000) as i64 - 1500);
    let note = Value::Text(format!("note {}", numbers.below(100_000)));
    let count = Value::Int(numbers.below(9) as i64);
    let distance = Value::Float(match numbers.below(300) {
        0 => f64::INFINITY,
        1 => f64::NEG_INFINITY,
        step => (step as f64 - 150.0) * 0.25,
    });
    let vendor = Value::Text(match numbers.below(60) {
        0 => String::new(),
        vendor => format!("vendor {vendor:02}"),
    });
    let fare = Value::Float(numbers.below(10_000) as f64 / 8.0);
    vec![
        id,
        or_missing(numbers, note),
        or_missing(numbers, count),
        distance,
        vendor,
        or_missing(numbers, fare),
    ]
}

/// The order of two indexed values of one type.
fn compare(one: &Value, other: &Value) -> Ordering {
    match (one, other) {
        (Value::Int(one), Value::Int(other)) => one.cmp(other),
        (Value::Float(one), Value::Float(other)) => {
            one.partial_cmp(other).expect("no value is not a number")
        }
        (Value::Text(one), Value::Text(other)) => one.cmp(other),
        _ => panic!("two indexed values of one type"),
    }
}

/// Whether `value` is in the range from `low` to `high`.
fn in_range(value: &Value, low: &End, high: &End) -> bool {
    let above = match low {
        End::Open => true,
        End::Included(low) => compare(value, low) != Ordering::Less,
        End::NotIncluded(low) => compare(value, low) == Ordering::Greater,
    };
    let below = match high {
        End::Open => true,
        End::Included(high) => compare(value, high) != Ordering::Greater,
        End::NotIncluded(high) => compare(value, high) == Ordering::Less,
    };
    above && below
}

/// What `select` must give, from the list of the inserted rows: the rows
/// whose indexed value is in the range, sorted by the indexed value and
/// then by the row number, with the columns of the projection.
fn expected(inserted: &[(u64, Vec<Value>)], shape: &Shape, low: &End, high: &End) -> Vec<Row> {
    let mut rows: Vec<&(u64, Vec<Value>)> = inserted
        .iter()
        .filter(|(_, values)| in_range(&values[shape.indexed_at], low, high))
        .collect();
    rows.sort_by(|one, other| {
        compare(&one.1[shape.indexed_at], &other.1[shape.indexed_at]).then(one.0.cmp(&other.0))
    });
    rows.into_iter()
        .map(|(number, values)| Row {
            number: *number,
            values: shape.columns.iter().map(|&at| values[at].clone()).collect(),
        })
        .collect()
}

/// One of the three kinds of end, at `value`.
fn end(kind: u64, value: Value) -> End {
    match kind {
        0 => End::Open,
        1 => End::Included(value),
        _ => End::NotIncluded(value),
    }
}

/// Inserts `count` rows from the seed, some one at a time and some as a
/// list, and adds them to the list of the test. Every row gets the row
/// number after that of the row before it.
fn insert(
    table: &Table,
    numbers: &mut Numbers,
    inserted: &mut Vec<(u64, Vec<Value>)>,
    count: usize,
) {
    let end = inserted.len() + count;
    while inserted.len() < end {
        let left = (end - inserted.len()) as u64;
        let rows: Vec<Vec<Value>> = (0..(numbers.below(20) + 1).min(left))
            .map(|_| random_row(numbers))
            .collect();
        let given = if rows.len() == 1 {
            vec![table.insert(&rows[0]).expect("insert")]
        } else {
            table.insert_rows(&rows).expect("insert rows")
        };
        for (number, values) in given.into_iter().zip(rows) {
            assert_eq!(number, inserted.len() as u64 + 1);
            inserted.push((number, values));
        }
    }
}

/// Checks every projection of the table against the list of the test:
/// through `select` with no range, and with ranges from the seed.
fn check(table: &Table, numbers: &mut Numbers, inserted: &[(u64, Vec<Value>)]) {
    for shape in &SHAPES {
        let whole = table.select(&Query::new(shape.indexed)).expect("select");
        let all = expected(inserted, shape, &End::Open, &End::Open);
        assert_eq!(whole.len(), inserted.len(), "{}", shape.indexed);
        assert_eq!(whole, all, "{}", shape.indexed);
        let name = format!("by_{}", shape.indexed);
        assert_eq!(table.rows_of(&name).expect("rows"), all, "{name}");

        let mut with_rows = 0;
        for _ in 0..RANGES {
            let mut value = || {
                let row = &inserted[numbers.below(inserted.len() as u64) as usize];
                row.1[shape.indexed_at].clone()
            };
            let (mut low, mut high) = (value(), value());
            if compare(&low, &high) == Ordering::Greater {
                std::mem::swap(&mut low, &mut high);
            }
            let low = end(numbers.below(3), low);
            let high = end(numbers.below(3), high);
            let query = Query::new(shape.indexed)
                .low(low.clone())
                .high(high.clone());
            let rows = table.select(&query).expect("select");
            assert_eq!(rows, expected(inserted, shape, &low, &high), "{query:?}");
            with_rows += usize::from(!rows.is_empty());
        }
        assert!(with_rows > RANGES / 2, "{}: {with_rows}", shape.indexed);
    }
}

/// The name and the bytes of every file in `folder`, sorted by name. It
/// is for a folder no table holds open.
fn files(folder: &Path) -> Vec<(String, Vec<u8>)> {
    let mut files: Vec<(String, Vec<u8>)> = fs::read_dir(folder)
        .expect("read the folder")
        .map(|entry| {
            let entry = entry.expect("an entry");
            let name = entry.file_name().into_string().expect("a name");
            (name, fs::read(entry.path()).expect("read the file"))
        })
        .collect();
    files.sort();
    files
}

/// The names of the column files in `folder`, sorted. It reads no file,
/// and so it works on a folder a table holds open too: Windows does not
/// let the locked file `lock` be read.
fn column_files(folder: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(folder)
        .expect("read the folder")
        .map(|entry| entry.expect("an entry").file_name())
        .map(|name| name.into_string().expect("a name"))
        .filter(|name| name.starts_with("columns-"))
        .collect();
    names.sort();
    names
}

/// A copy of the folder of a table that is closed, in a new temporary
/// folder.
fn copy_of(folder: &Path) -> tempfile::TempDir {
    let copy = tempfile::tempdir().expect("a temporary folder");
    for (name, bytes) in files(folder) {
        fs::write(copy.path().join(name), bytes).expect("write the copy");
    }
    copy
}

#[test]
fn a_table_is_closed_and_opened_with_its_rows_and_a_damaged_folder_is_refused() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let folder = folder.path();
    let mut numbers = Numbers(0x7AB1_E5ED);
    let mut inserted: Vec<(u64, Vec<Value>)> = Vec::new();

    // Rows, a close, an open, and everything is there.
    let table = Table::create_with(folder, description(), OPTIONS).expect("create");
    insert(&table, &mut numbers, &mut inserted, FIRST_ROWS);
    assert!(inserted
        .iter()
        .any(|(_, values)| values.contains(&Value::Missing)));
    check(&table, &mut numbers, &inserted);
    let files_before_close = table.counts().column_files;
    assert!(files_before_close > 0);
    table.close().expect("close");
    // The close wrote the rows that waited in memory.
    assert!(column_files(folder).len() as u64 > files_before_close);

    let table = Table::open_with(folder, OPTIONS).expect("open");
    assert_eq!(table.description(), &description());
    assert_eq!(
        table.counts().column_files,
        column_files(folder).len() as u64
    );
    check(&table, &mut numbers, &inserted);

    // More rows, with the next row numbers, and once more.
    insert(&table, &mut numbers, &mut inserted, MORE_ROWS);
    assert_eq!(inserted.len(), FIRST_ROWS + MORE_ROWS);
    check(&table, &mut numbers, &inserted);
    table.close().expect("close");
    let table = Table::open_with(folder, OPTIONS).expect("open");
    check(&table, &mut numbers, &inserted);
    table.close().expect("close");
    let closed = files(folder);
    let column_files_closed = column_files(folder);
    assert!(column_files_closed.len() > 3);

    // A list with a changed byte is refused, and no file has changed.
    {
        let copy = copy_of(folder);
        let list = copy.path().join("table-list");
        let mut bytes = fs::read(&list).expect("read the list");
        for at in [12, bytes.len() / 2, bytes.len() - 1] {
            bytes[at] ^= 0x10;
            fs::write(&list, &bytes).expect("write the list");
            let before = files(copy.path());
            let error = Table::open_with(copy.path(), OPTIONS).expect_err("a changed list");
            assert!(
                matches!(
                    error,
                    Error::TableList(TableListError::ChecksumMismatch | TableListError::Truncated)
                ),
                "byte {at}: {error:?}"
            );
            assert_eq!(files(copy.path()), before, "byte {at}");
            bytes[at] ^= 0x10;
        }
        // With its own bytes again, the list is read.
        fs::write(&list, &bytes).expect("write the list");
        let table = Table::open_with(copy.path(), OPTIONS).expect("open");
        check(&table, &mut numbers, &inserted);
    }

    // A removed column file is refused by its name.
    {
        let copy = copy_of(folder);
        let removed = &column_files_closed[column_files_closed.len() / 2];
        fs::remove_file(copy.path().join(removed)).expect("remove a column file");
        let before = files(copy.path());
        let error = Table::open_with(copy.path(), OPTIONS).expect_err("a missing column file");
        assert!(
            matches!(&error, Error::MissingColumnFile(name) if name == removed),
            "{error:?}"
        );
        assert!(error.to_string().contains(removed.as_str()), "{error}");
        assert_eq!(files(copy.path()), before);
    }

    // A column file and a temporary file that the list does not name are
    // gone after an open.
    {
        let copy = copy_of(folder);
        let unnamed = format!("columns-{:06}", column_files_closed.len() + 1);
        assert!(!column_files_closed.contains(&unnamed));
        let a_column_file = fs::read(copy.path().join(&column_files_closed[0])).expect("read");
        let leftovers = [
            unnamed.clone(),
            format!("{unnamed}.tmp"),
            "columns-000001.tmp".to_string(),
            "table-list.tmp".to_string(),
        ];
        for name in &leftovers {
            fs::write(copy.path().join(name), &a_column_file).expect("write a leftover");
        }
        let table = Table::open_with(copy.path(), OPTIONS).expect("open");
        for name in &leftovers {
            assert!(!copy.path().join(name).exists(), "{name}");
        }
        assert_eq!(column_files(copy.path()), column_files_closed);
        check(&table, &mut numbers, &inserted);
        table.close().expect("close");
        assert_eq!(files(copy.path()), closed);
    }

    // Rows that are inserted before a drop without a close are there
    // after the next open, from the log of the table, with all rows from
    // before the last close.
    {
        let copy = copy_of(folder);
        let table = Table::open_with(copy.path(), OPTIONS).expect("open");
        let mut with_more = inserted.clone();
        insert(&table, &mut numbers, &mut with_more, 300);
        check(&table, &mut numbers, &with_more);
        let column_files_dropped = column_files(copy.path());
        assert!(column_files_dropped.len() > column_files_closed.len());
        drop(table);

        let table = Table::open_with(copy.path(), OPTIONS).expect("open");
        assert_eq!(table.counts().rows_from_log, 300);
        // The column files from after the close were in no list: the
        // open removed them and wrote them again from the log.
        assert_eq!(column_files(copy.path()), column_files_dropped);
        check(&table, &mut numbers, &with_more);
        // The next row gets the number after the last row of the log.
        let number = table.insert(&random_row(&mut numbers)).expect("insert");
        assert_eq!(number, with_more.len() as u64 + 1);
    }

    // The folder itself was left alone by all of it.
    assert_eq!(files(folder), closed);
}
