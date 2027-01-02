//! End to end: range queries on a table with three projections, one of 29
//! columns indexed on an `int`, one indexed on a `float` and one indexed
//! on a `text` column, checked against a list the test keeps of its own.
//!
//! Some thousands of rows from a fixed seed are inserted in ascending
//! order of the `int`. Many ranges from the seed are asked of each
//! projection, with each kind of end and with all columns or named ones,
//! and the row numbers, the values and the order of every answer are
//! checked. A narrow range on the `int` projection opens few of its column
//! files, and a query for 2 of its 29 columns reads a small part of the
//! bytes that the same range reads for all columns.

use std::cmp::Ordering;

use pli_columnar::{
    ColumnType, Description, End, Options, Projection, Query, Row, Table, TableColumn, Value,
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

const ROWS: usize = 8000;
const BUCKET_ROWS: usize = 100;
const MAX_OPEN_BUCKETS: usize = 8;
/// The ranges that are asked of each projection.
const RANGES: usize = 150;

/// The columns of the projection indexed on the `int`: `id` and 28 more.
const WIDE: usize = 29;

/// The type of the column at `at` of the table. The first 29 columns are
/// those of the wide projection, and `id` is the first of them; then come
/// `distance` and `fare`, and `vendor` and `comment`.
fn type_of(at: usize) -> ColumnType {
    match at {
        0 => ColumnType::Int,
        at if at < WIDE => [ColumnType::Int, ColumnType::Float, ColumnType::Text][at % 3],
        29 | 30 => ColumnType::Float,
        _ => ColumnType::Text,
    }
}

/// The name of the column at `at` of the table.
fn name_of(at: usize) -> String {
    match at {
        0 => "id".to_string(),
        at if at < WIDE => format!("c{at:02}"),
        29 => "distance".to_string(),
        30 => "fare".to_string(),
        31 => "vendor".to_string(),
        _ => "comment".to_string(),
    }
}

/// A projection as the test sees it: the name of its indexed column, its
/// columns as positions in the table, in its order, and the position in
/// the table of the indexed one.
struct Shape {
    indexed: &'static str,
    columns: Vec<usize>,
    indexed_at: usize,
}

fn shapes() -> [Shape; 3] {
    [
        Shape {
            indexed: "id",
            columns: (0..WIDE).collect(),
            indexed_at: 0,
        },
        Shape {
            indexed: "distance",
            // The indexed column is not the first of its projection.
            columns: vec![30, 29],
            indexed_at: 29,
        },
        Shape {
            indexed: "vendor",
            columns: vec![31, 32],
            indexed_at: 31,
        },
    ]
}

fn description() -> Description {
    let columns: Vec<TableColumn> = (0..33)
        .map(|at| TableColumn::new(name_of(at), type_of(at)))
        .collect();
    let [wide, by_distance, by_vendor] = shapes();
    let names =
        |shape: &Shape| -> Vec<String> { shape.columns.iter().map(|&at| name_of(at)).collect() };
    Description::new(
        columns,
        [
            Projection::new("by_id", names(&wide), "id"),
            Projection::new("by_distance", names(&by_distance), "distance"),
            Projection::new("by_vendor", names(&by_vendor), "vendor"),
        ],
    )
    .expect("a description")
}

/// A value of a column that is not indexed: about one in six is missing.
fn other_value(numbers: &mut Numbers, column_type: ColumnType) -> Value {
    if numbers.below(6) == 0 {
        return Value::Missing;
    }
    match column_type {
        ColumnType::Int => Value::Int(numbers.below(1_000_000) as i64 - 500_000),
        ColumnType::Float => Value::Float(numbers.below(100_000) as f64 / 8.0),
        ColumnType::Text => Value::Text(format!("text {}", numbers.below(100_000))),
    }
}

/// One row with the id `id`. The other two indexed values are from small
/// sets, so many rows have equal ones.
fn random_row(numbers: &mut Numbers, id: i64) -> Vec<Value> {
    (0..33)
        .map(|at| match at {
            0 => Value::Int(id),
            29 => Value::Float(match numbers.below(400) {
                0 => f64::INFINITY,
                1 => f64::NEG_INFINITY,
                step => (step as f64 - 200.0) * 0.25,
            }),
            31 => Value::Text(match numbers.below(80) {
                0 => String::new(),
                vendor => format!("vendor {vendor:02}"),
            }),
            at => other_value(numbers, type_of(at)),
        })
        .collect()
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
/// then by the row number, with the columns at `wanted` of the table.
fn expected(
    inserted: &[(u64, Vec<Value>)],
    shape: &Shape,
    low: &End,
    high: &End,
    wanted: &[usize],
) -> Vec<Row> {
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
            values: wanted.iter().map(|&at| values[at].clone()).collect(),
        })
        .collect()
}

/// One of the three kinds of end, at `value`.
fn end(kind: usize, value: Value) -> End {
    match kind {
        0 => End::Open,
        1 => End::Included(value),
        _ => End::NotIncluded(value),
    }
}

/// An indexed value for an end of a range: that of a row, or now and then
/// one that no row has.
fn end_value(numbers: &mut Numbers, inserted: &[(u64, Vec<Value>)], shape: &Shape) -> Value {
    let row = &inserted[numbers.below(inserted.len() as u64) as usize];
    let value = row.1[shape.indexed_at].clone();
    if numbers.below(4) != 0 {
        return value;
    }
    match value {
        Value::Int(id) => Value::Int(id + 1_000_000 * (numbers.below(3) as i64 - 1)),
        Value::Float(distance) => Value::Float(distance + 0.125),
        Value::Text(vendor) => Value::Text(format!("{vendor}5")),
        Value::Missing => panic!("an indexed value"),
    }
}

/// What a query has read: the column files it opened and the bytes it
/// read from them, with its answer.
fn read_by(table: &Table, query: &Query) -> (Vec<Row>, u64, u64) {
    let before = table.counts();
    let rows = table.select(query).expect("select");
    let after = table.counts();
    (
        rows,
        after.files_read_by_select - before.files_read_by_select,
        after.column_bytes_read_by_select - before.column_bytes_read_by_select,
    )
}

#[test]
fn range_queries_of_three_projections_equal_a_list_and_read_little() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let options = Options {
        bucket_rows: BUCKET_ROWS,
        max_open_buckets: MAX_OPEN_BUCKETS,
        ..Options::default()
    };
    let table = Table::create_with(folder.path(), description(), options).expect("create");

    // The rows, in ascending order of the id: some ids are there several
    // times, and some not at all.
    let mut numbers = Numbers(0x0A5C_E2D1);
    let mut inserted: Vec<(u64, Vec<Value>)> = Vec::new();
    let mut id = -1000;
    while inserted.len() < ROWS {
        let rows: Vec<Vec<Value>> = (0..numbers.below(30) + 1)
            .map(|_| {
                id += numbers.below(3) as i64;
                random_row(&mut numbers, id)
            })
            .collect();
        let given = table.insert_rows(&rows).expect("insert rows");
        for (number, values) in given.into_iter().zip(rows) {
            assert_eq!(number, inserted.len() as u64 + 1);
            inserted.push((number, values));
        }
    }

    let shapes = shapes();
    for shape in &shapes {
        // With no range and no named columns, the whole projection.
        let whole = table.select(&Query::new(shape.indexed)).expect("select");
        let name = format!("by_{}", shape.indexed);
        assert_eq!(whole, table.rows_of(&name).expect("rows"), "{name}");
        assert_eq!(
            whole,
            expected(&inserted, shape, &End::Open, &End::Open, &shape.columns),
            "{name}"
        );

        let mut kinds_seen = [[false; 3]; 3];
        let mut with_rows = 0;
        for at in 0..RANGES {
            // Each kind of low end with each kind of high end, in turn.
            let (low_kind, high_kind) = (at % 3, at / 3 % 3);
            let mut low = end_value(&mut numbers, &inserted, shape);
            let mut high = end_value(&mut numbers, &inserted, shape);
            // Mostly the low end is not above the high end, and now and
            // then the ends are as they come.
            if at % 10 != 0 && compare(&low, &high) == Ordering::Greater {
                std::mem::swap(&mut low, &mut high);
            }
            let (low, high) = (end(low_kind, low), end(high_kind, high));
            let mut query = Query::new(shape.indexed)
                .low(low.clone())
                .high(high.clone());
            // All columns, or some of them in an order from the seed,
            // with or without the indexed one.
            let mut wanted = shape.columns.clone();
            if numbers.below(3) != 0 {
                for last in (1..wanted.len()).rev() {
                    wanted.swap(last, numbers.below(last as u64 + 1) as usize);
                }
                wanted.truncate(numbers.below(wanted.len() as u64) as usize + 1);
                query = query.columns(wanted.iter().map(|&at| name_of(at)));
            }
            let rows = table.select(&query).expect("select");
            let expected = expected(&inserted, shape, &low, &high, &wanted);
            assert_eq!(rows.len(), expected.len(), "{query:?}");
            for (row, expected) in rows.iter().zip(&expected) {
                assert_eq!(row, expected, "{query:?}");
            }
            if !rows.is_empty() {
                with_rows += 1;
                kinds_seen[low_kind][high_kind] = true;
            }
        }
        // The test asked what it says: each kind of end had rows to find.
        assert_eq!(kinds_seen, [[true; 3]; 3], "{name}");
        assert!(with_rows > RANGES / 2, "{name}: {with_rows}");
    }

    // A query of the whole projection opens every column file of it, so
    // this is the number of column files of the `int` projection. The
    // rows came in ascending order of the id: all but the rows of the
    // open buckets are in files.
    let (whole, files_of_by_id, _) = read_by(&table, &Query::new("id"));
    assert_eq!(whole.len(), inserted.len());
    let full_buckets = (inserted.len() / BUCKET_ROWS) as u64;
    assert!(files_of_by_id > full_buckets - MAX_OPEN_BUCKETS as u64);
    assert!(files_of_by_id <= full_buckets);
    assert!(files_of_by_id < table.counts().column_files);

    // A narrow range on the `int` projection, in the middle of the ids:
    // it opens fewer than a tenth of the column files of the projection.
    let id_of = |row: usize| inserted[row].1[0].clone();
    let narrow = Query::new("id")
        .low(End::Included(id_of(ROWS / 2)))
        .high(End::Included(id_of(ROWS / 2 + 150)));
    let (rows, files, bytes_of_all_columns) = read_by(&table, &narrow);
    assert!(rows.len() > 150, "{}", rows.len());
    assert!(files >= 1);
    assert!(
        files * 10 < files_of_by_id,
        "{files} of {files_of_by_id} files"
    );

    // The same range for 2 of the 29 columns reads fewer than a fifth of
    // the bytes that it reads for all columns, from the same files.
    let two_columns = narrow.columns(["c07", "c15"]);
    let (two, files_of_two, bytes_of_two_columns) = read_by(&table, &two_columns);
    assert_eq!(files_of_two, files);
    assert_eq!(two.len(), rows.len());
    for (two, all) in two.iter().zip(&rows) {
        assert_eq!(two.number, all.number);
        assert_eq!(two.values, [all.values[7].clone(), all.values[15].clone()]);
    }
    assert!(bytes_of_two_columns > 0);
    assert!(
        bytes_of_two_columns * 5 < bytes_of_all_columns,
        "{bytes_of_two_columns} of {bytes_of_all_columns} bytes"
    );
    table.close().expect("close");
}
