//! End to end: a count, a sum, the lowest, the highest and the average
//! over the rows of queries on a table with three projections, checked
//! against a direct computation on a list the test keeps of its own.
//!
//! One projection has 29 columns and is indexed on an `int`, one is
//! indexed on a `float` and one on a `text` column, and each has `int`,
//! `float` and `text` columns that are not indexed, with missing values.
//! Some thousands of rows from a fixed seed are inserted, and some of
//! them are deleted. For many ranges from the seed, with and without a
//! condition, the test asks for all six of columns of every type they
//! take, and checks each value against its own computation, a `float`
//! bit for bit. A `Count` over a range of the projection of 29 columns
//! reads fewer than a fifth of the column bytes that a `select` of all
//! columns reads for the same range.

use std::cmp::Ordering;

use pli_columnar::{
    Aggregate, ColumnType, Comparison, Description, End, Options, Projection, Query, Table,
    TableColumn, Value,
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

const ROWS: usize = 4000;
const BUCKET_ROWS: usize = 50;
const MAX_OPEN_BUCKETS: usize = 6;
/// The ranges that are asked of each projection, each with and without a
/// condition.
const RANGES: usize = 120;

const COMPARISONS: [Comparison; 5] = [
    Comparison::Equal,
    Comparison::Less,
    Comparison::LessOrEqual,
    Comparison::Greater,
    Comparison::GreaterOrEqual,
];

/// The columns of the projection indexed on the `int`: `id` and 28 more.
const WIDE: usize = 29;
/// The columns of the table: the 29, then four of the projection indexed
/// on `distance`, then four of the one indexed on `vendor`.
const COLUMNS: usize = WIDE + 8;
const DISTANCE: usize = WIDE + 1;
const VENDOR: usize = WIDE + 4;

/// The type of the column at `at` of the table.
fn type_of(at: usize) -> ColumnType {
    match at {
        0 => ColumnType::Int,
        at if at < WIDE => [ColumnType::Int, ColumnType::Float, ColumnType::Text][at % 3],
        at => [
            // `fare`, `distance`, `passengers` and `zone`.
            ColumnType::Float,
            ColumnType::Float,
            ColumnType::Int,
            ColumnType::Text,
            // `vendor`, `rating`, `tip` and `note`.
            ColumnType::Text,
            ColumnType::Int,
            ColumnType::Float,
            ColumnType::Text,
        ][at - WIDE],
    }
}

/// The name of the column at `at` of the table.
fn name_of(at: usize) -> String {
    const NARROW: [&str; 8] = [
        "fare",
        "distance",
        "passengers",
        "zone",
        "vendor",
        "rating",
        "tip",
        "note",
    ];
    match at {
        0 => "id".to_string(),
        at if at < WIDE => format!("c{at:02}"),
        at => NARROW[at - WIDE].to_string(),
    }
}

/// A projection as the test sees it: its name, its columns as positions
/// in the table, in its order, and the position in the table of the
/// indexed one.
struct Shape {
    name: &'static str,
    columns: Vec<usize>,
    indexed_at: usize,
}

fn shapes() -> [Shape; 3] {
    [
        Shape {
            name: "by_id",
            columns: (0..WIDE).collect(),
            indexed_at: 0,
        },
        Shape {
            name: "by_distance",
            // The indexed column is not the first of its projection.
            columns: (WIDE..WIDE + 4).collect(),
            indexed_at: DISTANCE,
        },
        Shape {
            name: "by_vendor",
            columns: (WIDE + 4..COLUMNS).collect(),
            indexed_at: VENDOR,
        },
    ]
}

fn description() -> Description {
    let columns: Vec<TableColumn> = (0..COLUMNS)
        .map(|at| TableColumn::new(name_of(at), type_of(at)))
        .collect();
    let projections = shapes().map(|shape| {
        let names: Vec<String> = shape.columns.iter().map(|&at| name_of(at)).collect();
        Projection::new(shape.name, names, name_of(shape.indexed_at))
    });
    Description::new(columns, projections).expect("a description")
}

/// A value of a column that is not indexed: about one in six is missing.
/// A `float` has a fraction that is not exact in binary, so the order of
/// an addition shows in its bits, and it is `-0.0` or `0.0` now and then.
fn other_value(numbers: &mut Numbers, column_type: ColumnType) -> Value {
    if numbers.below(6) == 0 {
        return Value::Missing;
    }
    match column_type {
        ColumnType::Int => Value::Int(numbers.below(2_000_000) as i64 - 1_000_000),
        ColumnType::Float => Value::Float(match numbers.below(40) {
            0 => -0.0,
            1 => 0.0,
            2 => 1e17,
            3 => -1e17,
            _ => (numbers.below(200_000) as f64 - 100_000.0) * 0.1,
        }),
        ColumnType::Text => Value::Text(match numbers.below(30) {
            0 => String::new(),
            1 => "Text".to_string(),
            _ => format!("text {}", numbers.below(500)),
        }),
    }
}

/// One row with the id `id`. The other two indexed values are from small
/// sets, so many rows have equal ones.
fn random_row(numbers: &mut Numbers, id: i64) -> Vec<Value> {
    (0..COLUMNS)
        .map(|at| match at {
            0 => Value::Int(id),
            DISTANCE => Value::Float((numbers.below(300) as f64 - 150.0) * 0.3),
            VENDOR => Value::Text(format!("vendor {:02}", numbers.below(60))),
            at => other_value(numbers, type_of(at)),
        })
        .collect()
}

/// The order of two values of one type, as a column of that type orders
/// them: an `int` and a `float` by value, and a `text` by its bytes.
fn compare(one: &Value, other: &Value) -> Ordering {
    match (one, other) {
        (Value::Int(one), Value::Int(other)) => one.cmp(other),
        (Value::Float(one), Value::Float(other)) => {
            one.partial_cmp(other).expect("no value is not a number")
        }
        (Value::Text(one), Value::Text(other)) => one.as_bytes().cmp(other.as_bytes()),
        _ => panic!("two values of one type"),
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

/// One condition as the test sees it: the position in the table of its
/// column, the comparison and the value.
#[derive(Debug, Clone)]
struct Condition {
    at: usize,
    comparison: Comparison,
    value: Value,
}

impl Condition {
    /// Whether a row with the values `values` passes the condition. A
    /// missing value passes none.
    fn passes(&self, values: &[Value]) -> bool {
        if values[self.at] == Value::Missing {
            return false;
        }
        let ordering = compare(&values[self.at], &self.value);
        match self.comparison {
            Comparison::Equal => ordering == Ordering::Equal,
            Comparison::Less => ordering == Ordering::Less,
            Comparison::LessOrEqual => ordering != Ordering::Greater,
            Comparison::Greater => ordering == Ordering::Greater,
            Comparison::GreaterOrEqual => ordering != Ordering::Less,
        }
    }
}

/// A row of the list of the test: its row number, its values, and
/// whether it was deleted.
struct Listed {
    number: u64,
    values: Vec<Value>,
    deleted: bool,
}

/// The rows of the list that a query on `shape` selects, in the order of
/// its answer: by the indexed value and then by the row number.
fn selected<'a>(
    list: &'a [Listed],
    shape: &Shape,
    (low, high): (&End, &End),
    condition: Option<&Condition>,
) -> Vec<&'a Listed> {
    let indexed_at = shape.indexed_at;
    let mut rows: Vec<&Listed> = list
        .iter()
        .filter(|row| !row.deleted)
        .filter(|row| in_range(&row.values[indexed_at], low, high))
        .filter(|row| condition.is_none_or(|one| one.passes(&row.values)))
        .collect();
    rows.sort_by(|one, other| {
        compare(&one.values[indexed_at], &other.values[indexed_at])
            .then(one.number.cmp(&other.number))
    });
    rows
}

/// What to ask of the column at `at` of the table: all six, or the four
/// a `text` column takes.
fn asked_of(at: usize) -> Vec<Aggregate> {
    let name = || name_of(at);
    let mut list = vec![
        Aggregate::Count,
        Aggregate::CountOf(name()),
        Aggregate::Min(name()),
        Aggregate::Max(name()),
    ];
    if type_of(at) != ColumnType::Text {
        list.push(Aggregate::Sum(name()));
        list.push(Aggregate::Avg(name()));
    }
    list
}

/// What `asked_of(at)` must give over `rows`, computed here: the values
/// of the column in the order of the rows, without the missing ones.
fn computed(rows: &[&Listed], at: usize) -> Vec<Value> {
    let values: Vec<&Value> = rows
        .iter()
        .map(|row| &row.values[at])
        .filter(|value| **value != Value::Missing)
        .collect();
    // Of values that compare as equal, the first is the lowest and the
    // first is the highest.
    let mut lowest: Option<&Value> = None;
    let mut highest: Option<&Value> = None;
    for &value in &values {
        if lowest.is_none_or(|lowest| compare(value, lowest) == Ordering::Less) {
            lowest = Some(value);
        }
        if highest.is_none_or(|highest| compare(value, highest) == Ordering::Greater) {
            highest = Some(value);
        }
    }
    let or_missing = |value: Option<&Value>| value.cloned().unwrap_or(Value::Missing);
    let mut all = vec![
        Value::Int(rows.len() as i64),
        Value::Int(values.len() as i64),
        or_missing(lowest),
        or_missing(highest),
    ];
    let count = values.len() as f64;
    match type_of(at) {
        ColumnType::Text => {}
        _ if values.is_empty() => all.extend([Value::Missing, Value::Missing]),
        ColumnType::Int => {
            let mut sum: i64 = 0;
            for value in &values {
                match value {
                    Value::Int(number) => sum += number,
                    other => panic!("{other:?} in an int column"),
                }
            }
            all.extend([Value::Int(sum), Value::Float(sum as f64 / count)]);
        }
        ColumnType::Float => {
            let mut sum: f64 = match values[0] {
                Value::Float(number) => *number,
                other => panic!("{other:?} in a float column"),
            };
            for value in &values[1..] {
                match value {
                    Value::Float(number) => sum += number,
                    other => panic!("{other:?} in a float column"),
                }
            }
            all.extend([Value::Float(sum), Value::Float(sum / count)]);
        }
    }
    all
}

/// Whether two values are the same: two `float` bit for bit.
fn same(one: &Value, other: &Value) -> bool {
    match (one, other) {
        (Value::Float(one), Value::Float(other)) => one.to_bits() == other.to_bits(),
        (one, other) => one == other,
    }
}

/// A value of the column at `at` of the table, for an end of a range or
/// for a condition: that of a row, or now and then one that no row has.
fn value_of_column(numbers: &mut Numbers, list: &[Listed], at: usize) -> Value {
    let value = loop {
        let row = &list[numbers.below(list.len() as u64) as usize];
        if row.values[at] != Value::Missing {
            break row.values[at].clone();
        }
    };
    if numbers.below(5) != 0 {
        return value;
    }
    match value {
        Value::Int(number) => Value::Int(number * 1000 + 7),
        Value::Float(number) => Value::Float(number + 0.125),
        Value::Text(text) => Value::Text(format!("{text}5")),
        Value::Missing => unreachable!("a value"),
    }
}

/// A range of the indexed column of `shape` from the seed.
fn range(numbers: &mut Numbers, list: &[Listed], shape: &Shape) -> (End, End) {
    let mut low = value_of_column(numbers, list, shape.indexed_at);
    let mut high = value_of_column(numbers, list, shape.indexed_at);
    // Mostly the low end is not above the high end.
    if numbers.below(10) != 0 && compare(&low, &high) == Ordering::Greater {
        std::mem::swap(&mut low, &mut high);
    }
    let end = |kind, value| match kind {
        0 => End::Open,
        1 => End::Included(value),
        _ => End::NotIncluded(value),
    };
    (end(numbers.below(3), low), end(numbers.below(3), high))
}

/// The columns of `shape` to compute of: all four of a narrow
/// projection, and of the wide one the indexed column and one of each
/// type from the seed.
fn columns_to_ask(numbers: &mut Numbers, shape: &Shape) -> Vec<usize> {
    if shape.columns.len() < WIDE {
        return shape.columns.clone();
    }
    let mut columns = vec![shape.indexed_at];
    for kind in 0..3 {
        // The columns 1 to 27 are nine of each type; 28 is one more.
        columns.push(1 + kind + 3 * numbers.below(9) as usize);
    }
    columns
}

/// What a call has read from the column files: the bytes.
fn bytes_read_by(table: &Table, read: impl FnOnce()) -> u64 {
    let before = table.counts().column_bytes_read_by_select;
    read();
    table.counts().column_bytes_read_by_select - before
}

#[test]
fn the_six_over_many_ranges_of_three_projections_equal_a_direct_computation() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let options = Options {
        bucket_rows: BUCKET_ROWS,
        max_open_buckets: MAX_OPEN_BUCKETS,
        ..Options::default()
    };
    let table = Table::create_with(folder.path(), description(), options).expect("create");
    let mut numbers = Numbers(0x5EED_0160);

    // The rows, with ids that go up and are equal now and then.
    let mut list: Vec<Listed> = Vec::with_capacity(ROWS);
    let mut id = 0;
    for _ in 0..ROWS {
        id += numbers.below(3) as i64;
        let values = random_row(&mut numbers, id);
        let number = table.insert(&values).expect("insert");
        list.push(Listed {
            number,
            values,
            deleted: false,
        });
    }
    // About one row in eight is deleted, in column files and in open
    // buckets alike.
    let mut to_delete = Vec::new();
    for row in &mut list {
        if numbers.below(8) == 0 {
            row.deleted = true;
            to_delete.push(row.number);
        }
    }
    assert!(to_delete.len() > ROWS / 16);
    assert_eq!(
        table.delete_rows(&to_delete).expect("delete"),
        to_delete.len() as u64
    );
    assert!(table.counts().column_files > 100);

    let shapes = shapes();
    for shape in &shapes {
        // What the ranges of this projection had to show.
        let (mut with_rows, mut with_none, mut with_no_value) = (0, 0, 0);
        let mut floats_added = 0;
        for at in 0..RANGES {
            let (low, high) = range(&mut numbers, &list, shape);
            let comparison = COMPARISONS[at % COMPARISONS.len()];
            let column = shape.columns[numbers.below(shape.columns.len() as u64) as usize];
            let condition = Condition {
                at: column,
                comparison,
                value: value_of_column(&mut numbers, &list, column),
            };
            for condition in [None, Some(&condition)] {
                let mut query = Query::new(name_of(shape.indexed_at))
                    .low(low.clone())
                    .high(high.clone());
                if let Some(one) = condition {
                    query = query.condition(name_of(one.at), one.comparison, one.value.clone());
                }
                let rows = selected(&list, shape, (&low, &high), condition);
                let columns = columns_to_ask(&mut numbers, shape);
                // All of one call, in the order of its list.
                let asked: Vec<Aggregate> = columns.iter().flat_map(|&at| asked_of(at)).collect();
                let expected: Vec<Value> =
                    columns.iter().flat_map(|&at| computed(&rows, at)).collect();
                let values = table.aggregate(&query, &asked).expect("aggregate");
                assert_eq!(values.len(), expected.len(), "{query:?}");
                for ((value, expected), asked) in values.iter().zip(&expected).zip(&asked) {
                    assert!(
                        same(value, expected),
                        "{asked:?} of {query:?}: {value:?} and not {expected:?}"
                    );
                }

                if rows.is_empty() {
                    with_none += 1;
                    assert_eq!(values[0], Value::Int(0));
                } else {
                    with_rows += 1;
                }
                for (asked, value) in asked.iter().zip(&values) {
                    match (asked, value) {
                        (Aggregate::Min(_), Value::Missing) if !rows.is_empty() => {
                            with_no_value += 1;
                        }
                        (Aggregate::Sum(_), Value::Float(_)) if rows.len() > 2 => {
                            floats_added += 1;
                        }
                        _ => {}
                    }
                }
            }
        }
        // The test asked what it says: ranges with rows and with none,
        // rows that all have no value in a column, and sums of floats.
        let name = shape.name;
        assert!(with_rows > RANGES / 2, "{name}: {with_rows}");
        assert!(with_none > 0, "{name}");
        assert!(with_no_value > 0, "{name}");
        assert!(floats_added > RANGES / 4, "{name}: {floats_added}");
    }

    // A range in the middle of the ids of the projection of 29 columns:
    // a count reads fewer than a fifth of the column bytes that a select
    // of all columns reads for it.
    let wide = &shapes[0];
    let id_of = |row: usize| list[row].values[0].clone();
    let (low, high) = (
        End::Included(id_of(ROWS / 2)),
        End::Included(id_of(ROWS / 2 + 300)),
    );
    let query = Query::new("id").low(low.clone()).high(high.clone());
    let expected = selected(&list, wide, (&low, &high), None).len();
    assert!(expected > 200, "{expected}");
    let bytes_of_select = bytes_read_by(&table, || {
        assert_eq!(table.select(&query).expect("select").len(), expected);
    });
    let bytes_of_count = bytes_read_by(&table, || {
        assert_eq!(
            table
                .aggregate(&query, &[Aggregate::Count])
                .expect("aggregate"),
            [Value::Int(expected as i64)]
        );
    });
    assert!(bytes_of_count > 0);
    assert!(
        bytes_of_count * 5 < bytes_of_select,
        "{bytes_of_count} of {bytes_of_select} bytes"
    );
    table.close().expect("close");
}
