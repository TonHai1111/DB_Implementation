//! End to end: queries with conditions on a table with three projections,
//! one indexed on an `int`, one on a `float` and one on a `text` column,
//! checked against a list the test keeps of its own.
//!
//! Every projection has an `int`, a `float` and a `text` column, and the
//! columns that are not indexed have missing values. Some thousands of
//! rows from a fixed seed are inserted. Many queries from the seed are
//! asked of each projection: with a range and one condition, with a range
//! and two conditions, and with conditions and no range, with each of the
//! five comparisons, on any column of the projection. The row numbers, the
//! values and the order of every answer are checked. A query whose
//! condition no row passes reads fewer column bytes than the same query
//! without the condition. Deletes with conditions delete exactly the rows
//! the list expects.

use std::cmp::Ordering;

use pli_columnar::{
    ColumnType, Comparison, Description, End, Options, Projection, Query, Row, Table, TableColumn,
    Value,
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

const ROWS: usize = 3000;
const BUCKET_ROWS: usize = 50;
const MAX_OPEN_BUCKETS: usize = 6;
/// The queries of each of the three kinds that are asked of each
/// projection. A fifth as many are asked again after the deletes, and
/// again after a close and an open.
const QUERIES: usize = 150;

const COMPARISONS: [Comparison; 5] = [
    Comparison::Equal,
    Comparison::Less,
    Comparison::LessOrEqual,
    Comparison::Greater,
    Comparison::GreaterOrEqual,
];

/// The columns of the table, in its order: four for each projection.
const COLUMNS: [(&str, ColumnType); 12] = [
    ("id", ColumnType::Int),
    ("count", ColumnType::Int),
    ("weight", ColumnType::Float),
    ("tag", ColumnType::Text),
    ("fare", ColumnType::Float),
    ("distance", ColumnType::Float),
    ("passengers", ColumnType::Int),
    ("zone", ColumnType::Text),
    ("vendor", ColumnType::Text),
    ("rating", ColumnType::Int),
    ("tip", ColumnType::Float),
    ("note", ColumnType::Text),
];

/// A projection as the test sees it: its name, its columns as positions
/// in the table, in its order, and the position in the table of the
/// indexed one.
struct Shape {
    name: &'static str,
    columns: [usize; 4],
    indexed_at: usize,
}

const SHAPES: [Shape; 3] = [
    Shape {
        name: "by_id",
        columns: [0, 1, 2, 3],
        indexed_at: 0,
    },
    Shape {
        name: "by_distance",
        // The indexed column is not the first of its projection.
        columns: [4, 5, 6, 7],
        indexed_at: 5,
    },
    Shape {
        name: "by_vendor",
        columns: [8, 9, 10, 11],
        indexed_at: 8,
    },
];

fn description() -> Description {
    let columns = COLUMNS.map(|(name, column_type)| TableColumn::new(name, column_type));
    let projections = SHAPES.each_ref().map(|shape| {
        let names = shape.columns.map(|at| COLUMNS[at].0);
        Projection::new(shape.name, names, COLUMNS[shape.indexed_at].0)
    });
    Description::new(columns, projections).expect("a description")
}

/// A value of a column that is not indexed, from a small set, so that many
/// rows have equal ones: about one in six is missing, and a `float` is
/// `-0.0` now and then.
fn other_value(numbers: &mut Numbers, column_type: ColumnType) -> Value {
    if numbers.below(6) == 0 {
        return Value::Missing;
    }
    match column_type {
        ColumnType::Int => Value::Int(numbers.below(12) as i64 - 3),
        ColumnType::Float => Value::Float(match numbers.below(14) {
            0 => -0.0,
            step => (step as f64 - 6.0) * 0.5,
        }),
        ColumnType::Text => Value::Text(match numbers.below(10) {
            0 => String::new(),
            1 => "T1".to_string(),
            tag => format!("t{tag}"),
        }),
    }
}

/// One row with the id `id`. The other two indexed values are from small
/// sets, so many rows have equal ones.
fn random_row(numbers: &mut Numbers, id: i64) -> Vec<Value> {
    (0..COLUMNS.len())
        .map(|at| match at {
            0 => Value::Int(id),
            5 => Value::Float((numbers.below(200) as f64 - 100.0) * 0.25),
            8 => Value::Text(format!("vendor {:02}", numbers.below(40))),
            at => other_value(numbers, COLUMNS[at].1),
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

/// What a query asks, as the test sees it.
struct Asked<'a> {
    shape: &'a Shape,
    low: End,
    high: End,
    conditions: Vec<Condition>,
    /// The columns of the answer as positions in the table. `None` is all
    /// columns of the projection in their order.
    wanted: Option<Vec<usize>>,
}

impl Asked<'_> {
    /// The query for the table.
    fn query(&self) -> Query {
        let mut query = Query::new(COLUMNS[self.shape.indexed_at].0)
            .low(self.low.clone())
            .high(self.high.clone());
        if let Some(wanted) = &self.wanted {
            query = query.columns(wanted.iter().map(|&at| COLUMNS[at].0));
        }
        for condition in &self.conditions {
            let name = COLUMNS[condition.at].0;
            query = query.condition(name, condition.comparison, condition.value.clone());
        }
        query
    }

    /// Whether the row with the values `values` is asked for.
    fn takes(&self, values: &[Value]) -> bool {
        in_range(&values[self.shape.indexed_at], &self.low, &self.high)
            && self.conditions.iter().all(|one| one.passes(values))
    }

    /// What `select` must give, from the list of the rows of the table:
    /// the rows that are asked for, sorted by the indexed value and then
    /// by the row number, with the wanted columns.
    fn expected(&self, list: &[(u64, Vec<Value>)]) -> Vec<Row> {
        let indexed_at = self.shape.indexed_at;
        let mut rows: Vec<&(u64, Vec<Value>)> = list
            .iter()
            .filter(|(_, values)| self.takes(values))
            .collect();
        rows.sort_by(|one, other| {
            compare(&one.1[indexed_at], &other.1[indexed_at]).then(one.0.cmp(&other.0))
        });
        let all = self.shape.columns.to_vec();
        let wanted = self.wanted.as_ref().unwrap_or(&all);
        rows.into_iter()
            .map(|(number, values)| Row {
                number: *number,
                values: wanted.iter().map(|&at| values[at].clone()).collect(),
            })
            .collect()
    }
}

/// A value of the column at `at` of the table, for an end of a range or
/// for a condition: that of a row, or now and then one that no row has.
fn value_of_column(numbers: &mut Numbers, list: &[(u64, Vec<Value>)], at: usize) -> Value {
    let value = loop {
        let row = &list[numbers.below(list.len() as u64) as usize];
        if row.1[at] != Value::Missing {
            break row.1[at].clone();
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

/// A range of the indexed column of `shape` from the seed, with at least
/// one end that is not open.
fn range(numbers: &mut Numbers, list: &[(u64, Vec<Value>)], shape: &Shape) -> (End, End) {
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
    let (mut low_kind, high_kind) = (numbers.below(3), numbers.below(3));
    if low_kind == 0 && high_kind == 0 {
        low_kind = 1;
    }
    (end(low_kind, low), end(high_kind, high))
}

/// A condition from the seed with the comparison `comparison`, on any
/// column of `shape`, the indexed one too.
fn condition(
    numbers: &mut Numbers,
    list: &[(u64, Vec<Value>)],
    shape: &Shape,
    comparison: Comparison,
) -> Condition {
    let at = shape.columns[numbers.below(4) as usize];
    Condition {
        at,
        comparison,
        value: value_of_column(numbers, list, at),
    }
}

/// All columns of `shape`, or some of them in an order from the seed.
fn wanted(numbers: &mut Numbers, shape: &Shape) -> Option<Vec<usize>> {
    if numbers.below(3) == 0 {
        return None;
    }
    let mut wanted = shape.columns.to_vec();
    for last in (1..wanted.len()).rev() {
        wanted.swap(last, numbers.below(last as u64 + 1) as usize);
    }
    wanted.truncate(numbers.below(wanted.len() as u64) as usize + 1);
    Some(wanted)
}

/// Asks the table and checks the answer against the list: row numbers,
/// values and order. Returns the number of rows of the answer.
fn check(table: &Table, list: &[(u64, Vec<Value>)], asked: &Asked) -> usize {
    let query = asked.query();
    let rows = table.select(&query).expect("select");
    let expected = asked.expected(list);
    assert_eq!(rows.len(), expected.len(), "{query:?}");
    for (row, expected) in rows.iter().zip(&expected) {
        assert_eq!(row, expected, "{query:?}");
    }
    rows.len()
}

/// `queries` queries of each of the three kinds on every projection, each
/// checked against the list. With `strict`, every comparison of every
/// kind must have had rows to find on every projection, on a column of
/// every type.
fn check_queries(
    table: &Table,
    list: &[(u64, Vec<Value>)],
    numbers: &mut Numbers,
    queries: usize,
    strict: bool,
) {
    for shape in &SHAPES {
        // The kinds: a range and one condition, a range and two
        // conditions, and conditions and no range.
        for kind in 0..3 {
            let mut with_rows = [0; 5];
            let mut types_seen = [[false; 3]; 5];
            for at in 0..queries {
                let (low, high) = match kind {
                    2 => (End::Open, End::Open),
                    _ => range(numbers, list, shape),
                };
                // Every comparison in turn, and for two conditions every
                // pair of comparisons.
                let mut comparisons = vec![at % 5];
                match kind {
                    0 => {}
                    1 => comparisons.push(at / 5 % 5),
                    _ => comparisons
                        .extend((0..numbers.below(3)).map(|more| (at / 5 + more as usize) % 5)),
                }
                let conditions: Vec<Condition> = comparisons
                    .iter()
                    .map(|&which| condition(numbers, list, shape, COMPARISONS[which]))
                    .collect();
                let asked = Asked {
                    shape,
                    low,
                    high,
                    conditions,
                    wanted: wanted(numbers, shape),
                };
                if check(table, list, &asked) > 0 {
                    for (which, condition) in comparisons.iter().zip(&asked.conditions) {
                        with_rows[*which] += 1;
                        let column_type = match COLUMNS[condition.at].1 {
                            ColumnType::Int => 0,
                            ColumnType::Float => 1,
                            ColumnType::Text => 2,
                        };
                        types_seen[*which][column_type] = true;
                    }
                }
            }
            if strict {
                // The test asked what it says: every comparison had rows
                // to find.
                for count in with_rows {
                    assert!(count >= 5, "{}, kind {kind}: {with_rows:?}", shape.name);
                }
                assert_eq!(types_seen, [[true; 3]; 5], "{}, kind {kind}", shape.name);
            }
        }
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

/// Every projection of the table, whole, equals the list.
fn check_whole(table: &Table, list: &[(u64, Vec<Value>)]) {
    for shape in &SHAPES {
        let asked = Asked {
            shape,
            low: End::Open,
            high: End::Open,
            conditions: Vec::new(),
            wanted: None,
        };
        assert_eq!(check(table, list, &asked), list.len(), "{}", shape.name);
        let rows = table.rows_of(shape.name).expect("rows");
        assert_eq!(rows, asked.expected(list), "{}", shape.name);
    }
}

#[test]
fn queries_with_conditions_on_three_projections_equal_a_list() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let options = Options {
        bucket_rows: BUCKET_ROWS,
        max_open_buckets: MAX_OPEN_BUCKETS,
        ..Options::default()
    };
    let table = Table::create_with(folder.path(), description(), options).expect("create");

    // The rows, in ascending order of the id: some ids are there several
    // times, and some not at all.
    let mut numbers = Numbers(0xC0_4D17_1045);
    let mut list: Vec<(u64, Vec<Value>)> = Vec::new();
    let mut id = -500;
    while list.len() < ROWS {
        let rows: Vec<Vec<Value>> = (0..numbers.below(30) + 1)
            .map(|_| {
                id += numbers.below(3) as i64;
                random_row(&mut numbers, id)
            })
            .collect();
        let given = table.insert_rows(&rows).expect("insert rows");
        for (number, values) in given.into_iter().zip(rows) {
            assert_eq!(number, list.len() as u64 + 1);
            list.push((number, values));
        }
    }
    // Rows are in column files, and the list has missing values.
    assert!(table.counts().column_files > 30);
    let missing = list
        .iter()
        .flat_map(|(_, values)| values)
        .filter(|value| **value == Value::Missing)
        .count();
    assert!(missing > ROWS, "{missing}");
    check_whole(&table, &list);

    check_queries(&table, &list, &mut numbers, QUERIES, true);

    // A query whose condition no row passes reads fewer column bytes than
    // the same query without the condition, from the same files: of a
    // file it reads the indexed column and the column of the condition,
    // and not the row numbers and the columns of the answer. On every
    // projection, with a range and with none.
    for shape in &SHAPES {
        let (low, high) = loop {
            let (low, high) = range(&mut numbers, &list, shape);
            let in_it =
                |(_, values): &&(u64, Vec<Value>)| in_range(&values[shape.indexed_at], &low, &high);
            if list.iter().filter(in_it).count() > 100 {
                break (low, high);
            }
        };
        for (low, high) in [(low, high), (End::Open, End::Open)] {
            let without = Query::new(COLUMNS[shape.indexed_at].0).low(low).high(high);
            // No row has a value this high in the `int` column that is
            // not indexed, or this low in the indexed one.
            let with = match shape.indexed_at {
                0 => without
                    .clone()
                    .condition("count", Comparison::Greater, Value::Int(1_000_000)),
                5 => without.clone().condition(
                    "passengers",
                    Comparison::GreaterOrEqual,
                    Value::Int(1_000_000),
                ),
                _ => without.clone().condition(
                    "vendor",
                    Comparison::Less,
                    Value::Text(String::new()),
                ),
            };
            let (rows, files, bytes) = read_by(&table, &without);
            assert!(rows.len() > 100, "{}", shape.name);
            let (none, files_of_none, bytes_of_none) = read_by(&table, &with);
            assert_eq!(none, [], "{with:?}");
            assert!(files > 0, "{}", shape.name);
            assert_eq!(files_of_none, files, "{with:?}");
            assert!(bytes_of_none > 0, "{with:?}");
            assert!(
                bytes_of_none < bytes,
                "{with:?}: {bytes_of_none} of {bytes} bytes"
            );
        }
    }

    // Deletes with conditions, on every projection: with a range and one
    // condition, with a range and two, and with conditions and no range.
    // Each deletes exactly the rows the list expects, from every
    // projection.
    let mut deleted = 0;
    for shape in &SHAPES {
        for kind in 0..3 {
            // A delete that deletes some rows and not most of them.
            let asked = loop {
                let (low, high) = match kind {
                    2 => (End::Open, End::Open),
                    _ => range(&mut numbers, &list, shape),
                };
                let conditions: Vec<Condition> = (0..=kind.min(1))
                    .map(|_| {
                        let which = numbers.below(5) as usize;
                        condition(&mut numbers, &list, shape, COMPARISONS[which])
                    })
                    .collect();
                let asked = Asked {
                    shape,
                    low,
                    high,
                    conditions,
                    wanted: None,
                };
                let count = list
                    .iter()
                    .filter(|(_, values)| asked.takes(values))
                    .count();
                if count > 0 && count < list.len() / 8 {
                    break asked;
                }
            };
            let query = asked.query();
            let expected = list
                .iter()
                .filter(|(_, values)| asked.takes(values))
                .count();
            assert_eq!(
                table.delete(&query).expect("delete"),
                expected as u64,
                "{query:?}"
            );
            list.retain(|(_, values)| !asked.takes(values));
            deleted += expected as u64;
            assert_eq!(table.counts().deleted_rows, deleted);
            check_whole(&table, &list);
            // The same delete again deletes nothing.
            assert_eq!(table.delete(&query).expect("delete"), 0, "{query:?}");
            assert_eq!(table.select(&query).expect("select"), [], "{query:?}");
        }
    }
    assert!(deleted >= 9);
    assert!(list.len() > ROWS / 4, "{}", list.len());

    // Queries with conditions leave the deleted rows out, before and
    // after a close.
    check_queries(&table, &list, &mut numbers, QUERIES / 5, false);
    table.close().expect("close");
    let table = Table::open_with(folder.path(), options).expect("open");
    check_whole(&table, &list);
    check_queries(&table, &list, &mut numbers, QUERIES / 5, false);
    table.close().expect("close");
}
