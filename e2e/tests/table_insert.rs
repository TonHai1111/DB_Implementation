//! End to end: rows are inserted into a table with three projections, one
//! indexed on an `int`, one on a `float` and one on a `text` column, and
//! every projection read whole equals the rows that were inserted.
//!
//! The rows come from a fixed seed. Many of them have equal indexed
//! values, and some have missing values in the columns that are not
//! indexed. The buckets are small, so most rows are in column files, and a
//! projection has several open buckets.

use std::cmp::Ordering;
use std::fs;
use std::path::Path;

use pli_columnar::{
    ColumnType, Counts, Description, Error, Options, Projection, Row, Table, TableColumn, Value,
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

/// The rows that are inserted, or a few more: the last list may go past.
const ROWS: usize = 6000;
const BUCKET_ROWS: usize = 64;
const MAX_OPEN_BUCKETS: usize = 8;

/// The columns of a projection, as positions in the table, and the place
/// of the indexed one among them.
const PROJECTIONS: [(&str, &[usize], usize); 3] = [
    ("by_id", &[0, 3], 0),
    ("by_distance", &[4, 1], 1),
    ("by_vendor", &[2, 5], 0),
];

fn description() -> Description {
    Description::new(
        [
            TableColumn::new("id", ColumnType::Int),
            TableColumn::new("distance", ColumnType::Float),
            TableColumn::new("vendor", ColumnType::Text),
            TableColumn::new("passengers", ColumnType::Int),
            TableColumn::new("amount", ColumnType::Float),
            TableColumn::new("comment", ColumnType::Text),
        ],
        [
            Projection::new("by_id", ["id", "passengers"], "id"),
            Projection::new("by_distance", ["amount", "distance"], "distance"),
            Projection::new("by_vendor", ["vendor", "comment"], "vendor"),
        ],
    )
    .expect("a description")
}

/// One row: the indexed values are from small sets, so many rows have
/// equal ones, and about one value in five of the other columns is
/// missing.
fn random_row(numbers: &mut Numbers) -> Vec<Value> {
    let id = numbers.below(400) as i64 - 200;
    let distance = match numbers.below(300) {
        0 => f64::INFINITY,
        1 => f64::NEG_INFINITY,
        2 => -0.0,
        3 => 0.0,
        step => (step as f64 - 150.0) * 0.25,
    };
    let vendor = match numbers.below(60) {
        0 => String::new(),
        vendor => format!("vendor {vendor}"),
    };
    let passengers = match numbers.below(5) {
        0 => Value::Missing,
        _ => Value::Int(numbers.below(9) as i64),
    };
    let amount = match numbers.below(5) {
        0 => Value::Missing,
        _ => Value::Float(numbers.below(10_000) as f64 / 100.0),
    };
    let comment = match numbers.below(5) {
        0 => Value::Missing,
        1 => Value::Text(String::new()),
        _ => Value::Text(format!("comment {}", numbers.below(1000))),
    };
    vec![
        Value::Int(id),
        Value::Float(distance),
        Value::Text(vendor),
        passengers,
        amount,
        comment,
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

/// What `rows_of` must give for a projection: its columns of the inserted
/// rows, sorted by the indexed value and then by the row number.
fn expected(inserted: &[(u64, Vec<Value>)], columns: &[usize], indexed: usize) -> Vec<Row> {
    let mut rows: Vec<Row> = inserted
        .iter()
        .map(|(number, values)| Row {
            number: *number,
            values: columns.iter().map(|&at| values[at].clone()).collect(),
        })
        .collect();
    rows.sort_by(|one, other| {
        compare(&one.values[indexed], &other.values[indexed]).then(one.number.cmp(&other.number))
    });
    rows
}

/// Checks every projection of the table against the inserted rows.
fn check(table: &Table, inserted: &[(u64, Vec<Value>)]) {
    for (name, columns, indexed) in PROJECTIONS {
        let rows = table.rows_of(name).expect("the rows of a projection");
        let expected = expected(inserted, columns, indexed);
        assert_eq!(rows.len(), expected.len(), "{name}");
        for (row, expected) in rows.iter().zip(&expected) {
            assert_eq!(row, expected, "{name}");
        }
        // An indexed `-0.0` comes back as `0.0`.
        for row in &rows {
            if let Value::Float(value) = row.values[indexed] {
                assert!(value != 0.0 || value.is_sign_positive(), "{name}");
            }
        }
    }
}

/// The names of the files in the folder, sorted.
fn names(folder: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(folder)
        .expect("read the folder")
        .map(|entry| {
            let entry = entry.expect("an entry");
            entry.file_name().into_string().expect("a name")
        })
        .collect();
    names.sort();
    names
}

/// The rows of every projection, the counts and the files of the folder.
fn everything(table: &Table, folder: &Path) -> (Vec<Vec<Row>>, Counts, Vec<String>) {
    let rows = PROJECTIONS
        .map(|(name, _, _)| table.rows_of(name).expect("the rows of a projection"))
        .to_vec();
    (rows, table.counts(), names(folder))
}

#[test]
fn every_projection_read_whole_equals_the_inserted_rows() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let options = Options {
        bucket_rows: BUCKET_ROWS,
        max_open_buckets: MAX_OPEN_BUCKETS,
        ..Options::default()
    };
    let table = Table::create_with(folder.path(), description(), options).expect("create");

    let mut numbers = Numbers(0x7AB1E);
    let mut inserted: Vec<(u64, Vec<Value>)> = Vec::new();
    while inserted.len() < ROWS {
        // One row, or a list of up to 40 rows.
        if numbers.below(2) == 0 {
            let values = random_row(&mut numbers);
            let number = table.insert(&values).expect("insert");
            assert_eq!(number, inserted.len() as u64 + 1);
            inserted.push((number, values));
        } else {
            let rows: Vec<Vec<Value>> = (0..numbers.below(40) + 1)
                .map(|_| random_row(&mut numbers))
                .collect();
            let given = table.insert_rows(&rows).expect("insert rows");
            assert_eq!(given.len(), rows.len());
            for (number, values) in given.into_iter().zip(rows) {
                assert_eq!(number, inserted.len() as u64 + 1);
                inserted.push((number, values));
            }
        }
        // On the way too, now and then.
        if numbers.below(100) == 0 {
            check(&table, &inserted);
        }
    }
    check(&table, &inserted);

    // The rows were inserted with equal indexed values and with missing
    // values, as the test says.
    let by_id = table.rows_of("by_id").expect("the rows of a projection");
    assert!(by_id
        .windows(2)
        .any(|pair| pair[0].values[0] == pair[1].values[0]));
    assert!(by_id.iter().any(|row| row.values[1] == Value::Missing));

    // The table has written column files: most of the rows of every
    // projection are in them, and each is a file `columns-` and a number.
    let files = table.counts().column_files;
    let full_buckets = (inserted.len() / BUCKET_ROWS) as u64;
    assert!(
        files > 3 * (full_buckets - MAX_OPEN_BUCKETS as u64),
        "{files}"
    );
    assert!(files <= 3 * full_buckets, "{files}");
    let column_files: Vec<String> = names(folder.path())
        .into_iter()
        .filter(|name| name.starts_with("columns-"))
        .collect();
    assert_eq!(column_files.len() as u64, files);
    assert_eq!(column_files[0], "columns-000001");
    assert_eq!(
        column_files.last().expect("a file"),
        &format!("columns-{files:06}")
    );

    // Each kind of refused row is refused with its message and changes
    // nothing.
    let good = random_row(&mut numbers);
    let mut fewer = good.clone();
    fewer.pop();
    let mut wrong_type = good.clone();
    wrong_type[3] = Value::Text("two".to_string());
    let mut missing_indexed = good.clone();
    missing_indexed[2] = Value::Missing;
    let mut not_a_number = good.clone();
    not_a_number[1] = Value::Float(f64::NAN);
    let refused = [
        (fewer, "the row has 5 values, and the table has 6 columns"),
        (
            wrong_type,
            "the column \"passengers\" is of the type int, and its value is of the type text",
        ),
        (
            missing_indexed,
            "the column \"vendor\" is indexed, and its value is missing",
        ),
        (
            not_a_number,
            "the value of the column \"distance\" is \"not a number\"",
        ),
    ];
    let before = everything(&table, folder.path());
    for (values, message) in refused {
        let error = table.insert(&values).expect_err("a refused row");
        assert!(matches!(error, Error::Row(_)), "{error:?}");
        assert_eq!(error.to_string(), format!("the row is refused: {message}"));
        assert_eq!(everything(&table, folder.path()), before);

        let error = table
            .insert_rows(&[good.clone(), values, good.clone()])
            .expect_err("a refused row");
        assert!(
            matches!(error, Error::RowOfList { row: 2, .. }),
            "{error:?}"
        );
        assert_eq!(
            error.to_string(),
            format!("row 2 of the list is refused: {message}")
        );
        assert_eq!(everything(&table, folder.path()), before);
    }
    check(&table, &inserted);

    // The next row gets the next row number: a refused row took none.
    let number = table.insert(&good).expect("insert");
    assert_eq!(number, inserted.len() as u64 + 1);
    inserted.push((number, good));
    check(&table, &inserted);
    table.close().expect("close");
}
