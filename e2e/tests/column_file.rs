//! The column file as a table will use it: the rows of one bucket of a
//! projection of 29 columns are written to one file, two of the columns and
//! the row numbers are read back without the other 27, and a column that
//! was damaged on disk is refused by itself while the others are still
//! read.

use std::fs;

use pli_engine::{
    open_column_file, write_column_file, Column, ColumnFileError, ColumnFilePart, ColumnType,
    ColumnValue,
};

/// Numbers from a fixed seed: the same in every run and on every machine.
struct Seeded(u64);

impl Seeded {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 11
    }
}

/// The number of columns of the file.
const COLUMNS: usize = 29;

/// The number of rows of the file.
const ROWS: usize = 4_000;

/// The values of one column as the test keeps them, to compare with.
enum Expected {
    Int(Vec<Option<i64>>),
    Float(Vec<Option<f64>>),
    Text(Vec<Option<String>>),
}

impl Expected {
    fn column(&self) -> Column {
        match self {
            Expected::Int(values) => Column::from_ints(values.iter().copied()),
            Expected::Float(values) => Column::from_floats(values.iter().copied()),
            Expected::Text(values) => Column::from_texts(values.iter().map(Option::as_deref)),
        }
    }

    fn column_type(&self) -> ColumnType {
        match self {
            Expected::Int(_) => ColumnType::Int,
            Expected::Float(_) => ColumnType::Float,
            Expected::Text(_) => ColumnType::Text,
        }
    }

    /// The number of rows with no value.
    fn missing(&self) -> usize {
        match self {
            Expected::Int(values) => values.iter().filter(|value| value.is_none()).count(),
            Expected::Float(values) => values.iter().filter(|value| value.is_none()).count(),
            Expected::Text(values) => values.iter().filter(|value| value.is_none()).count(),
        }
    }

    /// Compares every value of `column` with the one that was written.
    fn assert_read(&self, column: &Column, position: usize) {
        assert_eq!(
            column.column_type(),
            self.column_type(),
            "column {position}"
        );
        assert_eq!(column.rows(), ROWS, "column {position}");
        for row in 0..ROWS {
            let at = format!("column {position}, row {row}");
            match (self, column.value(row)) {
                (Expected::Int(values), read) => {
                    assert_eq!(read, values[row].map(ColumnValue::Int), "{at}")
                }
                (Expected::Float(values), Some(ColumnValue::Float(read))) => {
                    let written = values[row].unwrap_or_else(|| panic!("{at}: no value"));
                    assert_eq!(read.to_bits(), written.to_bits(), "{at}");
                }
                (Expected::Float(values), read) => {
                    assert_eq!(read, None, "{at}");
                    assert_eq!(values[row], None, "{at}");
                }
                (Expected::Text(values), read) => {
                    assert_eq!(read, values[row].as_deref().map(ColumnValue::Text), "{at}")
                }
            }
        }
    }
}

/// The 29 columns from the seed: `int`, `float` and `text` in turn. Every
/// fourth column has a value in every row; in the others about one row in
/// ten has none.
fn columns_from(seed: u64) -> Vec<Expected> {
    let words = [
        "",
        "a",
        "taxi",
        "zone 7",
        "Zürich",
        "東京",
        "cash",
        "card 🙂",
    ];
    let mut numbers = Seeded(seed);
    (0..COLUMNS)
        .map(|position| {
            let with_missing = position % 4 != 3;
            let present = |numbers: &mut Seeded| !with_missing || numbers.next() % 10 != 0;
            match position % 3 {
                0 => Expected::Int(
                    (0..ROWS)
                        .map(|_| present(&mut numbers).then(|| numbers.next() as i64 - (1 << 52)))
                        .collect(),
                ),
                1 => Expected::Float(
                    (0..ROWS)
                        .map(|_| {
                            present(&mut numbers)
                                .then(|| numbers.next() as f64 / 1024.0 - 1_000_000.0)
                        })
                        .collect(),
                ),
                _ => Expected::Text(
                    (0..ROWS)
                        .map(|_| {
                            present(&mut numbers).then(|| {
                                let word = words[(numbers.next() % 8) as usize];
                                format!("{word}{}", numbers.next() % 100)
                            })
                        })
                        .collect(),
                ),
            }
        })
        .collect()
}

/// The u64 at `at` in `bytes`.
fn u64_at(bytes: &[u8], at: usize) -> usize {
    u64::from_le_bytes(bytes[at..at + 8].try_into().expect("eight bytes")) as usize
}

#[test]
fn two_columns_of_29_are_read_without_the_others_and_a_damaged_column_is_refused_alone() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("columns-000001");

    let expected = columns_from(144);
    let mut numbers = Seeded(145);
    // Row numbers in no order, as the rows of a bucket are.
    let row_numbers: Vec<u64> = (0..ROWS).map(|_| numbers.next()).collect();
    let columns: Vec<Column> = expected.iter().map(Expected::column).collect();

    // All three column types are there, and missing values in each.
    for column_type in [ColumnType::Int, ColumnType::Float, ColumnType::Text] {
        assert!(expected
            .iter()
            .any(|column| { column.column_type() == column_type && column.missing() > ROWS / 20 }));
    }
    // And a column with a value in every row.
    assert_eq!(expected[3].missing(), 0);

    write_column_file(&path, &row_numbers, &columns).expect("the file is written");
    let whole = fs::read(&path).expect("the file is there");
    assert_eq!(&whole[..8], b"PLICOLMN");
    assert_eq!(whole[8..12], [1, 0, 0, 0]);
    assert!(!folder.path().join("columns-000001.tmp").exists());

    // Two columns and the row numbers: a text column with missing values
    // and a float column, out of 29.
    let wanted = [5, 22];
    assert_eq!(expected[5].column_type(), ColumnType::Text);
    assert_eq!(expected[22].column_type(), ColumnType::Float);
    let mut file = open_column_file(&path).expect("the file is opened");
    assert_eq!(file.rows(), ROWS as u64);
    assert_eq!(file.column_count(), COLUMNS);
    for (position, column) in expected.iter().enumerate() {
        assert_eq!(file.column_type(position), column.column_type());
    }
    assert_eq!(
        file.read_row_numbers().expect("the row numbers are read"),
        row_numbers
    );
    for position in wanted {
        let column = file.read_column(position).expect("the column is read");
        expected[position].assert_read(&column, position);
    }
    let file_len = whole.len() as u64;
    assert!(
        file.bytes_read() < file_len / 5,
        "{} bytes read of {file_len}",
        file.bytes_read()
    );
    drop(file);

    // One byte inside another column is changed. The directory says where
    // the column is: its line is the one after the line of the row numbers
    // and the lines of the 13 columns before it, 21 bytes each, after the
    // 24 bytes of the header, and the start and the length follow the type.
    let damaged = 13;
    let line = 24 + (1 + damaged) * 21;
    let (start, length) = (u64_at(&whole, line + 1), u64_at(&whole, line + 9));
    assert!(length > ROWS);
    let mut changed = whole.clone();
    changed[start + length / 2] ^= 0x04;
    fs::write(&path, &changed).expect("the file is changed");

    let mut file = open_column_file(&path).expect("the header is whole");
    let error = file.read_column(damaged).expect_err("a damaged column");
    assert!(
        matches!(
            error,
            ColumnFileError::ChecksumMismatch(ColumnFilePart::Column(13))
        ),
        "{error:?}"
    );
    assert_eq!(
        error.to_string(),
        "the checksum of the column at position 13 of the column file does not match"
    );

    // The two columns from before and the row numbers are still read.
    for position in wanted {
        let column = file.read_column(position).expect("the column is read");
        expected[position].assert_read(&column, position);
    }
    assert_eq!(
        file.read_row_numbers().expect("the row numbers are read"),
        row_numbers
    );
    // And the damaged column is refused again.
    assert!(file.read_column(damaged).is_err());
}
