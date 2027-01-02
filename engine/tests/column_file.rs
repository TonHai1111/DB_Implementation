//! The column file through the public API: columns are made, written to a
//! file, and read back one at a time.

use pli_engine::{
    open_column_file, write_column_file, Column, ColumnFileError, ColumnFilePart, ColumnType,
    ColumnValue, COLUMN_FILE_TEMPORARY_SUFFIX,
};

#[test]
fn rows_are_written_and_one_column_is_read_back_by_itself() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("columns");
    let row_numbers = [40, 41, 42];
    let columns = [
        Column::from_ints([Some(1), None, Some(3)]),
        Column::from_floats([Some(0.5), Some(-0.0), None]),
        Column::from_texts([Some("one"), Some(""), Some("drei")]),
    ];
    write_column_file(&path, &row_numbers, &columns).expect("the file is written");
    let temporary = format!("columns{COLUMN_FILE_TEMPORARY_SUFFIX}");
    assert!(!folder.path().join(temporary).exists());

    let mut file = open_column_file(&path).expect("the file is opened");
    assert_eq!(file.rows(), 3);
    assert_eq!(file.column_count(), 3);
    assert_eq!(file.column_type(2), ColumnType::Text);
    let after_open = file.bytes_read();

    let texts = file.read_column(2).expect("the column is read");
    assert_eq!(texts.column_type(), ColumnType::Text);
    assert_eq!(texts.rows(), 3);
    assert_eq!(texts.value(0), Some(ColumnValue::Text("one")));
    assert_eq!(texts.value(1), Some(ColumnValue::Text("")));
    assert_eq!(texts.value(2), Some(ColumnValue::Text("drei")));
    // One byte, three lengths and the seven bytes of the texts.
    assert_eq!(file.bytes_read(), after_open + 1 + 3 * 4 + 7);

    assert_eq!(file.read_row_numbers().expect("row numbers"), row_numbers);
    let ints = file.read_column(0).expect("the column is read");
    assert_eq!(ints.value(0), Some(ColumnValue::Int(1)));
    assert_eq!(ints.value(1), None);
    assert_eq!(ints.value(2), Some(ColumnValue::Int(3)));
    let floats = file.read_column(1).expect("the column is read");
    let Some(ColumnValue::Float(zero)) = floats.value(1) else {
        panic!("row 1 has a float");
    };
    assert_eq!(zero.to_bits(), (-0.0f64).to_bits());
    assert_eq!(floats.value(2), None);
}

#[test]
fn a_damaged_column_is_refused_by_its_position_and_the_others_are_read() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("columns");
    let columns = [
        Column::from_ints([Some(1), Some(2)]),
        Column::from_texts([Some("a"), Some("b")]),
    ];
    write_column_file(&path, &[1, 2], &columns).expect("the file is written");

    // The last byte of the file is the last byte of the last column.
    let mut bytes = std::fs::read(&path).expect("the file is there");
    *bytes.last_mut().expect("the file has bytes") ^= 0x01;
    std::fs::write(&path, &bytes).expect("the file is changed");

    let mut file = open_column_file(&path).expect("the header is whole");
    let error = file.read_column(1).expect_err("a damaged column");
    assert!(
        matches!(
            error,
            ColumnFileError::ChecksumMismatch(ColumnFilePart::Column(1))
        ),
        "{error:?}"
    );
    let ints = file.read_column(0).expect("the column is read");
    assert_eq!(ints.value(1), Some(ColumnValue::Int(2)));
    assert_eq!(file.read_row_numbers().expect("row numbers"), [1, 2]);
}

#[test]
fn columns_of_another_number_of_rows_than_row_numbers_are_not_written() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("columns");
    let columns = [Column::from_ints([Some(1), Some(2)])];
    let error = write_column_file(&path, &[1, 2, 3], &columns).expect_err("refused");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    assert_eq!(
        std::fs::read_dir(folder.path())
            .expect("the folder")
            .count(),
        0
    );
}
