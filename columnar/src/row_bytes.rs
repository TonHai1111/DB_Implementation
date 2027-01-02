//! A row as bytes: the value of a record of the table's log.
//!
//! A table adds every row it is given to its log, the file `log` in its
//! folder, before the row goes into a projection. The log is the log of
//! the engine with `u64` keys, and a row is one record of it: a put whose
//! key is the row number, whose sequence number is not used and is 0, and
//! whose value is the values of all columns of the row, as the bytes
//! below. [`row_record`] makes the record of a row, and [`row_of_record`]
//! gives the row of a record back.
//!
//! A table adds every delete of a row to its log too, before the delete
//! is confirmed: a delete record of the engine's log, whose key is the row
//! number of the deleted row and whose sequence number is not used and is
//! 0. It holds nothing else. [`delete_record`] makes it.
//!
//! # The values of a row as bytes
//!
//! The values of all columns of the table follow each other, in the order
//! of the columns of the description. Every number is in little-endian
//! byte order. One value:
//!
//! ```text
//! bytes      what
//! 1          what follows, u8: 0 for a missing value, and for a value
//!            the number of its column type, as `ColumnType::tag` gives
//!            it: 1 for int, 2 for float, 3 for text
//! ...        the value; nothing for a missing value
//! ```
//!
//! The value of an `int` is 8 bytes, the `i64`. The value of a `float` is
//! 8 bytes, its bits (`to_bits`) as a `u64`, so it keeps its bits. The
//! value of a `text` is its length in bytes, a `u64`, and then its bytes
//! in UTF-8.
//!
//! The bytes say nothing about the table: they are read with its
//! description. Bytes that are not the values of one row of that
//! description are refused with a [`LogRecordError`]: they end too early
//! or go on after the last column, a value has another type than its
//! column, a text is not UTF-8, or the row is one the table would not
//! have taken, with a missing value in an indexed column or a `float`
//! that is "not a number".

use std::fmt;

use pli_engine::{ColumnType, LogRecord};

use crate::{Description, RowError, Value};

/// The byte that stands for a missing value. No column type has this
/// number.
const MISSING: u8 = 0;

/// Why a put record of the table's log is not a row of the table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LogRecordError {
    /// The bytes end before the value of the last column does.
    Truncated,
    /// There are bytes after the value of the last column.
    TooLong,
    /// The value of a column has another type than the column.
    WrongType {
        /// The name of the column.
        column: String,
        /// The byte that says what the value is.
        tag: u8,
    },
    /// The value of a text column is not UTF-8.
    NotUtf8 {
        /// The name of the column.
        column: String,
    },
    /// The values are a row the table does not take.
    Row(RowError),
}

impl fmt::Display for LogRecordError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LogRecordError::Truncated => {
                write!(f, "the bytes end before the value of the last column")
            }
            LogRecordError::TooLong => {
                write!(f, "there are bytes after the value of the last column")
            }
            LogRecordError::WrongType { column, tag } => write!(
                f,
                "the value of the column {column:?} has the type number {tag}, \
                 which is not that of the column"
            ),
            LogRecordError::NotUtf8 { column } => {
                write!(f, "the value of the column {column:?} is not UTF-8")
            }
            LogRecordError::Row(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for LogRecordError {}

/// The values of a row as bytes, as the top of this module describes
/// them. `values` are the values of all columns of the table, in their
/// order.
pub(crate) fn row_to_bytes(values: &[Value]) -> Vec<u8> {
    let mut bytes = Vec::new();
    for value in values {
        match value {
            Value::Missing => bytes.push(MISSING),
            Value::Int(number) => {
                bytes.push(ColumnType::Int.tag());
                bytes.extend_from_slice(&number.to_le_bytes());
            }
            Value::Float(number) => {
                bytes.push(ColumnType::Float.tag());
                bytes.extend_from_slice(&number.to_bits().to_le_bytes());
            }
            Value::Text(text) => {
                bytes.push(ColumnType::Text.tag());
                bytes.extend_from_slice(&(text.len() as u64).to_le_bytes());
                bytes.extend_from_slice(text.as_bytes());
            }
        }
    }
    bytes
}

/// The values of a row from the bytes [`row_to_bytes`] made of them, read
/// with the description of the table: one value for each column, of the
/// type of the column or missing. Whether the table takes such a row is
/// not checked here.
pub(crate) fn row_from_bytes(
    description: &Description,
    mut bytes: &[u8],
) -> Result<Vec<Value>, LogRecordError> {
    fn take<'a>(bytes: &mut &'a [u8], length: usize) -> Result<&'a [u8], LogRecordError> {
        if bytes.len() < length {
            return Err(LogRecordError::Truncated);
        }
        let (taken, rest) = bytes.split_at(length);
        *bytes = rest;
        Ok(taken)
    }
    fn take_8(bytes: &mut &[u8]) -> Result<[u8; 8], LogRecordError> {
        Ok(take(bytes, 8)?.try_into().expect("eight bytes"))
    }
    let mut values = Vec::with_capacity(description.columns().len());
    for column in description.columns() {
        let tag = take(&mut bytes, 1)?[0];
        if tag == MISSING {
            values.push(Value::Missing);
            continue;
        }
        if tag != column.column_type().tag() {
            return Err(LogRecordError::WrongType {
                column: column.name().to_string(),
                tag,
            });
        }
        values.push(match column.column_type() {
            ColumnType::Int => Value::Int(i64::from_le_bytes(take_8(&mut bytes)?)),
            ColumnType::Float => {
                Value::Float(f64::from_bits(u64::from_le_bytes(take_8(&mut bytes)?)))
            }
            ColumnType::Text => {
                let length = u64::from_le_bytes(take_8(&mut bytes)?);
                let length = usize::try_from(length).map_err(|_| LogRecordError::Truncated)?;
                let text = take(&mut bytes, length)?;
                let text = std::str::from_utf8(text).map_err(|_| LogRecordError::NotUtf8 {
                    column: column.name().to_string(),
                })?;
                Value::Text(text.to_string())
            }
        });
    }
    if !bytes.is_empty() {
        return Err(LogRecordError::TooLong);
    }
    Ok(values)
}

/// The record of the log for the row with the number `row_number` and the
/// values `values`: a put with the row number as its key, the sequence
/// number 0, and the values as bytes.
pub(crate) fn row_record(row_number: u64, values: &[Value]) -> LogRecord<u64> {
    LogRecord::Put {
        key: row_number,
        sequence: 0,
        value: row_to_bytes(values),
    }
}

/// The row number of a record of the log, whatever the record holds.
pub(crate) fn row_number_of(record: &LogRecord<u64>) -> u64 {
    match record {
        LogRecord::Put { key, .. } | LogRecord::Delete { key, .. } => *key,
    }
}

/// The record of the log for the delete of the row with the number
/// `row_number`: a delete with the row number as its key and the sequence
/// number 0.
pub(crate) fn delete_record(row_number: u64) -> LogRecord<u64> {
    LogRecord::Delete {
        key: row_number,
        sequence: 0,
    }
}

/// The values of the row a record of the log holds, read with the
/// description of the table, and `None` for a delete, which holds no
/// row. The sequence number of the record is not looked at.
pub(crate) fn row_of_record(
    description: &Description,
    record: &LogRecord<u64>,
) -> Result<Option<Vec<Value>>, LogRecordError> {
    match record {
        LogRecord::Put { value, .. } => row_from_bytes(description, value).map(Some),
        LogRecord::Delete { .. } => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Projection, TableColumn};

    /// A table with a column of each type, twice.
    fn description() -> Description {
        Description::new(
            [
                TableColumn::new("id", ColumnType::Int),
                TableColumn::new("size", ColumnType::Float),
                TableColumn::new("name", ColumnType::Text),
                TableColumn::new("count", ColumnType::Int),
                TableColumn::new("weight", ColumnType::Float),
                TableColumn::new("note", ColumnType::Text),
            ],
            [Projection::new(
                "all",
                ["id", "size", "name", "count", "weight", "note"],
                "id",
            )],
        )
        .expect("a description")
    }

    fn text(text: &str) -> Value {
        Value::Text(text.to_string())
    }

    /// Turns the row into bytes and back, and checks that it is the same
    /// row, every float with the same bits.
    fn there_and_back(values: &[Value]) {
        let bytes = row_to_bytes(values);
        let back = row_from_bytes(&description(), &bytes).expect("a row");
        assert_eq!(back.len(), values.len());
        for (one, other) in back.iter().zip(values) {
            match (one, other) {
                (Value::Float(one), Value::Float(other)) => {
                    assert_eq!(one.to_bits(), other.to_bits())
                }
                _ => assert_eq!(one, other),
            }
        }
    }

    #[test]
    fn a_row_with_each_column_type_comes_back_from_its_bytes() {
        there_and_back(&[
            Value::Int(-7),
            Value::Float(2.5),
            text("a name"),
            Value::Int(i64::MAX),
            Value::Float(f64::NEG_INFINITY),
            text("größer, 大きい"),
        ]);
        there_and_back(&[
            Value::Int(i64::MIN),
            Value::Float(-0.0),
            text("\n\0"),
            Value::Int(0),
            Value::Float(f64::MIN_POSITIVE),
            text("x"),
        ]);
    }

    #[test]
    fn a_row_with_missing_values_comes_back_from_its_bytes() {
        there_and_back(&[
            Value::Int(1),
            Value::Missing,
            Value::Missing,
            Value::Missing,
            Value::Float(1.0),
            Value::Missing,
        ]);
        there_and_back(&[const { Value::Missing }; 6]);
        // A missing value is one byte.
        assert_eq!(row_to_bytes(&[const { Value::Missing }; 6]), [0; 6]);
    }

    #[test]
    fn a_row_with_an_empty_text_and_with_a_long_text_comes_back_from_its_bytes() {
        let long = "long text, ".repeat(20_000);
        assert!(long.len() > 200_000);
        there_and_back(&[
            Value::Int(1),
            Value::Float(0.0),
            text(""),
            Value::Int(2),
            Value::Float(0.5),
            text(&long),
        ]);
        // An empty text is not a missing value.
        let bytes = row_to_bytes(&[text("")]);
        assert_eq!(bytes, [3, 0, 0, 0, 0, 0, 0, 0, 0]);
    }

    #[test]
    fn the_bytes_of_a_row_are_the_ones_the_top_of_the_module_describes() {
        let bytes = row_to_bytes(&[
            Value::Int(-2),
            Value::Float(1.5),
            text("ab"),
            Value::Missing,
        ]);
        let mut expected = vec![1];
        expected.extend_from_slice(&[0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]);
        expected.push(2);
        expected.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0xf8, 0x3f]);
        expected.push(3);
        expected.extend_from_slice(&[2, 0, 0, 0, 0, 0, 0, 0]);
        expected.extend_from_slice(b"ab");
        expected.push(0);
        assert_eq!(bytes, expected);
    }

    #[test]
    fn the_record_of_a_row_is_a_put_with_its_row_number_and_the_sequence_number_0() {
        let values = [Value::Int(4), Value::Missing, text("four")];
        let record = row_record(9, &values);
        assert_eq!(
            record,
            LogRecord::Put {
                key: 9,
                sequence: 0,
                value: row_to_bytes(&values),
            }
        );
        assert_eq!(row_number_of(&record), 9);
        let delete = LogRecord::Delete {
            key: 12,
            sequence: 0,
        };
        assert_eq!(row_number_of(&delete), 12);
    }

    #[test]
    fn the_record_of_a_delete_is_a_delete_with_the_row_number_and_holds_no_row() {
        let delete = delete_record(12);
        assert_eq!(
            delete,
            LogRecord::Delete {
                key: 12,
                sequence: 0,
            }
        );
        assert_eq!(row_number_of(&delete), 12);
        assert_eq!(row_of_record(&description(), &delete), Ok(None));
        let values = [
            Value::Int(4),
            Value::Missing,
            text("four"),
            Value::Int(5),
            Value::Float(0.5),
            Value::Missing,
        ];
        assert_eq!(
            row_of_record(&description(), &row_record(9, &values)),
            Ok(Some(values.to_vec()))
        );
    }

    #[test]
    fn bytes_that_are_not_a_row_of_the_description_are_refused() {
        let description = description();
        let row = [
            Value::Int(1),
            Value::Float(2.0),
            text("three"),
            Value::Int(4),
            Value::Float(5.0),
            text("six"),
        ];
        let bytes = row_to_bytes(&row);
        assert_eq!(row_from_bytes(&description, &bytes).expect("a row"), row);

        // Cut anywhere, the bytes end too early.
        for length in 0..bytes.len() {
            assert_eq!(
                row_from_bytes(&description, &bytes[..length]),
                Err(LogRecordError::Truncated),
                "{length} bytes"
            );
        }
        let mut longer = bytes.clone();
        longer.push(0);
        assert_eq!(
            row_from_bytes(&description, &longer),
            Err(LogRecordError::TooLong)
        );
        // The first column is an int, and the value says it is a text.
        let mut other_type = bytes.clone();
        other_type[0] = 3;
        assert_eq!(
            row_from_bytes(&description, &other_type),
            Err(LogRecordError::WrongType {
                column: "id".to_string(),
                tag: 3,
            })
        );
        let mut unknown = bytes.clone();
        unknown[0] = 200;
        assert_eq!(
            row_from_bytes(&description, &unknown),
            Err(LogRecordError::WrongType {
                column: "id".to_string(),
                tag: 200,
            })
        );
        // The last byte of the row is the last of the text "six".
        let mut not_utf8 = bytes.clone();
        *not_utf8.last_mut().expect("a byte") = 0xff;
        assert_eq!(
            row_from_bytes(&description, &not_utf8),
            Err(LogRecordError::NotUtf8 {
                column: "note".to_string(),
            })
        );
        // A text whose length is far beyond the bytes.
        let mut long_text = row_to_bytes(&row[..2]);
        long_text.push(3);
        long_text.extend_from_slice(&u64::MAX.to_le_bytes());
        assert_eq!(
            row_from_bytes(&description, &long_text),
            Err(LogRecordError::Truncated)
        );
    }

    #[test]
    fn every_kind_has_a_message_of_one_line() {
        let errors = [
            LogRecordError::Truncated,
            LogRecordError::TooLong,
            LogRecordError::WrongType {
                column: "a\nb".to_string(),
                tag: 3,
            },
            LogRecordError::NotUtf8 {
                column: "id".to_string(),
            },
            LogRecordError::Row(RowError::MissingIndexed {
                column: "id".to_string(),
            }),
        ];
        for error in errors {
            let message = error.to_string();
            assert!(!message.is_empty());
            assert!(!message.contains('\n'), "{message}");
        }
    }
}
