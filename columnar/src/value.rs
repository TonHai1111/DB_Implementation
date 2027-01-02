//! The values of a row.

use pli_engine::ColumnType;

/// The value of one column of one row.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// A whole number, the value of an `int` column.
    Int(i64),
    /// A floating-point number, the value of a `float` column. A table
    /// takes none that is "not a number".
    Float(f64),
    /// A text, the value of a `text` column.
    Text(String),
    /// No value. A column that is not indexed takes it, whatever its type.
    Missing,
}

impl Value {
    /// The type of column the value goes into. `None` for
    /// [`Value::Missing`], which has no type.
    pub fn column_type(&self) -> Option<ColumnType> {
        match self {
            Value::Int(_) => Some(ColumnType::Int),
            Value::Float(_) => Some(ColumnType::Float),
            Value::Text(_) => Some(ColumnType::Text),
            Value::Missing => None,
        }
    }
}

/// A row of an answer: its row number and its values.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    /// The row number the table gave the row when it was inserted.
    pub number: u64,
    /// The values of the row, one for each column that was asked for, in
    /// their order.
    pub values: Vec<Value>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_value_says_the_type_of_column_it_goes_into() {
        assert_eq!(Value::Int(-3).column_type(), Some(ColumnType::Int));
        assert_eq!(Value::Float(1.5).column_type(), Some(ColumnType::Float));
        assert_eq!(
            Value::Text("a".to_string()).column_type(),
            Some(ColumnType::Text)
        );
        assert_eq!(Value::Missing.column_type(), None);
    }

    #[test]
    fn a_row_has_its_number_and_its_values() {
        let row = Row {
            number: 7,
            values: vec![Value::Int(1), Value::Missing],
        };
        assert_eq!(row.number, 7);
        assert_eq!(row.values, [Value::Int(1), Value::Missing]);
        assert_eq!(row.clone(), row);
    }
}
