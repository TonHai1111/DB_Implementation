//! The column: the values of one column of a table, for the rows of one
//! file.
//!
//! A column has one [`ColumnType`]. Every row has a value of that type, or
//! no value: a missing value. The column file, in the module `column_file`,
//! writes columns to a file and reads them back.
//!
//! # How a column is kept
//!
//! The values are kept together, and not one by one. A column of numbers is
//! one list of numbers with a place for every row. A text column is one run
//! of bytes, the texts of the rows one after the other, and a list with the
//! place where the text of each row starts: there is no `String` for each
//! row. A column with missing values has one bit for each row as well, which
//! says whether the row has a value. The place of a row with no value holds
//! a zero, or a text of no bytes, that is never given out.

/// The type of the values of a column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ColumnType {
    /// A whole number with a sign, an `i64`.
    Int,
    /// A floating-point number, an `f64`.
    Float,
    /// Text.
    Text,
}

impl ColumnType {
    /// The number a file stores for the type.
    pub fn tag(self) -> u8 {
        match self {
            ColumnType::Int => 1,
            ColumnType::Float => 2,
            ColumnType::Text => 3,
        }
    }

    /// The type with the number `tag`, or `None` when no type has it.
    pub fn from_tag(tag: u8) -> Option<ColumnType> {
        match tag {
            1 => Some(ColumnType::Int),
            2 => Some(ColumnType::Float),
            3 => Some(ColumnType::Text),
            _ => None,
        }
    }

    /// The name of the type: `int`, `float` or `text`.
    pub fn name(self) -> &'static str {
        match self {
            ColumnType::Int => "int",
            ColumnType::Float => "float",
            ColumnType::Text => "text",
        }
    }

    /// The type with the name `name`, or `None` when no type has it.
    pub fn from_name(name: &str) -> Option<ColumnType> {
        match name {
            "int" => Some(ColumnType::Int),
            "float" => Some(ColumnType::Float),
            "text" => Some(ColumnType::Text),
            _ => None,
        }
    }
}

/// The value of one row of a column. A text is borrowed from the column and
/// not copied.
///
/// Two floating-point values are compared as `f64` values are: `0.0` equals
/// `-0.0`, and a "not a number" equals nothing. Compare their bits
/// (`f64::to_bits`) to tell them apart.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ColumnValue<'a> {
    /// A value of an `int` column.
    Int(i64),
    /// A value of a `float` column.
    Float(f64),
    /// A value of a `text` column.
    Text(&'a str),
}

/// The values of one column for the rows of one file. See the top of this
/// module.
#[derive(Debug, Clone)]
pub struct Column {
    /// The values, with a place for every row.
    values: Values,
    /// One bit for each row, 1 when the row has a value: bit `row % 8` of
    /// the byte `row / 8`, the lowest bit first, and the bits after the last
    /// row are 0. `None` when every row has a value.
    present: Option<Vec<u8>>,
}

/// The values of a column, with a place for every row.
#[derive(Debug, Clone)]
pub(crate) enum Values {
    /// The values of an `int` column.
    Int(Vec<i64>),
    /// The values of a `float` column.
    Float(Vec<f64>),
    /// The values of a `text` column.
    Text {
        /// The texts of all rows, one after the other.
        texts: String,
        /// Where the text of each row starts in `texts`, and at the end the
        /// length of `texts`: one more number than there are rows. The text
        /// of a row ends where the next starts.
        starts: Vec<usize>,
    },
}

/// The bytes that hold one bit for each of `rows` rows.
pub(crate) fn bitmap_len(rows: usize) -> usize {
    rows.div_ceil(8)
}

/// Collects one bit for each row while a column is made.
struct Presence {
    bits: Vec<u8>,
    rows: usize,
    missing: bool,
}

impl Presence {
    fn new(rows_expected: usize) -> Presence {
        Presence {
            bits: Vec::with_capacity(bitmap_len(rows_expected)),
            rows: 0,
            missing: false,
        }
    }

    /// Adds the bit of the next row.
    fn add(&mut self, present: bool) {
        if self.rows.is_multiple_of(8) {
            self.bits.push(0);
        }
        if present {
            *self.bits.last_mut().expect("a byte was added") |= 1 << (self.rows % 8);
        } else {
            self.missing = true;
        }
        self.rows += 1;
    }

    /// The bits, or `None` when every row has a value.
    fn finish(self) -> Option<Vec<u8>> {
        self.missing.then_some(self.bits)
    }
}

impl Column {
    /// An `int` column with the values of `values`, one for each row in
    /// their order. `None` is a row with no value.
    pub fn from_ints(values: impl IntoIterator<Item = Option<i64>>) -> Column {
        let values = values.into_iter();
        let mut presence = Presence::new(values.size_hint().0);
        let numbers = values
            .map(|value| {
                presence.add(value.is_some());
                value.unwrap_or(0)
            })
            .collect();
        Column {
            values: Values::Int(numbers),
            present: presence.finish(),
        }
    }

    /// A `float` column with the values of `values`, one for each row in
    /// their order. `None` is a row with no value. Every `f64` is kept with
    /// the bits it has.
    pub fn from_floats(values: impl IntoIterator<Item = Option<f64>>) -> Column {
        let values = values.into_iter();
        let mut presence = Presence::new(values.size_hint().0);
        let numbers = values
            .map(|value| {
                presence.add(value.is_some());
                value.unwrap_or(0.0)
            })
            .collect();
        Column {
            values: Values::Float(numbers),
            present: presence.finish(),
        }
    }

    /// A `text` column with the values of `values`, one for each row in
    /// their order. `None` is a row with no value; a text of no bytes is a
    /// value. The texts are copied into the one run of bytes of the column.
    pub fn from_texts<T: AsRef<str>>(values: impl IntoIterator<Item = Option<T>>) -> Column {
        let values = values.into_iter();
        let rows_expected = values.size_hint().0;
        let mut presence = Presence::new(rows_expected);
        let mut texts = String::new();
        let mut starts = Vec::with_capacity(rows_expected + 1);
        for value in values {
            starts.push(texts.len());
            presence.add(value.is_some());
            if let Some(text) = value {
                texts.push_str(text.as_ref());
            }
        }
        starts.push(texts.len());
        Column {
            values: Values::Text { texts, starts },
            present: presence.finish(),
        }
    }

    /// A column of values that are already laid out as a column keeps them.
    /// The column file makes the columns it reads with it.
    ///
    /// `values` has a place for every row, `present` is `None` or has
    /// `bitmap_len` bytes for the rows with no bit set after the last row,
    /// and the starts of a text column are in ascending order, each at the
    /// start of a character.
    pub(crate) fn from_parts(values: Values, present: Option<Vec<u8>>) -> Column {
        let column = Column { values, present };
        debug_assert!(column
            .present
            .as_ref()
            .is_none_or(|bits| bits.len() == bitmap_len(column.rows())));
        column
    }

    /// The type of the column.
    pub fn column_type(&self) -> ColumnType {
        match self.values {
            Values::Int(_) => ColumnType::Int,
            Values::Float(_) => ColumnType::Float,
            Values::Text { .. } => ColumnType::Text,
        }
    }

    /// The number of rows, those with no value included.
    pub fn rows(&self) -> usize {
        match &self.values {
            Values::Int(numbers) => numbers.len(),
            Values::Float(numbers) => numbers.len(),
            Values::Text { starts, .. } => starts.len() - 1,
        }
    }

    /// Whether at least one row has no value.
    pub fn has_missing(&self) -> bool {
        self.present.is_some()
    }

    /// Whether the row `row` has a value.
    ///
    /// # Panics
    ///
    /// When the column has no row `row`.
    pub fn is_present(&self, row: usize) -> bool {
        assert!(row < self.rows(), "the column has no row {row}");
        match &self.present {
            None => true,
            Some(bits) => bits[row / 8] & (1 << (row % 8)) != 0,
        }
    }

    /// The value of the row `row`, or `None` when the row has no value. A
    /// text is borrowed from the column: nothing is copied.
    ///
    /// # Panics
    ///
    /// When the column has no row `row`.
    pub fn value(&self, row: usize) -> Option<ColumnValue<'_>> {
        if !self.is_present(row) {
            return None;
        }
        Some(match &self.values {
            Values::Int(numbers) => ColumnValue::Int(numbers[row]),
            Values::Float(numbers) => ColumnValue::Float(numbers[row]),
            Values::Text { texts, starts } => {
                ColumnValue::Text(&texts[starts[row]..starts[row + 1]])
            }
        })
    }

    /// The values as the column keeps them, for the column file.
    pub(crate) fn values(&self) -> &Values {
        &self.values
    }

    /// The bits that say which rows have a value, or `None` when every row
    /// has one, for the column file.
    pub(crate) fn present(&self) -> Option<&[u8]> {
        self.present.as_deref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_three_types_have_the_tags_1_2_and_3() {
        assert_eq!(ColumnType::Int.tag(), 1);
        assert_eq!(ColumnType::Float.tag(), 2);
        assert_eq!(ColumnType::Text.tag(), 3);
    }

    #[test]
    fn from_tag_gives_the_type_of_a_tag_and_none_for_any_other_number() {
        for column_type in [ColumnType::Int, ColumnType::Float, ColumnType::Text] {
            assert_eq!(ColumnType::from_tag(column_type.tag()), Some(column_type));
        }
        assert_eq!(ColumnType::from_tag(0), None);
        for tag in 4..=u8::MAX {
            assert_eq!(ColumnType::from_tag(tag), None, "{tag}");
        }
    }

    #[test]
    fn the_three_types_have_the_names_int_float_and_text() {
        assert_eq!(ColumnType::Int.name(), "int");
        assert_eq!(ColumnType::Float.name(), "float");
        assert_eq!(ColumnType::Text.name(), "text");
    }

    #[test]
    fn from_name_gives_the_type_of_a_name_and_none_for_any_other_text() {
        for column_type in [ColumnType::Int, ColumnType::Float, ColumnType::Text] {
            assert_eq!(ColumnType::from_name(column_type.name()), Some(column_type));
        }
        for name in ["", "Int", "INT", "i64", "u64", "string", " text"] {
            assert_eq!(ColumnType::from_name(name), None, "{name:?}");
        }
    }

    #[test]
    fn an_int_column_says_its_type_its_rows_and_its_values() {
        let column = Column::from_ints([Some(7), Some(i64::MIN), Some(i64::MAX), Some(0)]);
        assert_eq!(column.column_type(), ColumnType::Int);
        assert_eq!(column.rows(), 4);
        assert!(!column.has_missing());
        assert_eq!(column.value(0), Some(ColumnValue::Int(7)));
        assert_eq!(column.value(1), Some(ColumnValue::Int(i64::MIN)));
        assert_eq!(column.value(2), Some(ColumnValue::Int(i64::MAX)));
        assert_eq!(column.value(3), Some(ColumnValue::Int(0)));
    }

    #[test]
    fn a_float_column_keeps_the_bits_of_its_values() {
        let values = [0.0, -0.0, f64::INFINITY, f64::NEG_INFINITY, 1.5, f64::NAN];
        let column = Column::from_floats(values.map(Some));
        assert_eq!(column.column_type(), ColumnType::Float);
        assert_eq!(column.rows(), 6);
        for (row, value) in values.iter().enumerate() {
            let Some(ColumnValue::Float(kept)) = column.value(row) else {
                panic!("row {row} has a float");
            };
            assert_eq!(kept.to_bits(), value.to_bits(), "row {row}");
        }
    }

    #[test]
    fn a_text_column_gives_each_text_out_of_its_one_run_of_bytes() {
        let column = Column::from_texts([Some("one"), Some(""), Some("zwölf"), Some("日本語")]);
        assert_eq!(column.column_type(), ColumnType::Text);
        assert_eq!(column.rows(), 4);
        assert!(!column.has_missing());
        assert_eq!(column.value(0), Some(ColumnValue::Text("one")));
        assert_eq!(column.value(1), Some(ColumnValue::Text("")));
        assert_eq!(column.value(2), Some(ColumnValue::Text("zwölf")));
        assert_eq!(column.value(3), Some(ColumnValue::Text("日本語")));

        // The texts are one run of bytes, and a value points into it.
        let Values::Text { texts, starts } = column.values() else {
            panic!("a text column");
        };
        assert_eq!(texts, "onezwölf日本語");
        assert_eq!(starts, &[0, 3, 3, 9, 18]);
        let Some(ColumnValue::Text(third)) = column.value(2) else {
            panic!("row 2 has a text");
        };
        assert!(std::ptr::eq(third.as_ptr(), texts[3..].as_ptr()));
    }

    #[test]
    fn a_text_column_is_made_of_owned_texts_too() {
        let column = Column::from_texts(vec![Some(String::from("a")), None]);
        assert_eq!(column.value(0), Some(ColumnValue::Text("a")));
        assert_eq!(column.value(1), None);
    }

    #[test]
    fn a_row_with_no_value_gives_none_in_each_type() {
        let ints = Column::from_ints([Some(1), None, Some(3)]);
        assert!(ints.has_missing());
        assert_eq!(ints.rows(), 3);
        assert_eq!(ints.value(0), Some(ColumnValue::Int(1)));
        assert_eq!(ints.value(1), None);
        assert_eq!(ints.value(2), Some(ColumnValue::Int(3)));
        assert!(ints.is_present(0));
        assert!(!ints.is_present(1));

        let floats = Column::from_floats([None, Some(2.5)]);
        assert!(floats.has_missing());
        assert_eq!(floats.value(0), None);
        assert_eq!(floats.value(1), Some(ColumnValue::Float(2.5)));

        let texts = Column::from_texts([Some("a"), None, Some(""), None, Some("b")]);
        assert!(texts.has_missing());
        assert_eq!(texts.rows(), 5);
        assert_eq!(texts.value(0), Some(ColumnValue::Text("a")));
        assert_eq!(texts.value(1), None);
        // An empty text is a value, and not a missing one.
        assert_eq!(texts.value(2), Some(ColumnValue::Text("")));
        assert_eq!(texts.value(3), None);
        assert_eq!(texts.value(4), Some(ColumnValue::Text("b")));
    }

    #[test]
    fn missing_values_are_found_in_a_column_of_more_than_eight_rows() {
        // Rows in the second and the third byte of the bits.
        let values: Vec<Option<i64>> = (0..20).map(|row| (row % 3 != 0).then_some(row)).collect();
        let column = Column::from_ints(values.iter().copied());
        assert_eq!(column.rows(), 20);
        for (row, value) in values.iter().enumerate() {
            assert_eq!(column.value(row), value.map(ColumnValue::Int), "row {row}");
        }
    }

    #[test]
    fn a_column_of_no_rows_has_no_rows_in_each_type() {
        let none_of = Vec::<Option<i64>>::new();
        assert_eq!(Column::from_ints(none_of).rows(), 0);
        assert_eq!(Column::from_floats(Vec::<Option<f64>>::new()).rows(), 0);
        let texts = Column::from_texts(Vec::<Option<&str>>::new());
        assert_eq!(texts.rows(), 0);
        assert_eq!(texts.column_type(), ColumnType::Text);
        assert!(!texts.has_missing());
    }

    #[test]
    #[should_panic(expected = "the column has no row 2")]
    fn a_row_the_column_does_not_have_is_refused() {
        Column::from_ints([Some(1), Some(2)]).value(2);
    }
}
