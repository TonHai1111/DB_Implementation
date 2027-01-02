//! What is computed over the rows a query selects: how many there are, and
//! the sum, the lowest, the highest and the average of a column.
//!
//! An [`Aggregate`] says what to compute, and
//! [`Table::aggregate`](crate::Table::aggregate) computes a list of them
//! over the rows of a [`Query`](crate::Query). A row with no value in a
//! column is left out of everything that is computed of that column.
//!
//! - [`Aggregate::Count`] and [`Aggregate::CountOf`] give an `Int`, which
//!   is 0 over no row.
//! - [`Aggregate::Sum`] of an `int` column gives an `Int`, and of a `float`
//!   column a `Float`.
//! - [`Aggregate::Min`] and [`Aggregate::Max`] give a value of the type of
//!   the column: an `int` and a `float` compared by value, and a `text` by
//!   its bytes. Of values that compare as equal, as `-0.0` and `0.0` do,
//!   the first in the order of the answer is given.
//! - [`Aggregate::Avg`] gives a `Float`: the sum divided by the number of
//!   values. The sum of an `int` column is exact for it, also when it does
//!   not fit an `i64`.
//! - Over no value, the last four give [`Value::Missing`].
//!
//! The values of a `float` column are added in the order of the answer, by
//! the indexed value and then the row number, so the same table gives the
//! same bits on every run and every machine. A sum of floating-point
//! numbers that is "not a number", as that of the two infinities, is given
//! as the one `f64::NAN`.

use std::cmp::Ordering;

use crate::{Error, Row, Value};

/// One thing to compute over the rows a query selects.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Aggregate {
    /// The number of rows.
    Count,
    /// The number of rows that have a value in the column with this name.
    CountOf(String),
    /// The sum of the values of the column with this name, an `int` or a
    /// `float` column.
    Sum(String),
    /// The lowest value of the column with this name.
    Min(String),
    /// The highest value of the column with this name.
    Max(String),
    /// The average of the values of the column with this name, an `int`
    /// or a `float` column.
    Avg(String),
}

impl Aggregate {
    /// The name of the column it is computed of. `None` for
    /// [`Aggregate::Count`], which is of no column.
    pub(crate) fn column(&self) -> Option<&str> {
        match self {
            Aggregate::Count => None,
            Aggregate::CountOf(column)
            | Aggregate::Sum(column)
            | Aggregate::Min(column)
            | Aggregate::Max(column)
            | Aggregate::Avg(column) => Some(column),
        }
    }

    /// Its name in a message: `count`, `sum`, `min`, `max` or `avg`.
    pub(crate) fn name(&self) -> &'static str {
        match self {
            Aggregate::Count | Aggregate::CountOf(_) => "count",
            Aggregate::Sum(_) => "sum",
            Aggregate::Min(_) => "min",
            Aggregate::Max(_) => "max",
            Aggregate::Avg(_) => "avg",
        }
    }

    /// Computes it over `rows`, which are in the order of the answer of
    /// their query. The values of its column are at the place `at` of the
    /// values of each row; a `Count` looks at no value. The column is not
    /// a `text` column for a `Sum` or an `Avg`.
    ///
    /// Fails with [`Error::SumTooLarge`] when it is the `Sum` of an `int`
    /// column and does not fit an `i64`.
    pub(crate) fn over(&self, rows: &[Row], at: usize) -> Result<Value, Error> {
        let values = || {
            rows.iter()
                .map(move |row| &row.values[at])
                .filter(|value| **value != Value::Missing)
        };
        Ok(match self {
            Aggregate::Count => Value::Int(rows.len() as i64),
            Aggregate::CountOf(_) => Value::Int(values().count() as i64),
            Aggregate::Sum(column) => match sum(values()) {
                None => Value::Missing,
                Some(Sum::Int(sum, _)) => match i64::try_from(sum) {
                    Ok(sum) => Value::Int(sum),
                    Err(_) => return Err(Error::SumTooLarge(column.clone())),
                },
                Some(Sum::Float(sum, _)) => Value::Float(sum),
            },
            Aggregate::Min(_) => best(values(), Ordering::Less),
            Aggregate::Max(_) => best(values(), Ordering::Greater),
            Aggregate::Avg(_) => match sum(values()) {
                None => Value::Missing,
                Some(Sum::Int(sum, count)) => Value::Float(sum as f64 / count as f64),
                Some(Sum::Float(sum, count)) => Value::Float(one_nan(sum / count as f64)),
            },
        })
    }
}

/// The sum of the values of a column, with how many values it is of.
enum Sum {
    /// Of an `int` column. It is exact: the sum of 2^64 values of an
    /// `i64` fits an `i128`.
    Int(i128, u64),
    /// Of a `float` column, added in the order the values came.
    Float(f64, u64),
}

/// The sum of `values`, which are all of an `int` column or all of a
/// `float` column, and none is missing. `None` for no value.
fn sum<'a>(values: impl Iterator<Item = &'a Value>) -> Option<Sum> {
    let mut sum = None;
    for value in values {
        sum = Some(match (sum, value) {
            (None, Value::Int(number)) => Sum::Int(i128::from(*number), 1),
            (None, Value::Float(number)) => Sum::Float(*number, 1),
            (Some(Sum::Int(sum, count)), Value::Int(number)) => {
                Sum::Int(sum + i128::from(*number), count + 1)
            }
            (Some(Sum::Float(sum, count)), Value::Float(number)) => {
                Sum::Float(one_nan(sum + number), count + 1)
            }
            _ => unreachable!("the values of a column that is added are all of its type"),
        });
    }
    sum
}

/// `number`, and the one `f64::NAN` for every "not a number": which one an
/// addition gives is not the same on every machine.
fn one_nan(number: f64) -> f64 {
    if number.is_nan() {
        f64::NAN
    } else {
        number
    }
}

/// The value of `values` that is `wanted` in relation to every other: the
/// lowest for `Less`, the highest for `Greater`. Of values that compare as
/// equal it is the first. The values are all of one column, and none is
/// missing. [`Value::Missing`] for no value.
fn best<'a>(values: impl Iterator<Item = &'a Value>, wanted: Ordering) -> Value {
    let mut best: Option<&Value> = None;
    for value in values {
        if best.is_none_or(|best| compare(value, best) == wanted) {
            best = Some(value);
        }
    }
    best.cloned().unwrap_or(Value::Missing)
}

/// Compares two values of one column: an `int` and a `float` by value,
/// and a `text` by its bytes.
fn compare(one: &Value, other: &Value) -> Ordering {
    match (one, other) {
        (Value::Int(one), Value::Int(other)) => one.cmp(other),
        (Value::Float(one), Value::Float(other)) => one
            .partial_cmp(other)
            .expect("a table takes no \"not a number\""),
        (Value::Text(one), Value::Text(other)) => one.as_bytes().cmp(other.as_bytes()),
        _ => unreachable!("the values of a column are all of its type"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows(values: impl IntoIterator<Item = Value>) -> Vec<Row> {
        let rows = values.into_iter().enumerate().map(|(at, value)| Row {
            number: at as u64 + 1,
            values: vec![value],
        });
        rows.collect()
    }

    fn column() -> String {
        "size".to_string()
    }

    /// Every aggregate of a column.
    fn all() -> [Aggregate; 6] {
        [
            Aggregate::Count,
            Aggregate::CountOf(column()),
            Aggregate::Sum(column()),
            Aggregate::Min(column()),
            Aggregate::Max(column()),
            Aggregate::Avg(column()),
        ]
    }

    fn over(rows: &[Row]) -> Vec<Value> {
        let values = all()
            .into_iter()
            .map(|one| one.over(rows, 0).expect("over"));
        values.collect()
    }

    #[test]
    fn an_aggregate_has_its_column_and_its_name() {
        assert_eq!(Aggregate::Count.column(), None);
        assert_eq!(
            all().map(|one| one.name()),
            ["count", "count", "sum", "min", "max", "avg"]
        );
        for one in &all()[1..] {
            assert_eq!(one.column(), Some("size"));
        }
    }

    #[test]
    fn each_of_the_six_over_whole_numbers_leaves_the_missing_values_out() {
        let rows = rows([
            Value::Int(4),
            Value::Missing,
            Value::Int(-7),
            Value::Int(10),
            Value::Missing,
        ]);
        assert_eq!(
            over(&rows),
            [
                Value::Int(5),
                Value::Int(3),
                Value::Int(7),
                Value::Int(-7),
                Value::Int(10),
                Value::Float(7.0 / 3.0),
            ]
        );
    }

    #[test]
    fn each_of_the_six_over_floating_point_numbers_leaves_the_missing_values_out() {
        let rows = rows([
            Value::Float(0.1),
            Value::Float(0.2),
            Value::Missing,
            Value::Float(-0.3),
        ]);
        let sum = 0.1 + 0.2 + -0.3;
        assert_eq!(
            over(&rows),
            [
                Value::Int(4),
                Value::Int(3),
                Value::Float(sum),
                Value::Float(-0.3),
                Value::Float(0.2),
                Value::Float(sum / 3.0),
            ]
        );
    }

    #[test]
    fn floating_point_numbers_are_added_in_the_order_of_the_rows() {
        let numbers = [1e16, 1.0, -1e16, 1.0];
        let sum = Aggregate::Sum(column())
            .over(&rows(numbers.map(Value::Float)), 0)
            .expect("over");
        // In another order the sum is 2.0.
        assert_eq!(sum, Value::Float(((1e16 + 1.0) + -1e16) + 1.0));
        assert_eq!(sum, Value::Float(1.0));
    }

    #[test]
    fn a_sum_that_is_not_a_number_is_the_one_nan() {
        let rows = rows([Value::Float(f64::INFINITY), Value::Float(f64::NEG_INFINITY)]);
        for aggregate in [Aggregate::Sum(column()), Aggregate::Avg(column())] {
            match aggregate.over(&rows, 0).expect("over") {
                Value::Float(number) => assert_eq!(number.to_bits(), f64::NAN.to_bits()),
                other => panic!("{other:?}"),
            }
        }
    }

    #[test]
    fn the_lowest_and_the_highest_text_are_by_the_bytes() {
        let text = |text: &str| Value::Text(text.to_string());
        let rows = rows([text("b"), Value::Missing, text("é"), text("Z"), text("ab")]);
        assert_eq!(
            Aggregate::CountOf(column()).over(&rows, 0).expect("over"),
            Value::Int(4)
        );
        assert_eq!(
            Aggregate::Min(column()).over(&rows, 0).expect("over"),
            text("Z")
        );
        assert_eq!(
            Aggregate::Max(column()).over(&rows, 0).expect("over"),
            text("é")
        );
    }

    #[test]
    fn of_two_zeros_the_lowest_and_the_highest_are_the_first() {
        let bits = |rows: &[Row], aggregate: Aggregate| match aggregate.over(rows, 0) {
            Ok(Value::Float(number)) => number.to_bits(),
            other => panic!("{other:?}"),
        };
        let one = rows([Value::Float(-0.0), Value::Float(0.0)]);
        assert_eq!(bits(&one, Aggregate::Min(column())), (-0.0f64).to_bits());
        assert_eq!(bits(&one, Aggregate::Max(column())), (-0.0f64).to_bits());
        let other = rows([Value::Float(0.0), Value::Float(-0.0)]);
        assert_eq!(bits(&other, Aggregate::Min(column())), 0.0f64.to_bits());
        assert_eq!(bits(&other, Aggregate::Max(column())), 0.0f64.to_bits());
    }

    #[test]
    fn over_no_row_and_over_rows_with_no_value_the_counts_are_0_and_the_others_missing() {
        assert_eq!(
            over(&[]),
            [
                Value::Int(0),
                Value::Int(0),
                Value::Missing,
                Value::Missing,
                Value::Missing,
                Value::Missing,
            ]
        );
        assert_eq!(
            over(&rows([Value::Missing, Value::Missing])),
            [
                Value::Int(2),
                Value::Int(0),
                Value::Missing,
                Value::Missing,
                Value::Missing,
                Value::Missing,
            ]
        );
    }

    #[test]
    fn a_sum_that_does_not_fit_is_an_error_and_the_average_is_right() {
        let rows = rows([Value::Int(i64::MAX), Value::Int(i64::MAX), Value::Int(2)]);
        let error = Aggregate::Sum(column()).over(&rows, 0).expect_err("a sum");
        assert!(
            matches!(&error, Error::SumTooLarge(column) if column == "size"),
            "{error:?}"
        );
        let exact = 2 * i128::from(i64::MAX) + 2;
        assert_eq!(
            Aggregate::Avg(column()).over(&rows, 0).expect("over"),
            Value::Float(exact as f64 / 3.0)
        );
        // The same below the lowest `i64`, and a sum that comes back into
        // the range fits.
        let low = [Value::Int(i64::MIN), Value::Int(-1)];
        let error = Aggregate::Sum(column())
            .over(&self::rows(low.clone()), 0)
            .expect_err("a sum");
        assert!(matches!(error, Error::SumTooLarge(_)), "{error:?}");
        let back = low.into_iter().chain([Value::Int(1)]);
        assert_eq!(
            Aggregate::Sum(column())
                .over(&self::rows(back), 0)
                .expect("over"),
            Value::Int(i64::MIN)
        );
    }
}
