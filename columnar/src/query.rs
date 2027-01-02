//! A query: which rows of one projection are asked for, and which of their
//! columns.
//!
//! A [`Query`] is made with the name of the indexed column of a projection,
//! and then asks for every row of that projection, with all its columns.
//! [`Query::low`] and [`Query::high`] narrow it to a range of the indexed
//! value, and [`Query::columns`] names the columns of the answer.
//! [`Query::condition`] adds a condition on a column of the projection: a
//! [`Comparison`] of the value of the column with a value. A row is in the
//! answer only when it passes every condition of the query.
//! [`Table::select`](crate::Table::select) answers it.
//!
//! A condition is checked row by row, on the rows the range gives. No
//! index is used for it.
//!
//! A query works on one projection. The other columns of a row are in other
//! projections, which are found by their own indexed values and not by row
//! number.

use std::cmp::Ordering;

use crate::Value;

/// One end of the range of a query.
#[derive(Debug, Clone, PartialEq)]
pub enum End {
    /// The range has no limit at this end.
    Open,
    /// The range ends at this value, and the value is in it.
    Included(Value),
    /// The range ends at this value, and the value is not in it.
    NotIncluded(Value),
}

/// How the value of a column is compared with the value of a condition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Comparison {
    /// The value of the column equals the value of the condition.
    Equal,
    /// The value of the column is less than the value of the condition.
    Less,
    /// The value of the column is less than the value of the condition,
    /// or equals it.
    LessOrEqual,
    /// The value of the column is greater than the value of the
    /// condition.
    Greater,
    /// The value of the column is greater than the value of the
    /// condition, or equals it.
    GreaterOrEqual,
}

impl Comparison {
    /// Whether the comparison holds for a value of a column that is
    /// `ordering` in relation to the value of the condition.
    fn holds(self, ordering: Ordering) -> bool {
        match self {
            Comparison::Equal => ordering == Ordering::Equal,
            Comparison::Less => ordering == Ordering::Less,
            Comparison::LessOrEqual => ordering != Ordering::Greater,
            Comparison::Greater => ordering == Ordering::Greater,
            Comparison::GreaterOrEqual => ordering != Ordering::Less,
        }
    }
}

/// One condition of a query: the value of the column `column` of a row,
/// compared with `value`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Condition {
    pub(crate) column: String,
    pub(crate) comparison: Comparison,
    pub(crate) value: Value,
}

impl Condition {
    /// Whether a row whose column has the value `value` passes the
    /// condition. Two values are compared as their type says: an `int`
    /// and a `float` by value, so `-0.0` equals `0.0`, and a `text` by its
    /// bytes. A missing value passes no condition, and neither does a
    /// value of another type than that of the condition, or a `float`
    /// that is "not a number".
    pub(crate) fn passes(&self, value: &Value) -> bool {
        let ordering = match (value, &self.value) {
            (Value::Int(one), Value::Int(other)) => one.cmp(other),
            (Value::Float(one), Value::Float(other)) => match one.partial_cmp(other) {
                Some(ordering) => ordering,
                None => return false,
            },
            (Value::Text(one), Value::Text(other)) => one.as_bytes().cmp(other.as_bytes()),
            _ => return false,
        };
        self.comparison.holds(ordering)
    }
}

/// A query on one projection of a table. See the top of this module.
#[derive(Debug, Clone, PartialEq)]
pub struct Query {
    pub(crate) indexed: String,
    pub(crate) low: End,
    pub(crate) high: End,
    /// The named columns of the answer. `None` is all columns of the
    /// projection in their order.
    pub(crate) columns: Option<Vec<String>>,
    /// The conditions, in the order they were added.
    pub(crate) conditions: Vec<Condition>,
}

impl Query {
    /// A query for every row of the projection whose indexed column has
    /// the name `indexed`, with all columns of the projection in their
    /// order.
    pub fn new(indexed: impl Into<String>) -> Query {
        Query {
            indexed: indexed.into(),
            low: End::Open,
            high: End::Open,
            columns: None,
            conditions: Vec::new(),
        }
    }

    /// The same query with `end` as the low end of the range of the
    /// indexed value. The value of an end has the type of the indexed
    /// column.
    pub fn low(mut self, end: End) -> Query {
        self.low = end;
        self
    }

    /// The same query with `end` as the high end of the range of the
    /// indexed value.
    pub fn high(mut self, end: End) -> Query {
        self.high = end;
        self
    }

    /// The same query with `columns` as the columns of the answer: the
    /// values of a row are those of these columns, in this order. They are
    /// columns of the projection of the query. The indexed column is in
    /// the answer only when it is named. A column that is named twice is
    /// in the answer twice.
    pub fn columns<S: Into<String>>(mut self, columns: impl IntoIterator<Item = S>) -> Query {
        self.columns = Some(columns.into_iter().map(Into::into).collect());
        self
    }

    /// The same query with one more condition: a row is in the answer
    /// only when the value of its column `column` is in the relation
    /// `comparison` to `value`, and when it passes every other condition
    /// of the query too. The column is one of the projection of the
    /// query, the indexed one or another, and `value` has its type. A
    /// query may have any number of conditions, and several may name the
    /// same column. A row whose value in the column is missing does not
    /// pass, whatever the comparison is. A column that only a condition
    /// names is not in the answer.
    pub fn condition(
        mut self,
        column: impl Into<String>,
        comparison: Comparison,
        value: Value,
    ) -> Query {
        self.conditions.push(Condition {
            column: column.into(),
            comparison,
            value,
        });
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_new_query_asks_for_every_row_and_all_columns() {
        let query = Query::new("id");
        assert_eq!(query.indexed, "id");
        assert_eq!(query.low, End::Open);
        assert_eq!(query.high, End::Open);
        assert_eq!(query.columns, None);
        assert_eq!(query.conditions, []);
    }

    const COMPARISONS: [Comparison; 5] = [
        Comparison::Equal,
        Comparison::Less,
        Comparison::LessOrEqual,
        Comparison::Greater,
        Comparison::GreaterOrEqual,
    ];

    /// Which of the five comparisons, in the order of [`COMPARISONS`],
    /// `value` passes against `with`.
    fn passed(value: Value, with: Value) -> [bool; 5] {
        COMPARISONS.map(|comparison| {
            Query::new("id")
                .condition("other", comparison, with.clone())
                .conditions[0]
                .passes(&value)
        })
    }

    const BELOW: [bool; 5] = [false, true, true, false, false];
    const EQUAL: [bool; 5] = [true, false, true, false, true];
    const ABOVE: [bool; 5] = [false, false, false, true, true];

    #[test]
    fn condition_adds_conditions_in_their_order() {
        let query = Query::new("id")
            .condition("count", Comparison::Greater, Value::Int(2))
            .condition(String::from("count"), Comparison::Less, Value::Int(9))
            .condition("id", Comparison::Equal, Value::Int(4));
        let names: Vec<&str> = query
            .conditions
            .iter()
            .map(|condition| condition.column.as_str())
            .collect();
        assert_eq!(names, ["count", "count", "id"]);
        assert_eq!(query.conditions[1].comparison, Comparison::Less);
        assert_eq!(query.conditions[1].value, Value::Int(9));
        // A condition changes neither the range nor the columns.
        assert_eq!(query.low, End::Open);
        assert_eq!(query.columns, None);
    }

    #[test]
    fn ints_are_compared_by_value() {
        assert_eq!(passed(Value::Int(-3), Value::Int(2)), BELOW);
        assert_eq!(passed(Value::Int(2), Value::Int(2)), EQUAL);
        assert_eq!(passed(Value::Int(10), Value::Int(2)), ABOVE);
        assert_eq!(passed(Value::Int(i64::MIN), Value::Int(i64::MAX)), BELOW);
    }

    #[test]
    fn floats_are_compared_by_value_and_the_two_zeros_are_equal() {
        assert_eq!(passed(Value::Float(-1.5), Value::Float(0.25)), BELOW);
        assert_eq!(passed(Value::Float(0.25), Value::Float(0.25)), EQUAL);
        assert_eq!(passed(Value::Float(10.0), Value::Float(9.0)), ABOVE);
        assert_eq!(passed(Value::Float(-0.0), Value::Float(0.0)), EQUAL);
        assert_eq!(passed(Value::Float(0.0), Value::Float(-0.0)), EQUAL);
        assert_eq!(
            passed(Value::Float(f64::NEG_INFINITY), Value::Float(f64::INFINITY)),
            BELOW
        );
        assert_eq!(
            passed(Value::Float(f64::INFINITY), Value::Float(f64::INFINITY)),
            EQUAL
        );
    }

    #[test]
    fn texts_are_compared_by_their_bytes() {
        let text = |text: &str| Value::Text(text.to_string());
        assert_eq!(passed(text("a"), text("b")), BELOW);
        assert_eq!(passed(text("b"), text("b")), EQUAL);
        assert_eq!(passed(text("b"), text("a")), ABOVE);
        // A text that another starts with is below it, and so is the
        // empty text.
        assert_eq!(passed(text("ab"), text("abc")), BELOW);
        assert_eq!(passed(text(""), text("a")), BELOW);
        // By bytes: an upper-case letter is below a lower-case one, and a
        // digit is compared as a character, not as a number.
        assert_eq!(passed(text("Z"), text("a")), BELOW);
        assert_eq!(passed(text("10"), text("9")), BELOW);
        assert_eq!(passed(text("z"), text("\u{e9}")), BELOW);
    }

    #[test]
    fn a_missing_value_passes_no_condition() {
        for with in [Value::Int(0), Value::Float(0.0), Value::Text(String::new())] {
            assert_eq!(passed(Value::Missing, with), [false; 5]);
        }
    }

    #[test]
    fn the_functions_set_the_ends_and_the_columns() {
        let query = Query::new(String::from("id"))
            .low(End::Included(Value::Int(3)))
            .high(End::NotIncluded(Value::Int(9)))
            .columns(["name", "id"]);
        assert_eq!(query.low, End::Included(Value::Int(3)));
        assert_eq!(query.high, End::NotIncluded(Value::Int(9)));
        assert_eq!(
            query.columns,
            Some(vec!["name".to_string(), "id".to_string()])
        );
        // An end that is set again takes the place of the one before.
        let query = query.low(End::Open).columns(Vec::<String>::new());
        assert_eq!(query.low, End::Open);
        assert_eq!(query.columns, Some(Vec::new()));
    }
}
