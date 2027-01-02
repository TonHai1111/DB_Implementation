//! A query: which rows of one projection are asked for, and which of their
//! columns.
//!
//! A [`Query`] is made with the name of the indexed column of a projection,
//! and then asks for every row of that projection, with all its columns.
//! [`Query::low`] and [`Query::high`] narrow it to a range of the indexed
//! value, and [`Query::columns`] names the columns of the answer.
//! [`Table::select`](crate::Table::select) answers it.
//!
//! A query works on one projection. The other columns of a row are in other
//! projections, which are found by their own indexed values and not by row
//! number.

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

/// A query on one projection of a table. See the top of this module.
#[derive(Debug, Clone, PartialEq)]
pub struct Query {
    pub(crate) indexed: String,
    pub(crate) low: End,
    pub(crate) high: End,
    /// The named columns of the answer. `None` is all columns of the
    /// projection in their order.
    pub(crate) columns: Option<Vec<String>>,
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
