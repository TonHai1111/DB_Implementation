//! The description of a table: its columns and its projections.
//!
//! A table has columns in a fixed order, each with a name and a
//! [`ColumnType`]. The columns are split into projections: groups of
//! columns that are stored together. Each projection has a name, the names
//! of its columns, and the name of its indexed column, the one its index
//! is built on.
//!
//! # The rules
//!
//! [`Description::new`] checks them, and [`DescriptionError`] has one kind
//! for each:
//!
//! - a table has at least one column and at least one projection;
//! - a name, of a column or of a projection, is 1 to 64 characters, of
//!   ASCII letters, digits and `_`, and does not start with a digit;
//! - no two columns have the same name, and no two projections;
//! - a projection names no column the table does not have;
//! - every column is in exactly one projection;
//! - every projection has exactly one indexed column, which is one of its
//!   own columns.
//!
//! A column and a projection may have the same name. Names that differ
//! only in upper and lower case are different names.

use std::collections::HashSet;
use std::fmt;

use pli_engine::ColumnType;

/// The most characters a name has.
pub const MAX_NAME_LEN: usize = 64;

/// One column of a table: its name and the type of its values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableColumn {
    name: String,
    column_type: ColumnType,
}

impl TableColumn {
    /// A column with the name `name` and values of the type `column_type`.
    /// The name is checked when the [`Description`] is made.
    pub fn new(name: impl Into<String>, column_type: ColumnType) -> TableColumn {
        TableColumn {
            name: name.into(),
            column_type,
        }
    }

    /// The name of the column.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The type of the values of the column.
    pub fn column_type(&self) -> ColumnType {
        self.column_type
    }
}

/// One projection of a table: a group of its columns that are stored
/// together, with the one column of them that is indexed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Projection {
    name: String,
    columns: Vec<String>,
    indexed: String,
}

impl Projection {
    /// A projection with the name `name`, of the columns with the names
    /// `columns`, in this order, indexed on the column with the name
    /// `indexed`. The names are checked when the [`Description`] is made.
    pub fn new<C: Into<String>>(
        name: impl Into<String>,
        columns: impl IntoIterator<Item = C>,
        indexed: impl Into<String>,
    ) -> Projection {
        Projection {
            name: name.into(),
            columns: columns.into_iter().map(Into::into).collect(),
            indexed: indexed.into(),
        }
    }

    /// The name of the projection.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The names of the columns of the projection, in their order.
    pub fn columns(&self) -> &[String] {
        &self.columns
    }

    /// The name of the indexed column of the projection.
    pub fn indexed(&self) -> &str {
        &self.indexed
    }
}

/// A rule of a table's description that is broken, with the name that
/// breaks it. The rules are at the top of this module.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DescriptionError {
    /// The table has no column.
    NoColumns,
    /// The table has no projection.
    NoProjections,
    /// This name, of a column or of a projection, is not 1 to 64
    /// characters of ASCII letters, digits and `_`, or starts with a digit.
    BadName(String),
    /// Two columns have this name.
    DuplicateColumn(String),
    /// Two projections have this name.
    DuplicateProjection(String),
    /// The projection names a column the table does not have.
    UnknownColumn {
        /// The name of the projection.
        projection: String,
        /// The name the table has no column for.
        column: String,
    },
    /// The column with this name is in no projection.
    ColumnInNoProjection(String),
    /// The column with this name is in more than one projection, or more
    /// than once in one.
    ColumnInSeveralProjections(String),
    /// The indexed column of the projection is not one of its own columns.
    IndexedColumnNotInProjection {
        /// The name of the projection.
        projection: String,
        /// The name of its indexed column.
        column: String,
    },
}

impl fmt::Display for DescriptionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // A name is written with `{:?}`: in quotes, and on one line
        // whatever characters it has.
        match self {
            DescriptionError::NoColumns => write!(f, "a table has at least one column"),
            DescriptionError::NoProjections => write!(f, "a table has at least one projection"),
            DescriptionError::BadName(name) => write!(
                f,
                "{name:?} is not a name: a name is 1 to {MAX_NAME_LEN} characters, of ASCII \
                 letters, digits and _, and does not start with a digit"
            ),
            DescriptionError::DuplicateColumn(name) => {
                write!(f, "two columns have the name {name:?}")
            }
            DescriptionError::DuplicateProjection(name) => {
                write!(f, "two projections have the name {name:?}")
            }
            DescriptionError::UnknownColumn { projection, column } => write!(
                f,
                "the projection {projection:?} names the column {column:?}, \
                 which the table does not have"
            ),
            DescriptionError::ColumnInNoProjection(name) => write!(
                f,
                "the column {name:?} is in no projection: every column is in exactly one"
            ),
            DescriptionError::ColumnInSeveralProjections(name) => write!(
                f,
                "the column {name:?} is in a projection more than once: \
                 every column is in exactly one"
            ),
            DescriptionError::IndexedColumnNotInProjection { projection, column } => write!(
                f,
                "the indexed column {column:?} of the projection {projection:?} \
                 is not one of its columns"
            ),
        }
    }
}

impl std::error::Error for DescriptionError {}

/// The description of a table: its columns, in a fixed order, and its
/// projections. One that exists keeps every rule at the top of this
/// module.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Description {
    columns: Vec<TableColumn>,
    projections: Vec<Projection>,
}

impl Description {
    /// The description of a table with the columns `columns` and the
    /// projections `projections`, each in the order given.
    ///
    /// Checks the rules at the top of this module, and returns the first
    /// that is broken, with the name that breaks it.
    pub fn new(
        columns: impl IntoIterator<Item = TableColumn>,
        projections: impl IntoIterator<Item = Projection>,
    ) -> Result<Description, DescriptionError> {
        let columns: Vec<TableColumn> = columns.into_iter().collect();
        let projections: Vec<Projection> = projections.into_iter().collect();
        if columns.is_empty() {
            return Err(DescriptionError::NoColumns);
        }
        if projections.is_empty() {
            return Err(DescriptionError::NoProjections);
        }

        let mut column_names = HashSet::new();
        for column in &columns {
            check_name(&column.name)?;
            if !column_names.insert(column.name.as_str()) {
                return Err(DescriptionError::DuplicateColumn(column.name.clone()));
            }
        }

        let mut projection_names = HashSet::new();
        // The columns that are in a projection so far.
        let mut placed = HashSet::new();
        for projection in &projections {
            check_name(&projection.name)?;
            if !projection_names.insert(projection.name.as_str()) {
                return Err(DescriptionError::DuplicateProjection(
                    projection.name.clone(),
                ));
            }
            for column in &projection.columns {
                if !column_names.contains(column.as_str()) {
                    return Err(DescriptionError::UnknownColumn {
                        projection: projection.name.clone(),
                        column: column.clone(),
                    });
                }
                if !placed.insert(column.as_str()) {
                    return Err(DescriptionError::ColumnInSeveralProjections(column.clone()));
                }
            }
            if !projection.columns.contains(&projection.indexed) {
                return Err(DescriptionError::IndexedColumnNotInProjection {
                    projection: projection.name.clone(),
                    column: projection.indexed.clone(),
                });
            }
        }
        if let Some(column) = columns
            .iter()
            .find(|column| !placed.contains(column.name.as_str()))
        {
            return Err(DescriptionError::ColumnInNoProjection(column.name.clone()));
        }

        Ok(Description {
            columns,
            projections,
        })
    }

    /// The columns of the table, in their order.
    pub fn columns(&self) -> &[TableColumn] {
        &self.columns
    }

    /// The projections of the table, in their order.
    pub fn projections(&self) -> &[Projection] {
        &self.projections
    }
}

/// Checks that `name` is 1 to 64 characters, of ASCII letters, digits and
/// `_`, and does not start with a digit.
fn check_name(name: &str) -> Result<(), DescriptionError> {
    let first_is_digit = name.starts_with(|c: char| c.is_ascii_digit());
    let good = !name.is_empty()
        // Every character is ASCII, so the bytes are the characters.
        && name.len() <= MAX_NAME_LEN
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !first_is_digit;
    if good {
        Ok(())
    } else {
        Err(DescriptionError::BadName(name.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn int(name: &str) -> TableColumn {
        TableColumn::new(name, ColumnType::Int)
    }

    /// The error of a description with these columns and projections.
    fn refused(columns: Vec<TableColumn>, projections: Vec<Projection>) -> DescriptionError {
        Description::new(columns, projections).expect_err("a rule is broken")
    }

    /// The error of a table of one column and one projection that both
    /// have the name `name`.
    fn name_refused(name: &str) -> DescriptionError {
        refused(vec![int(name)], vec![Projection::new("p", [name], name)])
    }

    #[test]
    fn a_description_of_one_projection_gives_its_columns_and_its_projection() {
        let description = Description::new(
            [
                TableColumn::new("id", ColumnType::Int),
                TableColumn::new("price", ColumnType::Float),
                TableColumn::new("name", ColumnType::Text),
            ],
            [Projection::new("all", ["name", "id", "price"], "id")],
        )
        .expect("a description");

        let columns = description.columns();
        assert_eq!(columns.len(), 3);
        assert_eq!(columns[0].name(), "id");
        assert_eq!(columns[0].column_type(), ColumnType::Int);
        assert_eq!(columns[1].name(), "price");
        assert_eq!(columns[1].column_type(), ColumnType::Float);
        assert_eq!(columns[2].name(), "name");
        assert_eq!(columns[2].column_type(), ColumnType::Text);

        let projections = description.projections();
        assert_eq!(projections.len(), 1);
        assert_eq!(projections[0].name(), "all");
        // The columns of a projection keep the order they were given in.
        assert_eq!(projections[0].columns(), ["name", "id", "price"]);
        assert_eq!(projections[0].indexed(), "id");
    }

    #[test]
    fn a_description_of_three_projections_keeps_their_order() {
        let description = Description::new(
            [
                int("id"),
                TableColumn::new("vendor", ColumnType::Text),
                int("pickup_time"),
                TableColumn::new("distance", ColumnType::Float),
                int("passengers"),
                TableColumn::new("amount", ColumnType::Float),
            ],
            [
                Projection::new("by_id", ["id", "vendor", "pickup_time"], "id"),
                Projection::new("by_distance", ["distance", "passengers"], "distance"),
                Projection::new("by_amount", ["amount"], "amount"),
            ],
        )
        .expect("a description");

        assert_eq!(description.columns().len(), 6);
        let names: Vec<&str> = description
            .projections()
            .iter()
            .map(Projection::name)
            .collect();
        assert_eq!(names, ["by_id", "by_distance", "by_amount"]);
        assert_eq!(description.projections()[1].indexed(), "distance");
        assert_eq!(description.projections()[2].columns(), ["amount"]);
    }

    #[test]
    fn two_descriptions_are_equal_when_everything_in_them_is() {
        let make = |column_type, indexed: &str| {
            Description::new(
                [TableColumn::new("a", column_type), int("b")],
                [Projection::new("p", ["a", "b"], indexed)],
            )
            .expect("a description")
        };
        assert_eq!(make(ColumnType::Int, "a"), make(ColumnType::Int, "a"));
        assert_ne!(make(ColumnType::Int, "a"), make(ColumnType::Text, "a"));
        assert_ne!(make(ColumnType::Int, "a"), make(ColumnType::Int, "b"));
    }

    #[test]
    fn a_table_with_no_column_is_refused() {
        let error = refused(vec![], vec![Projection::new("p", ["a"], "a")]);
        assert_eq!(error, DescriptionError::NoColumns);
        assert_eq!(error.to_string(), "a table has at least one column");
    }

    #[test]
    fn a_table_with_no_projection_is_refused() {
        let error = refused(vec![int("a")], vec![]);
        assert_eq!(error, DescriptionError::NoProjections);
        assert_eq!(error.to_string(), "a table has at least one projection");
    }

    #[test]
    fn a_column_in_no_projection_is_refused() {
        let error = refused(
            vec![int("a"), int("left_out")],
            vec![Projection::new("p", ["a"], "a")],
        );
        assert_eq!(
            error,
            DescriptionError::ColumnInNoProjection("left_out".to_string())
        );
        assert_eq!(
            error.to_string(),
            "the column \"left_out\" is in no projection: every column is in exactly one"
        );
    }

    #[test]
    fn a_column_in_two_projections_is_refused() {
        let error = refused(
            vec![int("a"), int("b")],
            vec![
                Projection::new("p", ["a", "b"], "a"),
                Projection::new("q", ["b"], "b"),
            ],
        );
        assert_eq!(
            error,
            DescriptionError::ColumnInSeveralProjections("b".to_string())
        );
        assert_eq!(
            error.to_string(),
            "the column \"b\" is in a projection more than once: every column is in exactly one"
        );
    }

    #[test]
    fn a_column_twice_in_one_projection_is_refused() {
        let error = refused(vec![int("a")], vec![Projection::new("p", ["a", "a"], "a")]);
        assert_eq!(
            error,
            DescriptionError::ColumnInSeveralProjections("a".to_string())
        );
    }

    #[test]
    fn an_indexed_column_of_another_projection_is_refused() {
        let error = refused(
            vec![int("a"), int("b")],
            vec![
                Projection::new("p", ["a"], "b"),
                Projection::new("q", ["b"], "b"),
            ],
        );
        assert_eq!(
            error,
            DescriptionError::IndexedColumnNotInProjection {
                projection: "p".to_string(),
                column: "b".to_string(),
            }
        );
        assert_eq!(
            error.to_string(),
            "the indexed column \"b\" of the projection \"p\" is not one of its columns"
        );
    }

    #[test]
    fn an_indexed_column_the_table_does_not_have_is_refused() {
        let error = refused(vec![int("a")], vec![Projection::new("p", ["a"], "")]);
        assert_eq!(
            error,
            DescriptionError::IndexedColumnNotInProjection {
                projection: "p".to_string(),
                column: String::new(),
            }
        );
    }

    #[test]
    fn a_projection_of_no_columns_is_refused() {
        let error = refused(
            vec![int("a")],
            vec![
                Projection::new("p", ["a"], "a"),
                Projection::new("q", Vec::<String>::new(), "a"),
            ],
        );
        assert_eq!(
            error,
            DescriptionError::IndexedColumnNotInProjection {
                projection: "q".to_string(),
                column: "a".to_string(),
            }
        );
    }

    #[test]
    fn two_columns_of_one_name_are_refused() {
        let error = refused(
            vec![int("a"), TableColumn::new("a", ColumnType::Text)],
            vec![Projection::new("p", ["a"], "a")],
        );
        assert_eq!(error, DescriptionError::DuplicateColumn("a".to_string()));
        assert_eq!(error.to_string(), "two columns have the name \"a\"");
    }

    #[test]
    fn two_projections_of_one_name_are_refused() {
        let error = refused(
            vec![int("a"), int("b")],
            vec![
                Projection::new("p", ["a"], "a"),
                Projection::new("p", ["b"], "b"),
            ],
        );
        assert_eq!(
            error,
            DescriptionError::DuplicateProjection("p".to_string())
        );
        assert_eq!(error.to_string(), "two projections have the name \"p\"");
    }

    #[test]
    fn a_column_and_a_projection_may_have_the_same_name() {
        Description::new([int("a")], [Projection::new("a", ["a"], "a")]).expect("a description");
    }

    #[test]
    fn a_projection_that_names_a_column_the_table_does_not_have_is_refused() {
        let error = refused(
            vec![int("a")],
            vec![Projection::new("p", ["a", "other"], "a")],
        );
        assert_eq!(
            error,
            DescriptionError::UnknownColumn {
                projection: "p".to_string(),
                column: "other".to_string(),
            }
        );
        assert_eq!(
            error.to_string(),
            "the projection \"p\" names the column \"other\", which the table does not have"
        );
    }

    #[test]
    fn a_name_that_is_not_a_name_is_refused() {
        for name in ["", "1a", "9", "a b", "a-b", "a.b", "é", "日本", "a\n", " a"] {
            assert_eq!(
                name_refused(name),
                DescriptionError::BadName(name.to_string()),
                "{name:?}"
            );
        }
        assert_eq!(
            name_refused("1a").to_string(),
            "\"1a\" is not a name: a name is 1 to 64 characters, of ASCII letters, digits \
             and _, and does not start with a digit"
        );
        // The message is one line, whatever the name holds.
        assert!(!name_refused("a\nb").to_string().contains('\n'));
    }

    #[test]
    fn a_bad_name_of_a_projection_is_refused() {
        let error = refused(vec![int("a")], vec![Projection::new("by id", ["a"], "a")]);
        assert_eq!(error, DescriptionError::BadName("by id".to_string()));
    }

    #[test]
    fn letters_digits_and_the_underscore_make_a_name() {
        for name in ["a", "A", "_", "_1", "a1", "pickup_time", "Z9_z", "__"] {
            Description::new([int(name)], [Projection::new(name, [name], name)])
                .unwrap_or_else(|error| panic!("{name:?}: {error}"));
        }
    }

    #[test]
    fn a_name_of_64_characters_is_taken_and_one_of_65_is_refused() {
        let longest = "n".repeat(64);
        let description = Description::new(
            [int(&longest)],
            [Projection::new(longest.clone(), [&longest], &longest)],
        )
        .expect("a name of 64 characters");
        assert_eq!(description.columns()[0].name(), longest);
        assert_eq!(description.projections()[0].name(), longest);

        let too_long = "n".repeat(65);
        assert_eq!(
            name_refused(&too_long),
            DescriptionError::BadName(too_long.clone())
        );
        // As the name of a projection too.
        assert_eq!(
            refused(
                vec![int("a")],
                vec![Projection::new(too_long.clone(), ["a"], "a")]
            ),
            DescriptionError::BadName(too_long)
        );
    }
}
