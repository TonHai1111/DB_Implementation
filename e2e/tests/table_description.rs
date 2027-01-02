//! A table and its description: the table of six columns and three
//! projections from "How a table works" in `docs/milestone-4.md` is made
//! on a folder, closed and opened, and has the same description. Every
//! broken rule of a description is refused with its message. A second open
//! of the folder is refused while the table is open, and a table that is
//! dropped without a close is opened again.

use pli_columnar::{
    ColumnType, Description, DescriptionError, Error, Projection, Table, TableColumn,
};

/// The columns of the table `trips`.
fn columns() -> Vec<TableColumn> {
    vec![
        TableColumn::new("id", ColumnType::Int),
        TableColumn::new("vendor", ColumnType::Text),
        TableColumn::new("pickup_time", ColumnType::Int),
        TableColumn::new("distance", ColumnType::Float),
        TableColumn::new("passengers", ColumnType::Int),
        TableColumn::new("amount", ColumnType::Float),
    ]
}

/// The projections of the table `trips`.
fn projections() -> Vec<Projection> {
    vec![
        Projection::new("by_id", ["id", "vendor", "pickup_time"], "id"),
        Projection::new("by_distance", ["distance", "passengers"], "distance"),
        Projection::new("by_amount", ["amount"], "amount"),
    ]
}

/// The description of the table `trips`.
fn trips() -> Description {
    Description::new(columns(), projections()).expect("the description of trips")
}

#[test]
fn a_table_is_made_closed_and_opened_with_the_same_description() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("trips");

    let table = Table::create(&path, trips()).expect("create");
    assert_eq!(table.description(), &trips());
    table.close().expect("close");
    assert!(path.join("table-description").is_file());

    let table = Table::open(&path).expect("open");
    assert_eq!(table.description(), &trips());

    // The description says what the table was made with.
    let description = table.description();
    let names: Vec<(&str, ColumnType)> = description
        .columns()
        .iter()
        .map(|column| (column.name(), column.column_type()))
        .collect();
    assert_eq!(
        names,
        [
            ("id", ColumnType::Int),
            ("vendor", ColumnType::Text),
            ("pickup_time", ColumnType::Int),
            ("distance", ColumnType::Float),
            ("passengers", ColumnType::Int),
            ("amount", ColumnType::Float),
        ]
    );
    let projections = description.projections();
    assert_eq!(projections.len(), 3);
    assert_eq!(projections[0].name(), "by_id");
    assert_eq!(projections[0].columns(), ["id", "vendor", "pickup_time"]);
    assert_eq!(projections[0].indexed(), "id");
    assert_eq!(projections[1].name(), "by_distance");
    assert_eq!(projections[1].columns(), ["distance", "passengers"]);
    assert_eq!(projections[1].indexed(), "distance");
    assert_eq!(projections[2].name(), "by_amount");
    assert_eq!(projections[2].columns(), ["amount"]);
    assert_eq!(projections[2].indexed(), "amount");
    table.close().expect("close");

    // The table is there, so it is not made a second time.
    let error = Table::create(&path, trips()).expect_err("the table is there");
    assert!(matches!(error, Error::TableExists), "{error:?}");
    assert_eq!(error.to_string(), "the folder already holds a table");
}

/// Checks that a table with these columns and projections is refused with
/// this error and this message.
fn assert_refused(
    columns: Vec<TableColumn>,
    projections: Vec<Projection>,
    expected: DescriptionError,
    message: &str,
) {
    let error = Description::new(columns, projections).expect_err(message);
    assert_eq!(error, expected);
    assert_eq!(error.to_string(), message);
}

#[test]
fn each_broken_rule_is_refused_with_its_message() {
    // A table has at least one column.
    assert_refused(
        vec![],
        projections(),
        DescriptionError::NoColumns,
        "a table has at least one column",
    );

    // And at least one projection.
    assert_refused(
        columns(),
        vec![],
        DescriptionError::NoProjections,
        "a table has at least one projection",
    );

    // Every column is in a projection: `passengers` is left out.
    let mut broken = projections();
    broken[1] = Projection::new("by_distance", ["distance"], "distance");
    assert_refused(
        columns(),
        broken,
        DescriptionError::ColumnInNoProjection("passengers".to_string()),
        "the column \"passengers\" is in no projection: every column is in exactly one",
    );

    // And in one only: `amount` is in two.
    let mut broken = projections();
    broken[1] = Projection::new(
        "by_distance",
        ["distance", "passengers", "amount"],
        "distance",
    );
    assert_refused(
        columns(),
        broken,
        DescriptionError::ColumnInSeveralProjections("amount".to_string()),
        "the column \"amount\" is in a projection more than once: \
         every column is in exactly one",
    );

    // The indexed column of a projection is one of its own columns.
    let mut broken = projections();
    broken[2] = Projection::new("by_amount", ["amount"], "distance");
    assert_refused(
        columns(),
        broken,
        DescriptionError::IndexedColumnNotInProjection {
            projection: "by_amount".to_string(),
            column: "distance".to_string(),
        },
        "the indexed column \"distance\" of the projection \"by_amount\" \
         is not one of its columns",
    );

    // No two columns have the same name.
    let mut broken = columns();
    broken.push(TableColumn::new("vendor", ColumnType::Int));
    assert_refused(
        broken,
        projections(),
        DescriptionError::DuplicateColumn("vendor".to_string()),
        "two columns have the name \"vendor\"",
    );

    // And no two projections.
    let mut broken = projections();
    broken[2] = Projection::new("by_id", ["amount"], "amount");
    assert_refused(
        columns(),
        broken,
        DescriptionError::DuplicateProjection("by_id".to_string()),
        "two projections have the name \"by_id\"",
    );

    // A projection names no column the table does not have.
    let mut broken = projections();
    broken[2] = Projection::new("by_amount", ["amount", "tip"], "amount");
    assert_refused(
        columns(),
        broken,
        DescriptionError::UnknownColumn {
            projection: "by_amount".to_string(),
            column: "tip".to_string(),
        },
        "the projection \"by_amount\" names the column \"tip\", \
         which the table does not have",
    );

    // A name is 1 to 64 characters, of ASCII letters, digits and `_`, and
    // does not start with a digit.
    let too_long = "n".repeat(65);
    for name in ["", "2nd_vendor", "pickup time", "größe", &too_long] {
        let mut broken_columns = columns();
        broken_columns[5] = TableColumn::new(name, ColumnType::Float);
        let mut broken_projections = projections();
        broken_projections[2] = Projection::new("by_amount", [name], name);
        assert_refused(
            broken_columns,
            broken_projections,
            DescriptionError::BadName(name.to_string()),
            &format!(
                "{name:?} is not a name: a name is 1 to 64 characters, of ASCII letters, \
                 digits and _, and does not start with a digit"
            ),
        );
    }
    // The name of a projection is held to the same rule.
    let mut broken = projections();
    broken[0] = Projection::new("by-id", ["id", "vendor", "pickup_time"], "id");
    assert_refused(
        columns(),
        broken,
        DescriptionError::BadName("by-id".to_string()),
        "\"by-id\" is not a name: a name is 1 to 64 characters, of ASCII letters, \
         digits and _, and does not start with a digit",
    );

    // A name of 64 characters is a name.
    let longest = "n".repeat(64);
    let mut long_columns = columns();
    long_columns[5] = TableColumn::new(longest.clone(), ColumnType::Float);
    let mut long_projections = projections();
    long_projections[2] = Projection::new(longest.clone(), [&longest], &longest);
    let description = Description::new(long_columns, long_projections).expect("a long name");

    // And it comes back from the folder of a table.
    let folder = tempfile::tempdir().expect("a temporary folder");
    Table::create(folder.path(), description.clone())
        .expect("create")
        .close()
        .expect("close");
    let table = Table::open(folder.path()).expect("open");
    assert_eq!(table.description(), &description);
}

/// Checks that the folder cannot be opened now, and why.
fn assert_in_use(folder: &std::path::Path) {
    let error = Table::open(folder).expect_err("the table is open");
    assert!(matches!(error, Error::InUse), "{error:?}");
    assert_eq!(
        error.to_string(),
        "the table is in use: a table is already open on this folder, \
         in this program or in another"
    );
}

#[test]
fn a_folder_is_open_in_one_table_at_a_time() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("trips");

    // A folder with no table is not opened, and nothing is made in it.
    let error = Table::open(&path).expect_err("no table");
    assert!(matches!(error, Error::NoTable), "{error:?}");
    assert_eq!(error.to_string(), "there is no table in the folder");
    assert!(!path.exists());

    // The table holds the lock from `create` on.
    let created = Table::create(&path, trips()).expect("create");
    assert_in_use(&path);
    // The refused open has not disturbed the open table.
    assert_eq!(created.description(), &trips());
    created.close().expect("close");

    // A table that is opened holds it too.
    let opened = Table::open(&path).expect("open after the close");
    assert_in_use(&path);
    assert_eq!(opened.description(), &trips());

    // A table that is dropped without a close is opened again.
    drop(opened);
    let again = Table::open(&path).expect("open after the drop");
    assert_eq!(again.description(), &trips());
    assert_in_use(&path);
    again.close().expect("close");

    // The lock file stays, and holds no data.
    let lock = std::fs::metadata(path.join("lock")).expect("the lock file is there");
    assert_eq!(lock.len(), 0);
}
