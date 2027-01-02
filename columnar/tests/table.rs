//! Integration test of the public API: a table is made on a folder from a
//! description, closed and opened again, and its folder is open in one
//! table at a time.

use pli_columnar::{
    ColumnType, Description, DescriptionError, Error, Projection, Table, TableColumn,
};

fn description() -> Description {
    Description::new(
        [
            TableColumn::new("id", ColumnType::Int),
            TableColumn::new("price", ColumnType::Float),
            TableColumn::new("name", ColumnType::Text),
        ],
        [
            Projection::new("by_id", ["id", "name"], "id"),
            Projection::new("by_price", ["price"], "price"),
        ],
    )
    .expect("a description")
}

#[test]
fn a_table_is_made_closed_and_opened_with_its_description() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("table");

    let table = Table::create(&path, description()).expect("create");
    assert_eq!(table.description(), &description());
    table.close().expect("close");

    let table = Table::open(&path).expect("open");
    assert_eq!(table.description(), &description());
    let columns = table.description().columns();
    assert_eq!(columns[1].name(), "price");
    assert_eq!(columns[1].column_type(), ColumnType::Float);
    let projections = table.description().projections();
    assert_eq!(projections[0].name(), "by_id");
    assert_eq!(projections[0].columns(), ["id", "name"]);
    assert_eq!(projections[0].indexed(), "id");
}

#[test]
fn a_folder_is_open_in_one_table_at_a_time() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let table = Table::create(folder.path(), description()).expect("create");
    let error = Table::open(folder.path()).expect_err("the table is open");
    assert!(matches!(error, Error::InUse), "{error:?}");
    table.close().expect("close");

    let table = Table::open(folder.path()).expect("open after the close");
    assert!(matches!(Table::open(folder.path()), Err(Error::InUse)));
    drop(table);
    Table::open(folder.path()).expect("open after the drop");
}

#[test]
fn a_folder_with_no_table_is_not_opened_and_one_with_a_table_not_made_again() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    assert!(matches!(Table::open(folder.path()), Err(Error::NoTable)));
    Table::create(folder.path(), description())
        .expect("create")
        .close()
        .expect("close");
    assert!(matches!(
        Table::create(folder.path(), description()),
        Err(Error::TableExists)
    ));
}

#[test]
fn a_description_that_breaks_a_rule_is_refused_with_the_name() {
    let error = Description::new(
        [TableColumn::new("id", ColumnType::Int)],
        [Projection::new("by_id", ["id", "cost"], "id")],
    )
    .expect_err("a column the table does not have");
    assert_eq!(
        error,
        DescriptionError::UnknownColumn {
            projection: "by_id".to_string(),
            column: "cost".to_string(),
        }
    );
}
