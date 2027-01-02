//! Integration test of the public API: a table is made on a folder from a
//! description, closed and opened again, and its folder is open in one
//! table at a time. Rows are inserted into it and read back from every
//! projection, a range query gives the rows of a range, and a table that
//! was closed is opened with its rows.

use pli_columnar::{
    ColumnType, Counts, Description, DescriptionError, End, Error, Options, Projection, Query,
    QueryError, Row, RowError, Table, TableColumn, TableListError, Value,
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

fn text(text: &str) -> Value {
    Value::Text(text.to_string())
}

/// The example of `README.md`.
#[test]
fn rows_are_inserted_and_read_back_from_every_projection() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let description = Description::new(
        [
            TableColumn::new("id", ColumnType::Int),
            TableColumn::new("name", ColumnType::Text),
            TableColumn::new("price", ColumnType::Float),
        ],
        [
            Projection::new("by_id", ["id", "name"], "id"),
            Projection::new("by_price", ["price"], "price"),
        ],
    )
    .expect("a description");
    let table = Table::create(folder.path().join("my-table"), description).expect("create");

    let first = table
        .insert(&[Value::Int(7), text("pen"), Value::Float(1.5)])
        .expect("insert");
    assert_eq!(first, 1);
    let numbers = table
        .insert_rows(&[
            vec![Value::Int(3), Value::Missing, Value::Float(0.25)],
            vec![Value::Int(7), text("ink"), Value::Float(9.0)],
        ])
        .expect("insert rows");
    assert_eq!(numbers, [2, 3]);

    let row = |number, values: Vec<Value>| Row { number, values };
    assert_eq!(
        table.rows_of("by_id").expect("rows"),
        [
            row(2, vec![Value::Int(3), Value::Missing]),
            row(1, vec![Value::Int(7), text("pen")]),
            row(3, vec![Value::Int(7), text("ink")]),
        ]
    );
    assert_eq!(
        table.rows_of("by_price").expect("rows"),
        [
            row(2, vec![Value::Float(0.25)]),
            row(1, vec![Value::Float(1.5)]),
            row(3, vec![Value::Float(9.0)]),
        ]
    );
    let error = table.rows_of("by_name").expect_err("no such projection");
    assert!(matches!(error, Error::UnknownProjection(_)), "{error:?}");
    table.close().expect("close");
}

#[test]
fn a_refused_row_changes_nothing() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let table = Table::create(folder.path(), description()).expect("create");
    table
        .insert(&[Value::Int(1), Value::Float(2.0), text("one")])
        .expect("insert");
    let before = table.rows_of("by_id").expect("rows");

    let error = table
        .insert(&[Value::Missing, Value::Float(2.0), text("two")])
        .expect_err("a missing indexed value");
    assert!(
        matches!(&error, Error::Row(RowError::MissingIndexed { column }) if column == "id"),
        "{error:?}"
    );
    assert_eq!(
        error.to_string(),
        "the row is refused: the column \"id\" is indexed, and its value is missing"
    );
    let error = table
        .insert_rows(&[
            vec![Value::Int(2), Value::Float(2.0), text("two")],
            vec![Value::Int(3), Value::Float(2.0)],
        ])
        .expect_err("a row of two values");
    assert!(
        matches!(error, Error::RowOfList { row: 2, .. }),
        "{error:?}"
    );
    assert_eq!(table.rows_of("by_id").expect("rows"), before);
    assert_eq!(table.rows_of("by_price").expect("rows").len(), 1);
}

#[test]
fn a_table_that_is_closed_is_opened_with_its_rows() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let options = Options {
        bucket_rows: 2,
        max_open_buckets: 2,
    };
    let table = Table::create_with(folder.path(), description(), options).expect("create");
    for id in 0..5 {
        table
            .insert(&[Value::Int(id), Value::Float(0.5), Value::Missing])
            .expect("insert");
    }
    assert_eq!(
        table.counts(),
        Counts {
            column_files: 4,
            files_read_by_select: 0,
            column_bytes_read_by_select: 0,
        }
    );
    assert!(folder.path().join("columns-000004").exists());
    let by_id = table.rows_of("by_id").expect("rows");
    let by_price = table.rows_of("by_price").expect("rows");
    assert_eq!(by_id.len(), 5);
    table.close().expect("close");
    // The close wrote the row that waited in memory, of each projection,
    // and the table's list.
    assert!(folder.path().join("columns-000006").exists());
    assert!(folder.path().join("table-list").exists());

    let table = Table::open_with(folder.path(), options).expect("open");
    assert_eq!(
        table.counts(),
        Counts {
            column_files: 6,
            files_read_by_select: 0,
            column_bytes_read_by_select: 0,
        }
    );
    assert_eq!(table.rows_of("by_id").expect("rows"), by_id);
    assert_eq!(table.rows_of("by_price").expect("rows"), by_price);
    assert_eq!(table.select(&Query::new("id")).expect("select"), by_id);
    // The next row gets the next row number.
    let number = table
        .insert(&[Value::Int(5), Value::Float(0.5), Value::Missing])
        .expect("insert");
    assert_eq!(number, 6);

    // Dropped without a close: the row is not there at the next open.
    drop(table);
    let table = Table::open_with(folder.path(), options).expect("open");
    assert_eq!(table.rows_of("by_id").expect("rows"), by_id);

    // A list that was changed is refused.
    drop(table);
    let list = folder.path().join("table-list");
    let mut bytes = std::fs::read(&list).expect("read");
    let last = bytes.len() - 1;
    bytes[last] ^= 0x01;
    std::fs::write(&list, &bytes).expect("write");
    let error = Table::open_with(folder.path(), options).expect_err("a changed list");
    assert!(
        matches!(error, Error::TableList(TableListError::ChecksumMismatch)),
        "{error:?}"
    );
    bytes[last] ^= 0x01;
    std::fs::write(&list, &bytes).expect("write");
    let table = Table::open_with(folder.path(), options).expect("open");

    let zero = Options {
        bucket_rows: 0,
        ..Options::default()
    };
    drop(table);
    let error = Table::open_with(folder.path(), zero).expect_err("0 rows");
    assert!(matches!(error, Error::ZeroBucketRows), "{error:?}");
}

#[test]
fn a_range_query_gives_the_rows_of_a_range_with_the_named_columns() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let options = Options {
        bucket_rows: 2,
        max_open_buckets: 2,
    };
    let table = Table::create_with(folder.path(), description(), options).expect("create");
    for (id, price, name) in [
        (7, 1.5, "pen"),
        (3, 0.25, "cup"),
        (7, 9.0, "ink"),
        (5, 2.0, "pad"),
    ] {
        table
            .insert(&[Value::Int(id), Value::Float(price), text(name)])
            .expect("insert");
    }
    let row = |number, values: Vec<Value>| Row { number, values };

    let query = Query::new("id")
        .low(End::NotIncluded(Value::Int(3)))
        .high(End::Included(Value::Int(7)))
        .columns(["name", "id"]);
    assert_eq!(
        table.select(&query).expect("select"),
        [
            row(4, vec![text("pad"), Value::Int(5)]),
            row(1, vec![text("pen"), Value::Int(7)]),
            row(3, vec![text("ink"), Value::Int(7)]),
        ]
    );
    let counts = table.counts();
    assert!(counts.files_read_by_select >= 1);
    assert!(counts.column_bytes_read_by_select > 0);

    // With no range and no named columns, the projection whole.
    assert_eq!(
        table.select(&Query::new("price")).expect("select"),
        table.rows_of("by_price").expect("rows")
    );

    // The low end above the high end: no row, and no file is read.
    let query = Query::new("price")
        .low(End::Included(Value::Float(2.0)))
        .high(End::Included(Value::Float(1.0)));
    let before = table.counts();
    assert_eq!(table.select(&query).expect("select"), []);
    assert_eq!(table.counts(), before);

    let error = table
        .select(&Query::new("name"))
        .expect_err("not an indexed column");
    assert!(
        matches!(&error, Error::Query(QueryError::NotIndexed { projection, .. }) if projection == "by_id"),
        "{error:?}"
    );
    assert_eq!(
        error.to_string(),
        "the query is refused: the column \"name\" is not the indexed column of a projection: \
         it is in the projection \"by_id\", whose indexed column is \"id\""
    );
    let error = table
        .select(&Query::new("id").columns(["price"]))
        .expect_err("a column of another projection");
    assert_eq!(
        error.to_string(),
        "the query is refused: the column \"price\" is in the projection \"by_price\", \
         and the query is on the projection \"by_id\""
    );
}
