//! Integration test of the public API: a table is made on a folder from a
//! description, closed and opened again, and its folder is open in one
//! table at a time. Rows are inserted into it and read back from every
//! projection, a range query gives the rows of a range, and a table that
//! was closed is opened with its rows. A table that is dropped without a
//! close is opened with its rows too: they come back from its log. Rows
//! are deleted, by their row numbers and by a query, and stay deleted. A
//! query with conditions gives, and deletes, the rows that pass them all.

use pli_columnar::{
    ColumnType, Comparison, Counts, DeletedRowsError, Description, DescriptionError, End, Error,
    LogError, Options, Projection, Query, QueryError, Row, RowError, Table, TableColumn,
    TableListError, Value,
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
        ..Options::default()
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
            rows_from_log: 0,
            deleted_rows: 0,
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
            rows_from_log: 0,
            deleted_rows: 0,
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

    // Dropped without a close: the row comes back from the log at the
    // next open, in every projection.
    let with_the_row = table.rows_of("by_id").expect("rows");
    drop(table);
    let table = Table::open_with(folder.path(), options).expect("open");
    assert_eq!(table.counts().rows_from_log, 1);
    assert_eq!(table.rows_of("by_id").expect("rows"), with_the_row);
    assert_eq!(with_the_row.len(), 6);
    assert_eq!(table.rows_of("by_price").expect("rows").len(), 6);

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
        ..Options::default()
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

#[test]
fn a_table_that_is_dropped_without_a_close_is_opened_with_every_row() {
    for sync_writes in [false, true] {
        let folder = tempfile::tempdir().expect("a temporary folder");
        // A small log, so that the table makes save points by itself.
        let options = Options {
            bucket_rows: 3,
            max_open_buckets: 2,
            max_log_bytes: 400,
            sync_writes,
        };
        let table = Table::create_with(folder.path(), description(), options).expect("create");
        for id in 0..40 {
            let name = Value::Text(format!("name {id}"));
            let number = table
                .insert(&[Value::Int(id % 7), Value::Float(id as f64), name])
                .expect("insert");
            assert_eq!(number, id as u64 + 1);
        }
        let numbers = table
            .insert_rows(&[
                vec![Value::Int(50), Value::Float(0.25), Value::Missing],
                vec![Value::Int(51), Value::Float(0.75), Value::Missing],
            ])
            .expect("insert");
        assert_eq!(numbers, [41, 42]);
        let by_id = table.rows_of("by_id").expect("rows");
        let by_price = table.rows_of("by_price").expect("rows");
        assert_eq!(by_id.len(), 42);
        // The table made a save point by itself: the list is there.
        assert!(folder.path().join("table-list").exists());
        assert!(
            std::fs::metadata(folder.path().join("log"))
                .expect("the log")
                .len()
                <= 400
        );
        drop(table);

        let table = Table::open_with(folder.path(), options).expect("open");
        assert_eq!(table.rows_of("by_id").expect("rows"), by_id);
        assert_eq!(table.rows_of("by_price").expect("rows"), by_price);
        let from_log = table.counts().rows_from_log;
        assert!((1..42).contains(&from_log), "{from_log}");
        let number = table
            .insert(&[Value::Int(60), Value::Float(6.0), Value::Missing])
            .expect("insert");
        assert_eq!(number, 43);
    }
}

#[test]
fn a_log_that_cannot_be_used_and_a_limit_of_0_are_refused() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let table = Table::create(folder.path(), description()).expect("create");
    table
        .insert(&[Value::Int(1), Value::Float(0.5), Value::Missing])
        .expect("insert");
    drop(table);

    let zero = Options {
        max_log_bytes: 0,
        ..Options::default()
    };
    let error = Table::open_with(folder.path(), zero).expect_err("a limit of 0");
    assert!(matches!(error, Error::ZeroMaxLogBytes), "{error:?}");

    let log = folder.path().join("log");
    let sound = std::fs::read(&log).expect("read");
    let mut bytes = sound.clone();
    bytes[0] = b'X';
    std::fs::write(&log, &bytes).expect("write");
    let error = Table::open(folder.path()).expect_err("a wrong marker");
    assert!(
        matches!(error, Error::Log(LogError::BadMarker)),
        "{error:?}"
    );
    assert_eq!(std::fs::read(&log).expect("read"), bytes);

    // A record that is not a row of the table: the log of a table with
    // one column, which is a sound log.
    std::fs::remove_file(&log).expect("remove the log");
    let other = tempfile::tempdir().expect("a temporary folder");
    let one_column = Description::new(
        [TableColumn::new("id", ColumnType::Int)],
        [Projection::new("by_id", ["id"], "id")],
    )
    .expect("a description");
    let table = Table::create(other.path(), one_column).expect("create");
    table.insert(&[Value::Int(1)]).expect("insert");
    drop(table);
    std::fs::copy(other.path().join("log"), &log).expect("copy the log");
    let error = Table::open(folder.path()).expect_err("a row of another table");
    assert!(
        matches!(error, Error::LogRecord { row: 1, .. }),
        "{error:?}"
    );
    assert!(error.to_string().contains("row 1"), "{error}");

    std::fs::write(&log, &sound).expect("write");
    let table = Table::open(folder.path()).expect("open");
    assert_eq!(table.counts().rows_from_log, 1);
}

#[test]
fn rows_are_deleted_by_their_numbers_and_by_a_query_and_stay_deleted() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let options = Options {
        bucket_rows: 2,
        max_open_buckets: 2,
        ..Options::default()
    };
    let table = Table::create_with(folder.path(), description(), options).expect("create");
    for (id, price, name) in [
        (7, 1.5, "pen"),
        (3, 0.25, "cup"),
        (7, 9.0, "ink"),
        (5, 2.0, "pad"),
        (4, 4.0, "cap"),
    ] {
        table
            .insert(&[Value::Int(id), Value::Float(price), text(name)])
            .expect("insert");
    }
    let numbers = |table: &Table, projection: &str| -> Vec<u64> {
        let rows = table.rows_of(projection).expect("rows");
        rows.iter().map(|row| row.number).collect()
    };

    // By row numbers: a number no row has, and one that is given twice
    // or was deleted before, is not counted.
    assert_eq!(table.delete_rows(&[2, 9, 2]).expect("delete"), 1);
    assert_eq!(table.delete_rows(&[2, 0]).expect("delete"), 0);
    assert_eq!(numbers(&table, "by_id"), [5, 4, 1, 3]);
    assert_eq!(numbers(&table, "by_price"), [1, 4, 5, 3]);
    // By a query: the rows with a price from 2 to 4, in every projection.
    let query = Query::new("price")
        .low(End::Included(Value::Float(2.0)))
        .high(End::Included(Value::Float(4.0)));
    assert_eq!(table.delete(&query).expect("delete"), 2);
    assert_eq!(numbers(&table, "by_id"), [1, 3]);
    assert_eq!(table.select(&query).expect("select"), []);
    assert_eq!(table.counts().deleted_rows, 3);
    // A query that `select` refuses is refused, and deletes nothing.
    let error = table.delete(&Query::new("name")).expect_err("not indexed");
    assert!(
        matches!(error, Error::Query(QueryError::NotIndexed { .. })),
        "{error:?}"
    );
    assert_eq!(numbers(&table, "by_price"), [1, 3]);

    // Dropped without a close, the deletes come back from the log. A row
    // that equals a deleted one is a new row.
    drop(table);
    let table = Table::open_with(folder.path(), options).expect("open");
    assert_eq!(numbers(&table, "by_id"), [1, 3]);
    let again = table
        .insert(&[Value::Int(3), Value::Float(0.25), text("cup")])
        .expect("insert");
    assert_eq!(again, 6);
    assert_eq!(numbers(&table, "by_id"), [6, 1, 3]);
    // Closed, they are in the file `deleted-rows`.
    table.close().expect("close");
    assert!(folder.path().join("deleted-rows").exists());
    let table = Table::open_with(folder.path(), options).expect("open");
    assert_eq!(table.counts().deleted_rows, 3);
    assert_eq!(numbers(&table, "by_id"), [6, 1, 3]);
    assert_eq!(numbers(&table, "by_price"), [6, 1, 3]);

    // A file of deleted rows that was changed is refused.
    drop(table);
    let file = folder.path().join("deleted-rows");
    let mut bytes = std::fs::read(&file).expect("read");
    bytes[20] ^= 0x01;
    std::fs::write(&file, &bytes).expect("write");
    let error = Table::open_with(folder.path(), options).expect_err("a changed file");
    assert!(
        matches!(
            error,
            Error::DeletedRows(DeletedRowsError::ChecksumMismatch)
        ),
        "{error:?}"
    );
    assert_eq!(
        error.to_string(),
        "the file of the deleted rows: the checksum of the file does not fit its bytes"
    );
}

#[test]
fn a_query_with_conditions_gives_and_deletes_the_rows_that_pass_them_all() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let options = Options {
        bucket_rows: 4,
        ..Options::default()
    };
    let table = Table::create_with(folder.path(), description(), options).expect("create");
    // The names of the rows with the ids 1 to 10: every third one has
    // none, and the others are "even" or "odd".
    for id in 1..=10 {
        let name = match (id % 3, id % 2) {
            (0, _) => Value::Missing,
            (_, 0) => text("even"),
            _ => text("odd"),
        };
        let row = [Value::Int(id), Value::Float(id as f64), name];
        table.insert(&row).expect("insert");
    }
    assert!(table.counts().column_files > 0);
    let numbers = |query: &Query| -> Vec<u64> {
        let rows = table.select(query).expect("select");
        rows.iter().map(|row| row.number).collect()
    };

    // A range and a condition on another column of the projection. The
    // rows without a name pass no condition on it.
    let from_2_to_8 = Query::new("id")
        .low(End::Included(Value::Int(2)))
        .high(End::Included(Value::Int(8)));
    let even = from_2_to_8
        .clone()
        .condition("name", Comparison::Equal, text("even"));
    assert_eq!(numbers(&even), [2, 4, 8]);
    let not_even = from_2_to_8
        .clone()
        .condition("name", Comparison::Greater, text("even"));
    assert_eq!(numbers(&not_even), [5, 7]);
    // Two conditions, one of them on the indexed column. The column of a
    // condition is in the answer only when it is named.
    let query = even
        .clone()
        .condition("id", Comparison::Less, Value::Int(8))
        .columns(["id"]);
    assert_eq!(
        table.select(&query).expect("select"),
        [
            Row {
                number: 2,
                values: vec![Value::Int(2)]
            },
            Row {
                number: 4,
                values: vec![Value::Int(4)]
            }
        ]
    );
    // Each of the five comparisons, on the `float` projection.
    let by_price =
        |comparison| Query::new("price").condition("price", comparison, Value::Float(9.0));
    assert_eq!(numbers(&by_price(Comparison::Equal)), [9]);
    assert_eq!(numbers(&by_price(Comparison::Less)).len(), 8);
    assert_eq!(numbers(&by_price(Comparison::LessOrEqual)).len(), 9);
    assert_eq!(numbers(&by_price(Comparison::Greater)), [10]);
    assert_eq!(numbers(&by_price(Comparison::GreaterOrEqual)), [9, 10]);

    // A refused condition names its column, for `select` and `delete`.
    let refused = from_2_to_8
        .clone()
        .condition("price", Comparison::Equal, Value::Float(1.0));
    for error in [
        table.select(&refused).expect_err("a refused query"),
        table.delete(&refused).expect_err("a refused query"),
    ] {
        assert_eq!(
            error.to_string(),
            "the query is refused: a condition names the column \"price\", which is in \
             the projection \"by_price\", and the query is on the projection \"by_id\""
        );
        assert!(matches!(
            error,
            Error::Query(QueryError::ConditionOtherProjection { .. })
        ));
    }

    // A delete with a condition deletes the rows that pass it, and no
    // other row of the range.
    assert_eq!(table.delete(&even).expect("delete"), 3);
    assert_eq!(numbers(&from_2_to_8), [3, 5, 6, 7]);
    assert_eq!(numbers(&Query::new("price")), [1, 3, 5, 6, 7, 9, 10]);
    table.close().expect("close");
}
