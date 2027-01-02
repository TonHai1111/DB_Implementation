//! The portable PLI columnar database: a table with typed columns, kept in
//! one folder.
//!
//! So far a table is made on a folder from a [`Description`], closed, and
//! opened again, rows are inserted into it, a projection of it is read back
//! whole, and a [`Query`] asks for the rows of a projection whose indexed
//! value is in a range, with the columns it names. A query may add
//! conditions on columns of its projection, each a [`Comparison`] of the
//! value of a column with a value; they are checked row by row, on what
//! the index returned. A table that is closed
//! is opened again as it was: closing writes the rows that wait in memory
//! and the table's list, and opening reads the list. Every row is added
//! to the log of the table before its insert is confirmed, so a table
//! that is dropped without a close, or whose program crashed, opens with
//! every confirmed row, each in every projection. Rows are deleted by
//! their row numbers or by a [`Query`]: a delete puts the row number onto
//! the table's list of deleted rows, which every query skips, and changes
//! no column file. A delete is in the log before it is confirmed too, and
//! a save point writes the list as the file `deleted-rows`. A list of
//! [`Aggregate`] is computed over the rows a [`Query`] selects: how many
//! there are, and the sum, the lowest, the highest and the average of a
//! column, with only the columns that are needed read.

mod aggregate;
mod deleted_rows;
mod description;
mod description_file;
mod error;
mod options;
mod projection_rows;
mod query;
mod row_bytes;
mod table;
mod table_list;
mod value;

pub use aggregate::Aggregate;
pub use deleted_rows::DeletedRowsError;
pub use description::{Description, DescriptionError, Projection, TableColumn, MAX_NAME_LEN};
pub use description_file::DescriptionFileError;
pub use error::{AggregateError, Error, QueryError, RangeEnd, RowError};
pub use options::Options;
pub use pli_engine::ColumnType;
pub use pli_engine::LogError;
pub use query::{Comparison, End, Query};
pub use row_bytes::LogRecordError;
pub use table::{Counts, Table};
pub use table_list::TableListError;
pub use value::{Row, Value};
