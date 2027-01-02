//! The portable PLI columnar database: a table with typed columns, kept in
//! one folder.
//!
//! So far a table is made on a folder from a [`Description`], closed, and
//! opened again, rows are inserted into it, and a projection of it is read
//! back whole. A table does not remember its rows yet when it is opened
//! again.

mod description;
mod description_file;
mod error;
mod options;
mod projection_rows;
mod table;
mod value;

pub use description::{Description, DescriptionError, Projection, TableColumn, MAX_NAME_LEN};
pub use description_file::DescriptionFileError;
pub use error::{Error, RowError};
pub use options::Options;
pub use pli_engine::ColumnType;
pub use table::{Counts, Table};
pub use value::{Row, Value};
