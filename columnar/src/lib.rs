//! The portable PLI columnar database: a table with typed columns, kept in
//! one folder.
//!
//! So far a table is made on a folder from a [`Description`], closed, and
//! opened again. It holds no rows yet.

mod description;
mod description_file;
mod error;
mod table;

pub use description::{Description, DescriptionError, Projection, TableColumn, MAX_NAME_LEN};
pub use description_file::DescriptionFileError;
pub use error::Error;
pub use pli_engine::ColumnType;
pub use table::Table;
