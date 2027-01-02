//! The portable PLI key-value store.

mod check;
mod error;
mod options;
mod store;
mod store_list;

pub use check::{check, key_type, Problem};
pub use error::Error;
pub use options::Options;
pub use pli_engine::{FloatKey, Interval, Key, KeyType, NumberKey};
pub use store::{Counts, Stats, Store};
pub use store_list::StoreListError;
