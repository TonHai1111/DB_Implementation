//! The performance program of the PLI key-value stores, as a library.
//!
//! [`run`] uses the portable store the way a user would: it puts keys in one
//! of three load patterns, from one thread or from several, deletes some of
//! them when asked to, closes the store, opens it again, looks keys up, from
//! several threads beside a writing thread when asked to, and scans key
//! ranges. The store has keys of one of the four key types: the patterns
//! make numbers, and a rule that keeps their order makes a key of each. On a
//! store of number keys it then searches for the keys nearest to keys chosen
//! from the seed. It returns a [`Report`] with exact counts, which a
//! test can check, and timings, which are only reported.
//!
//! [`program`] is the program `pli-bench` behind its command line: it reads
//! a configuration from the arguments, calls [`run`], prints the report as
//! one table and returns the exit code.

mod config;
mod error;
mod key_type;
mod keys;
mod program;
mod report;
mod rng;
mod workload;

pub use config::{Config, Pattern, MAX_THREADS};
pub use error::Error;
pub use keys::keys;
pub use pli_local::KeyType;
pub use program::program;
pub use report::Report;
pub use workload::run;
