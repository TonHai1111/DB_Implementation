//! The performance program of the PLI key-value stores, as a library.
//!
//! [`run`] uses the portable store the way a user would: it puts keys in one
//! of three load patterns, from one thread or from several, deletes some of
//! them when asked to, closes the store, opens it again, looks keys up, from
//! several threads beside a writing thread when asked to, and scans key
//! ranges. It returns a [`Report`] with exact counts, which a
//! test can check, and timings, which are only reported.

mod config;
mod error;
mod keys;
mod report;
mod rng;
mod workload;

pub use config::{Config, Pattern, MAX_THREADS};
pub use error::Error;
pub use keys::keys;
pub use report::Report;
pub use workload::run;
