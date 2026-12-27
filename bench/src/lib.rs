//! The performance program of the PLI key-value stores, as a library.
//!
//! [`run`] uses the portable store the way a user would: it puts keys in one
//! of three load patterns, closes the store, opens it again, looks keys up
//! and scans key ranges. It returns a [`Report`] with exact counts, which a
//! test can check, and timings, which are only reported.

mod config;
mod error;
mod keys;
mod report;
mod rng;
mod workload;

pub use config::{Config, Pattern};
pub use error::Error;
pub use report::Report;
pub use workload::run;
