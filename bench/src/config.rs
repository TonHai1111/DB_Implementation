//! What one run of the performance program does.

use std::fmt;
use std::str::FromStr;

/// The order and the place of the keys that are put.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pattern {
    /// Keys in ascending order, each one above the key before it. The seed
    /// chooses the first key.
    Sequential,
    /// Keys spread evenly over a fixed key range, the numbers below 2^40,
    /// in random order.
    Random,
    /// Keys that move upward over time, with a random spread around the
    /// current position, like timestamps that arrive a little out of order.
    Drifting,
}

impl Pattern {
    /// Every pattern, in the order the program lists them.
    pub const ALL: [Pattern; 3] = [Pattern::Sequential, Pattern::Random, Pattern::Drifting];

    /// The name of the pattern on the command line and in the table.
    pub fn name(self) -> &'static str {
        match self {
            Pattern::Sequential => "sequential",
            Pattern::Random => "random",
            Pattern::Drifting => "drifting",
        }
    }
}

impl fmt::Display for Pattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl FromStr for Pattern {
    type Err = String;

    fn from_str(name: &str) -> Result<Pattern, String> {
        Pattern::ALL
            .into_iter()
            .find(|pattern| pattern.name() == name)
            .ok_or_else(|| {
                format!("unknown load pattern {name:?}: use sequential, random or drifting")
            })
    }
}

/// The configuration of one run. `Config::default()` gives the defaults of
/// the program.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Config {
    /// The number of keys that are put. No key is put twice.
    pub keys: usize,
    /// The load pattern: the order and the place of the keys.
    pub pattern: Pattern,
    /// The seed of the random numbers. The same seed gives the same keys,
    /// the same lookups and the same scans.
    pub seed: u64,
    /// The number of entries a bucket of the store holds. At least 1.
    pub bucket_capacity: usize,
    /// The number of point lookups. Each one looks for a key that was put.
    pub lookups: usize,
    /// The number of scans.
    pub scans: usize,
    /// The width of a scan in keys: each scan covers this many of the keys
    /// that were put, from one of them up to the one this many places above
    /// it in key order. With fewer keys than this, a scan covers them all.
    pub scan_width: usize,
    /// Whether the store forces every put to disk before it confirms it:
    /// `Options::sync_writes` of the store. Off unless asked for.
    pub sync_writes: bool,
}

impl Default for Config {
    fn default() -> Config {
        Config {
            keys: 100_000,
            pattern: Pattern::Sequential,
            seed: 1,
            bucket_capacity: 1000,
            lookups: 1000,
            scans: 100,
            scan_width: 100,
            sync_writes: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pattern_is_read_back_from_its_name() {
        for pattern in Pattern::ALL {
            assert_eq!(pattern.name().parse::<Pattern>(), Ok(pattern));
            assert_eq!(pattern.to_string(), pattern.name());
        }
        assert_eq!("drifting".parse::<Pattern>(), Ok(Pattern::Drifting));
    }

    #[test]
    fn an_unknown_pattern_name_is_refused_with_the_names_that_exist() {
        let error = "zipf".parse::<Pattern>().expect_err("not a pattern");
        assert!(error.contains("zipf"));
        assert!(error.contains("sequential, random or drifting"));
    }

    #[test]
    fn the_default_configuration_is_a_run_of_100_000_keys() {
        let config = Config::default();
        assert_eq!(config.keys, 100_000);
        assert_eq!(config.pattern, Pattern::Sequential);
        assert_eq!(config.seed, 1);
        assert_eq!(config.bucket_capacity, 1000);
        assert_eq!(config.lookups, 1000);
        assert_eq!(config.scans, 100);
        assert_eq!(config.scan_width, 100);
        assert!(!config.sync_writes);
    }
}
