//! What one run of the performance program does.

use std::fmt;
use std::str::FromStr;

use pli_local::KeyType;

use crate::key_type::FLOAT_EXACT_LIMIT;
use crate::keys::highest_key;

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
    /// The number of keys that are deleted after the puts, chosen from the
    /// seed. No key is deleted twice. At most `keys`. 0 unless asked for.
    pub deletes: usize,
    /// The number of threads that put the keys. Every key is put once,
    /// whatever this number. At least 1, and 1 unless asked for: the keys
    /// are then put one after the other, in the order of the pattern.
    pub writers: usize,
    /// The number of threads that run the lookups while one more thread
    /// puts more keys. With 0, the default, the lookups run one after the
    /// other and nothing is put beside them.
    pub readers: usize,
    /// The key type of the store. The keys of the pattern are numbers, and
    /// each is turned into a key of this type by a rule that keeps their
    /// order. `u64` unless asked for.
    pub key_type: KeyType,
    /// The number of nearest searches, which run after the scans, in one
    /// thread. `None` unless asked for, and then it is
    /// [`DEFAULT_NEAREST`] on a store of number keys and 0 on a store of
    /// text keys, which has no nearest search: two texts have no distance.
    /// [`Config::nearest_searches`] gives the number of a run.
    pub nearest: Option<usize>,
    /// The number of keys each nearest search asks for. At least 1.
    pub nearest_k: usize,
}

/// The number of nearest searches of a run on number keys when none is
/// asked for.
pub const DEFAULT_NEAREST: usize = 100;

/// The highest number of writer threads and of reader threads of a run.
pub const MAX_THREADS: usize = 256;

impl Config {
    /// Checks the values that depend on each other or have a limit. The
    /// error says which value is wrong and why.
    pub fn check(&self) -> Result<(), String> {
        if self.deletes > self.keys {
            return Err(format!(
                "cannot delete {} keys of {}: --deletes must not be above --keys",
                self.deletes, self.keys
            ));
        }
        if self.writers == 0 {
            return Err("--writers must be at least 1: a thread has to put the keys".to_string());
        }
        for (option, threads) in [("--writers", self.writers), ("--readers", self.readers)] {
            if threads > MAX_THREADS {
                return Err(format!(
                    "{option} must not be above {MAX_THREADS}: {threads} threads are too many"
                ));
            }
        }
        if self.nearest_k == 0 {
            return Err(
                "--nearest-k must be at least 1: a nearest search asks for a key".to_string(),
            );
        }
        if self.key_type == KeyType::Text && self.nearest_searches() > 0 {
            return Err(format!(
                "the nearest search needs number keys: --key-type text takes no \
                 --nearest above 0, and {} were asked for",
                self.nearest_searches()
            ));
        }
        if self.key_type == KeyType::Float {
            if let Some(highest) = self.highest_key() {
                if highest >= u128::from(FLOAT_EXACT_LIMIT) {
                    return Err(format!(
                        "--key-type float cannot take this configuration: it can make \
                         the key {highest}, and the numbers from 2^53 = \
                         {FLOAT_EXACT_LIMIT} on are not all exact as an f64, so two \
                         keys could become one: use fewer --keys or another key type"
                    ));
                }
            }
        }
        Ok(())
    }

    /// The number of nearest searches of a run: the number that was asked
    /// for, and without one [`DEFAULT_NEAREST`] for number keys and 0 for
    /// text keys.
    pub fn nearest_searches(&self) -> usize {
        self.nearest.unwrap_or(match self.key_type {
            KeyType::U64 | KeyType::I64 | KeyType::Float => DEFAULT_NEAREST,
            KeyType::Text => 0,
        })
    }

    /// The highest number a run of this configuration can make a key of,
    /// whatever the seed, or `None` when it puts no key. With reader
    /// threads the keys of the pattern are put again, each moved up by one
    /// more than the highest of them, so the highest key is then twice the
    /// highest of the pattern and one more.
    fn highest_key(&self) -> Option<u128> {
        let highest = highest_key(self.pattern, self.keys)?;
        Some(if self.readers > 0 {
            highest * 2 + 1
        } else {
            highest
        })
    }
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
            deletes: 0,
            writers: 1,
            readers: 0,
            key_type: KeyType::U64,
            nearest: None,
            nearest_k: 10,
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
        assert_eq!(config.deletes, 0);
        assert_eq!(config.writers, 1);
        assert_eq!(config.readers, 0);
        assert_eq!(config.key_type, KeyType::U64);
        assert_eq!(config.nearest, None);
        assert_eq!(config.nearest_searches(), 100);
        assert_eq!(config.nearest_k, 10);
        assert_eq!(config.check(), Ok(()));
    }

    /// The number of drifting keys whose highest key is the first that is
    /// not below 2^53: the last position is 100 times one less than this,
    /// and the spread reaches 1,599 above it.
    const DRIFTING_KEYS_TOO_MANY: usize = 90_071_992_547_395;

    #[test]
    fn float_keys_are_refused_when_a_key_can_be_2_to_the_power_53_or_more() {
        let config = |pattern, keys, readers, key_type| Config {
            pattern,
            keys,
            readers,
            key_type,
            ..Config::default()
        };
        let float = KeyType::Float;
        let limit: u128 = 1 << 53;

        // Drifting: the last key that fits, and the first that does not.
        let fits = config(Pattern::Drifting, DRIFTING_KEYS_TOO_MANY - 1, 0, float);
        assert_eq!(fits.highest_key(), Some(limit - 93));
        assert_eq!(fits.check(), Ok(()));
        let too_many = config(Pattern::Drifting, DRIFTING_KEYS_TOO_MANY, 0, float);
        assert_eq!(too_many.highest_key(), Some(limit + 7));
        let error = too_many.check().expect_err("a key of 2^53 or more");
        assert!(error.contains("--key-type float"), "{error}");
        assert!(error.contains("9007199254740999"), "{error}");
        assert!(error.contains("2^53 = 9007199254740992"), "{error}");
        assert!(error.contains("not all exact as an f64"), "{error}");

        // Sequential: the first key is below 2^32, so the highest key is
        // 2^53 with 2^53 - 2^32 + 2 keys, and one below it with one fewer.
        let keys = (1usize << 53) - (1 << 32) + 2;
        let fits = config(Pattern::Sequential, keys - 1, 0, float);
        assert_eq!(fits.highest_key(), Some(limit - 1));
        assert_eq!(fits.check(), Ok(()));
        let too_many = config(Pattern::Sequential, keys, 0, float);
        assert_eq!(too_many.highest_key(), Some(limit));
        assert!(too_many.check().is_err());

        // With reader threads the keys are put again, above the highest:
        // half as many keys reach the limit.
        let half = DRIFTING_KEYS_TOO_MANY / 2 + 1;
        assert_eq!(config(Pattern::Drifting, half, 0, float).check(), Ok(()));
        let error = config(Pattern::Drifting, half, 1, float).check();
        assert!(error.expect_err("too high").contains("--key-type float"));

        // The random keys are below 2^40 whatever their number, and the
        // defaults are far below the limit.
        assert_eq!(
            config(Pattern::Random, usize::MAX, 4, float).check(),
            Ok(())
        );
        for pattern in Pattern::ALL {
            assert_eq!(config(pattern, 100_000, 4, float).check(), Ok(()));
            assert_eq!(config(pattern, 0, 4, float).check(), Ok(()));
        }
    }

    #[test]
    fn the_other_key_types_take_a_configuration_that_float_refuses() {
        for key_type in [KeyType::U64, KeyType::I64, KeyType::Text] {
            let config = Config {
                pattern: Pattern::Drifting,
                keys: DRIFTING_KEYS_TOO_MANY,
                key_type,
                ..Config::default()
            };
            assert_eq!(config.check(), Ok(()), "{}", key_type.name());
        }
    }

    #[test]
    fn more_deletes_than_keys_are_refused() {
        let config = |keys, deletes| Config {
            keys,
            deletes,
            ..Config::default()
        };
        assert_eq!(config(10, 10).check(), Ok(()));
        let error = config(10, 11).check().expect_err("too many deletes");
        assert!(error.contains("cannot delete 11 keys of 10"), "{error}");
        assert!(error.contains("--deletes must not be above --keys"));
    }

    #[test]
    fn no_writer_and_too_many_threads_are_refused() {
        let config = |writers, readers| Config {
            writers,
            readers,
            ..Config::default()
        };
        assert_eq!(config(MAX_THREADS, MAX_THREADS).check(), Ok(()));
        assert_eq!(config(1, 0).check(), Ok(()));
        let error = config(0, 0).check().expect_err("no writer");
        assert!(error.contains("--writers must be at least 1"), "{error}");
        let error = config(MAX_THREADS + 1, 0).check().expect_err("writers");
        assert!(error.contains("--writers must not be above 256"), "{error}");
        let error = config(1, MAX_THREADS + 1).check().expect_err("readers");
        assert!(error.contains("--readers must not be above 256"), "{error}");
    }

    #[test]
    fn a_run_makes_100_nearest_searches_on_number_keys_and_none_on_text_keys() {
        let config = |key_type, nearest| Config {
            key_type,
            nearest,
            ..Config::default()
        };
        for key_type in [KeyType::U64, KeyType::I64, KeyType::Float] {
            assert_eq!(config(key_type, None).nearest_searches(), 100);
            assert_eq!(config(key_type, Some(0)).nearest_searches(), 0);
            assert_eq!(config(key_type, Some(7)).nearest_searches(), 7);
            assert_eq!(config(key_type, Some(7)).check(), Ok(()));
        }
        assert_eq!(config(KeyType::Text, None).nearest_searches(), 0);
        assert_eq!(config(KeyType::Text, None).check(), Ok(()));
        assert_eq!(config(KeyType::Text, Some(0)).check(), Ok(()));
    }

    #[test]
    fn nearest_searches_on_text_keys_are_refused() {
        for nearest in [1, 100] {
            let config = Config {
                key_type: KeyType::Text,
                nearest: Some(nearest),
                ..Config::default()
            };
            assert_eq!(config.nearest_searches(), nearest);
            let error = config.check().expect_err("text keys have no distance");
            assert!(
                error.contains("the nearest search needs number keys"),
                "{error}"
            );
            assert!(error.contains("--key-type text"), "{error}");
        }
    }

    #[test]
    fn a_nearest_search_for_no_key_is_refused() {
        for (key_type, nearest) in [
            (KeyType::U64, None),
            (KeyType::Float, Some(0)),
            (KeyType::Text, None),
        ] {
            let config = Config {
                key_type,
                nearest,
                nearest_k: 0,
                ..Config::default()
            };
            let error = config.check().expect_err("no key asked for");
            assert!(error.contains("--nearest-k must be at least 1"), "{error}");
        }
        let one = Config {
            nearest_k: 1,
            ..Config::default()
        };
        assert_eq!(one.check(), Ok(()));
    }
}
