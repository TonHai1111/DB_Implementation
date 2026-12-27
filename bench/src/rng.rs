//! The random numbers of the performance program.
//!
//! A small generator written here, so that the crate needs no dependency
//! and the same seed gives the same numbers on every machine and with every
//! version of the toolchain. It is SplitMix64: a counter that grows by a
//! fixed odd step, and a mixing function over the counter.

/// A generator of random numbers. The same seed gives the same numbers.
#[derive(Debug, Clone)]
pub(crate) struct Rng {
    state: u64,
}

impl Rng {
    pub(crate) fn new(seed: u64) -> Rng {
        Rng { state: seed }
    }

    /// The next number, anywhere in `u64`.
    pub(crate) fn next(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = self.state;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        mixed ^ (mixed >> 31)
    }

    /// The next number, below `bound`. `bound` must not be 0.
    ///
    /// The numbers are a little uneven when `bound` is not a power of two,
    /// by less than `bound` in 2^64. That does not matter to a workload.
    pub(crate) fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_numbers_are_those_of_splitmix64() {
        // The first numbers of SplitMix64 for the seed 0, as published with
        // the generator.
        let mut rng = Rng::new(0);
        assert_eq!(rng.next(), 0xE220_A839_7B1D_CDAF);
        assert_eq!(rng.next(), 0x6E78_9E6A_A1B9_65F4);
        assert_eq!(rng.next(), 0x06C4_5D18_8009_454F);
    }

    #[test]
    fn the_same_seed_gives_the_same_numbers() {
        let mut one = Rng::new(42);
        let mut two = Rng::new(42);
        for _ in 0..100 {
            assert_eq!(one.next(), two.next());
        }
    }

    #[test]
    fn another_seed_gives_other_numbers() {
        let mut one = Rng::new(42);
        let mut two = Rng::new(43);
        let same = (0..100).filter(|_| one.next() == two.next()).count();
        assert_eq!(same, 0);
    }

    #[test]
    fn below_stays_below_its_bound_and_reaches_every_number() {
        let mut rng = Rng::new(7);
        let mut seen = [false; 10];
        for _ in 0..1_000 {
            let number = rng.below(10);
            assert!(number < 10);
            seen[number as usize] = true;
        }
        assert_eq!(seen, [true; 10]);
        assert_eq!(rng.below(1), 0);
    }
}
