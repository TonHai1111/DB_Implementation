//! How the times of one kind of operation are spread: how many were
//! measured, the median, the time that 99 in 100 are at or below, and the
//! longest.
//!
//! The rule for picking a value from the times: sort them from the shortest
//! to the longest. The time that `k` in 100 are at or below is the one at
//! place `n * k / 100`, rounded up, where `n` is the number of times and
//! the first place is 1. That is the shortest of the times for which it is
//! true that at least `k` in 100 of all times are at or below it. The
//! median is that time for `k` = 50, so of an even number of times it is
//! the lower of the two in the middle. The value is always one of the
//! times that were measured: none is worked out between two of them. With
//! one time, every value is that time. With no times there is no value.

use std::time::Duration;

/// How the times of one kind of operation are spread.
///
/// The count follows from the configuration alone. The three times are
/// timings: reported and never checked against a fixed value. They are in
/// order: the median is not above the time of 99 in 100, and that is not
/// above the longest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Spread {
    /// Count: how many times were measured. With 0 the three times below
    /// are zero and stand for nothing.
    pub(crate) count: u64,
    /// Timing: the time that 50 in 100 are at or below.
    pub(crate) median: Duration,
    /// Timing: the time that 99 in 100 are at or below.
    pub(crate) ninety_nine: Duration,
    /// Timing: the longest time.
    pub(crate) longest: Duration,
}

impl Spread {
    /// The spread of no times.
    pub(crate) const NOTHING: Spread = Spread {
        count: 0,
        median: Duration::ZERO,
        ninety_nine: Duration::ZERO,
        longest: Duration::ZERO,
    };

    /// The spread of `times`, which are in any order.
    pub(crate) fn of(mut times: Vec<Duration>) -> Spread {
        times.sort_unstable();
        match (
            at_or_below(&times, 50),
            at_or_below(&times, 99),
            times.last(),
        ) {
            (Some(median), Some(ninety_nine), Some(&longest)) => Spread {
                count: times.len() as u64,
                median,
                ninety_nine,
                longest,
            },
            _ => Spread::NOTHING,
        }
    }
}

/// The time that `in_100` in 100 of `sorted` are at or below, by the rule
/// at the top of this file. `sorted` is in order, the shortest first, and
/// `in_100` is from 1 to 100. Nothing for no times.
pub(crate) fn at_or_below(sorted: &[Duration], in_100: usize) -> Option<Duration> {
    // The place, counted from 1: the number of times, times `in_100`,
    // divided by 100 and rounded up.
    let place = (sorted.len() * in_100).div_ceil(100);
    sorted.get(place.checked_sub(1)?).copied()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Times of this many nanoseconds.
    fn times(nanoseconds: &[u64]) -> Vec<Duration> {
        nanoseconds
            .iter()
            .map(|&time| Duration::from_nanos(time))
            .collect()
    }

    /// The count, the median, the time of 99 in 100 and the longest of
    /// times of this many nanoseconds.
    fn spread(nanoseconds: &[u64]) -> (u64, u64, u64, u64) {
        let spread = Spread::of(times(nanoseconds));
        let nanos = |time: Duration| time.as_nanos() as u64;
        (
            spread.count,
            nanos(spread.median),
            nanos(spread.ninety_nine),
            nanos(spread.longest),
        )
    }

    #[test]
    fn an_empty_list_has_no_value() {
        assert_eq!(at_or_below(&[], 50), None);
        assert_eq!(at_or_below(&[], 99), None);
        assert_eq!(Spread::of(Vec::new()), Spread::NOTHING);
        assert_eq!(Spread::NOTHING.count, 0);
    }

    #[test]
    fn with_one_time_every_value_is_that_time() {
        assert_eq!(at_or_below(&times(&[7]), 50), Some(Duration::from_nanos(7)));
        assert_eq!(at_or_below(&times(&[7]), 99), Some(Duration::from_nanos(7)));
        assert_eq!(spread(&[7]), (1, 7, 7, 7));
    }

    #[test]
    fn small_lists_have_known_answers() {
        // Two times: the median is the lower one, 99 in 100 the higher.
        assert_eq!(spread(&[10, 20]), (2, 10, 20, 20));
        // Three: place 2 of 3 is the first with half of the times at or
        // below it.
        assert_eq!(spread(&[10, 20, 30]), (3, 20, 30, 30));
        // Four: the lower of the two in the middle.
        assert_eq!(spread(&[10, 20, 30, 40]), (4, 20, 40, 40));
        assert_eq!(spread(&[10, 20, 30, 40, 50]), (5, 30, 50, 50));
        // Equal times.
        assert_eq!(spread(&[4, 4, 4, 9]), (4, 4, 9, 9));
    }

    #[test]
    fn of_a_hundred_times_one_is_above_the_time_of_99_in_100() {
        let hundred: Vec<u64> = (1..=100).collect();
        assert_eq!(spread(&hundred), (100, 50, 99, 100));
        // One slow time in a hundred does not move the two values, and is
        // the longest.
        let mut one_slow = hundred.clone();
        one_slow[99] = 1_000_000;
        assert_eq!(spread(&one_slow), (100, 50, 99, 1_000_000));
        // With 99 times, and with 101, the place is rounded up.
        assert_eq!(spread(&hundred[..99]), (99, 50, 99, 99));
        let more: Vec<u64> = (1..=101).collect();
        assert_eq!(spread(&more), (101, 51, 100, 101));
        // With 200 times two are above.
        let many: Vec<u64> = (1..=200).collect();
        assert_eq!(spread(&many), (200, 100, 198, 200));
    }

    #[test]
    fn the_times_are_sorted_before_a_value_is_picked() {
        assert_eq!(spread(&[50, 10, 40, 20, 30]), (5, 30, 50, 50));
    }

    #[test]
    fn other_parts_of_100_follow_the_same_rule() {
        let ten = times(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
        let nanos = |in_100| at_or_below(&ten, in_100).map(|time| time.as_nanos());
        assert_eq!(nanos(1), Some(1));
        assert_eq!(nanos(10), Some(1));
        assert_eq!(nanos(11), Some(2));
        assert_eq!(nanos(90), Some(9));
        assert_eq!(nanos(91), Some(10));
        assert_eq!(nanos(100), Some(10));
    }
}
