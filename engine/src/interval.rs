//! A range of keys, closed at both ends.

/// The keys from `low` to `high`, both included.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Interval {
    low: u64,
    high: u64,
}

impl Interval {
    /// Makes the interval `[low, high]`. Returns `None` when `low > high`.
    pub fn new(low: u64, high: u64) -> Option<Interval> {
        if low > high {
            return None;
        }
        Some(Interval { low, high })
    }

    /// True when the two intervals share at least one key.
    pub fn overlaps(&self, other: &Interval) -> bool {
        self.low <= other.high && other.low <= self.high
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn interval(low: u64, high: u64) -> Interval {
        Interval::new(low, high).expect("low <= high")
    }

    #[test]
    fn new_rejects_low_above_high() {
        assert_eq!(Interval::new(5, 4), None);
    }

    #[test]
    fn new_accepts_a_single_point() {
        let point = interval(7, 7);
        assert_eq!(point.low, 7);
        assert_eq!(point.high, 7);
        assert!(point.overlaps(&point));
        assert!(point.overlaps(&interval(0, 7)));
        assert!(!point.overlaps(&interval(8, 9)));
    }

    #[test]
    fn intervals_apart_do_not_overlap() {
        let middle = interval(10, 20);
        let below = interval(0, 8);
        let above = interval(22, 30);
        assert!(!middle.overlaps(&below));
        assert!(!below.overlaps(&middle));
        assert!(!middle.overlaps(&above));
        assert!(!above.overlaps(&middle));
    }

    #[test]
    fn intervals_touching_at_one_end_overlap() {
        let middle = interval(10, 20);
        let below = interval(0, 10);
        let above = interval(20, 30);
        assert!(middle.overlaps(&below));
        assert!(below.overlaps(&middle));
        assert!(middle.overlaps(&above));
        assert!(above.overlaps(&middle));
    }

    #[test]
    fn interval_inside_another_overlaps() {
        let outer = interval(10, 20);
        let inner = interval(12, 15);
        assert!(outer.overlaps(&inner));
        assert!(inner.overlaps(&outer));
    }

    #[test]
    fn identical_intervals_overlap() {
        assert!(interval(10, 20).overlaps(&interval(10, 20)));
    }
}
