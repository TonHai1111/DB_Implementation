//! A range of keys, closed at both ends.

use crate::key::Key;

/// The keys from `low` to `high`, both included. The keys are of any type
/// that is a [`Key`]; an `Interval` that names no key type is one of `u64`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Interval<K: Key = u64> {
    low: K,
    high: K,
}

impl<K: Key> Interval<K> {
    /// Makes the interval `[low, high]`. Returns `None` when `low > high`.
    pub fn new(low: K, high: K) -> Option<Interval<K>> {
        if low > high {
            return None;
        }
        Some(Interval { low, high })
    }

    /// The smallest key of the interval.
    pub fn low(&self) -> &K {
        &self.low
    }

    /// The largest key of the interval.
    pub fn high(&self) -> &K {
        &self.high
    }

    /// True when `key` is in the interval.
    pub fn contains(&self, key: &K) -> bool {
        &self.low <= key && key <= &self.high
    }

    /// True when the two intervals share at least one key.
    pub fn overlaps(&self, other: &Interval<K>) -> bool {
        self.low <= other.high && other.low <= self.high
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::FloatKey;

    fn interval(low: u64, high: u64) -> Interval {
        Interval::new(low, high).expect("low <= high")
    }

    #[test]
    fn new_rejects_low_above_high() {
        assert_eq!(Interval::<u64>::new(5, 4), None);
    }

    #[test]
    fn low_and_high_give_the_two_ends() {
        let range = interval(3, 9);
        assert_eq!(*range.low(), 3);
        assert_eq!(*range.high(), 9);
    }

    #[test]
    fn contains_the_keys_from_low_to_high_and_no_others() {
        let range = interval(10, 20);
        assert!(range.contains(&10));
        assert!(range.contains(&15));
        assert!(range.contains(&20));
        assert!(!range.contains(&9));
        assert!(!range.contains(&21));
        assert!(interval(0, u64::MAX).contains(&u64::MAX));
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

    /// The checks the issue asks of every key type, on five keys in
    /// rising order: `keys[0] < keys[1] < keys[2] < keys[3] < keys[4]`.
    fn check_key_type<K: Key>(keys: [K; 5]) {
        let [a, b, c, d, e] = keys;
        let make =
            |low: &K, high: &K| Interval::new(low.clone(), high.clone()).expect("low <= high");

        // An interval of one key.
        let point = make(&c, &c);
        assert_eq!(point.low(), &c);
        assert_eq!(point.high(), &c);
        assert!(point.contains(&c));
        assert!(!point.contains(&b));
        assert!(!point.contains(&d));
        assert!(point.overlaps(&point));

        // `low` above `high`.
        assert_eq!(Interval::new(d.clone(), b.clone()), None);
        assert_eq!(Interval::new(b.clone(), a.clone()), None);

        // `contains` at both ends and just outside them.
        let middle = make(&b, &d);
        assert_eq!(middle.low(), &b);
        assert_eq!(middle.high(), &d);
        assert!(middle.contains(&b));
        assert!(middle.contains(&c));
        assert!(middle.contains(&d));
        assert!(!middle.contains(&a));
        assert!(!middle.contains(&e));

        // Intervals that touch at one key.
        let below = make(&a, &b);
        let above = make(&d, &e);
        assert!(middle.overlaps(&below));
        assert!(below.overlaps(&middle));
        assert!(middle.overlaps(&above));
        assert!(above.overlaps(&middle));

        // Intervals that lie apart.
        let low_pair = make(&a, &b);
        let high_pair = make(&c, &d);
        assert!(!low_pair.overlaps(&high_pair));
        assert!(!high_pair.overlaps(&low_pair));
        assert!(!make(&a, &a).overlaps(&make(&e, &e)));

        // One interval holds the other.
        let outer = make(&a, &e);
        let inner = make(&b, &d);
        assert!(outer.overlaps(&inner));
        assert!(inner.overlaps(&outer));
        assert!(outer.overlaps(&point));
        assert!(point.overlaps(&outer));

        // Equal ends make equal intervals, and a clone is equal.
        assert_eq!(make(&b, &d), middle.clone());
        assert_ne!(make(&b, &e), middle);
        assert!(format!("{middle:?}").contains("Interval"));
    }

    fn float(number: f64) -> FloatKey {
        FloatKey::new(number).expect("a number")
    }

    #[test]
    fn intervals_of_u64_keys() {
        check_key_type::<u64>([0, 1, 2, 3, 4]);
        check_key_type::<u64>([0, 1, 1 << 40, u64::MAX - 1, u64::MAX]);
    }

    #[test]
    fn intervals_of_i64_keys() {
        check_key_type::<i64>([-2, -1, 0, 1, 2]);
        check_key_type::<i64>([i64::MIN, i64::MIN + 1, 0, i64::MAX - 1, i64::MAX]);
    }

    #[test]
    fn intervals_of_float_keys() {
        check_key_type([
            float(-1.5),
            float(-0.0),
            float(0.25),
            float(0.5),
            float(7.0),
        ]);
        check_key_type([
            float(f64::NEG_INFINITY),
            float(f64::MIN),
            float(0.0),
            float(f64::MAX),
            float(f64::INFINITY),
        ]);
    }

    #[test]
    fn intervals_of_text_keys() {
        check_key_type(["", "a", "ab", "b", "ba"].map(String::from));
        check_key_type(["Z", "a", "z", "\u{e9}", "\u{4e2d}"].map(String::from));
    }

    #[test]
    fn an_interval_is_copy_when_its_key_type_is() {
        fn is_copy<T: Copy>() {}
        is_copy::<Interval>();
        is_copy::<Interval<u64>>();
        is_copy::<Interval<i64>>();
        is_copy::<Interval<FloatKey>>();
    }

    #[test]
    fn an_interval_that_names_no_key_type_is_one_of_u64() {
        let range: Interval = Interval::new(3, 9).expect("low <= high");
        let same: Interval<u64> = range;
        assert_eq!(same, range);
    }
}
