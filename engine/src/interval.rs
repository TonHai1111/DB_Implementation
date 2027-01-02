//! A range of keys, closed at both ends.

use crate::key::{Key, NumberKey};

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

impl<K: NumberKey> Interval<K> {
    /// The least distance a key of the interval can have to `key`: the
    /// distance of `key` to itself when the interval contains it, and
    /// otherwise its distance to the nearer end.
    pub fn distance_to(&self, key: &K) -> K::Distance {
        least_distance(&self.low, &self.high, key)
    }
}

/// The least distance a key from `low` to `high` can have to `key`.
pub(crate) fn least_distance<K: NumberKey>(low: &K, high: &K, key: &K) -> K::Distance {
    if key < low {
        key.distance(low)
    } else if key > high {
        key.distance(high)
    } else {
        key.distance(key)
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

    /// `distance_to` on five keys in rising order, for a key inside an
    /// interval, at its ends, below it and above it.
    fn check_distance_to<K: NumberKey>(keys: [K; 5]) {
        let [a, b, c, d, e] = keys;
        let zero = c.distance(&c);
        let middle = Interval::new(b.clone(), d.clone()).expect("low <= high");
        assert_eq!(middle.distance_to(&c), zero, "inside");
        assert_eq!(middle.distance_to(&b), zero, "at the low end");
        assert_eq!(middle.distance_to(&d), zero, "at the high end");
        assert_eq!(middle.distance_to(&a), a.distance(&b), "below");
        assert_eq!(middle.distance_to(&e), e.distance(&d), "above");
        assert!(middle.distance_to(&a) > zero);
        assert!(middle.distance_to(&e) > zero);

        // An interval of one key.
        let point = Interval::new(c.clone(), c.clone()).expect("low <= high");
        assert_eq!(point.distance_to(&c), zero);
        assert_eq!(point.distance_to(&a), a.distance(&c));
        assert_eq!(point.distance_to(&e), e.distance(&c));

        // An interval of all five keys contains each of them.
        let all = Interval::new(a.clone(), e.clone()).expect("low <= high");
        for key in [&a, &b, &c, &d, &e] {
            assert_eq!(all.distance_to(key), zero);
        }
    }

    #[test]
    fn distance_to_of_u64_keys() {
        let range = interval(10, 20);
        assert_eq!(range.distance_to(&15), 0);
        assert_eq!(range.distance_to(&10), 0);
        assert_eq!(range.distance_to(&20), 0);
        assert_eq!(range.distance_to(&4), 6);
        assert_eq!(range.distance_to(&9), 1);
        assert_eq!(range.distance_to(&21), 1);
        assert_eq!(range.distance_to(&u64::MAX), u64::MAX - 20);
        assert_eq!(interval(u64::MAX, u64::MAX).distance_to(&0), u64::MAX);
        check_distance_to::<u64>([0, 1, 2, 3, 4]);
        check_distance_to::<u64>([0, 1, 1 << 40, u64::MAX - 1, u64::MAX]);
    }

    #[test]
    fn distance_to_of_i64_keys() {
        let range = Interval::<i64>::new(-10, 20).expect("low <= high");
        assert_eq!(range.distance_to(&0), 0);
        assert_eq!(range.distance_to(&-10), 0);
        assert_eq!(range.distance_to(&20), 0);
        assert_eq!(range.distance_to(&-14), 4);
        assert_eq!(range.distance_to(&25), 5);
        let top = Interval::new(i64::MAX, i64::MAX).expect("low <= high");
        assert_eq!(top.distance_to(&i64::MIN), u64::MAX);
        check_distance_to::<i64>([-2, -1, 0, 1, 2]);
        check_distance_to::<i64>([i64::MIN, i64::MIN + 1, 0, i64::MAX - 1, i64::MAX]);
    }

    #[test]
    fn distance_to_of_float_keys() {
        let range = Interval::new(float(-1.5), float(2.0)).expect("low <= high");
        assert_eq!(range.distance_to(&float(0.25)), float(0.0));
        assert_eq!(range.distance_to(&float(-1.5)), float(0.0));
        assert_eq!(range.distance_to(&float(2.0)), float(0.0));
        assert_eq!(range.distance_to(&float(-2.0)), float(0.5));
        assert_eq!(range.distance_to(&float(4.5)), float(2.5));
        assert_eq!(
            range.distance_to(&float(f64::INFINITY)),
            float(f64::INFINITY)
        );
        // An interval up to infinity contains infinity.
        let up = Interval::new(float(0.0), float(f64::INFINITY)).expect("low <= high");
        assert_eq!(up.distance_to(&float(f64::INFINITY)), float(0.0));
        assert_eq!(up.distance_to(&float(-3.0)), float(3.0));
        check_distance_to([
            float(-1.5),
            float(-0.0),
            float(0.25),
            float(0.5),
            float(7.0),
        ]);
        check_distance_to([
            float(f64::NEG_INFINITY),
            float(f64::MIN),
            float(0.0),
            float(f64::MAX),
            float(f64::INFINITY),
        ]);
    }
}
