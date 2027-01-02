//! The index over the buckets' key ranges: which buckets can hold keys in a
//! given range?
//!
//! Inside it is an interval B-tree, the IB-Tree of the papers, in memory.
//! The entries are in the leaves, ordered by the low end of their interval.
//! A node above the leaves keeps, for each child, the lowest low end and the
//! highest high end below that child. A search skips a child whose highest
//! high end is below the searched range, and stops once the low ends are
//! above it. A node that grows past `NODE_CAPACITY` is split in two, so all
//! leaves stay at the same depth.
//!
//! For keys that are numbers the index also gives its buckets nearest
//! first: in the order of the least distance a key of their interval can
//! have to a given key. It works through the tree from the top and puts
//! off the children that are further away, so a search that needs only the
//! nearest buckets looks into a small part of the tree.

use std::cmp::{Ordering, Reverse};
use std::collections::{BinaryHeap, HashSet};

use crate::interval::{least_distance, Interval};
use crate::key::{Key, NumberKey};

/// The highest number of entries in a leaf, and of children in a node above
/// the leaves. A node that gets one more is split in two halves.
const NODE_CAPACITY: usize = 32;

/// The id of a bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BucketId(pub u64);

/// The key intervals of the buckets, each with the id of its bucket. The
/// keys are of any type that is a [`Key`]; an `IntervalIndex` that names no
/// key type is one of `u64`.
#[derive(Debug, Clone)]
pub struct IntervalIndex<K: Key = u64> {
    root: Node<K>,
    len: usize,
}

/// One node of the tree.
#[derive(Debug, Clone)]
enum Node<K: Key> {
    /// The entries, in ascending order of the low end of their interval.
    Leaf(Vec<(Interval<K>, BucketId)>),
    /// The children, in ascending order of their lowest low end. No entry
    /// below a child has a low end above the lowest low end of the next.
    Inner(Vec<Child<K>>),
}

/// A child of a node above the leaves, with what the node keeps about it.
#[derive(Debug, Clone)]
struct Child<K: Key> {
    /// The lowest low end of the intervals below this child.
    low: K,
    /// The highest high end of the intervals below this child.
    max_high: K,
    node: Node<K>,
}

impl<K: Key> Node<K> {
    /// The lowest low end of the intervals in or below this node, which is
    /// not empty.
    fn low(&self) -> K {
        match self {
            Node::Leaf(entries) => entries[0].0.low().clone(),
            Node::Inner(children) => children[0].low.clone(),
        }
    }

    /// The highest high end of the intervals in or below this node, which is
    /// not empty.
    fn max_high(&self) -> K {
        let highest = match self {
            Node::Leaf(entries) => entries.iter().map(|(held, _)| held.high()).max(),
            Node::Inner(children) => children.iter().map(|child| &child.max_high).max(),
        };
        highest.expect("a node is not empty").clone()
    }

    /// Adds the entry below this node. When the node grew past
    /// `NODE_CAPACITY`, its upper half is taken out and returned, as the
    /// child that comes right after this node.
    fn insert(&mut self, interval: Interval<K>, id: BucketId) -> Option<Child<K>> {
        match self {
            Node::Leaf(entries) => {
                let at = entries.partition_point(|(held, _)| held.low() <= interval.low());
                entries.insert(at, (interval, id));
                if entries.len() <= NODE_CAPACITY {
                    return None;
                }
                let upper = entries.split_off(entries.len() / 2);
                Some(Child::of(Node::Leaf(upper)))
            }
            Node::Inner(children) => {
                // The last child that starts at or below the low end, or the
                // first child when the low end is below them all.
                let at = children
                    .partition_point(|child| &child.low <= interval.low())
                    .saturating_sub(1);
                let child = &mut children[at];
                if interval.low() < &child.low {
                    child.low = interval.low().clone();
                }
                if interval.high() > &child.max_high {
                    child.max_high = interval.high().clone();
                }
                let split = child.node.insert(interval, id)?;
                child.max_high = child.node.max_high();
                children.insert(at + 1, split);
                if children.len() <= NODE_CAPACITY {
                    return None;
                }
                let upper = children.split_off(children.len() / 2);
                Some(Child::of(Node::Inner(upper)))
            }
        }
    }

    /// Adds to `ids` the ids of the entries in or below this node whose
    /// interval overlaps `interval`, and to `visited` the nodes looked into.
    fn search(&self, interval: &Interval<K>, ids: &mut Vec<BucketId>, visited: &mut usize) {
        *visited += 1;
        match self {
            Node::Leaf(entries) => {
                for (held, id) in entries {
                    if held.low() > interval.high() {
                        break;
                    }
                    if held.overlaps(interval) {
                        ids.push(*id);
                    }
                }
            }
            Node::Inner(children) => {
                for child in children {
                    if &child.low > interval.high() {
                        break;
                    }
                    if &child.max_high < interval.low() {
                        continue;
                    }
                    child.node.search(interval, ids, visited);
                }
            }
        }
    }
}

impl<K: Key> Child<K> {
    /// The child for a node that is not empty.
    fn of(node: Node<K>) -> Child<K> {
        Child {
            low: node.low(),
            max_high: node.max_high(),
            node,
        }
    }
}

impl<K: Key> Default for IntervalIndex<K> {
    fn default() -> IntervalIndex<K> {
        IntervalIndex {
            root: Node::Leaf(Vec::new()),
            len: 0,
        }
    }
}

impl<K: Key> IntervalIndex<K> {
    /// Makes an empty index.
    pub fn new() -> IntervalIndex<K> {
        IntervalIndex::default()
    }

    /// Records that the bucket `id` holds keys in `interval`. Several buckets
    /// may have the same or overlapping intervals.
    pub fn insert(&mut self, interval: Interval<K>, id: BucketId) {
        self.len += 1;
        if let Some(split) = self.root.insert(interval, id) {
            // The root was split: a new root goes above the two halves.
            let lower = std::mem::replace(&mut self.root, Node::Inner(Vec::new()));
            self.root = Node::Inner(vec![Child::of(lower), split]);
        }
    }

    /// The ids of all buckets whose interval overlaps `interval`, in
    /// ascending order of id. An id is listed once, also when it was inserted
    /// with several intervals that overlap.
    pub fn search(&self, interval: &Interval<K>) -> Vec<BucketId> {
        self.search_counting(interval).0
    }

    /// The answer of `search`, and the number of nodes the search looked
    /// into.
    fn search_counting(&self, interval: &Interval<K>) -> (Vec<BucketId>, usize) {
        let mut ids = Vec::new();
        let mut visited = 0;
        self.root.search(interval, &mut ids, &mut visited);
        ids.sort_unstable();
        ids.dedup();
        (ids, visited)
    }

    /// The number of intervals recorded.
    pub fn len(&self) -> usize {
        self.len
    }

    /// True when no interval is recorded.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

impl<K: NumberKey> IntervalIndex<K> {
    /// Every bucket of the index, each as its id with the least distance a
    /// key of its interval can have to `key`, the `distance_to` of the
    /// interval, in ascending order of that distance. Buckets at the same
    /// distance come in ascending order of id. A bucket that was inserted
    /// with several intervals is given once, with the least of their
    /// distances.
    pub fn nearest_first(&self, key: &K) -> NearestFirst<'_, K> {
        let mut nearest = NearestFirst {
            key: key.clone(),
            waiting: BinaryHeap::new(),
            given: HashSet::new(),
            visited: 0,
        };
        nearest.look_into(&self.root);
        nearest
    }
}

/// The buckets of an index in the order of their distance to a key, which
/// [`IntervalIndex::nearest_first`] returns.
///
/// Why the order is right. `waiting` holds buckets with their distance, and
/// nodes that were not looked into yet, each with the distance of the key
/// to the range from the node's lowest low end to its highest high end.
/// Every interval below the node lies inside that range, and a key further
/// away never has a lower distance, so no bucket below the node is nearer
/// than that. Every bucket not given yet is in `waiting` itself or below a
/// node in `waiting`. The iterator always takes the lowest distance out of
/// `waiting`, and of two that are equal a node before a bucket. So when it
/// takes a bucket, every other bucket in `waiting` is as far or further,
/// and every node in `waiting`, with all below it, is strictly further:
/// nothing not given yet is nearer than the bucket. And every bucket at the
/// same distance is in `waiting` already, because nodes at that distance
/// were looked into first, so the lowest id among them comes first. A node
/// is looked into only when nothing in `waiting` is nearer than the node's
/// distance, which is after every nearer bucket was given.
pub struct NearestFirst<'a, K: NumberKey> {
    key: K,
    /// The buckets found and the nodes put off, the nearest on top.
    waiting: BinaryHeap<Reverse<Waiting<'a, K>>>,
    /// The ids given so far. An id inserted with several intervals is in
    /// `waiting` once for each, and is given for the nearest only.
    given: HashSet<BucketId>,
    /// The number of nodes looked into so far.
    visited: usize,
}

/// A bucket or a node that waits in a [`NearestFirst`].
struct Waiting<'a, K: NumberKey> {
    /// For a bucket the distance of its interval to the key, for a node a
    /// distance that no bucket below it is nearer than.
    distance: K::Distance,
    /// What breaks a tie in the distance: a node comes before a bucket, and
    /// of two buckets the lower id first. For a node `(0, 0)`, and for a
    /// bucket `(1, id)`. Two nodes at the same distance come in any order.
    order: (u8, u64),
    /// The node, or `None` for a bucket.
    node: Option<&'a Node<K>>,
}

impl<K: NumberKey> Ord for Waiting<'_, K> {
    fn cmp(&self, other: &Self) -> Ordering {
        (&self.distance, self.order).cmp(&(&other.distance, other.order))
    }
}

impl<K: NumberKey> PartialOrd for Waiting<'_, K> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<K: NumberKey> PartialEq for Waiting<'_, K> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl<K: NumberKey> Eq for Waiting<'_, K> {}

impl<'a, K: NumberKey> NearestFirst<'a, K> {
    /// Puts what is in `node` into `waiting`: the buckets of a leaf, each
    /// with its distance, and the children of a node above the leaves,
    /// which are not looked into yet.
    fn look_into(&mut self, node: &'a Node<K>) {
        self.visited += 1;
        match node {
            Node::Leaf(entries) => {
                for (held, id) in entries {
                    self.waiting.push(Reverse(Waiting {
                        distance: held.distance_to(&self.key),
                        order: (1, id.0),
                        node: None,
                    }));
                }
            }
            Node::Inner(children) => {
                for child in children {
                    self.waiting.push(Reverse(Waiting {
                        distance: least_distance(&child.low, &child.max_high, &self.key),
                        order: (0, 0),
                        node: Some(&child.node),
                    }));
                }
            }
        }
    }
}

impl<K: NumberKey> Iterator for NearestFirst<'_, K> {
    type Item = (BucketId, K::Distance);

    fn next(&mut self) -> Option<(BucketId, K::Distance)> {
        while let Some(Reverse(nearest)) = self.waiting.pop() {
            match nearest.node {
                Some(node) => self.look_into(node),
                None => {
                    let id = BucketId(nearest.order.1);
                    if self.given.insert(id) {
                        return Some((id, nearest.distance));
                    }
                }
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::FloatKey;

    fn interval(low: u64, high: u64) -> Interval {
        Interval::new(low, high).expect("low <= high")
    }

    fn index_of(ranges: &[(u64, u64, u64)]) -> IntervalIndex {
        let mut index = IntervalIndex::new();
        for &(low, high, id) in ranges {
            index.insert(interval(low, high), BucketId(id));
        }
        index
    }

    fn ids(ids: &[u64]) -> Vec<BucketId> {
        ids.iter().copied().map(BucketId).collect()
    }

    #[test]
    fn a_new_index_is_empty_and_finds_nothing() {
        let index = IntervalIndex::new();
        assert!(index.is_empty());
        assert_eq!(index.len(), 0);
        assert_eq!(index.search(&interval(0, u64::MAX)), []);
    }

    #[test]
    fn len_counts_the_inserted_intervals() {
        let mut index = IntervalIndex::new();
        index.insert(interval(1, 5), BucketId(1));
        assert!(!index.is_empty());
        assert_eq!(index.len(), 1);
        index.insert(interval(1, 5), BucketId(2));
        index.insert(interval(3, 9), BucketId(3));
        assert_eq!(index.len(), 3);
    }

    #[test]
    fn a_bucket_id_wraps_a_u64() {
        let id = BucketId(42);
        assert_eq!(id.0, 42);
        assert!(BucketId(1) < BucketId(2));
    }

    #[test]
    fn intervals_apart_are_found_one_by_one() {
        let index = index_of(&[(0, 9, 1), (20, 29, 2), (40, 49, 3)]);
        assert_eq!(index.search(&interval(0, 9)), ids(&[1]));
        assert_eq!(index.search(&interval(25, 25)), ids(&[2]));
        assert_eq!(index.search(&interval(45, 100)), ids(&[3]));
    }

    #[test]
    fn intervals_touching_at_one_end_are_both_found() {
        let index = index_of(&[(0, 10, 1), (10, 20, 2), (21, 30, 3)]);
        assert_eq!(index.search(&interval(10, 10)), ids(&[1, 2]));
        assert_eq!(index.search(&interval(20, 20)), ids(&[2]));
        assert_eq!(index.search(&interval(20, 21)), ids(&[2, 3]));
    }

    #[test]
    fn nested_intervals_are_found_when_the_search_reaches_them() {
        let index = index_of(&[(0, 100, 1), (40, 60, 2), (45, 50, 3)]);
        assert_eq!(index.search(&interval(47, 48)), ids(&[1, 2, 3]));
        assert_eq!(index.search(&interval(55, 58)), ids(&[1, 2]));
        assert_eq!(index.search(&interval(70, 80)), ids(&[1]));
    }

    #[test]
    fn identical_intervals_are_all_found() {
        let index = index_of(&[(10, 20, 1), (10, 20, 2), (10, 20, 3)]);
        assert_eq!(index.len(), 3);
        assert_eq!(index.search(&interval(10, 20)), ids(&[1, 2, 3]));
        assert_eq!(index.search(&interval(20, 30)), ids(&[1, 2, 3]));
        assert_eq!(index.search(&interval(21, 30)), []);
    }

    #[test]
    fn a_search_matches_none_some_or_all() {
        let index = index_of(&[(10, 20, 1), (15, 30, 2), (40, 50, 3)]);
        assert_eq!(index.search(&interval(0, 9)), []);
        assert_eq!(index.search(&interval(31, 39)), []);
        assert_eq!(index.search(&interval(51, u64::MAX)), []);
        assert_eq!(index.search(&interval(18, 35)), ids(&[1, 2]));
        assert_eq!(index.search(&interval(0, u64::MAX)), ids(&[1, 2, 3]));
    }

    #[test]
    fn the_result_is_in_ascending_order_of_id_whatever_the_insert_order() {
        let index = index_of(&[(0, 9, 7), (0, 9, 2), (5, 6, 9), (1, 3, 1), (2, 8, 4)]);
        assert_eq!(index.search(&interval(0, 9)), ids(&[1, 2, 4, 7, 9]));
        assert_eq!(index.search(&interval(4, 5)), ids(&[2, 4, 7, 9]));
    }

    #[test]
    fn an_id_inserted_with_two_overlapping_intervals_is_listed_once() {
        let index = index_of(&[(0, 9, 5), (5, 15, 5), (0, 3, 2)]);
        assert_eq!(index.len(), 3);
        assert_eq!(index.search(&interval(5, 9)), ids(&[5]));
        assert_eq!(index.search(&interval(0, 9)), ids(&[2, 5]));
    }

    /// A small generator of numbers that look random and are the same on
    /// every run.
    struct Numbers(u64);

    impl Numbers {
        fn next(&mut self) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            self.0 >> 33
        }

        fn below(&mut self, limit: u64) -> u64 {
            self.next() % limit
        }
    }

    /// What the tree looks like: its levels, its nodes and its entries.
    struct Shape {
        levels: usize,
        nodes: usize,
        entries: usize,
    }

    /// Checks everything the tree promises about `node` and what is below
    /// it, and returns its lowest low end, its highest high end and the
    /// number of levels from it down to the leaves.
    fn check_node<K: Key>(node: &Node<K>, is_root: bool, shape: &mut Shape) -> (K, K, usize) {
        shape.nodes += 1;
        match node {
            Node::Leaf(entries) => {
                assert!(!entries.is_empty(), "an empty leaf");
                assert!(entries.len() <= NODE_CAPACITY, "a leaf above the capacity");
                assert!(
                    is_root || entries.len() >= NODE_CAPACITY / 2,
                    "a leaf under half full"
                );
                assert!(
                    entries
                        .windows(2)
                        .all(|two| two[0].0.low() <= two[1].0.low()),
                    "a leaf out of order"
                );
                shape.entries += entries.len();
                let high = entries.iter().map(|(held, _)| held.high()).max();
                (
                    entries[0].0.low().clone(),
                    high.expect("not empty").clone(),
                    1,
                )
            }
            Node::Inner(children) => {
                assert!(children.len() >= 2, "a node with one child");
                assert!(children.len() <= NODE_CAPACITY, "a node above the capacity");
                assert!(
                    is_root || children.len() >= NODE_CAPACITY / 2,
                    "a node under half full"
                );
                let mut levels = None;
                let mut high_before = None;
                let mut max_high: Option<K> = None;
                for child in children {
                    let (low, high, below) = check_node(&child.node, false, shape);
                    assert_eq!(child.low, low, "the lowest low end kept for a child");
                    assert_eq!(child.max_high, high, "the highest high end kept");
                    assert_eq!(*levels.get_or_insert(below), below, "leaves at two depths");
                    if let Some(before) = &high_before {
                        assert!(before <= &child.low, "children out of order");
                    }
                    // The highest low end below the child, for the order.
                    high_before = Some(highest_low(&child.node));
                    max_high = max_high.max(Some(high));
                }
                (
                    children[0].low.clone(),
                    max_high.expect("not empty"),
                    levels.expect("not empty") + 1,
                )
            }
        }
    }

    fn highest_low<K: Key>(node: &Node<K>) -> K {
        match node {
            Node::Leaf(entries) => entries[entries.len() - 1].0.low().clone(),
            Node::Inner(children) => highest_low(&children[children.len() - 1].node),
        }
    }

    /// Checks the whole tree of a filled index and returns its shape.
    fn checked_shape<K: Key>(index: &IntervalIndex<K>) -> Shape {
        let mut shape = Shape {
            levels: 0,
            nodes: 0,
            entries: 0,
        };
        shape.levels = check_node(&index.root, true, &mut shape).2;
        assert_eq!(shape.entries, index.len());
        shape
    }

    /// The ids of the ranges that share a key with `[low, high]`, found by
    /// comparing every range, in ascending order and each once.
    fn direct(ranges: &[(u64, u64, u64)], low: u64, high: u64) -> Vec<BucketId> {
        let mut found: Vec<u64> = ranges
            .iter()
            .filter(|&&(range_low, range_high, _)| range_low <= high && low <= range_high)
            .map(|&(_, _, id)| id)
            .collect();
        found.sort_unstable();
        found.dedup();
        ids(&found)
    }

    #[test]
    fn random_sets_and_searches_match_a_direct_comparison() {
        for seed in 1..=40u64 {
            let mut numbers = Numbers(seed);
            let count = 1 + numbers.below(600);
            // A small key space gives many overlapping and identical
            // intervals, a large one gives intervals apart.
            let keys = [50, 1_000, 1_000_000][(seed % 3) as usize];
            let mut ranges: Vec<(u64, u64, u64)> = Vec::new();
            for n in 0..count {
                // Some ids come twice, with two intervals.
                let id = if n % 7 == 6 { n - 1 } else { n };
                let range = match numbers.below(5) {
                    // Identical to an interval already there.
                    0 if !ranges.is_empty() => {
                        let (low, high, _) = ranges[numbers.below(ranges.len() as u64) as usize];
                        (low, high, id)
                    }
                    // Nested in an interval already there.
                    1 if !ranges.is_empty() => {
                        let (low, high, _) = ranges[numbers.below(ranges.len() as u64) as usize];
                        let inner_low = low + numbers.below(high - low + 1);
                        let inner_high = inner_low + numbers.below(high - inner_low + 1);
                        (inner_low, inner_high, id)
                    }
                    // One key wide.
                    2 => {
                        let key = numbers.below(keys);
                        (key, key, id)
                    }
                    _ => {
                        let low = numbers.below(keys);
                        (low, low + numbers.below(keys / 4 + 1), id)
                    }
                };
                ranges.push(range);
            }
            let index = index_of(&ranges);
            assert_eq!(index.len(), ranges.len());
            checked_shape(&index);

            assert_eq!(
                index.search(&interval(0, u64::MAX)),
                direct(&ranges, 0, u64::MAX)
            );
            for _ in 0..200 {
                let low = numbers.below(keys + keys / 4 + 2);
                let high = low + numbers.below(3) * numbers.below(keys / 8 + 1);
                assert_eq!(
                    index.search(&interval(low, high)),
                    direct(&ranges, low, high),
                    "seed {seed}, search [{low}, {high}]"
                );
            }
        }
    }

    #[test]
    fn a_full_root_is_split_and_a_new_root_goes_above() {
        let mut index = IntervalIndex::new();
        for n in 0..NODE_CAPACITY as u64 {
            index.insert(interval(n * 10, n * 10 + 5), BucketId(n));
        }
        let shape = checked_shape(&index);
        assert_eq!((shape.levels, shape.nodes), (1, 1));

        let n = NODE_CAPACITY as u64;
        index.insert(interval(n * 10, n * 10 + 5), BucketId(n));
        let shape = checked_shape(&index);
        assert_eq!((shape.levels, shape.nodes), (2, 3));
        assert_eq!(index.len(), NODE_CAPACITY + 1);
        for n in 0..=NODE_CAPACITY as u64 {
            assert_eq!(index.search(&interval(n * 10, n * 10)), ids(&[n]));
            assert_eq!(index.search(&interval(n * 10 + 6, n * 10 + 9)), []);
        }
    }

    #[test]
    fn nodes_below_the_root_are_split_and_the_tree_gets_several_levels() {
        // Three orders of arrival: ascending, descending and mixed.
        for order in 0..3 {
            let count = (NODE_CAPACITY * NODE_CAPACITY * 4) as u64;
            let mut numbers = Numbers(7);
            let mut index = IntervalIndex::new();
            let mut nodes_before = 0;
            let mut levels_seen = Vec::new();
            for n in 0..count {
                let place = match order {
                    0 => n,
                    1 => count - 1 - n,
                    _ => numbers.below(count),
                };
                index.insert(interval(place * 10, place * 10 + 5), BucketId(n));
                if n % 97 == 0 || n == count - 1 {
                    let shape = checked_shape(&index);
                    assert!(shape.nodes >= nodes_before, "nodes are never removed");
                    nodes_before = shape.nodes;
                    if levels_seen.last() != Some(&shape.levels) {
                        levels_seen.push(shape.levels);
                    }
                }
            }
            // The tree grew one level at a time, by splits of the root, to
            // more than two levels; with more than two, nodes below the
            // root and above the leaves were split too.
            assert!(levels_seen.len() >= 3, "levels {levels_seen:?}");
            assert!(
                levels_seen.windows(2).all(|two| two[0] + 1 == two[1]),
                "levels {levels_seen:?}"
            );
            let shape = checked_shape(&index);
            assert!(shape.levels >= 3);
            // Every node holds at least half the capacity, so the tree is
            // as low as a balanced tree of that many entries.
            assert!(shape.nodes > count as usize / NODE_CAPACITY);
            assert_eq!(index.search(&interval(0, u64::MAX)).len(), count as usize);
        }
    }

    #[test]
    fn a_narrow_search_on_100_000_intervals_apart_visits_few_nodes() {
        const COUNT: u64 = 100_000;
        // Interval n is [100 n, 100 n + 60]. They arrive in mixed order.
        let mut numbers = Numbers(24);
        let mut arrival: Vec<u64> = (0..COUNT).collect();
        for i in (1..arrival.len()).rev() {
            let j = numbers.below(i as u64 + 1) as usize;
            arrival.swap(i, j);
        }
        let mut index = IntervalIndex::new();
        for &n in &arrival {
            index.insert(interval(n * 100, n * 100 + 60), BucketId(n));
        }
        let shape = checked_shape(&index);
        assert!(shape.nodes >= COUNT as usize / NODE_CAPACITY);

        let mut most = 0;
        for _ in 0..2_000 {
            // One key: in one interval or in the gap after it.
            let key = numbers.below(COUNT * 100);
            let (found, visited) = index.search_counting(&interval(key, key));
            let expected = if key % 100 <= 60 {
                ids(&[key / 100])
            } else {
                ids(&[])
            };
            assert_eq!(found, expected, "key {key}");
            // The intervals are apart, so at most one child of a node can
            // hold the key: one node on each level.
            assert!(visited <= shape.levels, "key {key}: {visited} nodes");
            most = most.max(visited);

            // A range that reaches three intervals: two nodes on a level at
            // most, where the range crosses from one child to the next.
            let n = numbers.below(COUNT - 2);
            let (found, visited) = index.search_counting(&interval(n * 100 + 60, n * 100 + 200));
            assert_eq!(found, ids(&[n, n + 1, n + 2]));
            assert!(visited <= 2 * shape.levels, "from {n}: {visited} nodes");
            most = most.max(visited);
        }
        assert!(most >= shape.levels, "a search that finds goes to a leaf");
        assert!(most * 200 < shape.nodes, "{most} of {} nodes", shape.nodes);
    }

    /// The index of the ranges `(low, high, id)`, whose ends are places
    /// that `key` turns into keys.
    fn index_of_places<K: Key>(
        key: &impl Fn(u64) -> K,
        ranges: &[(u64, u64, u64)],
    ) -> IntervalIndex<K> {
        let mut index = IntervalIndex::new();
        for &(low, high, id) in ranges {
            let interval = Interval::new(key(low), key(high)).expect("low <= high");
            index.insert(interval, BucketId(id));
        }
        index
    }

    /// The checks the issue asks of every key type. `key` gives the key at
    /// a place from 0 to 1,000,000, and a higher place has a higher key.
    fn check_key_type<K: Key>(key: impl Fn(u64) -> K) {
        const PLACES: u64 = 1_000_000;
        let interval =
            |low: u64, high: u64| Interval::new(key(low), key(high)).expect("low <= high");
        for place in [0, 1, 9, 10, 99, 100, 999_999] {
            assert!(key(place) < key(place + 1), "the keys rise with the places");
        }

        // An empty index.
        let index: IntervalIndex<K> = IntervalIndex::new();
        assert!(index.is_empty());
        assert_eq!(index.len(), 0);
        assert_eq!(index.search(&interval(0, PLACES)), []);
        assert_eq!(index.search(&interval(5, 5)), []);

        // One interval.
        let index = index_of_places(&key, &[(10, 20, 7)]);
        assert!(!index.is_empty());
        assert_eq!(index.len(), 1);
        assert_eq!(index.search(&interval(0, PLACES)), ids(&[7]));
        assert_eq!(index.search(&interval(12, 15)), ids(&[7]));
        assert_eq!(index.search(&interval(0, 9)), []);
        assert_eq!(index.search(&interval(21, PLACES)), []);

        // Many equal intervals, more than one node holds.
        let equal: Vec<(u64, u64, u64)> = (0..NODE_CAPACITY as u64 * 5)
            .map(|id| (10, 20, id))
            .collect();
        let index = index_of_places(&key, &equal);
        assert_eq!(index.len(), equal.len());
        assert!(checked_shape(&index).levels >= 2);
        let all: Vec<u64> = (0..equal.len() as u64).collect();
        assert_eq!(index.search(&interval(10, 20)), ids(&all));
        assert_eq!(index.search(&interval(15, 15)), ids(&all));
        assert_eq!(index.search(&interval(20, 30)), ids(&all));
        assert_eq!(index.search(&interval(0, 9)), []);
        assert_eq!(index.search(&interval(21, 30)), []);

        // Intervals that nest.
        let index = index_of_places(&key, &[(0, 100, 1), (40, 60, 2), (45, 50, 3)]);
        assert_eq!(index.search(&interval(47, 48)), ids(&[1, 2, 3]));
        assert_eq!(index.search(&interval(55, 58)), ids(&[1, 2]));
        assert_eq!(index.search(&interval(70, 80)), ids(&[1]));
        assert_eq!(index.search(&interval(101, 200)), []);

        // A search that touches an interval at one key.
        let index = index_of_places(&key, &[(0, 10, 1), (10, 20, 2), (21, 30, 3)]);
        assert_eq!(index.search(&interval(10, 10)), ids(&[1, 2]));
        assert_eq!(index.search(&interval(20, 20)), ids(&[2]));
        assert_eq!(index.search(&interval(20, 21)), ids(&[2, 3]));
        assert_eq!(index.search(&interval(30, 40)), ids(&[3]));
        assert_eq!(index.search(&interval(31, 40)), []);

        // Enough intervals to split nodes on several levels: some apart,
        // some one key wide, some wide with others inside, and every tenth
        // equal to the one before it.
        let count = (NODE_CAPACITY * NODE_CAPACITY * 4) as u64;
        let mut numbers = Numbers(109);
        let mut ranges: Vec<(u64, u64, u64)> = Vec::new();
        let mut levels_seen = Vec::new();
        let mut index = IntervalIndex::new();
        for id in 0..count {
            let (low, high) = if id % 10 == 9 {
                let (low, high, _) = ranges[ranges.len() - 1];
                (low, high)
            } else {
                let low = numbers.below(PLACES / 2);
                let width = match numbers.below(20) {
                    0 => numbers.below(PLACES / 4),
                    1..=3 => 0,
                    _ => numbers.below(200),
                };
                (low, low + width)
            };
            ranges.push((low, high, id));
            index.insert(interval(low, high), BucketId(id));
            if id % 97 == 0 || id == count - 1 {
                let shape = checked_shape(&index);
                if levels_seen.last() != Some(&shape.levels) {
                    levels_seen.push(shape.levels);
                }
            }
        }
        assert_eq!(index.len(), count as usize);
        // The tree grew one level at a time to more than two levels, so
        // nodes below the root and above the leaves were split too.
        assert!(levels_seen.len() >= 3, "levels {levels_seen:?}");
        assert!(
            levels_seen.windows(2).all(|two| two[0] + 1 == two[1]),
            "levels {levels_seen:?}"
        );
        // The answers are those of a comparison of the keys of every range.
        let direct_keys = |low: u64, high: u64| -> Vec<BucketId> {
            let (low, high) = (key(low), key(high));
            let found: Vec<u64> = ranges
                .iter()
                .filter(|&&(range_low, range_high, _)| {
                    key(range_low) <= high && low <= key(range_high)
                })
                .map(|&(_, _, id)| id)
                .collect();
            ids(&found)
        };
        assert_eq!(index.search(&interval(0, PLACES)).len(), count as usize);
        assert_eq!(index.search(&interval(PLACES - 10, PLACES)), []);
        let mut none = 0;
        let mut several = 0;
        for _ in 0..60 {
            let low = numbers.below(PLACES / 2 + PLACES / 4);
            let high = low + numbers.below(3) * numbers.below(500);
            let found = index.search(&interval(low, high));
            assert_eq!(found, direct_keys(low, high), "search [{low}, {high}]");
            // The keys have the order of the places.
            assert_eq!(found, direct(&ranges, low, high), "search [{low}, {high}]");
            match found.len() {
                0 => none += 1,
                1 => {}
                _ => several += 1,
            }
        }
        assert!(none > 0, "some searches should find no interval");
        assert!(several > 0, "some searches should find several intervals");
    }

    #[test]
    fn an_index_of_u64_keys() {
        check_key_type::<u64>(|place| place);
        check_key_type::<u64>(|place| u64::MAX - 1_000_000 + place);
    }

    #[test]
    fn an_index_of_i64_keys() {
        // Keys below and above zero.
        check_key_type::<i64>(|place| place as i64 - 500_000);
        check_key_type::<i64>(|place| i64::MIN + place as i64);
    }

    #[test]
    fn an_index_of_float_keys() {
        // Keys below and above zero, an eighth apart.
        check_key_type(|place| FloatKey::new((place as f64 - 500_000.0) / 8.0).expect("a number"));
    }

    #[test]
    fn an_index_of_text_keys() {
        // The digits of the place, so the order of the bytes is the order
        // of the places.
        check_key_type(|place| format!("{place:07}"));
        check_key_type(|place| format!("cl\u{e9}-{place:07}-\u{4e2d}"));
    }

    #[test]
    fn an_index_that_names_no_key_type_is_one_of_u64() {
        let mut index: IntervalIndex = IntervalIndex::new();
        index.insert(interval(3, 9), BucketId(1));
        let same: IntervalIndex<u64> = index;
        assert_eq!(same.search(&interval(9, 12)), ids(&[1]));
    }

    // The buckets nearest first

    /// The whole order `nearest_first` gives for the key at `place`, with
    /// the number of nodes it looked into.
    fn nearest<K: NumberKey>(
        index: &IntervalIndex<K>,
        key: &impl Fn(u64) -> K,
        place: u64,
    ) -> (Vec<(BucketId, K::Distance)>, usize) {
        let mut nearest = index.nearest_first(&key(place));
        let order: Vec<_> = nearest.by_ref().collect();
        assert!(nearest.next().is_none(), "the iterator stays at its end");
        (order, nearest.visited)
    }

    /// The order `nearest_first` has to give, worked out from every range:
    /// each id once with the least distance of its ranges, sorted by the
    /// distance and then by the id.
    fn direct_nearest<K: NumberKey>(
        key: &impl Fn(u64) -> K,
        ranges: &[(u64, u64, u64)],
        place: u64,
    ) -> Vec<(BucketId, K::Distance)> {
        let searched = key(place);
        let mut all: Vec<(K::Distance, u64)> = ranges
            .iter()
            .map(|&(low, high, id)| {
                let distance = if place < low {
                    key(low).distance(&searched)
                } else if place > high {
                    searched.distance(&key(high))
                } else {
                    searched.distance(&searched)
                };
                (distance, id)
            })
            .collect();
        all.sort();
        let mut seen = HashSet::new();
        all.retain(|&(_, id)| seen.insert(id));
        all.into_iter()
            .map(|(distance, id)| (BucketId(id), distance))
            .collect()
    }

    /// The ids of an order, without the distances.
    fn ids_of<D>(order: &[(BucketId, D)]) -> Vec<u64> {
        order.iter().map(|(id, _)| id.0).collect()
    }

    /// `nearest_first` for one key type. `key` gives the key at a place
    /// from 0 to 1,000,000, and a higher place has a higher key; the
    /// distance of two keys rises with the distance of their places.
    fn check_nearest_first<K: NumberKey>(key: impl Fn(u64) -> K) {
        let zero = key(5).distance(&key(5));
        let check = |ranges: &[(u64, u64, u64)], place: u64, wanted: &[u64]| {
            let index = index_of_places(&key, ranges);
            let (order, _) = nearest(&index, &key, place);
            assert_eq!(order, direct_nearest(&key, ranges, place), "{place}");
            assert_eq!(ids_of(&order), wanted, "{ranges:?}, key at {place}");
            assert!(order.windows(2).all(|two| two[0].1 <= two[1].1));
            order
        };

        // An empty index.
        let empty: IntervalIndex<K> = IntervalIndex::new();
        assert!(empty.nearest_first(&key(7)).next().is_none());

        // One bucket: the key below it, at its ends, inside and above it.
        let one = [(100, 200, 4)];
        assert_eq!(
            check(&one, 40, &[4]),
            [(BucketId(4), key(40).distance(&key(100)))]
        );
        assert_eq!(check(&one, 100, &[4]), [(BucketId(4), zero.clone())]);
        assert_eq!(check(&one, 150, &[4]), [(BucketId(4), zero.clone())]);
        assert_eq!(check(&one, 200, &[4]), [(BucketId(4), zero.clone())]);
        assert_eq!(
            check(&one, 260, &[4]),
            [(BucketId(4), key(200).distance(&key(260)))]
        );

        // Buckets that lie apart.
        let apart = [(100, 200, 3), (300, 400, 1), (600, 700, 2)];
        check(&apart, 0, &[3, 1, 2]);
        check(&apart, 1_000, &[2, 1, 3]);
        check(&apart, 350, &[1, 3, 2]);
        check(&apart, 280, &[1, 3, 2]);
        check(&apart, 510, &[2, 1, 3]);
        check(&apart, 480, &[1, 2, 3]);
        let order = check(&apart, 210, &[3, 1, 2]);
        assert_eq!(order[0].1, key(200).distance(&key(210)));
        assert_eq!(order[1].1, key(210).distance(&key(300)));
        assert_eq!(order[2].1, key(210).distance(&key(600)));

        // Buckets that nest.
        let nested = [(100, 900, 5), (300, 600, 2), (400, 500, 7), (450, 460, 1)];
        check(&nested, 0, &[5, 2, 7, 1]);
        check(&nested, 1_000, &[5, 2, 7, 1]);
        let order = check(&nested, 455, &[1, 2, 5, 7]);
        assert!(order.iter().all(|(_, distance)| distance == &zero));
        check(&nested, 420, &[2, 5, 7, 1]);
        check(&nested, 350, &[2, 5, 7, 1]);
        check(&nested, 700, &[5, 2, 7, 1]);

        // Buckets that are equal: always a tie, so in the order of the ids.
        let equal = [(100, 200, 9), (100, 200, 2), (100, 200, 6)];
        for place in [0, 100, 150, 200, 500] {
            let order = check(&equal, place, &[2, 6, 9]);
            assert!(order.iter().all(|(_, distance)| distance == &order[0].1));
        }

        // Ties: two buckets as far below the key as two others are above
        // it, whatever the order they were inserted in.
        let ties = [
            (310, 400, 8),
            (100, 290, 6),
            (0, 290, 3),
            (310, 350, 1),
            (305, 309, 5),
        ];
        check(&ties, 300, &[5, 1, 3, 6, 8]);
        let ties = [(0, 10, 4), (30, 40, 2), (20, 20, 7)];
        check(&ties, 20, &[7, 2, 4]);

        // A bucket inserted with several intervals is given once, with the
        // least of their distances.
        let several = [(0, 100, 5), (400, 500, 5), (200, 250, 3), (800, 900, 5)];
        let order = check(&several, 390, &[5, 3]);
        assert_eq!(order[0].1, key(390).distance(&key(400)));
        check(&several, 190, &[3, 5]);
        let order = check(&several, 50, &[5, 3]);
        assert_eq!(order[0].1, zero);
        check(&several, 1_000, &[5, 3]);
    }

    fn float_at(place: u64) -> FloatKey {
        FloatKey::new((place as f64 - 500.0) / 8.0).expect("a number")
    }

    #[test]
    fn nearest_first_of_u64_keys() {
        check_nearest_first::<u64>(|place| place);
        check_nearest_first::<u64>(|place| u64::MAX - 1_000_000 + place);
    }

    #[test]
    fn nearest_first_of_i64_keys() {
        check_nearest_first::<i64>(|place| place as i64 - 500);
        check_nearest_first::<i64>(|place| i64::MIN + place as i64);
    }

    #[test]
    fn nearest_first_of_float_keys() {
        check_nearest_first(float_at);
    }

    #[test]
    fn nearest_first_gives_the_distance_of_each_bucket() {
        let index = index_of(&[(10, 20, 1), (40, 50, 2), (0, 100, 3), (60, 60, 4)]);
        let order: Vec<(BucketId, u64)> = index.nearest_first(&30).collect();
        let wanted = [(3, 0), (1, 10), (2, 10), (4, 30)];
        assert_eq!(order, wanted.map(|(id, distance)| (BucketId(id), distance)));
    }

    #[test]
    fn nearest_first_with_infinite_float_keys() {
        let float = |number: f64| FloatKey::new(number).expect("a number");
        let mut index = IntervalIndex::new();
        let ranges = [
            (f64::NEG_INFINITY, -5.0, 1),
            (-1.0, 1.0, 2),
            (3.0, f64::INFINITY, 3),
            (f64::INFINITY, f64::INFINITY, 4),
        ];
        for (low, high, id) in ranges {
            let range = Interval::new(float(low), float(high)).expect("low <= high");
            index.insert(range, BucketId(id));
        }
        let order = |number: f64| -> Vec<(u64, f64)> {
            index
                .nearest_first(&float(number))
                .map(|(id, distance)| (id.0, distance.get()))
                .collect()
        };
        let far = f64::INFINITY;
        assert_eq!(order(2.0), [(2, 1.0), (3, 1.0), (1, 7.0), (4, far)]);
        assert_eq!(order(far), [(3, 0.0), (4, 0.0), (1, far), (2, far)]);
        assert_eq!(order(-far), [(1, 0.0), (2, far), (3, far), (4, far)]);
    }

    /// Ranges from a seed, in a key space of `places` places: some equal
    /// to one before, some nested in one, some one key wide, and some ids
    /// with two ranges.
    fn mixed_ranges(numbers: &mut Numbers, count: u64, places: u64) -> Vec<(u64, u64, u64)> {
        let mut ranges: Vec<(u64, u64, u64)> = Vec::new();
        for n in 0..count {
            let id = if n % 7 == 6 { n - 1 } else { n };
            let range = match numbers.below(5) {
                0 if !ranges.is_empty() => {
                    let (low, high, _) = ranges[numbers.below(ranges.len() as u64) as usize];
                    (low, high, id)
                }
                1 if !ranges.is_empty() => {
                    let (low, high, _) = ranges[numbers.below(ranges.len() as u64) as usize];
                    let inner_low = low + numbers.below(high - low + 1);
                    (
                        inner_low,
                        inner_low + numbers.below(high - inner_low + 1),
                        id,
                    )
                }
                2 => {
                    let place = numbers.below(places);
                    (place, place, id)
                }
                _ => {
                    let low = numbers.below(places);
                    (low, low + numbers.below(places / 40 + 1), id)
                }
            };
            ranges.push(range);
        }
        ranges
    }

    /// An index with nodes on several levels: the whole order for keys
    /// below all ranges, above all and among them matches the direct one.
    fn check_nearest_first_on_several_levels<K: NumberKey>(seed: u64, key: impl Fn(u64) -> K) {
        const PLACES: u64 = 100_000;
        let mut numbers = Numbers(seed);
        let count = (NODE_CAPACITY * NODE_CAPACITY * 3) as u64;
        let ranges: Vec<(u64, u64, u64)> = mixed_ranges(&mut numbers, count, PLACES)
            .into_iter()
            .map(|(low, high, id)| (low + 1_000, high + 1_000, id))
            .collect();
        let index = index_of_places(&key, &ranges);
        let shape = checked_shape(&index);
        assert!(shape.levels >= 3, "{} levels", shape.levels);

        let mut places = vec![0, 999, 1_000, PLACES * 2, PLACES * 3];
        places.extend((0..20).map(|_| numbers.below(PLACES + 2_000)));
        for place in places {
            let (order, visited) = nearest(&index, &key, place);
            assert_eq!(order, direct_nearest(&key, &ranges, place), "{place}");
            assert_eq!(visited, shape.nodes, "the whole order looks into all");
        }
    }

    #[test]
    fn nearest_first_on_several_levels_of_u64_keys() {
        check_nearest_first_on_several_levels::<u64>(31, |place| place);
    }

    #[test]
    fn nearest_first_on_several_levels_of_i64_keys() {
        check_nearest_first_on_several_levels::<i64>(32, |place| place as i64 - 60_000);
    }

    #[test]
    fn nearest_first_on_several_levels_of_float_keys() {
        check_nearest_first_on_several_levels(33, |place| {
            FloatKey::new((place as f64 - 60_000.0) / 8.0).expect("a number")
        });
    }

    #[test]
    fn random_sets_match_a_direct_computation_of_the_nearest_first() {
        for seed in 1..=30u64 {
            let mut numbers = Numbers(seed);
            let count = 1 + numbers.below(600);
            let places = [50, 1_000, 1_000_000][(seed % 3) as usize];
            let ranges = mixed_ranges(&mut numbers, count, places);
            let key = |place: u64| place;
            let index = index_of_places(&key, &ranges);
            for _ in 0..20 {
                let place = numbers.below(places + places / 4 + 2);
                let (order, _) = nearest(&index, &key, place);
                let wanted = direct_nearest(&key, &ranges, place);
                assert_eq!(order, wanted, "seed {seed}, key {place}");
            }
        }
    }

    /// The first few buckets of a large index of ranges apart: they are
    /// the right ones, and few of the nodes were looked into for them.
    fn check_the_first_few_look_into_few_nodes<K: NumberKey>(key: impl Fn(u64) -> K) {
        const BUCKETS: u64 = 20_000;
        let ranges: Vec<(u64, u64, u64)> = (0..BUCKETS).map(|n| (n * 10, n * 10 + 5, n)).collect();
        let index = index_of_places(&key, &ranges);
        let shape = checked_shape(&index);
        assert!(shape.levels >= 3);

        for place in [0, 7, 99_998, 100_003, BUCKETS * 10 + 500] {
            let wanted = direct_nearest(&key, &ranges, place);
            let mut nearest = index.nearest_first(&key(place));
            assert!(
                nearest.visited <= 1,
                "nothing but the root before a bucket is asked for"
            );
            let first: Vec<_> = nearest.by_ref().take(5).collect();
            assert_eq!(first, wanted[..5], "key at {place}");
            let visited = nearest.visited;
            assert!(visited >= shape.levels, "a bucket is in a leaf");
            assert!(visited < shape.nodes, "{visited} of {} nodes", shape.nodes);
            assert!(
                visited * 50 < shape.nodes,
                "{visited} of {} nodes",
                shape.nodes
            );

            // The rest of the order is still right, and looks into all.
            let rest: Vec<_> = nearest.by_ref().collect();
            assert_eq!(rest, wanted[5..], "key at {place}");
            assert_eq!(nearest.visited, shape.nodes);
        }
    }

    #[test]
    fn the_first_few_of_a_large_index_look_into_few_nodes() {
        check_the_first_few_look_into_few_nodes::<u64>(|place| place);
        check_the_first_few_look_into_few_nodes::<i64>(|place| place as i64 - 100_000);
        check_the_first_few_look_into_few_nodes(|place| {
            FloatKey::new((place as f64 - 100_000.0) / 8.0).expect("a number")
        });
    }

    #[test]
    fn a_child_is_not_looked_into_before_every_nearer_bucket_was_given() {
        // Buckets apart, on several levels. Whenever a bucket is given,
        // the nodes looked into so far are few: only those that can hold a
        // bucket as near as that one.
        let ranges: Vec<(u64, u64, u64)> = (0..5_000).map(|n| (n * 10, n * 10 + 5, n)).collect();
        let index = index_of(&ranges);
        let shape = checked_shape(&index);
        let mut nearest = index.nearest_first(&25_002);
        let mut visited_before = nearest.visited;
        let mut given = 0;
        while let Some((_, distance)) = nearest.next() {
            given += 1;
            // Each node looked into holds at least one bucket that is not
            // further than a leaf's width beyond the one given now.
            let reach = distance + 10 * (NODE_CAPACITY as u64 + 1);
            let near = ranges
                .iter()
                .filter(|&&(low, high, _)| interval(low, high).distance_to(&25_002) <= reach)
                .count();
            let leaves_near = near / (NODE_CAPACITY / 2) + 2;
            assert!(
                nearest.visited <= leaves_near + 2 * shape.levels + leaves_near / 8,
                "{} nodes for {given} buckets",
                nearest.visited
            );
            assert!(nearest.visited >= visited_before);
            visited_before = nearest.visited;
        }
        assert_eq!(given, ranges.len());
    }
}
