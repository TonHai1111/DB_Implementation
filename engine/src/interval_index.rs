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

use crate::interval::Interval;
use crate::key::Key;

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
}
