// SPDX-License-Identifier: MIT OR Apache-2.0
//! The order of a large sorted set: its members by score, and those with the same score by name.
//!
//! This is a B+ tree that counts. The members are in the leaves, in order, and an inner node knows of
//! each of its children how many members are below it and which one is the first. So one way from the
//! root to a leaf is enough to say how many members come before a score or which one has the rank
//! 1,000, and to add or remove one. For a million members these are four nodes.
//!
//! The tree knows a member by its score and by its place in the table of members
//! ([`crate::members`]), where the name is. Who looks for something says for the members of a node
//! how many of them come before it ([`Point`]). A node has its scores side by side, so that it can be
//! compared with all of them at once. That takes less time than a search, which a processor has to
//! guess the way of.

use crate::waste::in_pieces;
use ironcache_storage::allocated_size;
use std::array;
use std::iter;
use std::mem;
use std::ops::Range;

/// A leaf has at most this many members. It takes 760 bytes, for which the allocator hands out 768.
const LEAF: usize = 63;

/// An inner node has at most this many children. It takes 1,264 bytes, of 1,280.
const INNER: usize = 35;

/// What stands where a node has no score. It comes before nothing.
const NO_SCORE: f64 = f64::NAN;

/// A member in the order.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Item {
    pub(crate) score: f64,
    /// Where the member is in the table of members.
    pub(crate) place: u32,
}

/// A point in the order. Every member is before it or behind it.
pub(crate) trait Point {
    /// How many of these members are before it. They are in order, and after the last of them the
    /// scores go on with [`NO_SCORE`].
    fn count<const MOST: usize>(&self, scores: &[f64; MOST], places: &[u32]) -> usize;
}

/// How many of these scores are as `is_so` says.
fn count_all<const MOST: usize>(scores: &[f64; MOST], is_so: impl Fn(f64) -> bool) -> usize {
    // Without a check for an overflow in each step, the compiler makes vector instructions of this.
    let count = scores.iter().fold(0u64, |count, &one| {
        count.wrapping_add(u64::from(is_so(one)))
    });
    count as usize
}

/// How many of these scores are up to this one.
pub(crate) fn up_to<const MOST: usize>(scores: &[f64; MOST], score: f64) -> usize {
    count_all(scores, |one| one <= score)
}

/// How many of these scores are below this one.
pub(crate) fn below<const MOST: usize>(scores: &[f64; MOST], score: f64) -> usize {
    count_all(scores, |one| one < score)
}

/// What a node has for each member in it, besides the score and the place.
trait Below: Clone {
    const NOTHING: Self;
}

impl Below for () {
    const NOTHING: () = ();
}

/// Members in order. In a leaf that is all there is. In an inner node, each is the first member below
/// a child.
#[derive(Debug, Clone)]
struct Items<B, const MOST: usize> {
    len: u32,
    scores: [f64; MOST],
    places: [u32; MOST],
    below: [B; MOST],
}

type Leaf = Items<(), LEAF>;
type Inner = Items<Child, INNER>;

#[derive(Debug, Clone)]
struct Child {
    /// How many members are below it.
    count: u32,
    node: Node,
}

impl Below for Child {
    const NOTHING: Child = Child {
        count: 0,
        node: Node::Nothing,
    };
}

#[derive(Debug, Clone)]
enum Node {
    Leaf(Box<Leaf>),
    Inner(Box<Inner>),
    /// This is only where an inner node has no child.
    Nothing,
}

#[allow(clippy::unnecessary_box_returns)] // A node is always in a box, from the start.
impl<B: Below, const MOST: usize> Items<B, MOST> {
    fn new() -> Box<Self> {
        Box::new(Items {
            len: 0,
            scores: [NO_SCORE; MOST],
            places: [0; MOST],
            below: array::from_fn(|_| B::NOTHING),
        })
    }

    fn len(&self) -> usize {
        self.len as usize
    }

    fn count(&self, point: &impl Point) -> usize {
        point.count(&self.scores, &self.places[..self.len()])
    }

    fn get(&self, at: usize) -> Item {
        Item {
            score: self.scores[at],
            place: self.places[at],
        }
    }

    fn set(&mut self, at: usize, item: Item) {
        self.scores[at] = item.score;
        self.places[at] = item.place;
    }

    /// Put something at `at`, where there is room.
    fn put(&mut self, at: usize, item: Item, below: B) {
        let len = self.len();
        self.scores.copy_within(at..len, at + 1);
        self.places.copy_within(at..len, at + 1);
        self.below[at..=len].rotate_right(1);
        self.set(at, item);
        self.below[at] = below;
        self.len += 1;
    }

    fn take(&mut self, at: usize) -> (Item, B) {
        let gone = (self.get(at), mem::replace(&mut self.below[at], B::NOTHING));
        let len = self.len();
        self.scores.copy_within(at + 1..len, at);
        self.scores[len - 1] = NO_SCORE;
        self.places.copy_within(at + 1..len, at);
        self.below[at..len].rotate_left(1);
        self.len -= 1;
        gone
    }

    /// Move everything from `from` on into a new node.
    fn split(&mut self, from: usize) -> Box<Self> {
        let (mut next, len) = (Self::new(), self.len());
        next.take_in(
            &self.scores[from..len],
            &self.places[from..len],
            &mut self.below[from..len],
        );
        self.scores[from..].fill(NO_SCORE);
        self.len = from as u32;
        next
    }

    /// Add these at the end.
    fn take_in(&mut self, scores: &[f64], places: &[u32], below: &mut [B]) {
        let all = self.len()..self.len() + scores.len();
        self.scores[all.clone()].copy_from_slice(scores);
        self.places[all.clone()].copy_from_slice(places);
        self.below[all.clone()].swap_with_slice(below);
        self.len = all.end as u32;
    }

    /// Put something at `at`. If there is no room, half of what is here goes into a new node behind
    /// this one, which this returns.
    ///
    /// Who adds at one end of the tree (`is_edge`) will do that again, most of the time. So there the
    /// full node stays as it is, and the new one begins with what is added, or the other way round.
    fn insert(&mut self, at: usize, item: Item, below: B, is_edge: bool) -> Option<Box<Self>> {
        if self.len() < MOST {
            self.put(at, item, below);
            return None;
        }
        let from = if is_edge { at } else { MOST.div_ceil(2) };
        let mut next = self.split(from);
        if at <= from && from < MOST {
            self.put(at, item, below);
        } else {
            next.put(at - from, item, below);
        }
        Some(next)
    }
}

impl Inner {
    /// The last child that begins before a point, or the first one.
    fn child(&self, point: &impl Point) -> usize {
        self.count(point).saturating_sub(1)
    }

    /// The children up to `end`.
    fn count_below(&self, end: usize) -> usize {
        let counts = self.below[..end].iter().map(|child| child.count);
        counts.fold(0u32, u32::wrapping_add) as usize
    }

    /// Make one of two neighbours, one of them the child `number`, if the two do not fill a node by three
    /// quarters. A node that has just become one of two halves is not joined again at once.
    fn join(&mut self, number: usize, nodes: &mut Nodes) {
        let can_join = |&left: &usize| match &self.below[left..self.len().min(left + 2)] {
            [one, other] => match (&one.node, &other.node) {
                (Node::Leaf(_), Node::Leaf(_)) => one.count + other.count <= LEAF as u32 / 4 * 3,
                (Node::Inner(one), Node::Inner(other)) => {
                    one.len + other.len <= INNER as u32 / 4 * 3
                }
                _ => false,
            },
            _ => false,
        };
        let Some(left) = [number.saturating_sub(1), number]
            .into_iter()
            .find(can_join)
        else {
            return;
        };
        let (_, right) = self.take(left + 1);
        nodes.forget(&right.node);
        let left = &mut self.below[left];
        left.count += right.count;
        match (&mut left.node, right.node) {
            (Node::Leaf(left), Node::Leaf(mut right)) => {
                let len = right.len();
                left.take_in(
                    &right.scores[..len],
                    &right.places[..len],
                    &mut right.below[..len],
                );
            }
            (Node::Inner(left), Node::Inner(mut right)) => {
                let len = right.len();
                left.take_in(
                    &right.scores[..len],
                    &right.places[..len],
                    &mut right.below[..len],
                );
            }
            _ => {}
        }
    }
}

/// How to get to a member.
trait Way {
    fn child(&mut self, node: &Inner) -> usize;
    /// Where it is in the leaf. There may be nothing.
    fn slot(&mut self, leaf: &Leaf) -> usize;
}

/// To the last member before a point.
struct Before<'a, P>(&'a P);

impl<P: Point> Way for Before<'_, P> {
    fn child(&mut self, node: &Inner) -> usize {
        node.child(self.0)
    }

    fn slot(&mut self, leaf: &Leaf) -> usize {
        leaf.count(self.0).wrapping_sub(1)
    }
}

/// To the member with this rank.
struct Rank(usize);

impl Way for Rank {
    fn child(&mut self, node: &Inner) -> usize {
        let last = node.len().saturating_sub(1);
        for (number, child) in node.below[..last].iter().enumerate() {
            let count = child.count as usize;
            if self.0 < count {
                return number;
            }
            self.0 -= count;
        }
        last
    }

    fn slot(&mut self, _: &Leaf) -> usize {
        self.0
    }
}

impl Node {
    fn first(&self) -> Item {
        match self {
            Node::Leaf(leaf) => leaf.get(0),
            Node::Inner(inner) => inner.get(0),
            Node::Nothing => Item {
                score: NO_SCORE,
                place: 0,
            },
        }
    }

    fn into_child(self) -> Child {
        let count = match &self {
            Node::Leaf(leaf) => leaf.len(),
            Node::Inner(inner) => inner.count_below(inner.len()),
            Node::Nothing => 0,
        };
        Child {
            count: count as u32,
            node: self,
        }
    }

    /// See [`Order::insert`]. This returns a new node behind this one, if it needed one. `ends` says
    /// whether this node is the first one and whether it is the last one of its level.
    fn insert(
        &mut self,
        point: &impl Point,
        item: Item,
        ends: (bool, bool),
        nodes: &mut Nodes,
    ) -> Option<Node> {
        match self {
            Node::Leaf(leaf) => {
                let at = leaf.count(point);
                let is_edge = (ends.0 && at == 0) || (ends.1 && at == leaf.len());
                let next = leaf.insert(at, item, (), is_edge)?;
                nodes.leaves += 1;
                Some(Node::Leaf(next))
            }
            Node::Inner(inner) => {
                let number = inner.child(point);
                let ends = (ends.0 && number == 0, ends.1 && number + 1 == inner.len());
                let child = &mut inner.below[number];
                let next = child.node.insert(point, item, ends, nodes);
                child.count += 1;
                let next = next.map(Node::into_child);
                child.count -= next.as_ref().map_or(0, |next| next.count);
                if number == 0 {
                    let first = child.node.first();
                    inner.set(0, first);
                }
                let next = next?;
                let first = next.node.first();
                let next = inner.insert(number + 1, first, next, ends.0 || ends.1)?;
                nodes.inner += 1;
                Some(Node::Inner(next))
            }
            Node::Nothing => None,
        }
    }

    /// See [`Order::remove`].
    fn remove(&mut self, way: &mut impl Way, nodes: &mut Nodes) -> Option<Item> {
        match self {
            Node::Leaf(leaf) => {
                let at = way.slot(leaf);
                (at < leaf.len()).then(|| leaf.take(at).0)
            }
            Node::Inner(inner) => {
                let number = way.child(inner);
                let child = &mut inner.below[number];
                let item = child.node.remove(way, nodes)?;
                child.count -= 1;
                if child.count == 0 {
                    let (_, gone) = inner.take(number);
                    nodes.forget(&gone.node);
                } else {
                    let first = child.node.first();
                    inner.set(number, first);
                    inner.join(number, nodes);
                }
                Some(item)
            }
            Node::Nothing => None,
        }
    }
}

/// How many nodes a tree has.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Nodes {
    leaves: usize,
    inner: usize,
}

impl Nodes {
    fn forget(&mut self, node: &Node) {
        match node {
            Node::Leaf(_) => self.leaves -= 1,
            Node::Inner(_) => self.inner -= 1,
            Node::Nothing => {}
        }
    }
}

/// See the module documentation.
#[derive(Debug, Clone)]
pub(crate) struct Order {
    root: Node,
    len: usize,
    nodes: Nodes,
}

impl Order {
    pub(crate) fn new() -> Self {
        Order {
            root: Node::Leaf(Leaf::new()),
            len: 0,
            nodes: Nodes {
                leaves: 1,
                inner: 0,
            },
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// Add a member at a point.
    pub(crate) fn insert(&mut self, point: &impl Point, item: Item) {
        let next = self.root.insert(point, item, (true, true), &mut self.nodes);
        self.len += 1;
        if let Some(next) = next {
            let first = mem::replace(&mut self.root, Node::Nothing);
            let mut root = Inner::new();
            root.put(0, first.first(), first.into_child());
            root.put(1, next.first(), next.into_child());
            self.root = Node::Inner(root);
            self.nodes.inner += 1;
        }
    }

    /// Take out the last member before a point.
    pub(crate) fn remove(&mut self, point: &impl Point) -> Option<Item> {
        self.remove_by(&mut Before(point))
    }

    /// Take out the member that has a rank.
    pub(crate) fn remove_rank(&mut self, rank: usize) -> Option<Item> {
        self.remove_by(&mut Rank(rank))
    }

    fn remove_by(&mut self, way: &mut impl Way) -> Option<Item> {
        let item = self.root.remove(way, &mut self.nodes)?;
        self.len -= 1;
        while let Node::Inner(root) = &mut self.root {
            if root.len() > 1 {
                break;
            }
            self.root = root.take(0).1.node;
            self.nodes.inner -= 1;
        }
        Some(item)
    }

    /// The last member before a point is at another place in the table now.
    pub(crate) fn note_move(&mut self, point: &impl Point, from: u32, to: u32) {
        let mut node = &mut self.root;
        loop {
            let (place, below) = match node {
                Node::Leaf(leaf) => {
                    let at = leaf.count(point).saturating_sub(1);
                    (&mut leaf.places[at], None)
                }
                Node::Inner(inner) => {
                    let number = inner.child(point);
                    // This is one of them if it is the first one below the child.
                    (
                        &mut inner.places[number],
                        Some(&mut inner.below[number].node),
                    )
                }
                Node::Nothing => return,
            };
            if *place == from {
                *place = to;
            }
            match below {
                Some(below) => node = below,
                None => return,
            }
        }
    }

    /// How many members are before a point.
    pub(crate) fn count(&self, point: &impl Point) -> usize {
        let (mut node, mut count) = (&self.root, 0);
        loop {
            match node {
                Node::Leaf(leaf) => return count + leaf.count(point),
                Node::Inner(inner) => {
                    let number = inner.child(point);
                    count += inner.count_below(number);
                    node = &inner.below[number].node;
                }
                Node::Nothing => return count,
            }
        }
    }

    /// The leaf that has the member with this rank, and where it is in there.
    fn leaf_with(&self, rank: usize) -> Option<(&Leaf, usize)> {
        let (mut node, mut way) = (&self.root, Rank(rank));
        loop {
            match node {
                Node::Leaf(leaf) => {
                    let at = way.slot(leaf);
                    return (at < leaf.len()).then_some((leaf, at));
                }
                Node::Inner(inner) => node = &inner.below[way.child(inner)].node,
                Node::Nothing => return None,
            }
        }
    }

    /// The members with these ranks, in order.
    pub(crate) fn range(&self, ranks: Range<usize>) -> impl Iterator<Item = Item> + '_ {
        let Range { mut start, end } = ranks;
        let leaves = iter::from_fn(move || {
            let wanted = end.checked_sub(start).filter(|&wanted| wanted > 0)?;
            let (leaf, at) = self.leaf_with(start)?;
            let slots = at..leaf.len().min(at + wanted);
            start += slots.len();
            Some(slots.map(|at| leaf.get(at)))
        });
        leaves.flatten()
    }

    /// The members with these ranks, beginning with the last one.
    pub(crate) fn range_back(&self, ranks: Range<usize>) -> impl Iterator<Item = Item> + '_ {
        let Range { start, mut end } = ranks;
        let leaves = iter::from_fn(move || {
            let wanted = end.checked_sub(start).filter(|&wanted| wanted > 0)?;
            let (leaf, at) = self.leaf_with(end - 1)?;
            let slots = (at + 1).saturating_sub(wanted)..at + 1;
            end -= slots.len();
            Some(slots.rev().map(|at| leaf.get(at)))
        });
        leaves.flatten()
    }

    /// Free all of it, piece by piece ([`crate::waste`]).
    pub(crate) fn into_pieces(self) -> impl Iterator<Item = usize> {
        let mut nodes = vec![self.root];
        let costs = iter::from_fn(move || match nodes.pop()? {
            Node::Leaf(_) => Some(allocated_size(size_of::<Leaf>())),
            Node::Inner(inner) => {
                let children = inner.below.into_iter().map(|child| child.node);
                nodes.extend(children.filter(|node| !matches!(node, Node::Nothing)));
                Some(allocated_size(size_of::<Inner>()))
            }
            Node::Nothing => Some(0),
        });
        in_pieces(costs, |&cost| cost)
    }

    /// What the nodes cost. This takes the same time for a tree of any size.
    pub(crate) fn bytes(&self) -> usize {
        self.nodes.leaves * allocated_size(size_of::<Leaf>())
            + self.nodes.inner * allocated_size(size_of::<Inner>())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_env::{Rng as _, SplitMix64};

    /// Here items with the same score are in the order of the lower part of their places, so that the
    /// other part can change.
    const LOW: u32 = (1 << 20) - 1;

    fn key(item: Item) -> (f64, u32) {
        (item.score, item.place & LOW)
    }

    /// The point behind an item.
    struct Behind(Item);

    impl Point for Behind {
        fn count<const MOST: usize>(&self, scores: &[f64; MOST], places: &[u32]) -> usize {
            let items = places.iter().zip(scores);
            let items = items.map(|(&place, &score)| Item { score, place });
            items.take_while(|&item| key(item) <= key(self.0)).count()
        }
    }

    struct Start;

    impl Point for Start {
        fn count<const MOST: usize>(&self, _: &[f64; MOST], _: &[u32]) -> usize {
            0
        }
    }

    fn check_items<B: Below, const MOST: usize>(items: &Items<B, MOST>) {
        let (used, rest) = items.scores.split_at(items.len());
        assert!(used.is_sorted(), "{used:?}");
        assert!(rest.iter().all(|score| score.is_nan()), "{rest:?}");
    }

    /// Every node of the tree is as it has to be. This returns how many levels are above the leaves.
    fn check(order: &Order) -> usize {
        fn walk(node: &Node, is_root: bool, nodes: &mut Nodes) -> (usize, usize) {
            match node {
                Node::Leaf(leaf) => {
                    nodes.leaves += 1;
                    check_items(leaf);
                    assert!(is_root || leaf.len() > 0);
                    (0, leaf.len())
                }
                Node::Inner(inner) => {
                    nodes.inner += 1;
                    check_items(inner);
                    assert!(inner.len() > usize::from(is_root));
                    let (children, rest) = inner.below.split_at(inner.len());
                    assert!(rest.iter().all(|c| matches!(c.node, Node::Nothing)));
                    let mut levels = Vec::new();
                    let mut all = 0;
                    for (at, child) in children.iter().enumerate() {
                        let (level, count) = walk(&child.node, false, nodes);
                        assert_eq!(child.node.first(), inner.get(at));
                        assert_eq!(count, child.count as usize);
                        levels.push(level);
                        all += count;
                    }
                    assert!(levels.iter().all(|level| *level == levels[0]));
                    (levels[0] + 1, all)
                }
                Node::Nothing => panic!("there is no node"),
            }
        }
        let mut nodes = Nodes::default();
        let (level, count) = walk(&order.root, true, &mut nodes);
        assert_eq!((order.nodes, order.len()), (nodes, count));
        level
    }

    #[test]
    fn it_does_what_a_list_does() {
        let mut rng = SplitMix64::new(1);
        let (mut order, mut list) = (Order::new(), Vec::<Item>::new());
        let (mut most_levels, mut next) = (0, 0u32);
        // It grows and shrinks again, a few times. The fewer scores there are, the more items have the
        // same one.
        for (len, scores) in [
            (5_000, 100_000),
            (0, 1),
            (300, 3),
            (40, 3),
            (9_000, 500),
            (0, 1),
        ] {
            let grows = list.len() < len;
            let mut step = 0;
            while list.len() != len {
                step += 1;
                if list.is_empty() || rng.gen_below(4) < if grows { 3 } else { 1 } {
                    let score = match rng.gen_below(20) {
                        0 => f64::NEG_INFINITY,
                        1 => f64::INFINITY,
                        _ => rng.gen_below(scores) as f64,
                    };
                    // Each of them once, in no particular order.
                    next += 1;
                    let place = next.wrapping_mul(40_503) & LOW;
                    let item = Item { score, place };
                    let at = list.partition_point(|&other| key(other) <= key(item));
                    order.insert(&Behind(item), item);
                    list.insert(at, item);
                } else {
                    let rank = rng.gen_below(list.len() as u64) as usize;
                    match rng.gen_below(3) {
                        0 => assert_eq!(order.remove_rank(rank), Some(list.remove(rank))),
                        1 => {
                            let item = list.remove(rank);
                            assert_eq!(order.remove(&Behind(item)), Some(item));
                        }
                        _ => {
                            let from = list[rank].place;
                            let to = from.wrapping_add(LOW + 1);
                            order.note_move(&Behind(list[rank]), from, to);
                            list[rank].place = to;
                        }
                    }
                }
                let start = rng.gen_below(list.len() as u64 + 1) as usize;
                let most = (list.len() - start) as u64;
                let end = start + rng.gen_below(most + 1).min(200) as usize;
                assert!(order.range(start..end).eq(list[start..end].iter().copied()));
                let back = list[start..end].iter().rev().copied();
                assert!(order.range_back(start..end).eq(back));
                if let Some(&item) = list.get(start) {
                    let before = list.partition_point(|&other| key(other) <= key(item));
                    assert_eq!(order.count(&Behind(item)), before);
                }
                if step % 32 == 0 {
                    most_levels = most_levels.max(check(&order));
                }
            }
            check(&order);
            assert!(order.range(0..len).eq(list.iter().copied()));
            assert!(order.range_back(0..len).eq(list.iter().rev().copied()));
        }
        assert_eq!(most_levels, 2);
        assert_eq!((order.len(), order.bytes()), (0, 768));
    }

    #[test]
    fn nothing_is_where_nothing_can_be() {
        for len in [0, 5, 100, 5_000] {
            let mut order = in_order(0..len);
            assert_eq!(order.remove(&Start), None);
            assert_eq!(order.remove_rank(len), None);
            assert_eq!(order.remove_rank(usize::MAX), None);
            assert_eq!(order.count(&Start), 0);
            assert_eq!(order.range(len..len + 10).count(), 0);
            assert_eq!(order.range(0..len + 10).count(), len);
            assert_eq!(order.range_back(len..len + 10).count(), 0);
            let end = usize::from(len > 0);
            assert_eq!(order.range(Range { start: 2, end }).count(), 0);
            assert_eq!(order.range_back(Range { start: 2, end }).count(), 0);
            assert_eq!(
                check(&order),
                usize::from(len > 63) + usize::from(len > 2_205)
            );
            assert_eq!(order.len(), len);
        }
    }

    #[test]
    fn scores_are_counted_wherever_a_node_ends() {
        // Two of each, and infinity at both ends.
        let all = |at: usize| match at {
            0 => f64::NEG_INFINITY,
            LEAF => f64::INFINITY,
            _ => (at / 2) as f64,
        };
        for len in 0..=LEAF {
            let scores: [f64; LEAF] =
                array::from_fn(|at| if at < len { all(at) } else { NO_SCORE });
            let mut points = vec![f64::NEG_INFINITY, f64::INFINITY, -0.0, 0.5];
            points.extend((0..40).map(f64::from));
            for score in points {
                let (used, _) = scores.split_at(len);
                assert_eq!(
                    up_to(&scores, score),
                    used.partition_point(|&one| one <= score)
                );
                assert_eq!(
                    below(&scores, score),
                    used.partition_point(|&one| one < score)
                );
            }
            assert_eq!((up_to(&scores, NO_SCORE), below(&scores, NO_SCORE)), (0, 0));
        }
    }

    fn item(number: usize) -> Item {
        Item {
            score: number as f64,
            place: number as u32,
        }
    }

    fn in_order(numbers: impl IntoIterator<Item = usize>) -> Order {
        let mut order = Order::new();
        for number in numbers {
            order.insert(&Behind(item(number)), item(number));
        }
        order
    }

    #[test]
    fn whoever_adds_at_one_end_leaves_full_nodes_behind() {
        const N: usize = 20_000;
        for order in [in_order(0..N), in_order((0..N).rev())] {
            check(&order);
            assert!(order.range(0..N).eq((0..N).map(item)));
            assert_eq!(order.nodes.leaves, N.div_ceil(LEAF));
            // All leaves are full, and all other nodes but those at the end.
            assert!(order.nodes.inner <= order.nodes.leaves / INNER + 3);
            assert!(order.bytes() < 13 * N, "{} bytes", order.bytes());
        }

        // The others are at least half full on average.
        let mut rng = SplitMix64::new(2);
        let mut numbers: Vec<_> = (0..N).collect();
        for at in (1..N).rev() {
            numbers.swap(at, rng.gen_below(at as u64 + 1) as usize);
        }
        let mut order = in_order(numbers.iter().copied());
        assert!(order.nodes.leaves < 2 * N / LEAF);
        // And they do not stay behind nearly empty.
        for number in numbers.drain(N / 20..) {
            assert_eq!(order.remove(&Behind(item(number))), Some(item(number)));
        }
        check(&order);
        numbers.sort_unstable();
        assert!(order.range(0..N).eq(numbers.iter().copied().map(item)));
        assert!(order.nodes.leaves < 4 * order.len() / LEAF);
        assert!(order.nodes.inner < 4 * order.nodes.leaves / INNER + 2);
    }

    #[test]
    fn a_copy_goes_its_own_way() {
        for len in [0, 3, 64, 5_000] {
            let order = in_order(0..len);
            let mut copy = order.clone();
            assert_eq!(copy.bytes(), order.bytes());
            for number in len..len + 100 {
                copy.insert(&Behind(item(number)), item(number));
            }
            check(&copy);
            assert!(copy.range(0..len + 100).eq((0..len + 100).map(item)));
            check(&order);
            assert!(order.range(0..len).eq((0..len).map(item)));
        }
    }
}
