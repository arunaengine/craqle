//! Sorted rows of the query index and the search queue, many of them in one stored row.
//!
//! A block holds the keys of an interval and is stored under the upper end of it, which no change
//! of the keys moves. The first stored row from a key on is therefore the one that may hold it.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::collections::BTreeMap;
use std::ops::Bound;

use commonstorage::{ByteView, Error, ErrorKind, Readable, Result, WriteTransaction};

use super::graph_rows::{Input, Pair, put_number};
use super::{
    GRAPH_DELETE_PREFIX, GRAPH_DIRTY_PREFIX, GRAPH_REINDEX_PREFIX, QV_GP_TAG, QV_GPO_TAG,
    QV_GRAPH_TAG, QV_PO_TAG, QV_PREDICATE_TAG, QV_VERSION_TAG, SEARCH_ORDER_PREFIX,
};

/// Most keys of a block. One that gets more is parted into full blocks and a rest, so that keys
/// which come in their order leave full blocks behind.
const MOST_KEYS: usize = 192;
const FULL_KEYS: usize = 128;
/// A key is written in full after so many, from where a search can begin.
const RESTART: usize = 16;

/// What the rows of a keyspace look like.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Shape {
    /// Four terms and no value.
    Order,
    /// A term and the name it stands for.
    Name,
    /// A tag, up to three terms and a count.
    Counter,
    /// A tag, a graph, perhaps a subject, and the first and last token of its search work.
    Dirty,
    /// A token and the search work that has it, whose key is the value.
    Queue,
}

/// A key as its tag and terms. What a key does not have is zero.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct BlockKey<const N: usize = 4> {
    tag: u8,
    terms: [u64; N],
}

/// New values of keys, with `None` for a key that is removed.
pub(super) type BlockChanges<const N: usize = 4> = BTreeMap<BlockKey<N>, Option<u128>>;

/// The keys of a range in their order, with their values.
pub(super) struct BlockRows<const N: usize = 4> {
    stored: commonstorage::Rows,
    shape: Shape,
    range: KeyRange<N>,
    open: Option<Block<N>>,
    done: bool,
}

/// Which keys belong to a range.
#[derive(Clone, Copy)]
pub(super) struct KeyRange<const N: usize = 4> {
    /// The first key, unless it is left out.
    from: BlockKey<N>,
    leaves_first: bool,
    /// The key at which the range ends, and whether it is part of it.
    to: Option<(BlockKey<N>, bool)>,
}

/// A block, read from one key to the next.
struct Block<const N: usize> {
    bytes: ByteView,
    shape: Shape,
    /// Where the keys begin that are written in full.
    restarts: usize,
    count: usize,
    entries: usize,
    read: usize,
    at: usize,
    key: BlockKey<N>,
}

impl Shape {
    fn columns(self, tag: u8) -> Option<usize> {
        match (self, tag) {
            (Self::Order, 0) => Some(4),
            (Self::Name, 0) => Some(1),
            (Self::Counter, QV_GRAPH_TAG | QV_PREDICATE_TAG | QV_VERSION_TAG) => Some(1),
            (Self::Counter, QV_GP_TAG | QV_PO_TAG) => Some(2),
            (Self::Counter, QV_GPO_TAG) => Some(3),
            (Self::Dirty, GRAPH_DIRTY_PREFIX) => Some(4),
            (Self::Dirty, GRAPH_REINDEX_PREFIX | GRAPH_DELETE_PREFIX) => Some(2),
            (Self::Queue, SEARCH_ORDER_PREFIX) => Some(6),
            _ => None,
        }
    }

    fn is_tagged(self) -> bool {
        !matches!(self, Self::Order | Self::Name)
    }

    /// The first column that holds a part of a hash, for which no number of the key before it
    /// says anything.
    fn hashed_from(self) -> usize {
        match self {
            Self::Order | Self::Name | Self::Counter => usize::MAX,
            Self::Dirty => 0,
            Self::Queue => 2,
        }
    }

    fn key_size(self, tag: u8) -> Option<usize> {
        let columns = self.columns(tag)?;
        Some(match self {
            // The kind of the work takes one byte.
            Self::Queue => 1 + 8 + 1 + 4 * 8,
            _ => usize::from(self.is_tagged()) + columns * 8,
        })
    }

    /// The key in `bytes`, unless they are no key of this shape.
    pub(super) fn key<const N: usize>(self, bytes: &[u8]) -> Option<BlockKey<N>> {
        let key = self.key_from(bytes);
        (self.key_size(key.tag)? == bytes.len()).then_some(key)
    }

    /// The lowest key that is not below `bytes`, which may end early.
    fn key_from<const N: usize>(self, bytes: &[u8]) -> BlockKey<N> {
        let (tag, mut bytes) = match self.is_tagged() {
            true => (bytes.split_first()).map_or((0, bytes), |(tag, rest)| (*tag, rest)),
            false => (0, bytes),
        };
        let mut terms = [0; N];
        for (column, term) in terms.iter_mut().enumerate() {
            let width = if self == Self::Queue && column == 1 {
                1
            } else {
                8
            };
            let (own, rest) = bytes.split_at(bytes.len().min(width));
            let mut whole = [0; 8];
            whole[8 - width..][..own.len()].copy_from_slice(own);
            *term = u64::from_be_bytes(whole);
            bytes = rest;
        }
        BlockKey { tag, terms }
    }

    pub(super) fn value(self, bytes: &[u8]) -> Option<u128> {
        match self {
            Self::Order => bytes.is_empty().then_some(0),
            Self::Name => Some(u128::from_be_bytes(bytes.try_into().ok()?)),
            Self::Counter => Some(u64::from_be_bytes(bytes.try_into().ok()?).into()),
            Self::Dirty => Some(u128::from_be_bytes(bytes.try_into().ok()?)),
            Self::Queue => Some(0),
        }
    }

    fn key_bytes<const N: usize>(self, key: &BlockKey<N>) -> ByteView {
        let mut bytes = [0; 1 + 6 * 8];
        bytes[0] = key.tag;
        for (place, term) in bytes[1..].as_chunks_mut::<8>().0.iter_mut().zip(key.terms) {
            *place = term.to_be_bytes();
        }
        let size = self.key_size(key.tag).unwrap_or(0);
        if self == Self::Queue {
            bytes.copy_within(16.., 9);
            return bytes[..size].into();
        }
        let start = usize::from(!self.is_tagged());
        bytes[start..start + size].into()
    }

    fn value_bytes<const N: usize>(self, key: &BlockKey<N>, value: u128) -> ByteView {
        match self {
            Self::Order => ByteView::default(),
            Self::Name | Self::Dirty => value.to_be_bytes().into(),
            Self::Counter => (value as u64).to_be_bytes().into(),
            Self::Queue => {
                let (tag, columns) = match key.terms.get(1) {
                    Some(0) => (GRAPH_DELETE_PREFIX, 2..4),
                    Some(1) => (GRAPH_REINDEX_PREFIX, 2..4),
                    _ => (GRAPH_DIRTY_PREFIX, 2..6),
                };
                let mut bytes = vec![tag];
                let terms = key.terms.get(columns).unwrap_or_default();
                bytes.extend(terms.iter().flat_map(|term| term.to_be_bytes()));
                bytes.into()
            }
        }
    }

    /// The highest key with this tag, under which the last block of the tag is stored.
    fn last_key<const N: usize>(self, tag: u8) -> BlockKey<N> {
        let mut terms = [0; N];
        terms[..self.columns(tag).unwrap_or(0)].fill(u64::MAX);
        BlockKey { tag, terms }
    }

    /// The stored rows from the block on that may hold `key`.
    pub(super) fn stored_from<const N: usize>(
        self,
        key: &BlockKey<N>,
    ) -> (Bound<ByteView>, Bound<ByteView>) {
        let ends = [*key, self.last_key(key.tag)];
        let [from, to] = ends.map(|key| Bound::Included(self.key_bytes(&key)));
        (from, to)
    }

    /// Whether the keys of a range all begin with a tag of this shape, or none of them does. A
    /// range over several tags may hold both.
    pub(super) fn covers(self, range: (Bound<&[u8]>, Bound<&[u8]>)) -> Option<bool> {
        let (Bound::Included(lower) | Bound::Excluded(lower), Bound::Excluded(upper)) = range
        else {
            return None;
        };
        let (from, to) = (lower.first()?, upper.first()?);
        // The upper end may be the first key behind all that begin like the lower.
        let single = from == to || (from.checked_add(1) == Some(*to) && upper.len() == 1);
        single.then(|| self.columns(*from).is_some())
    }

    /// The keys that lie between two ends given as bytes.
    pub(super) fn range<const N: usize>(
        self,
        (lower, upper): (Bound<&[u8]>, Bound<&[u8]>),
    ) -> KeyRange<N> {
        let whole = |bytes: &[u8]| self.key::<N>(bytes).is_some();
        let (from, leaves_first) = match lower {
            Bound::Unbounded => (self.key_from(&[]), false),
            Bound::Included(bytes) => (self.key_from(bytes), false),
            // Everything that goes on after a part of a key lies behind it.
            Bound::Excluded(bytes) => (self.key_from(bytes), whole(bytes)),
        };
        let to = match upper {
            Bound::Unbounded => None,
            Bound::Included(bytes) => Some((self.key_from(bytes), whole(bytes))),
            Bound::Excluded(bytes) => Some((self.key_from(bytes), false)),
        };
        KeyRange {
            from,
            leaves_first,
            to,
        }
    }
}

impl BlockKey {
    /// A key of four terms as the index cursors read it.
    #[inline]
    pub(super) fn order_bytes(&self) -> [u8; 32] {
        let mut bytes = [0; 32];
        for (place, term) in bytes.as_chunks_mut::<8>().0.iter_mut().zip(self.terms) {
            *place = term.to_be_bytes();
        }
        bytes
    }
}

impl<const N: usize> KeyRange<N> {
    /// The stored rows that may hold keys of the range.
    pub(super) fn stored(&self, shape: Shape) -> (Bound<ByteView>, Bound<ByteView>) {
        let whole = shape.columns(self.from.tag).is_some();
        let from = match (whole, self.from.tag) {
            (true, _) => Bound::Included(shape.key_bytes(&self.from)),
            (false, 0) => Bound::Unbounded,
            (false, tag) => Bound::Included([tag].as_slice().into()),
        };
        // The last block may be stored behind the range, but not behind its tag.
        let end = match self.to {
            Some((to, _)) if shape.columns(to.tag).is_some() => {
                Bound::Included(shape.key_bytes(&shape.last_key::<N>(to.tag)))
            }
            Some((to, _)) if shape.is_tagged() => Bound::Included([to.tag].as_slice().into()),
            _ => Bound::Unbounded,
        };
        (from, end)
    }

    #[inline]
    fn ends_before(&self, key: &BlockKey<N>) -> bool {
        match &self.to {
            Some((to, true)) => key > to,
            Some((to, false)) => key >= to,
            None => false,
        }
    }
}

impl<const N: usize> BlockRows<N> {
    pub(super) fn new(stored: commonstorage::Rows, shape: Shape, range: KeyRange<N>) -> Self {
        Self {
            stored,
            shape,
            range,
            open: None,
            done: false,
        }
    }

    #[inline]
    pub(super) fn next_entry(&mut self) -> Result<Option<(BlockKey<N>, u128)>> {
        while !self.done {
            let Some(block) = &mut self.open else {
                let Some(row) = self.stored.next() else {
                    self.done = true;
                    break;
                };
                let mut block = Block::open(row.value()?, self.shape)?;
                block.seek(&self.range.from)?;
                self.open = Some(block);
                continue;
            };
            let Some((key, value)) = block.next_entry()? else {
                self.open = None;
                continue;
            };
            if key < self.range.from || (self.range.leaves_first && key == self.range.from) {
                continue;
            }
            if self.range.ends_before(&key) {
                self.done = true;
                break;
            }
            return Ok(Some((key, value)));
        }
        Ok(None)
    }

    pub(super) fn next_pair(&mut self) -> Result<Option<Pair>> {
        let entry = self.next_entry()?;
        let shape = self.shape;
        Ok(entry.map(|(key, value)| (shape.key_bytes(&key), shape.value_bytes(&key, value))))
    }
}

