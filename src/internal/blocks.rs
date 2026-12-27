//! Sorted rows of the query index and the search queue, many of them in one stored row.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::collections::BTreeMap;
use std::ops::Bound;

use commonstorage::{ByteView, Error, ErrorKind, Readable, Result, WriteTransaction};

use super::pages::single_tag;
use super::single_row::{Input, Pair, put_number};
use super::{GRAPH_DELETE_PREFIX, GRAPH_DIRTY_PREFIX, GRAPH_REINDEX_PREFIX, SEARCH_ORDER_PREFIX};

/// Most keys of a block. One that gets more is parted into full blocks and a rest, so that keys
/// which come in their order leave full blocks behind.
const MOST_KEYS: usize = 192;
const FULL_KEYS: usize = 128;
/// A key is written in full after so many, from where a search can begin.
const RESTART: usize = 16;

/// The first token of search work that keeps the one under which it may wait already.
pub(super) const KEEPS_PLACE: u64 = u64::MAX;

/// What the rows of a keyspace look like.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Shape {
    /// Four terms and no value.
    Order,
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
            (Self::Dirty, GRAPH_DIRTY_PREFIX) => Some(4),
            (Self::Dirty, GRAPH_REINDEX_PREFIX | GRAPH_DELETE_PREFIX) => Some(2),
            (Self::Queue, SEARCH_ORDER_PREFIX) => Some(6),
            _ => None,
        }
    }

    fn is_tagged(self) -> bool {
        self != Self::Order
    }

    /// The first column that holds a part of a hash, for which no number of the key before it
    /// says anything.
    fn hashed_from(self) -> usize {
        match self {
            Self::Order => usize::MAX,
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
            Self::Dirty => Some(u128::from_be_bytes(bytes.try_into().ok()?)),
            Self::Queue => Some(0),
        }
    }

    /// The value that a change gives a key. Search work that waits already may keep its place in
    /// the queue, and its new token then goes to `spared`.
    fn changed(self, value: u128, stored: Option<u128>, spared: &mut Vec<u64>) -> u128 {
        let [first, last] = [(value >> 64) as u64, value as u64];
        if self != Self::Dirty || first != KEEPS_PLACE {
            return value;
        }
        let (first, last) = match stored {
            Some(stored) => {
                spared.push(last);
                ((stored >> 64) as u64, last.max(stored as u64))
            }
            None => (last, last),
        };
        u128::from(first) << 64 | u128::from(last)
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

    pub(super) fn value_bytes<const N: usize>(self, key: &BlockKey<N>, value: u128) -> ByteView {
        match self {
            Self::Order => ByteView::default(),
            Self::Dirty => value.to_be_bytes().into(),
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

    /// The stored rows from the block on that may hold `key`. A block is stored under the upper end
    /// of its interval, which no change of its keys moves, so it is the first row from there on.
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
        single_tag(range).map(|tag| self.columns(tag).is_some())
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

impl BlockKey<6> {
    /// The token under which search work waits in the queue.
    pub(super) fn token(&self) -> u64 {
        self.terms[0]
    }
}

impl BlockKey {
    pub(super) fn of_order(terms: [u64; 4]) -> Self {
        Self { tag: 0, terms }
    }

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

impl<const N: usize> Block<N> {
    fn open(bytes: ByteView, shape: Shape) -> Result<Self> {
        let mut input = Input::new(&bytes, 0);
        let tag = match shape.is_tagged() {
            true => input.take(1).ok_or_else(damaged)?[0],
            false => 0,
        };
        let count = input.count().filter(|count| *count > 0);
        let count = count.ok_or_else(damaged)?;
        shape
            .columns(tag)
            .filter(|columns| *columns <= N)
            .ok_or_else(damaged)?;
        let restarts = input.at;
        input.take((count - 1) / RESTART * 2).ok_or_else(damaged)?;
        let entries = input.at;
        let key = BlockKey { tag, terms: [0; N] };
        Ok(Self {
            bytes,
            shape,
            restarts,
            count,
            entries,
            read: 0,
            at: entries,
            key,
        })
    }

    /// Goes to a key that is written in full and not behind `target`.
    fn seek(&mut self, target: &BlockKey<N>) -> Result<()> {
        let (mut low, mut high) = (0, (self.count - 1) / RESTART);
        while low < high {
            let middle = (low + high).div_ceil(2);
            self.restart(middle)?;
            let (key, _) = self.next_entry()?.ok_or_else(damaged)?;
            match key <= *target {
                true => low = middle,
                false => high = middle - 1,
            }
        }
        self.restart(low)
    }

    fn restart(&mut self, index: usize) -> Result<()> {
        self.at = self.entries;
        if let Some(before) = index.checked_sub(1) {
            let place = self.restarts + before * 2;
            let offset = self.bytes[place..].first_chunk::<2>().ok_or_else(damaged)?;
            self.at += usize::from(u16::from_le_bytes(*offset));
        }
        self.read = index * RESTART;
        Ok(())
    }

    #[inline]
    fn next_entry(&mut self) -> Result<Option<(BlockKey<N>, u128)>> {
        if self.read == self.count {
            return Ok(None);
        }
        let entry = self.read_entry().ok_or_else(damaged)?;
        Ok(Some(entry))
    }

    #[inline]
    fn read_entry(&mut self) -> Option<(BlockKey<N>, u128)> {
        if self.read.is_multiple_of(RESTART) {
            self.key.terms = [0; N];
        }
        let columns = self.shape.columns(self.key.tag)?;
        let mut input = Input::new(&self.bytes, self.at);
        let equal = usize::from(input.take(1)?[0]);
        let numbers = columns.min(self.shape.hashed_from());
        if equal < numbers {
            let (first, rest) = self.key.terms.get_mut(equal..numbers)?.split_first_mut()?;
            *first = first.checked_add(input.number()?)?;
            for term in rest {
                let step = input.number()?;
                // The lowest bit is the sign.
                *term = term.wrapping_add_signed((step >> 1) as i64 ^ -((step & 1) as i64));
            }
        }
        for term in self.key.terms.get_mut(equal.max(numbers)..columns)? {
            *term = u64::from_be_bytes(*input.take(8)?.first_chunk()?);
        }
        let value = match self.shape {
            Shape::Order => 0,
            Shape::Dirty => {
                let first = input.number()?;
                u128::from(first) << 64 | u128::from(first.checked_add(input.number()?)?)
            }
            Shape::Queue => 0,
        };
        self.at = input.at;
        self.read += 1;
        Some((self.key, value))
    }
}

/// The value of `key` in the block that may hold it.
pub(super) fn find<const N: usize>(
    (mut stored, shape): (commonstorage::Rows, Shape),
    key: &BlockKey<N>,
) -> Result<Option<ByteView>> {
    let Some(row) = stored.next() else {
        return Ok(None);
    };
    let mut block = Block::open(row.value()?, shape)?;
    block.seek(key)?;
    while let Some((found, value)) = block.next_entry()? {
        if found >= *key {
            return Ok((found == *key).then(|| shape.value_bytes(key, value)));
        }
    }
    Ok(None)
}

/// The values of sorted keys. Each block that `open` finds for a key is read only once.
#[cfg(any(test, feature = "search"))]
pub(super) fn find_sorted<const N: usize>(
    (open, shape): (impl Fn(&BlockKey<N>) -> commonstorage::Rows, Shape),
    keys: &[BlockKey<N>],
) -> Result<Vec<Option<u128>>> {
    let mut found = Vec::with_capacity(keys.len());
    let mut block: Option<(BlockKey<N>, Block<N>)> = None;
    let mut entry = None;
    for key in keys {
        if block.as_ref().is_none_or(|(end, _)| end < key) {
            let Some(stored) = open(key).next() else {
                // No block is left for this key or a later one.
                found.resize(keys.len(), None);
                break;
            };
            let (end, bytes) = stored.into_inner()?;
            let end = shape.key(&end).ok_or_else(damaged)?;
            block = Some((end, Block::open(bytes, shape)?));
            entry = None;
        }
        if let Some((_, block)) = &mut block {
            while entry.is_none_or(|(at, _)| at < *key) {
                entry = block.next_entry()?;
                if entry.is_none() {
                    break;
                }
            }
        }
        found.push(entry.filter(|(at, _)| at == key).map(|(_, value)| value));
    }
    Ok(found)
}

/// Writes sorted changes of a keyspace into the blocks that hold their keys. The caller is the only
/// one who writes there. Returns the tokens of search work that keeps its place in the queue.
pub(super) fn write_blocks<'a, const N: usize>(
    tx: &mut WriteTransaction,
    (space, shape): (&commonstorage::Keyspace, Shape),
    changes: impl IntoIterator<Item = (&'a BlockKey<N>, &'a Option<u128>)>,
) -> Result<Vec<u64>> {
    let mut changes = changes.into_iter().peekable();
    let mut spared = Vec::new();
    while let Some((first, _)) = changes.peek() {
        let last = shape.last_key(first.tag);
        let stored = tx
            .range::<ByteView, _>(space, shape.stored_from(first))
            .next();
        let (end, block) = match stored {
            Some(row) => {
                let (key, bytes) = row.into_inner()?;
                let end = shape.key(&key).ok_or_else(damaged)?;
                (end, Some(Block::open(bytes, shape)?))
            }
            None => (last, None),
        };
        let is_stored = block.is_some();
        let mut merged = Vec::with_capacity(MOST_KEYS);
        let mut change = || changes.next_if(|(key, _)| **key <= end);
        let mut next = change();
        let mut give = |value: &Option<u128>, stored| {
            value.map(|value| shape.changed(value, stored, &mut spared))
        };
        if let Some(mut block) = block {
            while let Some((key, stored)) = block.next_entry()? {
                while let Some((changed, value)) = next.filter(|(changed, _)| **changed < key) {
                    merged.extend(give(value, None).map(|value| (*changed, value)));
                    next = change();
                }
                match next.filter(|(changed, _)| **changed == key) {
                    Some((_, value)) => {
                        merged.extend(give(value, Some(stored)).map(|value| (key, value)));
                        next = change();
                    }
                    None => merged.push((key, stored)),
                }
            }
        }
        while let Some((changed, value)) = next {
            merged.extend(give(value, None).map(|value| (*changed, value)));
            next = change();
        }
        if merged.is_empty() && is_stored {
            tx.remove(space, shape.key_bytes(&end));
        }
        let size = match merged.len() <= MOST_KEYS {
            true => MOST_KEYS,
            false => FULL_KEYS,
        };
        let mut blocks = merged.chunks(size).peekable();
        while let Some(keys) = blocks.next() {
            let last = keys.last().filter(|_| blocks.peek().is_some());
            let key = last.map_or(end, |(key, _)| *key);
            tx.insert(space, shape.key_bytes(&key), encode(shape, keys)?);
        }
    }
    Ok(spared)
}

fn encode<const N: usize>(shape: Shape, keys: &[(BlockKey<N>, u128)]) -> Result<Vec<u8>> {
    let tag = keys.first().map_or(0, |(key, _)| key.tag);
    let columns = shape.columns(tag).ok_or_else(damaged)?;
    let mut entries = Vec::with_capacity(keys.len() * 8);
    let mut restarts = Vec::new();
    let mut previous = [0; N];
    let numbers = columns.min(shape.hashed_from());
    for (index, (key, value)) in keys.iter().enumerate() {
        if index % RESTART == 0 {
            previous = [0; N];
            if index > 0 {
                let offset = u16::try_from(entries.len()).map_err(|_| damaged())?;
                restarts.extend(offset.to_le_bytes());
            }
        }
        let pairs = key.terms.iter().zip(previous).take(columns);
        let equal = pairs.take_while(|(term, previous)| **term == *previous);
        // The first key can be all zeros, which is equal to where it starts from.
        let equal = equal.count().min(columns - 1);
        entries.push(equal as u8);
        for column in equal..columns {
            let term = key.terms[column];
            let step = term.wrapping_sub(previous[column]);
            match column {
                _ if column >= numbers => entries.extend(term.to_be_bytes()),
                _ if column == equal => put_number(&mut entries, step),
                _ => put_number(&mut entries, (step << 1) ^ (step as i64 >> 63) as u64),
            }
        }
        match shape {
            Shape::Order => {}
            Shape::Dirty => {
                let (first, last) = ((value >> 64) as u64, *value as u64);
                put_number(&mut entries, first);
                put_number(&mut entries, last.checked_sub(first).ok_or_else(damaged)?);
            }
            Shape::Queue => {}
        }
        previous = key.terms;
    }
    let mut bytes = Vec::with_capacity(entries.len() + restarts.len() + 3);
    if shape.is_tagged() {
        bytes.push(tag);
    }
    put_number(&mut bytes, keys.len() as u64);
    bytes.extend(restarts);
    bytes.extend(entries);
    Ok(bytes)
}

fn damaged() -> Error {
    Error::new(ErrorKind::Damaged, "a block of sorted rows is damaged")
}

#[cfg(test)]
mod tests {
    use commonstorage::{Database, KeyspaceOptions};

    use super::*;
    use crate::commit_tests::Choices;

    fn order(terms: [u64; 4]) -> BlockKey {
        BlockKey { tag: 0, terms }
    }

    fn read<const N: usize>(rows: &mut BlockRows<N>) -> Vec<(BlockKey<N>, u128)> {
        std::iter::from_fn(|| rows.next_entry().unwrap()).collect()
    }

    /// Blocks behave like a sorted map: after random changes every range and every key gives what
    /// the map gives, with small numbers, huge ones, and keys that come in their order.
    #[test]
    fn blocks_match_map() {
        match_map::<4>(Shape::Order, &[0]);
        match_map::<4>(Shape::Dirty, &[GRAPH_DIRTY_PREFIX, GRAPH_DELETE_PREFIX]);
        match_map::<6>(Shape::Queue, &[SEARCH_ORDER_PREFIX]);
    }

    fn match_map<const N: usize>(shape: Shape, tags: &[u8]) {
        let database = Database::memory();
        let space = database.keyspace("blocks", KeyspaceOptions::default());
        let space = space.unwrap();
        let mut choices = Choices(41);
        let mut expected = BTreeMap::new();
        let (mut next, mut most) = (0, 0);
        let pick = |choices: &mut Choices, next: &mut u64| {
            let tag = tags[choices.below(tags.len() as u64) as usize];
            let mut key = BlockKey { tag, terms: [0; N] };
            let columns = shape.columns(tag).unwrap();
            for (column, term) in key.terms.iter_mut().enumerate().take(columns) {
                *next += 1;
                *term = match choices.below(8) {
                    _ if shape == Shape::Queue && column == 1 => choices.below(3),
                    0 => u64::MAX - choices.below(3),
                    1 => 1_000_000 + *next,
                    _ => choices.below(12),
                };
            }
            key
        };
        for round in 0..80_u64 {
            let (before, mut spared) = (expected.clone(), Vec::new());
            let mut changes = BlockChanges::new();
            for _ in 0..choices.below(400) {
                let removes = round % 40 > 25 && choices.below(3) > 0;
                let known = expected.keys().next().copied().filter(|_| removes);
                let key = known.unwrap_or_else(|| pick(&mut choices, &mut next));
                let value = match shape {
                    Shape::Order | Shape::Queue => 0,
                    Shape::Dirty => {
                        let first = choices.below(1 << 40);
                        u128::from(first) << 64 | u128::from(first + choices.below(9))
                    }
                };
                let value = (!removes).then_some(value);
                match value {
                    Some(value) => drop(expected.insert(key, value)),
                    None => drop(expected.remove(&key)),
                }
                changes.insert(key, value);
            }
            for (key, value) in &mut changes {
                let Some(new) = value.filter(|_| shape == Shape::Dirty && key.terms[0] % 2 == 0)
                else {
                    continue;
                };
                // Work that waits already keeps its first token and gets a later last one.
                let token = u128::from((round + 1) << 41 | new as u64);
                *value = Some(u128::from(KEEPS_PLACE) << 64 | token);
                let first = before.get(key).map_or(token, |stored| stored >> 64);
                spared.extend(before.get(key).map(|_| token as u64));
                expected.insert(*key, first << 64 | token);
            }
            let mut tx = database.transaction().unwrap();
            let kept = write_blocks(&mut tx, (&space, shape), &changes).unwrap();
            assert_eq!(kept, spared);
            tx.commit().unwrap();
            let (keys, blocks) = (expected.len(), space.iter().count());
            if round == 25 {
                assert!(blocks < keys / 40, "{keys} keys in {blocks} blocks");
            }
            most = most.max(keys);

            let rows = |range: (Bound<&[u8]>, Bound<&[u8]>)| {
                let range = shape.range::<N>(range);
                let (from, to) = range.stored(shape);
                BlockRows::new(space.range::<ByteView, _>((from, to)), shape, range)
            };
            let all: Vec<_> = expected.iter().map(|(key, value)| (*key, *value)).collect();
            assert_eq!(read(&mut rows((Bound::Unbounded, Bound::Unbounded))), all);
            for _ in 0..8 {
                let keys = [(); 2].map(|()| pick(&mut choices, &mut next));
                let cut = choices.below(44) as usize;
                let ends = keys.map(|key| {
                    let bytes = shape.key_bytes(&key);
                    assert_eq!(shape.key(&bytes), Some(key));
                    bytes[..bytes.len().min(cut)].to_vec()
                });
                let bound = |end: &[u8], included: bool| match (end.is_empty(), included) {
                    (true, _) => Bound::Unbounded,
                    (_, true) => Bound::Included(end.to_vec()),
                    (_, false) => Bound::Excluded(end.to_vec()),
                };
                let lower = bound(&ends[0], choices.below(2) == 0);
                let upper = bound(&ends[1], choices.below(2) == 0);
                let within = |key: &BlockKey<N>| {
                    let key = shape.key_bytes(key).to_vec();
                    std::ops::RangeBounds::contains(&(lower.clone(), upper.clone()), &key)
                };
                let some = all.iter().copied().filter(|(key, _)| within(key));
                let range = (
                    lower.as_ref().map(Vec::as_slice),
                    upper.as_ref().map(Vec::as_slice),
                );
                let found = read(&mut rows(range));
                assert_eq!(found, some.collect::<Vec<_>>(), "{range:?}");
                let key = shape.key_bytes(&keys[0]);
                let stored = space.range::<ByteView, _>(key..);
                let value = expected.get(&keys[0]);
                let value = value.map(|value| shape.value_bytes(&keys[0], *value));
                assert_eq!(find((stored, shape), &keys[0]).unwrap(), value);
            }
            let mut keys: Vec<_> = (0..60).map(|_| pick(&mut choices, &mut next)).collect();
            keys.extend(expected.keys().step_by(3));
            keys.sort_unstable();
            let open = |key: &_| space.range(shape.stored_from::<N>(key));
            let found = find_sorted((open, shape), &keys).unwrap();
            let values: Vec<_> = keys.iter().map(|key| expected.get(key).copied()).collect();
            assert_eq!(found, values);
        }
        assert!(most > 500, "{shape:?} had at most {most} keys");
    }

    /// A block that is cut anywhere is an error, and one without keys is no row.
    #[test]
    fn damaged_blocks_fail() {
        let keys: Vec<_> = (0..40)
            .map(|term| (order([7, term, term * 9, 3]), 0))
            .collect();
        let whole = encode(Shape::Order, &keys).unwrap();
        let count = |bytes: &[u8]| -> Result<usize> {
            let mut block = Block::<4>::open(bytes.into(), Shape::Order)?;
            let mut count = 0;
            while block.next_entry()?.is_some() {
                count += 1;
            }
            Ok(count)
        };
        assert_eq!(count(&whole).unwrap(), keys.len());
        for cut in 0..whole.len() {
            assert!(count(&whole[..cut]).is_err(), "cut at {cut}");
        }
        let database = Database::memory();
        let space = database.keyspace("blocks", KeyspaceOptions::default());
        let space = space.unwrap();
        for value in [Some(0), None] {
            let changes: BlockChanges = keys.iter().map(|(key, _)| (*key, value)).collect();
            let mut tx = database.transaction().unwrap();
            write_blocks(&mut tx, (&space, Shape::Order), &changes).unwrap();
            tx.commit().unwrap();
            assert_eq!(space.iter().count(), usize::from(value.is_some()));
        }
    }
}
