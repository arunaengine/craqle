//! Small graphs as one row each: their state, their counters and their quads with all dots.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::{Arc, Mutex, PoisonError};

use commonstorage::{
    ByteView, Database, Error, ErrorKind, Readable, Result, WriteTransaction, prefix_end,
};

use super::{
    GRAPH_CLOCK_PREFIX, GRAPH_DIAGNOSTICS_PREFIX, GRAPH_META_PREFIX, LOG_HEAD_PREFIX, decode_dots,
    dots_empty,
};
use crate::core::{ActorId, Dot};

/// Most quads of a graph that is one row. A change of a larger one would write too much again.
pub(super) const ROW_QUADS: usize = 128;
/// Most bytes of such a row, which long texts in the metadata can reach with few quads.
const ROW_BYTES: usize = 32 * 1_024;
/// A graph with rows of its own becomes one row again below this part of the most quads.
const SHRINK_PART: usize = 4;
const ROW_FORMAT: u8 = 1;
/// The state rows of a graph in the order of their keys.
const STATE_KINDS: [u8; 3] = [
    GRAPH_CLOCK_PREFIX,
    GRAPH_META_PREFIX,
    GRAPH_DIAGNOSTICS_PREFIX,
];
const CLOCK: usize = 0;
const DIAGNOSTICS: usize = 2;
/// Rows that a snapshot keeps for its next reads.
const KEPT_ROWS: usize = 8;

pub(super) type GraphKey = [u8; 16];
/// Subject, predicate and object of a quad.
type QuadTail = [u8; 48];
pub(super) type Pair = (ByteView, ByteView);
/// A row as the store writes it, or its removal without a value.
pub(super) type RowWrite = (super::Keyspace, ByteView, Option<ByteView>);

/// What a keyspace holds of each graph.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Part {
    State,
    Heads,
    Quads,
}

/// Where the rows of a graph lie: in one row, or in a keyspace for each part.
pub(super) struct GraphSpaces {
    pub(super) database: Database,
    pub(super) rows: commonstorage::Keyspace,
    pub(super) state: commonstorage::Keyspace,
    pub(super) heads: commonstorage::Keyspace,
    pub(super) quads: commonstorage::Keyspace,
}

/// The one row of a graph, read in place.
#[derive(Clone)]
pub(super) struct GraphRow {
    bytes: ByteView,
    actors: Table,
    terms: Table,
    state: [Option<(usize, usize)>; 3],
    /// Whether the diagnostics end with the bytes of the clock, which are stored once.
    shares_clock: bool,
    heads: Table,
    quads: Table,
}

/// Where a list begins in the row, and its length.
#[derive(Clone, Copy)]
struct Table {
    start: usize,
    count: usize,
}

/// The parts of a graph while its row is written again.
#[derive(Default)]
struct GraphEdit {
    state: [Option<ByteView>; 3],
    heads: BTreeMap<[u8; 32], u64>,
    quads: BTreeMap<QuadTail, Vec<Dot>>,
}

/// The rows last read, with `None` for graphs that are not one row.
#[derive(Default)]
pub(super) struct RowCache(Mutex<Vec<(GraphKey, Option<GraphRow>)>>);

/// Both ends of a range of keys.
#[derive(Clone)]
pub(super) struct Bounds(pub(super) Bound<Vec<u8>>, pub(super) Bound<Vec<u8>>);

/// The keys of one part of a graph that lie in a range, with their values.
pub(super) struct RowScan {
    row: GraphRow,
    graph: GraphKey,
    part: Part,
    /// The only kind of state to read, if there is one.
    kind: Option<u8>,
    bounds: Bounds,
    at: usize,
    read: usize,
    dots: ByteView,
}

impl Part {
    /// The graph whose row may hold `key`, and the key within that graph.
    pub(super) fn split(self, key: &[u8]) -> Option<(GraphKey, &[u8])> {
        let (graph, rest) = match self {
            Self::Quads if key.len() == 64 => key.split_at(16),
            Self::Heads if key.len() == 49 && key[0] == LOG_HEAD_PREFIX => key[1..].split_at(16),
            Self::State if key.len() == 17 && STATE_KINDS.contains(&key[0]) => {
                (&key[1..], &key[..1])
            }
            _ => return None,
        };
        Some((graph.try_into().ok()?, rest))
    }

    /// The only graph whose keys lie in the range, if that is certain.
    pub(super) fn single(self, bounds: (Bound<&[u8]>, Bound<&[u8]>)) -> Option<GraphKey> {
        let from = match self {
            Self::Quads => 0,
            Self::Heads => 1,
            Self::State => return None,
        };
        let (Bound::Included(lower) | Bound::Excluded(lower), upper) = bounds else {
            return None;
        };
        let group = lower.get(..from + 16)?;
        let ends = match upper {
            Bound::Included(upper) => upper.starts_with(group),
            Bound::Excluded(upper) => {
                upper.starts_with(group) || prefix_end(group).is_some_and(|end| *upper == *end)
            }
            Bound::Unbounded => false,
        };
        let known = from == 0 || group[0] == LOG_HEAD_PREFIX;
        group[from..].try_into().ok().filter(|_| ends && known)
    }

    /// First bytes of the keys that rows of graphs may hold.
    pub(super) fn kinds(self) -> &'static [Option<u8>] {
        match self {
            Self::Quads => &[None],
            Self::Heads => &[Some(LOG_HEAD_PREFIX)],
            Self::State => &[
                Some(GRAPH_CLOCK_PREFIX),
                Some(GRAPH_META_PREFIX),
                Some(GRAPH_DIAGNOSTICS_PREFIX),
            ],
        }
    }
}

impl Bounds {
    pub(super) fn of(bounds: (Bound<&[u8]>, Bound<&[u8]>)) -> Self {
        Self(bounds.0.map(<[u8]>::to_vec), bounds.1.map(<[u8]>::to_vec))
    }

    fn is_before(&self, key: &[u8]) -> bool {
        match &self.0 {
            Bound::Included(lower) => key < lower.as_slice(),
            Bound::Excluded(lower) => key <= lower.as_slice(),
            Bound::Unbounded => false,
        }
    }

    fn is_behind(&self, key: &[u8]) -> bool {
        match &self.1 {
            Bound::Included(upper) => key > upper.as_slice(),
            Bound::Excluded(upper) => key >= upper.as_slice(),
            Bound::Unbounded => false,
        }
    }

    /// The graphs that can have keys of this `kind` in the range. It may name too many.
    pub(super) fn graphs(&self, kind: Option<u8>) -> Option<Self> {
        let side = |bound: &Bound<Vec<u8>>, is_lower: bool| match bound {
            Bound::Unbounded => Some(Bound::Unbounded),
            Bound::Included(key) | Bound::Excluded(key) => {
                let graph = match (kind, key.first()) {
                    (None, _) => key.as_slice(),
                    (Some(kind), Some(first)) if *first == kind => &key[1..],
                    (Some(kind), first) => {
                        // The other end of the range decides once this one is past the kind.
                        let below = first.is_none_or(|first| *first < kind);
                        return (below == is_lower).then_some(Bound::Unbounded);
                    }
                };
                match (graph.is_empty(), is_lower) {
                    (true, true) => Some(Bound::Unbounded),
                    (true, false) => None,
                    _ => Some(Bound::Included(graph[..graph.len().min(16)].to_vec())),
                }
            }
        };
        Some(Self(side(&self.0, true)?, side(&self.1, false)?))
    }

    pub(super) fn borrow(&self) -> (Bound<&[u8]>, Bound<&[u8]>) {
        let slice = Vec::as_slice;
        (self.0.as_ref().map(slice), self.1.as_ref().map(slice))
    }
}

impl GraphRow {
    pub(super) fn open(bytes: ByteView) -> Result<Self> {
        Self::parse(bytes).ok_or_else(damaged)
    }

    fn parse(bytes: ByteView) -> Option<Self> {
        let mut input = Input {
            bytes: &bytes,
            at: 0,
        };
        if input.take(1)? != [ROW_FORMAT] {
            return None;
        }
        let [actors, terms, heads, quads] = [(); 4].map(|()| input.count());
        let sizes = [(); 3].map(|()| input.count());
        let mut table = |count: Option<usize>, width: usize| {
            let (start, count) = (input.at, count?);
            input.take(count.checked_mul(width)?)?;
            Some(Table { start, count })
        };
        let actors = table(actors, 32)?;
        let terms = table(terms, 16)?;
        let mut state = [None; 3];
        let mut shares_clock = false;
        for (kind, size) in sizes.into_iter().enumerate() {
            let Some(mut size) = size?.checked_sub(1) else {
                continue;
            };
            if kind == DIAGNOSTICS {
                shares_clock = size % 2 == 1;
                size /= 2;
            }
            let start = input.at;
            input.take(size)?;
            state[kind] = Some((start, input.at));
        }
        let heads = Table {
            start: input.at,
            count: heads?,
        };
        for _ in 0..heads.count {
            (input.count()? < actors.count).then_some(())?;
            input.number()?;
        }
        let quads = Table {
            start: input.at,
            count: quads?,
        };
        Some(Self {
            actors,
            terms,
            state,
            shares_clock,
            heads,
            quads,
            bytes,
        })
    }

    /// The value of a key within the graph.
    pub(super) fn get(&self, part: Part, key: &[u8]) -> Result<Option<ByteView>> {
        Ok(match part {
            Part::State => {
                let kind = STATE_KINDS.iter().position(|kind| key == [*kind]);
                kind.and_then(|kind| self.state(kind))
            }
            Part::Heads => {
                let found = self.heads()?.into_iter().find(|(actor, _)| actor == key);
                found.map(|(_, counter)| counter.to_be_bytes().into())
            }
            Part::Quads => {
                let mut quads = self.quads();
                loop {
                    let Some((tail, changed)) = quads.next_quad()? else {
                        return Ok(None);
                    };
                    let _ = changed;
                    match tail.as_slice().cmp(key) {
                        std::cmp::Ordering::Less => {}
                        std::cmp::Ordering::Equal => return Ok(Some(encoded_dots(&quads.dots))),
                        std::cmp::Ordering::Greater => return Ok(None),
                    }
                }
            }
        })
    }

    fn state(&self, kind: usize) -> Option<ByteView> {
        let (start, end) = self.state[kind]?;
        if kind == DIAGNOSTICS && self.shares_clock {
            let (from, to) = self.state[CLOCK]?;
            return Some(ByteView::fused(
                &self.bytes[start..end],
                &self.bytes[from..to],
            ));
        }
        Some(self.bytes.slice(start..end))
    }

    fn actor(&self, index: usize) -> Option<[u8; 32]> {
        (index < self.actors.count).then_some(())?;
        let start = self.actors.start + index * 32;
        self.bytes[start..start + 32].try_into().ok()
    }

    fn term(&self, index: usize) -> Option<&[u8]> {
        (index < self.terms.count).then_some(())?;
        let start = self.terms.start + index * 16;
        Some(&self.bytes[start..start + 16])
    }

    fn heads(&self) -> Result<Vec<([u8; 32], u64)>> {
        let mut input = Input {
            bytes: &self.bytes,
            at: self.heads.start,
        };
        let mut head = || Some((self.actor(input.count()?)?, input.number()?));
        (0..self.heads.count)
            .map(|_| head().ok_or_else(damaged))
            .collect()
    }

    /// The quads in the order of their keys.
    pub(super) fn quads(&self) -> QuadList<'_> {
        QuadList {
            row: self,
            at: self.quads.start,
            left: self.quads.count,
            dots: Vec::new(),
        }
    }
}

/// Reads the quads of a row one after another.
pub(super) struct QuadList<'a> {
    row: &'a GraphRow,
    at: usize,
    left: usize,
    dots: Vec<Dot>,
}

impl QuadList<'_> {
    /// The next quad, and whether its dots differ from those of the one before.
    pub(super) fn next_quad(&mut self) -> Result<Option<(QuadTail, bool)>> {
        if self.left == 0 {
            return Ok(None);
        }
        self.left -= 1;
        self.read_quad().map(Some).ok_or_else(damaged)
    }

    fn read_quad(&mut self) -> Option<(QuadTail, bool)> {
        let mut input = Input {
            bytes: &self.row.bytes,
            at: self.at,
        };
        let mut tail = [0; 48];
        for slot in tail.as_chunks_mut::<16>().0 {
            slot.copy_from_slice(self.row.term(input.count()?)?);
        }
        let count = input.count()?;
        if count > 0 {
            self.dots.clear();
            for _ in 0..count {
                self.dots.push(Dot {
                    actor: ActorId::from_bytes(self.row.actor(input.count()?)?),
                    counter: input.number()?,
                });
            }
        }
        self.at = input.at;
        Some((tail, count > 0))
    }
}

