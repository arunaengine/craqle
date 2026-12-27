//! Small graphs as one row each: their state, their counters and their quads with all dots.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::collections::{BTreeMap, HashSet};
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use commonstorage::{
    ByteView, Database, Error, ErrorKind, Readable, Result, WriteTransaction, prefix_end,
};

use super::blocks::{BlockChanges, BlockKey, Shape, write_blocks};
use super::dictionary::{TermChange, TermChanges, write_terms};
use super::pages::{CountChanges, NameChanges, id_of, write_counts, write_names};
use super::receipts::write_slot;
use super::{
    DISK_FORMAT_KEY, GRAPH_CLOCK_PREFIX, GRAPH_DIAGNOSTICS_PREFIX, GRAPH_META_PREFIX,
    LOG_HEAD_PREFIX, StoreError, StoredGraphMeta, decode_dots, decode_row, dots_empty,
    graph_clock_key, graph_meta_key, hash_term, known_disk_format,
};
use crate::core::{ActorId, Dot, EncodedTerm, GraphId, VectorClock};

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
/// Places for graphs that seem to be large.
const LARGE_PLACES: usize = 4_096;

pub(super) type GraphKey = [u8; 16];
/// Subject, predicate and object of a quad.
type QuadTail = [u8; 48];
pub(super) type Pair = (ByteView, ByteView);
/// A row as the store writes it, or its removal without a value.
pub(super) type RowWrite = (super::Keyspace, ByteView, Option<ByteView>);

/// Rows of the query index in the form that its blocks and pages take. A pass changes so many
/// that keys as bytes, which are sorted again, would cost more than the blocks themselves.
#[derive(Default)]
pub(super) struct IndexRows {
    /// The sorted keys of each order, and whether they are there afterwards.
    pub(super) orders: Vec<(commonstorage::Keyspace, Vec<(BlockKey, bool)>)>,
    /// New ids in their order, with their terms.
    pub(super) names: Vec<(commonstorage::Keyspace, Vec<(u64, GraphKey)>)>,
    pub(super) counts: Vec<(commonstorage::Keyspace, CountChanges)>,
    pub(super) terms: Option<(commonstorage::Keyspace, TermChanges)>,
}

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
    /// Search work of graphs in blocks, which the keyspace of the state shows with its own rows.
    pub(super) dirty: commonstorage::Keyspace,
    pub(super) large: LargeGraphs,
}

/// Graphs that had rows of their own when they were read last. It may be wrong or forget some, so
/// it only tells where to look first.
pub(super) struct LargeGraphs(Vec<AtomicU64>);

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

/// The rows last read, with `None` for graphs that are not one row. Each has one place there.
#[derive(Default)]
pub(super) struct RowCache(Mutex<[Option<KeptRow>; KEPT_ROWS]>);

type KeptRow = (GraphKey, Option<GraphRow>);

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
    /// The place of the first subject that can lie in the range.
    from: usize,
    at: usize,
    read: usize,
    dots_at: usize,
    /// The dots that were made last, and where they are in the row.
    dots: (usize, ByteView),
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

    pub(super) fn is_before(&self, key: &[u8]) -> bool {
        match &self.0 {
            Bound::Included(lower) => key < lower.as_slice(),
            Bound::Excluded(lower) => key <= lower.as_slice(),
            Bound::Unbounded => false,
        }
    }

    pub(super) fn is_behind(&self, key: &[u8]) -> bool {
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

    /// The row of a graph that has none, so that nobody looks for its parts elsewhere.
    fn of_nothing() -> Self {
        let table = Table { start: 0, count: 0 };
        Self {
            bytes: ByteView::default(),
            actors: table,
            terms: table,
            state: [None; 3],
            shares_clock: false,
            heads: table,
            quads: table,
        }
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
                let mut wanted = [0; 3];
                for (place, term) in wanted.iter_mut().zip(key.as_chunks::<16>().0) {
                    *place = self.place_from(term);
                    if self.term(*place) != Some(term) {
                        return Ok(None);
                    }
                }
                let mut quads = self.quads();
                while let Some(places) = quads.next_places()? {
                    if places >= wanted {
                        let found = (places == wanted).then(|| quads.dots());
                        return found.transpose();
                    }
                }
                None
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

    fn term(&self, index: usize) -> Option<&[u8; 16]> {
        (index < self.terms.count).then_some(())?;
        self.bytes[self.terms.start + index * 16..].first_chunk()
    }

    /// The place of the first term that is not below `term`. Terms are stored in their order.
    fn place_from(&self, term: &[u8]) -> usize {
        let end = self.terms.start + self.terms.count * 16;
        let terms = self.bytes[self.terms.start..end].as_chunks::<16>().0;
        terms.partition_point(|known| known.as_slice() < term)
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
            dots_at: self.quads.start,
        }
    }
}

/// Reads the quads of a row one after another.
pub(super) struct QuadList<'a> {
    row: &'a GraphRow,
    at: usize,
    left: usize,
    /// Where the dots of the last quad are, which it may share with those before it.
    dots_at: usize,
}

impl QuadList<'_> {
    /// The places of the three terms of the next quad. They rise like the keys of the quads.
    #[inline]
    fn next_places(&mut self) -> Result<Option<[usize; 3]>> {
        if self.left == 0 {
            // The row tells how many quads it has, so bytes behind the last one mean damage.
            let is_whole = self.at == self.row.bytes.len();
            return is_whole.then_some(None).ok_or_else(damaged);
        }
        self.left -= 1;
        self.read_places().map(Some).ok_or_else(damaged)
    }

    #[inline]
    fn read_places(&mut self) -> Option<[usize; 3]> {
        let mut input = Input::new(&self.row.bytes, self.at);
        let mut places = [0; 3];
        for place in &mut places {
            *place = input.count()?;
        }
        let dots_at = input.at;
        let dots = input.count()?;
        if dots > 0 {
            self.dots_at = dots_at;
            for _ in 0..dots {
                input.number()?;
                input.number()?;
            }
        } else if self.at == self.row.quads.start {
            // The first quad has none before it whose dots it could share.
            return None;
        }
        self.at = input.at;
        Some(places)
    }

    fn tail(&self, places: [usize; 3]) -> Result<QuadTail> {
        let mut tail = [0; 48];
        for (term, place) in tail.as_chunks_mut::<16>().0.iter_mut().zip(places) {
            *term = *self.row.term(place).ok_or_else(damaged)?;
        }
        Ok(tail)
    }

    fn read_dots(&self) -> Result<Vec<Dot>> {
        let mut input = Input::new(&self.row.bytes, self.dots_at);
        let count = input.count().ok_or_else(damaged)?;
        let mut dot = || {
            Some(Dot {
                actor: ActorId::from_bytes(self.row.actor(input.count()?)?),
                counter: input.number()?,
            })
        };
        (0..count).map(|_| dot().ok_or_else(damaged)).collect()
    }

    /// The dots of the last quad as a row of its own would hold them.
    fn dots(&self) -> Result<ByteView> {
        Ok(encoded_dots(&self.read_dots()?))
    }
}

impl GraphEdit {
    fn of_row(row: &GraphRow) -> Result<Self> {
        let mut edit = Self {
            state: [0, 1, 2].map(|kind| row.state(kind)),
            heads: row.heads()?.into_iter().collect(),
            quads: BTreeMap::new(),
        };
        let mut quads = row.quads();
        while let Some(places) = quads.next_places()? {
            edit.quads.insert(quads.tail(places)?, quads.read_dots()?);
        }
        Ok(edit)
    }

    /// Reads a graph with rows of its own as the transaction sees it.
    fn of_rows(tx: &WriteTransaction, spaces: &GraphSpaces, graph: GraphKey) -> Result<Self> {
        let mut edit = Self::default();
        let keys = STATE_KINDS.map(|kind| state_key(kind, graph));
        for (slot, row) in (edit.state.iter_mut()).zip(tx.get_many(&spaces.state, &keys)?) {
            *slot = row;
        }
        for (part, space, prefix) in [
            (Part::Heads, &spaces.heads, heads_prefix(graph)),
            (Part::Quads, &spaces.quads, graph.to_vec()),
        ] {
            for row in rows_from(tx, space, &prefix) {
                let (key, value) = row.into_inner()?;
                let (_, rest) = part.split(&key).ok_or_else(damaged)?;
                edit.write((part, rest), Some(&value))?;
            }
        }
        Ok(edit)
    }

    fn write(&mut self, (part, key): (Part, &[u8]), value: Option<&ByteView>) -> Result<()> {
        match part {
            Part::State => {
                let kind = STATE_KINDS.iter().position(|kind| key == [*kind]);
                self.state[kind.ok_or_else(damaged)?] = value.cloned();
            }
            Part::Heads => {
                let actor = key.try_into().map_err(|_| damaged())?;
                match value {
                    Some(value) => {
                        let counter = value.as_ref().try_into().map_err(|_| damaged())?;
                        self.heads.insert(actor, u64::from_be_bytes(counter));
                    }
                    None => drop(self.heads.remove(&actor)),
                }
            }
            Part::Quads => {
                let tail = key.try_into().map_err(|_| damaged())?;
                match value.filter(|dots| !dots_empty(dots)) {
                    Some(dots) => {
                        let dots = decode_dots(dots).map_err(|_| damaged())?;
                        self.quads.insert(tail, dots);
                    }
                    None => drop(self.quads.remove(&tail)),
                }
            }
        }
        Ok(())
    }

    fn is_empty(&self) -> bool {
        self.state.iter().all(Option::is_none) && self.heads.is_empty() && self.quads.is_empty()
    }

    /// The bytes of the row, or `None` if the graph is too large for one.
    fn encode(&self, most_quads: usize) -> Option<Vec<u8>> {
        if self.quads.len() > most_quads {
            return None;
        }
        let mut terms: Vec<&[u8; 16]> = (self.quads.keys())
            .flat_map(|tail| tail.as_chunks::<16>().0)
            .collect();
        terms.sort_unstable();
        terms.dedup();
        let mut actors: Vec<[u8; 32]> = self.heads.keys().copied().collect();
        let mut previous: &[Dot] = &[];
        for dots in self.quads.values().filter(|dots| !dots.is_empty()) {
            if dots.as_slice() != previous {
                actors.extend(dots.iter().map(|dot| *dot.actor.as_bytes()));
                previous = dots;
            }
        }
        actors.sort_unstable();
        actors.dedup();

        let [clock, _, diagnostics] = &self.state;
        let shared = clock.as_ref().zip(diagnostics.as_ref());
        let shared = shared.filter(|(clock, diagnostics)| diagnostics.ends_with(clock));
        let mut out = Vec::with_capacity(512);
        out.push(ROW_FORMAT);
        let counts = [
            actors.len(),
            terms.len(),
            self.heads.len(),
            self.quads.len(),
        ];
        for count in counts {
            put_number(&mut out, count as u64);
        }
        let own = |kind: usize, value: &ByteView| match shared {
            Some((clock, _)) if kind == DIAGNOSTICS => value.len() - clock.len(),
            _ => value.len(),
        };
        for (kind, value) in self.state.iter().enumerate() {
            let size = value.as_ref().map(|value| own(kind, value));
            let size = size.map(|size| match kind {
                DIAGNOSTICS => size * 2 + usize::from(shared.is_some()),
                _ => size,
            });
            put_number(&mut out, size.map_or(0, |size| size as u64 + 1));
        }
        actors.iter().for_each(|actor| out.extend(actor));
        terms.iter().for_each(|term| out.extend(*term));
        for (kind, value) in self.state.iter().enumerate() {
            if let Some(value) = value {
                out.extend(&value[..own(kind, value)]);
            }
        }
        let actor_index = |actor: &[u8; 32]| actors.binary_search(actor).ok();
        for (actor, counter) in &self.heads {
            put_number(&mut out, actor_index(actor)? as u64);
            put_number(&mut out, *counter);
        }
        let mut previous: &[Dot] = &[];
        for (tail, dots) in &self.quads {
            for term in tail.as_chunks::<16>().0 {
                put_number(&mut out, terms.binary_search(&term).ok()? as u64);
            }
            if dots.as_slice() == previous {
                out.push(0);
                continue;
            }
            put_number(&mut out, dots.len() as u64);
            for dot in dots {
                put_number(&mut out, actor_index(dot.actor.as_bytes())? as u64);
                put_number(&mut out, dot.counter);
            }
            previous = dots;
        }
        (out.len() <= ROW_BYTES).then_some(out)
    }

    /// Gives every part a row of its own.
    fn write_apart(&self, tx: &mut WriteTransaction, spaces: &GraphSpaces, graph: GraphKey) {
        for (kind, value) in STATE_KINDS.into_iter().zip(&self.state) {
            if let Some(value) = value {
                tx.insert(&spaces.state, state_key(kind, graph), value.clone());
            }
        }
        for (actor, counter) in &self.heads {
            let key = [heads_prefix(graph).as_slice(), actor].concat();
            tx.insert(&spaces.heads, key, counter.to_be_bytes());
        }
        for (tail, dots) in &self.quads {
            tx.insert(&spaces.quads, quad_key(graph, tail), encoded_dots(dots));
        }
    }

    /// Removes the rows that [`Self::write_apart`] wrote.
    fn remove_apart(&self, tx: &mut WriteTransaction, spaces: &GraphSpaces, graph: GraphKey) {
        for (kind, value) in STATE_KINDS.into_iter().zip(&self.state) {
            if value.is_some() {
                tx.remove(&spaces.state, state_key(kind, graph));
            }
        }
        for actor in self.heads.keys() {
            let key = [heads_prefix(graph).as_slice(), actor].concat();
            tx.remove(&spaces.heads, key);
        }
        for tail in self.quads.keys() {
            tx.remove(&spaces.quads, quad_key(graph, tail));
        }
    }
}

impl RowCache {
    /// The row of `graph`, from the cache or with `read`.
    pub(super) fn get_or(
        &self,
        graph: GraphKey,
        read: impl FnOnce() -> Result<Option<ByteView>>,
    ) -> Result<Option<GraphRow>> {
        if let Some(known) = self.kept(graph) {
            return Ok(known);
        }
        let row = read()?.map(GraphRow::open).transpose()?;
        self.put(graph, row.clone());
        Ok(row)
    }

    /// The row of `graph` in a transaction. A graph without any rows counts as an empty one.
    pub(super) fn in_change(
        &self,
        tx: &WriteTransaction,
        (spaces, graph): (&GraphSpaces, GraphKey),
    ) -> Result<Option<GraphRow>> {
        if let Some(known) = self.kept(graph) {
            return Ok(known);
        }
        let row = match tx.get(&spaces.rows, graph)? {
            Some(row) => Some(GraphRow::open(row)?),
            None if has_rows(tx, spaces, graph)? => None,
            None => Some(GraphRow::of_nothing()),
        };
        self.put(graph, row.clone());
        Ok(row)
    }

    fn kept(&self, graph: GraphKey) -> Option<Option<GraphRow>> {
        let kept = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let (known, row) = kept[place_of(graph)].as_ref()?;
        (*known == graph).then(|| row.clone())
    }

    fn put(&self, graph: GraphKey, row: Option<GraphRow>) {
        let mut kept = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        kept[place_of(graph)] = Some((graph, row));
    }
}

/// Graphs are hashes, so any part of their key spreads them evenly.
fn place_of(graph: GraphKey) -> usize {
    usize::from(graph[0]) % KEPT_ROWS
}

impl Default for LargeGraphs {
    fn default() -> Self {
        let places = (0..LARGE_PLACES).map(|_| AtomicU64::new(0));
        Self(places.collect())
    }
}

impl LargeGraphs {
    /// The place of a graph and the number that stands for it there.
    fn split(graph: GraphKey) -> (usize, u64) {
        let [high, low] = graph.as_chunks::<8>().0 else {
            return (0, 0);
        };
        let place = u64::from_be_bytes(*low) % LARGE_PLACES as u64;
        (place as usize, u64::from_be_bytes(*high))
    }

    #[inline]
    pub(super) fn has(&self, graph: GraphKey) -> bool {
        let (place, number) = Self::split(graph);
        self.0[place].load(Ordering::Relaxed) == number
    }

    pub(super) fn forget(&self, graph: GraphKey) {
        let (place, _) = Self::split(graph);
        self.0[place].store(0, Ordering::Relaxed);
    }

    pub(super) fn note(&self, graph: GraphKey) {
        let (place, number) = Self::split(graph);
        self.0[place].store(number, Ordering::Relaxed);
    }
}

impl RowScan {
    pub(super) fn new(
        (graph, row): (GraphKey, GraphRow),
        (part, kind): (Part, Option<u8>),
        bounds: Bounds,
    ) -> Self {
        Self {
            from: match &bounds.0 {
                Bound::Included(key) | Bound::Excluded(key)
                    if part == Part::Quads && key.starts_with(&graph) =>
                {
                    row.place_from(&key[key.len().min(16)..key.len().min(32)])
                }
                _ => 0,
            },
            at: row.quads.start,
            row,
            graph,
            part,
            kind,
            bounds,
            read: 0,
            dots_at: 0,
            dots: (0, ByteView::default()),
        }
    }

    fn next_pair(&mut self) -> Result<Option<Pair>> {
        loop {
            let (key, value) = match self.part {
                Part::State => {
                    let Some(kind) = STATE_KINDS.get(self.read) else {
                        return Ok(None);
                    };
                    let value = self.row.state(self.read);
                    self.read += 1;
                    match value.filter(|_| self.kind.is_none_or(|only| only == *kind)) {
                        Some(value) => (ByteView::from(state_key(*kind, self.graph)), value),
                        None => continue,
                    }
                }
                Part::Heads => {
                    let heads = self.row.heads()?;
                    let Some((actor, counter)) = heads.get(self.read) else {
                        return Ok(None);
                    };
                    self.read += 1;
                    let key = [heads_prefix(self.graph).as_slice(), actor].concat();
                    (key.into(), counter.to_be_bytes().into())
                }
                Part::Quads => {
                    let mut quads = QuadList {
                        row: &self.row,
                        at: self.at,
                        left: self.row.quads.count - self.read,
                        dots_at: self.dots_at,
                    };
                    let Some(places) = quads.next_places()? else {
                        return Ok(None);
                    };
                    self.at = quads.at;
                    self.read += 1;
                    self.dots_at = quads.dots_at;
                    if places[0] < self.from {
                        continue;
                    }
                    let key = quad_key(self.graph, &quads.tail(places)?);
                    if self.bounds.is_before(&key) {
                        continue;
                    }
                    if self.dots.0 != quads.dots_at {
                        self.dots = (quads.dots_at, quads.dots()?);
                    }
                    (key.into(), self.dots.1.clone())
                }
            };
            if self.bounds.is_before(&key) {
                continue;
            }
            return Ok((!self.bounds.is_behind(&key)).then_some((key, value)));
        }
    }
}

impl Iterator for RowScan {
    type Item = Result<Pair>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_pair().transpose()
    }
}

impl IndexRows {
    pub(super) fn is_empty(&self) -> bool {
        let Self {
            orders,
            names,
            counts,
            terms,
        } = self;
        orders.is_empty() && names.is_empty() && counts.is_empty() && terms.is_none()
    }

    /// Notes what the row of a term gets in the keyspace `space`, a face of the dictionary.
    pub(super) fn note_term(
        &mut self,
        space: &super::Keyspace,
        (term, value): (super::TermId, ByteView),
    ) -> Result<&mut TermChange> {
        let face = space.face().ok_or_else(misshapen)?;
        let new = || (space.committed().clone(), TermChanges::new());
        let (_, terms) = self.terms.get_or_insert_with(new);
        let change = terms.entry(term).or_default();
        change.note(face, Some(value))?;
        Ok(change)
    }

    pub(super) fn place(&self, tx: &mut WriteTransaction) -> Result<()> {
        for (space, keys) in &self.orders {
            let value = |is_live: bool| if is_live { &Some(0) } else { &None };
            let changes = keys.iter().map(|(key, is_live)| (key, value(*is_live)));
            write_blocks(tx, (space, Shape::Order), changes)?;
        }
        for (space, names) in &self.names {
            write_names(tx, space, names.iter().map(|(id, name)| (*id, Some(*name))))?;
        }
        for (space, counts) in &self.counts {
            let changes = counts.iter().map(|(key, value)| (key.clone(), *value));
            write_counts(tx, space, changes)?;
        }
        match &self.terms {
            Some((space, terms)) => write_terms(tx, space, terms),
            None => Ok(()),
        }
    }
}

/// Writes the rows of the store where they belong: into the one row of a small graph, a block or a
/// page, or as they are. A graph changes its form here when its size asks for it.
pub(super) fn place_rows(
    tx: &mut WriteTransaction,
    rows: Vec<RowWrite>,
    (cache, most_quads): (&RowCache, usize),
) -> Result<()> {
    let mut graphs = BTreeMap::<GraphKey, Vec<RowWrite>>::new();
    let mut spaces: Option<Arc<GraphSpaces>> = None;
    let mut blocks = BTreeMap::<String, (commonstorage::Keyspace, Shape, BlockChanges)>::new();
    let mut terms = TermChanges::new();
    let mut dictionary = None;
    let mut names = BTreeMap::<String, (super::Keyspace, NameChanges)>::new();
    let mut counts = BTreeMap::<String, (commonstorage::Keyspace, CountChanges)>::new();
    let mut slots = BTreeMap::<ByteView, (super::Keyspace, ByteView)>::new();
    let mut queued = BlockChanges::<6>::new();
    let mut queue = None;
    for row in rows {
        if let Some(face) = row.0.face() {
            let (space, key, value) = row;
            let term = (*key).try_into().map_err(|_| misshapen())?;
            let change = terms.entry(super::TermId::from_be_bytes(term));
            change.or_default().note(face, value)?;
            dictionary = Some(space);
        } else if row.0.has_names() {
            let (space, key, value) = row;
            let id = id_of(&key).ok_or_else(misshapen)?;
            let name = value.map(|name| (*name).try_into().map_err(|_| misshapen()));
            let place = space.committed().name().to_owned();
            let place = names.entry(place).or_insert((space, NameChanges::new()));
            place.1.insert(id, name.transpose()?);
        } else if let Some(space) = row.0.counts_of(&row.1) {
            let place = counts.entry(space.name().to_owned());
            let place = place.or_insert_with(|| (space.clone(), CountChanges::new()));
            let value = row
                .2
                .map(|value| (*value).try_into().map_err(|_| misshapen()));
            let value = value.transpose()?.map(u64::from_be_bytes);
            place.1.insert(row.1, value);
        } else if row.0.is_queue() {
            let key = Shape::Queue.key(&row.1).ok_or_else(misshapen)?;
            queued.insert(key, row.2.map(|_| 0));
            queue = Some(row.0);
        } else if let Some((graph, known)) = row.0.graph_of(&row.1) {
            spaces.get_or_insert_with(|| Arc::clone(known));
            graphs.entry(graph).or_default().push(row);
        } else if let Some((space, shape)) = row.0.blocks_of(&row.1) {
            let key = shape.key(&row.1).ok_or_else(misshapen)?;
            let value = row.2.map(|value| shape.value(&value).ok_or_else(misshapen));
            if !blocks.contains_key(space.name()) {
                let changes = (space.clone(), shape, BlockChanges::new());
                blocks.insert(space.name().to_owned(), changes);
            }
            if let Some((_, _, changes)) = blocks.get_mut(space.name()) {
                changes.insert(key, value.transpose()?);
            }
        } else if let (space, key, Some(value)) = &row
            && space.has_slots()
        {
            slots.insert(key.clone(), (space.clone(), value.clone()));
        } else {
            write_row(tx, row);
        }
    }
    for (key, (space, value)) in slots {
        write_slot(tx, (&space, key, value))?;
    }
    for (space, shape, changes) in blocks.values() {
        let spared = write_blocks(tx, (space, *shape), changes)?;
        if !spared.is_empty() {
            let spared: HashSet<_> = spared.into_iter().collect();
            queued.retain(|key, _| !spared.contains(&key.token()));
        }
    }
    for (space, changes) in names.into_values() {
        write_names(tx, space.committed(), changes)?;
    }
    for (space, changes) in counts.into_values() {
        write_counts(tx, &space, changes)?;
    }
    if let Some(dictionary) = dictionary {
        write_terms(tx, dictionary.committed(), &terms)?;
    }
    if let Some(queue) = queue {
        write_blocks(tx, (queue.committed(), Shape::Queue), &queued)?;
    }
    let Some(spaces) = spaces else {
        return Ok(());
    };
    for (graph, writes) in graphs {
        let known = cache.in_change(tx, (&spaces, graph))?;
        let Some(row) = known else {
            let shrinks = |row: &RowWrite| row.0.part() == Some(Part::Quads) && row.2.is_none();
            let shrinks = writes.iter().any(shrinks);
            writes.into_iter().for_each(|row| write_row(tx, row));
            let few = most_quads / SHRINK_PART;
            if shrinks && has_few(tx, &spaces, (graph, few))? {
                let edit = GraphEdit::of_rows(tx, &spaces, graph)?;
                if let Some(bytes) = edit.encode(most_quads).filter(|_| !edit.is_empty()) {
                    edit.remove_apart(tx, &spaces, graph);
                    cache.put(graph, Some(GraphRow::open(bytes.clone().into())?));
                    tx.insert(&spaces.rows, graph, bytes);
                }
            }
            continue;
        };
        let is_stored = !row.bytes.is_empty();
        let mut edit = GraphEdit::of_row(&row)?;
        for (space, key, value) in &writes {
            let part = space.part().ok_or_else(damaged)?;
            let (_, rest) = part.split(key).ok_or_else(damaged)?;
            edit.write((part, rest), value.as_ref())?;
        }
        let bytes = (!edit.is_empty()).then(|| edit.encode(most_quads));
        match bytes {
            Some(Some(bytes)) => {
                let bytes = ByteView::from(bytes);
                cache.put(graph, Some(GraphRow::open(bytes.clone())?));
                tx.insert(&spaces.rows, graph, bytes);
            }
            large => {
                if is_stored {
                    tx.remove(&spaces.rows, graph);
                }
                cache.put(graph, large.is_none().then(GraphRow::of_nothing));
                if large.is_some() {
                    edit.write_apart(tx, &spaces, graph);
                }
            }
        }
    }
    Ok(())
}

/// Reads the applied clock of a stored graph of format 1.0 or 1.1. Writes and converts nothing.
/// `prefix` begins the names of the store's keyspaces and may be empty.
pub fn stored_graph_clock(
    database: &Database,
    prefix: &str,
    graph: &GraphId,
) -> crate::Result<Option<VectorClock>> {
    let read = || {
        let space = |name: &str| database.existing_keyspace(&format!("{prefix}{name}"));
        let Some(states) = space("graphs")? else {
            return Ok(None);
        };
        let rows = space("graph_rows")?;
        let view = database.snapshot();
        let format = view.get(&states, DISK_FORMAT_KEY)?;
        known_disk_format(&format.ok_or(StoreError::MissingAuthoritativeFormat)?)?;
        let id = hash_term(&EncodedTerm::from_named_node(&graph.0));
        let row = match &rows {
            Some(rows) => view.get(rows, id.to_be_bytes())?,
            None => None,
        };
        let row = row.map(GraphRow::open).transpose()?;
        let part = |key: [u8; 17]| match &row {
            Some(row) => row.get(Part::State, &key[..1]),
            None => view.get(&states, key),
        };
        let meta: Option<StoredGraphMeta> = decode_row(part(graph_meta_key(id))?)?;
        let clock = decode_row(part(graph_clock_key(id))?)?;
        Ok::<_, StoreError>(meta.map(|meta| clock.unwrap_or(meta.clock)))
    };
    Ok(read()?)
}

impl super::StoreCore {
    /// Most quads of a graph that is one row.
    #[cfg(not(test))]
    pub(super) fn row_quads(&self) -> usize {
        ROW_QUADS
    }

    #[cfg(test)]
    pub(super) fn row_quads(&self) -> usize {
        self.row_limit.load(std::sync::atomic::Ordering::SeqCst) as usize
    }

    /// Set the most quads of a graph that is one row. Test-only.
    #[cfg(test)]
    pub(crate) fn set_row_quads(&self, limit: usize) {
        self.row_limit
            .store(limit as u64, std::sync::atomic::Ordering::SeqCst);
    }
}

fn write_row(tx: &mut WriteTransaction, (space, key, value): RowWrite) {
    match value {
        Some(value) => tx.insert(space, key, value),
        None => tx.remove(space, key),
    }
}

/// Whether a graph that is not one row has rows of its own.
fn has_rows(tx: &WriteTransaction, spaces: &GraphSpaces, graph: GraphKey) -> Result<bool> {
    let keys = STATE_KINDS.map(|kind| state_key(kind, graph));
    if tx
        .get_many(&spaces.state, &keys)?
        .iter()
        .any(Option::is_some)
    {
        return Ok(true);
    }
    let quads = rows_from(tx, &spaces.quads, &graph);
    let heads = rows_from(tx, &spaces.heads, &heads_prefix(graph));
    Ok(quads.has_row()? || heads.has_row()?)
}

/// Whether at most `few` quads are left of a graph with rows of its own.
fn has_few(
    tx: &WriteTransaction,
    spaces: &GraphSpaces,
    (graph, few): (GraphKey, usize),
) -> Result<bool> {
    let quads = rows_from(tx, &spaces.quads, &graph);
    let mut count = 0;
    for row in quads.take(few + 1) {
        row.key()?;
        count += 1;
    }
    Ok(count <= few)
}

fn state_key(kind: u8, graph: GraphKey) -> [u8; 17] {
    let mut key = [kind; 17];
    key[1..].copy_from_slice(&graph);
    key
}

fn heads_prefix(graph: GraphKey) -> Vec<u8> {
    state_key(LOG_HEAD_PREFIX, graph).to_vec()
}

fn quad_key(graph: GraphKey, tail: &QuadTail) -> [u8; 64] {
    let mut key = [0; 64];
    key[..16].copy_from_slice(&graph);
    key[16..].copy_from_slice(tail);
    key
}

fn rows_from(
    tx: &WriteTransaction,
    space: &commonstorage::Keyspace,
    prefix: &[u8],
) -> commonstorage::Rows {
    let end = prefix_end(prefix);
    let end = end.as_deref().map_or(Bound::Unbounded, Bound::Excluded);
    tx.range::<&[u8], _>(space, (Bound::Included(prefix), end))
}

fn encoded_dots(dots: &[Dot]) -> ByteView {
    super::encode_dots(dots).into()
}

fn misshapen() -> Error {
    Error::new(
        ErrorKind::Invalid,
        "a row does not have the shape of its keyspace",
    )
}

fn damaged() -> Error {
    Error::new(ErrorKind::Damaged, "the row of a graph is damaged")
}

/// Reads numbers and lists from the bytes of a row.
pub(super) struct Input<'a> {
    bytes: &'a [u8],
    pub(super) at: usize,
}

impl<'a> Input<'a> {
    #[inline]
    pub(super) fn new(bytes: &'a [u8], at: usize) -> Self {
        Self { bytes, at }
    }

    #[inline]
    pub(super) fn number(&mut self) -> Option<u64> {
        let mut number = 0;
        for shift in (0..64).step_by(7) {
            let byte = *self.bytes.get(self.at)?;
            self.at += 1;
            number |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Some(number);
            }
        }
        None
    }

    #[inline]
    pub(super) fn count(&mut self) -> Option<usize> {
        usize::try_from(self.number()?).ok()
    }

    #[inline]
    pub(super) fn take(&mut self, length: usize) -> Option<&'a [u8]> {
        let end = self.at.checked_add(length)?;
        let taken = self.bytes.get(self.at..end)?;
        self.at = end;
        Some(taken)
    }
}

/// Writes seven bits per byte, the lowest first.
#[inline]
pub(super) fn put_number(out: &mut Vec<u8>, mut number: u64) {
    while number >= 0x80 {
        out.push(number as u8 | 0x80);
        number >>= 7;
    }
    out.push(number as u8);
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::commit_tests::{
        Choices, SHARED_GRAPHS, answers, assert_same, author_batches, insert, shared_graph,
    };
    use crate::shared_tests::{each_database, open_database, open_node};
    use crate::store::{GraphStore, Rows};
    use crate::{
        AllowAllAuthorizer, Batch, CraqleNode, CraqleRequestDurability, GraphId, GraphPolicy,
        MaterializedQuadChange, MutationStatus, RoCrateWrite,
    };

    const WAL: CraqleRequestDurability = CraqleRequestDurability::WalAlreadyDurable;

    /// Graphs that are one row, and quads that are rows of their own.
    fn forms(store: &GraphStore) -> [usize; 2] {
        let quads = store.quads.committed().iter().count();
        [store.graph_rows.iter().count(), quads]
    }

    /// The clock is read from both forms of a graph and from stores of both formats, and nothing
    /// is written.
    #[test]
    fn stored_clocks_read() {
        each_database(|folder, kind| {
            let database = open_database(folder, kind);
            let read = |prefix: &str, graph: &GraphId| stored_graph_clock(&database, prefix, graph);
            let [small, unknown] = ["urn:small", "urn:unknown"].map(GraphId::new);
            assert_eq!(read("graphs/", &small).unwrap(), None);
            let node = open_node(&database, "graphs/").unwrap();
            for counter in 0..3 {
                let object = format!("urn:o{counter}");
                let change = insert(&small, ["urn:s", "urn:p", &object]);
                node.apply_unchecked(&small, vec![change]).unwrap();
            }
            write_crate(&node, 200);
            node.wait_query_index().unwrap();
            assert_eq!(forms(&node.store)[0], 1);
            let clocks = [small, crate_graph()].map(|graph| {
                let clock = node.vector_clock(&graph).unwrap();
                assert!(!clock.0.is_empty());
                (graph, clock)
            });
            let (states, format) = (node.store.graphs.plain().remove(0), DISK_FORMAT_KEY);
            drop(node);
            let before = database.sequence().unwrap();
            for (graph, clock) in &clocks {
                assert_eq!(read("graphs/", graph).unwrap().as_ref(), Some(clock));
            }
            assert_eq!(read("graphs/", &unknown).unwrap(), None);
            assert_eq!(read("other/", &unknown).unwrap(), None);
            assert_eq!(database.sequence().unwrap(), before);
            assert!(
                database
                    .existing_keyspace("other/graphs")
                    .unwrap()
                    .is_none()
            );

            // Format 1.0 knew the clock of the metadata as well, and only large graphs.
            let (large, clock) = &clocks[1];
            let id = hash_term(&EncodedTerm::from_named_node(&large.0));
            let meta = StoredGraphMeta {
                clock: clock.clone(),
                ..StoredGraphMeta::default()
            };
            let states = states.committed();
            let meta = postcard::to_allocvec(&meta).unwrap();
            states.insert(graph_meta_key(id), meta).unwrap();
            states.remove(graph_clock_key(id)).unwrap();
            states.insert(format, [0, 1, 0, 0]).unwrap();
            assert_eq!(read("graphs/", large).unwrap().as_ref(), Some(clock));
            states.insert(format, [0, 1, 0, 9]).unwrap();
            assert!(read("graphs/", large).is_err());
        });
    }

    fn crate_graph() -> GraphId {
        GraphId::new("https://example.org/crate/")
    }

    /// A document with `files` files, whose graph has about four quads for each.
    fn write_crate(node: &CraqleNode, files: u64) {
        let graph = crate_graph();
        let names: Vec<_> = (0..files).map(|file| format!("file{file}.txt")).collect();
        let parts: Vec<_> = (names.iter())
            .map(|name| serde_json::json!({"@id": name}))
            .collect();
        let mut entities = vec![
            serde_json::json!({"@id": "ro-crate-metadata.json", "@type": "CreativeWork",
                "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"},
                "about": {"@id": graph.as_str()}}),
            serde_json::json!({"@id": graph.as_str(), "@type": "Dataset", "hasPart": parts,
                "name": format!("With {files} files"), "description": "Any size",
                "datePublished": "2026-12-23",
                "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"}}),
        ];
        entities.extend(names.iter().map(|name| {
            serde_json::json!({"@id": name, "@type": "File", "name": name, "contentSize": "7"})
        }));
        let document = serde_json::json!({
            "@context": "https://w3id.org/ro/crate/1.2/context",
            "@graph": entities,
        });
        let write = RoCrateWrite {
            graph,
            jsonld: &document.to_string(),
            policy: GraphPolicy::default(),
            durability: WAL,
            actor: None,
            commit: None,
        };
        node.apply_rocrate_with(&AllowAllAuthorizer, write).unwrap();
    }

    fn assert_agree(nodes: &[CraqleNode], batches: &[&Batch]) {
        for node in &nodes[1..] {
            assert_same(node, &nodes[0]);
            let export = |node: &CraqleNode| match node.contains_graph(&crate_graph()).unwrap() {
                true => Some(
                    node.export_rocrate(&AllowAllAuthorizer, &crate_graph())
                        .unwrap(),
                ),
                false => None,
            };
            assert_eq!(export(node), export(&nodes[0]));
            assert_eq!(
                node.graphs().unwrap().len(),
                nodes[0].graphs().unwrap().len()
            );
            for index in 0..SHARED_GRAPHS {
                let graph = shared_graph(index);
                let read = |node: &CraqleNode| {
                    let store = &node.store;
                    (
                        store.graph_version_digest(&graph).unwrap(),
                        store.graph_tagged_policy(&graph).unwrap(),
                        store.graph_tombstone(&graph).unwrap(),
                        store.graph_fingerprint(&graph).unwrap(),
                    )
                };
                assert_eq!(read(node), read(&nodes[0]));
            }
            for batch in batches {
                let receipt = |node: &CraqleNode| match node.store.receipt_for_batch(batch) {
                    Ok(MutationStatus::Known(receipt)) => (receipt.id, receipt.source),
                    other => panic!("no receipt: {other:?}"),
                };
                assert_eq!(receipt(node), receipt(&nodes[0]));
            }
        }
    }

    /// Merges the events of all authors in an order of its own, some of them twice and some after
    /// a failed commit. Every author stays in order.
    fn merge_shuffled(node: &CraqleNode, authors: &[Vec<Batch>], choices: &mut Choices) {
        let mut next = vec![0; authors.len()];
        while next
            .iter()
            .zip(authors)
            .any(|(next, own)| *next < own.len())
        {
            let author = choices.below(authors.len() as u64) as usize;
            let Some(batch) = authors[author].get(next[author]) else {
                continue;
            };
            // The upkeep may take the failure instead, and then the event is merged already.
            let fails = choices.below(8) == 0;
            if fails {
                node.store.arm_commit_failure();
            }
            if !fails || node.merge_batch(batch).is_err() {
                assert!(node.merge_batch(batch).unwrap().applied);
            }
            if choices.below(8) == 0 {
                assert!(!node.merge_batch(batch).unwrap().applied);
            }
            next[author] += 1;
        }
    }

    /// The same changes give the same graphs, clocks, policies, receipts and answers, whether each
    /// graph is one row, many rows or changes between both, also after the node was opened again.
    #[test]
    fn forms_agree() {
        const LIMITS: [usize; 3] = [0, 16, 128];
        each_database(|folder, kind| {
            let database = open_database(folder, kind);
            let open = |limit: usize| {
                let node = open_node(&database, &format!("limit{limit}/")).unwrap();
                node.store.set_row_quads(limit);
                node
            };
            let mut nodes = LIMITS.map(open);
            let authors: Vec<Vec<Batch>> =
                (1..=3).map(|author| author_batches(author, 25)).collect();
            for (seed, node) in nodes.iter().enumerate() {
                merge_shuffled(node, &authors, &mut Choices(seed as u64 + 5));
            }
            let batches: Vec<&Batch> = authors.iter().flatten().collect();
            assert_agree(&nodes, &batches);
            let [wide, _, small] = &nodes;
            assert_eq!(forms(&small.store), [SHARED_GRAPHS as usize, 0]);
            write_crate(wide, 1);
            write_crate(&nodes[1], 1);
            write_crate(small, 1);
            assert!(forms(&wide.store)[1] > 0);

            let mut choices = Choices(77);
            let mut seen = std::collections::BTreeSet::new();
            for round in 0..60_u64 {
                let graph = shared_graph(choices.below(SHARED_GRAPHS));
                let grows = round / 12 % 2 == 0;
                let known = nodes[0].graph_snapshot(&graph).unwrap().quads;
                let mut changes: Vec<_> = (0..=choices.below(9))
                    .map(|_| {
                        let value = format!("urn:test:value:{}", choices.below(6));
                        let predicate = format!("urn:test:predicate:{}", choices.below(3));
                        insert(&graph, ["urn:test:subject:1", &predicate, &value])
                    })
                    .collect();
                if !grows {
                    changes = (known.into_iter().skip(2))
                        .map(|quad| MaterializedQuadChange::Delete {
                            graph: graph.clone(),
                            subject: quad.subject,
                            predicate: quad.predicate,
                            object: quad.object,
                        })
                        .collect();
                }
                let policy = GraphPolicy {
                    public: round % 2 == 0,
                    permission_paths: vec![format!("/round/{round}")],
                };
                let kind = choices.below(7);
                let files = choices.below(9);
                for node in &nodes {
                    match kind {
                        2 => write_crate(node, files),
                        0 => node.store.set_graph_policy(&graph, &policy).unwrap(),
                        1 => {
                            let mut change = node.begin_change([graph.clone()]).unwrap();
                            let mut tx = database.transaction().unwrap();
                            for change_of in &changes {
                                let write = crate::QuadWrite {
                                    graph: &graph,
                                    changes: vec![change_of.clone()],
                                    durability: WAL,
                                    actor: None,
                                };
                                let mut writer = change.stage(&mut tx);
                                writer.apply_changes(&AllowAllAuthorizer, write).unwrap();
                            }
                            tx.commit().unwrap();
                            change.publish().follow_up().unwrap();
                        }
                        _ if changes.is_empty() => {}
                        _ => drop(node.apply_unchecked(&graph, changes.clone()).unwrap()),
                    }
                }
                seen.insert(forms(&nodes[1].store).map(|count| count > 0));
                if round % 10 == 9 {
                    assert_agree(&nodes, &[]);
                    drop(nodes);
                    nodes = LIMITS.map(open);
                    assert_agree(&nodes, &[]);
                }
            }
            assert!(
                seen.len() > 1,
                "the graphs never changed their form: {seen:?}"
            );
            for node in &nodes {
                let deleted = shared_graph(0);
                node.delete_graph(&AllowAllAuthorizer, &deleted).unwrap();
                let late = batches.iter().find(|batch| batch.graph == deleted);
                assert!(!node.merge_batch(late.unwrap()).unwrap().applied);
                assert!(!node.contains_graph(&deleted).unwrap());
            }
            assert_agree(&nodes, &[]);
            assert_eq!(forms(&nodes[2].store)[1], 0);
        });
    }

    /// While a graph changes its form again and again, every read finds all of it, whether it
    /// reads the last commit or a snapshot.
    #[test]
    fn readers_see_forms() {
        each_database(|folder, kind| {
            let database = open_database(folder, kind);
            let node = open_node(&database, "graphs/").unwrap();
            node.store.set_row_quads(4);
            let graph = GraphId::new("urn:test:flips");
            let quad = |index: usize| {
                let value = format!("urn:test:value:{index}");
                insert(&graph, ["urn:test:s", "urn:test:p", &value])
            };
            node.apply_unchecked(&graph, vec![quad(0)]).unwrap();
            let policy = GraphPolicy {
                public: true,
                permission_paths: vec!["/flips".to_owned()],
            };
            node.store.set_graph_policy(&graph, &policy).unwrap();
            let id = super::super::hash_term(&crate::EncodedTerm::from_named_node(&graph.0));
            let done = std::sync::atomic::AtomicBool::new(false);
            let mut seen = std::collections::BTreeSet::new();
            std::thread::scope(|scope| {
                for _ in 0..3 {
                    scope.spawn(|| {
                        while !done.load(Ordering::SeqCst) {
                            assert_eq!(node.store.graph_policy(&graph).unwrap(), policy);
                            assert!(node.store.contains_graph(&graph).unwrap());
                            let quads = node.graph_snapshot(&graph).unwrap().quads;
                            assert!(!quads.is_empty(), "a snapshot lost the graph");
                            let mut count = 0;
                            let visit = |_| {
                                count += 1;
                                Ok::<_, crate::store::StoreError>(())
                            };
                            node.store.visit_graph_quads(id, visit).unwrap();
                            assert!(count > 0, "a scan lost the graph");
                        }
                    });
                }
                for _ in 0..60 {
                    node.apply_unchecked(&graph, (1..6).map(quad).collect())
                        .unwrap();
                    seen.insert(forms(&node.store).map(|count| count > 0));
                    let removed = (1..6).map(|index| delete(quad(index)));
                    node.apply_unchecked(&graph, removed.collect()).unwrap();
                    seen.insert(forms(&node.store).map(|count| count > 0));
                }
                done.store(true, Ordering::SeqCst);
            });
            assert_eq!(seen.len(), 2, "the graph kept its form: {seen:?}");
        });
    }

    /// A range that begins at a late subject of one graph has all subjects of the graphs behind it.
    #[test]
    fn range_spans_graphs() {
        each_database(|folder, kind| {
            let node = open_node(&open_database(folder, kind), "graphs/").unwrap();
            for name in ["urn:test:one", "urn:test:two"] {
                let graph = GraphId::new(name);
                let quads = ["urn:a", "urn:b", "urn:c"]
                    .map(|subject| insert(&graph, [subject, "urn:p", "urn:o"]));
                node.apply_unchecked(&graph, quads.to_vec()).unwrap();
            }
            assert_eq!(forms(&node.store), [2, 0]);
            let keys = |rows: Rows| -> Vec<Vec<u8>> {
                rows.map(|row| row.key().unwrap().to_vec()).collect()
            };
            let quads = &node.store.quads;
            let all = keys(quads.iter());
            assert_eq!(all.len(), 6);
            for (place, from) in all.iter().enumerate() {
                assert_eq!(
                    keys(quads.range(from.as_slice()..)),
                    all[place..],
                    "{place}"
                );
            }
        });
    }

    fn delete(change: MaterializedQuadChange) -> MaterializedQuadChange {
        match change {
            MaterializedQuadChange::Insert {
                graph,
                subject,
                predicate,
                object,
            } => MaterializedQuadChange::Delete {
                graph,
                subject,
                predicate,
                object,
            },
            delete => delete,
        }
    }

    /// A large graph of the earlier format stays readable, and a graph that a single commit makes
    /// too large gets rows of its own at once. One of long texts does so with few quads.
    #[test]
    fn large_graphs_part() {
        let folder = tempfile::tempdir().unwrap();
        let open = |path: &Path| CraqleNode::open(path).unwrap();
        let node = open(folder.path());
        let graph = GraphId::new("urn:test:large");
        let quad = |index: usize| {
            let value = format!("urn:test:value:{index}");
            insert(&graph, ["urn:test:subject", "urn:test:predicate", &value])
        };
        let write = |node: &CraqleNode, range: std::ops::Range<usize>| {
            node.apply_unchecked(&graph, range.map(quad).collect())
                .unwrap();
        };
        write(&node, 0..ROW_QUADS);
        assert_eq!(forms(&node.store), [1, 0]);
        write(&node, ROW_QUADS..ROW_QUADS + 1);
        assert_eq!(forms(&node.store), [0, ROW_QUADS + 1]);
        let remove = |index: usize| delete(quad(index));
        let few = ROW_QUADS / SHRINK_PART;
        let removed = (few + 1..ROW_QUADS + 1).map(remove).collect();
        node.apply_unchecked(&graph, removed).unwrap();
        assert_eq!(forms(&node.store), [0, few + 1]);
        node.apply_unchecked(&graph, vec![remove(few)]).unwrap();
        assert_eq!(forms(&node.store), [1, 0]);
        let context = "x".repeat(ROW_BYTES);
        let earlier = node.store.graph_context_tag(&graph).unwrap();
        let tag = super::super::ContextTag::next_local(earlier, ActorId::from_bytes([1; 32]));
        let hints = (Some(context.as_str()), None, None);
        (node.store)
            .set_graph_context(&graph, hints.0, hints.1, hints.2, tag)
            .unwrap();
        assert_eq!(forms(&node.store), [0, few]);
        drop(node);
        let node = open(folder.path());
        assert_eq!(node.store.graph_context(&graph).unwrap(), Some(context));
        let sparql = "SELECT ?o WHERE { GRAPH <urn:test:large> { ?s ?p ?o } }";
        assert_eq!(answers(&node, sparql).len(), few);
    }

    /// Damaged rows are errors and never empty graphs.
    #[test]
    fn damaged_rows_fail() {
        let node = open_node(&Database::memory(), "graphs/").unwrap();
        let graph = GraphId::new("urn:test:damaged");
        let change = insert(&graph, ["urn:test:s", "urn:test:p", "urn:test:o"]);
        node.apply_unchecked(&graph, vec![change]).unwrap();
        let store = &node.store;
        let (key, whole) = store
            .graph_rows
            .iter()
            .next()
            .unwrap()
            .into_inner()
            .unwrap();
        let whole = whole.to_vec();
        for cut in 0..whole.len() {
            let row = ByteView::from(whole[..cut].to_vec());
            store.graph_rows.insert(key.clone(), row).unwrap();
            assert!(node.graph_snapshot(&graph).is_err(), "cut at {cut}");
        }
        // The fifth number is that of the quads. Behind the places of a quad come the number of its
        // dots, an actor and a counter.
        let mut fewer = whole.clone();
        assert_eq!(std::mem::replace(&mut fewer[4], 0), 1);
        let mut without_dots = whole[..whole.len() - 2].to_vec();
        assert_eq!(std::mem::replace(without_dots.last_mut().unwrap(), 0), 1);
        for row in [fewer, without_dots] {
            store.graph_rows.insert(key.clone(), row).unwrap();
            assert!(node.graph_snapshot(&graph).is_err());
            let policy = GraphPolicy::default();
            assert!(store.set_graph_policy(&graph, &policy).is_err());
        }
        let mut foreign = whole.clone();
        foreign[0] = ROW_FORMAT + 1;
        store.graph_rows.insert(key.clone(), foreign).unwrap();
        assert!(node.contains_graph(&graph).is_err());
        store.graph_rows.insert(key, whole).unwrap();
        assert_eq!(node.graph_snapshot(&graph).unwrap().quads.len(), 1);
    }
}
