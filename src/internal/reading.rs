//! Rows of the store as the last commit or an open change shows them.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::ops::{Bound, RangeBounds};
use std::sync::Arc;

use commonstorage::{ByteView, Database, Error, ErrorKind, Readable, Result, prefix_end};

use super::TermId;
#[cfg(feature = "search")]
use super::blocks::find_sorted;
use super::blocks::{BlockRows, Shape, find};
use super::changes::Lent;
use super::dictionary::{Face, KnownTerm, TermRow, WaitingTexts};
use super::pages::{
    CountRows, NameRows, count_in, count_pages, count_place, covers_counts, name_in, page_key,
};
use super::single_row::{Bounds, GraphKey, GraphRow, GraphSpaces, Pair, Part, RowCache, RowScan};

/// What the rows of a keyspace are.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Role {
    /// Texts of terms under their hash. A row is never changed or removed.
    Dictionary,
    Source,
    /// Made from the source by the upkeep alone, and never read by a change.
    Derived,
}

/// A keyspace of the store. Reads show the last commit, or in a view what its change sees.
#[derive(Clone)]
pub struct Keyspace {
    rows: commonstorage::Keyspace,
    role: Role,
    layout: Layout,
    lent: Option<Arc<Lent>>,
}

/// How the rows of a keyspace are stored.
#[derive(Clone)]
enum Layout {
    Plain,
    /// It holds a part of each graph, which lies elsewhere for a small one.
    Graphs(Part, Arc<GraphSpaces>),
    Blocks(Shape),
    /// Its counters lie in pages elsewhere.
    Counters(commonstorage::Keyspace),
    /// Each row takes the place of an earlier one, and never of a later one.
    Slots,
    /// The search work in the order of its tokens, in blocks.
    Queue,
    /// The terms of ids, in pages.
    Names,
    /// One face of the dictionary, whose latest texts may still wait in memory.
    Terms(Face, Arc<WaitingTexts>),
}

/// The state of all keyspaces that a reader keeps.
#[derive(Clone)]
pub(crate) enum Snapshot {
    Committed(Arc<Committed>),
    /// What a change sees, with the rows that it staged before.
    Within(Arc<Lent>),
}

/// The last commit. Rows of two reads may belong to different commits.
struct Newest;

/// A snapshot of the database with the rows of graphs that were read from it last.
pub(crate) struct Committed {
    snapshot: commonstorage::Snapshot,
    rows: RowCache,
}

/// One state of the stored rows, whatever they mean.
pub(super) trait State {
    fn stored(&self, space: &commonstorage::Keyspace, key: &[u8]) -> Result<Option<ByteView>>;

    fn stored_range(
        &self,
        space: &commonstorage::Keyspace,
        range: (Bound<&[u8]>, Bound<&[u8]>),
    ) -> commonstorage::Rows;

    /// The row of a graph, or `None` if it is not one row.
    fn graph_row(&self, spaces: &GraphSpaces, graph: GraphKey) -> Result<Option<GraphRow>>;
}

/// Rows of a range with the keys that the store knows. A failed read also comes as a [`Row`].
pub(crate) struct Rows(Source);

enum Source {
    Stored(commonstorage::Rows),
    Graph(Box<RowScan>),
    Small(Box<SmallScan>),
    Blocks(Box<BlockRows>),
    Queue(Box<BlockRows<6>>),
    Terms(commonstorage::Rows, Face),
    Names(Box<NameRows>),
    Counts(Box<CountRows>),
    Merged(Box<Merged>),
    Failed(Option<Error>),
}

/// Rows of several sources in the order of their keys.
struct Merged {
    sources: Vec<Rows>,
    /// The next row of each source.
    heads: Vec<Option<Pair>>,
}

/// One kind of key of all small graphs in a range.
struct SmallScan {
    graphs: commonstorage::Rows,
    part: (Part, Option<u8>),
    bounds: Bounds,
    open: Option<RowScan>,
}

/// One row of [`Rows`].
pub(crate) enum Row {
    Stored(commonstorage::Row),
    Made(Result<Pair>),
}

impl Keyspace {
    pub(super) fn new(rows: commonstorage::Keyspace, role: Role) -> Self {
        Self {
            rows,
            role,
            layout: Layout::Plain,
            lent: None,
        }
    }

    /// A keyspace of the query index whose rows all have one shape.
    pub(super) fn of_blocks(rows: commonstorage::Keyspace, shape: Shape) -> Self {
        Self {
            layout: Layout::Blocks(shape),
            ..Self::new(rows, Role::Derived)
        }
    }

    /// A keyspace of the query index whose counters lie in the pages of `counts`.
    pub(super) fn with_counters(
        rows: commonstorage::Keyspace,
        counts: commonstorage::Keyspace,
    ) -> Self {
        Self {
            layout: Layout::Counters(counts),
            ..Self::new(rows, Role::Derived)
        }
    }

    /// The keyspace of the receipts.
    pub(super) fn of_slots(rows: commonstorage::Keyspace) -> Self {
        Self {
            layout: Layout::Slots,
            ..Self::new(rows, Role::Source)
        }
    }

    /// The keyspace of the search work in its order.
    pub(super) fn of_queue(rows: commonstorage::Keyspace) -> Self {
        Self {
            layout: Layout::Queue,
            ..Self::new(rows, Role::Derived)
        }
    }

    /// The keyspace of the terms behind ids.
    pub(super) fn of_names(rows: commonstorage::Keyspace) -> Self {
        Self {
            layout: Layout::Names,
            ..Self::new(rows, Role::Derived)
        }
    }

    /// The keyspace with the page of a counter that has this key.
    pub(super) fn counts_of(&self, key: &[u8]) -> Option<&commonstorage::Keyspace> {
        match &self.layout {
            Layout::Counters(counts) => count_place(key).map(|_| counts),
            _ => None,
        }
    }

    pub(super) fn has_names(&self) -> bool {
        matches!(self.layout, Layout::Names)
    }

    /// One face of the dictionary.
    pub(super) fn of_terms(
        rows: commonstorage::Keyspace,
        face: Face,
        texts: &Arc<WaitingTexts>,
    ) -> Self {
        let role = match face {
            Face::Text => Role::Dictionary,
            Face::Ids(_) => Role::Derived,
        };
        Self {
            layout: Layout::Terms(face, Arc::clone(texts)),
            ..Self::new(rows, role)
        }
    }

    pub(super) fn face(&self) -> Option<Face> {
        match &self.layout {
            Layout::Terms(face, _) => Some(*face),
            _ => None,
        }
    }

    /// The text of a term that this change or a commit brought along, but not one that somebody
    /// else may still take back.
    pub(super) fn known_text(&self, id: TermId) -> Result<Option<ByteView>> {
        let key = id.to_be_bytes();
        if let Some(text) = self.lent.as_ref().and_then(|lent| lent.staged_term(&key)) {
            return Ok(Some(text));
        }
        match &self.layout {
            Layout::Terms(_, texts) => texts.committed(&self.rows, id),
            _ => self.rows.get(key),
        }
    }

    /// Removes all rows at once, which only a keyspace that shares its rows with nobody can do.
    pub(super) fn clear(&self) -> Result<()> {
        match &self.layout {
            Layout::Terms(..) => Err(Error::new(ErrorKind::Invalid, "terms are never removed")),
            _ => self.rows.clear(),
        }
    }

    pub(super) fn is_queue(&self) -> bool {
        matches!(self.layout, Layout::Queue)
    }

    pub(super) fn has_slots(&self) -> bool {
        matches!(self.layout, Layout::Slots)
    }

    /// The stored rows themselves, whatever they mean, in all keyspaces that belong to this one.
    pub(super) fn plain(&self) -> Vec<Self> {
        if self.face().is_some() {
            // The other faces need the same rows.
            return vec![self.clone()];
        }
        let counts = match &self.layout {
            Layout::Counters(counts) => Some(counts),
            _ => None,
        };
        let rows = [&self.rows].into_iter().chain(counts);
        rows.map(|rows| Self::new(rows.clone(), self.role))
            .collect()
    }

    /// Whether the store writes the row itself and not a larger one that holds it.
    pub(super) fn writes_plain(&self, key: &[u8]) -> bool {
        let is_block = self.blocks_of(key).is_some() || self.counts_of(key).is_some();
        let is_part = self.graph_of(key).is_some() || is_block;
        let is_own = !self.has_slots() && !self.is_queue() && !self.has_names();
        !is_part && is_own && self.face().is_none()
    }

    /// The keyspace and shape of the block that holds a row with this key.
    pub(super) fn blocks_of(&self, key: &[u8]) -> Option<(&commonstorage::Keyspace, Shape)> {
        match &self.layout {
            Layout::Blocks(shape) => Some((&self.rows, *shape)),
            Layout::Graphs(Part::State, spaces) => {
                let shape = Shape::Dirty;
                shape.key::<4>(key).map(|_| (&spaces.dirty, shape))
            }
            _ => None,
        }
    }

    /// A keyspace of source rows that holds one part of each graph.
    pub(super) fn of_graphs(
        rows: commonstorage::Keyspace,
        part: Part,
        spaces: &Arc<GraphSpaces>,
    ) -> Self {
        Self {
            layout: Layout::Graphs(part, Arc::clone(spaces)),
            ..Self::new(rows, Role::Source)
        }
    }

    /// The graph whose one row may hold `key`.
    pub(super) fn graph_of(&self, key: &[u8]) -> Option<(GraphKey, &Arc<GraphSpaces>)> {
        let Layout::Graphs(part, spaces) = &self.layout else {
            return None;
        };
        Some((part.split(key)?.0, spaces))
    }

    pub(super) fn part(&self) -> Option<Part> {
        match &self.layout {
            Layout::Graphs(part, _) => Some(*part),
            _ => None,
        }
    }

    fn is_plain(&self) -> bool {
        matches!(self.layout, Layout::Plain | Layout::Slots)
    }

    /// Reads a row of the last commit. The form of a graph may change between two reads, so a
    /// row that seems to be missing is looked for again in one state.
    pub(super) fn newest(&self, key: &[u8]) -> Result<Option<ByteView>> {
        let found = self.read(&Newest, key)?;
        match &self.layout {
            Layout::Graphs(part, spaces) if found.is_none() && part.split(key).is_some() => {
                self.read(&Committed::newest(&spaces.database), key)
            }
            _ => Ok(found),
        }
    }

    pub(super) fn read(&self, state: &impl State, key: &[u8]) -> Result<Option<ByteView>> {
        match &self.layout {
            Layout::Plain | Layout::Slots => state.stored(&self.rows, key),
            Layout::Graphs(part, spaces) => match part.split(key) {
                Some(place) => self.read_part(state, (*part, spaces), (key, place)),
                None => match self.blocks_of(key) {
                    Some(blocks) => read_block(state, blocks, key),
                    None => state.stored(&self.rows, key),
                },
            },
            Layout::Blocks(shape) => read_block(state, (&self.rows, *shape), key),
            Layout::Counters(counts) => match count_place(key) {
                Some((page, place)) => {
                    let page = state.stored(counts, page)?;
                    page.map_or(Ok(None), |page| count_in(&page, place))
                }
                None => state.stored(&self.rows, key),
            },
            Layout::Queue => {
                let mut rows = self.read_range(state, (Bound::Included(key), Bound::Included(key)));
                rows.next().map(Row::value).transpose()
            }
            Layout::Names => {
                let Some(page) = page_key(key) else {
                    return Ok(None);
                };
                let page = state.stored(&self.rows, &page)?;
                Ok(page.and_then(|page| name_in(&page, key)))
            }
            Layout::Terms(face, texts) => {
                let show = |row: Option<ByteView>| -> Result<Option<ByteView>> {
                    Ok((row.map(TermRow::open).transpose()?).and_then(|row| row.show(*face)))
                };
                let shown = show(state.stored(&self.rows, key)?)?;
                if shown.is_some() || *face != Face::Text {
                    return Ok(shown);
                }
                // A text belongs to its key for ever, so a later state may give it too.
                let id = key.try_into().map(TermId::from_be_bytes);
                match id.ok().and_then(|id| texts.text(id)) {
                    Some(text) => Ok(Some(text.as_bytes().into())),
                    None => show(self.rows.get(key)?),
                }
            }
        }
    }

    /// Reads a part of a graph, first where the graph had it the last time. It never has rows in
    /// both forms.
    fn read_part(
        &self,
        state: &impl State,
        (part, spaces): (Part, &GraphSpaces),
        (key, (graph, rest)): (&[u8], (GraphKey, &[u8])),
    ) -> Result<Option<ByteView>> {
        let seems_large = part == Part::State && spaces.large.has(graph);
        if seems_large && let Some(value) = state.stored(&self.rows, key)? {
            return Ok(Some(value));
        }
        if let Some(row) = state.graph_row(spaces, graph)? {
            if seems_large {
                spaces.large.forget(graph);
            }
            return row.get(part, rest);
        }
        if seems_large {
            return Ok(None);
        }
        let value = state.stored(&self.rows, key)?;
        if value.is_some() {
            spaces.large.note(graph);
        }
        Ok(value)
    }

    pub(super) fn read_range(
        &self,
        state: &impl State,
        range: (Bound<&[u8]>, Bound<&[u8]>),
    ) -> Rows {
        let blocks = |space, shape: Shape| {
            let keys = shape.range(range);
            let stored = state.stored_range(space, as_slices(&keys.stored(shape)));
            Rows(Source::Blocks(Box::new(BlockRows::new(
                stored, shape, keys,
            ))))
        };
        let (part, spaces) = match &self.layout {
            Layout::Graphs(part, spaces) => (part, spaces),
            Layout::Plain | Layout::Slots => {
                return Rows(Source::Stored(state.stored_range(&self.rows, range)));
            }
            Layout::Queue => {
                let keys = Shape::Queue.range(range);
                let stored = state.stored_range(&self.rows, as_slices(&keys.stored(Shape::Queue)));
                let rows = BlockRows::new(stored, Shape::Queue, keys);
                return Rows(Source::Queue(Box::new(rows)));
            }
            Layout::Names => {
                let page = |key: &[u8]| {
                    let mut id = [0; 8];
                    let size = key.len().min(8);
                    id[..size].copy_from_slice(&key[..size]);
                    page_key(&id).unwrap_or_default()
                };
                // The last page may hold ids behind the range, which are left out one by one.
                let ends = (range.0.map(page), range.1.map(page));
                let from = match &ends.0 {
                    Bound::Included(page) | Bound::Excluded(page) => Bound::Included(&page[..]),
                    Bound::Unbounded => Bound::Unbounded,
                };
                let to = match &ends.1 {
                    Bound::Included(page) | Bound::Excluded(page) => Bound::Included(&page[..]),
                    Bound::Unbounded => Bound::Unbounded,
                };
                let pages = state.stored_range(&self.rows, (from, to));
                let rows = NameRows::new(pages, Bounds::of(range));
                return Rows(Source::Names(Box::new(rows)));
            }
            Layout::Terms(face, _) => {
                return Rows(Source::Terms(state.stored_range(&self.rows, range), *face));
            }
            Layout::Blocks(shape) => return blocks(&self.rows, *shape),
            Layout::Counters(counts) => {
                let stored = Rows(Source::Stored(state.stored_range(&self.rows, range)));
                if covers_counts(range) == Some(false) {
                    return stored;
                }
                let pages = state.stored_range(counts, count_pages(range));
                let counts = CountRows::new(pages, Bounds::of(range));
                return Rows::merged(vec![stored, Rows(Source::Counts(Box::new(counts)))]);
            }
        };
        let bounds = Bounds::of(range);
        if let Some(graph) = part.single(range) {
            return Rows(match state.graph_row(spaces, graph) {
                Ok(Some(row)) => {
                    let scan = RowScan::new((graph, row), (*part, None), bounds);
                    Source::Graph(Box::new(scan))
                }
                Ok(None) => Source::Stored(state.stored_range(&self.rows, range)),
                Err(error) => Source::Failed(Some(error)),
            });
        }
        let small = part.kinds().iter().filter_map(|kind| {
            let graphs = bounds.graphs(*kind)?;
            Some(Rows(Source::Small(Box::new(SmallScan {
                graphs: state.stored_range(&spaces.rows, graphs.borrow()),
                part: (*part, *kind),
                bounds: bounds.clone(),
                open: None,
            }))))
        });
        let dirty = match (part, Shape::Dirty.covers(range)) {
            (Part::State, Some(true)) => return blocks(&spaces.dirty, Shape::Dirty),
            (Part::State, None) => Some(blocks(&spaces.dirty, Shape::Dirty)),
            _ => None,
        };
        let stored = Rows(Source::Stored(state.stored_range(&self.rows, range)));
        Rows::merged([stored].into_iter().chain(small).chain(dirty).collect())
    }

    /// The same rows as the change of `lent` sees them.
    pub(super) fn within(&self, lent: &Arc<Lent>) -> Self {
        Self {
            lent: Some(Arc::clone(lent)),
            ..self.clone()
        }
    }

    pub(super) fn role(&self) -> Role {
        self.role
    }

    pub(super) fn committed(&self) -> &commonstorage::Keyspace {
        &self.rows
    }

    #[inline]
    pub(crate) fn get<K: AsRef<[u8]>>(&self, key: K) -> Result<Option<ByteView>> {
        match &self.lent {
            None => self.newest(key.as_ref()),
            Some(lent) => lent.get(self, key.as_ref()),
        }
    }

    #[inline]
    pub(crate) fn contains_key<K: AsRef<[u8]>>(&self, key: K) -> Result<bool> {
        match &self.lent {
            None if self.is_plain() => self.rows.contains_key(key),
            None => Ok(self.newest(key.as_ref())?.is_some()),
            Some(lent) => Ok(lent.get(self, key.as_ref())?.is_some()),
        }
    }

    /// The length of the latest value of `key` in bytes.
    pub(crate) fn size_of<K: AsRef<[u8]>>(&self, key: K) -> Result<Option<u32>> {
        let value = self.get(key)?;
        Ok(value.map(|value| u32::try_from(value.len()).unwrap_or(u32::MAX)))
    }

    pub(crate) fn range<K: AsRef<[u8]>, R: RangeBounds<K>>(&self, range: R) -> Rows {
        let range = as_slices(&range);
        match (&self.lent, &self.layout) {
            (Some(lent), _) => self.read_range(&**lent, range),
            (None, Layout::Graphs(_, spaces)) => {
                self.read_range(&Committed::newest(&spaces.database), range)
            }
            (None, _) => self.read_range(&Newest, range),
        }
    }

    pub(crate) fn prefix<K: AsRef<[u8]>>(&self, prefix: K) -> Rows {
        with_prefix(prefix.as_ref(), |range| self.range::<&[u8], _>(range))
    }

    pub(crate) fn iter(&self) -> Rows {
        self.range::<&[u8], _>(..)
    }

    pub(crate) fn is_empty(&self) -> Result<bool> {
        self.iter().has_row().map(|found| !found)
    }
}

/// Upkeep of its files, and writes in commits of their own.
impl std::ops::Deref for Keyspace {
    type Target = commonstorage::Keyspace;

    fn deref(&self) -> &Self::Target {
        &self.rows
    }
}

impl AsRef<commonstorage::Keyspace> for Keyspace {
    fn as_ref(&self) -> &commonstorage::Keyspace {
        &self.rows
    }
}

impl Committed {
    fn newest(database: &Database) -> Self {
        Self {
            snapshot: database.snapshot(),
            rows: RowCache::default(),
        }
    }
}

impl State for Newest {
    #[inline]
    fn stored(&self, space: &commonstorage::Keyspace, key: &[u8]) -> Result<Option<ByteView>> {
        space.get(key)
    }

    fn stored_range(
        &self,
        space: &commonstorage::Keyspace,
        range: (Bound<&[u8]>, Bound<&[u8]>),
    ) -> commonstorage::Rows {
        space.range::<&[u8], _>(range)
    }

    fn graph_row(&self, spaces: &GraphSpaces, graph: GraphKey) -> Result<Option<GraphRow>> {
        spaces.rows.get(graph)?.map(GraphRow::open).transpose()
    }
}

#[cfg(test)]
thread_local! {
    static STORED_RANGES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Ranges that this thread opened in snapshots so far. Test-only.
#[cfg(test)]
pub(super) fn stored_ranges() -> usize {
    STORED_RANGES.get()
}

impl State for Committed {
    #[inline]
    fn stored(&self, space: &commonstorage::Keyspace, key: &[u8]) -> Result<Option<ByteView>> {
        self.snapshot.get(space, key)
    }

    fn stored_range(
        &self,
        space: &commonstorage::Keyspace,
        range: (Bound<&[u8]>, Bound<&[u8]>),
    ) -> commonstorage::Rows {
        #[cfg(test)]
        STORED_RANGES.set(stored_ranges() + 1);
        self.snapshot.range::<&[u8], _>(space, range)
    }

    fn graph_row(&self, spaces: &GraphSpaces, graph: GraphKey) -> Result<Option<GraphRow>> {
        let read = || self.snapshot.get(&spaces.rows, graph);
        self.rows.get_or(graph, read)
    }
}

impl From<commonstorage::Snapshot> for Snapshot {
    fn from(snapshot: commonstorage::Snapshot) -> Self {
        Self::Committed(Arc::new(Committed {
            snapshot,
            rows: RowCache::default(),
        }))
    }
}

impl Snapshot {
    /// The sequence of the database when the snapshot was opened. A change has none, since the
    /// commit it will become is not there yet.
    pub(crate) fn sequence(&self) -> u64 {
        match self {
            Self::Committed(state) => state.snapshot.sequence(),
            Self::Within(_) => 0,
        }
    }

    /// Whether this is what a change sees, for which no query index exists.
    pub(super) fn is_within(&self) -> bool {
        matches!(self, Self::Within(_))
    }

    #[inline]
    pub(crate) fn get<K: AsRef<[u8]>>(&self, space: &Keyspace, key: K) -> Result<Option<ByteView>> {
        match self {
            Self::Committed(state) => space.read(&**state, key.as_ref()),
            Self::Within(lent) => lent.get(space, key.as_ref()),
        }
    }

    /// Whether the stored row of a term has this text. Without a row it may still wait in memory.
    #[inline]
    pub(crate) fn has_text(&self, terms: &Keyspace, id: TermId, text: &[u8]) -> Result<bool> {
        let Self::Committed(state) = self else {
            return Ok(false);
        };
        let row = state.stored(&terms.rows, &id.to_be_bytes())?;
        row.map_or(Ok(false), |row| Ok(TermRow::text_in(&row)? == text))
    }

    /// The values of `keys`, which are sorted and all lie in blocks.
    #[cfg(feature = "search")]
    pub(super) fn get_sorted(
        &self,
        space: &Keyspace,
        keys: &[ByteView],
    ) -> Result<Vec<Option<ByteView>>> {
        let Some((blocks, shape)) = keys.first().and_then(|key| space.blocks_of(key)) else {
            return keys.iter().map(|key| self.get(space, key)).collect();
        };
        let known = keys.iter().map(|key| shape.key::<4>(key));
        let Some(known) = known.collect::<Option<Vec<_>>>() else {
            return keys.iter().map(|key| self.get(space, key)).collect();
        };
        let open = |key: &_| self.stored_range(blocks, as_slices(&shape.stored_from(key)));
        let found = find_sorted((open, shape), &known)?;
        let values = known.iter().zip(found);
        let values = values.map(|(key, value)| Some(shape.value_bytes(key, value?)));
        Ok(values.collect())
    }

    /// What the dictionary has of sorted terms, with the ids of the place that `ids` shows.
    pub(super) fn known_terms(&self, ids: &Keyspace, terms: &[TermId]) -> Result<Vec<KnownTerm>> {
        let Some(Face::Ids(place)) = ids.face() else {
            return Err(Error::new(ErrorKind::Invalid, "a keyspace holds no ids"));
        };
        // The rows hold texts of any length, so only one of them is in memory at a time.
        let known = terms.iter().map(|term| {
            let key = term.to_be_bytes();
            let row = match self {
                Self::Committed(state) => state.stored(&ids.rows, &key)?,
                Self::Within(lent) => lent.stored(&ids.rows, &key)?,
            };
            KnownTerm::of_row(row, place)
        });
        known.collect()
    }

    /// The values of `keys`, which are of one graph if the keyspace holds graphs.
    pub(crate) fn get_many<K: AsRef<[u8]>>(
        &self,
        space: &Keyspace,
        keys: &[K],
    ) -> Result<Vec<Option<ByteView>>> {
        let graph = keys.first().and_then(|key| space.graph_of(key.as_ref()));
        let row = match (graph, self) {
            (None, _) => None,
            (Some((graph, spaces)), Self::Committed(state)) => state.graph_row(spaces, graph)?,
            (Some((graph, spaces)), Self::Within(lent)) => lent.graph_row(spaces, graph)?,
        };
        if row.is_some()
            || matches!(
                space.layout,
                Layout::Blocks(_) | Layout::Counters(_) | Layout::Terms(..) | Layout::Names
            )
        {
            return keys.iter().map(|key| self.get(space, key)).collect();
        }
        match self {
            Self::Committed(state) => state.snapshot.get_many(space, keys),
            Self::Within(lent) => lent.get_many(space, keys),
        }
    }

    fn stored_range(
        &self,
        space: &commonstorage::Keyspace,
        range: (Bound<&[u8]>, Bound<&[u8]>),
    ) -> commonstorage::Rows {
        match self {
            Self::Committed(state) => state.stored_range(space, range),
            Self::Within(lent) => lent.stored_range(space, range),
        }
    }

    /// The state rows of all graphs, first of the large and then of the small ones, whose other
    /// rows would else be read once for each kind.
    pub(crate) fn graph_states(&self, space: &Keyspace) -> impl Iterator<Item = Row> {
        let small = match &space.layout {
            Layout::Graphs(part, spaces) => Some(Rows(Source::Small(Box::new(SmallScan {
                graphs: self.stored_range(&spaces.rows, (Bound::Unbounded, Bound::Unbounded)),
                part: (*part, None),
                bounds: Bounds(Bound::Unbounded, Bound::Unbounded),
                open: None,
            })))),
            _ => None,
        };
        let stored = Part::State.kinds().iter().flatten().map(|kind| {
            let (from, to) = ([*kind], [*kind + 1]);
            let range = (Bound::Included(&from[..]), Bound::Excluded(&to[..]));
            self.stored_range(&space.rows, range)
        });
        let stored: Vec<_> = stored.collect();
        let stored = stored.into_iter().flatten().map(Row::Stored);
        stored.chain(small.into_iter().flatten())
    }

    #[inline]
    pub(crate) fn contains_key<K: AsRef<[u8]>>(&self, space: &Keyspace, key: K) -> Result<bool> {
        match self {
            Self::Committed(state) if space.is_plain() => state.snapshot.contains_key(space, key),
            Self::Committed(state) => Ok(space.read(&**state, key.as_ref())?.is_some()),
            Self::Within(lent) => Ok(lent.get(space, key.as_ref())?.is_some()),
        }
    }

    #[cfg(feature = "search")]
    #[inline]
    pub(crate) fn size_of<K: AsRef<[u8]>>(&self, space: &Keyspace, key: K) -> Result<Option<u32>> {
        match self {
            Self::Committed(state) if space.is_plain() => state.snapshot.size_of(space, key),
            Self::Committed(state) => {
                let value = space.read(&**state, key.as_ref())?;
                Ok(value.map(|value| u32::try_from(value.len()).unwrap_or(u32::MAX)))
            }
            Self::Within(lent) => {
                let value = lent.get(space, key.as_ref())?;
                Ok(value.map(|value| u32::try_from(value.len()).unwrap_or(u32::MAX)))
            }
        }
    }

    pub(crate) fn range<K: AsRef<[u8]>, R: RangeBounds<K>>(
        &self,
        space: &Keyspace,
        range: R,
    ) -> Rows {
        let range = as_slices(&range);
        match self {
            Self::Committed(state) => space.read_range(&**state, range),
            Self::Within(lent) => space.read_range(&**lent, range),
        }
    }

    pub(crate) fn prefix<K: AsRef<[u8]>>(&self, space: &Keyspace, prefix: K) -> Rows {
        with_prefix(prefix.as_ref(), |range| {
            self.range::<&[u8], _>(space, range)
        })
    }

    pub(crate) fn iter(&self, space: &Keyspace) -> Rows {
        self.range::<&[u8], _>(space, ..)
    }
}

impl Rows {
    /// Whether the range has a row left. A failed read is an error and not a row.
    pub(crate) fn has_row(mut self) -> Result<bool> {
        Ok(self.next().map(Row::key).transpose()?.is_some())
    }

    /// The next key of an order of the query index, whose rows have no values.
    #[inline]
    pub(crate) fn next_order(&mut self) -> Option<Result<[u8; 32]>> {
        if let Source::Blocks(rows) = &mut self.0 {
            let entry = rows.next_entry().transpose()?;
            return Some(entry.map(|(key, _)| key.order_bytes()));
        }
        let key = self.next()?.key().and_then(|key| {
            let key = <[u8; 32]>::try_from(key.as_ref());
            key.map_err(|_| Error::new(ErrorKind::Damaged, "a key of the index has a wrong size"))
        });
        Some(key)
    }

    fn merged(mut sources: Vec<Self>) -> Self {
        if sources.len() == 1 {
            return sources.remove(0);
        }
        let heads = Vec::new();
        Self(Source::Merged(Box::new(Merged { sources, heads })))
    }

    fn next_pair(&mut self) -> Result<Option<Pair>> {
        self.next().map(Row::into_inner).transpose()
    }
}

impl Iterator for Rows {
    type Item = Row;

    #[inline]
    fn next(&mut self) -> Option<Row> {
        match &mut self.0 {
            Source::Stored(rows) => rows.next().map(Row::Stored),
            Source::Graph(rows) => rows.next().map(Row::Made),
            Source::Small(rows) => rows.next_pair().transpose().map(Row::Made),
            Source::Blocks(rows) => rows.next_pair().transpose().map(Row::Made),
            Source::Queue(rows) => rows.next_pair().transpose().map(Row::Made),
            Source::Names(rows) => rows.next_pair().transpose().map(Row::Made),
            Source::Counts(rows) => rows.next_pair().transpose().map(Row::Made),
            Source::Terms(rows, face) => rows.find_map(|row| shown_row(row, *face)),
            Source::Merged(rows) => rows.next_pair().transpose().map(Row::Made),
            Source::Failed(error) => error.take().map(|error| Row::Made(Err(error))),
        }
    }
}

/// What `face` shows of a row of the dictionary.
fn shown_row(row: commonstorage::Row, face: Face) -> Option<Row> {
    let shown = row.into_inner().and_then(|(key, value)| {
        let value = TermRow::open(value)?.show(face);
        Ok(value.map(|value| (key, value)))
    });
    shown.transpose().map(Row::Made)
}

impl Merged {
    fn next_pair(&mut self) -> Result<Option<Pair>> {
        if self.heads.is_empty() {
            let first = self.sources.iter_mut().map(Rows::next_pair);
            self.heads = first.collect::<Result<_>>()?;
        }
        let first = (self.heads.iter().enumerate())
            .filter_map(|(source, head)| Some((source, &head.as_ref()?.0)))
            .min_by_key(|(_, key)| *key)
            .map(|(source, _)| source);
        let Some(source) = first else {
            return Ok(None);
        };
        let next = self.sources[source].next_pair()?;
        Ok(std::mem::replace(&mut self.heads[source], next))
    }
}

impl SmallScan {
    fn next_pair(&mut self) -> Result<Option<Pair>> {
        loop {
            if let Some(pair) = self.open.as_mut().and_then(Iterator::next) {
                return pair.map(Some);
            }
            let Some(row) = self.graphs.next() else {
                return Ok(None);
            };
            let (graph, row) = row.into_inner()?;
            let graph = GraphKey::try_from(graph.as_ref())
                .map_err(|_| Error::new(ErrorKind::Damaged, "a graph row has no graph"))?;
            let row = (graph, GraphRow::open(row)?);
            self.open = Some(RowScan::new(row, self.part, self.bounds.clone()));
        }
    }
}

impl Row {
    #[inline]
    pub(crate) fn key(self) -> Result<ByteView> {
        match self {
            Self::Stored(row) => row.key(),
            Self::Made(pair) => pair.map(|(key, _)| key),
        }
    }

    #[inline]
    pub(crate) fn value(self) -> Result<ByteView> {
        match self {
            Self::Stored(row) => row.value(),
            Self::Made(pair) => pair.map(|(_, value)| value),
        }
    }

    #[inline]
    pub(crate) fn into_inner(self) -> Result<Pair> {
        match self {
            Self::Stored(row) => row.into_inner(),
            Self::Made(pair) => pair,
        }
    }
}

fn read_block(
    state: &impl State,
    (space, shape): (&commonstorage::Keyspace, Shape),
    key: &[u8],
) -> Result<Option<ByteView>> {
    let Some(key) = shape.key::<4>(key) else {
        return Ok(None);
    };
    let range = shape.stored_from(&key);
    let stored = state.stored_range(space, as_slices(&range));
    find((stored, shape), &key)
}

fn as_slices<'a, K: AsRef<[u8]> + 'a>(
    range: &'a impl RangeBounds<K>,
) -> (Bound<&'a [u8]>, Bound<&'a [u8]>) {
    let [start, end] = [range.start_bound(), range.end_bound()];
    (start.map(K::as_ref), end.map(K::as_ref))
}

/// Reads the range of all keys that begin with `prefix`.
fn with_prefix(prefix: &[u8], read: impl FnOnce((Bound<&[u8]>, Bound<&[u8]>)) -> Rows) -> Rows {
    let end = prefix_end(prefix);
    let end = end.as_deref().map_or(Bound::Unbounded, Bound::Excluded);
    read((Bound::Included(prefix), end))
}
