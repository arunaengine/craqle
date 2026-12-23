//! Rows of the store as the last commit or an open change shows them.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::ops::{Bound, RangeBounds};
use std::sync::Arc;

use commonstorage::{ByteView, Database, Error, Readable, Result, prefix_end};

use super::changes::Lent;
use super::graph_rows::{Bounds, GraphKey, GraphRow, GraphSpaces, Pair, Part, RowCache, RowScan};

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
    /// Set if it holds a part of each graph, which lies elsewhere for a small one.
    graphs: Option<(Part, Arc<GraphSpaces>)>,
    lent: Option<Arc<Lent>>,
}

/// The state of all keyspaces that a reader keeps.
#[derive(Clone)]
pub(crate) enum Snapshot {
    Committed(Arc<Committed>),
    /// What a change sees, with the rows that it staged before.
    Within(Arc<Lent>),
}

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
    Merged(Box<Merged>),
    Failed(Option<Error>),
}

/// The rows of large and small graphs in the order of their keys.
struct Merged {
    stored: commonstorage::Rows,
    small: Vec<SmallScan>,
    /// The next row of `stored` and of each of `small`.
    heads: Vec<Option<Pair>>,
    started: bool,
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
            graphs: None,
            lent: None,
        }
    }

    /// A keyspace of source rows that holds one part of each graph.
    pub(super) fn of_graphs(
        rows: commonstorage::Keyspace,
        part: Part,
        spaces: &Arc<GraphSpaces>,
    ) -> Self {
        Self {
            graphs: Some((part, Arc::clone(spaces))),
            ..Self::new(rows, Role::Source)
        }
    }

    /// The graph whose one row may hold `key`.
    pub(super) fn graph_of(&self, key: &[u8]) -> Option<(GraphKey, &Arc<GraphSpaces>)> {
        let (part, spaces) = self.graphs.as_ref()?;
        Some((part.split(key)?.0, spaces))
    }

    pub(super) fn part(&self) -> Option<Part> {
        self.graphs.as_ref().map(|(part, _)| *part)
    }

    /// Reads a row of the last commit. The form of a graph may change between two reads, so a
    /// row that seems to be missing is looked for again in one state.
    fn newest(&self, key: &[u8]) -> Result<Option<ByteView>> {
        let Some((graph, spaces)) = self.graph_of(key) else {
            return self.rows.get(key);
        };
        if spaces.rows.get(graph)?.is_none()
            && let Some(value) = self.rows.get(key)?
        {
            return Ok(Some(value));
        }
        self.read(&Committed::newest(&spaces.database), key)
    }

    pub(super) fn read(&self, state: &impl State, key: &[u8]) -> Result<Option<ByteView>> {
        if let Some((part, spaces)) = &self.graphs
            && let Some((graph, rest)) = part.split(key)
            && let Some(row) = state.graph_row(spaces, graph)?
        {
            return row.get(*part, rest);
        }
        state.stored(&self.rows, key)
    }

    pub(super) fn read_range(
        &self,
        state: &impl State,
        range: (Bound<&[u8]>, Bound<&[u8]>),
    ) -> Rows {
        let Some((part, spaces)) = &self.graphs else {
            return Rows(Source::Stored(state.stored_range(&self.rows, range)));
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
            Some(SmallScan {
                graphs: state.stored_range(&spaces.rows, graphs.borrow()),
                part: (*part, *kind),
                bounds: bounds.clone(),
                open: None,
            })
        });
        let small: Vec<_> = small.collect();
        let stored = state.stored_range(&self.rows, range);
        if small.is_empty() {
            return Rows(Source::Stored(stored));
        }
        Rows(Source::Merged(Box::new(Merged {
            stored,
            small,
            heads: Vec::new(),
            started: false,
        })))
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
            None if self.graphs.is_none() => self.rows.contains_key(key),
            None => Ok(self.newest(key.as_ref())?.is_some()),
            Some(lent) => Ok(lent.get(self, key.as_ref())?.is_some()),
        }
    }

    pub(crate) fn range<K: AsRef<[u8]>, R: RangeBounds<K>>(&self, range: R) -> Rows {
        let range = as_slices(&range);
        match (&self.lent, &self.graphs) {
            (Some(lent), _) => self.read_range(&**lent, range),
            (None, None) => Rows(Source::Stored(self.rows.range::<&[u8], _>(range))),
            (None, Some((_, spaces))) => {
                self.read_range(&Committed::newest(&spaces.database), range)
            }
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
        self.snapshot.range::<&[u8], _>(space, range)
    }

    fn graph_row(&self, spaces: &GraphSpaces, graph: GraphKey) -> Result<Option<GraphRow>> {
        let read = || self.snapshot.get(&spaces.rows, graph);
        self.rows.get_or(graph, read)
    }
}

impl From<commonstorage::Snapshot> for Snapshot {
    fn from(snapshot: commonstorage::Snapshot) -> Self {
        let rows = RowCache::default();
        Self::Committed(Arc::new(Committed { snapshot, rows }))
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
        if row.is_some() {
            return keys.iter().map(|key| self.get(space, key)).collect();
        }
        match self {
            Self::Committed(state) => state.snapshot.get_many(space, keys),
            Self::Within(lent) => lent.get_many(space, keys),
        }
    }

    #[inline]
    pub(crate) fn contains_key<K: AsRef<[u8]>>(&self, space: &Keyspace, key: K) -> Result<bool> {
        match self {
            Self::Committed(state) if space.graphs.is_none() => {
                state.snapshot.contains_key(space, key)
            }
            Self::Committed(state) => Ok(space.read(&**state, key.as_ref())?.is_some()),
            Self::Within(lent) => Ok(lent.get(space, key.as_ref())?.is_some()),
        }
    }

    #[cfg(feature = "search")]
    #[inline]
    pub(crate) fn size_of<K: AsRef<[u8]>>(&self, space: &Keyspace, key: K) -> Result<Option<u32>> {
        match self {
            Self::Committed(state) => state.snapshot.size_of(space, key),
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
}

impl Iterator for Rows {
    type Item = Row;

    #[inline]
    fn next(&mut self) -> Option<Row> {
        match &mut self.0 {
            Source::Stored(rows) => rows.next().map(Row::Stored),
            Source::Graph(rows) => rows.next().map(Row::Made),
            Source::Merged(rows) => rows.next_pair().transpose().map(Row::Made),
            Source::Failed(error) => error.take().map(|error| Row::Made(Err(error))),
        }
    }
}

impl Merged {
    fn next_pair(&mut self) -> Result<Option<Pair>> {
        if !self.started {
            self.started = true;
            self.heads = vec![None; self.small.len() + 1];
            for source in 0..self.heads.len() {
                self.advance(source)?;
            }
        }
        let first = (self.heads.iter().enumerate())
            .filter_map(|(source, head)| Some((source, &head.as_ref()?.0)))
            .min_by_key(|(_, key)| *key)
            .map(|(source, _)| source);
        let Some(source) = first else {
            return Ok(None);
        };
        let pair = self.heads[source].take();
        self.advance(source)?;
        Ok(pair)
    }

    fn advance(&mut self, source: usize) -> Result<()> {
        self.heads[source] = match source.checked_sub(1) {
            None => self.stored.next().map(|row| row.into_inner()).transpose()?,
            Some(small) => self.small[small].next_pair()?,
        };
        Ok(())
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
            let graph = GraphKey::try_from(graph.as_ref()).map_err(|_| {
                Error::new(
                    commonstorage::ErrorKind::Damaged,
                    "a graph row has no graph",
                )
            })?;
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
