//! Graphs so small that the query index leaves out their graph-first orders and counters.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

use super::{
    GraphStore, IndexCounterKey, IndexCursorOrder, IndexHeaderRead, IndexSlot, IndexSpaces,
    Keyspace, QueryQuad, QueryQuadKey, QueryTermId, Result, Snapshot, StoreCore, StoreError,
    StoreReadSnapshot, StoredIndexState, TermId, decode_index_count, decode_query_id,
    decode_source_id, dots_empty, gosp_key, gpos_key, gspo_key, live_counter_keys,
    query_index_prefix,
};
use crate::cache::BoundedCache;

/// Most quads of a graph whose rows are left out. Reading them from the source is as fast.
pub(super) const SMALL_GRAPH: u64 = 512;
/// Marks the count of a graph whose rows are left out. No graph has that many quads.
const SMALL_FLAG: u64 = 1 << 63;
/// Small graphs that one read view keeps at a time, and their bytes.
const KEPT_GRAPHS: usize = 4_096;
const KEPT_BYTES: usize = 16 * 1_048_576;

/// The state row of a graph in the index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct GraphRows {
    pub(super) count: u64,
    /// Whether the index holds the graph-first orders and the counters within the graph.
    pub(super) ordered: bool,
}

impl GraphRows {
    pub(super) fn decode(value: u64) -> Self {
        Self {
            count: value & !SMALL_FLAG,
            ordered: value & SMALL_FLAG == 0,
        }
    }

    pub(super) fn encode(self) -> u64 {
        match self.ordered {
            true => self.count,
            false => self.count | SMALL_FLAG,
        }
    }

    /// Whether the graph should have the other form. Growing and shrinking have limits apart, so
    /// that a graph near one of them is not written again and again.
    pub(super) fn is_unfit(self, limit: u64) -> bool {
        match self.ordered {
            true => self.count <= limit / 2,
            false => self.count > limit,
        }
    }
}

/// Makes the graph-first keys of small graphs from the source rows of one state.
pub(crate) struct SmallGraphs {
    core: Arc<StoreCore>,
    source: Snapshot,
    quads: Keyspace,
    index: Snapshot,
    meta: Keyspace,
    term_to_query: Keyspace,
    query_to_term: Keyspace,
    /// Graphs that were asked for, and `None` for those whose rows the index holds.
    known: Mutex<BoundedCache<QueryTermId, Option<Arc<SmallGraph>>>>,
}

struct SmallGraph {
    quads: Vec<QueryQuad>,
    gspo: OnceLock<Vec<QueryQuadKey>>,
    gpos: OnceLock<Vec<QueryQuadKey>>,
    gosp: OnceLock<Vec<QueryQuadKey>>,
}

impl SmallGraph {
    fn ordered(&self, order: IndexCursorOrder) -> Option<&[QueryQuadKey]> {
        let sorted = |key: fn(QueryQuad) -> QueryQuadKey| {
            let mut keys: Vec<_> = self.quads.iter().copied().map(key).collect();
            keys.sort_unstable();
            keys
        };
        match order {
            IndexCursorOrder::Gspo => Some(self.gspo.get_or_init(|| sorted(gspo_key))),
            IndexCursorOrder::Gpos => Some(self.gpos.get_or_init(|| sorted(gpos_key))),
            IndexCursorOrder::Gosp => Some(self.gosp.get_or_init(|| sorted(gosp_key))),
            IndexCursorOrder::Spog | IndexCursorOrder::Posg | IndexCursorOrder::Ospg => None,
        }
    }
}

impl SmallGraphs {
    pub(super) fn new(
        store: &GraphStore,
        view: &StoreReadSnapshot,
        spaces: IndexSpaces<'_>,
    ) -> Self {
        Self {
            core: Arc::clone(&store.core),
            source: view.snapshot.clone(),
            quads: store.quads.clone(),
            index: view.index_ref().clone(),
            meta: spaces.meta.clone(),
            term_to_query: spaces.term_to_query.clone(),
            query_to_term: spaces.query_to_term.clone(),
            known: Mutex::new(BoundedCache::new(KEPT_GRAPHS, KEPT_BYTES)),
        }
    }

    /// The keys of a graph-first `order` that begin with `prefix`, or `None` if the index holds
    /// them.
    pub(crate) fn keys(
        &self,
        order: IndexCursorOrder,
        prefix: &[u8],
    ) -> Result<Option<Vec<QueryQuadKey>>> {
        let graph = prefix
            .first_chunk::<8>()
            .ok_or(StoreError::IndexVerificationFailed(
                "graph-order-without-graph",
            ))?;
        let Some(graph) = self.graph(QueryTermId::from_be_bytes(*graph))? else {
            return Ok(None);
        };
        let Some(keys) = graph.ordered(order) else {
            return Ok(None);
        };
        let start = keys.partition_point(|key| &key[..prefix.len()] < prefix);
        let found = keys[start..].iter().copied();
        Ok(Some(
            found.take_while(|key| key.starts_with(prefix)).collect(),
        ))
    }

    /// How many quads a counter within a small graph stands for, or `None` if the index has it.
    pub(super) fn count(&self, counter: IndexCounterKey) -> Result<Option<u64>> {
        let prefix = match counter {
            IndexCounterKey::GraphPredicate(graph, predicate) => {
                query_index_prefix(&[graph, predicate])
            }
            IndexCounterKey::GraphPredicateObject(graph, predicate, object) => {
                query_index_prefix(&[graph, predicate, object])
            }
            _ => return Ok(None),
        };
        let keys = self.keys(IndexCursorOrder::Gpos, &prefix)?;
        Ok(keys.map(|keys| keys.len() as u64))
    }

    fn graph(&self, graph: QueryTermId) -> Result<Option<Arc<SmallGraph>>> {
        let known = || self.known.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(found) = known().get_cloned(&graph) {
            return Ok(found);
        }
        let read = self.read_graph(graph)?.map(Arc::new);
        let bytes = read
            .as_ref()
            .map_or(0, |graph| graph.quads.len() * 4 * size_of::<QueryQuadKey>());
        known().insert(graph, read.clone(), bytes);
        Ok(read)
    }

    fn read_graph(&self, graph: QueryTermId) -> Result<Option<SmallGraph>> {
        let rows = match self
            .index
            .get(&self.meta, IndexCounterKey::Graph(graph).bytes())?
        {
            Some(value) => decode_index_count(&value)
                .map(GraphRows::decode)
                .ok_or(StoreError::IndexVerificationFailed("graph-count-malformed"))?,
            None => return Ok(None),
        };
        if rows.ordered {
            return Ok(None);
        }
        let name = self.index.get(&self.query_to_term, graph.to_be_bytes())?;
        let name = name.ok_or(StoreError::IndexVerificationFailed("graph-id-unmapped"))?;
        let name = decode_source_id(&name, "query-to-term mapping")?;
        if rows.is_unfit(self.core.small_graph()) {
            // It outgrew its form while nobody could give it the other one.
            self.core.note_unfit([name]);
        }
        let mut terms = HashMap::new();
        let mut quads = Vec::new();
        for row in self.source.prefix(&self.quads, name.to_be_bytes()) {
            let (key, dots) = row.into_inner()?;
            if dots_empty(&dots) {
                continue;
            }
            let quad = GraphStore::decode_quad_key(&key)?;
            quads.push(QueryQuad {
                graph,
                subject: self.query_id(&mut terms, quad.subject)?,
                predicate: self.query_id(&mut terms, quad.predicate)?,
                object: self.query_id(&mut terms, quad.object)?,
            });
        }
        // Both states show the same commits, or the answer would mix them.
        if quads.len() as u64 != rows.count {
            return Err(StoreError::IndexVerificationFailed("graph-count-mismatch"));
        }
        Ok(Some(SmallGraph {
            quads,
            gspo: OnceLock::new(),
            gpos: OnceLock::new(),
            gosp: OnceLock::new(),
        }))
    }

    fn query_id(
        &self,
        known: &mut HashMap<TermId, QueryTermId>,
        term: TermId,
    ) -> Result<QueryTermId> {
        if let Some(query) = known.get(&term) {
            return Ok(*query);
        }
        let value = self.index.get(&self.term_to_query, term.to_be_bytes())?;
        let value = value.ok_or(StoreError::IndexVerificationFailed("graph-term-unmapped"))?;
        let query = decode_query_id(&value, "term-to-query mapping")?;
        known.insert(term, query);
        Ok(query)
    }
}

impl StoreCore {
    /// Most quads of a graph without graph-first rows.
    #[cfg(not(test))]
    pub(super) fn small_graph(&self) -> u64 {
        SMALL_GRAPH
    }

    #[cfg(test)]
    pub(super) fn small_graph(&self) -> u64 {
        self.small_limit.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Has the worker give `graphs` the form that suits their size.
    pub(super) fn note_unfit(&self, graphs: impl IntoIterator<Item = TermId>) {
        let mut unfit = self.unfit.lock().unwrap_or_else(PoisonError::into_inner);
        let before = unfit.len();
        unfit.extend(graphs);
        if unfit.len() > before {
            self.follower.wake();
        }
    }

    /// Graphs that a rebuild left unfit in the index it makes.
    pub(super) fn rebuilt_guard(&self) -> MutexGuard<'_, BTreeSet<TermId>> {
        self.rebuilt_unfit
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Set the most quads of a graph without graph-first rows. Test-only.
    #[cfg(test)]
    pub(crate) fn set_small_graph(&self, limit: u64) {
        self.small_limit
            .store(limit, std::sync::atomic::Ordering::SeqCst);
    }

    pub(super) fn has_unfit(&self) -> bool {
        !(self.unfit.lock())
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    }
}

impl GraphStore {
    /// The state row of a graph in the index.
    pub(super) fn graph_rows(
        snapshot: &Snapshot,
        spaces: IndexSpaces<'_>,
        graph: QueryTermId,
    ) -> Result<Option<GraphRows>> {
        let value = snapshot.get(spaces.meta, IndexCounterKey::Graph(graph).bytes())?;
        let count = value.as_deref().and_then(decode_index_count);
        Ok(count.map(GraphRows::decode))
    }

    /// Whether the index of a graph gets graph-first rows when it is built anew.
    pub(super) fn builds_ordered(&self, source: &Snapshot, graph: TermId) -> Result<bool> {
        let mut left = self.small_graph();
        for row in source.prefix(&self.quads, graph.to_be_bytes()) {
            if dots_empty(&row.value()?) {
                continue;
            }
            if left == 0 {
                return Ok(true);
            }
            left -= 1;
        }
        Ok(false)
    }

    /// Gives graphs the form that suits their size, each in one commit. The caller owns index
    /// maintenance, and the index covers exactly the commits that `source` shows.
    pub(super) fn fit_graphs(&self, source: &Snapshot) {
        let mut unfit = self.unfit.lock().unwrap_or_else(PoisonError::into_inner);
        let graphs = std::mem::take(&mut *unfit);
        drop(unfit);
        for graph in graphs {
            if let Err(error) = self.fit_graph(source, graph) {
                // Both forms answer alike. Its next change or reader asks for the other one again.
                tracing::warn!(%error, "a graph keeps index rows that do not suit its size");
            }
        }
    }

    fn fit_graph(&self, source: &Snapshot, graph: TermId) -> Result<()> {
        let index = self.snapshot();
        let IndexHeaderRead::Valid(header) = self.snapshot_index_header(&index)? else {
            return Ok(());
        };
        let Some(slot) = IndexSlot::decode(header.active_slot) else {
            return Ok(());
        };
        if !matches!(header.state, StoredIndexState::Ready) {
            return Ok(());
        }
        let spaces = self.query_spaces(slot);
        let Some(id) = index.get(spaces.term_to_query, graph.to_be_bytes())? else {
            return Ok(());
        };
        let id = decode_query_id(&id, "term-to-query mapping")?;
        let Some(rows) = Self::graph_rows(&index, spaces, id)? else {
            return Ok(());
        };
        if !rows.is_unfit(self.small_graph()) {
            return Ok(());
        }
        let mut batch = self.buffered_batch();
        let mut counters = HashMap::<Vec<u8>, u64>::new();
        let mut count = 0;
        let mut terms = HashMap::new();
        let mut query_id = |term: TermId| -> Result<QueryTermId> {
            if let Some(query) = terms.get(&term) {
                return Ok(*query);
            }
            let value = index.get(spaces.term_to_query, term.to_be_bytes())?;
            let value = value.ok_or(StoreError::IndexVerificationFailed("graph-term-unmapped"))?;
            let query = decode_query_id(&value, "term-to-query mapping")?;
            terms.insert(term, query);
            Ok(query)
        };
        for row in source.prefix(&self.quads, graph.to_be_bytes()) {
            let (key, dots) = row.into_inner()?;
            if dots_empty(&dots) {
                continue;
            }
            let quad = Self::decode_quad_key(&key)?;
            let quad = QueryQuad {
                graph: id,
                subject: query_id(quad.subject)?,
                predicate: query_id(quad.predicate)?,
                object: query_id(quad.object)?,
            };
            count += 1;
            for (space, key) in [
                (spaces.gspo, gspo_key(quad)),
                (spaces.gpos, gpos_key(quad)),
                (spaces.gosp, gosp_key(quad)),
            ] {
                match rows.ordered {
                    true => batch.remove(space, key),
                    false => batch.insert(space, key, Vec::<u8>::new()),
                }
            }
            for counter in live_counter_keys(quad) {
                if counter.lies_within() {
                    *counters.entry(counter.bytes()).or_default() += 1;
                }
            }
        }
        if count != rows.count {
            return Err(StoreError::IndexVerificationFailed("graph-count-mismatch"));
        }
        for (key, count) in counters {
            match rows.ordered {
                true => batch.remove(spaces.meta, key),
                false => batch.insert(spaces.meta, key, count.to_be_bytes()),
            }
        }
        let fitted = GraphRows {
            count,
            ordered: !rows.ordered,
        };
        batch.insert(
            spaces.meta,
            IndexCounterKey::Graph(id).bytes(),
            fitted.encode().to_be_bytes(),
        );
        self.commit_fjall_batch(batch)
    }
}
