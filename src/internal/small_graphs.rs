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

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicBool, Ordering};

    use commonstorage::Database;

    use super::super::{QV_GP_TAG, QV_GPO_TAG, RebuildPhase};
    use super::*;
    use crate::commit_tests::{Choices, answers};
    use crate::query::context::{QueryCancellation, ReadContext};
    use crate::rdf_read::{GraphSelector, QuadPattern, StoreReadView};
    use crate::shared_tests::open_node;
    use crate::store::hash_term;
    use crate::{AllowAllAuthorizer, CraqleNode, EncodedTerm, GraphId, MaterializedQuadChange};

    type Triple = [u64; 3];

    /// Few quads, so that graphs cross it often.
    const LIMIT: u64 = 8;

    fn graph(index: u64) -> GraphId {
        GraphId::new(&format!("urn:test:sized:{index}"))
    }

    fn name(kind: &str, index: u64) -> String {
        format!("<urn:test:{kind}:{index}>")
    }

    fn change(graph: &GraphId, triple: Triple, insert: bool) -> MaterializedQuadChange {
        let graph = graph.clone();
        let [subject, predicate, object] = [("s", triple[0]), ("p", triple[1]), ("o", triple[2])]
            .map(|(kind, index)| EncodedTerm(name(kind, index)));
        match insert {
            true => MaterializedQuadChange::Insert {
                graph,
                subject,
                predicate,
                object,
            },
            false => MaterializedQuadChange::Delete {
                graph,
                subject,
                predicate,
                object,
            },
        }
    }

    /// Graph-first rows and counters that the index holds, in both of its places.
    fn graph_rows_stored(store: &GraphStore) -> usize {
        let view = store.read_snapshot();
        let spaces = store.active_query_spaces(&view).unwrap().unwrap();
        let orders = [spaces.gspo, spaces.gpos, spaces.gosp];
        let rows = orders.map(|space| view.snapshot.iter(space).count());
        let counters =
            [QV_GP_TAG, QV_GPO_TAG].map(|tag| view.snapshot.prefix(spaces.meta, [tag]).count());
        rows.iter().chain(&counters).sum()
    }

    /// Every way to ask for the triples of one graph and of all graphs gives the expected ones.
    fn assert_answers(node: &CraqleNode, expected: &[BTreeSet<Triple>]) {
        for (index, triples) in expected.iter().enumerate() {
            let graph = graph(index as u64);
            let ask = |pattern: &str, count: usize| {
                let sparql = format!("SELECT * WHERE {{ GRAPH <{graph}> {{ {pattern} }} }}");
                let found = answers(node, &sparql).len();
                assert_eq!(found, count, "{sparql} with {} quads", triples.len());
                let sparql =
                    format!("SELECT (COUNT(*) AS ?n) WHERE {{ GRAPH <{graph}> {{ {pattern} }} }}");
                let counted = answers(node, &sparql);
                assert!(
                    counted[0].contains(&format!("\\\"{count}\\\"")),
                    "{sparql}: {counted:?}"
                );
            };
            let count = |matches: &dyn Fn(&Triple) -> bool| {
                triples.iter().filter(|triple| matches(triple)).count()
            };
            ask("?s ?p ?o", triples.len());
            for value in 0..3 {
                let [s, p, o] = ["s", "p", "o"].map(|kind| name(kind, value));
                ask(&format!("{s} ?p ?o"), count(&|t| t[0] == value));
                ask(&format!("?s {p} ?o"), count(&|t| t[1] == value));
                ask(&format!("?s ?p {o}"), count(&|t| t[2] == value));
                ask(&format!("?s {p} {o}"), count(&|t| t[1..] == [value, value]));
                ask(
                    &format!("{s} ?p {o}"),
                    count(&|t| [t[0], t[2]] == [value, value]),
                );
                let pairs = triples.iter().filter(|triple| triple[1] == value);
                let joined = pairs.map(|left| count(&|t| t[1] == 0 && t[2] == left[2]));
                ask(&format!("?s {p} ?o . ?t {} ?o", name("p", 0)), joined.sum());
            }
        }
        let everywhere: BTreeSet<_> = expected.iter().flatten().collect();
        let sparql = "SELECT DISTINCT ?s ?p ?o WHERE { GRAPH ?g { ?s ?p ?o } }";
        assert_eq!(answers(node, sparql).len(), everywhere.len());
        let known = (0..expected.len() as u64).map(graph);
        let known: Vec<GraphId> = known
            .filter(|graph| node.contains_graph(graph).unwrap())
            .collect();
        let sparql = format!("SELECT * WHERE {{ ?s {} ?o }}", name("p", 1));
        let run = node.query_in_graphs(&AllowAllAuthorizer, &known, &sparql);
        let crate::QueryResults::Solutions(rows) = run.unwrap() else {
            panic!("expected rows");
        };
        let expected = everywhere.iter().filter(|triple| triple[1] == 1).count();
        assert_eq!(rows.len(), expected, "{sparql} over all graphs");
    }

    fn assert_verified(node: &CraqleNode) {
        node.wait_query_index().unwrap();
        let report = node.verify_query_indexes(true).unwrap();
        assert!(report.valid, "{report:?}");
        let status = node.query_index_status().unwrap();
        assert_eq!(status.state, crate::QueryIndexState::Ready, "{status:?}");
    }

    /// Changes one graph at random and keeps `expected` like it.
    fn change_graph(node: &CraqleNode, expected: &mut [BTreeSet<Triple>], choices: &mut Choices) {
        let index = choices.below(expected.len() as u64);
        let triples = &mut expected[index as usize];
        // Long runs of growing and shrinking cross the limits both ways.
        let grows = choices.below(100) < if index == 0 { 60 } else { 45 };
        let mut changes = Vec::new();
        for _ in 0..=choices.below(6) {
            let triple = [choices.below(5), choices.below(3), choices.below(4)];
            let known = triples.iter().next().copied();
            match (grows, known) {
                (false, Some(known)) => {
                    triples.remove(&known);
                    changes.push(change(&graph(index), known, false));
                }
                _ => {
                    triples.insert(triple);
                    changes.push(change(&graph(index), triple, true));
                }
            }
        }
        node.apply_unchecked(&graph(index), changes).unwrap();
    }

    /// Graphs cross the limit in both directions, with a waiting queue, in passes of any size,
    /// after failed passes and while the index is rebuilt. Every answer is right at every moment.
    #[test]
    fn forms_follow_size() {
        for (seed, pass) in [(5, usize::MAX), (6, 1), (7, 9)] {
            let node = open_node(&Database::memory(), "graphs/").unwrap();
            node.store.set_small_graph(LIMIT);
            node.store.set_pass_changes(pass);
            let mut choices = Choices(seed);
            let mut expected = vec![BTreeSet::new(); 3];
            let mut forms = BTreeSet::new();
            for round in 0..60 {
                node.store.pause_index_worker(choices.below(2) == 0);
                match choices.below(12) {
                    0 => node.store.arm_index_failure(choices.below(3) as usize),
                    1 => {
                        node.store.arm_index_failure(usize::MAX);
                        node.rebuild_query_indexes().unwrap();
                    }
                    _ => {}
                }
                for _ in 0..=choices.below(3) {
                    change_graph(&node, &mut expected, &mut choices);
                }
                node.store.arm_index_failure(usize::MAX);
                if round % 3 == 0 {
                    assert_answers(&node, &expected);
                }
                if round % 6 == 0 {
                    assert_verified(&node);
                    forms.insert(graph_rows_stored(&node.store) > 0);
                }
            }
            node.store.pause_index_worker(false);
            assert_answers(&node, &expected);
            assert_verified(&node);
            assert_eq!(forms.len(), 2, "graphs never crossed the limit");
        }
    }

    /// Readers compare each graph with what they know of it while writers change its form.
    #[test]
    fn readers_see_whole() {
        let node = open_node(&Database::memory(), "graphs/").unwrap();
        node.store.set_small_graph(LIMIT);
        node.store.set_pass_changes(3);
        let sized = graph(0);
        let done = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for _ in 0..2 {
                scope.spawn(|| {
                    while !done.load(Ordering::SeqCst) {
                        // Every commit keeps two triples per subject, in graphs of any size.
                        let sparql = format!(
                            "SELECT ?s WHERE {{ GRAPH <{sized}> {{ ?s {} ?o \
                             FILTER NOT EXISTS {{ ?s {} ?o }} }} }}",
                            name("p", 0),
                            name("p", 1)
                        );
                        let halves = answers(&node, &sparql);
                        assert!(halves.is_empty(), "a commit was seen in part: {halves:?}");
                    }
                });
            }
            let mut size = 0;
            for round in 0..80_u64 {
                let grows = round / 10 % 2 == 0;
                let subject = if grows { size } else { size - 1 };
                let pair = [0, 1].map(|kind| change(&sized, [subject, kind, 1], grows));
                node.apply_unchecked(&sized, pair.into()).unwrap();
                size = if grows { size + 1 } else { size - 1 };
            }
            done.store(true, Ordering::SeqCst);
        });
        assert_verified(&node);
    }

    /// A rebuild chooses the forms by size. A graph that outgrows its form while it runs gets the
    /// other one soon after.
    #[test]
    fn rebuild_chooses_forms() {
        let node = Arc::new(open_node(&Database::memory(), "graphs/").unwrap());
        node.store.set_small_graph(LIMIT);
        let write = |node: &CraqleNode, index: u64, values: std::ops::Range<u64>| {
            let changes = values.map(|value| change(&graph(index), [value, 0, 0], true));
            node.apply_unchecked(&graph(index), changes.collect())
                .unwrap();
            node.wait_query_index().unwrap();
        };
        write(&node, 0, 0..LIMIT);
        write(&node, 1, 0..LIMIT + 1);
        // Three orders, and one predicate with one object.
        let ordered = 3 * (LIMIT as usize + 1) + 2;
        assert_eq!(graph_rows_stored(&node.store), ordered);
        node.rebuild_query_indexes().unwrap();
        assert_eq!(graph_rows_stored(&node.store), ordered);
        {
            let writer = node.clone();
            let _hook = node.store.install_rebuild_hook(Arc::new(move |phase| {
                if matches!(phase, RebuildPhase::BeforeSwitch) {
                    write(&writer, 0, LIMIT..LIMIT + 1);
                }
            }));
            node.rebuild_query_indexes().unwrap();
        }
        let started = std::time::Instant::now();
        while graph_rows_stored(&node.store) != 2 * ordered {
            assert!(started.elapsed().as_secs() < 60, "the graph kept its form");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert_verified(&node);
    }

    /// If the index and the source ever tell different sizes of a graph, a read fails instead of
    /// mixing them. The keys of a small graph are never parted, since no index rows lie there.
    #[test]
    fn small_reads_guarded() {
        let node = open_node(&Database::memory(), "graphs/").unwrap();
        let triples = (0..3).map(|value| change(&graph(0), [value, 0, 0], true));
        node.apply_unchecked(&graph(0), triples.collect()).unwrap();
        node.wait_query_index().unwrap();
        let store = &node.store;
        let id = hash_term(&EncodedTerm::from_named_node(&graph(0).0));
        let keys = || {
            let graph = graph(0);
            let context = ReadContext::for_validation(QueryCancellation::new(), &graph);
            let view = StoreReadView::new(store);
            let scope = GraphSelector::Named(id);
            view.raw_index_keys(&context, scope, QuadPattern::default())
                .unwrap()
                .unwrap()
        };
        let Err(mut whole) = keys().into_scalar_partitions(2) else {
            panic!("the range of a small graph was parted");
        };
        let mut count = 0;
        while let Some(key) = whole.next_key() {
            key.unwrap();
            count += 1;
        }
        assert_eq!(count, 3);

        let view = store.read_snapshot();
        let spaces = store.active_query_spaces(&view).unwrap().unwrap();
        let query = store.snapshot_query_id(&view, id).unwrap().unwrap();
        let mut batch = store.buffered_batch();
        let wrong = GraphRows {
            count: 4,
            ordered: false,
        };
        batch.insert(
            spaces.meta,
            IndexCounterKey::Graph(query).bytes(),
            wrong.encode().to_be_bytes(),
        );
        batch.commit().unwrap();
        let failed = keys().next_key().unwrap();
        assert!(matches!(
            failed,
            Err(StoreError::IndexVerificationFailed("graph-count-mismatch"))
        ));
    }
}
