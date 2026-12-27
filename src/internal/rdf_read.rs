//! Reads visible RDF patterns through snapshot cursors.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::cell::OnceCell;
use std::collections::HashSet;
use std::rc::Rc;
use std::sync::Arc;

use crate::core::{EncodedTerm, GraphId};
use crate::query::context::{GraphVisibility, QueryReadMode, ReadAccessPath, ReadContext};
use crate::query::cursor::{
    DenseCursor, DenseInput, DenseResolver, IndexScan, QueryCursor, RawIndexPattern, RawQuadCursor,
};
use crate::store::{
    EncodedQuad, GraphStore, IndexCursorOrder, QueryIndexAdmission, QvRead, QvStat, Result,
    StoreError, StoreReadSnapshot, TermId,
};

/// Largest exact scope mapped to dense graph IDs for key filtering.
const EXACT_FILTER_GRAPHS: usize = 1_024;
/// Bounds the live graph-prefixed ranges of a small default union.
pub(crate) const GRAPH_RANGE_LIMIT: usize = 32;
/// Expected graph visits from which graph records are read by range instead of point reads.
const PREFETCH_GRAPHS: u64 = 256;

/// A quad pattern represented entirely by internally interned term ids.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct QuadPattern {
    pub(crate) graph: Option<TermId>,
    pub(crate) subject: Option<TermId>,
    pub(crate) predicate: Option<TermId>,
    pub(crate) object: Option<TermId>,
}

pub(crate) struct DenseScan {
    pub(crate) selector: GraphSelector,
    pub(crate) shape: QuadPattern,
    pub(crate) pattern: RawIndexPattern,
    pub(crate) source_hints: [Option<(crate::store::QueryTermId, TermId)>; 4],
    pub(crate) scope: u64,
    pub(crate) resolver: Option<DenseResolver>,
    pub(crate) cache_entries: usize,
    pub(crate) cache_bytes: usize,
    pub(crate) graphs: Option<Rc<HashSet<crate::store::QueryTermId>>>,
}

pub(crate) struct VisibilityTerms {
    pub(crate) graph: TermId,
    pub(crate) subject: TermId,
    pub(crate) object: TermId,
}

pub(crate) struct VisibilityInput<'store, 'context, 'visibility> {
    pub(crate) store: &'store GraphStore,
    pub(crate) snapshot: &'store StoreReadSnapshot,
    pub(crate) context: &'context ReadContext<'visibility>,
    pub(crate) terms: VisibilityTerms,
}

pub(crate) struct GraphVisibilityInput<'store, 'context, 'visibility> {
    pub(crate) store: &'store GraphStore,
    pub(crate) snapshot: &'store StoreReadSnapshot,
    pub(crate) context: &'context ReadContext<'visibility>,
    pub(crate) graph: TermId,
}

impl QuadPattern {
    pub(crate) fn matches(self, quad: EncodedQuad) -> bool {
        self.graph.is_none_or(|term| term == quad.graph)
            && self.subject.is_none_or(|term| term == quad.subject)
            && self.predicate.is_none_or(|term| term == quad.predicate)
            && self.object.is_none_or(|term| term == quad.object)
    }
}

/// The graph component of an RDF read.
#[derive(Clone, Copy, Debug)]
pub(crate) enum GraphSelector {
    Named(TermId),
    /// Visits visible named-graph copies. It intentionally preserves every
    /// source graph id in the returned [`EncodedQuad`].
    Union,
    /// Visits the distinct default union. This is intentionally separate from
    /// [`GraphSelector::Union`]: an unbound named graph must preserve copies.
    DefaultUnion,
}

impl GraphSelector {
    pub(crate) fn apply(self, mut pattern: QuadPattern) -> Option<QuadPattern> {
        if let Self::Named(graph) = self {
            if pattern.graph.is_some_and(|expected| expected != graph) {
                return None;
            }
            pattern.graph = Some(graph);
        }
        Some(pattern)
    }
}

/// The shared behavior surface for durable RDF reads.
pub(crate) trait RdfReadView {
    #[cfg(feature = "shacl-core")]
    fn contains_graph(&self, graph: &GraphId) -> Result<bool>;

    fn scan<'store, 'context, 'visibility>(
        &'store self,
        context: &'context ReadContext<'visibility>,
        selector: GraphSelector,
        pattern: QuadPattern,
    ) -> Result<QueryCursor<'store, 'context, 'visibility>>;

    fn exists(
        &self,
        context: &ReadContext<'_>,
        selector: GraphSelector,
        pattern: QuadPattern,
    ) -> Result<bool>;

    fn count_up_to(
        &self,
        context: &ReadContext<'_>,
        selector: GraphSelector,
        pattern: QuadPattern,
        cap: u64,
    ) -> Result<u64>;

    fn forward_predicate<'store, 'context, 'visibility>(
        &'store self,
        context: &'context ReadContext<'visibility>,
        selector: GraphSelector,
        subject: TermId,
        predicate: TermId,
    ) -> Result<QueryCursor<'store, 'context, 'visibility>>;

    fn inverse_predicate<'store, 'context, 'visibility>(
        &'store self,
        context: &'context ReadContext<'visibility>,
        selector: GraphSelector,
        predicate: TermId,
        object: TermId,
    ) -> Result<QueryCursor<'store, 'context, 'visibility>>;

    fn lookup_term(&self, context: &ReadContext<'_>, term: &EncodedTerm) -> Result<Option<TermId>>;

    fn decode_term(&self, context: &ReadContext<'_>, term: TermId) -> Result<EncodedTerm>;

    fn decode_term_arc(&self, context: &ReadContext<'_>, term: TermId) -> Result<Arc<EncodedTerm>> {
        Ok(Arc::new(self.decode_term(context, term)?))
    }

    fn graph_is_visible(&self, context: &ReadContext<'_>, graph: TermId) -> Result<bool>;

    fn quad_is_visible(&self, context: &ReadContext<'_>, quad: EncodedQuad) -> Result<bool>;
}

/// Durable-source implementation of [`RdfReadView`].
#[derive(Clone)]
pub(crate) struct StoreReadView<'store> {
    store: &'store GraphStore,
    snapshot: StoreReadSnapshot,
    read_mode: QueryReadMode,
    qv_admission: Rc<OnceCell<QueryIndexAdmission>>,
}

impl<'store> StoreReadView<'store> {
    pub(crate) fn new(store: &'store GraphStore) -> Self {
        Self {
            store,
            snapshot: store.read_snapshot(),
            read_mode: QueryReadMode::Auto,
            qv_admission: Rc::new(OnceCell::new()),
        }
    }

    #[cfg(test)]
    pub(crate) fn with_read_mode(store: &'store GraphStore, read_mode: QueryReadMode) -> Self {
        Self {
            store,
            snapshot: store.read_snapshot(),
            read_mode,
            qv_admission: Rc::new(OnceCell::new()),
        }
    }

    /// The newest state for reads of one graph, whose index rows count unless they are behind.
    pub(crate) fn of_graph(store: &'store GraphStore, graph: TermId) -> Self {
        Self {
            snapshot: store.graph_view(graph),
            ..Self::new(store)
        }
    }

    /// A view for validation. It waits for the index like a query, but needs it only for speed.
    #[cfg(feature = "shacl-core")]
    pub(crate) fn settled(store: &'store GraphStore) -> Result<Self> {
        Self::for_query(store, QueryReadMode::Auto, || Ok(()))
    }

    /// The view of one query, which waits for the index unless it reads the source only.
    pub(crate) fn for_query<E: From<StoreError>>(
        store: &'store GraphStore,
        read_mode: QueryReadMode,
        check: impl Fn() -> std::result::Result<(), E>,
    ) -> std::result::Result<Self, E> {
        let snapshot = match read_mode {
            QueryReadMode::ForceSource => store.read_snapshot(),
            QueryReadMode::Auto | QueryReadMode::ForceQv => store.query_snapshot(check)?,
        };
        Ok(Self {
            store,
            snapshot,
            read_mode,
            qv_admission: Rc::new(OnceCell::new()),
        })
    }

    pub(crate) fn store(&self) -> &'store GraphStore {
        self.store
    }

    pub(crate) fn snapshot(&self) -> &StoreReadSnapshot {
        &self.snapshot
    }

    fn auto_access_path(selector: GraphSelector, pattern: QuadPattern) -> ReadAccessPath {
        match selector {
            GraphSelector::Named(_) if pattern.subject.is_some() => ReadAccessPath::QvGspo,
            GraphSelector::Named(_) if pattern.predicate.is_some() => ReadAccessPath::QvGpos,
            GraphSelector::Named(_) if pattern.object.is_some() => ReadAccessPath::QvGosp,
            GraphSelector::Named(_) => ReadAccessPath::QvGspo,
            GraphSelector::Union | GraphSelector::DefaultUnion if pattern.subject.is_some() => {
                ReadAccessPath::QvSpog
            }
            GraphSelector::Union | GraphSelector::DefaultUnion if pattern.predicate.is_some() => {
                ReadAccessPath::QvPosg
            }
            GraphSelector::Union | GraphSelector::DefaultUnion if pattern.object.is_some() => {
                ReadAccessPath::QvOspg
            }
            GraphSelector::Union | GraphSelector::DefaultUnion => ReadAccessPath::QvSpog,
        }
    }

    fn force_qv_path(selector: GraphSelector, pattern: QuadPattern) -> ReadAccessPath {
        match selector {
            GraphSelector::Named(_) if pattern.subject.is_some() => ReadAccessPath::QvGspo,
            GraphSelector::Named(_) if pattern.predicate.is_some() => ReadAccessPath::QvGpos,
            GraphSelector::Named(_) if pattern.object.is_some() => ReadAccessPath::QvGosp,
            GraphSelector::Named(_) => ReadAccessPath::QvGspo,
            GraphSelector::Union | GraphSelector::DefaultUnion if pattern.subject.is_some() => {
                ReadAccessPath::QvSpog
            }
            GraphSelector::Union | GraphSelector::DefaultUnion if pattern.predicate.is_some() => {
                ReadAccessPath::QvPosg
            }
            GraphSelector::Union | GraphSelector::DefaultUnion if pattern.object.is_some() => {
                ReadAccessPath::QvOspg
            }
            GraphSelector::Union | GraphSelector::DefaultUnion => ReadAccessPath::QvSpog,
        }
    }

    fn qv_admission(&self, context: &ReadContext<'_>) -> Result<QueryIndexAdmission> {
        if let Some(admission) = self.qv_admission.get().copied() {
            context.observe_qv_admission(
                admission.trusted,
                admission.query_id_generation,
                admission.fallback_reason,
            );
            return Ok(admission);
        }
        let admission = self.snapshot.query_index_admission(self.store)?;
        context.record_qv_admission(
            admission.trusted,
            admission.query_id_generation,
            admission.fallback_reason,
            admission.header_reads,
            admission.counter_reads,
        );
        let _ = self.qv_admission.set(admission);
        Ok(admission)
    }

    pub(crate) fn query_ids_trusted(&self, context: &ReadContext<'_>) -> Result<bool> {
        Ok(self.qv_admission(context)?.trusted)
    }

    pub(crate) fn query_term_id(
        &self,
        context: &ReadContext<'_>,
        term: TermId,
    ) -> Result<Option<crate::store::QueryTermId>> {
        context.check_cancelled()?;
        let (term, bytes) = self.snapshot.query_term_id(self.store, term)?;
        if let Some(bytes) = bytes {
            context.costs().forward_mapping(bytes);
        }
        Ok(term)
    }

    pub(crate) fn decode_result_term(
        &self,
        context: &ReadContext<'_>,
        term: TermId,
    ) -> Result<EncodedTerm> {
        let decoded = decode_term(self.store, context, term)?;
        context.increment_result_decodes();
        Ok(decoded)
    }

    pub(crate) fn raw_index_keys(
        &self,
        context: &ReadContext<'_>,
        selector: GraphSelector,
        pattern: QuadPattern,
    ) -> Result<Option<crate::query::cursor::RawIndexCursor>> {
        context.check_cancelled()?;
        let Some(pattern) = selector.apply(pattern) else {
            return Ok(None);
        };
        if let GraphSelector::Named(graph) = selector
            && !self.graph_is_visible(context, graph)?
        {
            return Ok(None);
        }
        if matches!(self.read_mode, QueryReadMode::ForceSource) {
            return Ok(None);
        }
        let path = match self.read_mode {
            QueryReadMode::Auto => Self::auto_access_path(selector, pattern),
            QueryReadMode::ForceQv => Self::force_qv_path(selector, pattern),
            QueryReadMode::ForceSource => unreachable!("handled above"),
        };
        let admission = self.qv_admission(context)?;
        if !admission.trusted {
            if matches!(self.read_mode, QueryReadMode::ForceQv)
                || matches!(selector, GraphSelector::DefaultUnion)
            {
                return Err(StoreError::QueryIndexUnavailable(
                    admission
                        .fallback_reason
                        .unwrap_or("query-index-v2-not-trusted"),
                ));
            }
            return Ok(None);
        }
        context.record_access_path(path);
        context.increment_index_seeks();
        let costs = context.costs();
        self.snapshot.index_key_cursor(
            self.store,
            &IndexScan {
                order: Self::qv_order(path),
                pattern,
                query_id_limit: admission.query_id_limit,
                costs: &costs,
            },
        )
    }

    pub(crate) fn dense_keys<'context, 'visibility>(
        &'context self,
        context: &'context ReadContext<'visibility>,
        scan: DenseScan,
    ) -> Result<Option<DenseCursor<'context, 'context, 'visibility>>> {
        context.check_cancelled()?;
        if context.validation_graph().is_some() {
            return Ok(None);
        }
        let Some(shape) = scan.selector.apply(scan.shape) else {
            return Ok(None);
        };
        if let GraphSelector::Named(graph) = scan.selector
            && !self.graph_is_visible(context, graph)?
        {
            return Ok(None);
        }
        if matches!(self.read_mode, QueryReadMode::ForceSource) {
            return Ok(None);
        }
        let path = match self.read_mode {
            QueryReadMode::Auto => Self::auto_access_path(scan.selector, shape),
            QueryReadMode::ForceQv => Self::force_qv_path(scan.selector, shape),
            QueryReadMode::ForceSource => unreachable!("handled above"),
        };
        let admission = self.qv_admission(context)?;
        if !admission.trusted {
            if matches!(self.read_mode, QueryReadMode::ForceQv)
                || matches!(scan.selector, GraphSelector::DefaultUnion)
            {
                return Err(StoreError::QueryIndexUnavailable(
                    admission
                        .fallback_reason
                        .unwrap_or("query-index-v2-not-trusted"),
                ));
            }
            return Ok(None);
        }
        let generation =
            admission
                .query_id_generation
                .ok_or(StoreError::IndexVerificationFailed(
                    "query-generation-missing",
                ))?;
        let graphs = match scan.graphs {
            Some(graphs) => Some(graphs),
            None => self.exact_dense_graphs(context)?,
        };
        let merge_graphs = matches!(scan.selector, GraphSelector::DefaultUnion)
            && graphs
                .as_ref()
                .is_some_and(|graphs| graphs.len() <= GRAPH_RANGE_LIMIT);
        let path = if merge_graphs {
            match path {
                ReadAccessPath::QvSpog => ReadAccessPath::QvGspo,
                ReadAccessPath::QvPosg => ReadAccessPath::QvGpos,
                ReadAccessPath::QvOspg => ReadAccessPath::QvGosp,
                _ => path,
            }
        } else {
            path
        };
        context.record_access_path(path);
        let seeks = if merge_graphs {
            graphs.as_ref().map_or(0, |graphs| graphs.len())
        } else {
            1
        };
        for _ in 0..seeks {
            context.increment_index_seeks();
        }
        let costs = context.costs();
        let Some(raw) = self.snapshot.index_key_cursor(
            self.store,
            &IndexScan {
                order: Self::qv_order(path),
                pattern: QuadPattern::default(),
                query_id_limit: admission.query_id_limit,
                costs: &costs,
            },
        )?
        else {
            return Ok(None);
        };
        let raw = match graphs.as_ref() {
            Some(graphs) if merge_graphs => raw.merge_graphs(scan.pattern, graphs),
            _ => raw.narrow(scan.pattern),
        };
        Ok(Some(DenseCursor::new(DenseInput {
            store: self.store,
            snapshot: &self.snapshot,
            context,
            raw: raw.track_costs(costs),
            generation,
            scope: scan.scope,
            default_union: matches!(scan.selector, GraphSelector::DefaultUnion),
            source_hints: scan.source_hints,
            resolver: scan.resolver,
            cache_entries: scan.cache_entries,
            cache_bytes: scan.cache_bytes,
            graphs,
        })))
    }

    /// An exact scope's graphs as dense IDs, so cursors skip other graphs before visibility.
    fn exact_dense_graphs(
        &self,
        context: &ReadContext<'_>,
    ) -> Result<Option<Rc<HashSet<crate::store::QueryTermId>>>> {
        if let Some(graphs) = context.dense_graphs() {
            return Ok(graphs);
        }
        let dense = match context.exact_graphs() {
            // Larger scopes cost more mapping reads than the skipped graphs usually save.
            Some(graphs) if graphs.len() <= EXACT_FILTER_GRAPHS => {
                let mut dense = HashSet::with_capacity(graphs.len());
                for graph in graphs {
                    if let Some(graph) = self.query_term_id(context, *graph)? {
                        dense.insert(graph);
                    }
                }
                Some(Rc::new(dense))
            }
            _ => None,
        };
        context.remember_dense_graphs(dense.clone());
        Ok(dense)
    }

    /// Reads graph records by range when a read expects to visit at least about a third of
    /// all graphs; point reads are cheaper for fewer. Returns whether records were read.
    pub(crate) fn prepare_graph_visits(&self, expected: u64) -> Result<bool> {
        if !(PREFETCH_GRAPHS..u64::MAX / 4).contains(&expected) {
            return Ok(false);
        }
        let limit = usize::try_from(expected.saturating_mul(3)).unwrap_or(usize::MAX);
        self.snapshot.prefetch_graph_records(self.store, limit)
    }

    pub(crate) fn orphaned_ids(
        &self,
        context: &ReadContext<'_>,
        graph: TermId,
    ) -> Result<Rc<HashSet<TermId>>> {
        orphaned_for_graph(self.store, &self.snapshot, context, graph)
    }

    /// Durable rows of a named-graph pattern. A lookup by predicate or object with an open
    /// subject uses the trusted query index; the source order would scan the whole graph.
    pub(crate) fn durable_cursor(
        &self,
        context: &ReadContext<'_>,
        pattern: QuadPattern,
    ) -> Result<RawQuadCursor> {
        let indexed = pattern.subject.is_none()
            && (pattern.predicate.is_some() || pattern.object.is_some())
            && matches!(self.read_mode, QueryReadMode::Auto);
        let Some(graph) = pattern.graph.filter(|_| indexed) else {
            return Ok(self.snapshot.raw_quad_cursor(self.store, pattern));
        };
        if !self.qv_admission(context)?.trusted {
            return Ok(self.snapshot.raw_quad_cursor(self.store, pattern));
        }
        let path = Self::auto_access_path(GraphSelector::Named(graph), pattern);
        let costs = context.costs();
        Ok(self
            .snapshot
            .query_index_cursor(
                self.store,
                &IndexScan {
                    order: Self::qv_order(path),
                    pattern,
                    query_id_limit: None,
                    costs: &costs,
                },
            )?
            .track_costs(costs))
    }

    fn qv_order(path: ReadAccessPath) -> IndexCursorOrder {
        match path {
            ReadAccessPath::QvGspo => IndexCursorOrder::Gspo,
            ReadAccessPath::QvGpos => IndexCursorOrder::Gpos,
            ReadAccessPath::QvSpog => IndexCursorOrder::Spog,
            ReadAccessPath::QvPosg => IndexCursorOrder::Posg,
            ReadAccessPath::QvOspg => IndexCursorOrder::Ospg,
            ReadAccessPath::QvGosp => IndexCursorOrder::Gosp,
            ReadAccessPath::SourceGspo | ReadAccessPath::Empty => {
                unreachable!("only qv access paths have qv orders")
            }
        }
    }

    pub(crate) fn contains_graph_id(&self, graph: TermId) -> Result<bool> {
        self.snapshot.contains_graph_id(self.store, graph)
    }

    pub(crate) fn contains_graph(&self, graph: &GraphId) -> Result<bool> {
        let Some(graph) = self
            .snapshot
            .lookup_term(self.store, &EncodedTerm::from_named_node(&graph.0))?
        else {
            return Ok(false);
        };
        self.contains_graph_id(graph)
    }

    pub(crate) fn graph_term_iter(&self) -> impl Iterator<Item = Result<TermId>> + '_ {
        self.snapshot.graph_term_iter(self.store)
    }

    pub(crate) fn planner_stat(
        &self,
        context: &ReadContext<'_>,
        stat: crate::store::PlannerStat,
    ) -> usize {
        self.store.planner_stat(stat, &context.costs().as_planner())
    }

    pub(crate) fn qv_g_count(
        &self,
        context: &ReadContext<'_>,
        graph: TermId,
    ) -> Result<Option<u64>> {
        if !self.qv_ready(context)? {
            return Ok(None);
        }
        context.record_qv_meta();
        let costs = context.costs();
        self.snapshot.qv_stat(
            self.store,
            &QvRead {
                stat: QvStat::Graph(graph),
                costs: &costs,
            },
        )
    }

    pub(crate) fn qv_total_count(&self, context: &ReadContext<'_>) -> Result<Option<u64>> {
        if !self.qv_ready(context)? {
            return Ok(None);
        }
        context.record_qv_meta();
        let costs = context.costs();
        self.snapshot.qv_stat(
            self.store,
            &QvRead {
                stat: QvStat::Total,
                costs: &costs,
            },
        )
    }

    pub(crate) fn qv_union_unique(&self, context: &ReadContext<'_>) -> Result<Option<bool>> {
        if !self.qv_ready(context)? {
            return Ok(None);
        }
        context.record_qv_meta();
        let costs = context.costs();
        let value = self.snapshot.qv_stat(
            self.store,
            &QvRead {
                stat: QvStat::UnionUnique,
                costs: &costs,
            },
        )?;
        Ok(value.and_then(|value| match value {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        }))
    }

    pub(crate) fn qv_p_count(
        &self,
        context: &ReadContext<'_>,
        predicate: TermId,
    ) -> Result<Option<u64>> {
        if !self.qv_ready(context)? {
            return Ok(None);
        }
        context.record_qv_meta();
        let costs = context.costs();
        self.snapshot.qv_stat(
            self.store,
            &QvRead {
                stat: QvStat::Predicate(predicate),
                costs: &costs,
            },
        )
    }

    pub(crate) fn qv_po_count(
        &self,
        context: &ReadContext<'_>,
        predicate: TermId,
        object: TermId,
    ) -> Result<Option<u64>> {
        if !self.qv_ready(context)? {
            return Ok(None);
        }
        context.record_qv_meta();
        let costs = context.costs();
        self.snapshot.qv_stat(
            self.store,
            &QvRead {
                stat: QvStat::PredicateObject(predicate, object),
                costs: &costs,
            },
        )
    }

    pub(crate) fn qv_gp_count(
        &self,
        context: &ReadContext<'_>,
        graph: TermId,
        predicate: TermId,
    ) -> Result<Option<u64>> {
        if !self.qv_ready(context)? {
            return Ok(None);
        }
        context.record_qv_meta();
        let costs = context.costs();
        self.snapshot.qv_stat(
            self.store,
            &QvRead {
                stat: QvStat::GraphPredicate(graph, predicate),
                costs: &costs,
            },
        )
    }

    pub(crate) fn qv_gpo_count(
        &self,
        context: &ReadContext<'_>,
        graph: TermId,
        predicate: TermId,
        object: TermId,
    ) -> Result<Option<u64>> {
        if !self.qv_ready(context)? {
            return Ok(None);
        }
        context.record_qv_meta();
        let costs = context.costs();
        self.snapshot.qv_stat(
            self.store,
            &QvRead {
                stat: QvStat::GraphPredicateObject(graph, predicate, object),
                costs: &costs,
            },
        )
    }

    fn qv_ready(&self, context: &ReadContext<'_>) -> Result<bool> {
        Ok(self.qv_admission(context)?.trusted)
    }
}

impl RdfReadView for StoreReadView<'_> {
    #[cfg(feature = "shacl-core")]
    fn contains_graph(&self, graph: &GraphId) -> Result<bool> {
        StoreReadView::contains_graph(self, graph)
    }

    fn scan<'store, 'context, 'visibility>(
        &'store self,
        context: &'context ReadContext<'visibility>,
        selector: GraphSelector,
        pattern: QuadPattern,
    ) -> Result<QueryCursor<'store, 'context, 'visibility>> {
        context.check_cancelled()?;
        let Some(pattern) = selector.apply(pattern) else {
            context.record_access_path(ReadAccessPath::Empty);
            return Ok(QueryCursor::empty(
                self.store,
                &self.snapshot,
                context,
                pattern,
            ));
        };
        if let GraphSelector::Named(graph) = selector
            && !self.graph_is_visible(context, graph)?
        {
            context.record_access_path(ReadAccessPath::Empty);
            return Ok(QueryCursor::empty(
                self.store,
                &self.snapshot,
                context,
                pattern,
            ));
        }
        if let (GraphSelector::Named(graph), Some(subject), Some(predicate), Some(object)) =
            (selector, pattern.subject, pattern.predicate, pattern.object)
        {
            let quad = EncodedQuad {
                graph,
                subject,
                predicate,
                object,
            };
            context.record_access_path(ReadAccessPath::SourceGspo);
            context.increment_index_seeks();
            let candidate = self.snapshot.raw_quad_point(self.store, quad)?;
            return Ok(QueryCursor::new(
                self.store,
                &self.snapshot,
                context,
                crate::query::cursor::RawQuadCursor::single(candidate),
                pattern,
            ));
        }

        let requested = match self.read_mode {
            QueryReadMode::Auto => Self::auto_access_path(selector, pattern),
            QueryReadMode::ForceSource => ReadAccessPath::SourceGspo,
            QueryReadMode::ForceQv => Self::force_qv_path(selector, pattern),
        };
        if matches!(requested, ReadAccessPath::SourceGspo) {
            if matches!(selector, GraphSelector::DefaultUnion) {
                return Err(StoreError::QueryIndexUnavailable(
                    "default-union-source-dedup-is-not-bounded",
                ));
            }
            context.record_access_path(ReadAccessPath::SourceGspo);
            context.increment_index_seeks();
            return Ok(QueryCursor::new(
                self.store,
                &self.snapshot,
                context,
                self.snapshot.source_quad_cursor(self.store, pattern),
                pattern,
            ));
        }

        let admission = self.qv_admission(context)?;
        if !admission.trusted {
            if matches!(self.read_mode, QueryReadMode::ForceQv)
                || matches!(selector, GraphSelector::DefaultUnion)
            {
                return Err(StoreError::QueryIndexUnavailable(
                    admission
                        .fallback_reason
                        .unwrap_or("query-index-v2-not-trusted"),
                ));
            }
            context.record_access_path(ReadAccessPath::SourceGspo);
            context.increment_index_seeks();
            return Ok(QueryCursor::new(
                self.store,
                &self.snapshot,
                context,
                self.snapshot.source_quad_cursor(self.store, pattern),
                pattern,
            ));
        }

        context.record_access_path(requested);
        context.increment_index_seeks();
        let costs = context.costs();
        let raw = self
            .snapshot
            .query_index_cursor(
                self.store,
                &IndexScan {
                    order: Self::qv_order(requested),
                    pattern,
                    query_id_limit: None,
                    costs: &costs,
                },
            )?
            .track_costs(costs);
        if matches!(selector, GraphSelector::DefaultUnion) {
            Ok(QueryCursor::default_union(
                self.store,
                &self.snapshot,
                context,
                raw,
                pattern,
            ))
        } else {
            Ok(QueryCursor::new(
                self.store,
                &self.snapshot,
                context,
                raw,
                pattern,
            ))
        }
    }

    fn exists(
        &self,
        context: &ReadContext<'_>,
        selector: GraphSelector,
        pattern: QuadPattern,
    ) -> Result<bool> {
        context.check_cancelled()?;
        let Some(pattern) = selector.apply(pattern) else {
            return Ok(false);
        };
        if let GraphSelector::Named(graph) = selector
            && !self.graph_is_visible(context, graph)?
        {
            return Ok(false);
        }
        if let (GraphSelector::Named(graph), Some(subject), Some(predicate), Some(object)) =
            (selector, pattern.subject, pattern.predicate, pattern.object)
        {
            let quad = EncodedQuad {
                graph,
                subject,
                predicate,
                object,
            };
            context.record_access_path(ReadAccessPath::SourceGspo);
            context.increment_index_seeks();
            let Some(candidate) = self.snapshot.raw_quad_point(self.store, quad)? else {
                return Ok(false);
            };
            context.increment_candidate_quads();
            context.record_source_read(candidate.bytes_read);
            if !candidate.live || !pattern.matches(candidate.quad) {
                return Ok(false);
            }
            if quad_is_visible(self.store, &self.snapshot, context, candidate.quad)? {
                context.increment_matching_quads();
                return Ok(true);
            }
            return Ok(false);
        }

        let mut cursor = self.scan(context, selector, pattern)?;
        match cursor.next() {
            Some(Ok(_)) => Ok(true),
            Some(Err(error)) => Err(error),
            None => Ok(false),
        }
    }

    fn count_up_to(
        &self,
        context: &ReadContext<'_>,
        selector: GraphSelector,
        pattern: QuadPattern,
        cap: u64,
    ) -> Result<u64> {
        if cap == 0 {
            return Ok(0);
        }
        let mut cursor = self.scan(context, selector, pattern)?;
        let mut count = 0;
        while count < cap {
            match cursor.next() {
                Some(Ok(_)) => count += 1,
                Some(Err(error)) => return Err(error),
                None => break,
            }
        }
        Ok(count)
    }

    fn forward_predicate<'store, 'context, 'visibility>(
        &'store self,
        context: &'context ReadContext<'visibility>,
        selector: GraphSelector,
        subject: TermId,
        predicate: TermId,
    ) -> Result<QueryCursor<'store, 'context, 'visibility>> {
        self.scan(
            context,
            selector,
            QuadPattern {
                subject: Some(subject),
                predicate: Some(predicate),
                ..QuadPattern::default()
            },
        )
    }

    fn inverse_predicate<'store, 'context, 'visibility>(
        &'store self,
        context: &'context ReadContext<'visibility>,
        selector: GraphSelector,
        predicate: TermId,
        object: TermId,
    ) -> Result<QueryCursor<'store, 'context, 'visibility>> {
        self.scan(
            context,
            selector,
            QuadPattern {
                predicate: Some(predicate),
                object: Some(object),
                ..QuadPattern::default()
            },
        )
    }

    fn lookup_term(&self, context: &ReadContext<'_>, term: &EncodedTerm) -> Result<Option<TermId>> {
        context.check_cancelled()?;
        self.snapshot.lookup_term(self.store, term)
    }

    fn decode_term(&self, context: &ReadContext<'_>, term: TermId) -> Result<EncodedTerm> {
        context.check_cancelled()?;
        decode_term(self.store, context, term)
    }

    fn decode_term_arc(&self, context: &ReadContext<'_>, term: TermId) -> Result<Arc<EncodedTerm>> {
        context.check_cancelled()?;
        let decoded = self.store.decode_term_arc(term)?;
        context.increment_terms_decoded();
        Ok(decoded)
    }

    fn graph_is_visible(&self, context: &ReadContext<'_>, graph: TermId) -> Result<bool> {
        context.check_cancelled()?;
        let visible = graph_is_visible(self.store, &self.snapshot, context, graph)?;
        context.check_cancelled()?;
        Ok(visible)
    }

    fn quad_is_visible(&self, context: &ReadContext<'_>, quad: EncodedQuad) -> Result<bool> {
        context.check_cancelled()?;
        quad_is_visible(self.store, &self.snapshot, context, quad)
    }
}

pub(crate) fn decode_term(
    store: &GraphStore,
    context: &ReadContext<'_>,
    term: TermId,
) -> Result<EncodedTerm> {
    let decoded = store.decode_term(term)?;
    context.increment_terms_decoded();
    Ok(decoded)
}

pub(crate) fn graph_is_visible(
    store: &GraphStore,
    snapshot: &StoreReadSnapshot,
    context: &ReadContext<'_>,
    graph: TermId,
) -> Result<bool> {
    if let Some(visible) = context.graph_visibility(graph) {
        return Ok(visible);
    }

    context.increment_graphs_considered();
    let visible = if let Some(validation_graph) = context.validation_graph() {
        graph == validation_graph
    } else if !snapshot.contains_graph_id(store, graph)? {
        false
    } else {
        match &context.visibility {
            GraphVisibility::All => true,
            GraphVisibility::Exact(graphs) => graphs.contains(&graph),
            GraphVisibility::Predicate(visible) => {
                let term = decode_term(store, context, graph)?;
                term.to_named_node().is_some_and(|named| {
                    let named = GraphId(named);
                    snapshot.remember_graph_name(&named, graph);
                    visible(&named)
                })
            }
        }
    };
    context.remember_graph_visibility(graph, visible);
    Ok(visible)
}

fn orphaned_for_graph(
    store: &GraphStore,
    snapshot: &StoreReadSnapshot,
    context: &ReadContext<'_>,
    graph: TermId,
) -> Result<Rc<HashSet<TermId>>> {
    if let Some(orphaned) = context.orphaned(graph) {
        return Ok(orphaned);
    }

    let orphaned = Rc::new(snapshot.orphaned_entity_ids(store, context, graph)?);
    context.remember_orphaned(graph, orphaned.clone());
    Ok(orphaned)
}

pub(crate) fn quad_is_visible(
    store: &GraphStore,
    snapshot: &StoreReadSnapshot,
    context: &ReadContext<'_>,
    quad: EncodedQuad,
) -> Result<bool> {
    terms_are_visible(VisibilityInput {
        store,
        snapshot,
        context,
        terms: VisibilityTerms {
            graph: quad.graph,
            subject: quad.subject,
            object: quad.object,
        },
    })
}

pub(crate) fn terms_are_visible(input: VisibilityInput<'_, '_, '_>) -> Result<bool> {
    let visible = graph_is_visible(
        input.store,
        input.snapshot,
        input.context,
        input.terms.graph,
    )?;
    input.context.check_cancelled()?;
    if !visible {
        return Ok(false);
    }
    if input.context.validation_graph().is_some() {
        return Ok(true);
    }
    let orphaned = orphaned_for_graph(
        input.store,
        input.snapshot,
        input.context,
        input.terms.graph,
    )?;
    input.context.increment_orphan_checks();
    Ok(!orphaned.contains(&input.terms.subject) && !orphaned.contains(&input.terms.object))
}

pub(crate) fn graph_orphans(
    input: GraphVisibilityInput<'_, '_, '_>,
) -> Result<Option<Rc<HashSet<TermId>>>> {
    if input.context.validation_graph().is_some() {
        return Ok(None);
    }
    let visible = graph_is_visible(input.store, input.snapshot, input.context, input.graph)?;
    input.context.check_cancelled()?;
    if !visible {
        return Ok(None);
    }
    orphaned_for_graph(input.store, input.snapshot, input.context, input.graph).map(Some)
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::collections::HashMap;
    use std::sync::mpsc;
    use std::time::Duration;

    use crate::core::{ActorId, Dot, GraphDiagnostics};
    use crate::query::context::{QueryCancellation, QueryReadMode, ReadAccessPath, ReadContext};
    use crate::store::{ClockUpdate, CounterKey, QuadAdd, QuadRemove, StoreError, hash_term};

    use super::*;

    fn named(iri: &str) -> EncodedTerm {
        EncodedTerm::from_named_node(&oxrdf::NamedNode::new_unchecked(iri))
    }

    fn setup_store() -> (tempfile::TempDir, GraphStore) {
        let directory = tempfile::tempdir().unwrap();
        let store = GraphStore::open(directory.path()).unwrap();
        (directory, store)
    }

    fn add_quad(
        store: &GraphStore,
        graph: &GraphId,
        subject: &str,
        predicate: &str,
        object: &str,
    ) -> EncodedQuad {
        if !store.contains_graph(graph).unwrap() {
            store.create_graph(graph).unwrap();
        }
        let graph_id = store
            .resolve_term(&EncodedTerm::from_named_node(&graph.0))
            .unwrap();
        let quad = EncodedQuad {
            graph: graph_id,
            subject: store.resolve_term(&named(subject)).unwrap(),
            predicate: store.resolve_term(&named(predicate)).unwrap(),
            object: store.resolve_term(&named(object)).unwrap(),
        };
        let _guard = store.graph_commit_guard(graph);
        let actor = ActorId::random();
        let mut batch = store.new_batch();
        let counter = store
            .next_counter(&mut batch, CounterKey { graph_id, actor })
            .unwrap();
        assert!(
            store
                .insert_quad(
                    &mut batch,
                    QuadAdd {
                        quad,
                        dot: Dot { actor, counter },
                    },
                )
                .unwrap()
        );
        let mut clock = store.vector_clock_id(graph_id).unwrap();
        clock.advance(actor, counter);
        store
            .set_vector_clock(
                &mut batch,
                ClockUpdate {
                    graph_id,
                    clock: &clock,
                },
            )
            .unwrap();
        store.commit(batch).unwrap();
        quad
    }

    fn add_many(store: &GraphStore, graph: &GraphId, count: usize) -> TermId {
        store.create_graph(graph).unwrap();
        let graph_id = store
            .resolve_term(&EncodedTerm::from_named_node(&graph.0))
            .unwrap();
        let predicate = store.resolve_term(&named("urn:test:read:p")).unwrap();
        let _guard = store.graph_commit_guard(graph);
        let actor = ActorId::random();
        let mut batch = store.new_batch();
        let mut clock = store.vector_clock_id(graph_id).unwrap();
        for index in 0..count {
            let subject = store
                .resolve_term(&named(&format!("urn:test:read:s{index}")))
                .unwrap();
            let object = store
                .resolve_term(&named(&format!("urn:test:read:o{index}")))
                .unwrap();
            let counter = store
                .next_counter(&mut batch, CounterKey { graph_id, actor })
                .unwrap();
            assert!(
                store
                    .insert_quad(
                        &mut batch,
                        QuadAdd {
                            quad: EncodedQuad {
                                graph: graph_id,
                                subject,
                                predicate,
                                object,
                            },
                            dot: Dot { actor, counter },
                        },
                    )
                    .unwrap()
            );
            clock.advance(actor, counter);
        }
        store
            .set_vector_clock(
                &mut batch,
                ClockUpdate {
                    graph_id,
                    clock: &clock,
                },
            )
            .unwrap();
        store.commit(batch).unwrap();
        graph_id
    }

    fn add_subject_graphs(store: &GraphStore, graph_count: usize) -> (GraphId, EncodedQuad) {
        let target_iri = format!("urn:test:named-subject:target:{graph_count}");
        let target = GraphId::new(&target_iri);
        store.create_graph(&target).unwrap();
        let target_id = store
            .resolve_term(&EncodedTerm::from_named_node(&target.0))
            .unwrap();
        let subject = store
            .resolve_term(&named("urn:test:named-subject:s"))
            .unwrap();
        let predicate = store
            .resolve_term(&named("urn:test:named-subject:p"))
            .unwrap();
        let object = store
            .resolve_term(&named("urn:test:named-subject:o"))
            .unwrap();
        let actor = ActorId::random();
        let mut batch = store.new_batch();
        let mut target_quad = None;
        for index in 0..graph_count {
            let graph = if index == 0 {
                target_id
            } else {
                hash_term(&named(&format!("urn:test:named-subject:copy:{index}")))
            };
            let quad = EncodedQuad {
                graph,
                subject,
                predicate,
                object,
            };
            assert!(
                store
                    .insert_quad(
                        &mut batch,
                        QuadAdd {
                            quad,
                            dot: Dot {
                                actor,
                                counter: (index + 1) as u64,
                            },
                        },
                    )
                    .unwrap()
            );
            if index == 0 {
                target_quad = Some(quad);
            }
        }
        store.commit(batch).unwrap();
        settle_diagnostics(store, &target);
        (target, target_quad.unwrap())
    }

    fn settle_diagnostics(store: &GraphStore, graph: &GraphId) {
        let diagnostics = store.graph_diagnostics(graph).unwrap();
        store.set_graph_diagnostics(graph, &diagnostics).unwrap();
    }

    fn remove_quad(store: &GraphStore, graph: &GraphId, quad: EncodedQuad) {
        let witnessed = store.vector_clock_id(quad.graph).unwrap();
        let _guard = store.graph_commit_guard(graph);
        let mut batch = store.new_batch();
        assert!(
            store
                .remove_quad(
                    &mut batch,
                    QuadRemove {
                        quad,
                        witnessed: &witnessed,
                    },
                )
                .unwrap()
        );
        store.commit(batch).unwrap();
    }

    fn collect_rows(
        cursor: impl Iterator<Item = crate::store::Result<EncodedQuad>>,
    ) -> Vec<EncodedQuad> {
        cursor.collect::<crate::store::Result<Vec<_>>>().unwrap()
    }

    fn raw_rows(store: &GraphStore, pattern: QuadPattern) -> Vec<EncodedQuad> {
        let snapshot = store.read_snapshot();
        let mut cursor = snapshot.raw_quad_cursor(store, pattern);
        let mut rows = Vec::new();
        while let Some(candidate) = cursor.next_candidate() {
            let candidate = candidate.unwrap();
            if candidate.live && pattern.matches(candidate.quad) {
                rows.push(candidate.quad);
            }
        }
        rows
    }

    fn sorted(mut rows: Vec<EncodedQuad>) -> Vec<EncodedQuad> {
        rows.sort_by_key(|quad| (quad.graph, quad.subject, quad.predicate, quad.object));
        rows
    }

    fn spin_until(entered: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !entered() {
            assert!(
                std::time::Instant::now() < deadline,
                "the commit stall was never entered"
            );
            std::hint::spin_loop();
            std::thread::yield_now();
        }
    }

    #[test]
    fn cursor_matches_collector() {
        let (_directory, store) = setup_store();
        let first_graph = GraphId::new("urn:test:raw:first");
        let second_graph = GraphId::new("urn:test:raw:second");
        let first = add_quad(
            &store,
            &first_graph,
            "urn:test:raw:s1",
            "urn:test:raw:p1",
            "urn:test:raw:o1",
        );
        add_quad(
            &store,
            &first_graph,
            "urn:test:raw:s1",
            "urn:test:raw:p2",
            "urn:test:raw:o2",
        );
        add_quad(
            &store,
            &second_graph,
            "urn:test:raw:s2",
            "urn:test:raw:p1",
            "urn:test:raw:o1",
        );

        for bindings in 0..16 {
            let pattern = QuadPattern {
                graph: (bindings & 1 != 0).then_some(first.graph),
                subject: (bindings & 2 != 0).then_some(first.subject),
                predicate: (bindings & 4 != 0).then_some(first.predicate),
                object: (bindings & 8 != 0).then_some(first.object),
            };
            assert_eq!(
                sorted(raw_rows(&store, pattern)),
                sorted(
                    store
                        .quads_for_pattern(
                            pattern.graph,
                            pattern.subject,
                            pattern.predicate,
                            pattern.object,
                        )
                        .unwrap()
                ),
                "binding shape {bindings:04b}"
            );
        }
    }

    #[test]
    fn cursor_stops_early() {
        let (_directory, store) = setup_store();
        let graph = GraphId::new("urn:test:early-stop");
        let first = add_quad(
            &store,
            &graph,
            "urn:test:early:s1",
            "urn:test:early:p",
            "urn:test:early:o1",
        );
        add_quad(
            &store,
            &graph,
            "urn:test:early:s2",
            "urn:test:early:p",
            "urn:test:early:o2",
        );
        add_quad(
            &store,
            &graph,
            "urn:test:early:s3",
            "urn:test:early:p",
            "urn:test:early:o3",
        );
        settle_diagnostics(&store, &graph);

        let view = StoreReadView::new(&store);
        let context = ReadContext::default();
        let mut cursor = view
            .scan(
                &context,
                GraphSelector::Named(first.graph),
                QuadPattern::default(),
            )
            .unwrap();
        assert!(cursor.next().unwrap().is_ok());
        drop(cursor);
        assert_eq!(1, context.snapshot().index_seeks);
        assert_eq!(1, context.snapshot().candidate_quads);
        assert_eq!(1, context.snapshot().matching_quads);
    }

    #[test]
    fn existence_stops_early() {
        let (_directory, store) = setup_store();
        let graph = GraphId::new("urn:test:exists");
        let quad = add_quad(
            &store,
            &graph,
            "urn:test:exists:s",
            "urn:test:exists:p",
            "urn:test:exists:o",
        );
        add_quad(
            &store,
            &graph,
            "urn:test:exists:s2",
            "urn:test:exists:p",
            "urn:test:exists:o2",
        );
        settle_diagnostics(&store, &graph);
        let view = StoreReadView::new(&store);
        let context = ReadContext::default();
        let pattern = QuadPattern {
            subject: Some(quad.subject),
            predicate: Some(quad.predicate),
            object: Some(quad.object),
            ..QuadPattern::default()
        };

        assert!(
            view.exists(&context, GraphSelector::Named(quad.graph), pattern)
                .unwrap()
        );
        let statistics = context.snapshot();
        assert_eq!(1, statistics.index_seeks);
        assert_eq!(1, statistics.candidate_quads);
        assert_eq!(1, statistics.matching_quads);

        let missing = store
            .resolve_term(&named("urn:test:exists:missing"))
            .unwrap();
        let context = ReadContext::default();
        assert!(
            !view
                .exists(
                    &context,
                    GraphSelector::Named(quad.graph),
                    QuadPattern {
                        subject: Some(quad.subject),
                        predicate: Some(quad.predicate),
                        object: Some(missing),
                        ..QuadPattern::default()
                    },
                )
                .unwrap()
        );
        assert_eq!(1, context.snapshot().index_seeks);
        assert_eq!(0, context.snapshot().candidate_quads);
    }

    #[test]
    fn count_respects_cap() {
        let (_directory, store) = setup_store();
        let graph = GraphId::new("urn:test:count-up-to");
        let quad = add_quad(
            &store,
            &graph,
            "urn:test:count:s1",
            "urn:test:count:p",
            "urn:test:count:o1",
        );
        add_quad(
            &store,
            &graph,
            "urn:test:count:s2",
            "urn:test:count:p",
            "urn:test:count:o2",
        );
        add_quad(
            &store,
            &graph,
            "urn:test:count:s3",
            "urn:test:count:p",
            "urn:test:count:o3",
        );
        settle_diagnostics(&store, &graph);
        let view = StoreReadView::new(&store);

        let zero = ReadContext::default();
        assert_eq!(
            0,
            view.count_up_to(
                &zero,
                GraphSelector::Named(quad.graph),
                QuadPattern::default(),
                0,
            )
            .unwrap()
        );
        assert_eq!(0, zero.snapshot().index_seeks);
        assert_eq!(0, zero.snapshot().candidate_quads);

        let two = ReadContext::default();
        assert_eq!(
            2,
            view.count_up_to(
                &two,
                GraphSelector::Named(quad.graph),
                QuadPattern::default(),
                2,
            )
            .unwrap()
        );
        assert_eq!(1, two.snapshot().index_seeks);
        assert_eq!(2, two.snapshot().candidate_quads);
        assert_eq!(2, two.snapshot().matching_quads);
    }

    #[test]
    fn cancellation_stops_scans() {
        let (_directory, store) = setup_store();
        let graph = GraphId::new("urn:test:cancellation");
        let graph_id = add_many(&store, &graph, 1_025);
        settle_diagnostics(&store, &graph);
        let view = StoreReadView::new(&store);

        let cancelled = QueryCancellation::new();
        cancelled.cancel();
        let context = ReadContext::new(cancelled);
        assert!(matches!(
            view.scan(
                &context,
                GraphSelector::Named(graph_id),
                QuadPattern::default()
            ),
            Err(StoreError::Cancelled)
        ));
        assert_eq!(0, context.snapshot().candidate_quads);
        assert_eq!(0, context.snapshot().index_seeks);

        let cancellation = QueryCancellation::new();
        let calls = Cell::new(0);
        let visibility = |_: &GraphId| {
            calls.set(calls.get() + 1);
            cancellation.cancel();
            false
        };
        let context = ReadContext::with_graph_visibility(cancellation.clone(), &visibility);
        let mut subjects: Vec<_> = (0..1_025)
            .map(|index| {
                store
                    .lookup_term(&named(&format!("urn:test:read:s{index}")))
                    .unwrap()
                    .unwrap()
            })
            .collect();
        subjects.sort_unstable();
        let late_subject = subjects[1_023];
        let mut cursor = view
            .scan(
                &context,
                GraphSelector::Union,
                QuadPattern {
                    subject: Some(late_subject),
                    ..QuadPattern::default()
                },
            )
            .unwrap();
        assert!(matches!(cursor.next(), Some(Err(StoreError::Cancelled))));
        assert_eq!(1, calls.get());
        assert_eq!(1, context.snapshot().index_seeks);
        assert_eq!(1, context.snapshot().candidate_quads);
        assert_eq!(1, context.snapshot().graphs_considered);
        assert_eq!(1, context.snapshot().terms_decoded);
        assert!(cursor.next().is_none());
    }

    /// A closed request clock stops scans that skip only hidden graphs.
    #[test]
    fn deadline_stops_scans() {
        let (_directory, store) = setup_store();
        let graph = GraphId::new("urn:test:deadline");
        add_many(&store, &graph, 1_025);
        settle_diagnostics(&store, &graph);
        let view = StoreReadView::new(&store);
        let cancellation = QueryCancellation::new();
        let clock = crate::query::deadline::RequestClock::start(
            Some(Duration::ZERO),
            cancellation.clone(),
            std::time::Instant::now(),
        );
        let hidden = |_: &GraphId| false;
        let mut context = ReadContext::with_graph_visibility(cancellation.clone(), &hidden);
        assert!(context.check_cancelled().is_ok());
        context.watch_clock(&clock);
        let scan = view.scan(&context, GraphSelector::Union, QuadPattern::default());
        assert!(matches!(scan, Err(StoreError::Cancelled)));
        assert!(!cancellation.is_cancelled());
    }

    #[test]
    fn duplicates_observe_cancellation() {
        let (_directory, store) = setup_store();
        let mut first = None;
        for index in 0..1_025 {
            let graph_name = format!("urn:test:default-union-cancel:{index}");
            let graph = GraphId::new(&graph_name);
            let quad = add_quad(
                &store,
                &graph,
                "urn:test:default-union-cancel:s",
                "urn:test:default-union-cancel:p",
                "urn:test:default-union-cancel:o",
            );
            first.get_or_insert(quad);
        }
        let first = first.expect("the fixture has one duplicate group");
        let view = StoreReadView::new(&store);
        let cancellation = QueryCancellation::new();
        let cancellation_in_visibility = cancellation.clone();
        let calls = Cell::new(0);
        let visibility = |_: &GraphId| {
            let next = calls.get() + 1;
            calls.set(next);
            if next == 1_024 {
                cancellation_in_visibility.cancel();
            }
            false
        };
        let context = ReadContext::with_graph_visibility(cancellation, &visibility);
        let mut cursor = view
            .scan(
                &context,
                GraphSelector::DefaultUnion,
                QuadPattern {
                    predicate: Some(first.predicate),
                    object: Some(first.object),
                    ..QuadPattern::default()
                },
            )
            .unwrap();

        assert!(matches!(cursor.next(), Some(Err(StoreError::Cancelled))));
        assert_eq!(1_024, calls.get());
        assert_eq!(1, context.snapshot().index_seeks);
        assert_eq!(1_024, context.snapshot().candidate_quads);
        assert_eq!(0, context.snapshot().matching_quads);
        assert!(cursor.next().is_none());
    }

    #[test]
    fn hidden_graph_unread() {
        let (_directory, store) = setup_store();
        let graph = GraphId::new("urn:test:hidden-named");
        let graph_id = add_many(&store, &graph, 1_025);
        let view = StoreReadView::new(&store);

        let range_calls = Cell::new(0);
        let hidden = |_: &GraphId| {
            range_calls.set(range_calls.get() + 1);
            false
        };
        let context = ReadContext::with_graph_visibility(QueryCancellation::new(), &hidden);
        let mut cursor = view
            .scan(
                &context,
                GraphSelector::Named(graph_id),
                QuadPattern::default(),
            )
            .unwrap();
        assert!(cursor.next().is_none());
        assert_eq!(1, range_calls.get());
        let statistics = context.snapshot();
        assert_eq!(1, statistics.graphs_considered);
        assert_eq!(0, statistics.index_seeks);
        assert_eq!(0, statistics.candidate_quads);

        let point_calls = Cell::new(0);
        let hidden = |_: &GraphId| {
            point_calls.set(point_calls.get() + 1);
            false
        };
        let context = ReadContext::with_graph_visibility(QueryCancellation::new(), &hidden);
        assert!(
            !view
                .exists(
                    &context,
                    GraphSelector::Named(graph_id),
                    QuadPattern {
                        subject: Some(
                            store
                                .lookup_term(&named("urn:test:read:s0"))
                                .unwrap()
                                .unwrap(),
                        ),
                        predicate: Some(
                            store
                                .lookup_term(&named("urn:test:read:p"))
                                .unwrap()
                                .unwrap(),
                        ),
                        object: Some(
                            store
                                .lookup_term(&named("urn:test:read:o0"))
                                .unwrap()
                                .unwrap(),
                        ),
                        ..QuadPattern::default()
                    },
                )
                .unwrap()
        );
        assert_eq!(1, point_calls.get());
        let statistics = context.snapshot();
        assert_eq!(1, statistics.graphs_considered);
        assert_eq!(0, statistics.index_seeks);
        assert_eq!(0, statistics.candidate_quads);
    }

    #[test]
    fn visibility_cancellation_stops() {
        let (_directory, store) = setup_store();
        let graph = GraphId::new("urn:test:visibility-cancellation");
        let quad = add_quad(
            &store,
            &graph,
            "urn:test:visibility-cancellation:s",
            "urn:test:visibility-cancellation:p",
            "urn:test:visibility-cancellation:o",
        );
        let view = StoreReadView::new(&store);

        let cancellation = QueryCancellation::new();
        let visible = |_: &GraphId| {
            cancellation.cancel();
            true
        };
        let context = ReadContext::with_graph_visibility(cancellation.clone(), &visible);
        assert!(matches!(
            view.scan(
                &context,
                GraphSelector::Named(quad.graph),
                QuadPattern::default(),
            ),
            Err(StoreError::Cancelled)
        ));
        assert_eq!(1, context.snapshot().graphs_considered);
        assert_eq!(0, context.snapshot().index_seeks);
        assert_eq!(0, context.snapshot().candidate_quads);

        let cancellation = QueryCancellation::new();
        let visible = |_: &GraphId| {
            cancellation.cancel();
            true
        };
        let context = ReadContext::with_graph_visibility(cancellation.clone(), &visible);
        assert!(matches!(
            view.exists(
                &context,
                GraphSelector::Named(quad.graph),
                QuadPattern {
                    subject: Some(quad.subject),
                    predicate: Some(quad.predicate),
                    object: Some(quad.object),
                    ..QuadPattern::default()
                },
            ),
            Err(StoreError::Cancelled)
        ));
        assert_eq!(1, context.snapshot().graphs_considered);
        assert_eq!(0, context.snapshot().index_seeks);
        assert_eq!(0, context.snapshot().candidate_quads);

        let cancellation = QueryCancellation::new();
        let visible = |_: &GraphId| {
            cancellation.cancel();
            true
        };
        let context = ReadContext::with_graph_visibility(cancellation.clone(), &visible);
        let mut cursor = view
            .scan(
                &context,
                GraphSelector::Union,
                QuadPattern {
                    predicate: Some(quad.predicate),
                    object: Some(quad.object),
                    ..QuadPattern::default()
                },
            )
            .unwrap();
        assert!(matches!(cursor.next(), Some(Err(StoreError::Cancelled))));
        assert_eq!(1, context.snapshot().graphs_considered);
        assert_eq!(1, context.snapshot().index_seeks);
        assert_eq!(1, context.snapshot().candidate_quads);

        let cancellation = QueryCancellation::new();
        let visible = |_: &GraphId| {
            cancellation.cancel();
            true
        };
        let context = ReadContext::with_graph_visibility(cancellation.clone(), &visible);
        let mut cursor = view
            .scan(
                &context,
                GraphSelector::Union,
                QuadPattern {
                    subject: Some(quad.subject),
                    ..QuadPattern::default()
                },
            )
            .unwrap();
        assert!(matches!(cursor.next(), Some(Err(StoreError::Cancelled))));
        assert_eq!(1, context.snapshot().graphs_considered);
        assert_eq!(1, context.snapshot().index_seeks);
        assert_eq!(1, context.snapshot().candidate_quads);
        assert_eq!(0, context.snapshot().matching_quads);
    }

    #[test]
    fn union_memoizes_visibility() {
        let (_directory, store) = setup_store();
        let first_graph = GraphId::new("urn:test:visible:first");
        let second_graph = GraphId::new("urn:test:visible:second");
        let first = add_quad(
            &store,
            &first_graph,
            "urn:test:visible:s1",
            "urn:test:visible:p",
            "urn:test:visible:o1",
        );
        let second = add_quad(
            &store,
            &second_graph,
            "urn:test:visible:s2",
            "urn:test:visible:p",
            "urn:test:visible:o2",
        );
        settle_diagnostics(&store, &first_graph);
        settle_diagnostics(&store, &second_graph);
        let view = StoreReadView::new(&store);

        let context =
            ReadContext::with_visible_graphs(QueryCancellation::new(), vec![first_graph.clone()]);
        let rows = collect_rows(
            view.scan(&context, GraphSelector::Union, QuadPattern::default())
                .unwrap(),
        );
        assert_eq!(vec![first], rows);
        assert_eq!(1, context.snapshot().index_seeks);

        let calls = RefCell::new(HashMap::<String, usize>::new());
        let visibility = |graph: &GraphId| {
            *calls
                .borrow_mut()
                .entry(graph.as_str().to_string())
                .or_default() += 1;
            graph == &first_graph
        };
        let context = ReadContext::with_graph_visibility(QueryCancellation::new(), &visibility);
        let rows = collect_rows(
            view.scan(&context, GraphSelector::Union, QuadPattern::default())
                .unwrap(),
        );
        assert_eq!(vec![first], rows);
        assert_eq!(Some(&1), calls.borrow().get(first_graph.as_str()));
        assert_eq!(Some(&1), calls.borrow().get(second_graph.as_str()));
        assert_eq!(2, context.snapshot().graphs_considered);
        assert_eq!(2, context.snapshot().terms_decoded);
        assert_ne!(first.graph, second.graph);
    }

    #[test]
    fn union_shares_boundary() {
        let (_directory, store) = setup_store();
        let graph = GraphId::new("urn:test:union-candidate-index");
        let quad = add_quad(
            &store,
            &graph,
            "urn:test:union-candidate:s",
            "urn:test:union-candidate:p",
            "urn:test:union-candidate:o",
        );
        settle_diagnostics(&store, &graph);
        let view = StoreReadView::new(&store);

        let context = ReadContext::default();
        assert_eq!(
            vec![quad],
            collect_rows(
                view.scan(
                    &context,
                    GraphSelector::Union,
                    QuadPattern {
                        predicate: Some(quad.predicate),
                        object: Some(quad.object),
                        ..QuadPattern::default()
                    },
                )
                .unwrap(),
            )
        );
        let statistics = context.snapshot();
        assert_eq!(1, statistics.index_seeks);
        assert_eq!(1, statistics.candidate_quads);

        let context = ReadContext::default();
        assert_eq!(
            vec![quad],
            collect_rows(
                view.scan(
                    &context,
                    GraphSelector::Union,
                    QuadPattern {
                        object: Some(quad.object),
                        ..QuadPattern::default()
                    },
                )
                .unwrap(),
            )
        );
        let statistics = context.snapshot();
        assert_eq!(1, statistics.index_seeks);
        assert_eq!(1, statistics.candidate_quads);
    }

    #[test]
    fn qv_admission_cached() {
        let (_directory, store) = setup_store();
        let graph = GraphId::new("urn:test:qv-admission");
        add_many(&store, &graph, 1_025);
        settle_diagnostics(&store, &graph);
        let predicate = store
            .lookup_term(&named("urn:test:read:p"))
            .unwrap()
            .unwrap();
        let before = store.admission_probe_count();
        let view = StoreReadView::new(&store);
        let second_view = view.clone();
        let context = ReadContext::default();
        let mut cursor = view
            .scan(
                &context,
                GraphSelector::Union,
                QuadPattern {
                    predicate: Some(predicate),
                    ..QuadPattern::default()
                },
            )
            .unwrap();
        assert!(cursor.next().unwrap().is_ok());
        drop(cursor);

        let mut second = second_view
            .scan(
                &context,
                GraphSelector::Union,
                QuadPattern {
                    predicate: Some(predicate),
                    ..QuadPattern::default()
                },
            )
            .unwrap();
        assert!(second.next().unwrap().is_ok());
        drop(second);

        assert_eq!(
            2,
            store.admission_probe_count() - before,
            "the hot path reads only the Ready header and exact total counter"
        );
        let statistics = context.snapshot();
        assert_eq!(1, statistics.qv_admission_checks);
        assert_eq!(1, statistics.qv_header_reads);
        assert_eq!(1, statistics.qv_counter_reads);
        assert!(statistics.qv_trusted);
        assert_eq!(2, statistics.candidate_quads);
        assert_eq!(2, statistics.qv_keys_read);
        assert_eq!(
            vec![ReadAccessPath::QvPosg],
            statistics.selected_access_paths
        );
    }

    #[test]
    fn named_subject_scaling() {
        for graph_count in [1, 32, 1_000] {
            let (_directory, store) = setup_store();
            let (graph, expected) = add_subject_graphs(&store, graph_count);

            let auto = StoreReadView::with_read_mode(&store, QueryReadMode::Auto);
            let auto_context = ReadContext::default();
            assert_eq!(
                vec![expected],
                collect_rows(
                    auto.scan(
                        &auto_context,
                        GraphSelector::Named(expected.graph),
                        QuadPattern {
                            subject: Some(expected.subject),
                            ..QuadPattern::default()
                        },
                    )
                    .unwrap(),
                )
            );
            let auto_statistics = auto_context.snapshot();
            assert_eq!(0, auto_statistics.source_keys_read, "{graph_count} graphs");
            assert_eq!(1, auto_statistics.qv_keys_read, "{graph_count} graphs");
            assert_eq!(1, auto_statistics.candidate_quads, "{graph_count} graphs");
            assert_eq!(
                vec![ReadAccessPath::QvGspo],
                auto_statistics.selected_access_paths
            );

            let forced = StoreReadView::with_read_mode(&store, QueryReadMode::ForceQv);
            let forced_context = ReadContext::default();
            assert_eq!(
                vec![expected],
                collect_rows(
                    forced
                        .scan(
                            &forced_context,
                            GraphSelector::Named(expected.graph),
                            QuadPattern {
                                subject: Some(expected.subject),
                                ..QuadPattern::default()
                            },
                        )
                        .unwrap(),
                )
            );
            assert_eq!(
                1,
                forced_context.snapshot().qv_keys_read,
                "forced GSPO remains graph-local for {graph}"
            );
        }
    }

    #[test]
    fn objects_lead_indexes() {
        let (_directory, store) = setup_store();
        let graph = GraphId::new("urn:test:object-leading");
        let first = add_quad(
            &store,
            &graph,
            "urn:test:object-leading:s1",
            "urn:test:object-leading:p1",
            "urn:test:object-leading:o",
        );
        let second = add_quad(
            &store,
            &graph,
            "urn:test:object-leading:s2",
            "urn:test:object-leading:p2",
            "urn:test:object-leading:o",
        );
        let view = StoreReadView::new(&store);
        let context = ReadContext::for_validation(QueryCancellation::new(), &graph);
        let rows = collect_rows(
            view.scan(
                &context,
                GraphSelector::Named(first.graph),
                QuadPattern {
                    object: Some(first.object),
                    ..QuadPattern::default()
                },
            )
            .unwrap(),
        );
        assert_eq!(sorted(rows), sorted(vec![first, second]));
        let statistics = context.snapshot();
        assert_eq!(
            vec![ReadAccessPath::QvGosp],
            statistics.selected_access_paths
        );
        assert_eq!(2, statistics.qv_keys_read);

        let union_path = StoreReadView::auto_access_path(
            GraphSelector::Union,
            QuadPattern {
                object: Some(first.object),
                ..QuadPattern::default()
            },
        );
        assert_eq!(ReadAccessPath::QvOspg, union_path);
    }

    #[test]
    fn union_fallback_linear() {
        for graph_count in [10, 100] {
            let (_directory, store) = setup_store();
            let (_, expected) = add_subject_graphs(&store, graph_count);
            store.fail_test_indexes();

            let view = StoreReadView::with_read_mode(&store, QueryReadMode::Auto);
            let context = ReadContext::default();
            let error = match view.scan(
                &context,
                GraphSelector::DefaultUnion,
                QuadPattern {
                    subject: Some(expected.subject),
                    ..QuadPattern::default()
                },
            ) {
                Ok(_) => panic!("untrusted default union must not use a source rescan"),
                Err(error) => error,
            };
            assert!(matches!(error, StoreError::QueryIndexUnavailable(_)));

            let context = ReadContext::default();
            let rows = collect_rows(
                view.scan(
                    &context,
                    GraphSelector::Union,
                    QuadPattern {
                        subject: Some(expected.subject),
                        ..QuadPattern::default()
                    },
                )
                .unwrap(),
            );
            assert_eq!(vec![expected], rows);
            assert_eq!(graph_count as u64, context.snapshot().source_keys_read);
            assert_eq!(graph_count as u64, context.snapshot().candidate_quads);
        }

        let (_directory, store) = setup_store();
        let (_, expected) = add_subject_graphs(&store, 2);
        let source = StoreReadView::with_read_mode(&store, QueryReadMode::ForceSource);
        assert!(matches!(
            source.scan(
                &ReadContext::default(),
                GraphSelector::DefaultUnion,
                QuadPattern {
                    subject: Some(expected.subject),
                    ..QuadPattern::default()
                }
            ),
            Err(StoreError::QueryIndexUnavailable(_))
        ));
    }

    #[test]
    fn unions_preserve_semantics() {
        let (_directory, store) = setup_store();
        let first_graph = GraphId::new("urn:test:default-union:first");
        let second_graph = GraphId::new("urn:test:default-union:second");
        let first = add_quad(
            &store,
            &first_graph,
            "urn:test:default-union:s",
            "urn:test:default-union:p",
            "urn:test:default-union:o",
        );
        let second = add_quad(
            &store,
            &second_graph,
            "urn:test:default-union:s",
            "urn:test:default-union:p",
            "urn:test:default-union:o",
        );
        settle_diagnostics(&store, &first_graph);
        settle_diagnostics(&store, &second_graph);
        let view = StoreReadView::new(&store);
        let pattern = QuadPattern {
            predicate: Some(first.predicate),
            object: Some(first.object),
            ..QuadPattern::default()
        };

        let default_context = ReadContext::default();
        let default_rows = collect_rows(
            view.scan(&default_context, GraphSelector::DefaultUnion, pattern)
                .unwrap(),
        );
        assert_eq!(1, default_rows.len());
        assert_eq!(first.subject, default_rows[0].subject);
        assert_eq!(first.predicate, default_rows[0].predicate);
        assert_eq!(first.object, default_rows[0].object);
        assert_eq!(1, default_context.snapshot().matching_quads);
        assert_eq!(2, default_context.snapshot().candidate_quads);

        let named_context = ReadContext::default();
        assert_eq!(
            sorted(vec![first, second]),
            sorted(collect_rows(
                view.scan(&named_context, GraphSelector::Union, pattern)
                    .unwrap(),
            ))
        );
    }

    #[test]
    fn union_skips_hidden() {
        let (_directory, store) = setup_store();
        let orphan_graph = GraphId::new("urn:test:default-union:orphan");
        let hidden_graph = GraphId::new("urn:test:default-union:hidden");
        let visible_graph = GraphId::new("urn:test:default-union:visible");
        let subject = "urn:test:default-union:filtered:s";
        let predicate = "urn:test:default-union:filtered:p";
        let object = "urn:test:default-union:filtered:o";
        let orphan = add_quad(&store, &orphan_graph, subject, predicate, object);
        add_quad(&store, &hidden_graph, subject, predicate, object);
        let visible = add_quad(&store, &visible_graph, subject, predicate, object);
        store
            .set_graph_diagnostics(
                &orphan_graph,
                &GraphDiagnostics::from_orphaned_entities(vec![subject.to_owned()]),
            )
            .unwrap();
        settle_diagnostics(&store, &hidden_graph);
        settle_diagnostics(&store, &visible_graph);

        let view = StoreReadView::new(&store);
        let context = ReadContext::with_visible_graphs(
            QueryCancellation::new(),
            vec![orphan_graph, visible_graph],
        );
        assert_eq!(
            vec![visible],
            collect_rows(
                view.scan(
                    &context,
                    GraphSelector::DefaultUnion,
                    QuadPattern {
                        predicate: Some(orphan.predicate),
                        object: Some(orphan.object),
                        ..QuadPattern::default()
                    },
                )
                .unwrap(),
            )
        );
        assert_eq!(3, context.snapshot().candidate_quads);
        assert_eq!(1, context.snapshot().matching_quads);
    }

    #[test]
    fn diagnostics_hide_orphans() {
        let (_directory, store) = setup_store();
        let graph = GraphId::new("urn:test:orphan-filter");
        add_quad(
            &store,
            &graph,
            graph.as_str(),
            "http://schema.org/hasPart",
            "urn:test:orphan-filter:reachable",
        );
        let orphan_type = add_quad(
            &store,
            &graph,
            "urn:test:orphan-filter:orphan",
            "http://www.w3.org/1999/02/22-rdf-syntax-ns#type",
            "http://schema.org/MediaObject",
        );
        let orphan_object = store
            .lookup_term(&named("urn:test:orphan-filter:orphan"))
            .unwrap()
            .unwrap();
        add_quad(
            &store,
            &graph,
            "urn:test:orphan-filter:visible",
            "urn:test:orphan-filter:references",
            "urn:test:orphan-filter:orphan",
        );
        assert!(
            store
                .graph_diagnostics(&graph)
                .unwrap()
                .orphaned_entities
                .iter()
                .any(|entity| entity == "urn:test:orphan-filter:orphan")
        );

        let view = StoreReadView::new(&store);
        let context = ReadContext::default();
        let rows = collect_rows(
            view.scan(
                &context,
                GraphSelector::Named(orphan_type.graph),
                QuadPattern::default(),
            )
            .unwrap(),
        );
        assert!(
            rows.iter()
                .all(|quad| quad.subject != orphan_type.subject && quad.object != orphan_object)
        );
    }

    #[test]
    fn snapshot_hides_adoptions() {
        let (_directory, store) = setup_store();
        let graph = GraphId::new("urn:test:snapshot-orphan-adoption");
        let entity = "urn:test:snapshot-orphan-adoption:entity";
        let typed = add_quad(
            &store,
            &graph,
            entity,
            "http://www.w3.org/1999/02/22-rdf-syntax-ns#type",
            "http://schema.org/MediaObject",
        );
        let captured = StoreReadView::new(&store);

        add_quad(
            &store,
            &graph,
            graph.as_str(),
            "http://schema.org/hasPart",
            entity,
        );

        let captured_context = ReadContext::default();
        assert!(
            collect_rows(
                captured
                    .scan(
                        &captured_context,
                        GraphSelector::Named(typed.graph),
                        QuadPattern {
                            subject: Some(typed.subject),
                            ..QuadPattern::default()
                        },
                    )
                    .unwrap(),
            )
            .is_empty()
        );

        let fresh = StoreReadView::new(&store);
        let fresh_context = ReadContext::default();
        assert_eq!(
            vec![typed],
            collect_rows(
                fresh
                    .scan(
                        &fresh_context,
                        GraphSelector::Named(typed.graph),
                        QuadPattern {
                            subject: Some(typed.subject),
                            ..QuadPattern::default()
                        },
                    )
                    .unwrap(),
            )
        );
    }

    #[test]
    fn snapshot_preserves_reachability() {
        let (_directory, store) = setup_store();
        let graph = GraphId::new("urn:test:snapshot-orphan-unlink");
        let entity = "urn:test:snapshot-orphan-unlink:entity";
        let typed = add_quad(
            &store,
            &graph,
            entity,
            "http://www.w3.org/1999/02/22-rdf-syntax-ns#type",
            "http://schema.org/MediaObject",
        );
        let link = add_quad(
            &store,
            &graph,
            graph.as_str(),
            "http://schema.org/hasPart",
            entity,
        );
        let captured = StoreReadView::new(&store);

        remove_quad(&store, &graph, link);

        let captured_context = ReadContext::default();
        assert_eq!(
            vec![typed],
            collect_rows(
                captured
                    .scan(
                        &captured_context,
                        GraphSelector::Named(typed.graph),
                        QuadPattern {
                            subject: Some(typed.subject),
                            ..QuadPattern::default()
                        },
                    )
                    .unwrap(),
            )
        );

        let fresh = StoreReadView::new(&store);
        let fresh_context = ReadContext::default();
        assert!(
            collect_rows(
                fresh
                    .scan(
                        &fresh_context,
                        GraphSelector::Named(typed.graph),
                        QuadPattern {
                            subject: Some(typed.subject),
                            ..QuadPattern::default()
                        },
                    )
                    .unwrap(),
            )
            .is_empty()
        );
    }

    #[test]
    fn orphan_recomputation_cancels() {
        let (_directory, store) = setup_store();
        let graph = GraphId::new("urn:test:snapshot-orphan-cancel");
        let graph_id = add_many(&store, &graph, 1_025);
        let view = StoreReadView::new(&store);
        let cancellation = QueryCancellation::new();
        cancellation.cancel();
        let context = ReadContext::new(cancellation);

        assert!(matches!(
            view.snapshot()
                .orphaned_entity_ids(&store, &context, graph_id),
            Err(StoreError::Cancelled)
        ));
        assert_eq!(0, context.snapshot().index_seeks);
        assert_eq!(0, context.snapshot().candidate_quads);
    }

    #[test]
    fn walks_use_patterns() {
        let (_directory, store) = setup_store();
        let graph = GraphId::new("urn:test:walks");
        let first = add_quad(
            &store,
            &graph,
            "urn:test:walks:s1",
            "urn:test:walks:p",
            "urn:test:walks:o1",
        );
        add_quad(
            &store,
            &graph,
            "urn:test:walks:s1",
            "urn:test:walks:p",
            "urn:test:walks:o2",
        );
        add_quad(
            &store,
            &graph,
            "urn:test:walks:s2",
            "urn:test:walks:p",
            "urn:test:walks:o1",
        );
        let view = StoreReadView::new(&store);

        let context = ReadContext::default();
        let forward = collect_rows(
            view.forward_predicate(
                &context,
                GraphSelector::Named(first.graph),
                first.subject,
                first.predicate,
            )
            .unwrap(),
        );
        let context = ReadContext::default();
        let equivalent = collect_rows(
            view.scan(
                &context,
                GraphSelector::Named(first.graph),
                QuadPattern {
                    subject: Some(first.subject),
                    predicate: Some(first.predicate),
                    ..QuadPattern::default()
                },
            )
            .unwrap(),
        );
        assert_eq!(sorted(forward), sorted(equivalent));

        let context = ReadContext::default();
        let inverse = collect_rows(
            view.inverse_predicate(
                &context,
                GraphSelector::Named(first.graph),
                first.predicate,
                first.object,
            )
            .unwrap(),
        );
        let context = ReadContext::default();
        let equivalent = collect_rows(
            view.scan(
                &context,
                GraphSelector::Named(first.graph),
                QuadPattern {
                    predicate: Some(first.predicate),
                    object: Some(first.object),
                    ..QuadPattern::default()
                },
            )
            .unwrap(),
        );
        assert_eq!(sorted(inverse), sorted(equivalent));
    }

    #[test]
    fn term_decodes_counted() {
        let (_directory, store) = setup_store();
        let graph = GraphId::new("urn:test:terms");
        let quad = add_quad(
            &store,
            &graph,
            "urn:test:terms:s",
            "urn:test:terms:p",
            "urn:test:terms:o",
        );
        let view = StoreReadView::new(&store);
        let context = ReadContext::default();
        let subject = named("urn:test:terms:s");

        assert_eq!(
            Some(quad.subject),
            view.lookup_term(&context, &subject).unwrap()
        );
        assert_eq!(subject, view.decode_term(&context, quad.subject).unwrap());
        assert_eq!(1, context.snapshot().terms_decoded);

        assert!(view.decode_term(&context, TermId(u128::MAX)).is_err());
        assert_eq!(1, context.snapshot().terms_decoded);
    }

    #[test]
    fn snapshot_isolates_publication() {
        let (_directory, store) = setup_store();
        let graph = GraphId::new("urn:test:snapshot-barrier");
        let first = add_quad(
            &store,
            &graph,
            "urn:test:snapshot:s1",
            "urn:test:snapshot:p",
            "urn:test:snapshot:o1",
        );
        let view = StoreReadView::new(&store);
        let context = ReadContext::default();
        let cursor = view
            .scan(
                &context,
                GraphSelector::Named(first.graph),
                QuadPattern::default(),
            )
            .unwrap();

        let (done, received) = mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                add_quad(
                    &store,
                    &graph,
                    "urn:test:snapshot:s2",
                    "urn:test:snapshot:p",
                    "urn:test:snapshot:o2",
                );
                done.send(()).unwrap();
            });
            received.recv_timeout(Duration::from_secs(2)).unwrap();
        });

        assert_eq!(vec![first], collect_rows(cursor));
    }

    #[test]
    fn predicate_cursor_stable() {
        let (_directory, store) = setup_store();
        let graph = GraphId::new("urn:test:predicate-object-snapshot");
        let first = add_quad(
            &store,
            &graph,
            "urn:test:predicate-object:s1",
            "urn:test:predicate-object:p",
            "urn:test:predicate-object:o",
        );
        settle_diagnostics(&store, &graph);
        let view = StoreReadView::new(&store);
        let context = ReadContext::default();
        let cursor = view
            .scan(
                &context,
                GraphSelector::Named(first.graph),
                QuadPattern {
                    predicate: Some(first.predicate),
                    object: Some(first.object),
                    ..QuadPattern::default()
                },
            )
            .unwrap();

        let (done, received) = mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                add_quad(
                    &store,
                    &graph,
                    "urn:test:predicate-object:s2",
                    "urn:test:predicate-object:p",
                    "urn:test:predicate-object:o",
                );
                done.send(()).unwrap();
            });
            received.recv_timeout(Duration::from_secs(2)).unwrap();
        });

        assert_eq!(vec![first], collect_rows(cursor));
        assert_eq!(1, context.snapshot().candidate_quads);
        assert_eq!(
            2,
            store
                .quads_for_pattern(
                    Some(first.graph),
                    None,
                    Some(first.predicate),
                    Some(first.object),
                )
                .unwrap()
                .len()
        );
    }

    #[test]
    fn object_cursor_stable() {
        let (_directory, store) = setup_store();
        let graph = GraphId::new("urn:test:object-snapshot");
        let first = add_quad(
            &store,
            &graph,
            "urn:test:object:s1",
            "urn:test:object:p1",
            "urn:test:object:o",
        );
        let removed = add_quad(
            &store,
            &graph,
            "urn:test:object:s2",
            "urn:test:object:p2",
            "urn:test:object:o",
        );
        let view = StoreReadView::new(&store);
        let context = ReadContext::default();
        let cursor = view
            .scan(
                &context,
                GraphSelector::Named(first.graph),
                QuadPattern {
                    object: Some(first.object),
                    ..QuadPattern::default()
                },
            )
            .unwrap();

        let added = {
            let (done, received) = mpsc::channel();
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    let added = add_quad(
                        &store,
                        &graph,
                        "urn:test:object:s3",
                        "urn:test:object:p3",
                        "urn:test:object:o",
                    );
                    let witnessed = store.vector_clock_id(removed.graph).unwrap();
                    let _guard = store.graph_commit_guard(&graph);
                    let mut batch = store.new_batch();
                    assert!(
                        store
                            .remove_quad(
                                &mut batch,
                                QuadRemove {
                                    quad: removed,
                                    witnessed: &witnessed,
                                },
                            )
                            .unwrap()
                    );
                    store.commit(batch).unwrap();
                    done.send(added).unwrap();
                });
                received.recv_timeout(Duration::from_secs(2)).unwrap()
            })
        };

        assert_eq!(sorted(vec![first, removed]), sorted(collect_rows(cursor)));
        let fresh_context = ReadContext::default();
        let fresh_view = StoreReadView::new(&store);
        assert_eq!(
            sorted(vec![first, added]),
            sorted(collect_rows(
                fresh_view
                    .scan(
                        &fresh_context,
                        GraphSelector::Named(first.graph),
                        QuadPattern {
                            object: Some(first.object),
                            ..QuadPattern::default()
                        },
                    )
                    .unwrap(),
            ))
        );
    }

    #[test]
    fn publication_exposes_batch() {
        let (_directory, store) = setup_store();
        let graph = GraphId::new("urn:test:raw-publication-barrier");
        store.create_graph(&graph).unwrap();
        let graph_id = store
            .resolve_term(&EncodedTerm::from_named_node(&graph.0))
            .unwrap();
        store.set_commit_stall(Duration::from_millis(500));

        std::thread::scope(|scope| {
            let store = &store;
            let graph = &graph;
            scope.spawn(|| {
                add_many(store, graph, 2);
            });
            spin_until(|| store.commit_stalled());

            let (started, wait_for_start) = mpsc::channel();
            let (done, wait_for_done) = mpsc::channel();
            scope.spawn(move || {
                started.send(()).unwrap();
                let rows = raw_rows(
                    store,
                    QuadPattern {
                        graph: Some(graph_id),
                        ..QuadPattern::default()
                    },
                );
                done.send(rows).unwrap();
            });
            wait_for_start.recv_timeout(Duration::from_secs(1)).unwrap();
            assert_eq!(
                2,
                wait_for_done
                    .recv_timeout(Duration::from_secs(2))
                    .unwrap()
                    .len(),
                "the cursor snapshot must contain the entire published batch"
            );
        });
    }
}
