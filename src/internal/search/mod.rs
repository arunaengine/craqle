//! Indexes visible RDF documents and drains durable search repair queues.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

mod directory;
pub(crate) mod queue;

use std::borrow::Cow;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet, VecDeque};
use std::path::Path;
#[cfg(test)]
use std::sync::Condvar;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError, RwLock, mpsc};
use std::time::Instant;

use tantivy::SegmentReader;
use tantivy::TERMINATED;
#[cfg(test)]
use tantivy::collector::{BytesFilterCollector, TopDocs};
use tantivy::columnar::{BytesColumn, TermOrdHit};
use tantivy::directory::error::OpenReadError;
use tantivy::index::SegmentId;
use tantivy::query::{
    AllQuery, Bm25StatisticsProvider as _, Bm25Weight, BooleanQuery, BoostQuery, ConstScoreQuery,
    EmptyQuery, EnableScoring, Explanation, Occur, Query, QueryParser, Scorer, TermQuery,
    TermSetQuery, Weight,
};
use tantivy::schema::{
    FAST, Field, INDEXED, IndexRecordOption, STORED, STRING, Schema, SchemaBuilder, TEXT,
    TextFieldIndexing, Value,
};
use tantivy::tokenizer::{
    AsciiFoldingFilter, LowerCaser, RemoveLongFilter, SimpleTokenizer, TextAnalyzer, TokenStream,
};
use tantivy::{
    Directory, DocAddress, DocId, DocSet, Index, IndexReader, IndexSettings, IndexWriter, Score,
    Searcher,
};
use tantivy::{TantivyDocument, TantivyError, Term};

use crate::core::{EncodedTerm, GraphId};
use crate::memory::MemoryBudget;
use crate::search::directory::IndexDirectory;
#[cfg(test)]
use crate::search::queue::GraphGeneration;
use crate::search::queue::{
    CleanupFailure, CleanupScan, DirtySubject, DrainControl, DrainProgress, DrainRequest,
    GenerationId, GenerationRequest, GenerationSwitch, GraphScan, ManifestScan, OversizedEntry,
    QueueCursor, QueueId, QueueKind, QueuePage, QueueScan, RebuildRequest, RebuildScan, RetryState,
    StageFailure, StageJob, StageRequest, SubjectScan,
};
pub(crate) use crate::search::queue::{DrainFailure, QueueBound};
use crate::store::{GraphStore, SearchSnapshot, TermId};

const MAX_RETRY_ATTEMPTS: u32 = 8;
const RETRY_BASE_MS: u64 = 250;
const RETRY_MAX_MS: u64 = 60_000;
const SOURCE_PAGE_ROWS: usize = 2_048;
const STAGE_SOURCE_BYTES: usize = 256;
/// Subjects one graph may stage before its cursor is stored and other graphs get a turn.
const STAGE_PAGE_SUBJECTS: usize = 1_000;
/// Pages of queued subjects in one pass, after which other queues get their turn.
const SUBJECT_PAGES: usize = 4;
/// Threads that prepare the texts of one page, and the entries that each of them is worth.
const PREPARE_THREADS: usize = 4;
const PART_ENTRIES: usize = 256;
/// Rebuild-lock shards. Comfortably above the indexer's concurrency while
/// staying a fixed, tiny allocation.
const REBUILD_SHARDS: usize = 64;
/// Damaged graphs retained for targeted reindex; overflow escalates to a whole rebuild.
const DAMAGED_GRAPHS: usize = 64;
const ALL_TEXT_TOKENIZER: &str = "craqle_text_v2";
/// Query words this long also match the indexed words that start with them.
const PREFIX_CHARS: usize = 3;
/// Prefix matches add no score, so they rank after every exact match, whose BM25 score is
/// positive, and leave the order of exact matches unchanged.
const PREFIX_BOOST: Score = 0.0;
const INDEX_VERSION_FIELD: &str = "_craqle_search_index_v7";
const INDEX_ID_FILE: &str = ".craqle-index-id";
#[cfg(test)]
const DIRECT_GENERATION: GenerationId = GenerationId(1);
const GENERATION_FIELD: &str = "doc_generation";
const GENERATION_SCOPE_FIELD: &str = "generation_scope";
const STABLE_KEY_FIELD: &str = "stable_key";
const SUBJECT_KEY_FIELD: &str = "subject_key";
/// Bytes of a hash that stands for a graph or a subject, and for a subject of one graph.
const NAME_BYTES: usize = 12;
const WITHIN_BYTES: usize = 8;
type SchemaFields = (Field, Field, Field, Field, Field, Field, Field, Field);

struct OpenIndex {
    index: Index,
    reader: IndexReader,
    /// The index is new and holds nothing yet.
    created: bool,
}

/// Cached predicates whose objects contribute searchable document text.
static SEARCHABLE_PREDICATES: LazyLock<[EncodedTerm; 4]> = LazyLock::new(|| {
    [
        EncodedTerm::from_named_node(&crate::vocab::schema_name()),
        EncodedTerm::from_named_node(&crate::vocab::schema_description()),
        EncodedTerm::from_named_node(&crate::vocab::schema_keywords()),
        EncodedTerm::from_named_node(&crate::vocab::schema_identifier()),
    ]
});

static SEARCHABLE_IDS: LazyLock<[TermId; 8]> = LazyLock::new(|| {
    let mut predicates = std::array::from_fn(|index| {
        let predicate = &SEARCHABLE_PREDICATES[index / 2];
        if index % 2 == 0 {
            crate::store::hash_term(predicate)
        } else {
            crate::store::hash_term(&EncodedTerm(predicate.0.replacen("http://", "https://", 1)))
        }
    });
    predicates.sort_unstable();
    predicates
});

#[derive(Debug, thiserror::Error)]
pub enum SearchError {
    #[error("tantivy: {0}")]
    Tantivy(#[from] tantivy::TantivyError),
    #[error("query parse: {0}")]
    QueryParse(#[from] tantivy::query::QueryParserError),
    #[error("store: {0}")]
    Store(#[from] crate::store::StoreError),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("search maintenance cancelled")]
    Cancelled,
    #[error("search request timeout expired")]
    Deadline,
    #[error("search index is not bound to its durable generation state")]
    Unbound,
    #[error("search item uses {bytes} bytes, limit is {limit}")]
    ItemTooLarge { bytes: usize, limit: usize },
    #[error("search item uses {rows} source rows, limit is {limit}")]
    SourceTooLarge { rows: usize, limit: usize },
    #[error("the unreachable entities of the graph use {actual} bytes or rows, limit is {limit}")]
    ListTooLarge { actual: u64, limit: u64 },
    #[error("search index document has malformed {detail}")]
    Damaged { detail: &'static str },
}

impl SearchError {
    pub(crate) fn kind(&self) -> crate::CraqleErrorKind {
        match self {
            Self::QueryParse(_) => crate::CraqleErrorKind::InvalidInput,
            Self::Cancelled => crate::CraqleErrorKind::Cancelled,
            Self::ItemTooLarge { .. } | Self::SourceTooLarge { .. } | Self::Deadline => {
                crate::CraqleErrorKind::QueryLimit
            }
            Self::ListTooLarge { .. } => crate::CraqleErrorKind::QueryLimit,
            Self::Tantivy(_) | Self::Io(_) | Self::Unbound => crate::CraqleErrorKind::Storage,
            Self::Damaged { .. } => crate::CraqleErrorKind::CorruptDerivedData,
            Self::Store(error) => error.kind(),
        }
    }

    /// Whether only the graph at hand cannot be indexed, while others can.
    pub(crate) fn spares_others(&self) -> bool {
        matches!(
            failure_class(self),
            FailureClass::ItemPermanent | FailureClass::ItemRetryable
        )
    }
}

pub(crate) type Result<T> = std::result::Result<T, SearchError>;

#[derive(Default)]
struct QueueCursors {
    deletes: Option<QueueCursor>,
    reindexes: Option<QueueCursor>,
    subjects: Option<QueueCursor>,
    cleanup: Option<GenerationId>,
}

struct ScanSave<'a, T> {
    kind: QueueKind,
    page: &'a QueuePage<T>,
    started: bool,
}

/// One drain pass: what it may read, and what it has covered so far.
struct DrainPass<'a> {
    store: &'a GraphStore,
    bound: QueueBound,
    control: DrainControl,
    progress: DrainProgress,
    byte_limit: usize,
    advanced: bool,
    /// Whether the first page of subjects began at the front of the queue.
    from_front: Option<bool>,
}

impl DrainPass<'_> {
    /// Leaves work for the next pass that ends only when a flush covers all work up to `token`.
    fn cover_until(&mut self, token: u64) {
        if self.bound.max_token.is_some_and(|bound| token > bound) {
            self.progress.recovery = self.progress.recovery.max(Some(token));
        }
        self.progress.remaining = true;
    }
}

struct GraphWork<'a> {
    store: &'a GraphStore,
    graph: &'a GraphId,
    control: &'a DrainControl,
    byte_limit: usize,
}

struct QueueInput<'a> {
    kind: QueueKind,
    bound: &'a QueueBound,
    byte_limit: usize,
}

struct FailureInput<'a> {
    id: &'a QueueId,
    owed_from: u64,
    target: u64,
}

struct FailedItem<'a> {
    input: FailureInput<'a>,
    error: SearchError,
}

#[derive(Clone, Copy)]
enum FailureClass {
    ItemPermanent,
    ItemRetryable,
    Global,
    Rebuild,
}

/// Whole-rebuild requests; an acceptance forgets only the requests it saw.
#[derive(Default)]
struct RebuildIntent {
    requested: AtomicU64,
    accepted: AtomicU64,
}

impl RebuildIntent {
    fn request(&self) {
        self.requested.fetch_add(1, Ordering::SeqCst);
    }

    /// The newest request the store has not durably accepted yet.
    fn pending(&self) -> Option<u64> {
        let requested = self.requested.load(Ordering::SeqCst);
        (requested != self.accepted.load(Ordering::SeqCst)).then_some(requested)
    }

    fn accept(&self, seen: u64) {
        self.accepted.fetch_max(seen, Ordering::SeqCst);
    }
}

/// Damage found by readers, kept until the store durably accepts its repair.
#[derive(Default)]
struct RepairIntents {
    /// Damaged graphs with the generation each reader observed.
    graphs: BTreeMap<String, GenerationId>,
    failures: u32,
    retry_at_ms: u64,
}

/// Parts of the generations, of which a new view copies only those that changed.
const GENERATION_PARTS: usize = 1_024;

/// Shared keys keep the per-publish copy of this map free of string allocations.
#[derive(Clone)]
struct GenerationView {
    parts: Vec<Arc<HashMap<Arc<str>, GenerationId>>>,
}

impl Default for GenerationView {
    fn default() -> Self {
        let parts = vec![Arc::default(); GENERATION_PARTS];
        Self { parts }
    }
}

impl GenerationView {
    fn part_of(graph: &str) -> usize {
        let mut hasher = std::hash::DefaultHasher::new();
        std::hash::Hash::hash(graph, &mut hasher);
        (std::hash::Hasher::finish(&hasher) % GENERATION_PARTS as u64) as usize
    }

    fn get(&self, graph: &str) -> Option<GenerationId> {
        self.parts[Self::part_of(graph)].get(graph).copied()
    }

    /// Changes the generation of a graph, or does nothing if it has it already.
    fn set(&mut self, graph: &str, generation: Option<GenerationId>) {
        if self.get(graph) == generation {
            return;
        }
        let part = Arc::make_mut(&mut self.parts[Self::part_of(graph)]);
        match generation {
            Some(generation) => part.insert(Arc::from(graph), generation),
            None => part.remove(graph),
        };
    }

    /// Whether `scope` names the active generation of its graph in this index.
    fn is_active(&self, index_id: [u8; 16], scope: &[u8]) -> bool {
        let Some(graph) = scope_graph(scope) else {
            return false;
        };
        scope.starts_with(&index_id)
            && self
                .get(graph)
                .is_some_and(|generation| scope.ends_with(&generation.0.to_be_bytes()))
    }

    #[cfg(test)]
    fn from_rows(rows: Vec<GraphGeneration>) -> Self {
        let mut view = Self::default();
        view.extend(rows);
        view
    }

    #[cfg(test)]
    fn extend(&mut self, rows: Vec<GraphGeneration>) {
        for row in rows.iter().filter(|row| row.active.is_some()) {
            self.set(row.graph.as_str(), row.active);
        }
    }
}

struct SearchView {
    searcher: Searcher,
    generations: Arc<GenerationView>,
    bound: bool,
    /// Whole-index sweeps completed before this view was published.
    sweep: u64,
}

struct ManifestState {
    generations: GenerationView,
    count: u64,
    hash: [u8; 32],
    epoch: u64,
    valid: bool,
    /// Whether work up to the target is still queued.
    owed: bool,
    digest_match: bool,
}

#[cfg(test)]
struct TopRequest<'a> {
    view: &'a SearchView,
    query: &'a dyn Query,
    limit: usize,
}

pub(crate) struct AuthorizedQuery<'a> {
    pub query: &'a str,
    pub limit: usize,
    pub subject: Option<&'a str>,
    pub allows: &'a IndexedFn<'a, crate::CraqleError>,
}

pub(crate) struct FilterQuery<'a, E> {
    pub query: &'a str,
    pub limit: usize,
    pub subject: Option<&'a str>,
    pub allows: &'a IndexedFn<'a, E>,
    pub check: &'a dyn Fn() -> std::result::Result<(), E>,
    /// Optional semijoin hint; the caller retains the original RDF join when it is declined.
    pub candidates: Option<&'a CandidateSource<'a, E>>,
}

/// A ranked search's query words to expand by prefix, with its cancellation check.
struct PrefixScan<'a, E> {
    searcher: &'a Searcher,
    query: &'a str,
    check: &'a dyn Fn() -> std::result::Result<(), E>,
}

/// The documents of each segment that match a query word by prefix, at constant score.
#[derive(Clone, Debug)]
struct PrefixDocs(Arc<HashMap<SegmentId, Arc<Vec<DocId>>>>);

impl Query for PrefixDocs {
    fn weight(&self, _: EnableScoring<'_>) -> tantivy::Result<Box<dyn Weight>> {
        Ok(Box::new(self.clone()))
    }
}

impl Weight for PrefixDocs {
    fn scorer(&self, reader: &SegmentReader, boost: Score) -> tantivy::Result<Box<dyn Scorer>> {
        let docs = self
            .0
            .get(&reader.segment_id())
            .cloned()
            .unwrap_or_default();
        Ok(Box::new(SortedDocs {
            docs,
            cursor: 0,
            score: boost,
        }))
    }

    fn explain(&self, reader: &SegmentReader, doc: DocId) -> tantivy::Result<Explanation> {
        let docs = self.0.get(&reader.segment_id());
        match docs.is_some_and(|docs| docs.binary_search(&doc).is_ok()) {
            true => Ok(Explanation::new("PrefixDocs", 1.0)),
            false => Err(tantivy::TantivyError::InvalidArgument(format!(
                "document {doc} does not match a prefix"
            ))),
        }
    }
}

/// One segment's prefix matches in document order, each with the same score.
struct SortedDocs {
    docs: Arc<Vec<DocId>>,
    cursor: usize,
    score: Score,
}

/// The documents whose key begins with one of these prefixes.
#[derive(Clone, Debug)]
struct KeyedDocs {
    field: Field,
    /// Each with the generation that all its documents have, if that is known.
    prefixes: Arc<Vec<(Option<GenerationId>, Vec<u8>)>>,
}

impl KeyedDocs {
    fn new(field: Field, prefixes: Vec<Vec<u8>>) -> Box<Self> {
        let prefixes = prefixes.into_iter().map(|prefix| (None, prefix));
        let prefixes = Arc::new(prefixes.collect());
        Box::new(Self { field, prefixes })
    }

    /// The documents of subjects, given by their keys.
    fn of_subjects(field: Field, keys: Vec<(Option<GenerationId>, Vec<u8>)>) -> Box<Self> {
        let prefixes = Arc::new(keys);
        Box::new(Self { field, prefixes })
    }

    fn docs(&self, reader: &SegmentReader) -> tantivy::Result<Vec<DocId>> {
        // Graphs that are new have higher generations than all segments before them. This spares
        // looking for each of their subjects in each segment.
        let generations = reader.fast_fields().column_opt::<u64>(GENERATION_FIELD)?;
        let generations = generations
            .filter(|column| column.get_cardinality().is_full())
            .map(|column| column.min_value()..=column.max_value());
        let wanted = self.prefixes.iter().filter(|(generation, _)| {
            let known = generations.as_ref().zip(*generation);
            known.is_none_or(|(held, generation)| held.contains(&generation.0))
        });
        let index = reader.inverted_index(self.field)?;
        let mut docs = Vec::new();
        for (_, prefix) in wanted {
            let mut keys = index.terms().range().ge(prefix).into_stream()?;
            while keys.advance() && keys.key().starts_with(prefix) {
                let kind = IndexRecordOption::Basic;
                let mut found = index.read_postings_from_terminfo(keys.value(), kind)?;
                while found.doc() != TERMINATED {
                    docs.push(found.doc());
                    found.advance();
                }
            }
        }
        docs.sort_unstable();
        Ok(docs)
    }
}

impl Query for KeyedDocs {
    fn weight(&self, _: EnableScoring<'_>) -> tantivy::Result<Box<dyn Weight>> {
        Ok(Box::new(self.clone()))
    }
}

impl Weight for KeyedDocs {
    fn scorer(&self, reader: &SegmentReader, boost: Score) -> tantivy::Result<Box<dyn Scorer>> {
        Ok(Box::new(SortedDocs {
            docs: Arc::new(self.docs(reader)?),
            cursor: 0,
            score: boost,
        }))
    }

    fn explain(&self, reader: &SegmentReader, doc: DocId) -> tantivy::Result<Explanation> {
        match self.docs(reader)?.binary_search(&doc) {
            Ok(_) => Ok(Explanation::new("KeyedDocs", 1.0)),
            Err(_) => Err(TantivyError::InvalidArgument(format!(
                "document {doc} has no such key"
            ))),
        }
    }
}

impl DocSet for SortedDocs {
    fn advance(&mut self) -> DocId {
        self.cursor = (self.cursor + 1).min(self.docs.len());
        self.doc()
    }

    fn seek(&mut self, target: DocId) -> DocId {
        let rest = self.docs.get(self.cursor..).unwrap_or_default();
        self.cursor += rest.partition_point(|doc| *doc < target);
        self.doc()
    }

    fn doc(&self) -> DocId {
        self.docs.get(self.cursor).copied().unwrap_or(TERMINATED)
    }

    fn size_hint(&self) -> u32 {
        u32::try_from(self.docs.len()).unwrap_or(u32::MAX)
    }
}

impl Scorer for SortedDocs {
    fn score(&mut self) -> Score {
        self.score
    }
}

pub(crate) type CandidateSource<'a, E> =
    dyn Fn() -> std::result::Result<Option<Vec<String>>, E> + 'a;

/// One unranked collection: the pinned view and query, the document ceiling, the retained
/// bytes per document and in total, and the caller's graph filter and progress check.
struct MatchAll<'a, E> {
    view: &'a SearchView,
    query: &'a dyn Query,
    limit: usize,
    per_rank: usize,
    native_limit: usize,
    allows: &'a IndexedFn<'a, E>,
    check: &'a dyn Fn() -> std::result::Result<(), E>,
}

/// Whether a search may show a graph whose text was indexed under a policy, given as
/// [`crate::GraphPolicy::from_index`] reads it.
pub(crate) type IndexedFn<'a, E> = dyn Fn(&str, &[u8]) -> std::result::Result<bool, E> + 'a;

#[cfg(test)]
fn public_text() -> Vec<u8> {
    let policy = crate::GraphPolicy {
        public: true,
        permission_paths: Vec::new(),
    };
    policy.index_bytes()
}

/// Last small scope decoded within one immutable segment.
type ScopeCache = Option<(u64, Arc<Vec<u8>>)>;

struct PruneSegment<'a> {
    searcher: &'a Searcher,
    reader: &'a tantivy::SegmentReader,
    query: &'a dyn Query,
}

/// One scored document whose required metadata the collector decodes.
struct ActiveDoc<'a, E> {
    view: &'a SearchView,
    scopes: Option<&'a BytesColumn>,
    stable: Option<&'a BytesColumn>,
    doc: DocId,
    allows: &'a IndexedFn<'a, E>,
    scope_cache: &'a mut ScopeCache,
}

#[derive(Clone, Debug)]
struct RankedDoc {
    score: Score,
    stable: [u8; 32],
    address: DocAddress,
}

impl PartialEq for RankedDoc {
    fn eq(&self, other: &Self) -> bool {
        self.score.total_cmp(&other.score).is_eq()
            && self.stable == other.stable
            && self.address == other.address
    }
}

impl Eq for RankedDoc {}

impl PartialOrd for RankedDoc {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RankedDoc {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        other
            .score
            .total_cmp(&self.score)
            .then_with(|| self.stable.cmp(&other.stable))
            .then_with(|| self.address.cmp(&other.address))
    }
}

/// The best `limit` eligible documents, keeping one copy per logical resource.
struct TopRanked {
    ranked: BinaryHeap<RankedDoc>,
    keys: HashSet<[u8; 32]>,
    limit: usize,
}

impl TopRanked {
    fn new(limit: usize) -> Self {
        Self {
            ranked: BinaryHeap::with_capacity(limit),
            keys: HashSet::with_capacity(limit),
            limit,
        }
    }

    fn retain(&mut self, candidate: RankedDoc) {
        if self.keys.contains(&candidate.stable) {
            if self
                .ranked
                .iter()
                .find(|current| current.stable == candidate.stable)
                .is_some_and(|current| candidate < *current)
            {
                let mut values = std::mem::take(&mut self.ranked).into_vec();
                if let Some(current) = values
                    .iter_mut()
                    .find(|current| current.stable == candidate.stable)
                {
                    *current = candidate;
                }
                self.ranked = BinaryHeap::from(values);
            }
            return;
        }
        if self.ranked.len() < self.limit {
            self.keys.insert(candidate.stable);
            self.ranked.push(candidate);
        } else if self.ranked.peek().is_some_and(|worst| candidate < *worst) {
            if let Some(removed) = self.ranked.pop() {
                self.keys.remove(&removed.stable);
            }
            self.keys.insert(candidate.stable);
            self.ranked.push(candidate);
        }
    }

    /// The worst kept document of a full list.
    fn worst(&self) -> Option<&RankedDoc> {
        let full = self.ranked.len() >= self.limit;
        self.ranked.peek().filter(|_| full)
    }

    /// Scores at or below this value cannot enter; ties with the worst kept score still can.
    fn threshold(&self) -> Score {
        let worst = self.worst();
        worst.map_or(Score::NEG_INFINITY, |worst| worst.score.next_down())
    }
}

/// The sorted stable keys of one segment and where the worst kept one stands among them.
struct KeyOrder<'a> {
    /// Without it no document is excluded.
    stable: Option<&'a BytesColumn>,
    /// The worst kept key and the first ordinal behind it.
    worst: Option<([u8; 32], u64)>,
}

impl KeyOrder<'_> {
    /// Whether a scored document cannot enter the full list, told without unpacking its key.
    fn excludes(&mut self, top: &TopRanked, (doc, score): (DocId, Score)) -> bool {
        let (Some(column), Some(worst)) = (self.stable, top.worst()) else {
            return false;
        };
        match score.total_cmp(&worst.score) {
            _ if !score.is_finite() => return false,
            std::cmp::Ordering::Greater => return false,
            std::cmp::Ordering::Less => return true,
            std::cmp::Ordering::Equal => {}
        }
        if self.worst.is_none_or(|(key, _)| key != worst.stable) {
            // Whoever unpacks the documents reports a column that cannot be read.
            let behind = match column.dictionary().term_ord_or_next(worst.stable) {
                Ok(TermOrdHit::Exact(ordinal)) => ordinal + 1,
                Ok(TermOrdHit::Next(ordinal)) => ordinal,
                Err(_) => return false,
            };
            self.worst = Some((worst.stable, behind));
        }
        let ordinal = column.term_ords(doc).next();
        let behind = self.worst.map(|(_, behind)| behind);
        ordinal
            .zip(behind)
            .is_some_and(|(key, behind)| key >= behind)
    }
}

struct StageSource {
    snapshot: SearchSnapshot,
    policy: Arc<[u8]>,
    orphaned: HashSet<TermId>,
    bytes: usize,
}

/// How far a staged graph is read. It counts the same room until it is published.
#[derive(Clone)]
enum StageRead {
    Open(Arc<StageSource>),
    /// All subjects up to this last one are applied. The state of the store is let go, as the
    /// commit of the index can take long and an old state keeps the store from tidying up.
    Whole {
        last: [u8; 64],
        bytes: usize,
    },
}

impl StageRead {
    fn bytes(&self) -> usize {
        match self {
            Self::Open(source) => source.bytes,
            Self::Whole { bytes, .. } => *bytes,
        }
    }
}

/// The sources of all staged graphs and the sum of their bytes, which each further graph asks for.
#[derive(Default)]
struct StageSources {
    by_generation: HashMap<GenerationId, StageRead>,
    bytes: usize,
}

impl StageSources {
    fn insert(&mut self, generation: GenerationId, read: StageRead) {
        self.remove(&generation);
        self.bytes = self.bytes.saturating_add(read.bytes());
        self.by_generation.insert(generation, read);
    }

    fn remove(&mut self, generation: &GenerationId) {
        let read = self.by_generation.remove(generation);
        self.bytes -= read.map_or(0, |read| read.bytes());
    }

    /// How far the graph of a stored job is read, or `None` if its stage was given up.
    fn read(&self, job: &StageJob) -> Option<StageRead> {
        let read = self.by_generation.get(&job.generation)?;
        (!self.is_behind(job)).then(|| read.clone())
    }

    /// Whether the commit failed after which the job would have come to the end of its graph. The
    /// state is gone that its next documents would have to come from.
    fn is_behind(&self, job: &StageJob) -> bool {
        let read = self.by_generation.get(&job.generation);
        matches!(read, Some(StageRead::Whole { last, .. }) if job.cursor != Some(*last))
    }
}

enum StageOutcome {
    Pending(usize),
    Covered(u64),
}

/// How far one call may move a stage.
struct StageBound {
    target: u64,
    subjects: usize,
}

/// A stage step whose index changes are not committed yet.
enum StagePage {
    /// The moved job may be stored only after a commit holds these documents.
    Applied {
        job: StageJob,
        subjects: usize,
        indexed: usize,
    },
    Covered(u64),
}

/// Moved stage jobs that wait for one shared index commit.
struct StagedJobs<'a> {
    store: &'a GraphStore,
    control: &'a DrainControl,
    jobs: &'a [StageJob],
}

struct StageSubject<'a> {
    store: &'a GraphStore,
    source: &'a StageSource,
    graph: &'a GraphId,
    graph_tid: TermId,
    subject: TermId,
    generation: GenerationId,
    control: &'a DrainControl,
    byte_limit: usize,
}

struct PreparedStage {
    op: PreparedDocOp,
    rows: usize,
    bytes: usize,
}

#[derive(Debug, Clone)]
pub struct SearchHit {
    /// Graph that contained the matching subject.
    pub graph_id: String,
    /// Matching RDF subject IRI.
    pub subject_iri: String,
    /// Tantivy relevance score.
    pub score: f32,
}

/// Minimal Tantivy index containing only document identity plus aggregated text.
pub struct SearchIndex {
    index: Index,
    reader: IndexReader,
    view: RwLock<Arc<SearchView>>,
    /// Single Tantivy writer, held only for index mutation and poison recovery.
    writer: Mutex<IndexWriter>,
    /// Epoch assigned under the writer lock to every index mutation.
    write_epoch: AtomicU64,
    /// Highest write epoch committed durably and visible to readers.
    committed_epoch: AtomicU64,
    /// Serializes commits after rebuild shards and before the writer lock.
    commit_lock: Mutex<()>,
    /// Graph mutation shards precede commit and writer locks in ascending order.
    rebuild_shards: [Mutex<()>; REBUILD_SHARDS],
    /// Owed full re-derivation after writer poison or damage without a trusted graph.
    rebuild_owed: RebuildIntent,
    /// Whole-index sweeps completed, so old views cannot re-request swept damage.
    sweeps: AtomicU64,
    scan_cursors: Mutex<QueueCursors>,
    retry_now: AtomicU64,
    fair_cursor: AtomicU64,
    prepared_bytes: usize,
    work_lock: Mutex<()>,
    stage_sources: Mutex<StageSources>,
    damaged: Mutex<RepairIntents>,
    session: [u8; 16],
    #[cfg(test)]
    hooks: TestHooks,
    needs_rebuild: AtomicBool,
    index_id: [u8; 16],
    f_doc_key: Field,
    f_graph_id: Field,
    f_subject_iri: Field,
    f_all_text: Field,
    f_subject_key: Field,
    f_doc_generation: Field,
    f_generation_scope: Field,
    f_stable_key: Field,
}

/// Interleaving hooks a test arms to pin down a race. Per-index rather than
/// global so concurrent tests cannot arm each other's workers.
#[cfg(test)]
#[derive(Default)]
struct TestHooks {
    /// Makes the next indexer drain cycle panic, proving the worker survives one.
    drain_panic: AtomicBool,
    /// Pauses a rebuild between its clear and its refill.
    rebuild: StallHook,
    /// Holds a completed staged rebuild before publication.
    stage: GateHook,
    /// Holds a committed stage page before its durable cursor advances.
    page: GateHook,
    /// Holds a durable generation switch before queue acknowledgement.
    switch: GateHook,
    /// Holds committed cleanup deletes before durable acknowledgement.
    cleanup: GateHook,
    /// Pauses a commit just before the Tantivy commit it is about to run.
    commit: StallHook,
    /// Index commits run, so a test can prove work shares them.
    commits: std::sync::atomic::AtomicUsize,
    /// Fails the next commit and rolls its documents back.
    commit_failure: AtomicBool,
    /// Index searches run, so a test can prove one request runs one search.
    searches: std::sync::atomic::AtomicUsize,
    /// Stored documents decoded, so a test can bound what a page retains.
    decoded: std::sync::atomic::AtomicUsize,
    /// Every queue entry naming this graph fails, modelling a bad item.
    fail_graph: Mutex<Option<String>>,
    /// Makes that failure stop the whole pass, modelling an unreadable store row.
    fail_pass: AtomicBool,
    /// Fails the next required metadata read, modelling an index I/O error.
    metadata_io: AtomicBool,
    /// Fails the next index revision read before a whole rebuild is bound.
    revision_io: AtomicBool,
    /// Fails the next metadata column opening with this error.
    column_failure: Mutex<Option<tantivy::TantivyError>>,
    /// Forces the exhaustive collector, the oracle for pruned collection.
    exhaustive: AtomicBool,
    /// Segments collected with score pruning.
    pruned: std::sync::atomic::AtomicUsize,
    /// Time spent loading stored identities for final hits.
    hydrate_ns: AtomicU64,
    scope_decodes: AtomicU64,
    /// Parts of the next passes, whatever the number of their entries.
    parts: std::sync::atomic::AtomicUsize,
    /// Runs at the start of each pass.
    pass: Mutex<Option<Box<dyn FnMut() + Send>>>,
    /// Runs before a part takes the snapshot that it reads.
    snapshot: Mutex<Option<Box<dyn FnMut() + Send>>>,
}

#[cfg(test)]
#[derive(Default)]
struct GateState {
    armed: bool,
    entered: bool,
    released: bool,
}

#[cfg(test)]
#[derive(Default)]
struct GateHook {
    state: Mutex<GateState>,
    changed: Condvar,
}

#[cfg(test)]
impl GateHook {
    fn arm(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        *state = GateState {
            armed: true,
            entered: false,
            released: false,
        };
    }

    fn run(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if !state.armed {
            return;
        }
        state.entered = true;
        self.changed.notify_all();
        while !state.released {
            let (next, timeout) = self
                .changed
                .wait_timeout(state, std::time::Duration::from_secs(10))
                .unwrap_or_else(PoisonError::into_inner);
            state = next;
            assert!(!timeout.timed_out(), "staged rebuild was not released");
        }
        state.armed = false;
    }

    fn wait(&self) {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let (state, timeout) = self
            .changed
            .wait_timeout_while(state, std::time::Duration::from_secs(10), |state| {
                !state.entered
            })
            .unwrap_or_else(PoisonError::into_inner);
        assert!(
            state.entered && !timeout.timed_out(),
            "staged rebuild did not start"
        );
    }

    fn release(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.released = true;
        self.changed.notify_all();
    }
}

#[cfg(test)]
impl TestHooks {
    fn fail_item(&self, graph: &GraphId) -> Result<()> {
        let armed = self
            .fail_graph
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if armed.as_deref() == Some(graph.as_str()) {
            let code = match self.fail_pass.load(Ordering::SeqCst) {
                true => "search-row-unreadable",
                false => "search-diagnostics-stale",
            };
            return Err(SearchError::Store(
                crate::store::StoreError::InvalidSearchState(code),
            ));
        }
        Ok(())
    }
}

/// A one-shot pause. `run` sleeps once armed and publishes `entered` for the
/// duration, so another thread can act strictly inside the window.
#[cfg(test)]
#[derive(Default)]
struct StallHook {
    delay: Mutex<Option<std::time::Duration>>,
    entered: AtomicBool,
}

#[cfg(test)]
impl StallHook {
    fn arm(&self, delay: std::time::Duration) {
        *self.delay.lock().unwrap_or_else(PoisonError::into_inner) = Some(delay);
    }

    fn run(&self) {
        let delay = self
            .delay
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(delay) = delay {
            self.entered.store(true, Ordering::SeqCst);
            std::thread::sleep(delay);
            self.entered.store(false, Ordering::SeqCst);
        }
    }

    /// Spin until a stalling thread is inside the window. Panics rather than
    /// hanging if that thread died before entering it.
    fn wait_entered(&self) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !self.entered.load(Ordering::SeqCst) {
            assert!(
                std::time::Instant::now() < deadline,
                "stall window was never entered"
            );
            std::hint::spin_loop();
            std::thread::yield_now();
        }
    }
}

/// One document to add or replace.
struct ResourceDoc<'a> {
    graph_id: &'a str,
    subject_iri: &'a str,
    generation: GenerationId,
    all_text: Option<&'a str>,
    /// Who could read the text, as [`crate::GraphPolicy::index_bytes`] gives it.
    policy: &'a [u8],
    /// Delete any existing document key in this generation first.
    delete_existing: bool,
}

/// Full-text query restricted to an explicit set of graph IRIs.
pub struct GraphSetQuery<'a> {
    pub graphs: &'a [GraphId],
    pub query: &'a str,
    pub limit: usize,
}

/// Subject update prepared from the store without holding the writer lock.
enum PreparedDocOp {
    /// The subject is gone, orphaned, or its graph is unknown: drop it.
    Delete { doc: DocIdentity },
    /// Replace the subject's document with freshly read text.
    Upsert {
        doc: DocIdentity,
        all_text: Option<String>,
        policy: Arc<[u8]>,
    },
}

impl PreparedDocOp {
    fn identity(&self) -> &DocIdentity {
        match self {
            Self::Delete { doc } | Self::Upsert { doc, .. } => doc,
        }
    }

    /// The document to add once earlier ones with its key are removed.
    fn resource(&self) -> Option<ResourceDoc<'_>> {
        let Self::Upsert {
            doc,
            all_text,
            policy,
        } = self
        else {
            return None;
        };
        Some(ResourceDoc {
            graph_id: &doc.graph_iri,
            subject_iri: &doc.subject_iri,
            generation: doc.generation,
            all_text: all_text.as_deref(),
            policy,
            delete_existing: false,
        })
    }

    /// Retained identity and text charged against the pass byte budget.
    fn held_bytes(&self) -> usize {
        match self {
            Self::Delete { doc } => doc.graph_iri.len().saturating_add(doc.subject_iri.len()),
            Self::Upsert { doc, all_text, .. } => doc
                .graph_iri
                .len()
                .saturating_add(doc.subject_iri.len())
                .saturating_add(all_text.as_ref().map_or(0, String::len)),
        }
    }
}

struct DocIdentity {
    graph_iri: String,
    subject_iri: String,
    generation: GenerationId,
}

impl DocIdentity {
    fn key(&self) -> Vec<u8> {
        doc_key(&self.graph_iri, self.generation, &self.subject_iri)
    }
}

/// Store reads needed to prepare one subject's index update.
struct PrepareSubject<'a> {
    store: &'a GraphStore,
    graph: &'a GraphId,
    subject: TermId,
    byte_limit: usize,
    generation: GenerationId,
    control: &'a DrainControl,
}

/// Prepared updates of queued subjects, whose graphs nobody else indexes until they are applied.
#[derive(Default)]
struct SubjectPage<'a> {
    updates: Vec<(ReadyUpdate, DirtySubject)>,
    /// Whether the store holds failures of earlier passes.
    failed: bool,
    end: PageEnd,
    _guards: Vec<MutexGuard<'a, ()>>,
}

/// Where a page of queued subjects ends.
#[derive(Clone, Copy, Default)]
enum PageEnd {
    /// The queue goes on behind it.
    More,
    /// Entries that found no room lie in it, among those that are still taken off the queue.
    #[default]
    Left,
    /// It holds the last entry, if there is one.
    Last(Option<QueueCursor>),
}

/// A queued subject and the generation of its graph that gets the text.
type ReadyEntry<'a> = (&'a DirtySubject, GenerationId);

/// What one thread prepares of a pass.
#[derive(Default)]
struct PreparePart<'a> {
    waiting: VecDeque<(usize, ReadyEntry<'a>)>,
    caches: Option<StoreSyncCaches>,
    /// Bytes of the prepared texts.
    held: usize,
    /// Outcomes by the place of their entry in the pass.
    outcomes: Vec<(usize, Result<Option<ReadyUpdate>>)>,
}

/// A prepared update as the index takes it.
struct ReadyUpdate {
    /// The key of the earlier document that it replaces, with its generation.
    key: (Option<GenerationId>, Vec<u8>),
    document: Option<TantivyDocument>,
    /// Bytes charged against the pass byte budget.
    held: usize,
}

impl PreparePart<'_> {
    /// Bytes held for prepared texts, nothing while there are none.
    fn used(&self) -> usize {
        let orphans = self.caches.as_ref().map_or(0, |caches| caches.orphan_bytes);
        match self.held {
            0 => 0,
            held => held.saturating_add(orphans),
        }
    }
}

/// How many bytes a part may hold.
#[derive(Clone, Copy)]
enum PartLimit {
    /// The whole budget of the pass, until the first text is prepared.
    Oldest,
    Share(usize),
}

struct OrphanInput<'a> {
    store: &'a GraphStore,
    graph: &'a GraphId,
    graph_tid: TermId,
    byte_limit: usize,
    control: &'a DrainControl,
}

struct StoreSyncCaches {
    snapshot: SearchSnapshot,
    policies: HashMap<GraphId, Arc<[u8]>>,
    orphaned_subjects: HashMap<GraphId, HashSet<TermId>>,
    /// Graphs whose unreachable entities could not be read in this pass.
    unlisted: HashSet<GraphId>,
    orphan_bytes: usize,
    graph_terms: HashMap<GraphId, Option<TermId>>,
}

impl StoreSyncCaches {
    fn new(store: &GraphStore) -> Self {
        Self {
            snapshot: store.search_snapshot(),
            policies: HashMap::new(),
            orphaned_subjects: HashMap::new(),
            unlisted: HashSet::new(),
            orphan_bytes: 0,
            graph_terms: HashMap::new(),
        }
    }

    /// The policy of a graph in the state that its text is read from.
    fn policy(&mut self, graph: &GraphId, graph_tid: TermId) -> Result<Arc<[u8]>> {
        if let Some(policy) = self.policies.get(graph) {
            return Ok(Arc::clone(policy));
        }
        let policy = Arc::from(self.snapshot.graph_policy(graph_tid)?.index_bytes());
        self.policies.insert(graph.clone(), Arc::clone(&policy));
        Ok(policy)
    }

    fn orphaned(&mut self, input: OrphanInput<'_>) -> Result<&HashSet<TermId>> {
        if !self.orphaned_subjects.contains_key(input.graph) {
            let artifact_limit = input.byte_limit / 32;
            let scope = crate::store::OrphanScope {
                graph: input.graph_tid,
                byte_limit: artifact_limit,
                work_limit: input.byte_limit,
                control: input.control,
            };
            let orphaned = match input.store.search_orphan_ids(&self.snapshot, scope) {
                Ok(orphaned) => orphaned,
                Err(crate::store::StoreError::Cancelled) => return Err(SearchError::Cancelled),
                Err(crate::store::StoreError::LimitExceeded { limit, actual, .. }) => {
                    return Err(SearchError::ListTooLarge { actual, limit });
                }
                Err(error) => return Err(error.into()),
            };
            let bytes = STAGE_SOURCE_BYTES.saturating_add(
                orphaned
                    .len()
                    .saturating_mul(std::mem::size_of::<TermId>() * 4),
            );
            if bytes > input.byte_limit {
                return Err(SearchError::ListTooLarge {
                    actual: bytes as u64,
                    limit: input.byte_limit as u64,
                });
            }
            self.orphan_bytes = self.orphan_bytes.saturating_add(bytes);
            self.orphaned_subjects.insert(input.graph.clone(), orphaned);
        }
        Ok(self
            .orphaned_subjects
            .get(input.graph)
            .expect("orphan cache inserted"))
    }
}

fn build_schema() -> Schema {
    let mut builder = SchemaBuilder::default();
    // Names are long and mostly unique, so the index lists short hashes of them.
    builder.add_bytes_field("doc_key", INDEXED);
    builder.add_text_field("graph_id", STORED);
    builder.add_text_field("subject_iri", STORED);
    builder.add_bytes_field(SUBJECT_KEY_FIELD, INDEXED);
    builder.add_u64_field(GENERATION_FIELD, FAST | STORED);
    builder.add_bytes_field(GENERATION_SCOPE_FIELD, FAST);
    builder.add_bytes_field(STABLE_KEY_FIELD, FAST);
    builder.add_text_field(
        "all_text",
        TEXT.set_indexing_options(
            TextFieldIndexing::default()
                .set_tokenizer(ALL_TEXT_TOKENIZER)
                .set_index_option(IndexRecordOption::WithFreqsAndPositions),
        ),
    );
    builder.add_text_field(INDEX_VERSION_FIELD, STRING);
    builder.build()
}

fn schema_fields(schema: &Schema) -> tantivy::Result<SchemaFields> {
    schema.get_field(INDEX_VERSION_FIELD)?;
    Ok((
        schema.get_field("doc_key")?,
        schema.get_field("graph_id")?,
        schema.get_field("subject_iri")?,
        schema.get_field("all_text")?,
        schema.get_field(SUBJECT_KEY_FIELD)?,
        schema.get_field(GENERATION_FIELD)?,
        schema.get_field(GENERATION_SCOPE_FIELD)?,
        schema.get_field(STABLE_KEY_FIELD)?,
    ))
}

fn register_text_analyzer(index: &Index) {
    index.tokenizers().register(
        ALL_TEXT_TOKENIZER,
        TextAnalyzer::builder(SimpleTokenizer::default())
            .filter(RemoveLongFilter::limit(40))
            .filter(LowerCaser)
            .filter(AsciiFoldingFilter)
            .build(),
    );
}

fn create_index_dir(dir: &Path, schema: &Schema) -> tantivy::Result<Index> {
    std::fs::create_dir_all(dir).map_err(|e| {
        tantivy::TantivyError::SystemError(format!("failed to create index directory: {e}"))
    })?;
    let directory = IndexDirectory::open(dir)?;
    if Index::exists(&directory)? {
        return Err(TantivyError::IndexAlreadyExists);
    }
    Index::create(directory, schema.clone(), IndexSettings::default())
}

fn recreate_index_dir(dir: &Path, schema: &Schema) -> tantivy::Result<Index> {
    if dir.exists() {
        std::fs::remove_dir_all(dir).map_err(|e| {
            tantivy::TantivyError::SystemError(format!("failed to recreate index directory: {e}"))
        })?;
    }
    create_index_dir(dir, schema)
}

/// Whether an index cannot be read, so that only a rebuild helps. Failures of the machine, such
/// as a denied access or a full disk, are no damage: the index may be intact.
fn index_damaged(error: &TantivyError) -> bool {
    let unreadable = |error: &std::io::Error| {
        matches!(
            error.kind(),
            std::io::ErrorKind::InvalidData | std::io::ErrorKind::UnexpectedEof
        )
    };
    match error {
        TantivyError::DataCorruption(_) | TantivyError::IncompatibleIndex(_) => true,
        TantivyError::OpenReadError(OpenReadError::IoError { io_error, .. }) => {
            unreadable(io_error)
        }
        TantivyError::OpenReadError(_) => true,
        TantivyError::IoError(error) => unreadable(error),
        _ => false,
    }
}

/// Opens the index of `dir`, creating it when there is none. `None` means another schema.
fn open_index_dir(dir: &Path, schema: &Schema) -> tantivy::Result<Option<OpenIndex>> {
    let created = !dir.join("meta.json").exists();
    let index = if created {
        create_index_dir(dir, schema)?
    } else {
        Index::open(IndexDirectory::open(dir)?)?
    };
    if schema_fields(&index.schema()).is_err() {
        return Ok(None);
    }
    Ok(Some(OpenIndex {
        reader: index.reader()?,
        index,
        created,
    }))
}

/// Opens the index of `dir` and replaces it when it is damaged or has another schema.
fn open_or_recreate(dir: &Path, schema: &Schema) -> Result<OpenIndex> {
    // Tantivy reports damaged files with an error or a panic.
    match std::panic::catch_unwind(|| open_index_dir(dir, schema)) {
        Ok(Ok(Some(opened))) => return Ok(opened),
        Ok(Ok(None)) => {}
        Ok(Err(error)) if !index_damaged(&error) => return Err(error.into()),
        Ok(Err(error)) => tracing::warn!(%error, "search index is unreadable and is rebuilt"),
        Err(_) => tracing::warn!("search index is unreadable and is rebuilt"),
    }
    let index = recreate_index_dir(dir, schema)?;
    Ok(OpenIndex {
        reader: index.reader()?,
        index,
        created: true,
    })
}

fn load_index_id(dir: &Path) -> Result<Option<[u8; 16]>> {
    let path = dir.join(INDEX_ID_FILE);
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    Ok(bytes.try_into().ok())
}

/// Single Tantivy indexing thread avoids multi-arena RSS and segment fan-out
/// because Craqle feeds the index writer sequentially from one maintenance worker.
const SEARCH_WRITER_THREADS: usize = 1;
/// Upper cap for one Tantivy indexing thread's arena budget.
const MAX_ARENA_BYTES: usize = 32 * 1_048_576;

fn open_index_writer(index: &Index, writer_bytes: usize) -> Result<IndexWriter> {
    let arena = writer_bytes.min(MAX_ARENA_BYTES);
    Ok(index.writer_with_num_threads(SEARCH_WRITER_THREADS, arena)?)
}

impl SearchIndex {
    pub fn ensure_available(&self) -> Result<()> {
        Ok(())
    }

    /// Create or open a persistent index at the given directory path.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_budget(path, MemoryBudget::default())
    }

    pub fn open_with_budget(path: impl AsRef<Path>, budget: MemoryBudget) -> Result<Self> {
        let schema = build_schema();

        let dir = path.as_ref();
        let OpenIndex {
            index,
            reader,
            created: mut needs_rebuild,
        } = open_or_recreate(dir, &schema)?;
        let index_id = match load_index_id(dir)? {
            Some(index_id) => index_id,
            None => {
                let index_id = *uuid::Uuid::new_v4().as_bytes();
                let folder = index.directory();
                folder.atomic_write(Path::new(INDEX_ID_FILE), &index_id)?;
                folder.sync_directory()?;
                needs_rebuild = true;
                index_id
            }
        };

        register_text_analyzer(&index);
        let (
            f_doc_key,
            f_graph_id,
            f_subject_iri,
            f_all_text,
            f_subject_key,
            f_doc_generation,
            f_generation_scope,
            f_stable_key,
        ) = schema_fields(&index.schema())?;
        let generations = Arc::new(GenerationView::default());
        let view = Arc::new(SearchView {
            searcher: reader.searcher(),
            generations,
            bound: false,
            sweep: 0,
        });
        let writer_bytes = usize::try_from(budget.search_writer_bytes()).map_err(|_| {
            SearchError::ItemTooLarge {
                bytes: usize::MAX,
                limit: usize::MAX,
            }
        })?;
        let prepared_bytes = usize::try_from(budget.prepared_work_bytes()).unwrap_or(usize::MAX);
        let writer = open_index_writer(&index, writer_bytes)?;

        Ok(Self {
            index,
            reader,
            view: RwLock::new(view),
            writer: Mutex::new(writer),
            write_epoch: AtomicU64::new(0),
            committed_epoch: AtomicU64::new(0),
            commit_lock: Mutex::new(()),
            rebuild_shards: std::array::from_fn(|_| Mutex::new(())),
            rebuild_owed: RebuildIntent::default(),
            sweeps: AtomicU64::new(0),
            scan_cursors: Mutex::new(QueueCursors::default()),
            retry_now: AtomicU64::new(0),
            fair_cursor: AtomicU64::new(0),
            prepared_bytes,
            work_lock: Mutex::new(()),
            stage_sources: Mutex::default(),
            damaged: Mutex::new(RepairIntents::default()),
            session: *uuid::Uuid::new_v4().as_bytes(),
            #[cfg(test)]
            hooks: TestHooks::default(),
            needs_rebuild: AtomicBool::new(needs_rebuild),
            index_id,
            f_doc_key,
            f_graph_id,
            f_subject_iri,
            f_all_text,
            f_subject_key,
            f_doc_generation,
            f_generation_scope,
            f_stable_key,
        })
    }

    /// Create an in-memory index (useful for tests).
    pub fn open_in_memory() -> Result<Self> {
        Self::memory_with_budget(MemoryBudget::default())
    }

    pub fn memory_with_budget(budget: MemoryBudget) -> Result<Self> {
        let schema = build_schema();

        let (
            f_doc_key,
            f_graph_id,
            f_subject_iri,
            f_all_text,
            f_subject_key,
            f_doc_generation,
            f_generation_scope,
            f_stable_key,
        ) = schema_fields(&schema)?;
        let index = Index::create_in_ram(schema);
        register_text_analyzer(&index);
        let reader = index.reader()?;
        let generations = Arc::new(GenerationView::default());
        let view = Arc::new(SearchView {
            searcher: reader.searcher(),
            generations,
            bound: true,
            sweep: 0,
        });
        let writer_bytes = usize::try_from(budget.search_writer_bytes()).map_err(|_| {
            SearchError::ItemTooLarge {
                bytes: usize::MAX,
                limit: usize::MAX,
            }
        })?;
        let prepared_bytes = usize::try_from(budget.prepared_work_bytes()).unwrap_or(usize::MAX);
        let writer = index.writer(writer_bytes)?;

        Ok(Self {
            index,
            reader,
            view: RwLock::new(view),
            writer: Mutex::new(writer),
            write_epoch: AtomicU64::new(0),
            committed_epoch: AtomicU64::new(0),
            commit_lock: Mutex::new(()),
            rebuild_shards: std::array::from_fn(|_| Mutex::new(())),
            rebuild_owed: RebuildIntent::default(),
            sweeps: AtomicU64::new(0),
            scan_cursors: Mutex::new(QueueCursors::default()),
            retry_now: AtomicU64::new(0),
            fair_cursor: AtomicU64::new(0),
            prepared_bytes,
            work_lock: Mutex::new(()),
            stage_sources: Mutex::default(),
            damaged: Mutex::new(RepairIntents::default()),
            session: *uuid::Uuid::new_v4().as_bytes(),
            #[cfg(test)]
            hooks: TestHooks::default(),
            needs_rebuild: AtomicBool::new(false),
            index_id: *uuid::Uuid::new_v4().as_bytes(),
            f_doc_key,
            f_graph_id,
            f_subject_iri,
            f_all_text,
            f_subject_key,
            f_doc_generation,
            f_generation_scope,
            f_stable_key,
        })
    }

    /// Returns `true` when the on-disk index had to be created or migrated.
    pub fn needs_rebuild(&self) -> bool {
        self.needs_rebuild.load(Ordering::SeqCst)
    }

    pub(crate) fn index_id(&self) -> [u8; 16] {
        self.index_id
    }

    pub(crate) fn query_bytes(&self) -> usize {
        self.prepared_bytes / 4
    }

    pub(crate) fn check_query_bytes(&self, bytes: usize) -> crate::Result<()> {
        let limit = self.query_bytes();
        if bytes > limit {
            return Err(SearchError::ItemTooLarge { bytes, limit }.into());
        }
        Ok(())
    }

    fn pin_view(&self) -> Arc<SearchView> {
        self.view
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn publish_searcher(&self) {
        let mut published = self.view.write().unwrap_or_else(PoisonError::into_inner);
        let generations = published.generations.clone();
        let bound = published.bound;
        *published = Arc::new(SearchView {
            searcher: self.reader.searcher(),
            generations,
            bound,
            sweep: self.sweeps.load(Ordering::SeqCst),
        });
    }

    #[cfg(test)]
    fn publish_rows(&self, rows: Vec<GraphGeneration>) {
        self.publish_generations(GenerationView::from_rows(rows));
    }

    fn publish_generations(&self, generations: GenerationView) {
        let mut published = self.view.write().unwrap_or_else(PoisonError::into_inner);
        *published = Arc::new(SearchView {
            searcher: self.reader.searcher(),
            generations: Arc::new(generations),
            bound: true,
            sweep: self.sweeps.load(Ordering::SeqCst),
        });
    }

    fn set_generation(&self, graph: &str, generation: Option<GenerationId>) {
        self.set_generations([(graph, generation)]);
    }

    /// Publishes new generations of graphs in one view.
    fn set_generations<'a>(
        &self,
        changes: impl IntoIterator<Item = (&'a str, Option<GenerationId>)>,
    ) {
        let mut published = self.view.write().unwrap_or_else(PoisonError::into_inner);
        let mut generations = (*published.generations).clone();
        for (graph, generation) in changes {
            generations.set(graph, generation);
        }
        *published = Arc::new(SearchView {
            searcher: self.reader.searcher(),
            generations: Arc::new(generations),
            bound: true,
            sweep: self.sweeps.load(Ordering::SeqCst),
        });
    }

    fn active_generation(&self, graph: &str) -> Option<GenerationId> {
        self.pin_view().generations.get(graph)
    }

    fn stage_bytes(&self) -> usize {
        self.stage_sources
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .bytes
    }

    /// What one pass may hold, whatever graphs are staged beside it.
    fn work_bytes(&self) -> usize {
        self.prepared_bytes / 4
    }

    fn apply_switch(&self, switched: &GenerationSwitch) {
        self.set_generation(switched.graph.as_str(), switched.active);
    }

    pub(crate) fn bind_store(&self, store: &GraphStore) -> Result<Option<u64>> {
        let coverage = store.search_coverage()?;
        let foreign = coverage.is_none_or(|coverage| coverage.index_id != self.index_id);
        if foreign {
            self.purge_index()?;
        }
        let revision = self.index.load_metas()?.opstamp;
        let manifest = match coverage {
            Some(coverage) if !foreign && revision >= coverage.index_revision => {
                // A rebuild keeps the last active generations readable; queued
                // debt still prevents final coverage certification.
                let target = if coverage.rebuild.is_some() {
                    0
                } else {
                    coverage.covered
                };
                Some(self.load_manifest(store, target)?)
            }
            _ => None,
        };
        let manifest_valid = coverage
            .zip(manifest.as_ref())
            .is_some_and(|(coverage, manifest)| {
                manifest.valid
                    && (coverage.rebuild.is_some()
                        || (manifest.digest_match
                            && coverage.manifest_count == manifest.count
                            && coverage.manifest_hash == manifest.hash))
            });
        if manifest_valid {
            self.publish_generations(manifest.expect("manifest checked").generations);
        } else {
            self.publish_generations(GenerationView::default());
        }
        let needs_rebuild = self.needs_rebuild.load(Ordering::SeqCst)
            || coverage.is_none_or(|coverage| {
                coverage.index_id != self.index_id
                    || coverage.rebuild.is_some()
                    || revision < coverage.index_revision
                    || !manifest_valid
            });
        if !needs_rebuild {
            return Ok(None);
        }
        Ok(Some(store.bind_search_rebuild(&RebuildRequest {
            index_id: self.index_id,
            index_revision: revision,
        })?))
    }

    fn load_manifest(&self, store: &GraphStore, target: u64) -> Result<ManifestState> {
        let snapshot = store.search_manifest_snapshot()?;
        let mut generations = GenerationView::default();
        let mut hash = [0u8; 32];
        let mut count = 0u64;
        let owed = snapshot.oldest_owed()?.is_some_and(|owed| owed <= target);
        let mut valid = !owed;
        let mut after = None;
        loop {
            let page = store.scan_search_manifest(
                &snapshot,
                &ManifestScan {
                    index_id: self.index_id,
                    after,
                    row_limit: SOURCE_PAGE_ROWS,
                    byte_limit: self.prepared_bytes / 2,
                },
            )?;
            if let Some(oversized) = page.oversized {
                return Err(SearchError::ItemTooLarge {
                    bytes: oversized.bytes,
                    limit: oversized.limit,
                });
            }
            for row in page.entries {
                // The queue holds nothing that is due when this counts, so no graph may owe any.
                let lost_debt = row.source_owed.is_some_and(|owed| owed <= target)
                    || row.delete_owed.is_some_and(|owed| owed <= target);
                let missing_live = row.live
                    && row.active.is_none()
                    && row.source_owed.is_none_or(|owed| owed <= target);
                let stale_dead = !row.live
                    && row.active.is_some()
                    && row.delete_owed.is_none_or(|owed| owed <= target);
                // A graph that came or went just now is no damage while its work is on its way.
                let unsettled = row.stage_target.is_some_and(|owed| owed <= target)
                    || row.leftover
                    || missing_live
                    || stale_dead;
                if row.wrong_index
                    || lost_debt
                    || valid && unsettled && !store.search_work_follows(&row.graph, target)?
                {
                    valid = false;
                }
                if let Some(generation) = row.active {
                    let graph = row.graph.as_str();
                    let mut hasher = blake3::Hasher::new();
                    hasher.update(&(graph.len() as u64).to_be_bytes());
                    hasher.update(graph.as_bytes());
                    hasher.update(&generation.0.to_be_bytes());
                    for (current, byte) in hash.iter_mut().zip(hasher.finalize().as_bytes()) {
                        *current ^= byte;
                    }
                    count = count.saturating_add(1);
                    if row.live {
                        generations.set(graph, Some(generation));
                    }
                }
            }
            if !page.remaining {
                break;
            }
            after = page.next;
            if after.is_none() {
                return Err(SearchError::Store(
                    crate::store::StoreError::InvalidSearchState(
                        "manifest-scan-continuation-missing",
                    ),
                ));
            }
        }
        let digest = snapshot.digest(self.index_id)?;
        Ok(ManifestState {
            generations,
            count,
            hash,
            epoch: digest.epoch,
            valid,
            owed,
            digest_match: digest.count == count && digest.hash == hash,
        })
    }

    fn purge_index(&self) -> Result<()> {
        if self.reader.searcher().num_docs() == 0 {
            return Ok(());
        }
        let _serialized = self
            .commit_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let covered = {
            let mut writer = self.writer()?;
            writer.delete_all_documents()?;
            self.write_epoch.fetch_add(1, Ordering::SeqCst);
            let covered = self.write_epoch.load(Ordering::SeqCst);
            writer.commit()?;
            self.index.directory().sync_directory()?;
            covered
        };
        self.reader.reload()?;
        self.publish_generations(GenerationView::default());
        self.committed_epoch.store(covered, Ordering::SeqCst);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn coverage_target(&self, store: &GraphStore) -> Result<Option<u64>> {
        self.bind_store(store)
    }

    pub(crate) fn complete_coverage(&self, store: &GraphStore, target: u64) -> Result<()> {
        // A generation switch between manifest load and publish would reinstall the old one.
        let _work = self
            .work_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let current = store.search_coverage()?;
        let full_scan = self.needs_rebuild.load(Ordering::SeqCst)
            || current.is_none_or(|coverage| coverage.rebuild.is_some());
        let (count, hash, epoch, generations) = if full_scan {
            let manifest = self.load_manifest(store, target)?;
            // Work that joined a running stage keeps an early place, so another pass takes it.
            if manifest.owed {
                return Err(SearchError::Store(
                    crate::store::StoreError::InvalidSearchState("search-coverage-debt-remains"),
                ));
            }
            if !manifest.valid {
                return Err(SearchError::Store(
                    crate::store::StoreError::InvalidSearchState(
                        "search-generation-manifest-invalid",
                    ),
                ));
            }
            (
                manifest.count,
                manifest.hash,
                manifest.epoch,
                Some(manifest.generations),
            )
        } else {
            let digest = store.search_manifest_digest(self.index_id)?;
            (digest.count, digest.hash, digest.epoch, None)
        };
        let revision = self.index.load_metas()?.opstamp;
        if let Some(current) = current
            && current.index_id == self.index_id
            && current.covered >= target
            && current.rebuild.is_none()
            && revision >= current.index_revision
            && current.manifest_count == count
            && current.manifest_hash == hash
        {
            self.needs_rebuild.store(false, Ordering::SeqCst);
            return Ok(());
        }
        if let Some(rebuild) = current.and_then(|coverage| coverage.rebuild) {
            if target < rebuild {
                return Err(SearchError::Store(
                    crate::store::StoreError::InvalidSearchState(
                        "search-rebuild-coverage-incomplete",
                    ),
                ));
            }
            if let Some(generations) = &generations {
                self.sweep_unaddressed(store, generations)?;
            }
            store.finish_search_rebuild(&crate::search::queue::SearchCoverage {
                format: crate::search::queue::SEARCH_META_FORMAT,
                index_id: self.index_id,
                index_revision: revision,
                covered: target,
                rebuild: Some(rebuild),
                manifest_count: count,
                manifest_hash: hash,
                manifest_epoch: epoch,
            })?;
        } else {
            store.advance_search_coverage(&crate::search::queue::SearchCoverage {
                format: crate::search::queue::SEARCH_META_FORMAT,
                index_id: self.index_id,
                index_revision: revision,
                covered: target,
                rebuild: None,
                manifest_count: count,
                manifest_hash: hash,
                manifest_epoch: epoch,
            })?;
        }
        if let Some(generations) = generations {
            self.publish_generations(generations);
        }
        self.needs_rebuild.store(false, Ordering::SeqCst);
        Ok(())
    }

    /// Certifies graphs that changed while left out work keeps the certified token from moving on.
    /// Otherwise the next opening trusts no graph and builds the whole index anew.
    pub(crate) fn renew_certificate(&self, store: &GraphStore) -> Result<()> {
        let Some(coverage) = store.search_coverage()? else {
            return Ok(());
        };
        let digest = store.search_manifest_digest(self.index_id)?;
        let same = digest.count == coverage.manifest_count && digest.hash == coverage.manifest_hash;
        if same || coverage.rebuild.is_some() || coverage.index_id != self.index_id {
            return Ok(());
        }
        self.complete_coverage(store, coverage.covered)?;
        Ok(store.persist()?)
    }

    /// Deletes documents outside published and staged generations after a whole rebuild,
    /// including damage cleanup cannot address. The caller holds `work_lock`.
    fn sweep_unaddressed(&self, store: &GraphStore, active: &GenerationView) -> Result<()> {
        let generations = active.parts.iter().flat_map(|part| part.iter());
        let mut keep: Vec<_> = generations
            .map(|(graph, generation)| generation_key(graph, *generation))
            .collect();
        for (graph, generation, _) in store.staged_search_graphs(self.index_id)? {
            keep.push(generation_key(graph.as_str(), generation));
        }
        let unaddressed = BooleanQuery::new(vec![
            (Occur::Must, Box::new(AllQuery) as Box<dyn Query>),
            (Occur::MustNot, KeyedDocs::new(self.f_doc_key, keep)),
        ]);
        self.writer()?.delete_query(Box::new(unaddressed))?;
        self.write_epoch.fetch_add(1, Ordering::SeqCst);
        // Views published from here on show the swept index.
        self.sweeps.fetch_add(1, Ordering::SeqCst);
        self.commit()?;
        self.publish_searcher();
        Ok(())
    }

    fn check_cancel(&self, control: &DrainControl) -> Result<()> {
        if control.is_cancelled() {
            return Err(SearchError::Cancelled);
        }
        Ok(())
    }

    /// Makes the next indexer drain cycle panic. Test-only.
    #[cfg(test)]
    pub(crate) fn arm_drain_panic(&self) {
        self.hooks.drain_panic.store(true, Ordering::SeqCst);
    }

    /// Consumes a pending injected panic, reporting whether one was armed.
    #[cfg(test)]
    pub(crate) fn take_drain_panic(&self) -> bool {
        self.hooks.drain_panic.swap(false, Ordering::SeqCst)
    }

    /// Index commits run so far. Test-only.
    #[cfg(test)]
    pub(crate) fn commit_count(&self) -> usize {
        self.hooks.commits.load(Ordering::SeqCst)
    }

    /// Pauses the next rebuild between its clear and its refill. Test-only.
    #[cfg(test)]
    pub(crate) fn arm_rebuild_stall(&self, delay: std::time::Duration) {
        self.hooks.rebuild.arm(delay);
    }

    /// Spins until a rebuild is inside that pause. Test-only.
    #[cfg(test)]
    pub(crate) fn await_rebuild_stall(&self) {
        self.hooks.rebuild.wait_entered();
    }

    #[cfg(test)]
    fn arm_stage_gate(&self) {
        self.hooks.stage.arm();
    }

    #[cfg(test)]
    fn await_stage_gate(&self) {
        self.hooks.stage.wait();
    }

    #[cfg(test)]
    fn release_stage_gate(&self) {
        self.hooks.stage.release();
    }

    #[cfg(test)]
    fn arm_page_gate(&self) {
        self.hooks.page.arm();
    }

    #[cfg(test)]
    fn await_page_gate(&self) {
        self.hooks.page.wait();
    }

    #[cfg(test)]
    fn release_page_gate(&self) {
        self.hooks.page.release();
    }

    #[cfg(test)]
    pub(crate) fn arm_switch_gate(&self) {
        self.hooks.switch.arm();
    }

    #[cfg(test)]
    pub(crate) fn await_switch_gate(&self) {
        self.hooks.switch.wait();
    }

    #[cfg(test)]
    pub(crate) fn arm_cleanup_gate(&self) {
        self.hooks.cleanup.arm();
    }

    #[cfg(test)]
    pub(crate) fn await_cleanup_gate(&self) {
        self.hooks.cleanup.wait();
    }

    /// Lock one graph's rebuild shard. See `rebuild_shards` for the order this
    /// must be taken in.
    fn lock_graph(&self, graph_iri: &str) -> MutexGuard<'_, ()> {
        self.rebuild_shards[rebuild_shard(graph_iri)]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Lock every shard the given graphs map onto, ascending, so two callers
    /// with overlapping graph sets cannot deadlock against each other.
    fn lock_graphs<'a>(&self, graphs: impl Iterator<Item = &'a str>) -> Vec<MutexGuard<'_, ()>> {
        let mut shards: Vec<usize> = graphs.map(rebuild_shard).collect();
        shards.sort_unstable();
        shards.dedup();
        shards
            .into_iter()
            .map(|shard| {
                self.rebuild_shards[shard]
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
            })
            .collect()
    }

    /// Lock the writer and recover poisoned derived state immediately.
    fn writer(&self) -> Result<MutexGuard<'_, IndexWriter>> {
        match self.writer.lock() {
            Ok(guard) => Ok(guard),
            Err(poisoned) => self.recover_writer(poisoned.into_inner()),
        }
    }

    /// Roll back poisoned uncommitted state and retain re-derivation debt.
    fn recover_writer<'a>(
        &'a self,
        mut guard: MutexGuard<'a, IndexWriter>,
    ) -> Result<MutexGuard<'a, IndexWriter>> {
        self.rebuild_owed.request();
        guard.rollback()?;
        self.writer.clear_poison();
        Ok(guard)
    }

    /// Queue poison recovery durably and return its raised flush target.
    fn settle_poisoned_writer(
        &self,
        store: &GraphStore,
        bound: QueueBound,
    ) -> Result<(QueueBound, Option<u64>)> {
        if self.writer.is_poisoned() {
            drop(self.writer()?);
        }
        let Some(seen) = self.rebuild_owed.pending() else {
            return Ok((bound, None));
        };
        // Any failure before the durable bind leaves the request pending for the next pass.
        let revision = self.index_revision()?;
        let target = store.bind_search_rebuild(&RebuildRequest {
            index_id: self.index_id,
            index_revision: revision,
        })?;
        self.rebuild_owed.accept(seen);
        let raised = bound.max_token.map(|current| current.max(target));
        Ok((
            QueueBound {
                max_token: raised.or(bound.max_token),
                ..bound
            },
            raised,
        ))
    }

    fn index_revision(&self) -> Result<u64> {
        #[cfg(test)]
        if self.hooks.revision_io.swap(false, Ordering::SeqCst) {
            return Err(SearchError::Io(std::io::Error::other(
                "injected index metadata failure",
            )));
        }
        Ok(self.index.load_metas()?.opstamp)
    }

    fn now_ms(&self) -> u64 {
        let injected = self.retry_now.load(Ordering::SeqCst);
        if injected != 0 {
            return injected;
        }
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX)
    }

    #[cfg(test)]
    fn set_retry_now(&self, now_ms: u64) {
        self.retry_now.store(now_ms, Ordering::SeqCst);
    }

    pub(crate) fn retry_wait(&self, retry_at_ms: u64) -> std::time::Duration {
        std::time::Duration::from_millis(retry_at_ms.saturating_sub(self.now_ms()))
    }

    fn retry_failure(
        &self,
        store: &GraphStore,
        input: FailureInput<'_>,
    ) -> Result<Option<DrainFailure>> {
        let Some(mut state) = store.fts_failure(input.id)? else {
            return Ok(None);
        };
        if state.target != input.target {
            store.clear_fts_failure(input.id)?;
            return Ok(None);
        }
        if state.retry_at_ms == u64::MAX && state.id.kind == QueueKind::Reindex {
            let request = GenerationRequest {
                index_id: self.index_id,
                graph: state.id.graph.clone(),
            };
            let stage = store.search_stage(&request)?;
            state = store.quarantine_search_failure(&StageFailure {
                index_id: self.index_id,
                state: state.clone(),
                job: stage.clone(),
            })?;
            if let Some(stage) = stage {
                self.stage_sources
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&stage.generation);
            }
        }
        if state.retry_at_ms <= self.now_ms() && state.attempts < MAX_RETRY_ATTEMPTS {
            return Ok(None);
        }
        Ok(Some(drain_failure(&state, "retry deferred")))
    }

    fn record_failure(&self, store: &GraphStore, failed: FailedItem<'_>) -> Result<DrainFailure> {
        let class = failure_class(&failed.error);
        if matches!(class, FailureClass::Rebuild) {
            self.reset_writer()?;
            return Err(failed.error);
        }
        if matches!(class, FailureClass::Global) {
            return Err(failed.error);
        }
        let previous = store.fts_failure(failed.input.id)?;
        let attempts = previous
            .filter(|state| state.target == failed.input.target)
            .map_or(1, |state| state.attempts.saturating_add(1));
        let code = failure_code(&failed.error).to_string();
        let permanent =
            matches!(class, FailureClass::ItemPermanent) || attempts >= MAX_RETRY_ATTEMPTS;
        let shift = attempts.saturating_sub(1).min(16);
        let delay = RETRY_BASE_MS
            .saturating_mul(1u64 << shift)
            .min(RETRY_MAX_MS);
        let mut state = RetryState {
            id: failed.input.id.clone(),
            owed_from: failed.input.owed_from,
            target: failed.input.target,
            attempts,
            retry_at_ms: if permanent {
                u64::MAX
            } else {
                self.now_ms().saturating_add(delay)
            },
            code,
            error_kind: failed.error.kind(),
        };
        // The unreachable entities may be readable again without a change of this entry, which
        // alone would end a note.
        let unlisted = matches!(failed.error, SearchError::ListTooLarge { .. })
            || matches!(class, FailureClass::ItemRetryable);
        if permanent && unlisted && state.id.kind == QueueKind::Subject {
            return Ok(drain_failure(&state, &failed.error.to_string()));
        }
        if permanent && state.id.kind == QueueKind::Reindex {
            let request = GenerationRequest {
                index_id: self.index_id,
                graph: state.id.graph.clone(),
            };
            let stage = store.search_stage(&request)?;
            state = store.quarantine_search_failure(&StageFailure {
                index_id: self.index_id,
                state: state.clone(),
                job: stage.clone(),
            })?;
            if let Some(stage) = stage {
                self.stage_sources
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&stage.generation);
            }
        } else {
            store.set_fts_failure(&state)?;
        }
        if state.retry_at_ms == u64::MAX {
            tracing::warn!(
                graph = %state.id.graph,
                kind = ?state.id.kind,
                error = %failed.error,
                "search leaves this out until it changes"
            );
        }
        Ok(drain_failure(&state, &failed.error.to_string()))
    }

    fn reset_writer(&self) -> Result<()> {
        self.rebuild_owed.request();
        let mut writer = self.writer()?;
        writer.rollback()?;
        let committed = self.committed_epoch.load(Ordering::SeqCst);
        self.write_epoch.store(committed, Ordering::SeqCst);
        Ok(())
    }

    fn clear_failure(&self, store: &GraphStore, id: &QueueId) -> Result<()> {
        Ok(store.clear_fts_failure(id)?)
    }

    fn record_oversized(
        &self,
        store: &GraphStore,
        oversized: &OversizedEntry,
    ) -> Result<DrainFailure> {
        let input = FailureInput {
            id: &oversized.id,
            owed_from: oversized.owed_from,
            target: oversized.target,
        };
        if let Some(failure) = self.retry_failure(store, input)? {
            return Ok(failure);
        }
        let error = SearchError::ItemTooLarge {
            bytes: oversized.bytes,
            limit: self.prepared_bytes,
        };
        self.record_failure(
            store,
            FailedItem {
                input: FailureInput {
                    id: &oversized.id,
                    owed_from: oversized.owed_from,
                    target: oversized.target,
                },
                error,
            },
        )
    }

    /// Replace one graph-and-subject document of a public graph, whatever the store holds.
    #[cfg(test)]
    pub fn index_resource(
        &self,
        graph_id: &str,
        subject_iri: &str,
        all_text: Option<&str>,
    ) -> Result<()> {
        let _rebuild = self.lock_graph(graph_id);
        let generation = self.active_generation(graph_id).unwrap_or_else(|| {
            self.set_generation(graph_id, Some(DIRECT_GENERATION));
            DIRECT_GENERATION
        });
        let mut writer = self.writer()?;
        self.add_document(
            &mut writer,
            ResourceDoc {
                graph_id,
                subject_iri,
                generation,
                all_text,
                policy: &public_text(),
                delete_existing: true,
            },
        )
    }

    /// Seed a duplicate document without the normal identity replacement.
    #[cfg(test)]
    pub(crate) fn seed_duplicate(&self, graph_id: &str, subject_iri: &str) -> Result<()> {
        let _rebuild = self.lock_graph(graph_id);
        let generation = self.active_generation(graph_id).unwrap_or_else(|| {
            self.set_generation(graph_id, Some(DIRECT_GENERATION));
            DIRECT_GENERATION
        });
        let mut writer = self.writer()?;
        self.add_document(
            &mut writer,
            ResourceDoc {
                graph_id,
                subject_iri,
                generation,
                all_text: None,
                policy: &public_text(),
                delete_existing: false,
            },
        )
    }

    /// Add `doc` to the index, optionally replacing the document with the same
    /// `(graph, subject)` key first.
    fn add_document(&self, writer: &mut IndexWriter, doc: ResourceDoc<'_>) -> Result<()> {
        if doc.delete_existing {
            let key = doc_key(doc.graph_id, doc.generation, doc.subject_iri);
            writer.delete_term(Term::from_field_bytes(self.f_doc_key, &key));
        }
        writer.add_document(self.document(&doc))?;
        self.write_epoch.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    /// The indexed form of `doc`.
    fn document(&self, doc: &ResourceDoc<'_>) -> TantivyDocument {
        let key = doc_key(doc.graph_id, doc.generation, doc.subject_iri);
        let mut all_text_parts: Vec<&str> = vec![doc.graph_id, doc.subject_iri];
        if let Some(extra) = doc.all_text {
            all_text_parts.push(extra);
        }
        let all_text = all_text_parts.join(" ");

        let mut document = TantivyDocument::default();
        document.add_bytes(self.f_doc_key, &key);
        document.add_text(self.f_graph_id, doc.graph_id);
        document.add_text(self.f_subject_iri, doc.subject_iri);
        document.add_bytes(self.f_subject_key, &name_hash(doc.subject_iri));
        document.add_u64(self.f_doc_generation, doc.generation.0);
        let mut scope = generation_scope(self.index_id, doc.graph_id, doc.generation);
        let policy = [&[0], doc.policy].concat();
        scope.splice(scope.len() - 8..scope.len() - 8, policy);
        document.add_bytes(self.f_generation_scope, &scope);
        let stable = stable_hit_key(doc.graph_id, doc.subject_iri);
        document.add_bytes(self.f_stable_key, &stable);
        document.add_text(self.f_all_text, &all_text);
        document
    }

    /// Full-text search across all graphs.
    #[cfg(test)]
    pub(crate) fn search_authorized(
        &self,
        req: AuthorizedQuery<'_>,
    ) -> crate::Result<Vec<SearchHit>> {
        self.search_checked(req, &|| Ok(()))
    }

    /// Full-text search that stops with `check`'s error instead of returning partial hits.
    pub(crate) fn search_checked(
        &self,
        req: AuthorizedQuery<'_>,
        check: &dyn Fn() -> crate::Result<()>,
    ) -> crate::Result<Vec<SearchHit>> {
        self.collect_filtered(FilterQuery {
            candidates: None,
            query: req.query,
            limit: req.limit,
            subject: req.subject,
            allows: req.allows,
            check,
        })
    }

    pub(crate) fn collect_filtered<E>(
        &self,
        req: FilterQuery<'_, E>,
    ) -> std::result::Result<Vec<SearchHit>, E>
    where
        E: From<SearchError>,
    {
        self.collect_with(req, false)
    }

    /// Every eligible match without ranking, at most `limit + 1` so callers can detect
    /// more matches than they accept. Hits carry a zero score.
    pub(crate) fn collect_complete<E>(
        &self,
        req: FilterQuery<'_, E>,
    ) -> std::result::Result<Vec<SearchHit>, E>
    where
        E: From<SearchError>,
    {
        self.collect_with(req, true)
    }

    fn collect_with<E>(
        &self,
        req: FilterQuery<'_, E>,
        complete: bool,
    ) -> std::result::Result<Vec<SearchHit>, E>
    where
        E: From<SearchError>,
    {
        (req.check)()?;
        if req.limit == 0 {
            return Ok(Vec::new());
        }
        if req.query.len() > self.query_bytes() {
            return Err(E::from(SearchError::ItemTooLarge {
                bytes: req.query.len(),
                limit: self.query_bytes(),
            }));
        }
        let view = self.pin_view();
        self.check_bound(&view).map_err(E::from)?;
        let parser = QueryParser::for_index(&self.index, vec![self.f_all_text]);
        let sanitized = sanitize_query(req.query);
        let mut parsed = parser
            .parse_query(&sanitized)
            .map_err(SearchError::from)
            .map_err(E::from)?;
        // Complete matching serves SPARQL text filters, which keep whole-word semantics.
        let scan = PrefixScan {
            searcher: &view.searcher,
            query: &sanitized,
            check: req.check,
        };
        let prefixes = match complete {
            true => None,
            false => self.prefix_docs(scan)?,
        };
        if let Some(prefixes) = prefixes {
            let boosted: Box<dyn Query> = Box::new(BoostQuery::new(prefixes, PREFIX_BOOST));
            parsed = Box::new(BooleanQuery::new(vec![
                (Occur::Should, floor_exact(parsed)),
                (Occur::Should, boosted),
            ]));
        }
        let mut query: Box<dyn Query> = if let Some(subject) = req.subject {
            Box::new(BooleanQuery::new(vec![
                (Occur::Must, parsed),
                (
                    Occur::Must,
                    Box::new(TermQuery::new(
                        Term::from_field_bytes(self.f_subject_key, &name_hash(subject)),
                        IndexRecordOption::Basic,
                    )),
                ),
            ]))
        } else {
            parsed
        };
        if complete
            && let Some(prepare) = req.candidates
            && let Some(term) = query.downcast_ref::<TermQuery>()
            && view
                .searcher
                .doc_freq(term.term())
                .map_err(SearchError::from)
                .map_err(E::from)?
                > crate::MAX_SEARCH_LIMIT as u64
            && let Some(subjects) = prepare()?
        {
            (req.check)()?;
            let limit = req.limit.min(crate::MAX_SEARCH_LIMIT);
            // Postings frequency is a whole-index count that could span graphs this caller
            // cannot see, so admission relies only on the already-authorized candidate set.
            if subjects.len() <= limit
                && let Some(filter) = self.candidate_query(&view.searcher, &subjects)
            {
                query = Box::new(BooleanQuery::new(vec![
                    (Occur::Must, query),
                    (Occur::Must, filter),
                ]));
            }
        }
        let native_limit = self.query_bytes() / 2;
        let per_rank = std::mem::size_of::<RankedDoc>().saturating_add(64);
        let (mut ranked, rank_bytes) = if complete {
            self.match_all(MatchAll {
                view: &view,
                query: query.as_ref(),
                limit: req.limit.saturating_add(1),
                per_rank,
                native_limit,
                allows: req.allows,
                check: req.check,
            })?
        } else {
            let rank_bytes = req.limit.saturating_mul(per_rank);
            if rank_bytes > native_limit {
                return Err(E::from(SearchError::ItemTooLarge {
                    bytes: rank_bytes,
                    limit: native_limit,
                }));
            }
            let weight = query
                .weight(EnableScoring::enabled_from_searcher(&view.searcher))
                .map_err(SearchError::from)
                .map_err(E::from)?;
            let mut top = TopRanked::new(req.limit);
            let union = query.downcast_ref::<TermQuery>().is_none()
                && self.pruning_safe(&view.searcher, query.as_ref());
            for (segment, reader) in view.searcher.segment_readers().iter().enumerate() {
                (req.check)()?;
                let (scopes, stable) = self.metadata_columns(&view, reader).map_err(E::from)?;
                let mut scope_cache = None;
                let scale = self.pruning_scale(PruneSegment {
                    searcher: &view.searcher,
                    reader,
                    query: query.as_ref(),
                });
                let initial = top.threshold();
                let mut order = KeyOrder {
                    stable: stable.as_ref(),
                    worst: None,
                };
                #[cfg(test)]
                if self.hooks.exhaustive.load(Ordering::SeqCst) {
                    order.stable = None;
                }
                // Ineligible documents return the current threshold, so they never raise it.
                let mut offer = |doc: DocId, score: Score| {
                    (req.check)()?;
                    if reader
                        .alive_bitset()
                        .is_none_or(|alive| alive.is_alive(doc))
                        && !order.excludes(&top, (doc, score))
                        && let Some(stable) = self.active_key(ActiveDoc {
                            view: &view,
                            scopes: scopes.as_ref(),
                            stable: stable.as_ref(),
                            doc,
                            allows: req.allows,
                            scope_cache: &mut scope_cache,
                        })?
                    {
                        if !score.is_finite() {
                            return Err(E::from(SearchError::Tantivy(
                                tantivy::TantivyError::SystemError(
                                    "search produced a non-finite score".to_string(),
                                ),
                            )));
                        }
                        top.retain(RankedDoc {
                            score,
                            stable,
                            address: DocAddress::new(segment as u32, doc),
                        });
                    }
                    Ok(top.threshold())
                };
                let mut scorer = weight
                    .scorer(reader, 1.0)
                    .map_err(SearchError::from)
                    .map_err(E::from)?;
                if let Some(scale) = scale
                    && let Some(term) = query.downcast_ref::<TermQuery>().map(TermQuery::term)
                {
                    let inverted = reader
                        .inverted_index(term.field())
                        .map_err(SearchError::from)
                        .map_err(E::from)?;
                    let Some(mut blocks) = inverted
                        .read_block_postings(term, IndexRecordOption::WithFreqs)
                        .map_err(SearchError::from)
                        .map_err(E::from)?
                    else {
                        continue;
                    };
                    let norms = reader
                        .get_fieldnorms_reader(term.field())
                        .map_err(SearchError::from)
                        .map_err(E::from)?;
                    let bm25 = Bm25Weight::for_terms(&view.searcher, std::slice::from_ref(term))
                        .map_err(SearchError::from)
                        .map_err(E::from)?;
                    #[cfg(test)]
                    self.hooks.pruned.fetch_add(1, Ordering::SeqCst);
                    let mut threshold = initial;
                    while blocks.block_len() != 0 {
                        (req.check)()?;
                        let bound = blocks.block_max_score(&norms, &bm25);
                        if !bound.is_finite() || bound >= scaled_threshold(threshold, scale) {
                            for &doc in blocks.docs() {
                                if scorer.seek(doc) != doc {
                                    self.mark_damaged(&view, None);
                                    return Err(E::from(SearchError::Damaged {
                                        detail: "postings identity",
                                    }));
                                }
                                let score = scorer.score();
                                if !score.is_finite() || score > threshold {
                                    threshold = offer(doc, score)?;
                                }
                            }
                        }
                        // Public advance loads the next block, including its partial tail.
                        blocks.advance();
                    }
                    continue;
                }
                if union {
                    #[cfg(test)]
                    self.hooks.pruned.fetch_add(1, Ordering::SeqCst);
                    let mut failed = None;
                    weight
                        .for_each_pruning(initial, reader, &mut |doc, score| {
                            if failed.is_some() {
                                return Score::INFINITY;
                            }
                            offer(doc, score).unwrap_or_else(|error| {
                                failed = Some(error);
                                Score::INFINITY
                            })
                        })
                        .map_err(SearchError::from)
                        .map_err(E::from)?;
                    if let Some(error) = failed {
                        return Err(error);
                    }
                    continue;
                }
                while scorer.doc() != TERMINATED {
                    offer(scorer.doc(), scorer.score())?;
                    let _ = scorer.advance();
                }
            }
            (top.ranked.into_vec(), rank_bytes)
        };
        (req.check)()?;
        ranked.sort();
        #[cfg(test)]
        {
            self.hooks.searches.fetch_add(1, Ordering::SeqCst);
            self.hooks.decoded.fetch_add(ranked.len(), Ordering::SeqCst);
        }
        let mut retained = rank_bytes;
        let mut hits = Vec::with_capacity(ranked.len());
        #[cfg(test)]
        let hydration = std::time::Instant::now();
        for ranked in ranked {
            (req.check)()?;
            let scope = scope_at(&view, ranked.address);
            let hit = view
                .searcher
                .doc(ranked.address)
                .map_err(SearchError::from)
                .and_then(|doc| self.doc_to_hit(doc, ranked.score))
                .and_then(|hit| {
                    (stable_hit_key(&hit.graph_id, &hit.subject_iri) == ranked.stable
                        && scope.as_deref().and_then(scope_graph) == Some(hit.graph_id.as_str()))
                    .then_some(hit)
                    .ok_or(SearchError::Damaged {
                        detail: "stored identity",
                    })
                });
            // The trusted scope names the graph; a stored identity is never authority.
            let hit = hit
                .inspect_err(|_| {
                    self.mark_damaged(&view, scope.as_deref());
                })
                .map_err(E::from)?;
            retained = retained
                .saturating_add(hit.graph_id.len())
                .saturating_add(hit.subject_iri.len());
            if retained > native_limit {
                return Err(E::from(SearchError::ItemTooLarge {
                    bytes: retained,
                    limit: native_limit,
                }));
            }
            hits.push(hit);
        }
        #[cfg(test)]
        self.hooks
            .hydrate_ns
            .fetch_add(hydration.elapsed().as_nanos() as u64, Ordering::SeqCst);
        hits.sort_by(|left, right| {
            right
                .score
                .total_cmp(&left.score)
                .then_with(|| {
                    stable_hit_key(&left.graph_id, &left.subject_iri)
                        .cmp(&stable_hit_key(&right.graph_id, &right.subject_iri))
                })
                .then_with(|| left.graph_id.cmp(&right.graph_id))
                .then_with(|| left.subject_iri.cmp(&right.subject_iri))
        });
        Ok(hits)
    }

    /// Builds a subject restriction within the candidate budget. Small sets use plain term queries
    /// to avoid the FST builder and segment bitset of `TermSetQuery`.
    fn candidate_query(&self, searcher: &Searcher, subjects: &[String]) -> Option<Box<dyn Query>> {
        const SMALL_UNION: usize = 64;
        const MAX_UNION: usize = 512;
        const TERM_BYTES: usize = 2_048;

        let budget = self.query_bytes() / 4;
        if subjects.is_empty() {
            return Some(Box::new(EmptyQuery));
        }
        let term = |subject: &str| Term::from_field_bytes(self.f_subject_key, &name_hash(subject));
        let union_bytes = subjects.len().saturating_mul(TERM_BYTES);
        let set_bytes = candidate_bytes(subjects).saturating_add(bitset_bytes(searcher));
        let prefer_union =
            subjects.len() <= SMALL_UNION || (subjects.len() <= MAX_UNION && set_bytes > budget);
        if prefer_union && union_bytes <= budget {
            return Some(match subjects {
                [only] => Box::new(TermQuery::new(term(only), IndexRecordOption::Basic)),
                many => Box::new(BooleanQuery::new(
                    many.iter()
                        .map(|subject| {
                            let query = TermQuery::new(term(subject), IndexRecordOption::Basic);
                            (Occur::Should, Box::new(query) as Box<dyn Query>)
                        })
                        .collect(),
                )),
            });
        }
        (set_bytes <= budget).then(|| {
            Box::new(TermSetQuery::new(
                subjects.iter().map(|subject| term(subject)),
            )) as Box<dyn Query>
        })
    }

    /// Collects eligible documents without scoring, failing once they outgrow the budget.
    fn match_all<E>(&self, req: MatchAll<'_, E>) -> std::result::Result<(Vec<RankedDoc>, usize), E>
    where
        E: From<SearchError>,
    {
        let weight = req
            .query
            .weight(EnableScoring::disabled_from_searcher(&req.view.searcher))
            .map_err(SearchError::from)
            .map_err(E::from)?;
        let mut matched = Vec::new();
        for (segment, reader) in req.view.searcher.segment_readers().iter().enumerate() {
            (req.check)()?;
            let (scopes, stable) = self.metadata_columns(req.view, reader).map_err(E::from)?;
            let mut scope_cache = None;
            let mut scorer = weight
                .scorer(reader, 1.0)
                .map_err(SearchError::from)
                .map_err(E::from)?;
            while scorer.doc() != TERMINATED && matched.len() < req.limit {
                (req.check)()?;
                let doc = scorer.doc();
                if reader
                    .alive_bitset()
                    .is_none_or(|alive| alive.is_alive(doc))
                    && let Some(stable) = self.active_key(ActiveDoc {
                        view: req.view,
                        scopes: scopes.as_ref(),
                        stable: stable.as_ref(),
                        doc,
                        allows: req.allows,
                        scope_cache: &mut scope_cache,
                    })?
                {
                    let bytes = matched.len().saturating_add(1).saturating_mul(req.per_rank);
                    if bytes > req.native_limit {
                        return Err(E::from(SearchError::ItemTooLarge {
                            bytes,
                            limit: req.native_limit,
                        }));
                    }
                    matched.push(RankedDoc {
                        score: 0.0,
                        stable,
                        address: DocAddress::new(segment as u32, doc),
                    });
                }
                let _ = scorer.advance();
            }
        }
        let bytes = matched.len().saturating_mul(req.per_rank);
        Ok((matched, bytes))
    }

    /// Full-text search across all graphs.
    pub fn search(&self, query: &str, limit: usize) -> Result<Vec<SearchHit>> {
        let allows = |_: &str, _: &[u8]| Ok::<bool, SearchError>(true);
        let check = || Ok::<(), SearchError>(());
        self.collect_filtered(FilterQuery {
            candidates: None,
            query,
            limit,
            subject: None,
            allows: &allows,
            check: &check,
        })
    }

    /// Full-text search restricted to a single graph.
    pub fn search_in_graph(
        &self,
        graph_id: &str,
        query: &str,
        limit: usize,
    ) -> Result<Vec<SearchHit>> {
        let allows = |candidate: &str, _: &[u8]| Ok::<bool, SearchError>(candidate == graph_id);
        let check = || Ok::<(), SearchError>(());
        self.collect_filtered(FilterQuery {
            candidates: None,
            query,
            limit,
            subject: None,
            allows: &allows,
            check: &check,
        })
    }

    /// Search one top-k collection restricted to an already authorized graph set.
    pub fn search_in_graphs(&self, req: GraphSetQuery<'_>) -> Result<Vec<SearchHit>> {
        if req.graphs.is_empty() {
            return Ok(Vec::new());
        }
        let allows = |candidate: &str, _: &[u8]| {
            Ok::<bool, SearchError>(req.graphs.iter().any(|graph| graph.as_str() == candidate))
        };
        let check = || Ok::<(), SearchError>(());
        self.collect_filtered(FilterQuery {
            candidates: None,
            query: req.query,
            limit: req.limit,
            subject: None,
            allows: &allows,
            check: &check,
        })
    }

    #[cfg(test)]
    fn collect_top_docs(&self, req: TopRequest<'_>) -> Result<Vec<SearchHit>> {
        let generations = req.view.generations.clone();
        let index_id = self.index_id;
        let collector = BytesFilterCollector::new(
            GENERATION_SCOPE_FIELD.to_string(),
            move |scope: &[u8]| generations.is_active(index_id, scope),
            TopDocs::with_limit(req.limit).order_by_score(),
        );
        let top_docs = req.view.searcher.search(req.query, &collector)?;
        #[cfg(test)]
        {
            self.hooks.searches.fetch_add(1, Ordering::SeqCst);
            self.hooks
                .decoded
                .fetch_add(top_docs.len(), Ordering::SeqCst);
        }
        let mut hits = Vec::with_capacity(top_docs.len());
        for (score, doc_address) in top_docs {
            let doc: TantivyDocument = req.view.searcher.doc(doc_address)?;
            hits.push(self.doc_to_hit(doc, score)?);
        }
        Ok(hits)
    }

    fn check_bound(&self, view: &SearchView) -> Result<()> {
        if !view.bound {
            return Err(SearchError::Unbound);
        }
        Ok(())
    }

    /// Commit every preceding write and reload the reader before returning.
    pub fn commit(&self) -> Result<()> {
        let target = self.write_epoch.load(Ordering::SeqCst);
        if self.committed_epoch.load(Ordering::SeqCst) >= target {
            return Ok(());
        }

        let _serialized = self
            .commit_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        // A commit that finished while we queued may already cover us.
        if self.committed_epoch.load(Ordering::SeqCst) >= target {
            return Ok(());
        }

        #[cfg(test)]
        {
            self.hooks.commit.run();
            self.hooks.commits.fetch_add(1, Ordering::SeqCst);
            if self.hooks.commit_failure.swap(false, Ordering::SeqCst) {
                self.reset_writer()?;
                return Err(SearchError::Damaged { detail: "commit" });
            }
        }

        // Every epoch bump happens under the writer lock, so nothing can slip
        // in between reading the epoch and committing it.
        let committed = {
            let mut writer = self.writer()?;
            let covered = self.write_epoch.load(Ordering::SeqCst);
            // Tantivy replaces its commit file last, and only a later folder sync keeps that.
            writer
                .commit()
                .and_then(|_| Ok(self.index.directory().sync_directory()?))
                .map(|()| covered)
        };
        let covered = match committed {
            Ok(covered) => covered,
            Err(error) => {
                self.reset_writer()?;
                return Err(error.into());
            }
        };
        if let Err(error) = self.reader.reload() {
            self.reset_writer()?;
            return Err(error.into());
        }
        self.publish_searcher();
        self.committed_epoch.store(covered, Ordering::SeqCst);
        Ok(())
    }

    /// Drain every queue class, committing before acknowledgement.
    /// Returns only the acknowledged count; [`Self::drain_queues`] retains detail.
    #[cfg(test)]
    pub(crate) fn process_queued_updates(
        &self,
        store: &GraphStore,
        bound: QueueBound,
    ) -> Result<usize> {
        Ok(self
            .drain_queues(
                store,
                DrainRequest {
                    bound,
                    control: DrainControl::default(),
                },
            )?
            .covered)
    }

    pub(crate) fn drain_queues(
        &self,
        store: &GraphStore,
        mut request: DrainRequest,
    ) -> Result<DrainProgress> {
        let _work = self
            .work_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        #[cfg(test)]
        if let Some(hook) = self.hooks.pass.lock().unwrap().as_mut() {
            hook();
        }
        let coverage = store.search_coverage()?;
        if coverage.is_some_and(|coverage| coverage.rebuild.is_some())
            && !store.has_search_failures()?
        {
            // A rebuild that can end does so sooner when no pass takes in what came after it began.
            request.control.overlap = None;
        }
        if !self.pin_view().bound
            || coverage.is_none_or(|coverage| coverage.index_id != self.index_id)
        {
            self.bind_store(store)?;
        }
        self.check_cancel(&request.control)?;
        let (bound, recovery) = self.settle_poisoned_writer(store, request.bound)?;
        if bound.chunk == 0 {
            return Ok(DrainProgress {
                recovery,
                remaining: true,
                ..DrainProgress::default()
            });
        }
        let quotas = self.drain_quotas(bound.chunk);
        let mut pass = DrainPass {
            store,
            control: request.control,
            bound: QueueBound { chunk: 0, ..bound },
            progress: DrainProgress {
                recovery,
                ..DrainProgress::default()
            },
            byte_limit: self.work_bytes(),
            advanced: false,
            from_front: None,
        };

        pass.byte_limit = self.work_bytes();
        pass.bound.chunk = quotas[1];
        self.drain_deleted_graphs(&mut pass)?;
        pass.byte_limit = self.work_bytes();
        pass.bound.chunk = quotas[2];
        self.drain_rebuilt_graphs(&mut pass)?;
        pass.byte_limit = self.work_bytes();
        // Subjects come in numbers and get the share of the graphs above when none of those waits.
        let idle = pass.progress.covered == 0 && pass.progress.failures.is_empty();
        let spare = if idle && !pass.advanced {
            quotas[1] + quotas[2]
        } else {
            0
        };
        pass.bound.chunk = quotas[3] + spare;
        self.drain_dirty_subjects(&mut pass)?;
        pass.byte_limit = self.work_bytes();
        pass.bound.chunk = quotas[4];
        self.drain_cleanup(&mut pass)?;
        pass.byte_limit = self.work_bytes();
        pass.bound.chunk = quotas[0];
        // All graphs at once, since those that are created later would move the target of a rebuild.
        while self.queue_rebuild(&mut pass)? {
            self.check_cancel(&pass.control)?;
        }
        // Durable failures are reported after independent bounded work drains;
        // otherwise one bad item can hide a healthy inactive generation.
        if pass.progress.remaining && (pass.progress.covered != 0 || pass.advanced) {
            pass.progress
                .failures
                .retain(|failure| failure.retry_at_ms == 0);
        }
        Ok(pass.progress)
    }

    fn drain_quotas(&self, chunk: usize) -> [usize; 5] {
        let mut quotas = [chunk / 5; 5];
        let start = (self.fair_cursor.fetch_add(1, Ordering::SeqCst) % 5) as usize;
        for offset in 0..(chunk % 5) {
            quotas[(start + offset) % 5] += 1;
        }
        quotas
    }

    /// Queues the next graphs of a rebuild, and says whether more are left.
    fn queue_rebuild(&self, pass: &mut DrainPass<'_>) -> Result<bool> {
        let Some(coverage) = pass.store.search_coverage()? else {
            return Ok(false);
        };
        if coverage.index_id != self.index_id || coverage.rebuild.is_none() {
            return Ok(false);
        }
        let page = pass.store.queue_search_rebuild(&RebuildScan {
            index_id: self.index_id,
            row_limit: pass.bound.chunk,
            byte_limit: pass.byte_limit,
        })?;
        pass.progress.rows_read = pass.progress.rows_read.saturating_add(page.rows);
        pass.advanced |= page.rows != 0;
        pass.progress.queue_bytes = pass.progress.queue_bytes.saturating_add(page.bytes);
        pass.progress.remaining |= page.remaining;
        let target = pass
            .bound
            .max_token
            .map_or(page.target, |current| current.max(page.target));
        pass.bound.max_token = Some(target);
        pass.progress.recovery = Some(
            pass.progress
                .recovery
                .map_or(target, |current| current.max(target)),
        );
        if let Some(oversized) = page.oversized {
            return Err(SearchError::ItemTooLarge {
                bytes: oversized.bytes,
                limit: oversized.limit,
            });
        }
        Ok(page.remaining)
    }

    fn drain_cleanup(&self, pass: &mut DrainPass<'_>) -> Result<()> {
        let after = self
            .scan_cursors
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .cleanup;
        let page = pass.store.scan_search_cleanup(&CleanupScan {
            after,
            row_limit: pass.bound.chunk,
            byte_limit: pass.byte_limit,
        })?;
        self.scan_cursors
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .cleanup = page.remaining.then_some(page.next).flatten();
        pass.progress.rows_read = pass.progress.rows_read.saturating_add(page.rows);
        pass.progress.queue_bytes = pass.progress.queue_bytes.saturating_add(page.bytes);
        pass.progress.remaining |= page.remaining;
        if let Some(oversized) = page.oversized {
            pass.progress.cleanup_failures.push(CleanupFailure {
                generation: oversized.generation,
                bytes: oversized.bytes,
                limit: oversized.limit,
            });
        }
        if page.entries.is_empty() {
            return Ok(());
        }
        {
            let writer = self.writer()?;
            for job in &page.entries {
                self.check_cancel(&pass.control)?;
                let key = generation_key(job.graph.as_str(), job.generation);
                writer.delete_query(KeyedDocs::new(self.f_doc_key, vec![key]))?;
                self.write_epoch.fetch_add(1, Ordering::SeqCst);
            }
        }
        self.commit()?;
        #[cfg(test)]
        self.hooks.cleanup.run();
        pass.store.ack_search_cleanup(&page.entries)?;
        Ok(())
    }

    fn queue_scan(&self, input: QueueInput<'_>) -> QueueScan {
        let cursors = self
            .scan_cursors
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let cursor = match input.kind {
            QueueKind::Delete => cursors.deletes,
            QueueKind::Reindex => cursors.reindexes,
            QueueKind::Subject => cursors.subjects,
        };
        let after = cursor.filter(|cursor| {
            input
                .bound
                .max_token
                .is_none_or(|max_token| cursor.token <= max_token)
        });
        QueueScan {
            max_token: input.bound.max_token,
            after,
            row_limit: input.bound.chunk,
            byte_limit: input.byte_limit,
        }
    }

    fn save_scan<T>(&self, save: ScanSave<'_, T>) -> bool {
        let mut cursors = self
            .scan_cursors
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let next = save.page.remaining.then_some(save.page.next).flatten();
        match save.kind {
            QueueKind::Delete => cursors.deletes = next,
            QueueKind::Reindex => cursors.reindexes = next,
            QueueKind::Subject => cursors.subjects = next,
        }
        !save.page.remaining && save.started
    }

    /// Lets the next pass begin with this entry.
    fn leave_from(&self, entry: &DirtySubject) {
        let before = QueueCursor {
            token: entry.tokens.oldest.saturating_sub(1),
            kind: QueueKind::Subject,
            graph: TermId(u128::MAX),
            subject: Some(TermId(u128::MAX)),
        };
        let cursors = self.scan_cursors.lock();
        cursors.unwrap_or_else(PoisonError::into_inner).subjects = Some(before);
    }

    /// Settle the graphs whose search documents a removal invalidated.
    fn drain_deleted_graphs(&self, pass: &mut DrainPass<'_>) -> Result<()> {
        let scan = self.queue_scan(QueueInput {
            kind: QueueKind::Delete,
            bound: &pass.bound,
            byte_limit: pass.byte_limit,
        });
        let started = scan.after.is_some();
        let page = pass.store.scan_fts_deletes(&scan)?;
        pass.progress.remaining |= self.save_scan(ScanSave {
            kind: QueueKind::Delete,
            page: &page,
            started,
        });
        pass.progress.rows_read = pass.progress.rows_read.saturating_add(page.rows);
        pass.progress.queue_bytes = pass.progress.queue_bytes.saturating_add(page.bytes);
        pass.progress.remaining |= page.remaining;
        if let Some(id) = page.oversized.as_ref() {
            pass.progress
                .failures
                .push(self.record_oversized(pass.store, id)?);
        }
        if page.entries.is_empty() {
            return Ok(());
        }

        let mut covered = Vec::with_capacity(page.entries.len());
        for entry in &page.entries {
            self.check_cancel(&pass.control)?;
            let id = graph_queue_id(QueueKind::Delete, &entry.graph);
            let input = FailureInput {
                id: &id,
                owed_from: entry.tokens.oldest,
                target: entry.tokens.latest,
            };
            if let Some(failure) = self.retry_failure(pass.store, input)? {
                pass.progress.failures.push(failure);
                continue;
            }
            match self.settle_deleted_graph(
                GraphWork {
                    store: pass.store,
                    graph: &entry.graph,
                    control: &pass.control,
                    byte_limit: pass.byte_limit,
                },
                entry.tokens.latest,
            ) {
                Ok(StageOutcome::Covered(target)) => {
                    self.clear_failure(pass.store, &id)?;
                    let mut settled = entry.clone();
                    settled.tokens.latest = target;
                    covered.push(settled);
                }
                Ok(StageOutcome::Pending(_)) => {
                    pass.advanced = true;
                    pass.progress.remaining = true;
                }
                Err(error) if matches!(error, SearchError::Cancelled) => return Err(error),
                Err(error) => {
                    let input = FailureInput {
                        id: &id,
                        owed_from: entry.tokens.oldest,
                        target: entry.tokens.latest,
                    };
                    pass.progress
                        .failures
                        .push(self.record_failure(pass.store, FailedItem { input, error })?);
                }
            }
        }
        if covered.is_empty() {
            return Ok(());
        }

        self.commit()?;
        pass.store.acknowledge_deleted(&covered)?;
        pass.store.acknowledge_deletes(&covered)?;
        pass.progress.covered += covered.len();
        Ok(())
    }

    /// Drop or re-derive one graph whose removal was queued. The caller commits a removal.
    fn settle_deleted_graph(&self, work: GraphWork<'_>, target: u64) -> Result<StageOutcome> {
        #[cfg(test)]
        self.hooks.fail_item(work.graph)?;
        self.check_cancel(work.control)?;
        // Taken before the probe: read outside the shard, the answer can
        // already be stale by the time its branch runs.
        let _rebuild = self.lock_graph(work.graph.as_str());
        if work.store.contains_graph(work.graph)? {
            return self.stage_graph(work, target);
        } else {
            let request = GenerationRequest {
                index_id: self.index_id,
                graph: work.graph.clone(),
            };
            let stage = work.store.search_stage(&request)?;
            let switched =
                work.store
                    .delete_search_graph(&crate::search::queue::DeleteGeneration {
                        index_id: self.index_id,
                        graph: work.graph.clone(),
                        covered: target,
                    })?;
            if let Some(stage) = stage {
                self.stage_sources
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&stage.generation);
            }
            self.apply_switch(&switched);
            self.delete_documents_locked(work.graph.as_str())?;
        }
        Ok(StageOutcome::Covered(target))
    }

    /// Re-derive the graphs queued for a whole-graph rebuild.
    fn drain_rebuilt_graphs(&self, pass: &mut DrainPass<'_>) -> Result<()> {
        let scan = self.queue_scan(QueueInput {
            kind: QueueKind::Reindex,
            bound: &pass.bound,
            byte_limit: pass.byte_limit / 2,
        });
        let started = scan.after.is_some();
        let page = pass.store.scan_fts_reindexes(&scan)?;
        pass.progress.remaining |= self.save_scan(ScanSave {
            kind: QueueKind::Reindex,
            page: &page,
            started,
        });
        pass.progress.rows_read = pass.progress.rows_read.saturating_add(page.rows);
        pass.progress.queue_bytes = pass.progress.queue_bytes.saturating_add(page.bytes);
        pass.progress.remaining |= page.remaining;
        if let Some(id) = page.oversized.as_ref() {
            pass.progress
                .failures
                .push(self.record_oversized(pass.store, id)?);
        }
        if page.entries.is_empty() {
            return Ok(());
        }

        let mut waits = false;
        let mut covered = Vec::with_capacity(page.entries.len());
        let mut jobs = Vec::new();
        let mut stopped = None;
        let mut budget = pass.bound.chunk;
        for entry in &page.entries {
            self.check_cancel(&pass.control)?;
            let id = graph_queue_id(QueueKind::Reindex, &entry.graph);
            let input = FailureInput {
                id: &id,
                owed_from: entry.tokens.oldest,
                target: entry.tokens.latest,
            };
            if let Some(failure) = self.retry_failure(pass.store, input)? {
                pass.progress.failures.push(failure);
                continue;
            }
            // Staged graphs hold their sources until they are done, so new ones wait for room.
            if self.stage_bytes() > self.prepared_bytes / 2 {
                let request = GenerationRequest {
                    index_id: self.index_id,
                    graph: entry.graph.clone(),
                };
                if pass.store.search_stage(&request)?.is_none() {
                    waits = true;
                    pass.progress.remaining = true;
                    continue;
                }
            }
            match self.rebuild_queued_graph(
                GraphWork {
                    store: pass.store,
                    graph: &entry.graph,
                    control: &pass.control,
                    byte_limit: pass.byte_limit,
                },
                StageBound {
                    target: entry.tokens.latest,
                    subjects: budget.clamp(1, STAGE_PAGE_SUBJECTS),
                },
            ) {
                Ok(StagePage::Covered(target)) => {
                    self.clear_failure(pass.store, &id)?;
                    let mut settled = entry.clone();
                    settled.tokens.latest = target;
                    covered.push(settled);
                }
                Ok(StagePage::Applied { job, subjects, .. }) => {
                    budget = budget.saturating_sub(subjects);
                    jobs.push(job);
                    pass.advanced = true;
                    pass.progress.remaining = true;
                }
                Err(error) if matches!(error, SearchError::Cancelled) => return Err(error),
                Err(error) => {
                    let input = FailureInput {
                        id: &id,
                        owed_from: entry.tokens.oldest,
                        target: entry.tokens.latest,
                    };
                    let rolled_back = matches!(failure_class(&error), FailureClass::Rebuild);
                    match self.record_failure(pass.store, FailedItem { input, error }) {
                        Ok(failure) => pass.progress.failures.push(failure),
                        Err(error) if rolled_back => return Err(error),
                        // One unreadable graph must not discard what the others staged.
                        Err(error) => {
                            stopped = Some(error);
                            break;
                        }
                    }
                }
            }
        }
        // The graphs that hold the room may be due only later. One that is deleted for good gives
        // its room back at once, and its deletion stays in the queue.
        if waits && covered.is_empty() && !pass.advanced {
            let mut last = 0;
            for (graph, generation, due) in pass.store.staged_search_graphs(self.index_id)? {
                if pass.store.graph_tombstoned(&graph)? {
                    self.stage_sources
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .remove(&generation);
                } else {
                    last = last.max(due);
                }
            }
            pass.cover_until(last);
        }
        self.commit_stages(StagedJobs {
            store: pass.store,
            control: &pass.control,
            jobs: &jobs,
        })?;
        if let Some(error) = stopped {
            return Err(error);
        }
        if covered.is_empty() {
            return Ok(());
        }

        pass.store.acknowledge_reindexed(&covered)?;
        pass.store.acknowledge_reindex(&covered)?;
        pass.progress.covered += covered.len();
        Ok(())
    }

    /// Re-derive one queued graph, unless it has since been removed. The caller commits.
    fn rebuild_queued_graph(&self, work: GraphWork<'_>, bound: StageBound) -> Result<StagePage> {
        #[cfg(test)]
        self.hooks.fail_item(work.graph)?;
        self.check_cancel(work.control)?;
        // A graph removed after its rebuild was queued stays removed: a scan
        // that ran anyway would republish documents for a deleted graph.
        if !work.store.contains_graph(work.graph)? {
            let _rebuild = self.lock_graph(work.graph.as_str());
            let request = GenerationRequest {
                index_id: self.index_id,
                graph: work.graph.clone(),
            };
            let stage = work.store.search_stage(&request)?;
            let switched =
                work.store
                    .delete_search_graph(&crate::search::queue::DeleteGeneration {
                        index_id: self.index_id,
                        graph: work.graph.clone(),
                        covered: bound.target,
                    })?;
            if let Some(stage) = stage {
                self.stage_sources
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&stage.generation);
            }
            self.apply_switch(&switched);
            self.delete_documents_locked(work.graph.as_str())?;
            return Ok(StagePage::Covered(bound.target));
        }
        let _rebuild = self.lock_graph(work.graph.as_str());
        self.stage_page(&work, bound)
    }

    /// Apply the queued per-subject updates, page by page. The next page may begin while the last
    /// one is committed and taken off the queue.
    fn drain_dirty_subjects(&self, pass: &mut DrainPass<'_>) -> Result<()> {
        let store = pass.store;
        let mut begun = Instant::now();
        let mut page = self.prepare_page(pass)?;
        for number in 1..=SUBJECT_PAGES {
            let end = page.end;
            let covered = self.apply_page(pass, page)?;
            let next = std::thread::scope(|scope| {
                let (settled, running) = mpsc::channel::<()>();
                let settling = scope.spawn(|| {
                    let _settled = settled;
                    self.settle_subjects(store, &covered)
                });
                let follows =
                    number < SUBJECT_PAGES && self.page_follows(pass, (end, begun, running));
                begun = Instant::now();
                let next = follows.then(|| self.prepare_page(pass));
                let outcome = settling.join();
                outcome.unwrap_or_else(|panic| std::panic::resume_unwind(panic))?;
                next.transpose()
            })?;
            pass.progress.covered += covered.len();
            match next {
                Some(next) => page = next,
                None => break,
            }
        }
        Ok(())
    }

    /// Whether the next page begins while the last one, which ended at `end`, is settled.
    fn page_follows(
        &self,
        pass: &mut DrainPass<'_>,
        (end, begun, running): (PageEnd, Instant, mpsc::Receiver<()>),
    ) -> bool {
        let last = match end {
            PageEnd::More => return true,
            PageEnd::Left => return false,
            PageEnd::Last(last) => last,
        };
        let Some(limit) = pass.control.overlap else {
            return false;
        };
        let wait = limit.saturating_sub(begun.elapsed());
        if running.recv_timeout(wait) != Err(mpsc::RecvTimeoutError::Timeout) {
            return false;
        }
        // The page takes so long that what came since begins behind its last entry.
        let queued = pass.store.queued_token();
        pass.bound.max_token = pass.bound.max_token.map(|token| token.max(queued));
        let cursors = self.scan_cursors.lock();
        cursors.unwrap_or_else(PoisonError::into_inner).subjects = last;
        true
    }

    /// Commits the index and only then takes the entries off the queue.
    fn settle_subjects(&self, store: &GraphStore, covered: &[DirtySubject]) -> Result<()> {
        if covered.is_empty() {
            return Ok(());
        }
        self.commit()?;
        Ok(store.acknowledge_fts_queue(covered)?)
    }

    /// Reads the next page of queued subjects and prepares their updates.
    fn prepare_page<'a>(&'a self, pass: &mut DrainPass<'_>) -> Result<SubjectPage<'a>> {
        let scan = self.queue_scan(QueueInput {
            kind: QueueKind::Subject,
            bound: &pass.bound,
            byte_limit: pass.byte_limit / 2,
        });
        let started = scan.after.is_some();
        let page = pass.store.scan_fts_subjects(&scan)?;
        let wrapped = self.save_scan(ScanSave {
            kind: QueueKind::Subject,
            page: &page,
            started,
        });
        // Pages that go on from the front of the queue leave nothing behind them.
        let from_front = *pass.from_front.get_or_insert(!started);
        pass.progress.remaining |= wrapped && !from_front;
        pass.progress.rows_read = pass.progress.rows_read.saturating_add(page.rows);
        pass.progress.queue_bytes = pass.progress.queue_bytes.saturating_add(page.bytes);
        pass.progress.remaining |= page.remaining;
        if let Some(id) = page.oversized.as_ref() {
            pass.progress
                .failures
                .push(self.record_oversized(pass.store, id)?);
        }
        if page.entries.is_empty() {
            return Ok(SubjectPage::default());
        }

        // Hold graph shards across read and apply so rebuild cannot straddle them.
        let rebuild_guards =
            self.lock_graphs(page.entries.iter().map(|entry| entry.graph.as_str()));

        // Phase 1: read every update from the store with NO writer lock held,
        // stopping once the prepared text reaches the pass budget.
        let mut seen = HashSet::with_capacity(page.entries.len());
        let rebuild_pending = pass.store.search_coverage()?.is_none_or(|coverage| {
            coverage.index_id != self.index_id || coverage.rebuild.is_some()
        });
        // Once a rebuild has listed all graphs, one that does not wait as a whole came later, so all
        // of its texts are in the queue.
        let waiting = match rebuild_pending && pass.store.rebuild_listed(self.index_id)? {
            true => Some(pass.store.waiting_graphs(&page.entries)?),
            false => None,
        };
        let owed = |graph| {
            waiting
                .as_ref()
                .is_none_or(|waiting| waiting.contains(graph))
        };
        // Nobody else notes a failure or stages one of these graphs while they are locked.
        let failed = pass.store.has_search_failures()?;
        let staged = pass.store.has_search_stages()?;
        let mut ready = Vec::with_capacity(page.entries.len());
        for entry in &page.entries {
            self.check_cancel(&pass.control)?;
            if !seen.insert((&entry.graph, entry.subject)) {
                pass.progress.remaining = true;
                continue;
            }
            if failed {
                let input = FailureInput {
                    id: &subject_queue_id(&entry.graph, entry.subject),
                    owed_from: entry.tokens.oldest,
                    target: entry.tokens.latest,
                };
                if let Some(failure) = self.retry_failure(pass.store, input)? {
                    pass.progress.failures.push(failure);
                    continue;
                }
            }
            if staged {
                let request = GenerationRequest {
                    index_id: self.index_id,
                    graph: entry.graph.clone(),
                };
                if let Some(stage) = pass.store.search_stage(&request)? {
                    // The stage may have begun after the flush, which then covers it too.
                    let due = pass.store.search_stage_due(&stage)?;
                    pass.cover_until(due);
                    continue;
                }
            }
            if rebuild_pending
                && self.active_generation(entry.graph.as_str()).is_none()
                && owed(&entry.graph)
            {
                let (recovery, queued) =
                    (pass.store).reindex_since(&entry.graph, entry.tokens.oldest)?;
                pass.progress.recovery = Some(
                    pass.progress
                        .recovery
                        .map_or(recovery, |current| current.max(recovery)),
                );
                pass.advanced |= queued;
                pass.progress.remaining = true;
                continue;
            }
            ready.push(entry);
        }
        let graphs: HashSet<&GraphId> = ready.iter().map(|entry| &entry.graph).collect();
        let graphs: Vec<GraphId> = graphs.into_iter().cloned().collect();
        let switches = (pass.store).ensure_search_generations(self.index_id, &graphs)?;
        let changes = switches.iter();
        self.set_generations(changes.map(|switch| (switch.graph.as_str(), switch.active)));
        let generations = switches.into_iter();
        let generations: HashMap<_, _> = generations
            .map(|switched| (switched.graph, switched.active))
            .collect();
        let mut wanted = Vec::with_capacity(ready.len());
        let mut deleted = Vec::new();
        for entry in ready {
            match generations.get(&entry.graph).copied().flatten() {
                Some(generation) => wanted.push((entry, generation)),
                // Deleted after this pass read the entry, and the deletion removes its texts.
                None if pass.store.graph_tombstoned(&entry.graph)? => deleted.push(entry.clone()),
                None => {
                    let graph = entry.graph.to_string();
                    return Err(crate::store::StoreError::GraphNotFound(graph).into());
                }
            }
        }
        pass.store.acknowledge_fts_queue(&deleted)?;
        pass.progress.covered += deleted.len();
        let limit = pass.byte_limit.saturating_sub(page.bytes);
        let outcomes = self.prepare_entries(pass, (&wanted, limit))?;
        let mut updates = Vec::with_capacity(wanted.len());
        let mut left = false;
        for ((entry, _), outcome) in wanted.into_iter().zip(outcomes) {
            match outcome {
                Some(Ok(update)) => updates.extend(update.map(|update| (update, entry.clone()))),
                Some(Err(error)) => self.fail_subject(pass, (entry, error))?,
                // What this pass had no room for stays queued. Acknowledging it would drop its
                // update permanently.
                None if !left => {
                    self.leave_from(entry);
                    pass.progress.remaining = true;
                    left = true;
                }
                None => {}
            }
        }

        Ok(SubjectPage {
            updates,
            failed,
            end: match (left, page.remaining) {
                (true, _) => PageEnd::Left,
                (false, true) => PageEnd::More,
                (false, false) => PageEnd::Last(page.next),
            },
            _guards: rebuild_guards,
        })
    }

    /// Phase 2: hands the updates of a page to the index in queue order and returns their entries,
    /// which stay queued until a commit holds them.
    fn apply_page(
        &self,
        pass: &mut DrainPass<'_>,
        mut page: SubjectPage<'_>,
    ) -> Result<Vec<DirtySubject>> {
        let mut covered = Vec::with_capacity(page.updates.len());
        let mut apply_error = None;
        self.check_cancel(&pass.control)?;
        if !page.updates.is_empty() {
            // Guards the Tantivy writer; no store reads happen inside.
            let writer = self.writer()?;
            // Nothing stops the pass between the removal of the earlier texts and the new ones.
            let earlier = page.updates.iter_mut();
            let earlier = earlier.map(|(update, _)| std::mem::take(&mut update.key));
            writer.delete_query(KeyedDocs::of_subjects(self.f_doc_key, earlier.collect()))?;
            self.write_epoch.fetch_add(1, Ordering::SeqCst);
            for (update, entry) in page.updates {
                if let Some(document) = update.document
                    && let Err(error) = writer.add_document(document)
                {
                    apply_error = Some((entry, error.into()));
                    break;
                }
                self.write_epoch.fetch_add(1, Ordering::SeqCst);
                covered.push(entry);
            }
        }
        if let Some((entry, error)) = apply_error {
            self.fail_subject(pass, (&entry, error))?;
        }
        if page.failed {
            for entry in &covered {
                let id = subject_queue_id(&entry.graph, entry.subject);
                self.clear_failure(pass.store, &id)?;
            }
        }
        Ok(covered)
    }

    /// Records why the update of a queued subject failed.
    fn fail_subject(
        &self,
        pass: &mut DrainPass<'_>,
        (entry, error): (&DirtySubject, SearchError),
    ) -> Result<()> {
        let id = subject_queue_id(&entry.graph, entry.subject);
        let input = FailureInput {
            id: &id,
            owed_from: entry.tokens.oldest,
            target: entry.tokens.latest,
        };
        let failure = self.record_failure(pass.store, FailedItem { input, error })?;
        pass.progress.failures.push(failure);
        Ok(())
    }

    /// Reads the entries of a pass in their order, side by side when there are many. One without
    /// room has no outcome, and one whose graph just failed has an empty one.
    fn prepare_entries(
        &self,
        pass: &DrainPass<'_>,
        (entries, limit): (&[ReadyEntry<'_>], usize),
    ) -> Result<Vec<Option<Result<Option<ReadyUpdate>>>>> {
        let mut outcomes: Vec<_> = entries.iter().map(|_| None).collect();
        let Some(oldest) = entries.first() else {
            return Ok(outcomes);
        };
        let count = self.part_count(entries.len());
        // All entries of a graph are in one part, whose snapshot decides over texts and policy.
        let part_of = |entry: &DirtySubject| GenerationView::part_of(entry.graph.as_str()) % count;
        let mut parts: Vec<PreparePart> = Vec::new();
        parts.resize_with(count, PreparePart::default);
        for (place, entry) in entries.iter().enumerate() {
            parts[part_of(entry.0)].waiting.push_back((place, *entry));
        }
        parts.swap(0, part_of(oldest.0));
        // The oldest text has the whole budget, so only its own size makes it too large. When all
        // texts of its part fail, the next part has it.
        for next in 0..count {
            parts.swap(0, next);
            self.prepare_part(pass, (&mut parts[0], PartLimit::Oldest))?;
            if parts[0].held > 0 {
                break;
            }
            parts[0].caches = None;
        }
        let (own, others) = parts.split_at_mut(1);
        let own = &mut own[0];
        let used = own.used();
        let share = limit.saturating_sub(used) / count;
        std::thread::scope(|scope| {
            let others: Vec<_> = (others.iter_mut())
                .map(|part| {
                    scope.spawn(move || self.prepare_part(pass, (part, PartLimit::Share(share))))
                })
                .collect();
            let mut result = self.prepare_part(pass, (own, PartLimit::Share(used + share)));
            for other in others {
                let other = other.join();
                result = result.and(other.unwrap_or_else(|panic| std::panic::resume_unwind(panic)));
            }
            result
        })?;
        for (place, outcome) in parts.into_iter().flat_map(|part| part.outcomes) {
            outcomes[place] = Some(outcome);
        }
        Ok(outcomes)
    }

    /// How many threads prepare this many entries. Few entries are not worth a thread.
    fn part_count(&self, entries: usize) -> usize {
        #[cfg(test)]
        if let count @ 1.. = self.hooks.parts.load(Ordering::SeqCst) {
            return count;
        }
        let threads = std::thread::available_parallelism().map_or(1, |count| count.get() / 2);
        threads
            .min(entries / PART_ENTRIES)
            .clamp(1, PREPARE_THREADS)
    }

    /// Prepares the next entries of a part within its limit. The rest stays in the part.
    fn prepare_part(
        &self,
        pass: &DrainPass<'_>,
        (part, limit): (&mut PreparePart<'_>, PartLimit),
    ) -> Result<()> {
        while let Some((place, (entry, generation))) = part.waiting.front().copied() {
            self.check_cancel(&pass.control)?;
            let byte_limit = match limit {
                PartLimit::Oldest if part.held > 0 => return Ok(()),
                PartLimit::Oldest => pass.byte_limit,
                PartLimit::Share(share) => share.saturating_sub(part.used()),
            };
            if byte_limit == 0 {
                return Ok(());
            }
            let caches = part.caches.get_or_insert_with(|| {
                #[cfg(test)]
                if let Some(hook) = self.hooks.snapshot.lock().unwrap().as_mut() {
                    hook();
                }
                StoreSyncCaches::new(pass.store)
            });
            // Reading them may take the whole graph, so one try a pass is enough.
            if caches.unlisted.contains(&entry.graph) {
                part.outcomes.push((place, Ok(None)));
                part.waiting.pop_front();
                continue;
            }
            let request = PrepareSubject {
                store: pass.store,
                graph: &entry.graph,
                subject: entry.subject,
                byte_limit,
                generation,
                control: &pass.control,
            };
            let outcome = match (self.prepare_queued_entry(caches, request), limit) {
                (Err(SearchError::Cancelled), _) => return Err(SearchError::Cancelled),
                (
                    Err(
                        SearchError::ItemTooLarge { .. }
                        | SearchError::SourceTooLarge { .. }
                        | SearchError::ListTooLarge { .. },
                    ),
                    PartLimit::Share(_),
                ) => return Ok(()),
                (outcome, _) => outcome,
            };
            let outcome = outcome.map(|op| self.ready_update(&op));
            part.held += outcome.as_ref().map_or(0, |update| update.held);
            part.outcomes.push((place, outcome.map(Some)));
            part.waiting.pop_front();
        }
        Ok(())
    }

    /// Makes the document of an update, which costs more than to hand it over.
    fn ready_update(&self, op: &PreparedDocOp) -> ReadyUpdate {
        let doc = op.identity();
        let document = op.resource().map(|doc| self.document(&doc));
        // A document holds its names once more, as stored values beside the text.
        let names = doc.graph_iri.len().saturating_add(doc.subject_iri.len());
        ReadyUpdate {
            key: (Some(doc.generation), doc.key()),
            document,
            held: op.held_bytes().saturating_add(names),
        }
    }

    /// Read one queued subject, with the per-entry failure hook applied first.
    fn prepare_queued_entry(
        &self,
        caches: &mut StoreSyncCaches,
        req: PrepareSubject<'_>,
    ) -> Result<PreparedDocOp> {
        #[cfg(test)]
        self.hooks.fail_item(req.graph)?;
        prepare_subject_op(req, caches)
    }

    fn apply_prepared_op(&self, writer: &mut IndexWriter, op: &PreparedDocOp) -> Result<()> {
        self.delete_doc(writer, op.identity());
        match op.resource() {
            Some(doc) => self.add_document(writer, doc),
            None => Ok(()),
        }
    }

    /// Stages one page of a graph and commits it.
    fn stage_graph(&self, work: GraphWork<'_>, target: u64) -> Result<StageOutcome> {
        let bound = StageBound {
            target,
            subjects: STAGE_PAGE_SUBJECTS,
        };
        let page = self.stage_page(&work, bound)?;
        let (jobs, outcome) = match page {
            StagePage::Applied { job, indexed, .. } => (vec![job], StageOutcome::Pending(indexed)),
            StagePage::Covered(target) => (Vec::new(), StageOutcome::Covered(target)),
        };
        self.commit_stages(StagedJobs {
            store: work.store,
            control: work.control,
            jobs: &jobs,
        })?;
        #[cfg(test)]
        if !jobs.is_empty() {
            self.hooks.rebuild.run();
        }
        Ok(outcome)
    }

    /// Commits the index once and only then stores the cursors of the staged jobs.
    fn commit_stages(&self, staged: StagedJobs<'_>) -> Result<()> {
        self.commit()?;
        if staged.jobs.is_empty() {
            return Ok(());
        }
        #[cfg(test)]
        self.hooks.page.run();
        self.check_cancel(staged.control)?;
        Ok(staged.store.advance_search_stages(staged.jobs)?)
    }

    /// Applies the next subjects of a graph to its staged generation without a commit. A stage
    /// is switched only when nothing is left to apply, so a commit already holds all of it.
    fn stage_page(&self, work: &GraphWork<'_>, bound: StageBound) -> Result<StagePage> {
        let target = bound.target;
        let request = GenerationRequest {
            index_id: self.index_id,
            graph: work.graph.clone(),
        };
        let current = work.store.search_generation(&request)?;
        let prior = work.store.search_stage(&request)?;
        if current.active.is_some() && current.covered >= target {
            self.set_generation(work.graph.as_str(), current.active);
            return Ok(StagePage::Covered(target));
        }

        let graph_term = EncodedTerm::from_named_node(&work.graph.0);
        let Some(graph_tid) = work.store.lookup_term(&graph_term)? else {
            let stage = work.store.search_stage(&request)?;
            let switched =
                work.store
                    .delete_search_graph(&crate::search::queue::DeleteGeneration {
                        index_id: self.index_id,
                        graph: work.graph.clone(),
                        covered: target,
                    })?;
            if let Some(stage) = stage {
                self.stage_sources
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&stage.generation);
            }
            self.apply_switch(&switched);
            self.delete_documents_locked(work.graph.as_str())?;
            return Ok(StagePage::Covered(target));
        };
        // A stage whose source is gone was given up, and what it applied must not be published.
        let (resumed, anew) = {
            let sources = self.stage_sources.lock();
            let sources = sources.unwrap_or_else(PoisonError::into_inner);
            let resumed = (prior.as_ref())
                .filter(|job| job.complete || sources.read(job).is_some())
                .map(|job| job.target);
            let behind = |job: &StageJob| !job.complete && sources.is_behind(job);
            (resumed, prior.as_ref().is_some_and(behind))
        };
        let mut job = work.store.begin_search_stage(&StageRequest {
            index_id: self.index_id,
            graph: work.graph.clone(),
            target: resumed.unwrap_or(target),
            session: self.session,
            anew,
        })?;
        if let Some(prior) = prior.filter(|prior| prior.generation != job.generation) {
            self.stage_sources
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&prior.generation);
        }
        if job.complete {
            return self.switch_stage(work.store, &job);
        }
        if job.session != self.session {
            return Err(SearchError::Store(
                crate::store::StoreError::InvalidSearchState("stage-session-mismatch"),
            ));
        }
        let work_limit = work.byte_limit.min(self.work_bytes());
        let source = {
            let sources = self
                .stage_sources
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            sources.read(&job)
        };
        let source = match source {
            Some(StageRead::Open(source)) => source,
            Some(StageRead::Whole { .. }) => return self.finish_stage(work, job),
            None => {
                let snapshot = work.store.search_snapshot();
                let mut sources = self
                    .stage_sources
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                let source_limit = work_limit / 2;
                if source_limit < STAGE_SOURCE_BYTES {
                    return Err(SearchError::ItemTooLarge {
                        bytes: STAGE_SOURCE_BYTES,
                        limit: source_limit,
                    });
                }
                let artifact_limit = source_limit / 32;
                let orphaned = match snapshot.orphaned_ids(graph_tid, artifact_limit) {
                    Ok(orphaned) => orphaned,
                    Err(crate::store::StoreError::LimitExceeded {
                        resource: "search diagnostics rows",
                        limit,
                        actual,
                    }) => {
                        return Err(SearchError::SourceTooLarge {
                            rows: usize::try_from(actual).unwrap_or(usize::MAX),
                            limit: usize::try_from(limit).unwrap_or(usize::MAX),
                        });
                    }
                    Err(crate::store::StoreError::LimitExceeded { limit, actual, .. }) => {
                        return Err(SearchError::ItemTooLarge {
                            bytes: usize::try_from(actual).unwrap_or(usize::MAX),
                            limit: usize::try_from(limit).unwrap_or(usize::MAX),
                        });
                    }
                    Err(error) => return Err(error.into()),
                };
                let bytes = STAGE_SOURCE_BYTES.saturating_add(
                    orphaned
                        .len()
                        .saturating_mul(std::mem::size_of::<TermId>() * 4),
                );
                if bytes > source_limit {
                    return Err(SearchError::ItemTooLarge {
                        bytes,
                        limit: source_limit,
                    });
                }
                let source = Arc::new(StageSource {
                    policy: Arc::from(snapshot.graph_policy(graph_tid)?.index_bytes()),
                    snapshot,
                    orphaned,
                    bytes,
                });
                sources.insert(job.generation, StageRead::Open(source.clone()));
                source
            }
        };

        // The source is staged memory, so each subject has the whole budget as in the queue.
        let (mut subjects, mut indexed) = (0usize, 0usize);
        while subjects < bound.subjects {
            self.check_cancel(work.control)?;
            let page = source.snapshot.scan_graph(&GraphScan {
                graph: graph_tid,
                after: job.cursor,
                row_limit: 1,
                byte_limit: work_limit / 2,
            })?;
            if let Some(oversized) = page.oversized {
                return Err(SearchError::ItemTooLarge {
                    bytes: oversized.bytes,
                    limit: oversized.limit,
                });
            }
            let Some(quad) = page.entries.first().copied() else {
                if subjects == 0 {
                    return self.finish_stage(work, job);
                }
                if let Some(last) = job.cursor {
                    let bytes = source.bytes;
                    self.stage_sources
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .insert(job.generation, StageRead::Whole { last, bytes });
                }
                break;
            };

            let prepared = self.prepare_stage(StageSubject {
                store: work.store,
                source: &source,
                graph: work.graph,
                graph_tid,
                subject: quad.subject,
                generation: job.generation,
                control: work.control,
                byte_limit: work_limit,
            })?;
            {
                let mut writer = self.writer()?;
                self.apply_prepared_op(&mut writer, &prepared.op)?;
            }
            subjects += 1;
            indexed += usize::from(matches!(&prepared.op, PreparedDocOp::Upsert { .. }));
            job.cursor = Some(subject_cursor(graph_tid, quad.subject));
            job.rows = job.rows.saturating_add(
                u64::try_from(prepared.rows.saturating_add(page.rows)).unwrap_or(u64::MAX),
            );
            job.bytes = job.bytes.saturating_add(
                u64::try_from(prepared.bytes.saturating_add(page.bytes)).unwrap_or(u64::MAX),
            );
        }
        Ok(StagePage::Applied {
            job,
            subjects,
            indexed,
        })
    }

    /// Publishes a graph whose subjects are all applied and committed.
    fn finish_stage(&self, work: &GraphWork<'_>, mut job: StageJob) -> Result<StagePage> {
        job.complete = true;
        work.store.finish_search_stage(&job)?;
        #[cfg(test)]
        self.hooks.stage.run();
        self.check_cancel(work.control)?;
        self.switch_stage(work.store, &job)
    }

    fn switch_stage(&self, store: &GraphStore, job: &StageJob) -> Result<StagePage> {
        let switched = store.switch_search_stage(job)?;
        self.stage_sources
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&job.generation);
        self.apply_switch(&switched);
        #[cfg(test)]
        self.hooks.switch.run();
        Ok(StagePage::Covered(job.target))
    }

    fn prepare_stage(&self, req: StageSubject<'_>) -> Result<PreparedStage> {
        let subject_term = req.store.decode_term_arc(req.subject)?;
        let doc = DocIdentity {
            graph_iri: req.graph.as_str().to_string(),
            subject_iri: term_to_string(&subject_term),
            generation: req.generation,
        };
        let identity_bytes = doc.graph_iri.len().saturating_add(doc.subject_iri.len());
        if identity_bytes > req.byte_limit {
            return Err(SearchError::ItemTooLarge {
                bytes: identity_bytes,
                limit: req.byte_limit,
            });
        }
        let remaining = req.byte_limit.saturating_sub(identity_bytes);
        let source_limit = remaining / 2;
        let text_limit = remaining.saturating_sub(source_limit);
        if req.source.orphaned.contains(&req.subject) {
            return Ok(PreparedStage {
                op: PreparedDocOp::Delete { doc },
                rows: 0,
                bytes: 0,
            });
        }

        let mut all_text = String::new();
        let mut after = None;
        let mut rows = 0usize;
        let mut bytes = 0usize;
        let mut found = false;
        loop {
            self.check_cancel(req.control)?;
            let page = req.source.snapshot.scan_subject(
                &SubjectScan {
                    graph: req.graph_tid,
                    subject: req.subject,
                    after,
                    row_limit: SOURCE_PAGE_ROWS,
                    byte_limit: source_limit.saturating_sub(bytes),
                },
                &SEARCHABLE_IDS,
            )?;
            if let Some(oversized) = page.oversized {
                return Err(SearchError::ItemTooLarge {
                    bytes: oversized.bytes,
                    limit: oversized.limit,
                });
            }
            found |= !page.entries.is_empty();
            rows = rows.saturating_add(page.rows);
            bytes = bytes.saturating_add(page.bytes);
            for (_, object) in page.entries {
                append_searchable_text(&mut all_text, &object, text_limit)?;
            }
            if !page.remaining {
                break;
            }
            if rows >= SOURCE_PAGE_ROWS {
                return Err(SearchError::SourceTooLarge {
                    rows: rows.saturating_add(1),
                    limit: SOURCE_PAGE_ROWS,
                });
            }
            if bytes >= source_limit {
                return Err(SearchError::ItemTooLarge {
                    bytes: bytes.saturating_add(1),
                    limit: source_limit,
                });
            }
            after = page.next;
            if after.is_none() {
                return Err(SearchError::Store(
                    crate::store::StoreError::InvalidSearchState(
                        "stage-subject-continuation-missing",
                    ),
                ));
            }
        }
        let op = if found
            || req
                .source
                .snapshot
                .subject_present(req.graph_tid, req.subject)?
        {
            PreparedDocOp::Upsert {
                doc,
                all_text: (!all_text.is_empty()).then_some(all_text),
                policy: Arc::clone(&req.source.policy),
            }
        } else {
            PreparedDocOp::Delete { doc }
        };
        Ok(PreparedStage { op, rows, bytes })
    }

    /// Reindex searchable graph subjects from RDF source and return their count.
    pub fn reindex_from_store(&self, store: &GraphStore, graph: &GraphId) -> Result<usize> {
        let _work = self
            .work_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let control = DrainControl::default();
        let mut count = 0usize;
        let graph_term = EncodedTerm::from_named_node(&graph.0);
        if let Some(graph_tid) = store.lookup_term(&graph_term)? {
            let mut batch = store.new_batch();
            store.enqueue_fts_reindex(&mut batch, graph_tid)?;
            store.commit(batch)?;
        }
        let target = store.current_dirty_token();
        loop {
            let outcome = {
                let _rebuild = self.lock_graph(graph.as_str());
                self.stage_graph(
                    GraphWork {
                        store,
                        graph,
                        control: &control,
                        byte_limit: self.work_bytes(),
                    },
                    target,
                )?
            };
            match outcome {
                StageOutcome::Pending(indexed) => count = count.saturating_add(indexed),
                StageOutcome::Covered(covered) => {
                    store.clear_graph_queue(graph, covered.min(target))?;
                    // A resumed stage may cover only its older target; rebuild again.
                    if covered >= target {
                        return Ok(count);
                    }
                }
            }
        }
    }

    fn doc_to_hit(&self, doc: TantivyDocument, score: f32) -> Result<SearchHit> {
        let graph_id = first_text(&doc, self.f_graph_id);
        let subject_iri = first_text(&doc, self.f_subject_iri);
        let names = graph_id.zip(subject_iri);
        let Some((graph_id, subject_iri)) =
            names.filter(|(graph, subject)| !graph.is_empty() && !subject.is_empty())
        else {
            return Err(SearchError::Damaged {
                detail: "stored identity",
            });
        };
        Ok(SearchHit {
            graph_id,
            subject_iri,
            score,
        })
    }

    /// Documents holding a longer indexed word that starts with a long enough query word. Terms are
    /// kept in word and dictionary order while their documents fit a quarter of the query budget.
    fn prefix_docs<E>(
        &self,
        req: PrefixScan<'_, E>,
    ) -> std::result::Result<Option<Box<dyn Query>>, E>
    where
        E: From<SearchError>,
    {
        let mut analyzer =
            (self.index.tokenizer_for_field(self.f_all_text)).map_err(SearchError::from)?;
        let mut stream = analyzer.token_stream(req.query);
        let mut words = std::collections::BTreeSet::new();
        while let Some(token) = stream.next() {
            if token.text.chars().count() >= PREFIX_CHARS
                && has_longer(req.searcher, self.f_all_text, &token.text)?
            {
                words.insert(token.text.clone());
            }
        }
        if words.is_empty() {
            return Ok(None);
        }
        let (limit, mut bytes) = (self.query_bytes() / 4, 0usize);
        let mut segments = HashMap::new();
        for reader in req.searcher.segment_readers() {
            let inverted = (reader.inverted_index(self.f_all_text)).map_err(SearchError::from)?;
            let terms = |word: &str| {
                let mut range = inverted.terms().range().gt(word.as_bytes());
                if let Some(end) = prefix_end(word.as_bytes()) {
                    range = range.lt(end);
                }
                range.into_stream().map_err(SearchError::from)
            };
            // Document frequencies size the list once, so it never grows; the first term whose
            // documents pass the budget ends the expansion in this and every later segment.
            let (mut size, mut kept, mut full) = (0usize, 0usize, false);
            'count: for word in &words {
                let mut terms = terms(word)?;
                while terms.advance() {
                    (req.check)()?;
                    let next = size.saturating_add(terms.value().doc_freq as usize);
                    let charge = next.saturating_mul(std::mem::size_of::<DocId>());
                    if bytes.saturating_add(charge) > limit {
                        full = true;
                        break 'count;
                    }
                    (size, kept) = (next, kept + 1);
                }
            }
            bytes = bytes.saturating_add(size.saturating_mul(std::mem::size_of::<DocId>()));
            let (mut docs, mut read) = (Vec::with_capacity(size), 0usize);
            'read: for word in &words {
                let mut terms = terms(word)?;
                while terms.advance() {
                    if read == kept {
                        break 'read;
                    }
                    read += 1;
                    (req.check)()?;
                    let option = IndexRecordOption::Basic;
                    let mut postings = (inverted
                        .read_block_postings_from_terminfo(terms.value(), option))
                    .map_err(SearchError::from)?;
                    while !postings.docs().is_empty() {
                        (req.check)()?;
                        if docs.len().saturating_add(postings.docs().len()) > size {
                            return Err(E::from(SearchError::Damaged {
                                detail: "postings length",
                            }));
                        }
                        docs.extend_from_slice(postings.docs());
                        postings.advance();
                    }
                }
            }
            docs.sort_unstable();
            docs.dedup();
            segments.insert(reader.segment_id(), Arc::new(docs));
            if full {
                break;
            }
        }
        Ok(Some(Box::new(PrefixDocs(Arc::new(segments)))))
    }

    /// Whether block-max pruning bounds hold: one segment, one field, and a term union
    /// scored with that segment's own statistics.
    fn pruning_safe(&self, searcher: &Searcher, query: &dyn Query) -> bool {
        #[cfg(test)]
        if self.hooks.exhaustive.load(Ordering::SeqCst) {
            return false;
        }
        let [reader] = searcher.segment_readers() else {
            return false;
        };
        let Some(terms) = pruning_terms(query) else {
            return false;
        };
        let Some(field) = terms.first().map(|term| term.field()) else {
            return false;
        };
        let statistics = || -> tantivy::Result<bool> {
            if terms.iter().any(|term| term.field() != field)
                || searcher.total_num_docs()? != u64::from(reader.max_doc())
                || searcher.total_num_tokens(field)?
                    != reader.inverted_index(field)?.total_num_tokens()
            {
                return Ok(false);
            }
            for term in &terms {
                if searcher.doc_freq(term)?
                    != u64::from(reader.inverted_index(field)?.doc_freq(term)?)
                {
                    return Ok(false);
                }
            }
            Ok(true)
        };
        statistics().unwrap_or(false)
    }

    fn pruning_scale(&self, request: PruneSegment<'_>) -> Option<Score> {
        #[cfg(test)]
        if self.hooks.exhaustive.load(Ordering::SeqCst) {
            return None;
        }
        let term = request.query.downcast_ref::<TermQuery>()?.term();
        if term.field() != self.f_all_text {
            return None;
        }
        request.reader.get_fieldnorms_reader(term.field()).ok()?;
        let local = request
            .reader
            .inverted_index(term.field())
            .ok()?
            .total_num_tokens() as Score
            / request.reader.max_doc() as Score;
        let global = request.searcher.total_num_tokens(term.field()).ok()? as Score
            / request.searcher.total_num_docs().ok()? as Score;
        segment_scale(local, global)
    }

    /// Returns the stable key of an active, allowed document, or `None` for skipped ones.
    fn active_key<E>(&self, mut req: ActiveDoc<'_, E>) -> std::result::Result<Option<[u8; 32]>, E>
    where
        E: From<SearchError>,
    {
        let scope = self.read_scope(&mut req).map_err(E::from)?;
        let Some(graph) = scope_graph(&scope) else {
            self.mark_damaged(req.view, None);
            return Err(E::from(SearchError::Damaged {
                detail: "generation scope",
            }));
        };
        let policy = scope_policy(&scope);
        if !req.view.generations.is_active(self.index_id, &scope) || !(req.allows)(graph, policy)? {
            return Ok(None);
        }
        let stable = column_bytes(req.stable, req.doc).and_then(|stable| {
            <[u8; 32]>::try_from(stable.as_slice()).map_err(|_| SearchError::Damaged {
                detail: "stable key",
            })
        });
        stable.map(Some).map_err(|error| {
            self.mark_damaged(req.view, Some(&scope));
            E::from(error)
        })
    }

    /// Reads one document's generation scope, owing a whole rebuild when it cannot.
    fn read_scope<E>(&self, req: &mut ActiveDoc<'_, E>) -> Result<Arc<Vec<u8>>> {
        let mut read = || {
            let ordinal = req
                .scopes
                .and_then(|column| column.term_ords(req.doc).next());
            if let Some((cached, bytes)) = req.scope_cache.as_ref()
                && Some(*cached) == ordinal
            {
                return Ok(Arc::clone(bytes));
            }
            #[cfg(test)]
            self.hooks.scope_decodes.fetch_add(1, Ordering::SeqCst);
            let bytes = Arc::new(column_bytes(req.scopes, req.doc)?);
            if let Some(ordinal) = ordinal
                && bytes.capacity().saturating_add(64) <= (self.query_bytes() / 8).min(65_536)
            {
                *req.scope_cache = Some((ordinal, Arc::clone(&bytes)));
            }
            Ok(bytes)
        };
        #[cfg(test)]
        let scope = if self.hooks.metadata_io.swap(false, Ordering::SeqCst) {
            Err(SearchError::Io(std::io::Error::other(
                "injected metadata read failure",
            )))
        } else {
            read()
        };
        #[cfg(not(test))]
        let scope = read();
        scope.inspect_err(|_| self.mark_damaged(req.view, None))
    }

    /// Opens the required metadata columns of one segment. Corruption owes a whole
    /// rebuild; an I/O failure is only reported, since a retry may succeed.
    fn metadata_columns(
        &self,
        view: &SearchView,
        reader: &tantivy::SegmentReader,
    ) -> Result<(Option<BytesColumn>, Option<BytesColumn>)> {
        let open = |field| {
            #[cfg(test)]
            if let Some(error) = self
                .hooks
                .column_failure
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
            {
                return Err(error);
            }
            reader.fast_fields().bytes(field)
        };
        open(GENERATION_SCOPE_FIELD)
            .and_then(|scopes| Ok((scopes, open(STABLE_KEY_FIELD)?)))
            .map_err(|error| match error {
                tantivy::TantivyError::IoError(error) => SearchError::Io(std::io::Error::new(
                    error.kind(),
                    "search metadata could not be read",
                )),
                _ => {
                    self.mark_damaged(view, None);
                    SearchError::Damaged {
                        detail: "metadata column",
                    }
                }
            })
    }

    /// Retains repair for damage the current publication still shows; a report from an
    /// older view can neither replace current intent nor re-request swept damage.
    fn mark_damaged(&self, view: &SearchView, scope: Option<&[u8]>) {
        let Some((graph, generation)) = scope.and_then(scope_parts) else {
            if view.sweep == self.sweeps.load(Ordering::SeqCst) {
                self.rebuild_owed.request();
            }
            return;
        };
        if self.active_generation(graph) != Some(generation) {
            return;
        }
        let mut intents = self.damaged.lock().unwrap_or_else(PoisonError::into_inner);
        if intents.graphs.len() < DAMAGED_GRAPHS || intents.graphs.contains_key(graph) {
            intents.graphs.insert(graph.to_owned(), generation);
        } else {
            self.rebuild_owed.request();
        }
    }

    /// Durably queues retained graph repairs and reports whether repair work is owed.
    pub(crate) fn queue_repairs(&self, store: &GraphStore) -> bool {
        let owed = self.rebuild_owed.pending().is_some();
        let pending: Vec<(String, GenerationId)> = {
            let intents = self.damaged.lock().unwrap_or_else(PoisonError::into_inner);
            if intents.graphs.is_empty() || intents.retry_at_ms > self.now_ms() {
                return owed;
            }
            intents
                .graphs
                .iter()
                .map(|(graph, generation)| (graph.clone(), *generation))
                .collect()
        };
        let mut queued = owed;
        let mut failed = false;
        for (graph, generation) in pending {
            // A later generation or deletion already replaced what the reader saw.
            let accepted = if self.active_generation(&graph) != Some(generation) {
                Ok(false)
            } else {
                match store.ensure_reindex(&GraphId::new(&graph)) {
                    Ok((_, created)) => Ok(created),
                    Err(crate::store::StoreError::GraphNotFound(_)) => Ok(false),
                    Err(error) => Err(error),
                }
            };
            let mut intents = self.damaged.lock().unwrap_or_else(PoisonError::into_inner);
            match accepted {
                Ok(created) => {
                    queued |= created;
                    if intents.graphs.get(&graph) == Some(&generation) {
                        intents.graphs.remove(&graph);
                    }
                }
                Err(error) => {
                    tracing::warn!(%error, "damaged search graph could not be queued");
                    failed = true;
                }
            }
        }
        let mut intents = self.damaged.lock().unwrap_or_else(PoisonError::into_inner);
        if failed {
            let shift = intents.failures.min(16);
            intents.failures = intents.failures.saturating_add(1);
            let delay = RETRY_BASE_MS
                .saturating_mul(1u64 << shift)
                .min(RETRY_MAX_MS);
            intents.retry_at_ms = self.now_ms().saturating_add(delay);
        } else {
            intents.failures = 0;
            intents.retry_at_ms = 0;
        }
        queued
    }

    #[cfg(test)]
    fn pending_repairs(&self) -> usize {
        self.damaged
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .graphs
            .len()
    }

    fn delete_doc(&self, writer: &mut IndexWriter, doc: &DocIdentity) {
        writer.delete_term(Term::from_field_bytes(self.f_doc_key, &doc.key()));
        self.write_epoch.fetch_add(1, Ordering::SeqCst);
    }

    /// Drop every document of a graph, leaving the writer uncommitted.
    /// The caller MUST hold this graph's rebuild shard.
    fn delete_documents_locked(&self, graph_id: &str) -> Result<()> {
        let writer = self.writer()?;
        let key = name_hash(graph_id).to_vec();
        writer.delete_query(KeyedDocs::new(self.f_doc_key, vec![key]))?;
        self.write_epoch.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    /// [`SearchIndex::delete_documents_locked`], taking the shard itself.
    #[cfg(test)]
    fn delete_graph_documents(&self, graph_id: &str) -> Result<()> {
        let _rebuild = self.lock_graph(graph_id);
        self.delete_documents_locked(graph_id)
    }
}

/// Prepare one subject replacement or deletion without the writer lock.
fn prepare_subject_op(
    req: PrepareSubject<'_>,
    caches: &mut StoreSyncCaches,
) -> Result<PreparedDocOp> {
    let subject_term = req.store.decode_term_arc(req.subject)?;
    let doc = DocIdentity {
        graph_iri: req.graph.as_str().to_string(),
        subject_iri: term_to_string(&subject_term),
        generation: req.generation,
    };
    let identity_bytes = doc.graph_iri.len().saturating_add(doc.subject_iri.len());
    if identity_bytes > req.byte_limit {
        return Err(SearchError::ItemTooLarge {
            bytes: identity_bytes,
            limit: req.byte_limit,
        });
    }
    let text_limit = req.byte_limit.saturating_sub(identity_bytes);

    let graph_tid = match caches.graph_terms.entry(req.graph.clone()) {
        std::collections::hash_map::Entry::Occupied(entry) => *entry.get(),
        std::collections::hash_map::Entry::Vacant(entry) => {
            let graph_term = EncodedTerm::from_named_node(&req.graph.0);
            *entry.insert(req.store.lookup_term(&graph_term)?)
        }
    };
    let Some(graph_tid) = graph_tid else {
        return Ok(PreparedDocOp::Delete { doc });
    };
    let hidden = caches
        .orphaned(OrphanInput {
            store: req.store,
            graph: req.graph,
            graph_tid,
            byte_limit: req.byte_limit,
            control: req.control,
        })
        .map(|orphaned| orphaned.contains(&req.subject));
    if hidden.is_err() {
        caches.unlisted.insert(req.graph.clone());
    }
    if hidden? {
        return Ok(PreparedDocOp::Delete { doc });
    }
    let source_limit = text_limit / 2;
    let text_limit = text_limit.saturating_sub(source_limit);

    let mut all_text = String::new();
    let mut after = None;
    let mut found = false;
    let mut source_bytes = 0usize;
    let mut source_rows = 0usize;
    loop {
        let page = caches.snapshot.scan_subject(
            &SubjectScan {
                graph: graph_tid,
                subject: req.subject,
                after,
                row_limit: SOURCE_PAGE_ROWS,
                byte_limit: source_limit.saturating_sub(source_bytes),
            },
            &SEARCHABLE_IDS,
        )?;
        if let Some(oversized) = page.oversized {
            return Err(SearchError::ItemTooLarge {
                bytes: oversized.bytes,
                limit: oversized.limit,
            });
        }
        found |= !page.entries.is_empty();
        source_rows = source_rows.saturating_add(page.rows);
        source_bytes = source_bytes.saturating_add(page.bytes);
        for (_, object) in page.entries {
            append_searchable_text(&mut all_text, &object, text_limit)?;
        }
        if !page.remaining {
            break;
        }
        if source_rows >= SOURCE_PAGE_ROWS {
            return Err(SearchError::SourceTooLarge {
                rows: source_rows.saturating_add(1),
                limit: SOURCE_PAGE_ROWS,
            });
        }
        if source_bytes >= source_limit {
            return Err(SearchError::ItemTooLarge {
                bytes: source_bytes.saturating_add(1),
                limit: source_limit,
            });
        }
        after = page.next;
        if after.is_none() {
            return Err(SearchError::Store(
                crate::store::StoreError::InvalidSearchState("subject-scan-continuation-missing"),
            ));
        }
    }
    if !found && !caches.snapshot.subject_present(graph_tid, req.subject)? {
        return Ok(PreparedDocOp::Delete { doc });
    }

    Ok(PreparedDocOp::Upsert {
        doc,
        all_text: (!all_text.is_empty()).then_some(all_text),
        policy: caches.policy(req.graph, graph_tid)?,
    })
}

/// Extract the first text value for a field from a TantivyDocument.
fn first_text(doc: &TantivyDocument, field: Field) -> Option<String> {
    doc.get_all(field)
        .next()
        .and_then(|value| value.as_str().map(str::to_string))
}

/// What the index lists for a graph or a subject.
fn name_hash(name: &str) -> [u8; NAME_BYTES] {
    let hash = blake3::hash(name.as_bytes());
    std::array::from_fn(|place| hash.as_bytes()[place])
}

/// The key of a document. It begins with that of its generation, and that with its graph.
fn doc_key(graph_id: &str, generation: GenerationId, subject_iri: &str) -> Vec<u8> {
    let mut key = generation_key(graph_id, generation);
    key.extend(&name_hash(subject_iri)[..WITHIN_BYTES]);
    key
}

/// The size of the number comes first, so that no generation begins like another one.
fn generation_key(graph_id: &str, generation: GenerationId) -> Vec<u8> {
    let number = generation.0.to_be_bytes();
    let number = &number[generation.0.leading_zeros() as usize / 8..];
    let mut key = Vec::with_capacity(NAME_BYTES + 1 + number.len() + WITHIN_BYTES);
    key.extend(name_hash(graph_id));
    key.push(number.len() as u8);
    key.extend(number);
    key
}

fn generation_scope(index_id: [u8; 16], graph_id: &str, generation: GenerationId) -> Vec<u8> {
    let mut scope = Vec::with_capacity(16 + graph_id.len() + 8);
    scope.extend_from_slice(&index_id);
    scope.extend_from_slice(graph_id.as_bytes());
    scope.extend_from_slice(&generation.0.to_be_bytes());
    scope
}

/// The graph of a scope and the policy that its text was indexed under, parted by a zero byte.
fn scope_names(scope: &[u8]) -> Option<(&[u8], &[u8])> {
    let names = scope.get(16..scope.len().checked_sub(8)?)?;
    let end = names.iter().position(|byte| *byte == 0);
    Some(end.map_or((names, &[]), |end| (&names[..end], &names[end + 1..])))
}

fn scope_policy(scope: &[u8]) -> &[u8] {
    scope_names(scope).map_or(&[], |(_, policy)| policy)
}

fn scope_graph(scope: &[u8]) -> Option<&str> {
    std::str::from_utf8(scope_names(scope)?.0).ok()
}

fn scope_parts(scope: &[u8]) -> Option<(&str, GenerationId)> {
    let graph = scope_graph(scope)?;
    let generation = scope[scope.len() - 8..].try_into().ok()?;
    Some((graph, GenerationId(u64::from_be_bytes(generation))))
}

/// Terms of a single term query or of a union whose clauses are all optional terms.
fn pruning_terms(query: &dyn Query) -> Option<Vec<&Term>> {
    if let Some(term) = query.downcast_ref::<TermQuery>() {
        return Some(vec![term.term()]);
    }
    let boolean = query.downcast_ref::<BooleanQuery>()?;
    boolean
        .clauses()
        .iter()
        .map(|(occur, query)| {
            (*occur == Occur::Should)
                .then(|| query.downcast_ref::<TermQuery>().map(TermQuery::term))
                .flatten()
        })
        .collect()
}

/// Reads one document's generation scope.
fn scope_at(view: &SearchView, address: DocAddress) -> Option<Vec<u8>> {
    let reader = view.searcher.segment_reader(address.segment_ord);
    let scopes = reader.fast_fields().bytes(GENERATION_SCOPE_FIELD).ok()?;
    column_bytes(scopes.as_ref(), address.doc_id).ok()
}

/// Reads a required single-value bytes field that every current document carries.
fn column_bytes(column: Option<&BytesColumn>, doc: DocId) -> Result<Vec<u8>> {
    let damaged = || SearchError::Damaged {
        detail: "metadata column",
    };
    let column = column.ok_or_else(damaged)?;
    let ord = column.term_ords(doc).next().ok_or_else(damaged)?;
    let mut bytes = Vec::new();
    column
        .ord_to_bytes(ord, &mut bytes)?
        .then_some(bytes)
        .ok_or_else(damaged)
}

pub(crate) fn candidate_bytes(subjects: &[String]) -> usize {
    if subjects.is_empty() {
        return 0;
    }
    // Include the locked FST builder's registry, retained transitions and longest-key stack.
    let longest = subjects.iter().map(String::len).max().unwrap_or(0);
    let scratch = (1_usize << 20).saturating_add(longest.saturating_mul(256));
    subjects.iter().fold(
        scratch.saturating_add(subjects.len().saturating_mul(256)),
        |bytes, subject| bytes.saturating_add(subject.len().saturating_mul(192)),
    )
}

fn segment_scale(local: Score, global: Score) -> Option<Score> {
    if ![local, global]
        .iter()
        .all(|mean| (2_f32.powi(-32)..=2_f32.powi(32)).contains(mean))
    {
        return None;
    }
    let ratio = f64::from(global) / f64::from(local);
    // Enclose rounded local maximization and global BM25 scoring within normal arithmetic.
    let margin = 1.0 + 64.0 * f64::from(f32::EPSILON);
    Some(((ratio.max(1.0 / ratio) * margin) as Score).next_up())
}

fn scaled_threshold(threshold: Score, scale: Score) -> Score {
    if scale == 1.0 {
        threshold
    } else {
        (threshold / scale).next_down()
    }
}

pub(crate) fn stable_hit_key(graph_id: &str, subject_iri: &str) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(&(graph_id.len() as u64).to_be_bytes());
    hasher.update(graph_id.as_bytes());
    hasher.update(&(subject_iri.len() as u64).to_be_bytes());
    hasher.update(subject_iri.as_bytes());
    *hasher.finalize().as_bytes()
}

fn subject_cursor(graph: TermId, subject: TermId) -> [u8; 64] {
    let mut cursor = [u8::MAX; 64];
    cursor[..16].copy_from_slice(&graph.to_be_bytes());
    cursor[16..32].copy_from_slice(&subject.to_be_bytes());
    cursor
}

fn rebuild_shard(graph_iri: &str) -> usize {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    graph_iri.hash(&mut hasher);
    (hasher.finish() % REBUILD_SHARDS as u64) as usize
}

/// Raises every exact match's score above zero, the score of prefix-only matches. The floor is
/// lost in any normal score, so it only lifts scores that round to zero.
fn floor_exact(exact: Box<dyn Query>) -> Box<dyn Query> {
    let floor = Box::new(ConstScoreQuery::new(exact.box_clone(), Score::MIN_POSITIVE));
    Box::new(BooleanQuery::new(vec![
        (Occur::Should, exact),
        (Occur::Should, floor),
    ]))
}

/// Bytes of the largest segment's document bitset.
fn bitset_bytes(searcher: &Searcher) -> usize {
    searcher
        .segment_readers()
        .iter()
        .map(|reader| {
            (reader.max_doc() as usize)
                .div_ceil(64)
                .saturating_mul(8)
                .saturating_add(64)
        })
        .max()
        .unwrap_or(0)
}

/// Whether an indexed word of `field` starts with `word` and is longer than it.
fn has_longer(searcher: &Searcher, field: Field, word: &str) -> Result<bool> {
    let end = prefix_end(word.as_bytes());
    for reader in searcher.segment_readers() {
        let inverted = reader.inverted_index(field)?;
        let mut range = inverted.terms().range().gt(word.as_bytes());
        if let Some(end) = &end {
            range = range.lt(end);
        }
        if range.into_stream()?.advance() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The smallest byte string after every string that starts with `prefix`.
fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let last = prefix.iter().rposition(|byte| *byte != u8::MAX)?;
    let mut end = prefix[..=last].to_vec();
    end[last] += 1;
    Some(end)
}

fn sanitize_query(query: &str) -> String {
    let cleaned: String = query
        .chars()
        .map(|c| {
            if "+-&|!(){}[]^\"~*?:\\/".contains(c) {
                ' '
            } else {
                c
            }
        })
        .collect();
    cleaned
        .split_whitespace()
        .filter(|token| !matches!(*token, "AND" | "OR" | "NOT"))
        .map(|token| token.to_ascii_lowercase())
        .filter(|token| !token.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

/// Convert an EncodedTerm to a plain string (IRI without angle brackets,
/// or the raw string representation for other term types).
fn term_to_string(term: &EncodedTerm) -> String {
    if term.0.starts_with('<') && term.0.ends_with('>') {
        term.0[1..term.0.len() - 1].to_string()
    } else {
        term.0.clone()
    }
}

fn append_searchable_text(buffer: &mut String, term: &EncodedTerm, limit: usize) -> Result<()> {
    let Some(value) = searchable_term_text(term) else {
        return Ok(());
    };
    let separator = usize::from(!buffer.is_empty());
    let bytes = buffer
        .len()
        .saturating_add(separator)
        .saturating_add(value.len());
    if bytes > limit {
        return Err(SearchError::ItemTooLarge { bytes, limit });
    }
    if !buffer.is_empty() {
        buffer.push(' ');
    }
    buffer.push_str(&value);
    Ok(())
}

fn searchable_term_text(term: &EncodedTerm) -> Option<Cow<'_, str>> {
    if term.0.starts_with('<') && term.0.ends_with('>') {
        return Some(Cow::Borrowed(&term.0[1..term.0.len() - 1]));
    }
    if term.0.starts_with("_:") {
        return Some(Cow::Borrowed(&term.0[2..]));
    }
    match term.to_term()? {
        oxrdf::Term::Literal(lit) => Some(Cow::Owned(lit.value().to_string())),
        oxrdf::Term::NamedNode(nn) => Some(Cow::Owned(nn.as_str().to_string())),
        oxrdf::Term::BlankNode(bn) => Some(Cow::Owned(bn.as_str().to_string())),
        #[allow(unreachable_patterns)]
        _ => None,
    }
}

fn failure_code(error: &SearchError) -> &'static str {
    match error {
        SearchError::ItemTooLarge { .. } => "item-too-large",
        SearchError::SourceTooLarge { .. } => "item-too-large",
        SearchError::ListTooLarge { .. } => "list-too-large",
        SearchError::Cancelled => "cancelled",
        SearchError::Deadline => "deadline",
        SearchError::Unbound => "index-unbound",
        SearchError::Store(error) if error.rejects_record() => "item-invalid",
        SearchError::Store(_) => "store-transient",
        SearchError::Tantivy(_) => "index-transient",
        SearchError::Damaged { .. } => "index-damaged",
        SearchError::QueryParse(_) => "query-invalid",
        SearchError::Io(_) => "io-transient",
    }
}

fn failure_class(error: &SearchError) -> FailureClass {
    match error {
        SearchError::ItemTooLarge { .. } | SearchError::SourceTooLarge { .. } => {
            FailureClass::ItemPermanent
        }
        SearchError::ListTooLarge { .. } => FailureClass::ItemPermanent,
        SearchError::Store(error) if error.rejects_record() => FailureClass::ItemPermanent,
        SearchError::Store(crate::store::StoreError::InvalidSearchState(code))
            if matches!(
                *code,
                "search-diagnostics-missing"
                    | "search-diagnostics-stale"
                    | "search-stage-tombstoned"
            ) =>
        {
            FailureClass::ItemRetryable
        }
        SearchError::Store(crate::store::StoreError::GraphNotFound(_)) => {
            FailureClass::ItemRetryable
        }
        SearchError::Tantivy(_) | SearchError::Damaged { .. } => FailureClass::Rebuild,
        SearchError::Store(_)
        | SearchError::QueryParse(_)
        | SearchError::Io(_)
        | SearchError::Cancelled
        | SearchError::Deadline
        | SearchError::Unbound => FailureClass::Global,
    }
}

fn graph_queue_id(kind: QueueKind, graph: &GraphId) -> QueueId {
    QueueId {
        kind,
        graph: graph.clone(),
        subject: None,
    }
}

fn subject_queue_id(graph: &GraphId, subject: TermId) -> QueueId {
    QueueId {
        kind: QueueKind::Subject,
        graph: graph.clone(),
        subject: Some(subject),
    }
}

fn drain_failure(state: &RetryState, diagnostic: &str) -> DrainFailure {
    DrainFailure {
        kind: state.id.kind,
        error_kind: state.error_kind,
        graph: state.id.graph.clone(),
        owed_from: state.owed_from,
        target: state.target,
        attempts: state.attempts,
        retry_at_ms: state.retry_at_ms,
        code: state.code.clone(),
        diagnostic: diagnostic.to_string(),
    }
}

#[cfg(test)]
#[path = "bench.rs"]
mod search_bench;

#[cfg(test)]
#[path = "recovery.rs"]
mod recovery_tests;

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;
    use tempfile::tempdir;

    #[test]
    fn text_limit_rejects() {
        let mut text = String::new();
        let term = EncodedTerm("\"oversized\"".to_string());

        let error = append_searchable_text(&mut text, &term, 4).unwrap_err();

        assert!(matches!(error, SearchError::ItemTooLarge { limit: 4, .. }));
        assert!(text.is_empty(), "rejection must not retain partial text");
    }

    #[test]
    fn search_skips_fanout() {
        let dir = tempdir().unwrap();
        let graph = GraphId::new("urn:test:search-fanout");
        let node = crate::CraqleNode::open(dir.path()).unwrap();
        node.create_crate(
            &writer_auth(),
            crate_request(&graph, "originalneedle", true),
        )
        .unwrap();
        let graph_tid = graph_term(&node.store, &graph);
        let subject = EncodedTerm::from_named_node(&graph.0);
        let scan = SubjectScan {
            graph: graph_tid,
            subject: graph_tid,
            after: None,
            row_limit: SOURCE_PAGE_ROWS,
            byte_limit: usize::MAX,
        };
        let baseline = node
            .store
            .search_snapshot()
            .scan_subject(&scan, &SEARCHABLE_IDS)
            .unwrap();
        let parts = (0..3_101)
            .map(|index| {
                (
                    subject.clone(),
                    EncodedTerm::from_named_node(&crate::vocab::schema_has_part()),
                    EncodedTerm(format!("<urn:test:part-{index}>")),
                )
            })
            .collect();
        node.insert_quads(&writer_auth(), &graph, parts).unwrap();
        let snapshot = node.store.search_snapshot();
        let page = snapshot.scan_subject(&scan, &SEARCHABLE_IDS).unwrap();
        assert_eq!(baseline.entries, page.entries);
        assert_eq!(baseline.rows, page.rows);
        assert_eq!(baseline.bytes, page.bytes);
        assert!(!page.remaining);

        let mut first_scan = scan.clone();
        first_scan.row_limit = 1;
        let first = snapshot.scan_subject(&first_scan, &SEARCHABLE_IDS).unwrap();
        assert!(first.remaining);
        node.insert_quads(
            &writer_auth(),
            &graph,
            vec![(
                subject.clone(),
                EncodedTerm("<https://schema.org/description>".to_string()),
                EncodedTerm("\"laterneedle\"".to_string()),
            )],
        )
        .unwrap();
        first_scan.after = first.next;
        first_scan.row_limit = SOURCE_PAGE_ROWS;
        let next = snapshot.scan_subject(&first_scan, &SEARCHABLE_IDS).unwrap();
        let mut pinned = first.entries;
        pinned.extend(next.entries);
        assert_eq!(baseline.entries, pinned, "pages must retain one snapshot");

        let source = StageSource {
            snapshot,
            policy: Arc::from([]),
            orphaned: HashSet::new(),
            bytes: 0,
        };
        let prepared = node
            .search
            .prepare_stage(StageSubject {
                store: &node.store,
                source: &source,
                graph: &graph,
                graph_tid,
                subject: graph_tid,
                generation: DIRECT_GENERATION,
                control: &DrainControl::default(),
                byte_limit: node.search.work_bytes(),
            })
            .unwrap();
        assert_eq!(baseline.rows, prepared.rows);
        assert!(
            matches!(prepared.op, PreparedDocOp::Upsert { all_text: Some(text), .. }
            if text.contains("originalneedle") && !text.contains("laterneedle"))
        );
        let mut caches = StoreSyncCaches::new(&node.store);
        let current = prepare_subject_op(
            PrepareSubject {
                store: &node.store,
                graph: &graph,
                subject: graph_tid,
                byte_limit: node.search.work_bytes(),
                generation: DIRECT_GENERATION,
                control: &DrainControl::default(),
            },
            &mut caches,
        )
        .unwrap();
        assert!(
            matches!(current, PreparedDocOp::Upsert { all_text: Some(text), .. }
            if text.contains("originalneedle") && text.contains("laterneedle"))
        );
        node.flush_search_updates().unwrap();
        assert_eq!(1, node.search.search("laterneedle", 10).unwrap().len());
    }

    #[test]
    fn search_limits_values() {
        let dir = tempdir().unwrap();
        let graph = GraphId::new("urn:test:search-value-limit");
        let node = crate::CraqleNode::open(dir.path()).unwrap();
        node.create_crate(&writer_auth(), crate_request(&graph, "boundedneedle", true))
            .unwrap();
        let graph_tid = graph_term(&node.store, &graph);
        let subject = EncodedTerm::from_named_node(&graph.0);
        let values = (0..SOURCE_PAGE_ROWS)
            .map(|index| {
                (
                    subject.clone(),
                    SEARCHABLE_PREDICATES[index % 4].clone(),
                    EncodedTerm(format!("\"value-{index}\"")),
                )
            })
            .collect();
        node.insert_quads(&writer_auth(), &graph, values).unwrap();
        let snapshot = node.store.search_snapshot();
        let scan = SubjectScan {
            graph: graph_tid,
            subject: graph_tid,
            after: None,
            row_limit: SOURCE_PAGE_ROWS,
            byte_limit: usize::MAX,
        };
        let page = snapshot.scan_subject(&scan, &SEARCHABLE_IDS).unwrap();
        assert_eq!(SOURCE_PAGE_ROWS, page.rows);
        assert!(
            page.remaining,
            "all predicate prefixes must share one row cap"
        );
        let mut caches = StoreSyncCaches::new(&node.store);
        let error = prepare_subject_op(
            PrepareSubject {
                store: &node.store,
                graph: &graph,
                subject: graph_tid,
                byte_limit: node.search.work_bytes(),
                generation: DIRECT_GENERATION,
                control: &DrainControl::default(),
            },
            &mut caches,
        );
        assert!(matches!(
            error,
            Err(SearchError::SourceTooLarge {
                limit: SOURCE_PAGE_ROWS,
                ..
            })
        ));
        let source = StageSource {
            snapshot: snapshot.clone(),
            policy: Arc::from([]),
            orphaned: HashSet::new(),
            bytes: 0,
        };
        let staged = node.search.prepare_stage(StageSubject {
            store: &node.store,
            source: &source,
            graph: &graph,
            graph_tid,
            subject: graph_tid,
            generation: DIRECT_GENERATION,
            control: &DrainControl::default(),
            byte_limit: node.search.work_bytes(),
        });
        assert!(matches!(
            staged,
            Err(SearchError::SourceTooLarge {
                limit: SOURCE_PAGE_ROWS,
                ..
            })
        ));
        let mut scan = scan;
        scan.byte_limit = page.bytes - 1;
        let bounded = snapshot.scan_subject(&scan, &SEARCHABLE_IDS).unwrap();
        assert!(bounded.remaining);
        assert!(bounded.bytes <= scan.byte_limit);
        assert!(bounded.rows < page.rows);
    }

    fn prefix_fixture(descriptions: &[(&str, &str)]) -> (tempfile::TempDir, crate::CraqleNode) {
        let dir = tempdir().unwrap();
        let node = crate::CraqleNode::open(dir.path()).unwrap();
        for (graph, description) in descriptions {
            let request = crate_request(&GraphId::new(graph), description, true);
            node.create_crate(&writer_auth(), request).unwrap();
        }
        node.flush_search_updates().unwrap();
        (dir, node)
    }

    #[test]
    fn prefix_finds_accessions() {
        let (_dir, node) = prefix_fixture(&[("urn:test:accession", "sample SAMD00012345")]);
        let hits = node.search.search("SAMD", 10).unwrap();
        assert!(!hits.is_empty());
        assert!(hits.iter().all(|hit| hit.graph_id == "urn:test:accession"));
        assert!(node.search.search("sa", 10).unwrap().is_empty());
    }

    #[test]
    fn exact_ranks_first() {
        let (_dir, node) = prefix_fixture(&[
            ("urn:test:longer", "samd00099999"),
            ("urn:test:exact", "samd"),
        ]);
        let hits = node.search.search("samd", 10).unwrap();
        let position = |graph: &str| hits.iter().position(|hit| hit.graph_id == graph);
        let last_exact = hits
            .iter()
            .rposition(|hit| hit.graph_id == "urn:test:exact");
        assert!(position("urn:test:longer").is_some());
        assert!(last_exact.unwrap() < position("urn:test:longer").unwrap());
    }

    // Exact matches of one word rank above documents that match every word only by prefix.
    #[test]
    fn multiword_exact_first() {
        let budget = MemoryBudget::new(1 << 30, 256 << 20).with_search_writer(20_000_000);
        let index = SearchIndex::memory_with_budget(budget).unwrap();
        for position in 0..300 {
            let subject = format!("urn:test:tier:{position}");
            index
                .index_resource("urn:test:tier", &subject, Some("sample"))
                .unwrap();
        }
        let text = Some("SAMD00012345 samples");
        index
            .index_resource("urn:test:tier", "urn:test:tier:prefix", text)
            .unwrap();
        index.commit().unwrap();
        let hits = index.search("sample SAMD", 400).unwrap();
        assert_eq!(hits.len(), 301);
        assert_eq!(hits[300].subject_iri, "urn:test:tier:prefix");
    }

    // A prefix over its budget keeps the terms that fit in dictionary order; exact hits stay first.
    #[test]
    fn prefix_budget_caps() {
        let budget = MemoryBudget::new(1 << 30, 256 << 20).with_search_writer(20_000_000);
        let mut index = SearchIndex::memory_with_budget(budget).unwrap();
        for position in 0..2 {
            let subject = format!("urn:test:cap:exact:{position}");
            index
                .index_resource("urn:test:cap", &subject, Some("samd"))
                .unwrap();
        }
        for position in 0..200 {
            let text = format!("samd{position:08}");
            let subject = format!("urn:test:cap:{position}");
            index
                .index_resource("urn:test:cap", &subject, Some(&text))
                .unwrap();
        }
        index.commit().unwrap();
        index.prepared_bytes = 12_796;
        let hits = index.search("samd", 10).unwrap();
        let subjects = |hits: &[SearchHit]| -> Vec<String> {
            hits.iter().map(|hit| hit.subject_iri.clone()).collect()
        };
        let again = index.search("samd", 10).unwrap();
        assert_eq!(
            subjects(&hits),
            subjects(&again),
            "the same query keeps the same hits"
        );
        let exact: Vec<_> = hits[..2]
            .iter()
            .map(|hit| hit.subject_iri.as_str())
            .collect();
        assert!(
            exact.iter().all(|subject| subject.contains(":exact:")),
            "{exact:?}"
        );
        assert!(hits[2..].iter().all(|hit| hit.score == 0.0));

        let view = index.pin_view();
        let check = || Ok::<(), SearchError>(());
        let scan = PrefixScan {
            searcher: &view.searcher,
            query: "samd",
            check: &check,
        };
        let docs = index.prefix_docs(scan).unwrap().unwrap();
        let docs = docs.downcast_ref::<PrefixDocs>().unwrap();
        let mut subjects = Vec::new();
        for (ord, reader) in view.searcher.segment_readers().iter().enumerate() {
            for doc in docs
                .0
                .get(&reader.segment_id())
                .map_or(&[][..], |docs| &docs[..])
            {
                let address = DocAddress::new(ord as u32, *doc);
                let stored = view.searcher.doc(address).unwrap();
                subjects.push(index.doc_to_hit(stored, 0.0).unwrap().subject_iri);
            }
        }
        subjects.sort_by_key(|subject| subject.rsplit(':').next().unwrap().parse::<u32>().ok());
        let first: Vec<_> = (0..199).map(|n| format!("urn:test:cap:{n}")).collect();
        assert_eq!(
            subjects, first,
            "799 bytes keep the first 199 one-document terms"
        );
    }

    // The cap charges the lists' exact capacity: 200 matches cost 800 bytes, no more.
    #[test]
    fn prefix_budget_exact() {
        let budget = MemoryBudget::new(1 << 30, 256 << 20).with_search_writer(20_000_000);
        let mut index = SearchIndex::memory_with_budget(budget).unwrap();
        for position in 0..200 {
            let text = format!("samd{position:08}");
            let subject = format!("urn:test:exact-budget:{position}");
            index
                .index_resource("urn:test:exact-budget", &subject, Some(&text))
                .unwrap();
        }
        index.commit().unwrap();
        let kept = |index: &SearchIndex| {
            let view = index.pin_view();
            let check = || Ok::<(), SearchError>(());
            let scan = PrefixScan {
                searcher: &view.searcher,
                query: "samd",
                check: &check,
            };
            let docs = index.prefix_docs(scan).unwrap().unwrap();
            let docs = docs.downcast_ref::<PrefixDocs>().unwrap();
            docs.0.values().map(|docs| docs.len()).sum::<usize>()
        };
        index.prepared_bytes = 12_800;
        assert_eq!(kept(&index), 200, "800 bytes hold all 200 documents");
        index.prepared_bytes = 12_796;
        assert_eq!(kept(&index), 199, "799 bytes hold one document less");
    }

    // An exact match whose BM25 score rounds to zero still ranks above a prefix-only match.
    #[test]
    fn exact_floor_ranks() {
        let budget = MemoryBudget::new(1 << 30, 256 << 20).with_search_writer(20_000_000);
        let index = SearchIndex::memory_with_budget(budget).unwrap();
        index
            .index_resource("urn:test:floor", "urn:test:floor:exact", Some("samd"))
            .unwrap();
        let text = Some("samd00012345");
        index
            .index_resource("urn:test:floor", "urn:test:floor:prefix", text)
            .unwrap();
        index.commit().unwrap();
        let term = |text: &str| -> Box<dyn Query> {
            let term = Term::from_field_text(index.f_all_text, text);
            let term = Box::new(TermQuery::new(term, IndexRecordOption::WithFreqs));
            Box::new(BoostQuery::new(term, 0.0))
        };
        let query = BooleanQuery::new(vec![
            (Occur::Should, floor_exact(term("samd"))),
            (Occur::Should, term("samd00012345")),
        ]);
        let searcher = &index.pin_view().searcher;
        let top = searcher.search(&query, &TopDocs::with_limit(2).order_by_score());
        let scores: Vec<Score> = top.unwrap().into_iter().map(|(score, _)| score).collect();
        assert!(scores[0] > 0.0 && scores[1] == 0.0, "{scores:?}");
    }

    // The prefix expansion checks for cancellation per word and postings block, so it stops there.
    #[test]
    fn prefix_expansion_cancels() {
        let budget = MemoryBudget::new(1 << 30, 256 << 20).with_search_writer(20_000_000);
        let index = SearchIndex::memory_with_budget(budget).unwrap();
        for position in 0..50 {
            let text = format!("samd{position:08}");
            let subject = format!("urn:test:cancel:{position}");
            index
                .index_resource("urn:test:cancel", &subject, Some(&text))
                .unwrap();
        }
        index.commit().unwrap();
        let view = index.pin_view();
        let calls = AtomicU64::new(0);
        let check = || match calls.fetch_add(1, Ordering::SeqCst) {
            0 => Ok(()),
            _ => Err(SearchError::Cancelled),
        };
        let scan = PrefixScan {
            searcher: &view.searcher,
            query: "samd",
            check: &check,
        };
        assert!(matches!(
            index.prefix_docs(scan),
            Err(SearchError::Cancelled)
        ));
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "the expansion stops at the failed check"
        );
    }

    #[test]
    fn prefix_ignores_patterns() {
        let (_dir, node) = prefix_fixture(&[("urn:test:pattern", "SAMD00012345")]);
        for query in [
            ".*00012345",
            "s[a-z]md00012345",
            "(sa|xx)md",
            "s.m.00012345",
        ] {
            assert!(node.search.search(query, 10).unwrap().is_empty(), "{query}");
        }
        assert!(!node.search.search("samd0001", 10).unwrap().is_empty());
    }

    #[test]
    fn search_keeps_identifiers() {
        let dir = tempdir().unwrap();
        let graph = GraphId::new("urn:test:search-identity");
        let node = crate::CraqleNode::open(dir.path()).unwrap();
        node.create_crate(
            &writer_auth(),
            crate_request(&graph, "identityneedle", true),
        )
        .unwrap();
        let subject = EncodedTerm::from_subject_id("ro-crate-metadata.json");
        let subject = node.store.lookup_term(&subject).unwrap().unwrap();
        let mut caches = StoreSyncCaches::new(&node.store);
        let prepared = prepare_subject_op(
            PrepareSubject {
                store: &node.store,
                graph: &graph,
                subject,
                byte_limit: node.search.work_bytes(),
                generation: DIRECT_GENERATION,
                control: &DrainControl::default(),
            },
            &mut caches,
        )
        .unwrap();
        assert!(matches!(
            prepared,
            PreparedDocOp::Upsert { all_text: None, .. }
        ));
        let absent = node
            .store
            .encode_term(&EncodedTerm::from_subject_id("urn:test:absent"))
            .unwrap();
        let prepared = prepare_subject_op(
            PrepareSubject {
                store: &node.store,
                graph: &graph,
                subject: absent,
                byte_limit: node.search.work_bytes(),
                generation: DIRECT_GENERATION,
                control: &DrainControl::default(),
            },
            &mut caches,
        )
        .unwrap();
        assert!(matches!(prepared, PreparedDocOp::Delete { .. }));
    }

    #[test]
    fn rebuild_recovers_late() {
        let dir = tempdir().unwrap();
        let store = GraphStore::open(dir.path()).unwrap();
        let search = SearchIndex::open_in_memory().unwrap();
        search.bind_store(&store).unwrap();
        let initial = store
            .queue_search_rebuild(&RebuildScan {
                index_id: search.index_id,
                row_limit: 1,
                byte_limit: search.work_bytes(),
            })
            .unwrap();
        assert!(!initial.remaining);

        let graph = GraphId::new("urn:test:late-rebuild-graph");
        store.create_graph(&graph).unwrap();
        let graph_tid = graph_term(&store, &graph);
        let subject = graph_tid;
        let predicate = store
            .encode_term(&EncodedTerm::from_named_node(&crate::vocab::schema_name()))
            .unwrap();
        let object = store
            .encode_term(&EncodedTerm("\"late rebuild needle\"".to_string()))
            .unwrap();
        let actor = crate::ActorId::from_bytes([42; 32]);
        let mut clock = crate::VectorClock::new();
        clock.advance(actor, 1);
        let mut batch = store.new_batch();
        store
            .insert_quad(
                &mut batch,
                crate::store::QuadAdd {
                    quad: crate::store::EncodedQuad {
                        graph: graph_tid,
                        subject,
                        predicate,
                        object,
                    },
                    dot: crate::Dot { actor, counter: 1 },
                },
            )
            .unwrap();
        store
            .set_vector_clock(
                &mut batch,
                crate::store::ClockUpdate {
                    graph_id: graph_tid,
                    clock: &clock,
                },
            )
            .unwrap();
        store
            .enqueue_fts(
                &mut batch,
                crate::store::FtsSubject {
                    graph_id: graph_tid,
                    subject,
                },
            )
            .unwrap();
        store.commit(batch).unwrap();
        store
            .set_graph_diagnostics(&graph, &crate::GraphDiagnostics::default())
            .unwrap();

        let written = store.current_dirty_token();
        let mut target = written;
        let mut completed = false;
        for _ in 0..8 {
            let progress = search
                .drain_queues(
                    &store,
                    DrainRequest {
                        bound: QueueBound {
                            chunk: 50,
                            max_token: Some(target),
                        },
                        control: DrainControl::default(),
                    },
                )
                .unwrap();
            if let Some(recovery) = progress.recovery {
                target = target.max(recovery);
            }
            if store
                .search_stage(&GenerationRequest {
                    index_id: search.index_id,
                    graph: graph.clone(),
                })
                .unwrap()
                .is_none()
                && search.active_generation(graph.as_str()).is_none()
            {
                let before = store.current_dirty_token();
                // The graph waits already, at the place of its first change.
                assert_eq!((written, false), store.ensure_reindex(&graph).unwrap());
                assert_eq!(before, store.current_dirty_token());
            }
            if !progress.remaining {
                completed = true;
                break;
            }
        }
        assert!(completed, "late graph debt made no rebuild progress");
        search.complete_coverage(&store, target).unwrap();
        assert!(store.search_coverage().unwrap().unwrap().rebuild.is_none());
        let hits = search.search("late rebuild needle", 10).unwrap();
        assert_eq!(1, hits.len());
        assert_eq!(graph.as_str(), hits[0].graph_id);
    }

    pub(super) fn write_needle(store: &GraphStore, graph: &GraphId, index: u64) {
        write_text(store, graph, (index, &format!("rebuildneedle{index}")));
    }

    /// Writes a subject of its own for each index.
    pub(super) fn write_text(store: &GraphStore, graph: &GraphId, (index, text): (u64, &str)) {
        let actor = crate::ActorId::from_bytes([43; 32]);
        let mut clock = crate::VectorClock::new();
        clock.advance(actor, index + 1);
        let graph_tid = graph_term(store, graph);
        let subject = store
            .encode_term(&EncodedTerm::from_subject_id(&format!(
                "urn:test:rebuild-writes#s{index}"
            )))
            .unwrap();
        let predicate = store
            .encode_term(&EncodedTerm::from_named_node(&crate::vocab::schema_name()))
            .unwrap();
        let object = store
            .encode_term(&EncodedTerm(format!("\"{text}\"")))
            .unwrap();
        let mut batch = store.new_batch();
        store
            .insert_quad(
                &mut batch,
                crate::store::QuadAdd {
                    quad: crate::store::EncodedQuad {
                        graph: graph_tid,
                        subject,
                        predicate,
                        object,
                    },
                    dot: crate::Dot {
                        actor,
                        counter: index + 1,
                    },
                },
            )
            .unwrap();
        store
            .set_vector_clock(
                &mut batch,
                crate::store::ClockUpdate {
                    graph_id: graph_tid,
                    clock: &clock,
                },
            )
            .unwrap();
        store
            .enqueue_fts(
                &mut batch,
                crate::store::FtsSubject {
                    graph_id: graph_tid,
                    subject,
                },
            )
            .unwrap();
        store.commit(batch).unwrap();
        store
            .set_graph_diagnostics(graph, &crate::GraphDiagnostics::default())
            .unwrap();
    }

    /// A finished rebuild scan must not chase writes that land between drain passes.
    #[test]
    fn rebuild_outpaces_writes() {
        let dir = tempdir().unwrap();
        let store = GraphStore::open(dir.path()).unwrap();
        let graph = GraphId::new("urn:test:rebuild-writes");
        store.create_graph(&graph).unwrap();
        write_needle(&store, &graph, 0);
        let search = SearchIndex::open_in_memory().unwrap();
        search.bind_store(&store).unwrap();
        assert!(store.search_coverage().unwrap().unwrap().rebuild.is_some());
        write_needle(&store, &graph, 1);

        let flushed = store.current_dirty_token();
        let mut target = flushed;
        let mut settled = false;
        for index in 2..66 {
            let progress = search
                .drain_queues(
                    &store,
                    DrainRequest {
                        bound: QueueBound {
                            chunk: 50,
                            max_token: Some(target),
                        },
                        control: DrainControl::default(),
                    },
                )
                .unwrap();
            assert!(progress.failures.is_empty(), "{:?}", progress.failures);
            write_needle(&store, &graph, index);
            let raised = progress.recovery.is_some_and(|recovery| recovery > target);
            target = target.max(progress.recovery.unwrap_or(0));
            if !progress.remaining && !raised {
                settled = true;
                break;
            }
        }
        assert!(settled, "the rebuild chased the live write token");
        search.complete_coverage(&store, target).unwrap();
        let coverage = store.search_coverage().unwrap().unwrap();
        assert!(coverage.rebuild.is_none());
        assert!(coverage.covered >= flushed);
        for index in 0..2 {
            let query = format!("rebuildneedle{index}");
            assert_eq!(1, search.search(&query, 10).unwrap().len(), "{query}");
        }
    }

    /// A flush owing a whole rebuild must finish while another thread keeps writing.
    #[test]
    fn rebuild_flush_finishes() {
        use std::sync::atomic::AtomicUsize;

        let dir = tempdir().unwrap();
        let graph = GraphId::new("urn:test:rebuild-flush");
        {
            let node = crate::CraqleNode::open(dir.path()).unwrap();
            node.create_crate(&writer_auth(), crate_request(&graph, "rebuildflush", true))
                .unwrap();
        }
        let search = Arc::new(SearchIndex::open_in_memory().unwrap());
        search.arm_stage_gate();
        let node = crate::CraqleNode::from_store_and_search(
            reopen_store(dir.path()),
            search.clone(),
            crate::CraqleOptions::new(),
        );
        search.await_stage_gate();

        let stop = AtomicBool::new(false);
        let written = AtomicUsize::new(0);
        let (first, first_written) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let mut index = 0;
                while !stop.load(Ordering::SeqCst) {
                    let name = format!("Rebuild Entity {index}");
                    let entity = format!("data/rebuild-{index:05}.dat");
                    let added = node.add_data_entity_with_triples(
                        &writer_auth(),
                        &graph,
                        &entity,
                        "http://schema.org/MediaObject",
                        &name,
                        Vec::new(),
                    );
                    if added.is_err() {
                        break;
                    }
                    index += 1;
                    written.store(index, Ordering::SeqCst);
                    let _ = first.send(());
                }
            });
            let started = first_written.recv_timeout(Duration::from_secs(60));
            // Writes now land while the worker still owes the rebuild.
            search.release_stage_gate();
            let before = written.load(Ordering::SeqCst);
            let flushed = node.flush_search(&crate::SearchFlushOptions {
                timeout: Some(Duration::from_secs(120)),
                ..crate::SearchFlushOptions::default()
            });
            stop.store(true, Ordering::SeqCst);
            started.unwrap();
            flushed.unwrap();
            let coverage = node.store.search_coverage().unwrap().unwrap();
            assert!(coverage.rebuild.is_none());
            assert_eq!(1, search.search("rebuildflush", 10).unwrap().len());
            for index in 0..before {
                let query = format!("\"Rebuild Entity {index}\"");
                assert!(!search.search(&query, 10).unwrap().is_empty(), "{query}");
            }
        });
    }

    #[test]
    fn failure_tracks_oldest() {
        let graph = GraphId::new("urn:test:failure-oldest");
        let state = RetryState {
            id: graph_queue_id(QueueKind::Reindex, &graph),
            owed_from: 5,
            target: 100,
            attempts: 1,
            retry_at_ms: u64::MAX,
            code: "item-too-large".to_string(),
            error_kind: crate::CraqleErrorKind::QueryLimit,
        };

        let failure = drain_failure(&state, "oversized");
        assert_eq!(5, failure.owed_from);
        assert_eq!(100, failure.target);
        assert!(failure.owed_from <= 50);
        assert!(failure.owed_from > 4);
    }

    #[test]
    fn generation_isolates_graphs() {
        let index = SearchIndex::open_in_memory().unwrap();
        let first = GraphId::new("urn:test:generation-first");
        let second = GraphId::new("urn:test:generation-second");
        index.publish_rows(vec![
            GraphGeneration {
                graph: first.clone(),
                active: Some(GenerationId(2)),
                covered: 1,
            },
            GraphGeneration {
                graph: second.clone(),
                active: Some(GenerationId(3)),
                covered: 1,
            },
        ]);
        {
            let mut writer = index.writer().unwrap();
            index
                .add_document(
                    &mut writer,
                    ResourceDoc {
                        graph_id: first.as_str(),
                        subject_iri: "urn:test:stale",
                        generation: GenerationId(3),
                        all_text: Some("collisionneedle"),
                        policy: &[],
                        delete_existing: true,
                    },
                )
                .unwrap();
            index
                .add_document(
                    &mut writer,
                    ResourceDoc {
                        graph_id: second.as_str(),
                        subject_iri: "urn:test:active",
                        generation: GenerationId(3),
                        all_text: Some("collisionneedle"),
                        policy: &[],
                        delete_existing: true,
                    },
                )
                .unwrap();
        }
        index.commit().unwrap();

        assert!(
            index
                .search_in_graph(first.as_str(), "collisionneedle", 10)
                .unwrap()
                .is_empty()
        );
        let hits = index.search("collisionneedle", 10).unwrap();
        assert_eq!(1, hits.len());
        assert_eq!(second.as_str(), hits[0].graph_id);
    }

    #[test]
    fn authorization_precedes_topk() {
        let index = SearchIndex::open_in_memory().unwrap();
        for value in 0..20 {
            let graph = format!("urn:test:hidden:{value:02}");
            index
                .index_resource(
                    &graph,
                    &format!("urn:test:item:{value:02}"),
                    Some("rankneedle"),
                )
                .unwrap();
        }
        let visible = "urn:test:visible";
        index
            .index_resource(visible, "urn:test:wanted", Some("rankneedle"))
            .unwrap();
        index.commit().unwrap();
        let allows = |graph: &str, _: &[u8]| Ok(graph == visible);

        let hits = index
            .search_authorized(AuthorizedQuery {
                query: "rankneedle",
                limit: 1,
                subject: None,
                allows: &allows,
            })
            .unwrap();
        assert_eq!(1, hits.len());
        assert_eq!(visible, hits[0].graph_id);
    }

    #[test]
    fn authorized_ties_stable() {
        let index = SearchIndex::open_in_memory().unwrap();
        for value in (0..20).rev() {
            index
                .index_resource(
                    "urn:test:stable",
                    &format!("urn:test:item:{value:02}"),
                    Some("stableneedle"),
                )
                .unwrap();
        }
        index.commit().unwrap();
        let allows = |_: &str, _: &[u8]| Ok(true);
        let first = index
            .search_authorized(AuthorizedQuery {
                query: "stableneedle",
                limit: 1,
                subject: None,
                allows: &allows,
            })
            .unwrap();
        let page = index
            .search_authorized(AuthorizedQuery {
                query: "stableneedle",
                limit: 5,
                subject: None,
                allows: &allows,
            })
            .unwrap();

        assert_eq!(first[0].subject_iri, page[0].subject_iri);
        assert!(page.windows(2).all(|pair| {
            stable_hit_key(&pair[0].graph_id, &pair[0].subject_iri)
                < stable_hit_key(&pair[1].graph_id, &pair[1].subject_iri)
        }));
    }

    /// Field values for a hand-built document whose metadata may be missing or malformed.
    pub(super) struct RawDoc<'a> {
        pub(super) scope: Option<Vec<u8>>,
        pub(super) stable: Option<Vec<u8>>,
        pub(super) identity: Option<(&'a str, &'a str)>,
        /// Indexed key that ordinary cleanup deletes by.
        pub(super) key: Option<Vec<u8>>,
    }

    pub(super) const RAW_GRAPH: &str = "urn:test:raw-graph";
    pub(super) const RAW_SUBJECT: &str = "urn:test:raw-subject";

    impl RawDoc<'_> {
        pub(super) fn valid(index: &SearchIndex) -> Self {
            Self {
                scope: Some(generation_scope(
                    index.index_id,
                    RAW_GRAPH,
                    DIRECT_GENERATION,
                )),
                stable: Some(stable_hit_key(RAW_GRAPH, RAW_SUBJECT).to_vec()),
                identity: Some((RAW_GRAPH, RAW_SUBJECT)),
                key: Some(doc_key(RAW_GRAPH, DIRECT_GENERATION, RAW_SUBJECT)),
            }
        }
    }

    pub(super) fn write_raw(index: &SearchIndex, raw: RawDoc<'_>) {
        let mut document = TantivyDocument::default();
        if let Some(key) = raw.key {
            document.add_bytes(index.f_doc_key, &key);
        }
        if let Some((graph, subject)) = raw.identity {
            document.add_text(index.f_graph_id, graph);
            document.add_text(index.f_subject_iri, subject);
        }
        if let Some(scope) = raw.scope {
            document.add_bytes(index.f_generation_scope, &scope);
        }
        if let Some(stable) = raw.stable {
            document.add_bytes(index.f_stable_key, &stable);
        }
        document.add_text(index.f_all_text, "rawneedle");
        index.writer().unwrap().add_document(document).unwrap();
        index.write_epoch.fetch_add(1, Ordering::SeqCst);
        index.commit().unwrap();
    }

    /// A key finds the documents of one generation, or of one graph, and nobody else's.
    #[test]
    fn keys_find_theirs() {
        let index = SearchIndex::open_in_memory().unwrap();
        let docs = [("a", 1), ("a", 257), ("a", u64::MAX), ("b", 1)];
        for (graph, generation) in docs {
            for subject in ["urn:one", "urn:two"] {
                let doc = ResourceDoc {
                    graph_id: graph,
                    subject_iri: subject,
                    generation: GenerationId(generation),
                    all_text: None,
                    policy: &[],
                    delete_existing: true,
                };
                index
                    .add_document(&mut index.writer().unwrap(), doc)
                    .unwrap();
            }
        }
        index.commit().unwrap();
        let count = || index.pin_view().searcher.num_docs();
        assert_eq!(count(), 8);
        let one = generation_key("a", GenerationId(1));
        for (key, left) in [(one, 6), (name_hash("a").to_vec(), 2)] {
            let query = KeyedDocs::new(index.f_doc_key, vec![key]);
            index.writer().unwrap().delete_query(query).unwrap();
            index.write_epoch.fetch_add(1, Ordering::SeqCst);
            index.commit().unwrap();
            assert_eq!(count(), left);
        }
    }

    pub(super) fn raw_search(index: &SearchIndex) -> Result<Vec<SearchHit>> {
        index.search_in_graphs(GraphSetQuery {
            graphs: &[GraphId::new(RAW_GRAPH)],
            query: "rawneedle",
            limit: 8,
        })
    }

    #[test]
    fn damaged_metadata_errors() {
        type Damage = fn(&mut RawDoc<'static>);
        // Attributable damage owes a graph reindex; damage without a trusted scope, a rebuild.
        let cases: [(&str, Damage, &str, (bool, bool)); 7] = [
            (
                "missing scope",
                |raw| raw.scope = None,
                "metadata column",
                (false, true),
            ),
            (
                "missing stable",
                |raw| raw.stable = None,
                "metadata column",
                (true, false),
            ),
            (
                "short scope",
                |raw| raw.scope = Some(vec![0; 8]),
                "generation scope",
                (false, true),
            ),
            (
                "short stable",
                |raw| raw.stable = Some(vec![0; 16]),
                "stable key",
                (true, false),
            ),
            (
                "no identity",
                |raw| raw.identity = None,
                "stored identity",
                (true, false),
            ),
            (
                "foreign identity",
                |raw| raw.identity = Some(("urn:test:elsewhere", RAW_SUBJECT)),
                "stored identity",
                (true, false),
            ),
            (
                "foreign graph",
                |raw| {
                    raw.identity = Some(("urn:test:elsewhere", RAW_SUBJECT));
                    raw.stable = Some(stable_hit_key("urn:test:elsewhere", RAW_SUBJECT).to_vec());
                },
                "stored identity",
                (true, false),
            ),
        ];
        for (label, damage, expected, repairs) in cases {
            let index = SearchIndex::open_in_memory().unwrap();
            index.set_generation(RAW_GRAPH, Some(DIRECT_GENERATION));
            let mut raw = RawDoc::valid(&index);
            damage(&mut raw);
            write_raw(&index, raw);
            let error = raw_search(&index).expect_err(label);
            assert!(
                matches!(error, SearchError::Damaged { detail } if detail == expected),
                "{label}: {error:?}"
            );
            assert_eq!(error.kind(), crate::CraqleErrorKind::CorruptDerivedData);
            assert_eq!(repairs, owed_repairs(&index), "{label}");
        }
    }

    /// Whether the raw graph owes a targeted reindex and whether a whole rebuild is owed.
    fn owed_repairs(index: &SearchIndex) -> (bool, bool) {
        let intents = index.damaged.lock().unwrap();
        (
            intents.graphs.get(RAW_GRAPH) == Some(&DIRECT_GENERATION),
            index.rebuild_owed.pending().is_some(),
        )
    }

    #[test]
    fn inactive_generation_skipped() {
        let index = SearchIndex::open_in_memory().unwrap();
        index.set_generation(RAW_GRAPH, Some(DIRECT_GENERATION));
        write_raw(&index, RawDoc::valid(&index));
        let mut stale = RawDoc::valid(&index);
        stale.scope = Some(generation_scope(
            index.index_id,
            RAW_GRAPH,
            GenerationId(99),
        ));
        stale.stable = Some(vec![0; 16]);
        write_raw(&index, stale);
        let hits = raw_search(&index).unwrap();
        assert_eq!(1, hits.len());
        assert_eq!(RAW_SUBJECT, hits[0].subject_iri);
        assert_eq!((false, false), owed_repairs(&index));
        assert_eq!(0, index.pending_repairs());
    }

    #[test]
    fn candidates_pin_view() {
        let budget = MemoryBudget::new(1 << 30, 256 << 20).with_search_writer(20_000_000);
        let mut index = SearchIndex::memory_with_budget(budget).unwrap();
        for subject in 0..10_001 {
            index
                .index_resource(
                    "urn:test:candidates",
                    &format!("urn:test:old:{subject}"),
                    Some("needle"),
                )
                .unwrap();
        }
        index.commit().unwrap();
        let allows = |_: &str, _: &[u8]| Ok::<_, SearchError>(true);
        let check = || Ok::<_, SearchError>(());
        let prepared = std::cell::Cell::new(false);
        let prepare = || {
            prepared.set(true);
            index
                .index_resource("urn:test:candidates", "urn:test:new", Some("needle"))
                .unwrap();
            index.commit().unwrap();
            Ok(Some(vec!["urn:test:new".to_owned()]))
        };
        let hits = index
            .collect_complete(FilterQuery {
                query: "needle",
                limit: 10,
                subject: None,
                allows: &allows,
                check: &check,
                candidates: Some(&prepare),
            })
            .unwrap();
        assert!(prepared.get());
        assert!(hits.is_empty());
        let subjects = || Ok::<_, SearchError>(Some(vec!["urn:test:new".to_owned()]));
        let hits = index
            .collect_complete(FilterQuery {
                query: "needle",
                limit: 10,
                subject: None,
                allows: &allows,
                check: &check,
                candidates: Some(&subjects),
            })
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].subject_iri, "urn:test:new");
        for graph in 0..11 {
            index
                .index_resource(
                    &format!("urn:test:expansion:{graph}"),
                    "urn:test:repeated",
                    Some("other"),
                )
                .unwrap();
        }
        index.commit().unwrap();
        // Admission no longer declines on whole-index subject postings, so the candidate
        // restriction applies even though "urn:test:repeated" occurs in many graphs.
        let repeated = || Ok::<_, SearchError>(Some(vec!["urn:test:repeated".to_owned()]));
        let restricted = index
            .collect_complete(FilterQuery {
                query: "needle",
                limit: 1,
                subject: None,
                allows: &allows,
                check: &check,
                candidates: Some(&repeated),
            })
            .unwrap();
        assert!(restricted.is_empty());
        let cancelled = std::cell::Cell::new(false);
        let prepare = || {
            cancelled.set(true);
            Ok::<_, SearchError>(Some(Vec::new()))
        };
        let check = || {
            if cancelled.get() {
                Err(SearchError::Cancelled)
            } else {
                Ok(())
            }
        };
        assert!(matches!(
            index.collect_complete(FilterQuery {
                query: "needle",
                limit: 10,
                subject: None,
                allows: &allows,
                check: &check,
                candidates: Some(&prepare),
            }),
            Err(SearchError::Cancelled)
        ));
        index.prepared_bytes = 20_480;
        let fallback = index
            .collect_complete(FilterQuery {
                query: "needle",
                limit: 10,
                subject: None,
                allows: &allows,
                check: &|| Ok(()),
                candidates: Some(&subjects),
            })
            .unwrap();
        assert_eq!(fallback.len(), 11);
        index.prepared_bytes = 128;
        assert!(matches!(
            index.collect_complete(FilterQuery {
                query: "needle",
                limit: 10,
                subject: None,
                allows: &allows,
                check: &|| Ok(()),
                candidates: Some(&subjects),
            }),
            Err(SearchError::ItemTooLarge { .. })
        ));
    }

    #[test]
    fn scope_cache_isolated() {
        let mut index = SearchIndex::open_in_memory().unwrap();
        index
            .writer()
            .unwrap()
            .set_merge_policy(Box::new(tantivy::indexer::NoMergePolicy));
        index.hooks.exhaustive.store(true, Ordering::SeqCst);
        for subject in ["urn:test:a", "urn:test:b", "urn:test:c"] {
            index
                .index_resource("urn:test:scope:a", subject, Some("needle"))
                .unwrap();
        }
        index.commit().unwrap();
        merge_all(&index);
        assert_eq!(index.search("needle", 3).unwrap().len(), 3);
        assert_eq!(index.hooks.scope_decodes.load(Ordering::SeqCst), 1);
        index
            .index_resource("urn:test:scope:b", "urn:test:d", Some("needle"))
            .unwrap();
        index.commit().unwrap();
        let allows = |graph: &str, _: &[u8]| Ok::<_, SearchError>(graph == "urn:test:scope:b");
        let hits = index
            .collect_complete(FilterQuery {
                candidates: None,
                query: "needle",
                limit: 4,
                subject: None,
                allows: &allows,
                check: &|| Ok(()),
            })
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].graph_id, "urn:test:scope:b");
        assert_eq!(index.hooks.scope_decodes.load(Ordering::SeqCst), 3);
        let view = index.pin_view();
        let reader = &view.searcher.segment_readers()[0];
        let (scopes, stable) = index.metadata_columns(&view, reader).unwrap();
        let mut cache = None;
        let mut request = ActiveDoc {
            view: &view,
            scopes: scopes.as_ref(),
            stable: stable.as_ref(),
            doc: 0,
            allows: &allows,
            scope_cache: &mut cache,
        };
        index.read_scope(&mut request).unwrap();
        index.hooks.metadata_io.store(true, Ordering::SeqCst);
        assert!(matches!(
            index.read_scope(&mut request),
            Err(SearchError::Io(_))
        ));
        index.prepared_bytes = 32;
        let mut cache = None;
        request.scope_cache = &mut cache;
        index.read_scope(&mut request).unwrap();
        assert!(cache.is_none());
    }

    #[test]
    fn metadata_io_fails() {
        let index = SearchIndex::open_in_memory().unwrap();
        index.set_generation(RAW_GRAPH, Some(DIRECT_GENERATION));
        write_raw(&index, RawDoc::valid(&index));
        index.hooks.metadata_io.store(true, Ordering::SeqCst);
        let error = raw_search(&index).unwrap_err();
        assert!(matches!(error, SearchError::Io(_)), "{error:?}");
        assert_eq!((false, true), owed_repairs(&index));
        assert_eq!(1, raw_search(&index).unwrap().len());
    }

    #[test]
    fn repair_overflow_escalates() {
        let index = SearchIndex::open_in_memory().unwrap();
        for graph in 0..=DAMAGED_GRAPHS {
            let graph = format!("urn:test:overflow:{graph}");
            index.set_generation(&graph, Some(DIRECT_GENERATION));
            let scope = generation_scope(index.index_id, &graph, DIRECT_GENERATION);
            index.mark_damaged(&index.pin_view(), Some(&scope));
        }
        assert_eq!(DAMAGED_GRAPHS, index.pending_repairs());
        assert!(index.rebuild_owed.pending().is_some());
    }

    /// Opens a bound store and index whose raw graph has one document with no stable key.
    pub(super) fn damaged_store(dir: &Path) -> (GraphStore, SearchIndex) {
        let store = GraphStore::open(dir).unwrap();
        let index = SearchIndex::open_in_memory().unwrap();
        index.bind_store(&store).unwrap();
        let graph = GraphId::new(RAW_GRAPH);
        store.create_graph(&graph).unwrap();
        store
            .set_graph_diagnostics(&graph, &crate::GraphDiagnostics::default())
            .unwrap();
        drain_all(&index, &store);
        assert!(!queued_reindex(&store));
        index.set_generation(RAW_GRAPH, Some(DIRECT_GENERATION));
        let mut raw = RawDoc::valid(&index);
        raw.stable = None;
        write_raw(&index, raw);
        (store, index)
    }

    /// Drains every queue up to the current target and returns the covered target.
    pub(super) fn drain_all(index: &SearchIndex, store: &GraphStore) -> u64 {
        let mut target = store.current_dirty_token();
        for _ in 0..64 {
            let progress = index
                .drain_queues(
                    store,
                    DrainRequest {
                        bound: QueueBound {
                            chunk: 50,
                            max_token: Some(target),
                        },
                        control: DrainControl::default(),
                    },
                )
                .unwrap();
            assert!(progress.failures.is_empty(), "{:?}", progress.failures);
            let raised = progress.recovery.is_some_and(|recovery| recovery > target);
            target = target.max(progress.recovery.unwrap_or(0));
            if !progress.remaining && !raised {
                return target;
            }
        }
        panic!("search queue made no bounded progress");
    }

    pub(super) fn queued_reindex(store: &GraphStore) -> bool {
        store
            .drain_reindex_queue(8)
            .unwrap()
            .iter()
            .any(|dirty| dirty.graph.as_str() == RAW_GRAPH)
    }

    #[test]
    fn failed_enqueue_retained() {
        let dir = tempdir().unwrap();
        let (store, index) = damaged_store(dir.path());
        index.set_retry_now(1_000);
        let error = raw_search(&index).unwrap_err();
        assert!(matches!(error, SearchError::Damaged { .. }), "{error:?}");

        store.arm_commit_failure();
        assert!(!index.queue_repairs(&store));
        assert_eq!(1, index.pending_repairs());
        assert!(!queued_reindex(&store));
        // Backoff defers the retry instead of spinning on the failing store.
        assert!(!index.queue_repairs(&store));
        assert!(!queued_reindex(&store));

        index.set_retry_now(1_000 + RETRY_MAX_MS);
        assert!(index.queue_repairs(&store));
        assert_eq!(0, index.pending_repairs());
        assert!(queued_reindex(&store));
        drain_all(&index, &store);
        assert_ne!(Some(DIRECT_GENERATION), index.active_generation(RAW_GRAPH));
        assert!(raw_search(&index).unwrap().is_empty());
    }

    #[test]
    fn stale_report_ignored() {
        let dir = tempdir().unwrap();
        let (store, index) = damaged_store(dir.path());
        raw_search(&index).unwrap_err();
        assert!(index.queue_repairs(&store));
        drain_all(&index, &store);
        let repaired = index.active_generation(RAW_GRAPH);
        assert_ne!(Some(DIRECT_GENERATION), repaired);

        // A reader still holding the replaced generation reports it again.
        let stale = generation_scope(index.index_id, RAW_GRAPH, DIRECT_GENERATION);
        index.mark_damaged(&index.pin_view(), Some(&stale));
        assert!(!index.queue_repairs(&store));
        assert_eq!(0, index.pending_repairs());
        assert!(!queued_reindex(&store));
        assert_eq!(repaired, index.active_generation(RAW_GRAPH));
    }

    /// Indexes one crate, then adds a document without a stable key to its generation.
    fn damage_node(dir: &Path, graph: &GraphId) -> crate::CraqleNode {
        let node = crate::CraqleNode::open(dir).unwrap();
        node.create_crate(
            &crate::AllowAllAuthorizer,
            crate_request(graph, "repairneedle", true),
        )
        .unwrap();
        node.flush_search_updates().unwrap();
        let generation = node.search.active_generation(graph.as_str()).unwrap();
        let mut document = TantivyDocument::default();
        document.add_text(node.search.f_graph_id, graph.as_str());
        document.add_text(node.search.f_subject_iri, "urn:test:damaged");
        let scope = generation_scope(node.search.index_id, graph.as_str(), generation);
        // No stable key: attributable damage that readers used to drop.
        document.add_bytes(node.search.f_generation_scope, &scope);
        document.add_text(node.search.f_all_text, "repairneedle");
        node.search
            .writer()
            .unwrap()
            .add_document(document)
            .unwrap();
        node.search.write_epoch.fetch_add(1, Ordering::SeqCst);
        node.search.commit().unwrap();
        node
    }

    fn repair_search(node: &crate::CraqleNode) -> crate::Result<Vec<SearchHit>> {
        node.search(
            &crate::AllowAllAuthorizer,
            crate::SearchRequest {
                query: "repairneedle",
                limit: 10,
            },
        )
    }

    /// Waits for the worker to hand every retained repair to the durable queue.
    fn await_accepted(node: &crate::CraqleNode) {
        let deadline = std::time::Instant::now() + Duration::from_secs(180);
        while node.search.pending_repairs() != 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "repair was never queued"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn damaged_graph_repaired() {
        let dir = tempdir().unwrap();
        let graph = GraphId::new("urn:test:damaged-repair");
        let node = damage_node(dir.path(), &graph);
        let generation = node.search.active_generation(graph.as_str()).unwrap();
        let pinned = node.search.pin_view();

        // Exactly one reader sees the damage; nothing searches again until it is repaired.
        let error = repair_search(&node).unwrap_err();
        assert_eq!(error.kind(), crate::CraqleErrorKind::CorruptDerivedData);
        await_accepted(&node);
        // A flush requested after durable acceptance targets the repair token.
        node.flush_search_updates().unwrap();
        assert_ne!(
            Some(generation),
            node.search.active_generation(graph.as_str())
        );
        let repaired = repair_search(&node).unwrap();
        assert_eq!(1, repaired.len());
        assert_eq!(graph.as_str(), repaired[0].graph_id);
        let scope = generation_scope(node.search.index_id, graph.as_str(), generation);
        assert!(pinned.generations.is_active(node.search.index_id, &scope));
    }

    #[test]
    fn accepted_repair_reopens() {
        let dir = tempdir().unwrap();
        let graph = GraphId::new("urn:test:damaged-reopen");
        let node = damage_node(dir.path(), &graph);
        repair_search(&node).unwrap_err();
        await_accepted(&node);
        drop(node);

        let node = crate::CraqleNode::open(dir.path()).unwrap();
        node.flush_search_updates().unwrap();
        let repaired = repair_search(&node).unwrap();
        assert_eq!(1, repaired.len());
        assert_eq!(graph.as_str(), repaired[0].graph_id);
    }

    const PRUNE_GRAPHS: usize = 12;

    fn prune_graph(index: usize) -> String {
        format!("urn:test:prune:graph:{}", index % PRUNE_GRAPHS)
    }

    /// Deterministic text with common, rare, and tied terms of varied frequency.
    fn prune_text(index: usize, round: usize) -> String {
        let mut state = (index as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ round as u64;
        let mut words = vec!["common"; index % 5 + 1];
        state ^= state >> 29;
        if state.is_multiple_of(17) {
            words.push("rare");
        }
        words.push(if state.is_multiple_of(2) {
            "alpha"
        } else {
            "beta"
        });
        if index.is_multiple_of(7) {
            return "tie filler".to_owned();
        }
        words.join(" ")
    }

    fn write_prune(index: &SearchIndex, (from, to): (usize, usize), round: usize) {
        for position in from..to {
            let graph = prune_graph(position);
            let subject = format!("urn:test:prune:subject:{position}");
            index
                .index_resource(&graph, &subject, Some(&prune_text(position, round)))
                .unwrap();
        }
        index.commit().unwrap();
    }

    fn merge_all(index: &SearchIndex) {
        let segments = index.index.searchable_segment_ids().unwrap();
        if segments.len() > 1 {
            index.writer().unwrap().merge(&segments).wait().unwrap();
        }
        index.reader.reload().unwrap();
        index.publish_searcher();
    }

    fn prune_hits(
        index: &SearchIndex,
        query: &str,
        (limit, sparse): (usize, bool),
    ) -> Vec<SearchHit> {
        let allows = |graph: &str, _: &[u8]| {
            Ok::<bool, SearchError>(!sparse || !graph.ends_with(":0") && !graph.ends_with(":3"))
        };
        let check = || Ok::<(), SearchError>(());
        index
            .collect_filtered(FilterQuery {
                candidates: None,
                query,
                limit,
                subject: None,
                allows: &allows,
                check: &check,
            })
            .unwrap()
    }

    /// Pruned hits must equal exhaustive hits, allowing score ties at the k-th boundary.
    fn assert_same_top(index: &SearchIndex, label: &str) -> usize {
        let before = index.hooks.pruned.load(Ordering::SeqCst);
        for query in ["common", "rare", "tie", "alpha beta", "common rare"] {
            for request in [
                (1, false),
                (10, false),
                (10, true),
                (100, false),
                (100, true),
            ] {
                index.hooks.exhaustive.store(true, Ordering::SeqCst);
                let oracle = prune_hits(index, query, request);
                index.hooks.exhaustive.store(false, Ordering::SeqCst);
                let pruned = prune_hits(index, query, request);
                let case = format!("{label} {query:?} {request:?}");
                assert_eq!(oracle.len(), pruned.len(), "{case}");
                let identity = |hit: &SearchHit| (hit.graph_id.clone(), hit.subject_iri.clone());
                if !query.contains(' ') {
                    for (left, right) in oracle.iter().zip(&pruned) {
                        assert_eq!(left.score.to_bits(), right.score.to_bits(), "{case}");
                    }
                }
                if oracle
                    .iter()
                    .zip(&pruned)
                    .all(|(left, right)| left.score.to_bits() == right.score.to_bits())
                {
                    let order = |hits: &[SearchHit]| hits.iter().map(identity).collect::<Vec<_>>();
                    assert_eq!(order(&oracle), order(&pruned), "{case}");
                    continue;
                }
                let tolerance = |score: f32| score.abs() * 1e-5 + 1e-6;
                for (left, right) in oracle.iter().zip(&pruned) {
                    assert!(
                        (left.score - right.score).abs() <= tolerance(left.score),
                        "{case}"
                    );
                }
                let boundary = oracle.last().map_or(0.0, |hit| hit.score);
                let firm = |hits: &[SearchHit]| {
                    hits.iter()
                        .filter(|hit| hit.score - boundary > tolerance(boundary))
                        .map(identity)
                        .collect::<BTreeSet<_>>()
                };
                assert_eq!(firm(&oracle), firm(&pruned), "{case}");
            }
        }
        index.hooks.pruned.load(Ordering::SeqCst) - before
    }

    #[test]
    fn segment_bounds_hold() {
        let terms: Vec<_> = [0, 1, 16, 63, 128, 255]
            .into_iter()
            .flat_map(|norm| [1, 2, 47, 95, 1_000, u32::MAX].map(|frequency| (norm, frequency)))
            .collect();
        let means = [2_f32.powi(-32), 0.25, 1.0, 16.0, 4_096.0, 2_f32.powi(32)];
        for local in means {
            for global in means {
                let scale = segment_scale(local, global).unwrap();
                let local = tantivy::query::Bm25Weight::for_one_term_without_explain(7, 100, local);
                let global =
                    tantivy::query::Bm25Weight::for_one_term_without_explain(7, 100, global);
                for &(left_norm, left_freq) in &terms {
                    for &(right_norm, right_freq) in &terms {
                        if local.score(left_norm, left_freq) >= local.score(right_norm, right_freq)
                        {
                            let bound = global.score(left_norm, left_freq);
                            let threshold = global.score(right_norm, right_freq).next_down();
                            assert!(bound >= scaled_threshold(threshold, scale));
                        }
                    }
                }
            }
        }
        for invalid in [
            0.0,
            -1.0,
            f32::NAN,
            f32::INFINITY,
            f32::MIN_POSITIVE,
            f32::MAX,
        ] {
            assert!(segment_scale(invalid, 1.0).is_none());
            assert!(segment_scale(1.0, invalid).is_none());
        }
    }

    #[test]
    fn skewed_pruning_matches() {
        let budget = MemoryBudget::new(1 << 30, 256 << 20).with_search_writer(20_000_000);
        let index = SearchIndex::memory_with_budget(budget).unwrap();
        index
            .writer()
            .unwrap()
            .set_merge_policy(Box::new(tantivy::indexer::NoMergePolicy));
        for (segment, count, padding) in [(0, 257, 500), (1, 2_048, 0), (2, 129, 50)] {
            for position in 0..count {
                let text = format!(
                    "{}{}",
                    "common ".repeat(position % 7 + 1),
                    "filler ".repeat(padding)
                );
                index
                    .index_resource(
                        &prune_graph(position),
                        &format!("urn:test:skew:{segment}:{position}"),
                        Some(&text),
                    )
                    .unwrap();
            }
            index.commit().unwrap();
        }
        assert_eq!(index.pin_view().searcher.segment_readers().len(), 3);
        assert!(assert_same_top(&index, "skewed") > 0);
    }

    #[test]
    fn commit_writes_segment() {
        let dir = tempdir().unwrap();
        // This budget would give the default writer eight threads, so up to eight segments.
        let budget = MemoryBudget::new(1 << 30, 256 << 20).with_search_writer(120_000_000);
        let index = SearchIndex::open_with_budget(dir.path(), budget).unwrap();
        for position in 0..64 {
            let subject = format!("urn:test:segment:{position}");
            index
                .index_resource("urn:test:segment", &subject, Some("segmentneedle"))
                .unwrap();
        }
        index.commit().unwrap();
        assert_eq!(1, index.pin_view().searcher.segment_readers().len());
        assert_eq!(64, index.search("segmentneedle", 100).unwrap().len());
    }

    #[test]
    fn tail_winner_preserved() {
        // One writer preserves the final posting's position in the partial block.
        let budget = MemoryBudget::new(1 << 30, 256 << 20).with_search_writer(20_000_000);
        let index = SearchIndex::memory_with_budget(budget).unwrap();
        let graph = "urn:test:tail";
        index.set_generation(graph, Some(DIRECT_GENERATION));
        for position in 0..269 {
            let repeats = match position {
                0 => 47,
                128 => 95,
                1..=127 => 1,
                _ => 0,
            };
            let subject = format!("urn:test:tail:{position}");
            let mut document = TantivyDocument::default();
            document.add_text(index.f_graph_id, graph);
            document.add_text(index.f_subject_iri, &subject);
            document.add_text(index.f_all_text, "needle ".repeat(repeats));
            document.add_bytes(
                index.f_generation_scope,
                &generation_scope(index.index_id, graph, DIRECT_GENERATION),
            );
            document.add_bytes(index.f_stable_key, &stable_hit_key(graph, &subject));
            index.writer().unwrap().add_document(document).unwrap();
        }
        index.write_epoch.fetch_add(1, Ordering::SeqCst);
        index.commit().unwrap();
        assert_eq!(index.pin_view().searcher.segment_readers().len(), 1);
        index.hooks.exhaustive.store(true, Ordering::SeqCst);
        let expected = index.search("needle", 1).unwrap();
        assert_eq!(expected[0].subject_iri, "urn:test:tail:128");
        index.hooks.exhaustive.store(false, Ordering::SeqCst);
        let actual = index.search("needle", 1).unwrap();
        assert_eq!(actual[0].subject_iri, expected[0].subject_iri);
        assert_eq!(actual[0].score.to_bits(), expected[0].score.to_bits());
    }

    #[test]
    fn pruned_matches_exhaustive() {
        let index = SearchIndex::open_in_memory().unwrap();
        // Background merges would race the explicit merges this test controls.
        index
            .writer()
            .unwrap()
            .set_merge_policy(Box::new(tantivy::indexer::NoMergePolicy));
        write_prune(&index, (0, 200), 0);
        write_prune(&index, (200, 400), 0);
        assert!(index.pin_view().searcher.segment_readers().len() > 1);
        assert!(assert_same_top(&index, "segments") > 0);

        merge_all(&index);
        assert!(
            assert_same_top(&index, "merged") > 0,
            "one segment must prune"
        );
        let before = index.hooks.pruned.load(Ordering::SeqCst);
        prune_hits(&index, "alpha beta", (10, false));
        assert_eq!(index.hooks.pruned.load(Ordering::SeqCst), before + 1);

        // Replacements and deletions leave dead documents inside the merged segment.
        write_prune(&index, (0, 120), 1);
        {
            let mut writer = index.writer().unwrap();
            for position in (120..400).step_by(9) {
                index.delete_doc(
                    &mut writer,
                    &DocIdentity {
                        graph_iri: prune_graph(position),
                        subject_iri: format!("urn:test:prune:subject:{position}"),
                        generation: DIRECT_GENERATION,
                    },
                );
            }
        }
        index.commit().unwrap();
        merge_all(&index);
        assert!(assert_same_top(&index, "updated") > 0);

        // Old-generation documents stay in the segment but must never enter or raise the threshold.
        index.set_generation(&prune_graph(1), Some(GenerationId(2)));
        index
            .seed_duplicate(&prune_graph(2), "urn:test:prune:subject:2")
            .unwrap();
        index.commit().unwrap();
        merge_all(&index);
        assert!(assert_same_top(&index, "switched") > 0);
        let hits = prune_hits(&index, "common", (400, false));
        assert!(hits.iter().all(|hit| hit.graph_id != prune_graph(1)));
    }

    /// Equal scores rank by key, whichever segment holds them, and few of them are unpacked.
    #[test]
    fn ties_match_exhaustive() {
        // One writer keeps the documents in the same order in every run.
        let budget = MemoryBudget::new(1 << 30, 256 << 20).with_search_writer(20_000_000);
        let index = SearchIndex::memory_with_budget(budget).unwrap();
        index
            .writer()
            .unwrap()
            .set_merge_policy(Box::new(tantivy::indexer::NoMergePolicy));
        for segment in 0..4 {
            for position in 0..300 {
                let subject = format!("urn:test:tied:{segment}:{position}");
                // Two scores with many documents each.
                let text = ["tied", "tied tied"][position % 2];
                index
                    .index_resource(&prune_graph(position), &subject, Some(text))
                    .unwrap();
            }
            // A second copy of a document of an earlier segment.
            if segment > 0 {
                let subject = format!("urn:test:tied:0:{segment}");
                index
                    .seed_duplicate(&prune_graph(segment), &subject)
                    .unwrap();
            }
            index.commit().unwrap();
        }
        assert!(index.pin_view().searcher.segment_readers().len() >= 4);
        for limit in [1, 2, 3, 5, 7, 11, 23, 50, 299, 1_199, 2_000] {
            for request in [(limit, false), (limit, true)] {
                index.hooks.exhaustive.store(true, Ordering::SeqCst);
                let oracle = prune_hits(&index, "tied", request);
                index.hooks.exhaustive.store(false, Ordering::SeqCst);
                let before = index.hooks.scope_decodes.load(Ordering::SeqCst);
                let hits = prune_hits(&index, "tied", request);
                let decoded = index.hooks.scope_decodes.load(Ordering::SeqCst) - before;
                let order = |hits: &[SearchHit]| -> Vec<_> {
                    let hits = hits.iter();
                    hits.map(|hit| (hit.subject_iri.clone(), hit.score.to_bits()))
                        .collect()
                };
                assert_eq!(order(&oracle), order(&hits), "{request:?}");
                assert!(limit > 50 || decoded < 800, "{decoded} for {request:?}");
            }
        }
    }

    #[test]
    fn duplicate_keeps_score() {
        let index = SearchIndex::open_in_memory().unwrap();
        let graph = "urn:test:duplicate-score";
        index.set_generation(graph, Some(DIRECT_GENERATION));
        {
            let mut writer = index.writer().unwrap();
            for text in ["boostneedle", "boostneedle boostneedle boostneedle"] {
                index
                    .add_document(
                        &mut writer,
                        ResourceDoc {
                            graph_id: graph,
                            subject_iri: "urn:test:subject",
                            generation: DIRECT_GENERATION,
                            all_text: Some(text),
                            policy: &[],
                            delete_existing: false,
                        },
                    )
                    .unwrap();
            }
        }
        index.commit().unwrap();
        let view = index.pin_view();
        let parser = QueryParser::for_index(&index.index, vec![index.f_all_text]);
        let query = parser.parse_query("boostneedle").unwrap();
        let raw = index
            .collect_top_docs(TopRequest {
                view: &view,
                query: &query,
                limit: 8,
            })
            .unwrap();
        let expected = raw
            .iter()
            .map(|hit| hit.score)
            .max_by(f32::total_cmp)
            .unwrap();
        let allows = |_: &str, _: &[u8]| Ok(true);
        let hits = index
            .search_authorized(AuthorizedQuery {
                query: "boostneedle",
                limit: 1,
                subject: None,
                allows: &allows,
            })
            .unwrap();

        assert_eq!(1, hits.len());
        assert_eq!(
            std::cmp::Ordering::Equal,
            hits[0].score.total_cmp(&expected)
        );
    }

    #[test]
    fn tail_scan_wraps() {
        let index = SearchIndex::open_in_memory().unwrap();
        let cursor = QueueCursor {
            token: 7,
            kind: QueueKind::Reindex,
            graph: TermId(9),
            subject: None,
        };
        index
            .scan_cursors
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .reindexes = Some(cursor);
        let page = QueuePage::<()> {
            entries: Vec::new(),
            next: Some(cursor),
            remaining: false,
            rows: 0,
            bytes: 0,
            oversized: None,
        };

        assert!(index.save_scan(ScanSave {
            kind: QueueKind::Reindex,
            page: &page,
            started: true,
        }));
        assert!(
            index
                .scan_cursors
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .reindexes
                .is_none()
        );
        assert!(!index.save_scan(ScanSave {
            kind: QueueKind::Reindex,
            page: &page,
            started: false,
        }));
    }

    #[test]
    fn pinned_view_survives() {
        let index = SearchIndex::open_in_memory().unwrap();
        let graph = GraphId::new("urn:test:pinned-generation");
        index
            .index_resource(graph.as_str(), "urn:test:old", Some("oldneedle"))
            .unwrap();
        index.commit().unwrap();
        let pinned = index.pin_view();

        {
            let mut writer = index.writer().unwrap();
            index
                .add_document(
                    &mut writer,
                    ResourceDoc {
                        graph_id: graph.as_str(),
                        subject_iri: "urn:test:new",
                        generation: GenerationId(2),
                        all_text: Some("newneedle"),
                        policy: &[],
                        delete_existing: true,
                    },
                )
                .unwrap();
        }
        index.commit().unwrap();
        assert_eq!(1, index.search("oldneedle", 10).unwrap().len());
        assert!(index.search("newneedle", 10).unwrap().is_empty());

        index.set_generation(graph.as_str(), Some(GenerationId(2)));
        assert!(index.search("oldneedle", 10).unwrap().is_empty());
        assert_eq!(1, index.search("newneedle", 10).unwrap().len());
        {
            let writer = index.writer().unwrap();
            let key = generation_key(graph.as_str(), DIRECT_GENERATION);
            let old = KeyedDocs::new(index.f_doc_key, vec![key]);
            writer.delete_query(old).unwrap();
            index.write_epoch.fetch_add(1, Ordering::SeqCst);
        }
        index.commit().unwrap();

        let parser = QueryParser::for_index(&index.index, vec![index.f_all_text]);
        let parsed = parser.parse_query("oldneedle").unwrap();
        let hits = index
            .collect_top_docs(TopRequest {
                view: &pinned,
                query: &parsed,
                limit: 10,
            })
            .unwrap();
        assert_eq!(1, hits.len());
        assert_eq!("urn:test:old", hits[0].subject_iri);
    }

    fn build_legacy_schema() -> Schema {
        let mut builder = SchemaBuilder::default();
        builder.add_text_field("doc_key", STRING | STORED);
        builder.add_text_field("graph_id", STRING | STORED);
        builder.add_text_field("subject_iri", STRING | STORED);
        builder.add_text_field("all_text", TEXT);
        builder.build()
    }

    #[test]
    fn indexes_and_searches() -> Result<()> {
        let idx = SearchIndex::open_in_memory()?;

        idx.index_resource(
            "http://example.org/graph1",
            "http://example.org/entity1",
            Some("Protein Structure Analysis A dataset about protein folding biology protein"),
        )?;

        idx.index_resource(
            "http://example.org/graph1",
            "http://example.org/entity2",
            Some("Climate Data Global temperature measurements climate weather"),
        )?;

        idx.commit()?;

        let hits = idx.search("protein", 10)?;
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].subject_iri, "http://example.org/entity1");
        assert_eq!(hits[0].graph_id, "http://example.org/graph1");

        Ok(())
    }

    #[test]
    fn searches_selected_graph() -> Result<()> {
        let idx = SearchIndex::open_in_memory()?;

        idx.index_resource(
            "http://example.org/graph1",
            "http://example.org/entity1",
            Some("Protein Data"),
        )?;

        idx.index_resource(
            "http://example.org/graph2",
            "http://example.org/entity2",
            Some("Protein Structures"),
        )?;

        idx.commit()?;

        let hits = idx.search_in_graph("http://example.org/graph1", "protein", 10)?;
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].graph_id, "http://example.org/graph1");

        let all_hits = idx.search("protein", 10)?;
        assert_eq!(all_hits.len(), 2);

        Ok(())
    }

    #[test]
    fn neutralizes_query_operators() -> Result<()> {
        let idx = SearchIndex::open_in_memory()?;

        idx.index_resource(
            "http://example.org/graph1",
            "http://example.org/entity1",
            Some("COVID-19 RNA-seq foo dataset"),
        )?;
        idx.index_resource(
            "http://example.org/graph1",
            "http://example.org/entity2",
            Some("bar"),
        )?;
        idx.commit()?;

        for query in ["COVID-19", "covid", "RNA-seq", "type:dataset"] {
            let hits = idx.search(query, 10)?;
            assert_eq!(hits.len(), 1, "query: {query}");
            assert_eq!(hits[0].subject_iri, "http://example.org/entity1");
        }

        let hits = idx.search("foo AND bar", 10)?;
        let subjects: HashSet<_> = hits.iter().map(|hit| hit.subject_iri.as_str()).collect();
        assert_eq!(subjects.len(), 2);
        assert!(subjects.contains("http://example.org/entity1"));
        assert!(subjects.contains("http://example.org/entity2"));

        Ok(())
    }

    #[test]
    fn folding_matches_diacritics() -> Result<()> {
        let idx = SearchIndex::open_in_memory()?;

        idx.index_resource(
            "http://example.org/graph1",
            "http://example.org/entity1",
            Some("Forschung an der Universität"),
        )?;
        idx.commit()?;

        for query in ["universität", "universitat"] {
            let hits = idx.search(query, 10)?;
            assert_eq!(hits.len(), 1, "query: {query}");
            assert_eq!(hits[0].subject_iri, "http://example.org/entity1");
        }

        Ok(())
    }

    /// Queue entries newer than a reindex cutoff must survive its clear.
    #[test]
    fn reindex_preserves_writes() {
        let dir = tempdir().unwrap();
        let node = crate::CraqleNode::open(dir.path()).unwrap();
        let auth = crate::AllowAllAuthorizer;
        let graph = crate::core::GraphId::new("urn:test:reindex-late-write");

        node.create_crate(
            &auth,
            crate::CreateCrateRequest::new(
                graph.clone(),
                "Reindex Dataset",
                "Baseline crate",
                "2025-01-01",
                None,
                crate::core::GraphPolicy::default(),
            ),
        )
        .unwrap();
        node.flush_search_updates().unwrap();

        let (reached, scanned) = std::sync::mpsc::channel();
        let (release, go) = std::sync::mpsc::channel();
        node.set_reindex_gate(reached, go);
        std::thread::scope(|scope| {
            scope.spawn(|| node.reindex_search().unwrap());
            scanned.recv().unwrap();
            // Keep the background indexer off this write, so what makes it
            // searchable is the queue entry surviving the clear.
            node.search.arm_drain_panic();
            node.add_data_entity_with_triples(
                &auth,
                &graph,
                "data/late.dat",
                "http://schema.org/MediaObject",
                "Latewrite Entity",
                Vec::new(),
            )
            .unwrap();
            release.send(()).unwrap();
        });

        // The first flush may be the one that spends the armed panic.
        let _ = node.flush_search_updates();
        node.flush_search_updates().unwrap();

        let hits = node
            .search(
                &auth,
                crate::SearchRequest {
                    query: "latewrite",
                    limit: 10,
                },
            )
            .unwrap();
        assert!(hits.iter().any(|hit| hit.subject_iri.contains("late.dat")));
    }

    #[test]
    fn https_schema_indexed() {
        let dir = tempdir().unwrap();
        let node = crate::CraqleNode::open(dir.path()).unwrap();
        let graph = crate::core::GraphId::new("urn:test:https-schema-search");
        let auth = crate::AllowAllAuthorizer;
        let document = serde_json::json!({
            "@context": [
                "https://w3id.org/ro/crate/1.2/context",
                {"description": "https://schema.org/description"}
            ],
            "@graph": [
                {
                    "@id": "ro-crate-metadata.json",
                    "@type": "CreativeWork",
                    "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"},
                    "about": {"@id": graph.as_str()}
                },
                {
                    "@id": graph.as_str(),
                    "@type": "Dataset",
                    "name": "HTTPS Context Crate",
                    "description": "Contains contextneedle in its description",
                    "http://schema.org/description": "Contains contextneedle in its description",
                    "datePublished": "2025-01-01",
                    "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"}
                }
            ]
        });

        node.apply_rocrate_document_with_policy(
            &auth,
            graph.clone(),
            &document.to_string(),
            crate::core::GraphPolicy::default(),
        )
        .unwrap();
        node.flush_search_updates().unwrap();

        let hits = node
            .search(
                &auth,
                crate::SearchRequest {
                    query: "contextneedle",
                    limit: 10,
                },
            )
            .unwrap();
        assert!(
            hits.iter()
                .any(|hit| hit.graph_id == graph.as_str() && hit.subject_iri == graph.as_str())
        );
    }

    #[test]
    fn upsert_replaces_document() -> Result<()> {
        let idx = SearchIndex::open_in_memory()?;

        idx.index_resource(
            "http://example.org/graph1",
            "http://example.org/entity1",
            Some("Old Name"),
        )?;
        idx.commit()?;

        idx.index_resource(
            "http://example.org/graph1",
            "http://example.org/entity1",
            Some("New Name"),
        )?;
        idx.commit()?;

        let hits = idx.search("name", 10)?;
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].subject_iri, "http://example.org/entity1");

        Ok(())
    }

    #[test]
    fn subjects_remain_scoped() -> Result<()> {
        let idx = SearchIndex::open_in_memory()?;

        idx.index_resource(
            "http://example.org/graph1",
            "http://example.org/graph1",
            Some("Graph One Root"),
        )?;
        idx.index_resource(
            "http://example.org/graph2",
            "http://example.org/graph2",
            Some("Graph Two Root"),
        )?;
        idx.commit()?;

        let graph1_hits = idx.search_in_graph("http://example.org/graph1", "graph", 10)?;
        let graph2_hits = idx.search_in_graph("http://example.org/graph2", "graph", 10)?;

        assert_eq!(graph1_hits.len(), 1);
        assert_eq!(graph2_hits.len(), 1);
        assert_eq!(graph1_hits[0].graph_id, "http://example.org/graph1");
        assert_eq!(graph2_hits[0].graph_id, "http://example.org/graph2");

        Ok(())
    }

    #[test]
    fn indexes_subject_identifiers() -> Result<()> {
        let idx = SearchIndex::open_in_memory()?;

        idx.index_resource("http://example.org/graph1", "urn:test:dataset123", None)?;
        idx.commit()?;

        let hits = idx.search("dataset123", 10)?;
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].subject_iri, "urn:test:dataset123");

        Ok(())
    }

    #[test]
    fn persistent_index_reopens() -> Result<()> {
        let dir = tempdir().unwrap();

        let idx = SearchIndex::open(dir.path())?;
        let index_id = idx.index_id();
        assert!(idx.needs_rebuild());
        idx.index_resource(
            "http://example.org/graph1",
            "http://example.org/entity1",
            Some("persisted proteomics record"),
        )?;
        idx.commit()?;
        drop(idx);

        let reopened = SearchIndex::open(dir.path())?;
        assert_eq!(index_id, reopened.index_id());
        assert!(!reopened.needs_rebuild());
        reopened.set_generation("http://example.org/graph1", Some(DIRECT_GENERATION));
        let hits = reopened.search_in_graph("http://example.org/graph1", "proteomics", 10)?;
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].subject_iri, "http://example.org/entity1");

        Ok(())
    }

    #[test]
    fn foreign_index_rebuilds() {
        let dir = tempdir().unwrap();
        let store = GraphStore::open(dir.path().join("store")).unwrap();
        let first = SearchIndex::open(dir.path().join("first")).unwrap();
        store
            .advance_search_coverage(&crate::search::queue::SearchCoverage {
                format: crate::search::queue::SEARCH_META_FORMAT,
                index_id: first.index_id(),
                index_revision: first.index.load_metas().unwrap().opstamp,
                covered: store.current_dirty_token(),
                rebuild: None,
                manifest_count: 0,
                manifest_hash: [0; 32],
                manifest_epoch: 0,
            })
            .unwrap();

        let foreign_path = dir.path().join("foreign");
        let seeded = SearchIndex::open(&foreign_path).unwrap();
        seeded
            .index_resource(
                "urn:test:foreign",
                "urn:test:foreign",
                Some("foreignneedle"),
            )
            .unwrap();
        seeded.commit().unwrap();
        let foreign_id = seeded.index_id();
        drop(seeded);
        let foreign = SearchIndex::open(&foreign_path).unwrap();
        assert_eq!(foreign_id, foreign.index_id());
        assert!(foreign.coverage_target(&store).unwrap().is_some());
        assert_eq!(0, foreign.reader.searcher().num_docs());
    }

    #[test]
    fn old_analyzer_rebuilt() {
        let dir = tempdir().unwrap();
        let graph = crate::core::GraphId::new("urn:test:search-analyzer-reindex");
        let auth = crate::AllowAllAuthorizer;

        {
            let node = crate::CraqleNode::open(dir.path()).unwrap();
            node.create_crate(
                &auth,
                crate::CreateCrateRequest::new(
                    graph.clone(),
                    "Analyzer Reindex Crate",
                    "Forschung an der Universität",
                    "2025-01-01",
                    Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
                    crate::core::GraphPolicy::default(),
                ),
            )
            .unwrap();
            node.flush_search_updates().unwrap();
        }

        let search_dir = dir.path().join("search");
        std::fs::remove_dir_all(&search_dir).unwrap();
        std::fs::create_dir_all(&search_dir).unwrap();
        let legacy_schema = build_legacy_schema();
        let legacy_index = Index::create_in_dir(&search_dir, legacy_schema.clone()).unwrap();
        let writer_bytes = usize::try_from(MemoryBudget::default().search_writer_bytes()).unwrap();
        let mut writer = legacy_index.writer(writer_bytes).unwrap();
        let mut doc = TantivyDocument::default();
        doc.add_text(
            legacy_schema.get_field("doc_key").unwrap(),
            format!("{}\u{1f}{}", graph.as_str(), graph.as_str()),
        );
        doc.add_text(legacy_schema.get_field("graph_id").unwrap(), graph.as_str());
        doc.add_text(
            legacy_schema.get_field("subject_iri").unwrap(),
            graph.as_str(),
        );
        doc.add_text(
            legacy_schema.get_field("all_text").unwrap(),
            "Forschung an der Universität",
        );
        writer.add_document(doc).unwrap();
        writer.commit().unwrap();
        drop(writer);
        drop(legacy_index);

        let reopened = crate::CraqleNode::open(dir.path()).unwrap();
        reopened.flush_search_updates().unwrap();
        let hits = reopened
            .search(
                &auth,
                crate::SearchRequest {
                    query: "universitat",
                    limit: 10,
                },
            )
            .unwrap();
        assert!(
            hits.iter()
                .any(|hit| hit.graph_id == graph.as_str() && hit.subject_iri == graph.as_str())
        );
    }

    // Poisoned derived state must repair itself.

    /// Panic while holding the writer lock, from a thread that is then joined.
    fn poison_writer(index: Arc<SearchIndex>) {
        let panicked = std::thread::spawn(move || {
            let _guard = index.writer.lock().unwrap();
            panic!("panic while holding the Tantivy writer");
        })
        .join();

        assert!(panicked.is_err(), "the poisoning thread must have panicked");
    }

    /// A poisoned writer must not turn every later index write into a panic.
    #[test]
    fn poisoned_writer_recovers() -> Result<()> {
        let index = Arc::new(SearchIndex::open_in_memory()?);
        index.index_resource("urn:g", "urn:before", Some("beforepoison"))?;
        index.commit()?;

        poison_writer(index.clone());
        assert!(index.writer.is_poisoned());

        // The very next write repairs the lock instead of panicking on it.
        index.index_resource("urn:g", "urn:after", Some("afterpoison"))?;
        index.commit()?;

        assert!(
            !index.writer.is_poisoned(),
            "the repair must clear the poison, not paper over it"
        );
        assert_eq!(1, index.search("afterpoison", 10)?.len());
        assert!(
            index.rebuild_owed.pending().is_some(),
            "the rollback discarded uncommitted work, so a rebuild is owed"
        );

        Ok(())
    }

    /// A second committer cannot finish before the in-flight commit it needs.
    #[test]
    fn commit_awaits_inflight() -> Result<()> {
        let index = Arc::new(SearchIndex::open_in_memory()?);
        index.index_resource("urn:g", "urn:subject", Some("barriertext"))?;
        index.hooks.commit.arm(Duration::from_millis(300));

        let stalled = {
            let index = index.clone();
            std::thread::spawn(move || index.commit())
        };
        index.hooks.commit.wait_entered();

        index.commit()?;
        assert_eq!(
            1,
            index.search("barriertext", 10)?.len(),
            "commit returned before the write it covers was visible"
        );

        stalled.join().expect("the stalled committer panicked")?;
        Ok(())
    }

    /// Poison recovery must re-derive rolled-back index state in one pass.
    #[test]
    fn poisoned_writer_reconverges() {
        let dir = tempdir().unwrap();
        let node = crate::CraqleNode::open(dir.path()).unwrap();
        let graph = crate::core::GraphId::new("urn:test:poison-reconverge");
        let auth = crate::AllowAllAuthorizer;
        let document = serde_json::json!({
            "@context": "https://w3id.org/ro/crate/1.2/context",
            "@graph": [
                {
                    "@id": "ro-crate-metadata.json",
                    "@type": "CreativeWork",
                    "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"},
                    "about": {"@id": graph.as_str()}
                },
                {
                    "@id": graph.as_str(),
                    "@type": "Dataset",
                    "name": "Crate holding poisonneedle",
                    "description": "Search writer recovery fixture",
                    "datePublished": "2025-01-01",
                    "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"}
                }
            ]
        });

        node.apply_rocrate_document_with_policy(
            &auth,
            graph.clone(),
            &document.to_string(),
            crate::core::GraphPolicy::default(),
        )
        .unwrap();
        node.flush_search_updates().unwrap();
        let found = |node: &crate::CraqleNode| {
            node.search(
                &auth,
                crate::SearchRequest {
                    query: "poisonneedle",
                    limit: 10,
                },
            )
            .unwrap()
            .len()
        };
        assert_eq!(1, found(&node));

        // Simulate unqueued stale index state that only re-derivation can repair.
        node.search.delete_graph_documents(graph.as_str()).unwrap();
        node.search.commit().unwrap();
        assert_eq!(0, found(&node));

        poison_writer(node.search.clone());

        node.flush_search_updates().unwrap();
        assert!(!node.search.writer.is_poisoned());
        assert_eq!(
            1,
            found(&node),
            "the recovery must re-derive the index from the store, in one pass"
        );
    }

    fn writer_auth() -> crate::GrantAuthorizer {
        crate::GrantAuthorizer::new(vec![crate::PermissionGrant::new(
            "/t/**",
            crate::PermissionLevel::Write,
        )])
    }

    pub(super) fn crate_request(
        graph: &GraphId,
        description: &str,
        public: bool,
    ) -> crate::CreateCrateRequest {
        crate::CreateCrateRequest::new(
            graph.clone(),
            "Search Fixture",
            description,
            "2025-01-01",
            None,
            crate::core::GraphPolicy {
                public,
                permission_paths: vec!["/t/search-fixture".to_string()],
            },
        )
    }

    /// One authorized request uses one search over one pinned reader.
    #[test]
    fn search_runs_once() {
        let dir = tempdir().unwrap();
        let node = crate::CraqleNode::open(dir.path()).unwrap();
        let writer = writer_auth();

        // Comfortably past the smallest over-fetch, so one pass cannot see the
        // whole matching corpus and call itself exhausted.
        for index in 0..80 {
            let graph = GraphId::new(&format!("urn:test:hidden-{index}"));
            node.create_crate(&writer, crate_request(&graph, "clusterneedle", false))
                .unwrap();
        }
        // Padded, so BM25 length normalization ranks the only readable match
        // below every hidden one.
        let padding = "filler ".repeat(200);
        let visible = GraphId::new("urn:test:visible-match");
        node.create_crate(
            &writer,
            crate_request(&visible, &format!("clusterneedle {padding}"), true),
        )
        .unwrap();
        node.flush_search_updates().unwrap();

        node.search.hooks.searches.store(0, Ordering::SeqCst);
        node.search.hooks.decoded.store(0, Ordering::SeqCst);
        let hits = node
            .search(
                &crate::GrantAuthorizer::default(),
                crate::SearchRequest {
                    query: "clusterneedle",
                    limit: 1,
                },
            )
            .unwrap();

        assert_eq!(1, hits.len(), "the one readable match must be returned");
        assert_eq!(visible.as_str(), hits[0].graph_id);
        assert_eq!(
            1,
            node.search.hooks.searches.load(Ordering::SeqCst),
            "a one-row page must not re-issue the query"
        );
        assert!(
            node.search.hooks.decoded.load(Ordering::SeqCst) <= 8,
            "decoded {} stored documents for a one-row page",
            node.search.hooks.decoded.load(Ordering::SeqCst)
        );
    }

    /// Reopen the store a dropped node left behind, so a drain can be stepped
    /// through without a background indexer racing it.
    fn reopen_store(dir: &Path) -> Arc<GraphStore> {
        Arc::new(GraphStore::open(dir.join("store")).unwrap())
    }

    fn graph_term(store: &GraphStore, graph: &GraphId) -> TermId {
        store
            .lookup_term(&EncodedTerm::from_named_node(&graph.0))
            .unwrap()
            .expect("the fixture graph must be interned")
    }

    #[test]
    fn page_replay_idempotent() {
        let dir = tempdir().unwrap();
        let graph = GraphId::new("urn:test:page-replay");
        {
            let node = crate::CraqleNode::open(dir.path()).unwrap();
            node.create_crate(&writer_auth(), crate_request(&graph, "currentneedle", true))
                .unwrap();
            node.flush_search_updates().unwrap();
        }

        let store = reopen_store(dir.path());
        let search = Arc::new(SearchIndex::open_in_memory().unwrap());
        search
            .index_resource(graph.as_str(), graph.as_str(), Some("legacyneedle"))
            .unwrap();
        search.commit().unwrap();
        let mut batch = store.new_batch();
        store
            .enqueue_fts_reindex(&mut batch, graph_term(&store, &graph))
            .unwrap();
        store.commit(batch).unwrap();
        let target = store.current_dirty_token();
        search.arm_page_gate();
        let control = DrainControl::default();

        let worker = {
            let store = store.clone();
            let search = search.clone();
            let graph = graph.clone();
            let control = control.clone();
            std::thread::spawn(move || {
                let _guard = search.lock_graph(graph.as_str());
                search.stage_graph(
                    GraphWork {
                        store: &store,
                        graph: &graph,
                        control: &control,
                        byte_limit: search.work_bytes(),
                    },
                    target,
                )
            })
        };
        search.await_page_gate();
        control.cancel();
        assert_eq!(1, search.search("legacyneedle", 10).unwrap().len());
        search.release_page_gate();
        assert!(matches!(
            worker.join().unwrap(),
            Err(SearchError::Cancelled)
        ));
        let request = GenerationRequest {
            index_id: search.index_id,
            graph: graph.clone(),
        };
        assert_eq!(
            None,
            store.search_stage(&request).unwrap().unwrap().cursor,
            "cursor must not move past an unrecorded committed page"
        );

        let resumed = DrainControl::default();
        loop {
            let outcome = {
                let _guard = search.lock_graph(graph.as_str());
                search
                    .stage_graph(
                        GraphWork {
                            store: &store,
                            graph: &graph,
                            control: &resumed,
                            byte_limit: search.work_bytes(),
                        },
                        target,
                    )
                    .unwrap()
            };
            if matches!(outcome, StageOutcome::Covered(_)) {
                break;
            }
        }
        assert!(search.search("legacyneedle", 10).unwrap().is_empty());
        assert_eq!(1, search.search("currentneedle", 10).unwrap().len());
    }

    #[test]
    fn cancel_keeps_waiter() {
        let dir = tempdir().unwrap();
        let graph = GraphId::new("urn:test:shared-waiter");
        let node = Arc::new(crate::CraqleNode::open(dir.path()).unwrap());
        node.create_crate(&writer_auth(), crate_request(&graph, "sharedneedle", true))
            .unwrap();
        node.flush_search_updates().unwrap();
        let mut batch = node.store.new_batch();
        node.store
            .enqueue_fts_reindex(&mut batch, graph_term(&node.store, &graph))
            .unwrap();
        node.store.commit(batch).unwrap();
        node.search.arm_page_gate();

        let cancellation = crate::QueryCancellation::new();
        let first = {
            let node = node.clone();
            let cancellation = cancellation.clone();
            std::thread::spawn(move || {
                node.flush_search(&crate::SearchFlushOptions {
                    timeout: None,
                    cancellation,
                })
            })
        };
        node.search.await_page_gate();
        let (ready, submitted) = std::sync::mpsc::channel();
        let second = {
            let node = node.clone();
            std::thread::spawn(move || {
                ready.send(()).unwrap();
                node.flush_search(&crate::SearchFlushOptions::default())
            })
        };
        submitted.recv().unwrap();
        cancellation.cancel();
        assert!(first.join().unwrap().is_err());
        node.search.release_page_gate();

        second.join().unwrap().unwrap();
        assert!(node.store.drain_reindex_queue(8).unwrap().is_empty());
        assert_eq!(1, node.search.search("sharedneedle", 10).unwrap().len());
    }

    #[test]
    fn resumed_stage_rescans() {
        let dir = tempdir().unwrap();
        let graph = GraphId::new("urn:test:resumed-stage");
        {
            let node = crate::CraqleNode::open(dir.path()).unwrap();
            node.create_crate(&writer_auth(), crate_request(&graph, "oldneedle", true))
                .unwrap();
            node.flush_search_updates().unwrap();
        }
        let search = SearchIndex::open_in_memory().unwrap();
        let store = reopen_store(dir.path());
        {
            let mut batch = store.new_batch();
            store
                .enqueue_fts_reindex(&mut batch, graph_term(&store, &graph))
                .unwrap();
            store.commit(batch).unwrap();
            let _guard = search.lock_graph(graph.as_str());
            let outcome = search
                .stage_graph(
                    GraphWork {
                        store: &store,
                        graph: &graph,
                        control: &DrainControl::default(),
                        byte_limit: search.work_bytes(),
                    },
                    store.current_dirty_token(),
                )
                .unwrap();
            assert!(matches!(outcome, StageOutcome::Pending(_)));
        }
        {
            // A later write the cached stage snapshot cannot contain.
            let other = Arc::new(SearchIndex::open_in_memory().unwrap());
            let sparql = Arc::new(crate::sparql::SparqlEngine::new(store.clone(), other));
            let engine = crate::replication::ReplicationEngine::new(
                store.clone(),
                sparql,
                crate::core::ActorId::random(),
            );
            crate::rocrate::RoCrateManager::new(Arc::new(engine))
                .add_data_entity(
                    &graph,
                    "data/fresh.txt",
                    "http://schema.org/MediaObject",
                    "freshneedle",
                    Vec::new(),
                )
                .unwrap();
        }

        search.reindex_from_store(&store, &graph).unwrap();
        assert_eq!(1, search.search("freshneedle", 10).unwrap().len());
    }

    #[test]
    fn complete_stage_reopens() {
        let dir = tempdir().unwrap();
        let graph = GraphId::new("urn:test:complete-stage");
        {
            let node = crate::CraqleNode::open(dir.path()).unwrap();
            node.create_crate(&writer_auth(), crate_request(&graph, "currentneedle", true))
                .unwrap();
            node.flush_search_updates().unwrap();
        }

        let store = reopen_store(dir.path());
        let search_path = dir.path().join("staged-search");
        let search = Arc::new(SearchIndex::open(&search_path).unwrap());
        assert!(search.bind_store(&store).unwrap().is_some());
        let graphs = std::slice::from_ref(&graph);
        let switches = store.ensure_search_generations(search.index_id, graphs);
        let switched = switches.unwrap().remove(0);
        search.apply_switch(&switched);
        {
            let mut writer = search.writer().unwrap();
            search
                .add_document(
                    &mut writer,
                    ResourceDoc {
                        graph_id: graph.as_str(),
                        subject_iri: graph.as_str(),
                        generation: switched.active.unwrap(),
                        all_text: Some("legacyneedle"),
                        policy: &[],
                        delete_existing: true,
                    },
                )
                .unwrap();
        }
        search.commit().unwrap();
        let mut batch = store.new_batch();
        store
            .enqueue_fts_reindex(&mut batch, graph_term(&store, &graph))
            .unwrap();
        store.commit(batch).unwrap();
        let target = store.current_dirty_token();
        search.arm_stage_gate();
        let control = DrainControl::default();

        let worker = {
            let store = store.clone();
            let search = search.clone();
            let graph = graph.clone();
            let control = control.clone();
            std::thread::spawn(move || {
                loop {
                    let outcome = {
                        let _guard = search.lock_graph(graph.as_str());
                        search.stage_graph(
                            GraphWork {
                                store: &store,
                                graph: &graph,
                                control: &control,
                                byte_limit: search.work_bytes(),
                            },
                            target,
                        )?
                    };
                    if matches!(outcome, StageOutcome::Covered(_)) {
                        return Ok(());
                    }
                }
            })
        };
        search.await_stage_gate();
        control.cancel();
        search.release_stage_gate();
        assert!(matches!(
            worker.join().unwrap(),
            Err(SearchError::Cancelled)
        ));
        assert_eq!(1, search.search("legacyneedle", 10).unwrap().len());
        drop(search);

        let reopened = SearchIndex::open(&search_path).unwrap();
        reopened.bind_store(&store).unwrap();
        assert_eq!(1, reopened.search("legacyneedle", 10).unwrap().len());
        let resumed = DrainControl::default();
        let outcome = {
            let _guard = reopened.lock_graph(graph.as_str());
            reopened
                .stage_graph(
                    GraphWork {
                        store: &store,
                        graph: &graph,
                        control: &resumed,
                        byte_limit: reopened.work_bytes(),
                    },
                    target,
                )
                .unwrap()
        };
        assert!(matches!(outcome, StageOutcome::Covered(_)));
        assert!(reopened.search("legacyneedle", 10).unwrap().is_empty());
        assert_eq!(1, reopened.search("currentneedle", 10).unwrap().len());
        let active = store
            .search_generation(&GenerationRequest {
                index_id: reopened.index_id,
                graph: graph.clone(),
            })
            .unwrap()
            .active;
        drop(reopened);

        let replay = SearchIndex::open(&search_path).unwrap();
        replay.bind_store(&store).unwrap();
        assert_eq!(
            active,
            store
                .search_generation(&GenerationRequest {
                    index_id: replay.index_id,
                    graph: graph.clone(),
                })
                .unwrap()
                .active
        );
        crate::flush_search_queue(&store, &replay).unwrap();
        assert!(
            store
                .search_generation(&GenerationRequest {
                    index_id: replay.index_id,
                    graph: graph.clone(),
                })
                .unwrap()
                .active
                .is_some()
        );
        assert!(replay.search("legacyneedle", 10).unwrap().is_empty());
        assert_eq!(1, replay.search("currentneedle", 10).unwrap().len());
        assert!(store.drain_reindex_queue(8).unwrap().is_empty());
    }

    #[test]
    fn delete_cancels_stage() {
        let dir = tempdir().unwrap();
        let graph = GraphId::new("urn:test:delete-stage");
        {
            let node = crate::CraqleNode::open(dir.path()).unwrap();
            node.create_crate(&writer_auth(), crate_request(&graph, "currentneedle", true))
                .unwrap();
            node.flush_search_updates().unwrap();
        }

        let store = reopen_store(dir.path());
        let search = Arc::new(SearchIndex::open_in_memory().unwrap());
        search
            .index_resource(graph.as_str(), graph.as_str(), Some("legacyneedle"))
            .unwrap();
        search.commit().unwrap();
        let mut batch = store.new_batch();
        store
            .enqueue_fts_reindex(&mut batch, graph_term(&store, &graph))
            .unwrap();
        store.commit(batch).unwrap();
        let target = store.current_dirty_token();
        search.arm_page_gate();
        let control = DrainControl::default();

        let worker = {
            let store = store.clone();
            let search = search.clone();
            let graph = graph.clone();
            let control = control.clone();
            std::thread::spawn(move || {
                let _guard = search.lock_graph(graph.as_str());
                search.stage_graph(
                    GraphWork {
                        store: &store,
                        graph: &graph,
                        control: &control,
                        byte_limit: search.work_bytes(),
                    },
                    target,
                )
            })
        };
        search.await_page_gate();
        store.delete_graph(&graph).unwrap();
        control.cancel();
        search.release_page_gate();
        assert!(matches!(
            worker.join().unwrap(),
            Err(SearchError::Cancelled)
        ));

        let delete_target = store.current_dirty_token();
        search
            .process_queued_updates(
                &store,
                QueueBound {
                    chunk: 8,
                    max_token: Some(delete_target),
                },
            )
            .unwrap();
        let request = GenerationRequest {
            index_id: search.index_id,
            graph: graph.clone(),
        };
        assert!(store.search_stage(&request).unwrap().is_none());
        assert!(store.search_generation(&request).unwrap().active.is_none());
        assert!(search.search("legacyneedle", 10).unwrap().is_empty());
        assert!(search.search("currentneedle", 10).unwrap().is_empty());
    }

    #[test]
    fn cancel_keeps_reader() {
        let dir = tempdir().unwrap();
        let graph = GraphId::new("urn:test:cancelled-rebuild");
        {
            let node = crate::CraqleNode::open(dir.path()).unwrap();
            node.create_crate(&writer_auth(), crate_request(&graph, "oldneedle", true))
                .unwrap();
            node.flush_search_updates().unwrap();
        }

        let store = reopen_store(dir.path());
        let search = Arc::new(SearchIndex::open_in_memory().unwrap());
        search
            .index_resource(graph.as_str(), graph.as_str(), Some("oldneedle"))
            .unwrap();
        search.commit().unwrap();
        search.arm_stage_gate();
        let control = DrainControl::default();

        let worker = {
            let store = store.clone();
            let search = search.clone();
            let graph = graph.clone();
            let control = control.clone();
            std::thread::spawn(move || {
                let target = store.current_dirty_token();
                loop {
                    let outcome = {
                        let _guard = search.lock_graph(graph.as_str());
                        search.stage_graph(
                            GraphWork {
                                store: &store,
                                graph: &graph,
                                control: &control,
                                byte_limit: search.work_bytes(),
                            },
                            target,
                        )?
                    };
                    if matches!(outcome, StageOutcome::Covered(_)) {
                        return Ok(());
                    }
                }
            })
        };
        search.await_stage_gate();
        control.cancel();
        assert_eq!(1, search.search("oldneedle", 10).unwrap().len());
        search.release_stage_gate();

        assert!(matches!(
            worker.join().unwrap(),
            Err(SearchError::Cancelled)
        ));
        assert_eq!(1, search.search("oldneedle", 10).unwrap().len());
    }

    /// A flush that triggers its own recovery owes the whole rebuild, not the
    /// one queue entry that happened to land on its original cutoff.
    #[test]
    fn flush_covers_recovery() {
        let dir = tempdir().unwrap();
        let first = GraphId::new("urn:test:recovery-first");
        let second = GraphId::new("urn:test:recovery-second");
        let removed = GraphId::new("urn:test:recovery-removed");
        {
            let node = crate::CraqleNode::open(dir.path()).unwrap();
            for graph in [&first, &second, &removed] {
                node.create_crate(&writer_auth(), crate_request(graph, "recoveryneedle", true))
                    .unwrap();
            }
            node.flush_search_updates().unwrap();
        }

        let store = reopen_store(dir.path());
        let search = Arc::new(SearchIndex::open(dir.path().join("search")).unwrap());
        search.bind_store(&store).unwrap();
        assert_eq!(3, search.search("recoveryneedle", 50).unwrap().len());

        // An older queue entry, so it consumes the first drain pass on its own.
        store.delete_graph(&removed).unwrap();
        // Strip every document behind the store's back: only a re-derivation
        // from the store can bring the survivors back.
        for graph in [&first, &second, &removed] {
            search.delete_graph_documents(graph.as_str()).unwrap();
        }
        search.commit().unwrap();
        assert_eq!(0, search.search("recoveryneedle", 50).unwrap().len());

        poison_writer(search.clone());
        crate::flush_search_queue(&store, &search).unwrap();

        assert_eq!(
            2,
            search.search("recoveryneedle", 50).unwrap().len(),
            "the flush reported success with part of its own rebuild unindexed"
        );
    }

    /// One entry that always fails must not stop a different graph's queued
    /// work, and the flush that covered it must say so.
    #[test]
    fn failure_retry_bounded() {
        let dir = tempdir().unwrap();
        let healthy = GraphId::new("urn:test:isolation-healthy");
        let broken = GraphId::new("urn:test:isolation-broken");
        {
            let node = crate::CraqleNode::open(dir.path()).unwrap();
            for graph in [&healthy, &broken] {
                node.create_crate(
                    &writer_auth(),
                    crate_request(graph, "isolationneedle", true),
                )
                .unwrap();
            }
            node.flush_search_updates().unwrap();
        }

        // A fresh index, so only what this drain rebuilds can be found.
        let store = reopen_store(dir.path());
        let search = Arc::new(SearchIndex::open_in_memory().unwrap());
        let mut batch = store.new_batch();
        for graph in [&healthy, &broken] {
            let term = graph_term(&store, graph);
            store.enqueue_fts_reindex(&mut batch, term).unwrap();
        }
        store.commit(batch).unwrap();
        *search
            .hooks
            .fail_graph
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(broken.as_str().to_string());
        search.set_retry_now(1);

        let first_error = crate::flush_search_queue(&store, &search)
            .expect_err("a flush covering a failed entry must not report success");
        assert!(
            first_error.to_string().contains(broken.as_str())
                && first_error.to_string().contains("store-transient"),
            "unexpected first flush error: {first_error}"
        );

        let hits = search.search("isolationneedle", 50).unwrap();
        assert_eq!(
            1,
            hits.len(),
            "the healthy graph stayed unindexed behind a permanently failing entry"
        );
        assert_eq!(healthy.as_str(), hits[0].graph_id);

        for attempt in 1..MAX_RETRY_ATTEMPTS {
            search.set_retry_now(u64::from(attempt).saturating_mul(RETRY_MAX_MS + 1));
            assert!(crate::flush_search_queue(&store, &search).is_err());
        }
        let id = graph_queue_id(QueueKind::Reindex, &broken);
        let failure = store
            .fts_failure(&id)
            .unwrap()
            .expect("failure state must survive the retry cap");
        assert_eq!(MAX_RETRY_ATTEMPTS, failure.attempts);
        assert_eq!(u64::MAX, failure.retry_at_ms);
        assert_eq!(failure.code, "store-transient");
        assert_eq!(
            failure.error_kind,
            crate::CraqleErrorKind::CorruptDerivedData
        );
        *search
            .hooks
            .fail_graph
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
        assert!(crate::flush_search_queue(&store, &search).is_err());

        let mut batch = store.new_batch();
        store
            .enqueue_fts_reindex(&mut batch, graph_term(&store, &broken))
            .unwrap();
        store.commit(batch).unwrap();
        crate::flush_search_queue(&store, &search)
            .expect("newer debt resets the capped failure identity");
        assert_eq!(2, search.search("isolationneedle", 50).unwrap().len());
        assert!(store.drain_reindex_queue(10).unwrap().is_empty());
    }
}
