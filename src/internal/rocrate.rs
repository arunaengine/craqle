//! Imports, exports, and edits RO-Crate JSON-LD documents.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::io;
use std::rc::Rc;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::{Duration, Instant};

use crate::RoCrateVersion;
use crate::cache::BoundedCache;
use crate::core::{
    Batch, CrateRenderHints, CrateViolation, EncodedTerm, GraphId, GraphPolicy,
    MaterializedQuadChange, vocab,
};
use crate::replication::ReplicationEngine;
use crate::store::{
    EncodedQuad, GraphSubjectPredicate, PageCursor, PageRequest, TermId, hash_term,
};
use oxjsonld::{JsonLdParser, JsonLdRemoteDocument as RemoteDocument};
use oxrdf::{BlankNode, GraphName, NamedNode, NamedOrBlankNode as SubjectNode, Quad, Term, Triple};
use rocraters::ro_crate::constraints::{DataType, EntityValue, Id, License};
use rocraters::ro_crate::context::RoCrateContext;
use rocraters::ro_crate::contextual_entity::ContextualEntity;
use rocraters::ro_crate::data_entity::DataEntity;
use rocraters::ro_crate::graph_vector::GraphVector;
use rocraters::ro_crate::metadata_descriptor::MetadataDescriptor;
use rocraters::ro_crate::rdf::{
    ContextResolverBuilder, ConversionOptions, RdfError,
    rocrate_to_rdf_with_options as rocrate_to_rdf,
};
use rocraters::ro_crate::rocrate::RoCrate;
use rocraters::ro_crate::root::RootDataEntity;

const ROCRATE_CONTEXT_11: &str = "https://w3id.org/ro/crate/1.1/context";
const ROCRATE_CONTEXT_12: &str = "https://w3id.org/ro/crate/1.2/context";
const ROCRATE_CONTEXT_13: &str = "https://w3id.org/ro/crate/1.3/context";
const WORKFLOW_CONTEXT_URL: &str = "https://w3id.org/ro/terms/workflow-run/context";
const ROCRATE_SPEC_11: &str = "https://w3id.org/ro/crate/1.1";
const ROCRATE_SPEC_12: &str = "https://w3id.org/ro/crate/1.2";
const ROCRATE_SPEC_13: &str = "https://w3id.org/ro/crate/1.3";
pub(crate) const ROCRATE_CONTEXT_URL: &str = ROCRATE_CONTEXT_13;
#[cfg(test)]
const ROCRATE_SPEC_URL: &str = ROCRATE_SPEC_13;
const ROCRATE_FAMILY_PREFIX: &str = "https://w3id.org/ro/crate/";
pub(crate) const JSONLD_BASE_IRI: &str = "https://craqle.invalid/";
const WORKFLOW_RUN_CONTEXT: &[u8] = include_bytes!("../workflow_run.jsonld");
const XSD_BOOLEAN_IRI: &str = "http://www.w3.org/2001/XMLSchema#boolean";
const XSD_DOUBLE_IRI: &str = "http://www.w3.org/2001/XMLSchema#double";
const XSD_INTEGER_IRI: &str = "http://www.w3.org/2001/XMLSchema#integer";
const XSD_STRING_IRI: &str = "http://www.w3.org/2001/XMLSchema#string";
const XSD_DATE_IRI: &str = "http://www.w3.org/2001/XMLSchema#date";
const XSD_DATETIME_IRI: &str = "http://www.w3.org/2001/XMLSchema#dateTime";
const DCTERMS_CONFORMS_IRI: &str = "http://purl.org/dc/terms/conformsTo";
const PROF_ARTIFACT_IRI: &str = "http://www.w3.org/ns/dx/prof#hasArtifact";
const PROF_DESCRIPTOR_IRI: &str = "http://www.w3.org/ns/dx/prof#ResourceDescriptor";
const METADATA_ID: &str = "ro-crate-metadata.json";
const EXPORT_CURSOR_VERSION: u8 = 1;
/// Reads of an export that may meet a writer before one keeps the writers waiting.
const FREE_READS: usize = 3;
const EXPORT_CURSOR_PREFIX: &str = "craqle-rocrate-page:";
static RDF_TYPE: LazyLock<EncodedTerm> =
    LazyLock::new(|| EncodedTerm::from_named_node(&vocab::rdf_type()));
type TripleKey = (EncodedTerm, EncodedTerm, EncodedTerm);
/// A predicate and an object of one subject.
type SubjectPair = (EncodedTerm, EncodedTerm);

fn root_id(graph_id: &GraphId) -> &str {
    graph_id.as_str()
}

fn root_term(graph_id: &GraphId) -> EncodedTerm {
    EncodedTerm::from_named_node(&graph_id.0)
}

fn crate_conforms_to() -> NamedNode {
    NamedNode::new_unchecked(DCTERMS_CONFORMS_IRI)
}

#[derive(Debug, thiserror::Error)]
pub enum RoCrateError {
    #[error("update: {0}")]
    Update(#[from] crate::replication::UpdateError),
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
    #[error("store: {0}")]
    Store(#[from] crate::store::StoreError),
    #[error("rdf: {0}")]
    Rdf(#[from] RdfError),
    #[error("json-ld: {0}")]
    JsonLd(String),
    #[error("invalid graph: {0}")]
    InvalidGraph(String),
    #[error("entity not found: {0}")]
    EntityNotFound(String),
    #[error("unsupported JSON-LD shape: {0}")]
    UnsupportedJsonLd(String),
    #[error("unsupported compact IRI or property name: {0}")]
    UnsupportedTerm(String),
    #[error(transparent)]
    UnsupportedRdfStarTerm(#[from] crate::UnsupportedRdfStarTerm),
    #[error("invalid batch: {0}")]
    InvalidBatch(String),
    #[error("RO-Crate version marker is missing")]
    MissingVersion,
    #[error("unknown RO-Crate version identifier: {0}")]
    UnknownVersion(String),
    #[error("RO-Crate version mismatch: {first:?} conflicts with {second:?}")]
    VersionMismatch {
        first: RoCrateVersion,
        second: RoCrateVersion,
    },
    #[error("RO-Crate import limit `{limit}` exceeded: {actual} > {maximum}")]
    ImportLimitExceeded {
        limit: &'static str,
        actual: usize,
        maximum: usize,
    },
    #[error("invalid RO-Crate export cursor: {reason}")]
    InvalidExportCursor { reason: String },
    #[error("prepared RO-Crate state is stale: {fence}")]
    StalePreparedState { fence: String },
}

impl RoCrateError {
    pub(crate) fn kind(&self) -> crate::CraqleErrorKind {
        match self {
            Self::Update(error) => error.kind(),
            Self::Store(error) => error.kind(),
            Self::UnsupportedJsonLd(_) | Self::UnsupportedTerm(_) | Self::UnknownVersion(_) => {
                crate::CraqleErrorKind::Unsupported
            }
            Self::UnsupportedRdfStarTerm(_) => crate::CraqleErrorKind::Unsupported,
            Self::Json(_)
            | Self::Rdf(_)
            | Self::JsonLd(_)
            | Self::InvalidGraph(_)
            | Self::EntityNotFound(_)
            | Self::InvalidBatch(_)
            | Self::MissingVersion
            | Self::VersionMismatch { .. } => crate::CraqleErrorKind::InvalidInput,
            Self::ImportLimitExceeded { .. } => crate::CraqleErrorKind::ValidationLimit,
            Self::InvalidExportCursor { .. } => crate::CraqleErrorKind::InvalidInput,
            Self::StalePreparedState { .. } => crate::CraqleErrorKind::StalePreparedState,
        }
    }
}

/// Cursor-style JSON-LD page export returned by partial RO-Crate export APIs.
#[derive(Debug, Clone)]
pub struct RoCratePage {
    pub jsonld: String,
    pub total_data_entities: usize,
    pub returned_data_entities: usize,
    pub next_offset: Option<usize>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
struct ExportCursorPayload {
    format_version: u8,
    graph: GraphId,
    graph_version: [u8; 32],
    last_subject: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalJsonLd {
    pub nquads: String,
    pub digest: [u8; 32],
}

/// Version fence captured while preparing a raw RO-Crate document.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum PreparedGraphBase {
    New,
    Existing { data_version: [u8; 32] },
}

impl PreparedGraphBase {
    fn data_version(&self) -> Option<[u8; 32]> {
        match self {
            Self::New => None,
            Self::Existing { data_version } => Some(*data_version),
        }
    }
}

/// Bounds applied before and while parsing and expanding a RO-Crate document.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct RoCrateImportLimits {
    pub max_input_bytes: usize,
    pub max_entities: usize,
    pub max_expanded_triples: usize,
    pub max_context_entries: usize,
    pub max_blank_nodes: usize,
    pub max_literal_bytes: usize,
    pub max_changes: usize,
}

impl RoCrateImportLimits {
    pub fn production() -> Self {
        Self {
            max_input_bytes: 64 * 1_048_576,
            max_entities: 1_000_000,
            max_expanded_triples: 5_000_000,
            max_context_entries: 16_384,
            max_blank_nodes: 1_000_000,
            max_literal_bytes: 64 * 1_048_576,
            max_changes: 5_000_000,
        }
    }
}

impl Default for RoCrateImportLimits {
    fn default() -> Self {
        Self::production()
    }
}

/// Bounds and new-graph authorization policy used during document preparation.
#[derive(Clone, Debug)]
pub struct PrepareRoCrateOptions {
    pub new_graph_policy: GraphPolicy,
    pub limits: RoCrateImportLimits,
}

#[allow(clippy::derivable_impls)]
impl Default for PrepareRoCrateOptions {
    fn default() -> Self {
        Self {
            new_graph_policy: GraphPolicy::default(),
            limits: RoCrateImportLimits::production(),
        }
    }
}

/// Work completed once while preparing a raw RO-Crate document.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PreparedRoCrateStatistics {
    pub parse_count: u64,
    pub parse_time: Duration,
    pub encode_time: Duration,
    pub structural_time: Duration,
    pub diff_time: Duration,
    pub encoded_triples: u64,
    pub encoded_changes: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct PreparedCrateMeta {
    pub render_hints: CrateRenderHints,
    pub policy_to_persist: Option<GraphPolicy>,
}

/// Parse-once, encoded candidate for policy evaluation and version-fenced commit.
#[derive(Clone, Debug)]
pub struct PreparedRoCrateDocument {
    pub graph: GraphId,
    pub base: PreparedGraphBase,
    pub detected_version: RoCrateVersion,
    pub document_digest: [u8; 32],
    pub statistics: PreparedRoCrateStatistics,
    pub(crate) encoded_changes: Vec<MaterializedQuadChange>,
    pub(crate) structural_findings: Vec<CrateViolation>,
    pub(crate) metadata: PreparedCrateMeta,
}

impl PreparedRoCrateDocument {
    pub fn structural_findings(&self) -> &[CrateViolation] {
        &self.structural_findings
    }

    pub fn change_count(&self) -> usize {
        self.encoded_changes.len()
    }
}

pub fn canonicalize_jsonld(jsonld: &str) -> Result<CanonicalJsonLd, RoCrateError> {
    let value: serde_json::Value = serde_json::from_str(jsonld)?;
    canonicalize_value(&value)
}

pub fn validate_rocrate_jsonld(jsonld: &str) -> Result<CanonicalJsonLd, RoCrateError> {
    let limits = RoCrateImportLimits::production();
    enforce_import_limit("max_input_bytes", jsonld.len(), limits.max_input_bytes)?;
    let value: serde_json::Value = serde_json::from_str(jsonld)?;
    validate_import_limits(&value, &limits)?;
    validate_jsonld_import(&value)?;
    let context_version = detect_document_version(&value)?;
    let graph_id = GraphId::new(JSONLD_BASE_IRI);
    let target = jsonld_triples_limited(&graph_id, &value, &limits)?;
    let pointers = SubmittedPointers::new(&value, &graph_id);
    validate_crate_version(&graph_id, &target, context_version)?;
    validate_import_triples(&graph_id, &target, Some(&pointers))?;
    canonicalize_value(&value)
}

/// Per-operation graph, term id, and orphan snapshot shared by all reads in that operation.
struct CrateCtx {
    graph: GraphId,
    /// `None` when the graph term was never interned, i.e. the graph holds no
    /// quads. Every read below then yields nothing, as it did before.
    graph_tid: Option<TermId>,
    orphaned: HashSet<EncodedTerm>,
}

impl CrateCtx {
    fn root_id(&self) -> &str {
        root_id(&self.graph)
    }

    fn root_term(&self) -> EncodedTerm {
        root_term(&self.graph)
    }

    /// Is this term hidden from readers because it is an orphaned entity?
    fn hides(&self, term: &EncodedTerm) -> bool {
        self.orphaned.contains(term)
    }

    /// Drop `(predicate, object)` pairs whose object is orphaned, the object
    /// side of orphan hiding, preserving input order.
    fn retain_visible(
        &self,
        mut triples: Vec<(EncodedTerm, EncodedTerm)>,
    ) -> Vec<(EncodedTerm, EncodedTerm)> {
        triples.retain(|(_, object)| !self.hides(object));
        triples
    }
}

/// Subjects that one export holds. The triples of a large crate would take too much memory.
const EXPORT_SUBJECTS: usize = 1_024;

/// The visible triples that one export has read. Code that changes a crate has only a
/// [`CrateCtx`] and reads the store.
struct ExportCtx<'a> {
    cx: &'a CrateCtx,
    version: RoCrateVersion,
    /// Whether the stored descriptor names a specification.
    conforms: bool,
    /// The root is held without its parts, which an export reads page by page.
    read: RefCell<HashMap<String, Rc<[SubjectPair]>>>,
}

/// Replacement baseline: visible triples plus all triples for explicitly rewritten subjects.
/// Unmentioned orphans remain untouched, while mentioned ones are replaced.
struct ReplacementBase<'a> {
    cx: &'a CrateCtx,
    rewritten: HashSet<&'a EncodedTerm>,
}

impl<'a> ReplacementBase<'a> {
    fn new(cx: &'a CrateCtx, target: &'a BTreeSet<TripleKey>) -> Self {
        Self {
            cx,
            rewritten: target.iter().map(|(subject, _, _)| subject).collect(),
        }
    }

    fn covers(&self, (subject, _, object): &TripleKey) -> bool {
        self.rewritten.contains(subject) || !(self.cx.hides(subject) || self.cx.hides(object))
    }
}

/// The three terms of a triple probed for liveness inside a [`CrateCtx`]'s graph.
struct TripleProbe<'a> {
    subject: &'a EncodedTerm,
    predicate: &'a EncodedTerm,
    object: &'a EncodedTerm,
}

/// A `hasPart` edge probed for existence.
struct HasPartLink<'a> {
    parent_id: &'a str,
    child_id: &'a str,
}

/// The triples one entity should carry after a write: its type, its name, and
/// any caller-supplied extras. `entity_id` is already normalized.
pub(crate) struct EntitySpec<'a> {
    pub entity_id: &'a str,
    pub entity_type: &'a str,
    pub name: &'a str,
    pub additional_triples: &'a [(NamedNode, Term)],
}

/// One entity to write together with the parent it hangs under.
struct EntityUpsert<'a> {
    parent_id: &'a str,
    entity: EntitySpec<'a>,
}

/// An incremental patch to one subject: the triples it should carry afterwards
/// plus any predicates to clear even when the patch supplies no value for them.
struct SubjectPatch<'a> {
    subject_id: &'a str,
    desired: Vec<(EncodedTerm, EncodedTerm)>,
    replaced_predicates: &'a [NamedNode],
}

/// Property mutation: a named old value replaces one triple, while `None` replaces all values.
pub(crate) struct PropertyUpdate<'a> {
    pub entity_id: &'a str,
    pub predicate: &'a str,
    pub old_value: Option<&'a str>,
    pub new_value: &'a str,
}

/// What an export renders: the page of root-linked data entities to inline,
/// and whether to pretty-print the result.
struct ExportRender<'a> {
    page_entities: &'a [EncodedTerm],
    /// Whether the export stands for the whole crate, so that saving it again changes nothing.
    whole: bool,
    pretty: bool,
}

/// Inputs the view builder needs beyond the crate context.
struct ExportView<'a> {
    page_entities: &'a [EncodedTerm],
    whole: bool,
    ctx: &'a ContextTermMap,
    version: RoCrateVersion,
}

/// Everything needed to render the root data entity of an export.
struct RootExportView<'a> {
    graph_id: &'a GraphId,
    triples: &'a [SubjectPair],
    /// Every emitted data entity id that the root must declare through `hasPart`.
    has_part: Vec<String>,
    ctx: &'a ContextTermMap,
    version: RoCrateVersion,
}

/// Non-page entities split by whether they require a root `hasPart` link.
#[derive(Default)]
struct PartialViewEntities {
    contextual: BTreeSet<String>,
    artifacts: BTreeSet<String>,
}

/// Everything needed to render the metadata descriptor of an export.
struct MetadataExportView<'a> {
    graph_id: &'a GraphId,
    triples: &'a [SubjectPair],
    ctx: &'a ContextTermMap,
    version: RoCrateVersion,
}

/// Description of one new entity to append during batch ingest.
#[derive(Debug, Clone)]
pub struct NewDataEntity {
    pub entity_id: String,
    pub entity_type: String,
    pub name: String,
    pub additional_triples: Vec<(NamedNode, Term)>,
}

/// Result of a batch append operation.
#[derive(Debug, Clone)]
pub struct AppendDataEntitiesReport {
    pub batch: Batch,
    pub entity_count: usize,
    pub change_count: usize,
}

/// RO-Crate lifecycle management built on the replication engine.
pub(crate) struct RoCrateManager {
    engine: Arc<ReplicationEngine>,
    /// Signed into the event of each prepared commit.
    commit: Option<crate::CommitInfo>,
    /// What a new or replaced document settles together with its content.
    settings: crate::replication::CommitSettings,
    /// Whether a crate comes from the log of the caller. It was accepted before, maybe by older
    /// rules for its date and its version, so these are not checked again.
    replays_log: bool,
}

impl RoCrateManager {
    pub(crate) fn new(engine: Arc<ReplicationEngine>) -> Self {
        Self {
            engine,
            commit: None,
            replays_log: false,
            settings: crate::replication::CommitSettings::default(),
        }
    }

    pub(crate) fn with_settings(self, settings: crate::replication::CommitSettings) -> Self {
        Self {
            replays_log: !settings.persist,
            settings,
            ..self
        }
    }

    pub(crate) fn with_commit(self, commit: Option<crate::CommitInfo>) -> Self {
        Self { commit, ..self }
    }

    pub(crate) fn crate_version(&self, graph_id: &GraphId) -> Result<RoCrateVersion, RoCrateError> {
        let cx = self.crate_ctx(graph_id)?;
        let descriptor = self.stored_subject_triples(&cx, METADATA_ID)?;
        let root = self.stored_subject_triples(&cx, cx.root_id())?;
        let raw_context = self.engine.store().graph_context(graph_id)?;
        stored_version([&descriptor, &root], raw_context.as_deref())
    }

    /// Create the RO-Crate that `request` describes. Its policy comes with the settings.
    pub(crate) fn create_from(
        &self,
        request: &crate::CreateCrateRequest,
        version: RoCrateVersion,
    ) -> Result<Batch, RoCrateError> {
        self.create_crate_version(
            request.graph.clone(),
            &request.name,
            &request.description,
            &request.date_published,
            request.license.as_deref(),
            version,
        )
    }

    pub(crate) fn create_crate_version(
        &self,
        graph_id: GraphId,
        name: &str,
        description: &str,
        date_published: &str,
        license: Option<&str>,
        version: RoCrateVersion,
    ) -> Result<Batch, RoCrateError> {
        // Read before the content, so that a write in between is a conflict.
        let base = self.graph_base(&graph_id)?;
        let cx = self.crate_ctx(&graph_id)?;
        if self.graph_is_empty(&cx)? {
            let license_value = license.map(encoded_license_value).transpose()?;
            let changes = scaffold_with_license(
                &graph_id,
                name,
                description,
                date_published,
                license_value,
                version,
            );
            return self.commit_scaffold(&graph_id, (base, changes));
        }

        let changes = match license {
            Some(license) => {
                let mut rocrate = crate_with_license(
                    &graph_id,
                    name,
                    description,
                    date_published,
                    license_from_str(license)?,
                    version,
                );
                self.plan_rocrate_replacement(&cx, &mut rocrate)?
            }
            None => {
                let target = triples_from_changes(&scaffold_with_license(
                    &graph_id,
                    name,
                    description,
                    date_published,
                    None,
                    version,
                ));
                if !self.replays_log {
                    validate_import_triples(&graph_id, &target, None)?;
                }
                diff_triples(&graph_id, &self.replacement_base(&cx, &target)?, &target)?
            }
        };
        Ok(self
            .engine
            .apply_changes_hints(&graph_id, changes, self.plain_extras())?)
    }

    /// Checks and commits a crate for a graph that had no content when `base` was read.
    fn commit_scaffold(
        &self,
        graph: &GraphId,
        (base, changes): (PreparedGraphBase, Vec<MaterializedQuadChange>),
    ) -> Result<Batch, RoCrateError> {
        // The changes are the whole crate, so checking it covers the rules for changes.
        if !self.replays_log {
            validate_import_triples(graph, &triples_from_changes(&changes), None)?;
        }
        let write = crate::replication::PreparedWrite {
            graph,
            changes,
            data_version: base.data_version(),
            shape_versions: &[],
            extras: self.plain_extras(),
        };
        Ok(self.engine.apply_bulk_prepared(write)?)
    }

    /// Validate and materialize the changes for creating a crate without applying them.
    pub(crate) fn validate_create_crate(
        &self,
        graph_id: &GraphId,
        name: &str,
        description: &str,
        date_published: &str,
        license: Option<&str>,
    ) -> Result<Vec<MaterializedQuadChange>, RoCrateError> {
        self.validate_create_version(
            graph_id,
            name,
            description,
            date_published,
            license,
            RoCrateVersion::default(),
        )
    }

    pub(crate) fn validate_create_version(
        &self,
        graph_id: &GraphId,
        name: &str,
        description: &str,
        date_published: &str,
        license: Option<&str>,
        version: RoCrateVersion,
    ) -> Result<Vec<MaterializedQuadChange>, RoCrateError> {
        let cx = self.crate_ctx(graph_id)?;
        if self.graph_is_empty(&cx)? {
            let changes = scaffold_with_license(
                graph_id,
                name,
                description,
                date_published,
                license.map(encoded_license_value).transpose()?,
                version,
            );
            let target = triples_from_changes(&changes);
            validate_import_triples(graph_id, &target, None)?;
            return Ok(changes);
        }

        let target = match license {
            Some(license) => {
                let mut rocrate = crate_with_license(
                    graph_id,
                    name,
                    description,
                    date_published,
                    license_from_str(license)?,
                    version,
                );
                normalize_rocrate(&mut rocrate);
                rocrate_triples(&rocrate)?
            }
            None => triples_from_changes(&scaffold_with_license(
                graph_id,
                name,
                description,
                date_published,
                None,
                version,
            )),
        };
        validate_import_triples(graph_id, &target, None)?;
        diff_triples(graph_id, &self.replacement_base(&cx, &target)?, &target)
    }

    /// Add a data entity with automatic hasPart linkage from root.
    pub(crate) fn add_data_entity(
        &self,
        graph_id: &GraphId,
        entity_id: &str,
        entity_type: &str,
        name: &str,
        additional_triples: Vec<(NamedNode, oxrdf::Term)>,
    ) -> Result<Batch, RoCrateError> {
        let entity_id = normalize_entity_id(entity_id);
        let cx = self.crate_ctx(graph_id)?;
        self.require_rocrate_initialized(&cx)?;
        self.upsert_entity_delta(
            &cx,
            EntityUpsert {
                parent_id: cx.root_id(),
                entity: EntitySpec {
                    entity_id: &entity_id,
                    entity_type,
                    name,
                    additional_triples: &additional_triples,
                },
            },
        )
    }

    pub(crate) fn patch_data_entity(
        &self,
        graph_id: &GraphId,
        entity_id: &str,
        entity_type: &str,
        name: &str,
        additional_triples: Vec<(NamedNode, oxrdf::Term)>,
        replaced_predicates: &[NamedNode],
    ) -> Result<Batch, RoCrateError> {
        let changes = self.plan_patch_data(
            graph_id,
            entity_id,
            entity_type,
            name,
            &additional_triples,
            replaced_predicates,
        )?;
        Ok(self.engine.local_apply_changes(graph_id, changes)?)
    }

    /// Change set [`Self::patch_data_entity`] would commit against the state
    /// visible now. Mutates nothing.
    pub(crate) fn plan_patch_data(
        &self,
        graph_id: &GraphId,
        entity_id: &str,
        entity_type: &str,
        name: &str,
        additional_triples: &[(NamedNode, oxrdf::Term)],
        replaced_predicates: &[NamedNode],
    ) -> Result<Vec<MaterializedQuadChange>, RoCrateError> {
        let entity_id = normalize_entity_id(entity_id);
        let cx = self.crate_ctx(graph_id)?;
        self.require_rocrate_initialized(&cx)?;
        let parent_id = cx.root_id();
        if !self.visible_subject_exists(&cx, parent_id)? {
            return Err(RoCrateError::EntityNotFound(parent_id.to_string()));
        }
        let entity = EntitySpec {
            entity_id: &entity_id,
            entity_type,
            name,
            additional_triples,
        };
        let mut changes = self.patch_subject_changes(
            &cx,
            SubjectPatch {
                subject_id: &entity_id,
                desired: entity_subject_triples(&entity)?,
                replaced_predicates,
            },
        )?;
        reassert_entity(&cx, &entity, &mut changes)?;
        Ok(changes)
    }

    /// The changes removing one root-linked `File` entity: every triple it holds and the root's
    /// `hasPart` link to it. Other subjects stay, also those that still reference it.
    pub(crate) fn plan_remove_data(
        &self,
        graph_id: &GraphId,
        entity_id: &str,
    ) -> Result<Vec<MaterializedQuadChange>, RoCrateError> {
        let entity_id = normalize_entity_id(entity_id);
        let cx = self.crate_ctx(graph_id)?;
        self.require_rocrate_initialized(&cx)?;
        let parent_id = cx.root_id();
        // The root, the descriptor and `#` entities are never data entities of the crate.
        let linked = entity_id != parent_id
            && entity_id != METADATA_ID
            && !entity_id.starts_with('#')
            && self.has_part_link(
                &cx,
                HasPartLink {
                    parent_id,
                    child_id: &entity_id,
                },
            )?;
        let stored = self.stored_subject_triples(&cx, &entity_id)?;
        // Only a file is removed here; a linked person or work is a contextual entity.
        let kind = EncodedTerm::from_named_node(&vocab::rdf_type());
        let file =
            (stored.iter()).any(|(predicate, object)| *predicate == kind && file_class(object));
        if !linked || !file {
            return Err(RoCrateError::EntityNotFound(entity_id));
        }
        let subject = encoded_subject(&entity_id);
        let mut changes: Vec<MaterializedQuadChange> = (stored.into_iter())
            .map(|(predicate, object)| MaterializedQuadChange::Delete {
                graph: graph_id.clone(),
                subject: subject.clone(),
                predicate,
                object,
            })
            .collect();
        changes.push(MaterializedQuadChange::Delete {
            graph: graph_id.clone(),
            subject: encoded_subject(parent_id),
            predicate: EncodedTerm::from_named_node(&vocab::schema_has_part()),
            object: subject,
        });
        Ok(changes)
    }

    pub(crate) fn append_root_entities(
        &self,
        graph_id: &GraphId,
        entities: Vec<NewDataEntity>,
    ) -> Result<AppendDataEntitiesReport, RoCrateError> {
        self.append_entities_under(graph_id, root_id(graph_id), entities)
    }

    pub(crate) fn append_entities_under(
        &self,
        graph_id: &GraphId,
        parent_id: &str,
        entities: Vec<NewDataEntity>,
    ) -> Result<AppendDataEntitiesReport, RoCrateError> {
        let cx = self.crate_ctx(graph_id)?;
        self.require_rocrate_initialized(&cx)?;

        let parent_id = normalize_entity_id(parent_id);
        if !self.visible_subject_exists(&cx, &parent_id)? {
            return Err(RoCrateError::EntityNotFound(parent_id));
        }

        let mut seen = HashSet::new();
        let mut changes = Vec::with_capacity(entities.len() * 6);
        for entity in entities {
            let entity_id = normalize_entity_id(&entity.entity_id);
            if !seen.insert(entity_id.clone()) {
                return Err(RoCrateError::InvalidBatch(format!(
                    "duplicate entity id `{entity_id}` in batch"
                )));
            }

            changes.push(insert_change(
                graph_id,
                &parent_id,
                &vocab::schema_has_part(),
                encoded_subject(&entity_id),
            ));

            for (predicate, object) in entity_subject_triples(&EntitySpec {
                entity_id: &entity_id,
                entity_type: &entity.entity_type,
                name: &entity.name,
                additional_triples: &entity.additional_triples,
            })? {
                changes.push(MaterializedQuadChange::Insert {
                    graph: graph_id.clone(),
                    subject: encoded_subject(&entity_id),
                    predicate,
                    object,
                });
            }
        }

        let change_count = changes.len();
        let entity_count = seen.len();
        let batch = self.engine.local_apply_bulk(graph_id, changes)?;
        // Only diagnostics can reindex an existing orphan adopted by an added `hasPart` edge.
        self.engine.rebuild_graph_diagnostics(graph_id)?;
        Ok(AppendDataEntitiesReport {
            batch,
            entity_count,
            change_count,
        })
    }

    /// Add a contextual entity (no hasPart linkage needed).
    pub(crate) fn add_contextual_entity(
        &self,
        graph_id: &GraphId,
        entity_id: &str,
        entity_type: &str,
        name: &str,
        additional_triples: Vec<(NamedNode, oxrdf::Term)>,
    ) -> Result<Batch, RoCrateError> {
        let cx = self.crate_ctx(graph_id)?;
        self.require_rocrate_initialized(&cx)?;
        let entity_id = normalize_entity_id(entity_id);
        let changes = self.replace_subject_changes(
            &cx,
            &EntitySpec {
                entity_id: &entity_id,
                entity_type,
                name,
                additional_triples: &additional_triples,
            },
        )?;
        Ok(self.engine.local_apply_changes(graph_id, changes)?)
    }

    pub(crate) fn patch_contextual_entity(
        &self,
        graph_id: &GraphId,
        entity_id: &str,
        entity_type: &str,
        name: &str,
        additional_triples: Vec<(NamedNode, oxrdf::Term)>,
        replaced_predicates: &[NamedNode],
    ) -> Result<Batch, RoCrateError> {
        let changes = self.plan_patch_contextual(
            graph_id,
            entity_id,
            entity_type,
            name,
            &additional_triples,
            replaced_predicates,
        )?;
        Ok(self.engine.local_apply_changes(graph_id, changes)?)
    }

    /// Change set [`Self::patch_contextual_entity`] would commit against the
    /// state visible now. Mutates nothing.
    pub(crate) fn plan_patch_contextual(
        &self,
        graph_id: &GraphId,
        entity_id: &str,
        entity_type: &str,
        name: &str,
        additional_triples: &[(NamedNode, oxrdf::Term)],
        replaced_predicates: &[NamedNode],
    ) -> Result<Vec<MaterializedQuadChange>, RoCrateError> {
        let cx = self.crate_ctx(graph_id)?;
        self.require_rocrate_initialized(&cx)?;
        let entity_id = normalize_entity_id(entity_id);
        self.patch_subject_changes(
            &cx,
            SubjectPatch {
                subject_id: &entity_id,
                desired: entity_subject_triples(&EntitySpec {
                    entity_id: &entity_id,
                    entity_type,
                    name,
                    additional_triples,
                })?,
                replaced_predicates,
            },
        )
    }

    /// Export a graph to RO-Crate JSON-LD.
    pub(crate) fn export_jsonld(&self, graph_id: &GraphId) -> Result<String, RoCrateError> {
        self.read_state(graph_id, || self.render_full(graph_id))
    }

    /// Export a lightweight partial RO-Crate view without data entities.
    pub(crate) fn export_jsonld_summary(&self, graph_id: &GraphId) -> Result<String, RoCrateError> {
        self.read_state(graph_id, || self.render_summary(graph_id))
    }

    /// Reads one state of a graph: again if it changed meanwhile, at last while its writers wait.
    fn read_state<T>(
        &self,
        graph_id: &GraphId,
        read: impl Fn() -> Result<T, RoCrateError>,
    ) -> Result<T, RoCrateError> {
        let store = self.engine.store();
        for _ in 0..FREE_READS {
            let version = store.graph_version_digest(graph_id)?;
            let found = read();
            if store.graph_version_digest(graph_id)? == version {
                return found;
            }
        }
        let _commit_guard = store.graph_commit_guard(graph_id)?;
        read()
    }

    fn render_full(&self, graph_id: &GraphId) -> Result<String, RoCrateError> {
        let cx = self.crate_ctx(graph_id)?;
        // The full export is the same visible sequence as an unbounded page, so
        // both go through one implementation and cannot drift apart.
        let (_, page) = self.linked_entity_page(
            &cx,
            PageRequest {
                cursor: PageCursor::Offset(0),
                limit: usize::MAX,
            },
        )?;
        self.render_export_view(
            &cx,
            ExportRender {
                page_entities: &page,
                whole: true,
                pretty: true,
            },
        )
    }

    fn render_summary(&self, graph_id: &GraphId) -> Result<String, RoCrateError> {
        let cx = self.crate_ctx(graph_id)?;
        self.render_export_view(
            &cx,
            ExportRender {
                page_entities: &[],
                whole: false,
                pretty: false,
            },
        )
    }

    /// Export an offset-based partial RO-Crate page of root-linked data entities.
    pub(crate) fn export_jsonld_page(
        &self,
        graph_id: &GraphId,
        offset: usize,
        limit: usize,
    ) -> Result<RoCratePage, RoCrateError> {
        let graph_version = self.engine.store().graph_version_digest(graph_id)?;
        let cx = self.crate_ctx(graph_id)?;
        let (total, page) = self.linked_entity_page(
            &cx,
            PageRequest {
                cursor: PageCursor::Offset(offset),
                limit,
            },
        )?;
        let jsonld = self.render_export_view(
            &cx,
            ExportRender {
                page_entities: &page,
                whole: false,
                pretty: false,
            },
        )?;
        let returned = page.len();
        let has_more = offset + returned < total;
        let next_cursor = if has_more {
            page.last()
                .map(|subject| encode_export_cursor(graph_id, graph_version, subject))
                .transpose()?
        } else {
            None
        };

        self.ensure_export_version(graph_id, graph_version)?;

        Ok(RoCratePage {
            jsonld,
            total_data_entities: total,
            returned_data_entities: returned,
            next_offset: has_more.then_some(offset + returned),
            next_cursor,
        })
    }

    /// Export a cursor-based partial RO-Crate page of root-linked data entities.
    pub(crate) fn export_page_after(
        &self,
        graph_id: &GraphId,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<RoCratePage, RoCrateError> {
        let graph_version = self.engine.store().graph_version_digest(graph_id)?;
        let cx = self.crate_ctx(graph_id)?;
        let after = cursor
            .map(|cursor| decode_export_cursor(cursor, graph_id, graph_version))
            .transpose()?
            .map(|payload| EncodedTerm(payload.last_subject));
        if let Some(after) = after.as_ref() {
            let root = cx.root_term();
            let has_part = EncodedTerm::from_named_node(&vocab::schema_has_part());
            if cx.hides(after)
                || !self.triple_is_live(
                    &cx,
                    TripleProbe {
                        subject: &root,
                        predicate: &has_part,
                        object: after,
                    },
                )?
            {
                return Err(RoCrateError::InvalidExportCursor {
                    reason: "last subject is not a visible entity in this graph".to_owned(),
                });
            }
        }
        // One extra entry beyond `limit` is the has-more probe.
        let (total, mut page) = self.linked_entity_page(
            &cx,
            PageRequest {
                cursor: PageCursor::After(after.as_ref()),
                limit: limit.saturating_add(1),
            },
        )?;
        let has_more = page.len() > limit;
        if has_more {
            page.truncate(limit);
        }
        let returned = page.len();
        let next_cursor = if has_more {
            page.last()
                .map(|subject| encode_export_cursor(graph_id, graph_version, subject))
                .transpose()?
        } else {
            None
        };
        let jsonld = self.render_export_view(
            &cx,
            ExportRender {
                page_entities: &page,
                whole: false,
                pretty: false,
            },
        )?;
        self.ensure_export_version(graph_id, graph_version)?;

        Ok(RoCratePage {
            jsonld,
            total_data_entities: total,
            returned_data_entities: returned,
            next_offset: None,
            next_cursor,
        })
    }

    fn ensure_export_version(
        &self,
        graph_id: &GraphId,
        expected: [u8; 32],
    ) -> Result<(), RoCrateError> {
        if self.engine.store().graph_version_digest(graph_id)? == expected {
            Ok(())
        } else {
            Err(RoCrateError::InvalidExportCursor {
                reason: "graph changed while the page was rendered".to_owned(),
            })
        }
    }

    /// Import JSON-LD, using direct creation for empty graphs and validated replacement otherwise.
    pub(crate) fn import_jsonld(
        &self,
        graph_id: GraphId,
        jsonld: &str,
    ) -> Result<Batch, RoCrateError> {
        let document = self.prepare_jsonld(&graph_id, jsonld, &PrepareRoCrateOptions::default())?;
        if !document.structural_findings.is_empty() {
            return Err(RoCrateError::Update(
                crate::replication::UpdateError::ValidationFailed(
                    document.structural_findings.clone(),
                ),
            ));
        }
        self.commit_prepared(document, &[])
    }

    /// Strict import path that validates complete RO-Crate semantics even for
    /// new-graph bootstrap imports.
    pub(crate) fn import_jsonld_checked(
        &self,
        graph_id: GraphId,
        jsonld: &str,
    ) -> Result<Batch, RoCrateError> {
        self.import_jsonld(graph_id, jsonld)
    }

    /// Compute the canonical change set for replacing a graph with a JSON-LD RO-Crate.
    pub(crate) fn plan_import_jsonld(
        &self,
        graph_id: &GraphId,
        jsonld: &str,
    ) -> Result<Vec<MaterializedQuadChange>, RoCrateError> {
        Ok(self
            .prepare_jsonld(graph_id, jsonld, &PrepareRoCrateOptions::default())?
            .encoded_changes)
    }

    /// Compute and validate the strict import change set without applying it.
    pub(crate) fn plan_checked_import(
        &self,
        graph_id: &GraphId,
        jsonld: &str,
    ) -> Result<Vec<MaterializedQuadChange>, RoCrateError> {
        let document = self.prepare_jsonld(graph_id, jsonld, &PrepareRoCrateOptions::default())?;
        if !document.structural_findings.is_empty() {
            return Err(RoCrateError::Update(
                crate::replication::UpdateError::ValidationFailed(document.structural_findings),
            ));
        }
        Ok(document.encoded_changes)
    }

    pub(crate) fn prepare_jsonld(
        &self,
        graph_id: &GraphId,
        jsonld: &str,
        options: &PrepareRoCrateOptions,
    ) -> Result<PreparedRoCrateDocument, RoCrateError> {
        enforce_import_limit(
            "max_input_bytes",
            jsonld.len(),
            options.limits.max_input_bytes,
        )?;

        let parse_started = Instant::now();
        let value: serde_json::Value = serde_json::from_str(jsonld)?;
        validate_import_limits(&value, &options.limits)?;
        validate_jsonld_import(&value)?;
        let parse_time = parse_started.elapsed();

        let encode_started = Instant::now();
        let context_version = detect_document_version(&value)?;
        let target = jsonld_triples_limited(graph_id, &value, &options.limits)?;
        let detected_version = match validate_crate_version(graph_id, &target, context_version) {
            // Until 0.2 the descriptor could name another version than the context.
            Err(RoCrateError::VersionMismatch { second, .. }) if self.replays_log => second,
            version => version?,
        };
        let document_digest = prepared_triple_digest(&target);
        let encoded_triples = target.len() as u64;
        let license = extract_raw_license(&value);
        let metadata = PreparedCrateMeta {
            render_hints: CrateRenderHints {
                context: normalized_import_context(&value, graph_id, &target),
                license_digest: license.as_ref().map(|_| triple_state_digest(&target)),
                license,
            },
            policy_to_persist: None,
        };
        let encode_time = encode_started.elapsed();

        let base = self.graph_base(graph_id)?;

        let structural_started = Instant::now();
        let pointers = SubmittedPointers::new(&value, graph_id);
        let mut structural_findings =
            complete_import_violations(graph_id, &target, Some(&pointers));
        if self.replays_log {
            // Until 0.2 a date could have any form.
            structural_findings
                .retain(|finding| finding.code != "invalid_date_published_lexical_value");
        }
        let structural_time = structural_started.elapsed();

        let diff_started = Instant::now();
        let cx = self.crate_ctx(graph_id)?;
        let encoded_changes =
            self.replacement_changes_bounded(&cx, target, options.limits.max_changes)?;
        let diff_time = diff_started.elapsed();

        if !self.base_is_current(graph_id, &base)? {
            return Err(RoCrateError::StalePreparedState {
                fence: "data graph changed during preparation".to_owned(),
            });
        }

        let mut metadata = metadata;
        if matches!(&base, PreparedGraphBase::New) {
            metadata.policy_to_persist = Some(options.new_graph_policy.clone().normalized());
        }
        Ok(PreparedRoCrateDocument {
            graph: graph_id.clone(),
            base,
            detected_version,
            document_digest,
            statistics: PreparedRoCrateStatistics {
                parse_count: 1,
                parse_time,
                encode_time,
                structural_time,
                diff_time,
                encoded_triples,
                encoded_changes: encoded_changes.len() as u64,
            },
            encoded_changes,
            structural_findings,
            metadata,
        })
    }

    pub(crate) fn commit_prepared(
        &self,
        document: PreparedRoCrateDocument,
        shape_versions: &[(GraphId, [u8; 32])],
    ) -> Result<Batch, RoCrateError> {
        let batch = self
            .engine
            .apply_bulk_prepared(crate::replication::PreparedWrite {
                graph: &document.graph,
                changes: document.encoded_changes,
                data_version: document.base.data_version(),
                shape_versions,
                extras: crate::replication::EventExtras {
                    settings: self.settings.clone(),
                    render_hints: Some(document.metadata.render_hints),
                    commit: self.commit.clone(),
                    request_digest: None,
                },
            })?;
        Ok(batch)
    }

    /// A document without imported context or license.
    fn plain_extras(&self) -> crate::replication::EventExtras {
        crate::replication::EventExtras {
            settings: self.settings.clone(),
            render_hints: Some(CrateRenderHints {
                context: None,
                license: None,
                license_digest: None,
            }),
            ..crate::replication::EventExtras::default()
        }
    }

    /// The state of a graph that a write prepared now relies on.
    fn graph_base(&self, graph_id: &GraphId) -> Result<PreparedGraphBase, RoCrateError> {
        let store = self.engine.store();
        Ok(match store.contains_graph(graph_id)? {
            true => PreparedGraphBase::Existing {
                data_version: store.graph_version_digest(graph_id)?,
            },
            false => PreparedGraphBase::New,
        })
    }

    fn base_is_current(
        &self,
        graph_id: &GraphId,
        base: &PreparedGraphBase,
    ) -> Result<bool, RoCrateError> {
        let store = self.engine.store();
        match base {
            PreparedGraphBase::New => Ok(!store.contains_graph(graph_id)?),
            PreparedGraphBase::Existing { data_version } => Ok(store.contains_graph(graph_id)?
                && store.graph_version_digest(graph_id)? == *data_version),
        }
    }

    /// Apply one property mutation to an entity. See [`PropertyUpdate`] for the
    /// `old_value` semantics.
    pub(crate) fn update_property(
        &self,
        graph_id: &GraphId,
        update: PropertyUpdate<'_>,
    ) -> Result<Batch, RoCrateError> {
        let cx = self.crate_ctx(graph_id)?;
        self.require_rocrate_initialized(&cx)?;
        let entity_id = normalize_entity_id(update.entity_id);
        // Use the read path's encoding so blank-node writes remain addressable.
        let subject = encoded_subject(&entity_id);
        let current = self.subject_triples(&cx, &entity_id)?;
        if current.is_empty() {
            return Err(RoCrateError::EntityNotFound(entity_id));
        }

        let property = normalize_property(update.predicate);
        let predicate_node = property_named_node(&property)?;
        let predicate_term = EncodedTerm::from_named_node(&predicate_node);
        let mut changes = Vec::new();

        match update.old_value {
            Some(old_value) => {
                let old_object = property_value_encoded(&property, old_value)?;
                if current
                    .iter()
                    .any(|(pred, obj)| pred == &predicate_term && obj == &old_object)
                {
                    changes.push(MaterializedQuadChange::Delete {
                        graph: graph_id.clone(),
                        subject: subject.clone(),
                        predicate: predicate_term.clone(),
                        object: old_object,
                    });
                }
            }
            None => {
                for (pred, obj) in &current {
                    if pred == &predicate_term {
                        changes.push(MaterializedQuadChange::Delete {
                            graph: graph_id.clone(),
                            subject: subject.clone(),
                            predicate: pred.clone(),
                            object: obj.clone(),
                        });
                    }
                }
            }
        }

        changes.push(MaterializedQuadChange::Insert {
            graph: graph_id.clone(),
            subject,
            predicate: predicate_term,
            object: property_value_encoded(&property, update.new_value)?,
        });

        Ok(self.engine.local_apply_changes(graph_id, changes)?)
    }

    /// Build one operation's interned graph id and orphan snapshot.
    fn crate_ctx(&self, graph: &GraphId) -> Result<CrateCtx, RoCrateError> {
        let store = self.engine.store();
        let graph_tid = store.lookup_term(&root_term(graph))?;
        let diagnostics = match graph_tid {
            Some(graph_tid) => store.graph_diagnostics_id(graph_tid)?,
            None => crate::core::GraphDiagnostics::default(),
        };
        Ok(CrateCtx {
            graph: graph.clone(),
            graph_tid,
            // Preserve blank-node encoding when importing diagnostic orphan ids.
            orphaned: diagnostics
                .orphaned_entities
                .iter()
                .map(|entity_id| encoded_subject(entity_id))
                .collect(),
        })
    }

    fn graph_is_empty(&self, cx: &CrateCtx) -> Result<bool, RoCrateError> {
        Ok(self.current_triples(cx)?.is_empty())
    }

    fn require_rocrate_initialized(&self, cx: &CrateCtx) -> Result<(), RoCrateError> {
        if self.root_is_dataset(cx)? {
            Ok(())
        } else {
            Err(RoCrateError::InvalidGraph(format!(
                "graph `{}` is not initialized as an RO-Crate",
                cx.graph.as_str()
            )))
        }
    }

    /// Test the visible root dataset type with three term lookups and one index probe.
    fn root_is_dataset(&self, cx: &CrateCtx) -> Result<bool, RoCrateError> {
        let root = cx.root_term();
        let dataset = EncodedTerm::from_named_node(&vocab::schema_dataset());
        // Preserve orphan hiding for both the root and the dataset type object.
        if cx.hides(&root) || cx.hides(&dataset) {
            return Ok(false);
        }
        let rdf_type = EncodedTerm::from_named_node(&vocab::rdf_type());
        self.triple_is_live(
            cx,
            TripleProbe {
                subject: &root,
                predicate: &rdf_type,
                object: &dataset,
            },
        )
    }

    /// O(1) probe for one live triple in the context's graph. Committed state
    /// only, like every other read here.
    fn triple_is_live(&self, cx: &CrateCtx, probe: TripleProbe<'_>) -> Result<bool, RoCrateError> {
        let Some(graph) = cx.graph_tid else {
            return Ok(false);
        };
        let store = self.engine.store();
        let (Some(subject), Some(predicate), Some(object)) = (
            store.lookup_term(probe.subject)?,
            store.lookup_term(probe.predicate)?,
            store.lookup_term(probe.object)?,
        ) else {
            return Ok(false);
        };
        store
            .contains_quad(EncodedQuad {
                graph,
                subject,
                predicate,
                object,
            })
            .map_err(Into::into)
    }

    fn upsert_entity_delta(
        &self,
        cx: &CrateCtx,
        upsert: EntityUpsert<'_>,
    ) -> Result<Batch, RoCrateError> {
        // Use the same constant-work parent visibility test as the bulk append entry point.
        if !self.visible_subject_exists(cx, upsert.parent_id)? {
            return Err(RoCrateError::EntityNotFound(upsert.parent_id.to_string()));
        }
        let mut changes = self.replace_subject_changes(cx, &upsert.entity)?;
        if upsert.parent_id == cx.root_id() {
            reassert_entity(cx, &upsert.entity, &mut changes)?;
        } else if !self.has_part_link(
            cx,
            HasPartLink {
                parent_id: upsert.parent_id,
                child_id: upsert.entity.entity_id,
            },
        )? {
            changes.push(insert_change(
                &cx.graph,
                upsert.parent_id,
                &vocab::schema_has_part(),
                encoded_subject(upsert.entity.entity_id),
            ));
        }
        Ok(self.engine.local_apply_changes(&cx.graph, changes)?)
    }

    /// Diff one subject's stored triples against exactly the triples `spec`
    /// describes: deletes for what is no longer wanted, inserts for what is new.
    fn replace_subject_changes(
        &self,
        cx: &CrateCtx,
        spec: &EntitySpec<'_>,
    ) -> Result<Vec<MaterializedQuadChange>, RoCrateError> {
        let subject = encoded_subject(spec.entity_id);
        let desired: BTreeSet<(EncodedTerm, EncodedTerm)> =
            entity_subject_triples(spec)?.into_iter().collect();
        let current: BTreeSet<(EncodedTerm, EncodedTerm)> = self
            .stored_subject_triples(cx, spec.entity_id)?
            .into_iter()
            .collect();

        let mut changes = Vec::new();
        for (predicate, object) in current.difference(&desired) {
            changes.push(MaterializedQuadChange::Delete {
                graph: cx.graph.clone(),
                subject: subject.clone(),
                predicate: predicate.clone(),
                object: object.clone(),
            });
        }
        for (predicate, object) in desired.difference(&current) {
            changes.push(MaterializedQuadChange::Insert {
                graph: cx.graph.clone(),
                subject: subject.clone(),
                predicate: predicate.clone(),
                object: object.clone(),
            });
        }
        Ok(changes)
    }

    /// Clear only predicates named by the patch, preserving unrelated subject triples.
    fn patch_subject_changes(
        &self,
        cx: &CrateCtx,
        patch: SubjectPatch<'_>,
    ) -> Result<Vec<MaterializedQuadChange>, RoCrateError> {
        let subject = encoded_subject(patch.subject_id);
        let current: BTreeSet<(EncodedTerm, EncodedTerm)> = self
            .stored_subject_triples(cx, patch.subject_id)?
            .into_iter()
            .collect();
        let desired: BTreeSet<(EncodedTerm, EncodedTerm)> = patch.desired.into_iter().collect();
        let mut replaced: BTreeSet<EncodedTerm> = desired
            .iter()
            .map(|(predicate, _)| predicate.clone())
            .collect();
        replaced.extend(
            patch
                .replaced_predicates
                .iter()
                .map(EncodedTerm::from_named_node),
        );

        let mut changes = Vec::new();
        for (predicate, object) in current.difference(&desired) {
            if replaced.contains(predicate) {
                changes.push(MaterializedQuadChange::Delete {
                    graph: cx.graph.clone(),
                    subject: subject.clone(),
                    predicate: predicate.clone(),
                    object: object.clone(),
                });
            }
        }
        for (predicate, object) in desired.difference(&current) {
            changes.push(MaterializedQuadChange::Insert {
                graph: cx.graph.clone(),
                subject: subject.clone(),
                predicate: predicate.clone(),
                object: object.clone(),
            });
        }
        Ok(changes)
    }

    /// The visible `(predicate, object)` pairs of one subject: nothing when the
    /// subject itself is orphaned, and never a pair pointing at an orphan.
    fn subject_triples(
        &self,
        cx: &CrateCtx,
        subject_id: &str,
    ) -> Result<Vec<(EncodedTerm, EncodedTerm)>, RoCrateError> {
        if cx.hides(&encoded_subject(subject_id)) {
            return Ok(Vec::new());
        }
        Ok(cx.retain_visible(self.stored_subject_triples(cx, subject_id)?))
    }

    /// The `(predicate, object)` pairs a subject really holds, orphan-hidden
    /// ones included: the diff base a replace or patch must delete against.
    fn stored_subject_triples(
        &self,
        cx: &CrateCtx,
        subject_id: &str,
    ) -> Result<Vec<(EncodedTerm, EncodedTerm)>, RoCrateError> {
        let store = self.engine.store();
        let (Some(graph_tid), Some(subject_tid)) = (
            cx.graph_tid,
            store.lookup_term(&encoded_subject(subject_id))?,
        ) else {
            return Ok(Vec::new());
        };
        Ok(store.triples_for_subject(graph_tid, subject_tid)?)
    }

    /// Read stored root triples while filtering the separately paged `hasPart` fan-out in storage.
    fn root_without_parts(&self, cx: &CrateCtx) -> Result<Vec<SubjectPair>, RoCrateError> {
        let store = self.engine.store();
        let (Some(graph_tid), Some(subject_tid)) =
            (cx.graph_tid, store.lookup_term(&cx.root_term())?)
        else {
            return Ok(Vec::new());
        };
        let has_part = EncodedTerm::from_named_node(&vocab::schema_has_part());
        Ok(match store.lookup_term(&has_part)? {
            Some(excluded) => {
                store.triples_excluding_predicate(graph_tid, subject_tid, excluded)?
            }
            None => store.triples_for_subject(graph_tid, subject_tid)?,
        })
    }

    fn has_part_link(&self, cx: &CrateCtx, link: HasPartLink<'_>) -> Result<bool, RoCrateError> {
        let parent = encoded_subject(link.parent_id);
        let child = encoded_subject(link.child_id);
        // A link is invisible when either its parent or child is orphaned.
        if cx.hides(&parent) || cx.hides(&child) {
            return Ok(false);
        }
        let has_part = EncodedTerm::from_named_node(&vocab::schema_has_part());
        self.triple_is_live(
            cx,
            TripleProbe {
                subject: &parent,
                predicate: &has_part,
                object: &child,
            },
        )
    }

    /// Reads the descriptor and the root, which each export needs.
    fn export_ctx<'a>(
        &self,
        cx: &'a CrateCtx,
        raw_context: Option<&str>,
    ) -> Result<ExportCtx<'a>, RoCrateError> {
        let descriptor = self.stored_subject_triples(cx, METADATA_ID)?;
        let root = self.root_without_parts(cx)?;
        let version = stored_version([&descriptor, &root], raw_context)?;
        let conforms_to = EncodedTerm::from_named_node(&crate_conforms_to());
        let conforms = (descriptor.iter()).any(|(predicate, _)| *predicate == conforms_to);
        let subjects = [(METADATA_ID, descriptor), (cx.root_id(), root)];
        let read = subjects.map(|(id, triples)| {
            let triples = match cx.hides(&encoded_subject(id)) {
                true => Vec::new(),
                false => cx.retain_visible(triples),
            };
            (id.to_owned(), triples.into())
        });
        Ok(ExportCtx {
            cx,
            version,
            conforms,
            read: RefCell::new(HashMap::from(read)),
        })
    }

    /// The visible triples of a subject, which a small export reads once.
    fn export_triples(
        &self,
        export: &ExportCtx<'_>,
        subject_id: &str,
    ) -> Result<Rc<[SubjectPair]>, RoCrateError> {
        if let Some(triples) = export.read.borrow().get(subject_id) {
            return Ok(Rc::clone(triples));
        }
        let triples: Rc<[SubjectPair]> = self.subject_triples(export.cx, subject_id)?.into();
        let mut read = export.read.borrow_mut();
        if read.len() < EXPORT_SUBJECTS {
            read.insert(subject_id.to_owned(), Rc::clone(&triples));
        }
        Ok(triples)
    }

    fn build_export_view(
        &self,
        export: &ExportCtx<'_>,
        view: ExportView<'_>,
    ) -> Result<RoCrate, RoCrateError> {
        let cx = export.cx;
        let metadata = export_metadata_descriptor(MetadataExportView {
            graph_id: &cx.graph,
            triples: &self.export_triples(export, METADATA_ID)?,
            ctx: view.ctx,
            version: view.version,
        })?;

        let extra = self.collect_view_entities(export, view.page_entities)?;
        let mut has_part = Vec::new();
        for entity in view.page_entities {
            ensure_non_star(entity)?;
            if let Some(reference) = encoded_reference_value(entity) {
                has_part.push(reference);
            }
        }
        let mut entities = Vec::with_capacity(extra.contextual.len() + extra.artifacts.len());
        for subject_id in extra.contextual.iter().chain(extra.artifacts.iter()) {
            let triples = self.export_triples(export, subject_id)?;
            if triples.is_empty() {
                continue;
            }
            // Only artifacts in the document get a link, so the root names nothing that is left out.
            // A whole export has the folder that already links them.
            if !view.whole && extra.artifacts.contains(subject_id) {
                has_part.push(subject_id.clone());
            }
            entities.push(export_graph_entity(subject_id, &triples, view.ctx, false)?);
        }

        let root = export_root_entity(RootExportView {
            graph_id: &cx.graph,
            triples: &self.export_triples(export, cx.root_id())?,
            has_part,
            ctx: view.ctx,
            version: view.version,
        })?;

        let mut graph = vec![
            GraphVector::MetadataDescriptor(metadata),
            GraphVector::RootDataEntity(root),
        ];
        graph.extend(entities);

        for entity in view.page_entities {
            ensure_non_star(entity)?;
            let Some(subject_id) = encoded_reference_value(entity) else {
                continue;
            };
            if subject_id == cx.root_id() || subject_id == METADATA_ID {
                continue;
            }
            let triples = self.export_triples(export, &subject_id)?;
            if triples.is_empty() {
                continue;
            }
            graph.push(export_graph_entity(&subject_id, &triples, view.ctx, true)?);
        }
        if view.whole {
            let listed = graph.iter().map(|entity| entity.get_id().to_owned());
            for subject_id in self.unlisted_subjects(cx, &listed.collect())? {
                let triples = self.export_triples(export, &subject_id)?;
                if !triples.is_empty() {
                    graph.push(export_graph_entity(&subject_id, &triples, view.ctx, false)?);
                }
            }
        }

        Ok(RoCrate {
            context: default_context(view.version),
            graph,
        })
    }

    /// The visible entities that are not `listed`: the parts of a folder, and those that no other
    /// entity names. A save would delete what a full export leaves out.
    fn unlisted_subjects(
        &self,
        cx: &CrateCtx,
        listed: &HashSet<String>,
    ) -> Result<BTreeSet<String>, RoCrateError> {
        let store = self.engine.store();
        let mut unlisted = BTreeSet::new();
        let Some(graph_tid) = cx.graph_tid else {
            return Ok(unlisted);
        };
        let mut last = None;
        store.visit_graph_quads::<crate::store::StoreError, _>(graph_tid, |quad| {
            if last.replace(quad.subject) != Some(quad.subject) {
                let subject = store.decode_term(quad.subject)?;
                let id = encoded_reference_value(&subject).filter(|_| !cx.hides(&subject));
                unlisted.extend(id.filter(|id| !listed.contains(id)));
            }
            Ok(())
        })?;
        Ok(unlisted)
    }

    /// Render JSON-LD with the stored raw context, or the bare default when none exists.
    fn render_export_view(
        &self,
        cx: &CrateCtx,
        render: ExportRender<'_>,
    ) -> Result<String, RoCrateError> {
        let raw_context = self.engine.store().graph_context(&cx.graph)?;
        let export = self.export_ctx(cx, raw_context.as_deref())?;
        let ctx = ContextTermMap::from_raw(raw_context.as_deref(), export.version);
        #[cfg(test)]
        tests::pause_export();
        let rocrate = self.build_export_view(
            &export,
            ExportView {
                page_entities: render.page_entities,
                whole: render.whole,
                ctx: &ctx,
                version: export.version,
            },
        )?;
        let mut document = serde_json::to_value(&rocrate)?;
        if !export.conforms
            && let Some(metadata) = graph_entry(&mut document, METADATA_ID)
        {
            metadata.remove("conformsTo");
        }
        // The typed model keeps one plain value of these, without its language.
        let context = raw_context.as_deref().map(serde_json::from_str);
        let context: serde_json::Value = context.transpose()?.unwrap_or_default();
        for (id, key) in [
            (METADATA_ID, "conformsTo"),
            (cx.root_id(), "name"),
            (cx.root_id(), "description"),
        ] {
            let triples = self.export_triples(&export, id)?;
            let stored = (triples.iter())
                .filter(|(predicate, _)| predicate_key(predicate, &ctx) == key)
                .map(|(_, object)| serde_json::to_value(value_from_term(object)));
            let mut values = stored.collect::<Result<Vec<_>, _>>()?;
            let value = match values.len() {
                1 if values[0].get("@language").is_some() => values.pop(),
                0 | 1 => None,
                _ => Some(serde_json::Value::Array(values)),
            };
            if let (Some(value), Some(entry)) = (value, graph_entry(&mut document, id)) {
                entry.insert(key.to_string(), value);
            }
        }
        // Where the context reads a map, an object is taken for one unless it stands in a list.
        // The license comes afterwards, since it stays as the document had it.
        let graph = (raw_context.as_deref()).filter(|raw| raw.contains("@container"));
        let graph = graph.and_then(|_| document["@graph"].as_array_mut());
        let entries = graph.into_iter().flatten();
        for (key, value) in entries.filter_map(|entry| entry.as_object_mut()).flatten() {
            if value.is_object() && has_container(&context, key) {
                *value = serde_json::Value::Array(vec![value.take()]);
            }
        }
        let license = EncodedTerm::from_named_node(&vocab::schema_license());
        let mut license_values = self
            .export_triples(&export, cx.root_id())?
            .iter()
            .filter(|(predicate, _)| *predicate == license)
            .map(|(_, object)| serde_json::to_value(value_from_term(object)))
            .collect::<Result<Vec<_>, _>>()?;
        let license = match license_values.len() {
            0 | 1 => license_values.pop(),
            _ => Some(serde_json::Value::Array(license_values)),
        };
        let license = self.imported_license(cx, license)?;
        if let Some(root) = graph_entry(&mut document, cx.root_id()) {
            match license {
                Some(license) => drop(root.insert("license".to_string(), license)),
                None => drop(root.remove("license")),
            }
        }
        match raw_context {
            None if render.pretty => Ok(serde_json::to_string_pretty(&document)?),
            None => Ok(serde_json::to_string(&document)?),
            Some(raw) => splice_context_json(document, &raw, render.pretty),
        }
    }

    /// The license as the document had it that a graph was imported from, or `rendered` if the
    /// graph has none or changed since.
    fn imported_license(
        &self,
        cx: &CrateCtx,
        rendered: Option<serde_json::Value>,
    ) -> Result<Option<serde_json::Value>, RoCrateError> {
        let Some((raw, digest)) = self.engine.store().graph_license(&cx.graph)? else {
            return Ok(rendered);
        };
        let imported = Some(serde_json::from_str(&raw)?);
        // Most licenses look the same either way, which spares reading the whole graph.
        if imported == rendered || digest != self.graph_digest(cx)? {
            return Ok(rendered);
        }
        Ok(imported)
    }

    fn plan_rocrate_replacement(
        &self,
        cx: &CrateCtx,
        rocrate: &mut RoCrate,
    ) -> Result<Vec<MaterializedQuadChange>, RoCrateError> {
        normalize_rocrate(rocrate);
        let target = rocrate_triples(rocrate)?;
        diff_triples(&cx.graph, &self.replacement_base(cx, &target)?, &target)
    }

    fn current_triples(&self, cx: &CrateCtx) -> Result<BTreeSet<TripleKey>, RoCrateError> {
        let store = self.engine.store();
        let Some(graph_tid) = cx.graph_tid else {
            return Ok(BTreeSet::new());
        };

        let mut triples = BTreeSet::new();
        let mut term_cache = HashMap::new();
        store.visit_graph_quads::<crate::store::StoreError, _>(graph_tid, |quad| {
            let subject = store.decode_term_cached(&mut term_cache, quad.subject)?;
            let predicate = store.decode_term_cached(&mut term_cache, quad.predicate)?;
            let object = store.decode_term_cached(&mut term_cache, quad.object)?;
            if !cx.hides(&subject) && !cx.hides(&object) {
                triples.insert((subject, predicate, object));
            }
            Ok(())
        })?;
        Ok(triples)
    }

    /// The triples a replacement deletes against, per [`ReplacementBase`].
    fn replacement_base(
        &self,
        cx: &CrateCtx,
        target: &BTreeSet<TripleKey>,
    ) -> Result<BTreeSet<TripleKey>, RoCrateError> {
        let store = self.engine.store();
        let Some(graph_tid) = cx.graph_tid else {
            return Ok(BTreeSet::new());
        };

        let base = ReplacementBase::new(cx, target);
        let mut triples = BTreeSet::new();
        let mut term_cache = HashMap::new();
        store.visit_graph_quads::<crate::store::StoreError, _>(graph_tid, |quad| {
            let triple = (
                store.decode_term_cached(&mut term_cache, quad.subject)?,
                store.decode_term_cached(&mut term_cache, quad.predicate)?,
                store.decode_term_cached(&mut term_cache, quad.object)?,
            );
            if base.covers(&triple) {
                triples.insert(triple);
            }
            Ok(())
        })?;
        Ok(triples)
    }

    fn graph_digest(&self, cx: &CrateCtx) -> Result<[u8; 32], RoCrateError> {
        Ok(triple_state_digest(&self.current_triples(cx)?))
    }

    /// Diff an encoded candidate against the durable GSPO stream without
    /// decoding or retaining a complete copy of the current graph.
    fn replacement_changes_bounded(
        &self,
        cx: &CrateCtx,
        target: BTreeSet<TripleKey>,
        max_changes: usize,
    ) -> Result<Vec<MaterializedQuadChange>, RoCrateError> {
        let store = self.engine.store();
        let mut term_ids: HashMap<TermId, EncodedTerm> = HashMap::new();
        let mut rewritten = HashSet::new();
        let mut remaining = BTreeMap::new();
        for triple in target {
            let subject = checked_target_id(store, &mut term_ids, &triple.0)?;
            let predicate = checked_target_id(store, &mut term_ids, &triple.1)?;
            let object = checked_target_id(store, &mut term_ids, &triple.2)?;
            rewritten.insert(subject);
            remaining.insert((subject, predicate, object), triple);
        }

        let hidden = cx.orphaned.iter().map(hash_term).collect::<HashSet<_>>();
        let mut changes = Vec::new();
        if let Some(graph_tid) = cx.graph_tid {
            store.visit_graph_quads::<RoCrateError, _>(graph_tid, |quad| {
                if !rewritten.contains(&quad.subject)
                    && (hidden.contains(&quad.subject) || hidden.contains(&quad.object))
                {
                    return Ok(());
                }
                if remaining
                    .remove(&(quad.subject, quad.predicate, quad.object))
                    .is_some()
                {
                    return Ok(());
                }
                push_import_change(
                    &mut changes,
                    MaterializedQuadChange::Delete {
                        graph: cx.graph.clone(),
                        subject: store.decode_term(quad.subject)?,
                        predicate: store.decode_term(quad.predicate)?,
                        object: store.decode_term(quad.object)?,
                    },
                    max_changes,
                )
            })?;
        }

        for (_, (subject, predicate, object)) in remaining {
            push_import_change(
                &mut changes,
                MaterializedQuadChange::Insert {
                    graph: cx.graph.clone(),
                    subject,
                    predicate,
                    object,
                },
                max_changes,
            )?;
        }
        Ok(changes)
    }

    fn visible_subject_exists(
        &self,
        cx: &CrateCtx,
        subject_id: &str,
    ) -> Result<bool, RoCrateError> {
        let subject = encoded_subject(subject_id);
        if cx.hides(&subject) {
            return Ok(false);
        }
        Ok(self.engine.store().contains_subject(&cx.graph, &subject)?)
    }

    /// Return a page and total of visible root `hasPart` objects in decoded-term order.
    /// With orphans, scan ordered windows and skip hidden entries without decoding all fan-out.
    fn linked_entity_page(
        &self,
        cx: &CrateCtx,
        page: PageRequest<'_>,
    ) -> Result<(usize, Vec<EncodedTerm>), RoCrateError> {
        let store = self.engine.store();
        let root = cx.root_term();
        let has_part = EncodedTerm::from_named_node(&vocab::schema_has_part());

        if cx.orphaned.is_empty() {
            return Ok(store.objects_page(
                GraphSubjectPredicate {
                    graph: &cx.graph,
                    subject: &root,
                    predicate: &has_part,
                },
                page,
            )?);
        }

        // An orphaned root exposes no triples at all, so it links to nothing.
        if cx.hides(&root) {
            return Ok((0, Vec::new()));
        }

        // Count indexed objects and subtract only orphan objects linked from the root.
        let raw_total = store.count_matching_objects(&cx.graph, &root, &has_part)?;
        let mut hidden = 0usize;
        for orphan in &cx.orphaned {
            if self.triple_is_live(
                cx,
                TripleProbe {
                    subject: &root,
                    predicate: &has_part,
                    object: orphan,
                },
            )? {
                hidden += 1;
            }
        }
        let total = raw_total.saturating_sub(hidden);

        let limit = page.limit;
        if limit == 0 {
            return Ok((total, Vec::new()));
        }
        let (mut skip, start_after) = match page.cursor {
            PageCursor::Offset(offset) => (offset, None),
            PageCursor::After(after) => (0, after),
        };
        // Enough headroom that a single window can still yield `limit` visible
        // entries even if every hidden entry happens to fall inside it.
        let step = limit.saturating_add(hidden);

        let mut visible = Vec::new();
        let mut anchor: Option<EncodedTerm> = None;
        loop {
            let cursor = match &anchor {
                Some(term) => PageCursor::After(Some(term)),
                None => PageCursor::After(start_after),
            };
            let (_, window) = store.objects_page(
                GraphSubjectPredicate {
                    graph: &cx.graph,
                    subject: &root,
                    predicate: &has_part,
                },
                PageRequest {
                    cursor,
                    limit: step,
                },
            )?;
            let Some(last) = window.last().cloned() else {
                return Ok((total, visible));
            };
            for object in window {
                if cx.hides(&object) {
                    continue;
                }
                if skip > 0 {
                    skip -= 1;
                    continue;
                }
                visible.push(object);
                if visible.len() == limit {
                    return Ok((total, visible));
                }
            }
            anchor = Some(last);
        }
    }

    fn collect_view_entities(
        &self,
        export: &ExportCtx<'_>,
        page_entities: &[EncodedTerm],
    ) -> Result<PartialViewEntities, RoCrateError> {
        let cx = export.cx;
        let page_subjects: HashSet<String> = page_entities
            .iter()
            .filter_map(encoded_reference_value)
            .collect();
        let mut queue = VecDeque::from([METADATA_ID.to_string(), cx.root_id().to_string()]);
        queue.extend(page_subjects.iter().cloned());

        let mut expanded = HashSet::new();
        let mut collected = PartialViewEntities::default();
        let has_artifact =
            EncodedTerm::from_named_node(&NamedNode::new_unchecked(PROF_ARTIFACT_IRI));

        while let Some(subject_id) = queue.pop_front() {
            if !expanded.insert(subject_id.clone()) {
                continue;
            }

            let references = self.export_triples(export, &subject_id)?;
            let is_resource_descriptor = triples_have_type(&references, PROF_DESCRIPTOR_IRI);

            for (predicate, object) in references.iter() {
                let Some(candidate_id) = encoded_reference_value(object) else {
                    continue;
                };
                if candidate_id == cx.root_id()
                    || candidate_id == METADATA_ID
                    || page_subjects.contains(&candidate_id)
                {
                    continue;
                }

                let triples = self.export_triples(export, &candidate_id)?;
                if triples.is_empty() {
                    continue;
                }
                let is_profile_artifact = is_resource_descriptor
                    && *predicate == has_artifact
                    && (triples_have_type(&triples, "File")
                        || triples_have_type(&triples, "MediaObject"));
                let inserted = if is_profile_artifact {
                    collected.artifacts.insert(candidate_id.clone())
                } else if describes_context_entity(&triples) {
                    collected.contextual.insert(candidate_id.clone())
                } else {
                    continue;
                };

                if inserted {
                    queue.push_back(candidate_id);
                }
            }
        }

        Ok(collected)
    }
}

/// Whether `context`, or one inside it, gives `term` a container, such as a map from languages to
/// texts.
fn has_container(context: &serde_json::Value, term: &str) -> bool {
    match context {
        serde_json::Value::Array(contexts) => {
            (contexts.iter()).any(|context| has_container(context, term))
        }
        serde_json::Value::Object(terms) => terms.iter().any(|(name, definition)| {
            (name == term && definition.get("@container").is_some())
                || has_container(definition, term)
        }),
        _ => false,
    }
}

/// The entry `id` of a rendered document.
fn graph_entry<'a>(
    document: &'a mut serde_json::Value,
    id: &str,
) -> Option<&'a mut serde_json::Map<String, serde_json::Value>> {
    let entries = document.get_mut("@graph")?.as_array_mut()?;
    let is_wanted =
        |entry: &&mut serde_json::Value| entry.get("@id").is_some_and(|found| found == id);
    entries.iter_mut().find(is_wanted)?.as_object_mut()
}

fn insert_change(
    graph_id: &GraphId,
    subject_id: &str,
    predicate: &NamedNode,
    object: EncodedTerm,
) -> MaterializedQuadChange {
    MaterializedQuadChange::Insert {
        graph: graph_id.clone(),
        subject: encoded_subject(subject_id),
        predicate: EncodedTerm::from_named_node(predicate),
        object,
    }
}

fn scaffold_with_license(
    graph_id: &GraphId,
    name: &str,
    description: &str,
    date_published: &str,
    license_value: Option<EncodedTerm>,
    version: RoCrateVersion,
) -> Vec<MaterializedQuadChange> {
    let root_id = root_id(graph_id);
    let mut changes = vec![
        insert_change(
            graph_id,
            METADATA_ID,
            &vocab::rdf_type(),
            EncodedTerm::from_named_node(&vocab::schema_creative_work()),
        ),
        insert_change(
            graph_id,
            METADATA_ID,
            &crate_conforms_to(),
            encoded_identifier(version.specification_url()),
        ),
        insert_change(
            graph_id,
            METADATA_ID,
            &vocab::schema_about(),
            encoded_identifier(root_id),
        ),
        insert_change(
            graph_id,
            root_id,
            &vocab::rdf_type(),
            EncodedTerm::from_named_node(&vocab::schema_dataset()),
        ),
        insert_change(
            graph_id,
            root_id,
            &vocab::schema_name(),
            encoded_literal(name),
        ),
        insert_change(
            graph_id,
            root_id,
            &vocab::schema_description(),
            encoded_literal(description),
        ),
        insert_change(
            graph_id,
            root_id,
            &vocab::schema_date_published(),
            encoded_literal(date_published),
        ),
    ];
    if let Some(license_value) = license_value {
        changes.push(insert_change(
            graph_id,
            root_id,
            &vocab::schema_license(),
            license_value,
        ));
    }
    changes
}

fn crate_with_license(
    graph_id: &GraphId,
    name: &str,
    description: &str,
    date_published: &str,
    license: License,
    version: RoCrateVersion,
) -> RoCrate {
    let root_id = root_id(graph_id);
    RoCrate {
        context: default_context(version),
        graph: vec![
            GraphVector::MetadataDescriptor(MetadataDescriptor {
                id: METADATA_ID.to_string(),
                type_: DataType::Term("CreativeWork".to_string()),
                conforms_to: Id::Id(version.specification_url().to_string()),
                about: Id::Id(root_id.to_string()),
                dynamic_entity: Some(HashMap::new()),
            }),
            GraphVector::RootDataEntity(RootDataEntity {
                id: root_id.to_string(),
                type_: DataType::Term("Dataset".to_string()),
                name: name.to_string(),
                description: description.to_string(),
                date_published: date_published.to_string(),
                license,
                dynamic_entity: Some(HashMap::new()),
            }),
        ],
    }
}

fn triples_from_changes(changes: &[MaterializedQuadChange]) -> BTreeSet<TripleKey> {
    changes
        .iter()
        .filter_map(|change| match change {
            MaterializedQuadChange::Insert {
                subject,
                predicate,
                object,
                ..
            } => Some((subject.clone(), predicate.clone(), object.clone())),
            MaterializedQuadChange::Delete { .. } => None,
        })
        .collect()
}

fn prepared_triple_digest(triples: &BTreeSet<TripleKey>) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"craqle-rocrate-candidate-v1");
    for (subject, predicate, object) in triples {
        for term in [subject, predicate, object] {
            hasher.update(&(term.0.len() as u64).to_be_bytes());
            hasher.update(term.0.as_bytes());
        }
    }
    *hasher.finalize().as_bytes()
}

fn triple_state_digest(triples: &BTreeSet<TripleKey>) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    for (subject, predicate, object) in triples {
        for term in [subject, predicate, object] {
            let bytes = term.0.as_bytes();
            hasher.update(&(bytes.len() as u64).to_be_bytes());
            hasher.update(bytes);
        }
    }
    *hasher.finalize().as_bytes()
}

fn checked_target_id(
    store: &crate::store::GraphStore,
    seen: &mut HashMap<TermId, EncodedTerm>,
    term: &EncodedTerm,
) -> Result<TermId, RoCrateError> {
    let id = hash_term(term);
    if let Some(previous) = seen.get(&id) {
        if previous != term {
            return Err(crate::store::StoreError::TermCollision {
                attempted: term.0.clone(),
                existing: previous.0.clone(),
            }
            .into());
        }
    } else {
        store.lookup_term(term)?;
        seen.insert(id, term.clone());
    }
    Ok(id)
}

fn push_import_change(
    changes: &mut Vec<MaterializedQuadChange>,
    change: MaterializedQuadChange,
    maximum: usize,
) -> Result<(), RoCrateError> {
    enforce_import_limit("max_changes", changes.len().saturating_add(1), maximum)?;
    changes.push(change);
    Ok(())
}

fn diff_triples(
    graph_id: &GraphId,
    current: &BTreeSet<TripleKey>,
    target: &BTreeSet<TripleKey>,
) -> Result<Vec<MaterializedQuadChange>, RoCrateError> {
    let mut changes = Vec::new();
    for triple in current.difference(target) {
        changes.push(MaterializedQuadChange::Delete {
            graph: graph_id.clone(),
            subject: triple.0.clone(),
            predicate: triple.1.clone(),
            object: triple.2.clone(),
        });
    }
    for triple in target.difference(current) {
        changes.push(MaterializedQuadChange::Insert {
            graph: graph_id.clone(),
            subject: triple.0.clone(),
            predicate: triple.1.clone(),
            object: triple.2.clone(),
        });
    }
    Ok(changes)
}

#[derive(Default)]
struct SubmittedPointers {
    graph: String,
    entities: HashMap<String, String>,
    properties: HashMap<(String, String), String>,
}

impl SubmittedPointers {
    fn new(value: &serde_json::Value, graph_id: &GraphId) -> Self {
        let Some(document) = value.as_object() else {
            return Self::default();
        };
        let mut terms = HashMap::new();
        if let Some(context) = document.get("@context") {
            collect_context_terms(context, &mut terms, false);
        }
        let Some((graph_key, entries)) = document.iter().find_map(|(key, value)| {
            (key == "@graph" || key == "graph" || terms.get(key).is_some_and(|iri| iri == "@graph"))
                .then(|| value.as_array().map(|entries| (key, entries)))
                .flatten()
        }) else {
            return Self::default();
        };

        let graph = format!("/{}", escape_pointer(graph_key));
        let import_root = entries.iter().find_map(|entry| {
            let entity = entry.as_object()?;
            let id = submitted_id(entity, &terms)?;
            if normalize_entity_id(id) != METADATA_ID {
                return None;
            }
            entity.iter().find_map(|(key, value)| {
                (submitted_predicate(key, &terms).as_deref()
                    == Some(vocab::schema_about().as_str()))
                .then(|| reference_id(value, &terms))
                .flatten()
            })
        });

        let mut pointers = Self {
            graph,
            ..Self::default()
        };
        for (index, entry) in entries.iter().enumerate() {
            let Some(entity) = entry.as_object() else {
                continue;
            };
            let Some(id) = submitted_id(entity, &terms) else {
                continue;
            };
            let normalized = normalize_entity_id(id);
            // Key by the change-set term so explicit blank nodes retain their own JSON pointer.
            let entity_term = if import_root.as_deref() == Some(normalized.as_str()) {
                root_term(graph_id)
            } else {
                encoded_subject(&normalized)
            };
            let entity_pointer = format!("{}/{index}", pointers.graph);
            pointers
                .entities
                .insert(entity_term.0.clone(), entity_pointer.clone());

            for key in entity.keys() {
                let Some(predicate) = submitted_predicate(key, &terms) else {
                    continue;
                };
                pointers.properties.insert(
                    (entity_term.0.clone(), predicate),
                    format!("{entity_pointer}/{}", escape_pointer(key)),
                );
            }
        }
        pointers
    }

    fn entity(&self, entity: &EncodedTerm) -> String {
        self.entities
            .get(&entity.0)
            .cloned()
            .unwrap_or_else(|| self.graph.clone())
    }

    fn property(&self, entity: &EncodedTerm, predicate: &EncodedTerm) -> String {
        self.properties
            .get(&(entity.0.clone(), predicate_iri(predicate)))
            .cloned()
            .unwrap_or_else(|| self.entity(entity))
    }
}

fn submitted_id<'a>(
    entity: &'a serde_json::Map<String, serde_json::Value>,
    terms: &HashMap<String, String>,
) -> Option<&'a str> {
    entity.iter().find_map(|(key, value)| {
        (key == "@id" || key == "id" || terms.get(key).is_some_and(|iri| iri == "@id"))
            .then(|| value.as_str())
            .flatten()
    })
}

fn reference_id(value: &serde_json::Value, terms: &HashMap<String, String>) -> Option<String> {
    match value {
        serde_json::Value::String(id) => Some(normalize_entity_id(id)),
        serde_json::Value::Array(values) => {
            values.iter().find_map(|value| reference_id(value, terms))
        }
        serde_json::Value::Object(object) => submitted_id(object, terms).map(normalize_entity_id),
        _ => None,
    }
}

fn submitted_predicate(key: &str, terms: &HashMap<String, String>) -> Option<String> {
    if key == "@type" || key == "type" || terms.get(key).is_some_and(|iri| iri == "@type") {
        return Some(vocab::rdf_type().as_str().to_string());
    }
    if key.starts_with('@') || terms.get(key).is_some_and(|iri| iri.starts_with('@')) {
        return None;
    }
    let term = terms.get(key).map_or(key, String::as_str);
    if term == "conformsTo" {
        return Some(DCTERMS_CONFORMS_IRI.to_string());
    }
    property_named_node(&normalize_property(term))
        .ok()
        .map(|predicate| predicate.as_str().to_string())
}

fn predicate_iri(predicate: &EncodedTerm) -> String {
    predicate
        .to_named_node()
        .map(|predicate| predicate.as_str().to_string())
        .unwrap_or_default()
}

fn violation_pointer(
    pointers: Option<&SubmittedPointers>,
    entity: &EncodedTerm,
    predicate: &EncodedTerm,
) -> String {
    pointers.map_or_else(String::new, |pointers| pointers.property(entity, predicate))
}

fn context_version(url: &str) -> Result<Option<RoCrateVersion>, RoCrateError> {
    match url {
        ROCRATE_CONTEXT_11 => Ok(Some(RoCrateVersion::V1_1)),
        ROCRATE_CONTEXT_12 => Ok(Some(RoCrateVersion::V1_2)),
        ROCRATE_CONTEXT_13 => Ok(Some(RoCrateVersion::V1_3)),
        _ if version_context(url) => Err(RoCrateError::UnknownVersion(url.to_string())),
        _ => Ok(None),
    }
}

fn supported_context(url: &str) -> bool {
    matches!(
        url,
        ROCRATE_CONTEXT_11 | ROCRATE_CONTEXT_12 | ROCRATE_CONTEXT_13
    )
}

fn spec_version(url: &str) -> Result<Option<RoCrateVersion>, RoCrateError> {
    match url {
        ROCRATE_SPEC_11 => Ok(Some(RoCrateVersion::V1_1)),
        ROCRATE_SPEC_12 => Ok(Some(RoCrateVersion::V1_2)),
        ROCRATE_SPEC_13 => Ok(Some(RoCrateVersion::V1_3)),
        _ if version_spec(url) => Err(RoCrateError::UnknownVersion(url.to_string())),
        _ => Ok(None),
    }
}

fn version_context(url: &str) -> bool {
    let Some(version) = url
        .strip_prefix(ROCRATE_FAMILY_PREFIX)
        .and_then(|remainder| remainder.strip_suffix("/context"))
    else {
        return false;
    };
    !version.contains('/') && is_version_segment(version)
}

fn version_spec(url: &str) -> bool {
    let Some(version) = url.strip_prefix(ROCRATE_FAMILY_PREFIX) else {
        return false;
    };
    !version.contains('/') && is_version_segment(version)
}

fn is_version_segment(version: &str) -> bool {
    let mut parts = version.split('.');
    let Some(major) = parts.next() else {
        return false;
    };
    let Some(minor) = parts.next() else {
        return false;
    };
    [major, minor].into_iter().chain(parts).all(|part| {
        let mut bytes = part.bytes();
        bytes.next().is_some_and(|byte| byte.is_ascii_digit())
            && bytes.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'+'))
    })
}

/// The version named by the stored triples of the descriptor and the root and by the context.
fn stored_version(
    subjects: [&[SubjectPair]; 2],
    raw_context: Option<&str>,
) -> Result<RoCrateVersion, RoCrateError> {
    let conforms_to = EncodedTerm::from_named_node(&crate_conforms_to());
    let mut versions = Vec::new();
    for (predicate, object) in subjects.into_iter().flatten() {
        ensure_non_star(predicate)?;
        ensure_non_star(object)?;
        if *predicate == conforms_to
            && let Some(iri) = object.to_named_node()
            && let Some(version) = spec_version(iri.as_str())?
        {
            versions.push(version);
        }
    }
    if let Some(raw_context) = raw_context {
        let context: serde_json::Value = serde_json::from_str(raw_context)?;
        versions.extend(detect_context_version(&context)?);
    }
    resolve_version_evidence(versions)
}

fn resolve_version_evidence(
    versions: impl IntoIterator<Item = RoCrateVersion>,
) -> Result<RoCrateVersion, RoCrateError> {
    let mut versions = versions.into_iter();
    let Some(first) = versions.next() else {
        return Err(RoCrateError::MissingVersion);
    };
    for second in versions {
        if second != first {
            return Err(RoCrateError::VersionMismatch { first, second });
        }
    }
    Ok(first)
}

fn detect_document_version(
    value: &serde_json::Value,
) -> Result<Option<RoCrateVersion>, RoCrateError> {
    value
        .as_object()
        .and_then(|object| object.get("@context"))
        .map(detect_context_version)
        .transpose()
        .map(Option::flatten)
}

fn detect_context_version(
    context: &serde_json::Value,
) -> Result<Option<RoCrateVersion>, RoCrateError> {
    fn collect(
        context: &serde_json::Value,
        versions: &mut Vec<RoCrateVersion>,
    ) -> Result<(), RoCrateError> {
        match context {
            serde_json::Value::String(url) => {
                if let Some(version) = context_version(url)? {
                    versions.push(version);
                }
            }
            serde_json::Value::Array(entries) => {
                for entry in entries {
                    collect(entry, versions)?;
                }
            }
            serde_json::Value::Object(entries) => {
                if let Some(import) = entries.get("@import") {
                    collect(import, versions)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    let mut versions = Vec::new();
    collect(context, &mut versions)?;
    if versions.is_empty() {
        Ok(None)
    } else {
        resolve_version_evidence(versions).map(Some)
    }
}

fn validate_crate_version(
    graph_id: &GraphId,
    triples: &BTreeSet<TripleKey>,
    context_version: Option<RoCrateVersion>,
) -> Result<RoCrateVersion, RoCrateError> {
    let metadata = EncodedTerm::from_named_node(&vocab::metadata_descriptor());
    let root = root_term(graph_id);
    let conforms_to = EncodedTerm::from_named_node(&crate_conforms_to());
    let mut versions = context_version.into_iter().collect::<Vec<_>>();

    for (subject, predicate, object) in triples {
        if (subject != &metadata && subject != &root) || predicate != &conforms_to {
            continue;
        }
        if let Some(version) = object.to_named_node()
            && let Some(version) = spec_version(version.as_str())?
        {
            versions.push(version);
        }
    }

    resolve_version_evidence(versions)
}

fn validate_import_triples(
    graph_id: &GraphId,
    triples: &BTreeSet<TripleKey>,
    pointers: Option<&SubmittedPointers>,
) -> Result<(), RoCrateError> {
    let violations = complete_import_violations(graph_id, triples, pointers);
    if violations.is_empty() {
        Ok(())
    } else {
        Err(RoCrateError::Update(
            crate::replication::UpdateError::ValidationFailed(violations),
        ))
    }
}

fn complete_import_violations(
    graph_id: &GraphId,
    triples: &BTreeSet<TripleKey>,
    pointers: Option<&SubmittedPointers>,
) -> Vec<crate::core::CrateViolation> {
    let root = root_term(graph_id);
    let metadata = EncodedTerm::from_named_node(&vocab::metadata_descriptor());
    let rdf_type = EncodedTerm::from_named_node(&vocab::rdf_type());
    let dataset = EncodedTerm::from_named_node(&vocab::schema_dataset());
    let creative_work = EncodedTerm::from_named_node(&vocab::schema_creative_work());
    let about = EncodedTerm::from_named_node(&vocab::schema_about());
    let has_part = EncodedTerm::from_named_node(&vocab::schema_has_part());
    let media_object = EncodedTerm::from_named_node(&vocab::schema_media_object());
    let root_name = EncodedTerm::from_named_node(&vocab::schema_name());
    let root_description = EncodedTerm::from_named_node(&vocab::schema_description());
    let root_date_published = EncodedTerm::from_named_node(&vocab::schema_date_published());

    // Borrowed term sets preserve the owned terms' ordering without cloning.
    let mut subjects: BTreeSet<&EncodedTerm> = BTreeSet::new();
    let mut typed_subjects: HashSet<&EncodedTerm> = HashSet::new();
    let mut adjacency: HashMap<&EncodedTerm, Vec<&EncodedTerm>> = HashMap::new();
    let mut data_entities: BTreeSet<&EncodedTerm> = BTreeSet::new();
    let mut has_root_dataset = false;
    let mut has_metadata_type = false;
    let mut root_name_count = 0usize;
    let mut root_description_count = 0usize;
    let mut published_values = Vec::new();

    for (subject, predicate, object) in triples {
        subjects.insert(subject);

        if subject == &root && predicate == &root_name {
            root_name_count += 1;
        }
        if subject == &root && predicate == &root_description {
            root_description_count += 1;
        }
        if subject == &root && predicate == &root_date_published {
            published_values.push(object);
        }
        if predicate == &rdf_type {
            typed_subjects.insert(subject);
            if subject == &root && object == &dataset {
                has_root_dataset = true;
            }
            if subject == &metadata && object == &creative_work {
                has_metadata_type = true;
            }
            if subject != &root && (object == &dataset || object == &media_object) {
                data_entities.insert(subject);
            }
        }

        if predicate == &has_part {
            adjacency.entry(subject).or_default().push(object);
            if subject != &root {
                data_entities.insert(subject);
            }
            if object != &root {
                data_entities.insert(object);
            }
        }
    }

    let mut violations = Vec::new();
    let metadata_about_root = triples.contains(&(metadata.clone(), about.clone(), root.clone()));

    if !has_root_dataset {
        violations.push(crate::core::CrateViolation::missing_root(
            pointers.map_or("/@graph", |pointers| pointers.graph.as_str()),
        ));
    }
    if !(has_metadata_type && metadata_about_root) {
        violations.push(crate::core::CrateViolation::missing_descriptor(
            pointers.map_or("/@graph", |pointers| pointers.graph.as_str()),
        ));
    }
    if root_name_count < 1 {
        violations.push(crate::core::CrateViolation::missing_property(
            root_id(graph_id),
            "schema:name",
            violation_pointer(pointers, &root, &root_name),
        ));
    }
    if root_description_count < 1 {
        violations.push(crate::core::CrateViolation::missing_property(
            root_id(graph_id),
            "schema:description",
            violation_pointer(pointers, &root, &root_description),
        ));
    }
    if published_values.is_empty() {
        violations.push(crate::core::CrateViolation::missing_property(
            root_id(graph_id),
            "schema:datePublished",
            violation_pointer(pointers, &root, &root_date_published),
        ));
    }
    if published_values.len() != 1 {
        violations.push(crate::core::CrateViolation::invalid_date(
            published_values.len(),
            violation_pointer(pointers, &root, &root_date_published),
        ));
    } else if !valid_date_published(published_values[0]) {
        violations.push(crate::core::CrateViolation::invalid_date_lexical(
            violation_pointer(pointers, &root, &root_date_published),
        ));
    }

    if let Some(subject) = subjects
        .iter()
        .find(|subject| !typed_subjects.contains(*subject))
    {
        violations.push(crate::core::CrateViolation::missing_type(
            subject.0.clone(),
            violation_pointer(pointers, subject, &rdf_type),
        ));
    }

    let mut reachable: HashSet<&EncodedTerm> = HashSet::from([&root]);
    let mut queue: VecDeque<&EncodedTerm> = VecDeque::from([&root]);
    while let Some(current) = queue.pop_front() {
        if let Some(children) = adjacency.get(current) {
            for child in children {
                if reachable.insert(child) {
                    queue.push_back(child);
                }
            }
        }
    }

    if let Some(orphan) = data_entities
        .into_iter()
        .find(|entity| !reachable.contains(entity))
    {
        let pointer = violation_pointer(pointers, orphan, &has_part);
        violations.push(crate::core::CrateViolation::orphaned(
            orphan.0.clone(),
            pointer,
        ));
    }

    violations
}

fn valid_date_published(term: &EncodedTerm) -> bool {
    let Some(Term::Literal(literal)) = term.to_term() else {
        return false;
    };
    if literal.language().is_some() || literal.value().trim() != literal.value() {
        return false;
    }
    match literal.datatype().as_str() {
        XSD_DATE_IRI => valid_xsd_date(literal.value()),
        XSD_DATETIME_IRI => valid_datetime(literal.value()),
        XSD_STRING_IRI => {
            if literal.value().contains('T') {
                valid_datetime(literal.value())
            } else {
                valid_xsd_date(literal.value())
            }
        }
        _ => false,
    }
}

fn valid_xsd_date(value: &str) -> bool {
    let Some(date) = value.get(..10) else {
        return false;
    };
    if chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d").is_err() {
        return false;
    }
    valid_timezone_suffix(&value[10..])
}

fn valid_datetime(value: &str) -> bool {
    if value.ends_with('Z') {
        return chrono::DateTime::parse_from_rfc3339(value).is_ok();
    }
    if let Some(timezone) = value.get(value.len().saturating_sub(6)..)
        && matches!(timezone.as_bytes().first(), Some(b'+' | b'-'))
    {
        return valid_timezone_suffix(timezone)
            && chrono::DateTime::parse_from_rfc3339(value).is_ok();
    }
    chrono::NaiveDateTime::parse_from_str(value, "%Y-%m-%dT%H:%M:%S%.f").is_ok()
}

fn valid_timezone_suffix(value: &str) -> bool {
    if value.is_empty() || value == "Z" {
        return true;
    }
    let bytes = value.as_bytes();
    if bytes.len() != 6 || !matches!(bytes[0], b'+' | b'-') || bytes[3] != b':' {
        return false;
    }
    let Some(hours) = parse_two_digits(&bytes[1..3]) else {
        return false;
    };
    let Some(minutes) = parse_two_digits(&bytes[4..6]) else {
        return false;
    };
    minutes < 60 && (hours < 14 || (hours == 14 && minutes == 0))
}

fn parse_two_digits(bytes: &[u8]) -> Option<u8> {
    if bytes.len() != 2 || !bytes.iter().all(u8::is_ascii_digit) {
        return None;
    }
    Some((bytes[0] - b'0') * 10 + (bytes[1] - b'0'))
}

fn validate_jsonld_import(value: &serde_json::Value) -> Result<(), RoCrateError> {
    let object = value.as_object().ok_or_else(|| {
        RoCrateError::UnsupportedJsonLd("top-level JSON-LD document must be an object".to_string())
    })?;

    let context = object
        .get("@context")
        .filter(|context| !context.is_null())
        .ok_or_else(|| {
            RoCrateError::UnsupportedJsonLd(
                "RO-Crate import requires a non-null top-level `@context`".to_string(),
            )
        })?;
    let mut terms = HashMap::new();
    collect_context_terms(context, &mut terms, false);
    let graph = object
        .iter()
        .find_map(|(key, value)| {
            (key == "@graph" || key == "graph" || terms.get(key).is_some_and(|iri| iri == "@graph"))
                .then_some(value)
        })
        .ok_or_else(|| {
            RoCrateError::UnsupportedJsonLd(
                "RO-Crate import requires a top-level `@graph` array".to_string(),
            )
        })?;

    let entries = graph.as_array().ok_or_else(|| {
        RoCrateError::UnsupportedJsonLd("`@graph` must be a JSON array".to_string())
    })?;

    for (index, entry) in entries.iter().enumerate() {
        let entity = entry.as_object().ok_or_else(|| {
            RoCrateError::UnsupportedJsonLd(format!("@graph entry {index} must be an object"))
        })?;
        if submitted_id(entity, &terms).is_none() {
            return Err(RoCrateError::UnsupportedJsonLd(format!(
                "@graph entry {index} must define string `@id`"
            )));
        }
    }

    Ok(())
}

fn enforce_import_limit(
    limit: &'static str,
    actual: usize,
    maximum: usize,
) -> Result<(), RoCrateError> {
    if actual > maximum {
        Err(RoCrateError::ImportLimitExceeded {
            limit,
            actual,
            maximum,
        })
    } else {
        Ok(())
    }
}

fn context_entry_count(value: &serde_json::Value) -> usize {
    match value {
        serde_json::Value::Array(values) => values
            .iter()
            .map(context_entry_count)
            .fold(0usize, usize::saturating_add),
        serde_json::Value::Object(entries) => entries
            .values()
            .map(context_entry_count)
            .fold(entries.len(), usize::saturating_add),
        serde_json::Value::String(_) => 1,
        _ => 0,
    }
}

fn validate_import_limits(
    value: &serde_json::Value,
    limits: &RoCrateImportLimits,
) -> Result<(), RoCrateError> {
    let object = value.as_object().ok_or_else(|| {
        RoCrateError::UnsupportedJsonLd("top-level JSON-LD document must be an object".to_owned())
    })?;
    let mut terms = HashMap::new();
    if let Some(context) = object.get("@context") {
        enforce_import_limit(
            "max_context_entries",
            context_entry_count(context),
            limits.max_context_entries,
        )?;
        collect_context_terms(context, &mut terms, false);
    }
    if let Some(entities) = object
        .iter()
        .find_map(|(key, value)| {
            (key == "@graph" || key == "graph" || terms.get(key).is_some_and(|iri| iri == "@graph"))
                .then_some(value)
        })
        .and_then(serde_json::Value::as_array)
    {
        enforce_import_limit("max_entities", entities.len(), limits.max_entities)?;
    }
    Ok(())
}

fn canonicalize_value(value: &serde_json::Value) -> Result<CanonicalJsonLd, RoCrateError> {
    let mut lines = BTreeSet::new();
    for quad in jsonld_quads(value)?.iter() {
        EncodedTerm::from_term(&quad.object)?;
        lines.insert(format!("{quad} ."));
    }
    let nquads = if lines.is_empty() {
        String::new()
    } else {
        format!("{}\n", lines.into_iter().collect::<Vec<_>>().join("\n"))
    };
    Ok(CanonicalJsonLd {
        digest: *blake3::hash(nquads.as_bytes()).as_bytes(),
        nquads,
    })
}

fn jsonld_quads(value: &serde_json::Value) -> Result<Arc<[Quad]>, RoCrateError> {
    jsonld_quads_bounded(value, None)
}

fn jsonld_quads_limited(
    value: &serde_json::Value,
    limits: &RoCrateImportLimits,
) -> Result<Arc<[Quad]>, RoCrateError> {
    jsonld_quads_bounded(value, Some(limits))
}

/// Reads a document, or takes the quads of the same one that was read lately.
fn jsonld_quads_bounded(
    value: &serde_json::Value,
    limits: Option<&RoCrateImportLimits>,
) -> Result<Arc<[Quad]>, RoCrateError> {
    // The key is the value, because a crate that was written again has another text.
    let text = serde_json::to_vec(value)?;
    let key = *blake3::hash(&text).as_bytes();
    drop(text);
    let read = || READ_QUADS.lock().unwrap_or_else(PoisonError::into_inner);
    let known = read().get_cloned(&key);
    if let Some(quads) = known {
        // Whoever read it before may have had other limits or none.
        if let Some(limits) = limits {
            let mut usage = ImportUsage::default();
            quads.iter().try_for_each(|quad| usage.add(quad, limits))?;
        }
        return Ok(quads);
    }
    let quads: Arc<[Quad]> = parse_document(value, limits)?.into();
    let bytes: Option<usize> = quads.iter().map(kept_bytes).sum();
    if let Some(bytes) = bytes.filter(|bytes| *bytes <= READ_QUADS_BYTES / 8) {
        read().insert(key, Arc::clone(&quads), bytes);
    }
    Ok(quads)
}

fn parse_document(
    value: &serde_json::Value,
    limits: Option<&RoCrateImportLimits>,
) -> Result<Vec<Quad>, RoCrateError> {
    // rocraters requires a root scalar license and string-only context maps, so
    // caller JSON-LD uses oxjsonld; typed internal crates still use rocraters.
    let mut prepared = value.clone();
    if let Some(object) = prepared.as_object_mut()
        && object
            .get("@context")
            .is_none_or(serde_json::Value::is_null)
    {
        object.insert(
            "@context".to_string(),
            serde_json::Value::String(ROCRATE_CONTEXT_URL.to_string()),
        );
    }
    let mut terms = HashMap::new();
    if let Some(context) = prepared.get("@context") {
        collect_context_terms(context, &mut terms, false);
    }
    label_blank_nodes(&mut prepared, "", true, &terms);
    inline_used_context(&mut prepared);
    parse_jsonld(&serde_json::to_vec(&prepared)?, limits)
}

fn parse_jsonld(
    jsonld: &[u8],
    limits: Option<&RoCrateImportLimits>,
) -> Result<Vec<Quad>, RoCrateError> {
    let parser = JsonLdParser::new()
        .with_base_iri(JSONLD_BASE_IRI)
        .map_err(|error| RoCrateError::JsonLd(error.to_string()))?
        .for_slice(jsonld)
        .with_load_document_callback(|url, _| load_context(url));

    let mut quads = Vec::new();
    let mut usage = ImportUsage::default();
    for quad in parser {
        let quad = quad.map_err(|error| RoCrateError::JsonLd(error.to_string()))?;
        if let Some(limits) = limits {
            usage.add(&quad, limits)?;
        }
        quads.push(quad);
    }
    Ok(quads)
}

/// Bytes of the quads kept for documents that are read again soon.
const READ_QUADS_BYTES: usize = 32 * 1_048_576;

/// The quads of documents read lately, by the hash of their value. Storing one crate reads it
/// several times: to check its rules, to validate it, for its digest and for its changes.
static READ_QUADS: LazyLock<Mutex<QuadsByHash>> =
    LazyLock::new(|| Mutex::new(BoundedCache::new(usize::MAX, READ_QUADS_BYTES)));

type QuadsByHash = BoundedCache<[u8; 32], Arc<[Quad]>>;

/// What a kept quad holds. `None` stands for a blank node that the parser named at random, which
/// two readings of a document must not share.
fn kept_bytes(quad: &Quad) -> Option<usize> {
    let blank = |node: &BlankNode| {
        let random = node.as_ref().unique_id().is_some();
        (!random).then(|| node.as_str().len())
    };
    let subject = match &quad.subject {
        SubjectNode::NamedNode(node) => node.as_str().len(),
        SubjectNode::BlankNode(node) => blank(node)?,
    };
    let object = match &quad.object {
        Term::NamedNode(node) => node.as_str().len(),
        Term::BlankNode(node) => blank(node)?,
        Term::Literal(literal) => literal.value().len() + literal.datatype().as_str().len(),
        Term::Triple(_) => return None,
    };
    let graph = match &quad.graph_name {
        GraphName::NamedNode(node) => node.as_str().len(),
        GraphName::BlankNode(node) => blank(node)?,
        GraphName::DefaultGraph => 0,
    };
    let texts = subject + quad.predicate.as_str().len() + object + graph;
    Some(std::mem::size_of::<Quad>() + texts)
}

/// How much of the import limits the quads of a document use up.
#[derive(Default)]
struct ImportUsage {
    triples: usize,
    blank_nodes: HashSet<String>,
    literal_bytes: usize,
}

impl ImportUsage {
    fn add(&mut self, quad: &Quad, limits: &RoCrateImportLimits) -> Result<(), RoCrateError> {
        self.triples += 1;
        enforce_import_limit(
            "max_expanded_triples",
            self.triples,
            limits.max_expanded_triples,
        )?;
        collect_import_usage(quad, &mut self.blank_nodes, &mut self.literal_bytes);
        enforce_import_limit(
            "max_blank_nodes",
            self.blank_nodes.len(),
            limits.max_blank_nodes,
        )?;
        enforce_import_limit(
            "max_literal_bytes",
            self.literal_bytes,
            limits.max_literal_bytes,
        )
    }
}

/// Term maps of the embedded contexts, parsed once per process.
static CONTEXT_TERMS: LazyLock<HashMap<&'static str, serde_json::Map<String, serde_json::Value>>> =
    LazyLock::new(|| {
        [
            (ROCRATE_CONTEXT_11, RoCrateVersion::V1_1.context_bytes()),
            (ROCRATE_CONTEXT_12, RoCrateVersion::V1_2.context_bytes()),
            (ROCRATE_CONTEXT_13, RoCrateVersion::V1_3.context_bytes()),
            (WORKFLOW_CONTEXT_URL, WORKFLOW_RUN_CONTEXT),
        ]
        .into_iter()
        .filter_map(|(url, bytes)| {
            let mut document = serde_json::from_slice::<serde_json::Value>(bytes).ok()?;
            match document.get_mut("@context")?.take() {
                serde_json::Value::Object(terms) => Some((url, terms)),
                _ => None,
            }
        })
        .collect()
    });

/// The terms of the embedded contexts that change how all others are read.
static CONTEXT_KEYWORDS: LazyLock<HashMap<&'static str, Vec<String>>> = LazyLock::new(|| {
    let contexts = CONTEXT_TERMS.iter().map(|(url, terms)| {
        let keywords = terms.keys().filter(|term| term.starts_with('@'));
        (*url, keywords.cloned().collect())
    });
    contexts.collect()
});

/// Replaces top-level embedded contexts with the definitions this document can use.
/// Unused definitions cannot change expansion, and each full context has thousands.
pub(crate) fn inline_used_context(document: &mut serde_json::Value) {
    let Some(object) = document.as_object_mut() else {
        return;
    };
    let mut used = HashSet::new();
    for (key, value) in object.iter() {
        if key == "@context" {
            collect_context_used(value, &mut used);
        } else {
            used_term(key, &mut used);
            collect_used(value, &mut used);
        }
    }
    let Some(context) = object.get_mut("@context") else {
        return;
    };
    match context {
        serde_json::Value::String(url) => {
            if let Some(terms) = used_context(url, &used) {
                *context = terms;
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                if let serde_json::Value::String(url) = item
                    && let Some(terms) = used_context(url, &used)
                {
                    *item = terms;
                }
            }
        }
        _ => {}
    }
}

fn used_context(url: &str, used: &HashSet<String>) -> Option<serde_json::Value> {
    let terms = CONTEXT_TERMS.get(url)?;
    let mut kept = serde_json::Map::new();
    // A document uses few of the many terms, so its own names are looked up.
    let mut pending = CONTEXT_KEYWORDS.get(url).cloned().unwrap_or_default();
    pending.extend(
        used.iter()
            .filter(|term| terms.contains_key(*term))
            .cloned(),
    );
    // A kept definition may name its IRI through another term used as a prefix.
    while let Some(term) = pending.pop() {
        if kept.contains_key(&term) {
            continue;
        }
        let Some(definition) = terms.get(&term) else {
            continue;
        };
        if let Some((prefix, _)) = definition.as_str().and_then(|iri| iri.split_once(':')) {
            pending.push(prefix.to_string());
        }
        kept.insert(term, definition.clone());
    }
    Some(serde_json::Value::Object(kept))
}

fn used_term(value: &str, used: &mut HashSet<String>) {
    if let Some((prefix, _)) = value.split_once(':') {
        used.insert(prefix.to_string());
    }
    used.insert(value.to_string());
}

fn collect_used(value: &serde_json::Value, used: &mut HashSet<String>) {
    match value {
        serde_json::Value::String(text) => used_term(text, used),
        serde_json::Value::Array(items) => items.iter().for_each(|item| collect_used(item, used)),
        serde_json::Value::Object(object) => {
            for (key, value) in object {
                used_term(key, used);
                collect_used(value, used);
            }
        }
        _ => {}
    }
}

/// Inline context objects may define terms through the embedded context's terms.
fn collect_context_used(context: &serde_json::Value, used: &mut HashSet<String>) {
    match context {
        serde_json::Value::Array(items) => items
            .iter()
            .filter(|item| item.is_object())
            .for_each(|item| collect_used(item, used)),
        serde_json::Value::Object(_) => collect_used(context, used),
        _ => {}
    }
}

fn collect_import_usage(quad: &Quad, blank_nodes: &mut HashSet<String>, literal_bytes: &mut usize) {
    if let SubjectNode::BlankNode(node) = &quad.subject {
        blank_nodes.insert(node.as_str().to_owned());
    }
    match &quad.object {
        Term::BlankNode(node) => {
            blank_nodes.insert(node.as_str().to_owned());
        }
        Term::Literal(literal) => {
            *literal_bytes = literal_bytes.saturating_add(literal.value().len());
        }
        _ => {}
    }
    if let oxrdf::GraphName::BlankNode(node) = &quad.graph_name {
        blank_nodes.insert(node.as_str().to_owned());
    }
}

pub(crate) fn load_context(
    url: &str,
) -> Result<RemoteDocument, Box<dyn std::error::Error + Send + Sync>> {
    let document = match url {
        WORKFLOW_CONTEXT_URL => WORKFLOW_RUN_CONTEXT,
        _ => match context_version(url) {
            Ok(Some(version)) => version.context_bytes(),
            Ok(None) => {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("unresolved offline JSON-LD context `{url}`"),
                )
                .into());
            }
            Err(error) => return Err(Box::new(error)),
        },
    };
    Ok(RemoteDocument {
        document: document.to_vec(),
        document_url: url.to_string(),
    })
}

pub(crate) fn label_blank_nodes(
    value: &mut serde_json::Value,
    pointer: &str,
    document: bool,
    terms: &HashMap<String, String>,
) {
    match value {
        serde_json::Value::Array(values) => {
            for (index, value) in values.iter_mut().enumerate() {
                label_blank_nodes(value, &format!("{pointer}/{index}"), false, terms);
            }
        }
        serde_json::Value::Object(object) => {
            if !document
                && submitted_id(object, terms).is_none()
                && !object.contains_key("@value")
                && !object.contains_key("value")
                && !object.contains_key("@list")
                && !object.contains_key("@set")
                && object.keys().any(|key| {
                    key == "@type"
                        || key == "type"
                        || terms.get(key).is_some_and(|iri| iri == "@type")
                })
            {
                let suffix = blake3::hash(pointer.as_bytes()).to_hex();
                object.insert(
                    "@id".to_string(),
                    serde_json::Value::String(format!("_:b{}", &suffix[..32])),
                );
            }

            for (key, value) in object {
                if key == "@context" {
                    continue;
                }
                label_blank_nodes(
                    value,
                    &format!("{pointer}/{}", escape_pointer(key)),
                    false,
                    terms,
                );
            }
        }
        _ => {}
    }
}

fn escape_pointer(value: &str) -> String {
    value.replace('~', "~0").replace('/', "~1")
}

fn jsonld_triples_limited(
    graph_id: &GraphId,
    value: &serde_json::Value,
    limits: &RoCrateImportLimits,
) -> Result<BTreeSet<TripleKey>, RoCrateError> {
    triples_from_quads(graph_id, &jsonld_quads_limited(value, limits)?)
}

fn triples_from_quads(
    graph_id: &GraphId,
    quads: &[Quad],
) -> Result<BTreeSet<TripleKey>, RoCrateError> {
    let metadata = format!("{JSONLD_BASE_IRI}{METADATA_ID}");
    let about = vocab::schema_about();
    let import_root = quads.iter().find_map(|quad| {
        let SubjectNode::NamedNode(subject) = &quad.subject else {
            return None;
        };
        if subject.as_str() != metadata || quad.predicate != about {
            return None;
        }
        let Term::NamedNode(root) = &quad.object else {
            return None;
        };
        Some(root.as_str().to_string())
    });

    quads
        .iter()
        .map(|quad| {
            Ok((
                remap_subject(&quad.subject, import_root.as_deref(), graph_id),
                EncodedTerm::from_named_node(&quad.predicate),
                remap_object(&quad.object, import_root.as_deref(), graph_id)?,
            ))
        })
        .collect()
}

fn remap_subject(
    subject: &SubjectNode,
    import_root: Option<&str>,
    graph_id: &GraphId,
) -> EncodedTerm {
    match subject {
        SubjectNode::NamedNode(node) => remap_node(node, import_root, graph_id),
        SubjectNode::BlankNode(node) => EncodedTerm(format!("_:{}", node.as_str())),
    }
}

fn remap_object(
    object: &Term,
    import_root: Option<&str>,
    graph_id: &GraphId,
) -> Result<EncodedTerm, RoCrateError> {
    Ok(match object {
        Term::NamedNode(node) => remap_node(node, import_root, graph_id),
        object => EncodedTerm::from_term(object)?,
    })
}

fn remap_node(node: &NamedNode, import_root: Option<&str>, graph_id: &GraphId) -> EncodedTerm {
    let iri = node.as_str();
    let mapped = if import_root == Some(iri) {
        graph_id.as_str().to_string()
    } else if let Some(relative) = iri.strip_prefix(JSONLD_BASE_IRI) {
        if relative == METADATA_ID {
            METADATA_ID.to_string()
        } else if relative.starts_with('#') {
            relative.to_string()
        } else {
            format!("./{relative}")
        }
    } else {
        iri.to_string()
    };
    EncodedTerm::from_named_node(&NamedNode::new_unchecked(mapped))
}

/// Adds inserts of a root data entity's type, name and root link even when they are stored, so
/// they carry the writer's fresh dot and a concurrent removal does not strip them (add wins).
fn reassert_entity(
    cx: &CrateCtx,
    entity: &EntitySpec<'_>,
    changes: &mut Vec<MaterializedQuadChange>,
) -> Result<(), RoCrateError> {
    let subject = encoded_subject(entity.entity_id);
    let link = MaterializedQuadChange::Insert {
        graph: cx.graph.clone(),
        subject: encoded_subject(cx.root_id()),
        predicate: EncodedTerm::from_named_node(&vocab::schema_has_part()),
        object: subject.clone(),
    };
    let own = entity_subject_triples(entity)?.into_iter().take(2);
    let own = own.map(|(predicate, object)| MaterializedQuadChange::Insert {
        graph: cx.graph.clone(),
        subject: subject.clone(),
        predicate,
        object,
    });
    for insert in own.chain([link]) {
        if !changes.contains(&insert) {
            changes.push(insert);
        }
    }
    Ok(())
}

/// Whether a stored type names RO-Crate's `File`, which the 1.1 and 1.2 contexts map to
/// `schema:MediaObject`.
fn file_class(term: &EncodedTerm) -> bool {
    ["http://schema.org/", "https://schema.org/"]
        .iter()
        .any(|base| {
            ["File", "MediaObject"].iter().any(|name| {
                *term
                    == EncodedTerm::from_named_node(&NamedNode::new_unchecked(format!(
                        "{base}{name}"
                    )))
            })
        })
}

fn entity_subject_triples(
    spec: &EntitySpec<'_>,
) -> Result<Vec<(EncodedTerm, EncodedTerm)>, RoCrateError> {
    let mut triples = vec![
        (
            EncodedTerm::from_named_node(&vocab::rdf_type()),
            encoded_class_term(spec.entity_type)?,
        ),
        (
            EncodedTerm::from_named_node(&vocab::schema_name()),
            encoded_literal(spec.name),
        ),
    ];

    for (predicate, object) in spec.additional_triples {
        triples.push((
            EncodedTerm::from_named_node(predicate),
            EncodedTerm::from_term(object)?,
        ));
    }

    Ok(triples)
}

fn property_named_node(property: &str) -> Result<NamedNode, RoCrateError> {
    match property {
        "@type" | "type" => Ok(vocab::rdf_type()),
        "name" => Ok(vocab::schema_name()),
        "description" => Ok(vocab::schema_description()),
        "keywords" => Ok(vocab::schema_keywords()),
        "datePublished" => Ok(vocab::schema_date_published()),
        "license" => Ok(vocab::schema_license()),
        "about" => Ok(vocab::schema_about()),
        "conformsTo" => Ok(crate_conforms_to()),
        other if other.contains("://") => Ok(NamedNode::new_unchecked(other)),
        other if other.contains(':') => expand_compact_iri(other),
        other => Ok(NamedNode::new_unchecked(format!(
            "http://schema.org/{}",
            normalize_term(other)
        ))),
    }
}

fn property_value_encoded(property: &str, value: &str) -> Result<EncodedTerm, RoCrateError> {
    match property {
        "@type" | "type" => encoded_class_term(value),
        "license" | "about" | "conformsTo" => {
            if looks_like_identifier(value) {
                encoded_reference_term(value)
            } else {
                Ok(encoded_literal(value))
            }
        }
        _ => Ok(encoded_literal(value)),
    }
}

fn encoded_class_term(value: &str) -> Result<EncodedTerm, RoCrateError> {
    let iri = if value.starts_with("http://") || value.starts_with("https://") {
        value.to_string()
    } else if value.contains(':') {
        expand_compact_iri(value)?.as_str().to_string()
    } else {
        format!("http://schema.org/{}", normalize_term(value))
    };
    Ok(EncodedTerm::from_named_node(&NamedNode::new_unchecked(
        &iri,
    )))
}

/// Encode an internal IRI; caller-supplied entity ids must use [`encoded_subject`].
fn encoded_identifier(value: &str) -> EncodedTerm {
    EncodedTerm::from_named_node(&NamedNode::new_unchecked(value))
}

/// Encode a caller entity id while preserving addressable blank nodes such as `_:b0`.
fn encoded_subject(value: &str) -> EncodedTerm {
    EncodedTerm::from_subject_id(value)
}

fn encoded_literal(value: &str) -> EncodedTerm {
    EncodedTerm::from_plain_term(&Term::Literal(oxrdf::Literal::new_simple_literal(value)))
}

fn encoded_reference_term(value: &str) -> Result<EncodedTerm, RoCrateError> {
    let is_identifier = value.starts_with("./")
        || value.starts_with("../")
        || value.starts_with('#')
        || value.starts_with("_:")
        || NamedNode::new(value).is_ok();

    if is_identifier {
        Ok(encoded_subject(value))
    } else if value.contains(':') {
        Ok(EncodedTerm::from_named_node(&expand_compact_iri(value)?))
    } else {
        Err(RoCrateError::UnsupportedTerm(value.to_string()))
    }
}

fn encoded_license_value(license: &str) -> Result<EncodedTerm, RoCrateError> {
    if looks_like_identifier(license) {
        encoded_reference_term(license)
    } else {
        Ok(encoded_literal(license))
    }
}

fn expand_compact_iri(value: &str) -> Result<NamedNode, RoCrateError> {
    if let Some(local) = value.strip_prefix("schema:") {
        Ok(NamedNode::new_unchecked(format!(
            "http://schema.org/{local}"
        )))
    } else if let Some(local) = value.strip_prefix("rdf:") {
        Ok(NamedNode::new_unchecked(format!(
            "http://www.w3.org/1999/02/22-rdf-syntax-ns#{local}"
        )))
    } else if let Some(local) = value.strip_prefix("rdfs:") {
        Ok(NamedNode::new_unchecked(format!(
            "http://www.w3.org/2000/01/rdf-schema#{local}"
        )))
    } else {
        Err(RoCrateError::UnsupportedTerm(value.to_string()))
    }
}

fn export_metadata_descriptor(
    view: MetadataExportView<'_>,
) -> Result<MetadataDescriptor, RoCrateError> {
    let mut type_terms = Vec::new();
    let mut conforms_to = None;
    let mut about = None;
    let mut dynamic = HashMap::new();

    for (predicate, object) in view.triples {
        ensure_non_star(predicate)?;
        ensure_non_star(object)?;
        let key = predicate_key(predicate, view.ctx);
        match key.as_str() {
            "type" | "@type" => {
                if let Some(node) = object.to_named_node() {
                    type_terms.push(view.ctx.compact_type(node.as_str(), false));
                }
            }
            "conformsTo" => conforms_to = Some(id_from_term(object)),
            "about" => about = Some(id_from_term(object)),
            _ => {
                let value = context_value(view.ctx, &key, object);
                insert_entity_value(&mut dynamic, key, value);
            }
        }
    }

    Ok(MetadataDescriptor {
        id: METADATA_ID.to_string(),
        type_: type_from_terms(type_terms, "CreativeWork"),
        conforms_to: conforms_to
            .unwrap_or_else(|| Id::Id(view.version.specification_url().to_string())),
        about: about.unwrap_or_else(|| Id::Id(root_id(view.graph_id).to_string())),
        dynamic_entity: (!dynamic.is_empty()).then_some(dynamic),
    })
}

fn export_root_entity(view: RootExportView<'_>) -> Result<RootDataEntity, RoCrateError> {
    let mut type_terms = Vec::new();
    let mut name = None;
    let mut description = None;
    let mut date_published = None;
    let mut license = None;
    let mut dynamic = HashMap::new();

    for (predicate, object) in view.triples {
        ensure_non_star(predicate)?;
        ensure_non_star(object)?;
        let key = predicate_key(predicate, view.ctx);
        match key.as_str() {
            "type" | "@type" => {
                if let Some(node) = object.to_named_node() {
                    type_terms.push(view.ctx.compact_type(node.as_str(), false));
                }
            }
            "name" => name = Some(literal_string(object)?),
            "description" => description = Some(literal_string(object)?),
            "datePublished" => date_published = Some(literal_string(object)?),
            "license" => license = Some(license_from_term(object)),
            "hasPart" => {}
            _ => {
                let value = context_value(view.ctx, &key, object);
                insert_entity_value(&mut dynamic, key, value);
            }
        }
    }

    let mut ids = view.has_part;
    if !ids.is_empty() {
        dynamic.insert(
            "hasPart".to_string(),
            if ids.len() == 1 {
                EntityValue::EntityId(Id::Id(ids.remove(0)))
            } else {
                EntityValue::EntityId(Id::IdArray(ids))
            },
        );
    }

    Ok(RootDataEntity {
        id: root_id(view.graph_id).to_string(),
        type_: type_from_terms(type_terms, "Dataset"),
        name: name.ok_or_else(|| RoCrateError::InvalidGraph("root entity missing name".into()))?,
        description: description
            .ok_or_else(|| RoCrateError::InvalidGraph("root entity missing description".into()))?,
        date_published: date_published.ok_or_else(|| {
            RoCrateError::InvalidGraph("root entity missing datePublished".into())
        })?,
        license: license
            .unwrap_or_else(|| License::Id(Id::Id(view.version.specification_url().to_string()))),
        dynamic_entity: (!dynamic.is_empty()).then_some(dynamic),
    })
}

/// `is_part` tells that the root links the entity, so its type can become that of a file.
fn export_graph_entity(
    subject_id: &str,
    triples: &[SubjectPair],
    ctx: &ContextTermMap,
    is_part: bool,
) -> Result<GraphVector, RoCrateError> {
    let mut type_terms = Vec::new();
    let mut dynamic = HashMap::new();

    for (predicate, object) in triples {
        ensure_non_star(predicate)?;
        ensure_non_star(object)?;
        let key = predicate_key(predicate, ctx);
        match key.as_str() {
            "type" | "@type" => {
                if let Some(node) = object.to_named_node() {
                    type_terms.push(ctx.compact_type(node.as_str(), is_part));
                }
            }
            _ => {
                let value = context_value(ctx, &key, object);
                insert_entity_value(&mut dynamic, key, value);
            }
        }
    }

    let data_type = type_from_terms(type_terms.clone(), "Thing");
    let dynamic_entity = (!dynamic.is_empty()).then_some(dynamic);
    if type_terms
        .iter()
        .any(|term| term == "Dataset" || term == "MediaObject" || term == "File")
    {
        Ok(GraphVector::DataEntity(DataEntity {
            id: subject_id.to_string(),
            type_: data_type,
            dynamic_entity,
        }))
    } else {
        Ok(GraphVector::ContextualEntity(ContextualEntity {
            id: subject_id.to_string(),
            type_: data_type,
            dynamic_entity,
        }))
    }
}

fn predicate_key(predicate: &EncodedTerm, ctx: &ContextTermMap) -> String {
    predicate
        .to_named_node()
        .map(|node| ctx.compact_predicate(node.as_str()))
        .unwrap_or_else(|| predicate.0.clone())
}

fn object_node_value(object: &EncodedTerm) -> Option<String> {
    object
        .to_named_node()
        .map(|node| normalize_compact_term(node.as_str()))
}

/// The bare id an entity reference denotes: an IRI unwrapped from its angle
/// brackets, a blank node kept as its `_:b0` label.
fn encoded_reference_value(object: &EncodedTerm) -> Option<String> {
    match object.to_term() {
        Some(Term::NamedNode(node)) => Some(node.as_str().to_string()),
        Some(Term::BlankNode(node)) => Some(format!("_:{}", node.as_str())),
        _ => None,
    }
}

fn ensure_non_star(term: &EncodedTerm) -> Result<(), RoCrateError> {
    if term.is_rdf_star() {
        Err(crate::UnsupportedRdfStarTerm {
            term: term.0.clone(),
        }
        .into())
    } else {
        Ok(())
    }
}

fn encode_export_cursor(
    graph: &GraphId,
    graph_version: [u8; 32],
    last_subject: &EncodedTerm,
) -> Result<String, RoCrateError> {
    let payload = postcard::to_allocvec(&ExportCursorPayload {
        format_version: EXPORT_CURSOR_VERSION,
        graph: graph.clone(),
        graph_version,
        last_subject: last_subject.0.clone(),
    })
    .map_err(|error| RoCrateError::InvalidExportCursor {
        reason: error.to_string(),
    })?;
    let mut bytes = payload.clone();
    bytes.extend_from_slice(blake3::hash(&payload).as_bytes());
    Ok(format!("{EXPORT_CURSOR_PREFIX}{}", encode_hex(&bytes)))
}

fn decode_export_cursor(
    cursor: &str,
    expected_graph: &GraphId,
    expected_version: [u8; 32],
) -> Result<ExportCursorPayload, RoCrateError> {
    let encoded = cursor.strip_prefix(EXPORT_CURSOR_PREFIX).ok_or_else(|| {
        RoCrateError::InvalidExportCursor {
            reason: "unknown cursor format".to_owned(),
        }
    })?;
    let bytes = decode_hex(encoded)?;
    if bytes.len() <= 32 {
        return Err(RoCrateError::InvalidExportCursor {
            reason: "cursor is truncated".to_owned(),
        });
    }
    let (payload, checksum) = bytes.split_at(bytes.len() - 32);
    if blake3::hash(payload).as_bytes() != checksum {
        return Err(RoCrateError::InvalidExportCursor {
            reason: "checksum mismatch".to_owned(),
        });
    }
    let payload: ExportCursorPayload =
        postcard::from_bytes(payload).map_err(|error| RoCrateError::InvalidExportCursor {
            reason: format!("malformed payload: {error}"),
        })?;
    if payload.format_version != EXPORT_CURSOR_VERSION {
        return Err(RoCrateError::InvalidExportCursor {
            reason: format!("unsupported format version {}", payload.format_version),
        });
    }
    if &payload.graph != expected_graph {
        return Err(RoCrateError::InvalidExportCursor {
            reason: "cursor belongs to another graph".to_owned(),
        });
    }
    if payload.graph_version != expected_version {
        return Err(RoCrateError::InvalidExportCursor {
            reason: "cursor graph version is stale".to_owned(),
        });
    }
    Ok(payload)
}

fn encode_hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(bytes.len().saturating_mul(2));
    for byte in bytes {
        encoded.push(DIGITS[usize::from(byte >> 4)] as char);
        encoded.push(DIGITS[usize::from(byte & 0x0f)] as char);
    }
    encoded
}

fn decode_hex(encoded: &str) -> Result<Vec<u8>, RoCrateError> {
    if !encoded.len().is_multiple_of(2) {
        return Err(RoCrateError::InvalidExportCursor {
            reason: "cursor has odd-length encoding".to_owned(),
        });
    }
    encoded
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| {
            let high = decode_hex_digit(pair[0])?;
            let low = decode_hex_digit(pair[1])?;
            Ok((high << 4) | low)
        })
        .collect()
}

fn decode_hex_digit(digit: u8) -> Result<u8, RoCrateError> {
    match digit {
        b'0'..=b'9' => Ok(digit - b'0'),
        b'a'..=b'f' => Ok(digit - b'a' + 10),
        b'A'..=b'F' => Ok(digit - b'A' + 10),
        _ => Err(RoCrateError::InvalidExportCursor {
            reason: "cursor contains non-hex data".to_owned(),
        }),
    }
}

fn normalize_compact_term(value: &str) -> String {
    if value == DCTERMS_CONFORMS_IRI {
        return "conformsTo".to_string();
    }
    value
        .strip_prefix("http://schema.org/")
        .or_else(|| value.strip_prefix("https://schema.org/"))
        .or_else(|| value.strip_prefix("http://www.w3.org/1999/02/22-rdf-syntax-ns#"))
        .or_else(|| value.strip_prefix("http://www.w3.org/2000/01/rdf-schema#"))
        .map(str::to_string)
        .unwrap_or_else(|| value.to_string())
}

fn type_from_terms(terms: Vec<String>, default: &str) -> DataType {
    let mut terms = if terms.is_empty() {
        vec![default.to_string()]
    } else {
        terms
    };
    terms.sort();
    terms.dedup();
    if terms.len() == 1 {
        DataType::Term(terms.remove(0))
    } else {
        DataType::TermArray(terms)
    }
}

fn describes_context_entity(triples: &[(EncodedTerm, EncodedTerm)]) -> bool {
    !triples.iter().any(|(predicate, object)| {
        *predicate == *RDF_TYPE
            && object_node_value(object)
                .is_some_and(|term| matches!(term.as_str(), "Dataset" | "MediaObject" | "File"))
    })
}

fn triples_have_type(triples: &[(EncodedTerm, EncodedTerm)], expected: &str) -> bool {
    triples.iter().any(|(predicate, object)| {
        *predicate == *RDF_TYPE && object_node_value(object).as_deref() == Some(expected)
    })
}

fn literal_string(term: &EncodedTerm) -> Result<String, RoCrateError> {
    match term.to_term() {
        Some(Term::Literal(literal)) => Ok(literal.value().to_string()),
        Some(other) => Err(RoCrateError::InvalidGraph(format!(
            "expected literal, found `{other}`"
        ))),
        None => Err(RoCrateError::InvalidGraph(format!(
            "failed to parse term `{}`",
            term.0
        ))),
    }
}

fn id_from_term(term: &EncodedTerm) -> Id {
    match term.to_term() {
        Some(Term::NamedNode(node)) => Id::Id(node.as_str().to_string()),
        Some(Term::BlankNode(node)) => Id::Id(format!("_:{}", node.as_str())),
        Some(Term::Literal(literal)) => Id::Id(literal.value().to_string()),
        _ => Id::Id(term.0.clone()),
    }
}

fn license_from_term(term: &EncodedTerm) -> License {
    match term.to_term() {
        Some(Term::NamedNode(node)) => License::Id(Id::Id(node.as_str().to_string())),
        Some(Term::BlankNode(node)) => License::Id(Id::Id(format!("_:{}", node.as_str()))),
        Some(Term::Literal(literal)) => License::Description(literal.value().to_string()),
        _ => License::Description(term.0.clone()),
    }
}

fn insert_entity_value(
    dynamic: &mut HashMap<String, EntityValue>,
    key: String,
    value: EntityValue,
) {
    match dynamic.remove(&key) {
        None => {
            dynamic.insert(key, value);
        }
        Some(EntityValue::EntityVec(mut values)) => {
            values.push(value);
            dynamic.insert(key, EntityValue::EntityVec(values));
        }
        Some(existing) => {
            dynamic.insert(key, EntityValue::EntityVec(vec![existing, value]));
        }
    }
}

fn value_from_term(term: &EncodedTerm) -> EntityValue {
    match term.to_term() {
        Some(Term::NamedNode(node)) => EntityValue::EntityId(Id::Id(node.as_str().to_string())),
        Some(Term::BlankNode(node)) => {
            EntityValue::EntityId(Id::Id(format!("_:{}", node.as_str())))
        }
        Some(Term::Literal(literal)) => literal_entity_value(term, &literal),
        _ => EntityValue::EntityString(term.0.clone()),
    }
}

fn context_value(ctx: &ContextTermMap, key: &str, term: &EncodedTerm) -> EntityValue {
    if ctx.identifier_terms.contains(key) {
        return match term.to_term() {
            Some(Term::NamedNode(node)) => {
                // With a colon in its first part, a bare path would be read as an address.
                let bare = (node.as_str().strip_prefix("./")).filter(|bare| {
                    !bare
                        .split('/')
                        .next()
                        .is_some_and(|part| part.contains(':'))
                });
                EntityValue::EntityString(bare.unwrap_or(node.as_str()).to_string())
            }
            Some(Term::BlankNode(node)) => {
                EntityValue::EntityString(format!("_:{}", node.as_str()))
            }
            _ => value_from_term(term),
        };
    }
    value_from_term(term)
}

fn literal_entity_value(term: &EncodedTerm, literal: &oxrdf::Literal) -> EntityValue {
    let value = literal.value().to_string();
    let annotation = literal_annotation(&term.0).unwrap_or(LiteralAnnotation::Simple);
    match annotation {
        LiteralAnnotation::Simple => EntityValue::EntityString(value),
        LiteralAnnotation::Language(language) => literal_value_object(value, Some(language), None),
        LiteralAnnotation::Datatype(datatype) => match datatype.as_str() {
            XSD_STRING_IRI => EntityValue::EntityString(value),
            XSD_BOOLEAN_IRI => value
                .parse::<bool>()
                .map(EntityValue::EntityBool)
                .unwrap_or_else(|_| literal_value_object(value, None, Some(datatype))),
            XSD_INTEGER_IRI => value
                .parse::<i64>()
                .map(EntityValue::Entityi64)
                .unwrap_or_else(|_| literal_value_object(value, None, Some(datatype))),
            XSD_DOUBLE_IRI => value
                .parse::<f64>()
                .map(EntityValue::Entityf64)
                .unwrap_or_else(|_| literal_value_object(value, None, Some(datatype))),
            _ => literal_value_object(value, None, Some(datatype)),
        },
    }
}

fn literal_value_object(
    value: String,
    language: Option<String>,
    datatype: Option<String>,
) -> EntityValue {
    let mut object = HashMap::new();
    object.insert("@value".to_string(), EntityValue::EntityString(value));
    if let Some(language) = language {
        object.insert("@language".to_string(), EntityValue::EntityString(language));
    }
    if let Some(datatype) = datatype {
        object.insert("@type".to_string(), EntityValue::EntityString(datatype));
    }
    EntityValue::EntityObject(object)
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum LiteralAnnotation {
    Simple,
    Language(String),
    Datatype(String),
}

fn literal_annotation(encoded: &str) -> Option<LiteralAnnotation> {
    let suffix = literal_suffix(encoded)?;
    if let Some(language) = suffix.strip_prefix('@') {
        Some(LiteralAnnotation::Language(language.to_string()))
    } else if let Some(datatype) = suffix.strip_prefix("^^<") {
        Some(LiteralAnnotation::Datatype(
            datatype.strip_suffix('>')?.to_string(),
        ))
    } else {
        Some(LiteralAnnotation::Simple)
    }
}

fn literal_suffix(encoded: &str) -> Option<&str> {
    let bytes = encoded.as_bytes();
    if bytes.first().copied()? != b'"' {
        return None;
    }

    let mut index = 1usize;
    while index < encoded.len() {
        match bytes[index] {
            b'"' => return encoded.get(index + 1..),
            b'\\' => {
                index += 2;
            }
            _ => {
                index += encoded[index..].chars().next()?.len_utf8();
            }
        }
    }

    None
}

fn default_context(version: RoCrateVersion) -> RoCrateContext {
    RoCrateContext::ReferenceContext(version.context_url().to_string())
}

/// Serialize an export and splice raw contexts that the typed model cannot represent.
fn splice_context_json(
    mut document: serde_json::Value,
    raw_context: &str,
    pretty: bool,
) -> Result<String, RoCrateError> {
    let context: serde_json::Value = serde_json::from_str(raw_context)?;
    if let Some(object) = document.as_object_mut() {
        object.insert("@context".to_string(), context);
    }
    if pretty {
        Ok(serde_json::to_string_pretty(&document)?)
    } else {
        Ok(serde_json::to_string(&document)?)
    }
}

/// Forward and reverse term mappings from supported stored context definitions.
/// Later duplicate terms win, with warnings during import.
#[derive(Debug, Default)]
struct ContextTermMap {
    forward: HashMap<String, String>,
    reverse: HashMap<String, String>,
    identifier_terms: HashSet<String>,
    /// The context that the document gets, by default that of its version.
    context: serde_json::Value,
    /// The names of the types written so far, by their full names and whether a part has them.
    types: RefCell<HashMap<(String, bool), String>>,
}

impl ContextTermMap {
    fn from_raw(raw: Option<&str>, version: RoCrateVersion) -> Self {
        let mut forward = HashMap::new();
        let mut identifier_terms = HashSet::new();
        let mut context = serde_json::Value::from(version.context_url());
        if let Some(raw) = raw {
            match serde_json::from_str::<serde_json::Value>(raw) {
                // Export path: the context was already validated and warned about
                // at import time, so collect quietly (see `collect_context_terms`).
                Ok(value) => {
                    collect_context_terms(&value, &mut forward, false);
                    collect_identifier_terms(&value, &mut identifier_terms);
                    context = value;
                }
                Err(error) => tracing::debug!(
                    %error,
                    "stored RO-Crate @context is not valid JSON; skipping term compaction"
                ),
            }
        }
        Self {
            context,
            ..Self::from_forward(forward, identifier_terms)
        }
    }

    /// The short form of a type, if the document reads it back as the same type. That of a part can
    /// also become what RO-Crate means by it: older data has names such as `http://schema.org/File`.
    fn compact_type(&self, iri: &str, is_part: bool) -> String {
        let mut types = self.types.borrow_mut();
        let written = types.entry((iri.to_string(), is_part)).or_insert_with(|| {
            let term = normalize_compact_term(iri);
            let is_known = self.reads_type(&term, iri)
                || (is_part
                    && meant_types(iri, &term).any(|meant| self.reads_type(&term, meant))
                    && !has_scope(&self.context, &term));
            match is_known {
                true => term,
                false => iri.to_string(),
            }
        });
        written.clone()
    }

    /// Whether an entity with the type `term` has the type `iri` when the document is read.
    fn reads_type(&self, term: &str, iri: &str) -> bool {
        let mut document = serde_json::json!({
            "@context": self.context,
            "@id": "urn:craqle:entity",
            "@type": term
        });
        inline_used_context(&mut document);
        let quads = parse_jsonld(document.to_string().as_bytes(), None);
        quads.is_ok_and(|quads| {
            (quads.iter())
                .any(|quad| matches!(&quad.object, Term::NamedNode(node) if node.as_str() == iri))
        })
    }

    fn from_forward(forward: HashMap<String, String>, identifier_terms: HashSet<String>) -> Self {
        let mut reverse: HashMap<String, String> = HashMap::new();
        for (term, iri) in &forward {
            match reverse.get(iri) {
                // Deterministic reverse mapping: keep the lexicographically
                // smallest term when several terms alias the same IRI.
                Some(existing) if existing.as_str() <= term.as_str() => {}
                _ => {
                    reverse.insert(iri.clone(), term.clone());
                }
            }
        }
        Self {
            forward,
            reverse,
            identifier_terms,
            ..Self::default()
        }
    }

    /// Compact a predicate with custom mappings first, suppressing conflicting built-in terms.
    fn compact_predicate(&self, iri: &str) -> String {
        if let Some(term) = self.reverse.get(iri) {
            return term.clone();
        }
        let builtin = normalize_compact_term(iri);
        if builtin != iri
            && let Some(mapped) = self.forward.get(&builtin)
            && mapped != iri
        {
            return iri.to_string();
        }
        builtin
    }
}

/// What the built-in contexts mean by `term`, if `iri` is the name that older data has for it.
fn meant_types<'a>(iri: &str, term: &'a str) -> impl Iterator<Item = &'static str> + use<'a> {
    let is_older = iri.starts_with("http://schema.org/");
    let contexts = CONTEXT_TERMS.values().filter(move |_| is_older);
    contexts.filter_map(move |terms| terms.get(term)?.as_str())
}

/// Whether `context` reads the properties of entities with the type `term` in another way.
fn has_scope(context: &serde_json::Value, term: &str) -> bool {
    match context {
        serde_json::Value::Array(contexts) => {
            (contexts.iter()).any(|context| has_scope(context, term))
        }
        context => {
            (context.get(term)).is_some_and(|definition| definition.get("@context").is_some())
        }
    }
}

fn collect_identifier_terms(context: &serde_json::Value, terms: &mut HashSet<String>) {
    match context {
        serde_json::Value::Array(items) => {
            for item in items {
                collect_identifier_terms(item, terms);
            }
        }
        serde_json::Value::Object(entries) => {
            for (term, definition) in entries {
                if definition
                    .as_object()
                    .and_then(|definition| definition.get("@type"))
                    .and_then(serde_json::Value::as_str)
                    == Some("@id")
                {
                    terms.insert(term.clone());
                }
            }
        }
        _ => {}
    }
}

/// Whether a submitted `@context` is a bare supported RO-Crate context (a
/// plain reference string, or a single-element array of it).
fn bare_rocrate_context(context: &serde_json::Value) -> bool {
    match context {
        serde_json::Value::String(url) => supported_context(url),
        serde_json::Value::Array(items) => {
            items.len() == 1
                && items
                    .first()
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(supported_context)
        }
        _ => false,
    }
}

/// Store usable string, array, or object contexts; treat degenerate values as absent.
fn extract_raw_context(value: &serde_json::Value) -> Option<String> {
    let context = value.as_object()?.get("@context")?;
    if !matches!(
        context,
        serde_json::Value::String(_) | serde_json::Value::Array(_) | serde_json::Value::Object(_)
    ) {
        return None;
    }
    match serde_json::to_string(context) {
        Ok(raw) => Some(raw),
        Err(error) => {
            tracing::warn!(%error, "failed to serialize submitted @context; treating as default");
            None
        }
    }
}

fn normalized_import_context(
    value: &serde_json::Value,
    graph_id: &GraphId,
    target: &BTreeSet<TripleKey>,
) -> Option<String> {
    let raw = extract_raw_context(value)?;
    let context = serde_json::from_str(&raw).ok()?;
    if !bare_rocrate_context(&context) {
        return Some(raw);
    }

    let metadata = EncodedTerm::from_named_node(&vocab::metadata_descriptor());
    let root = root_term(graph_id);
    let conforms_to = EncodedTerm::from_named_node(&crate_conforms_to());
    let has_supported_specification = target.iter().any(|(subject, predicate, object)| {
        (subject == &metadata || subject == &root)
            && predicate == &conforms_to
            && object.to_named_node().is_some_and(|specification| {
                matches!(
                    specification.as_str(),
                    ROCRATE_SPEC_11 | ROCRATE_SPEC_12 | ROCRATE_SPEC_13
                )
            })
    });

    (!has_supported_specification).then_some(raw)
}

fn extract_raw_license(value: &serde_json::Value) -> Option<String> {
    let document = value.as_object()?;
    let mut terms = HashMap::new();
    if let Some(context) = document.get("@context") {
        collect_context_terms(context, &mut terms, false);
    }
    let entries = document.iter().find_map(|(key, value)| {
        (key == "@graph" || key == "graph" || terms.get(key).is_some_and(|iri| iri == "@graph"))
            .then(|| value.as_array())
            .flatten()
    })?;
    let root_id = entries.iter().find_map(|entry| {
        let entity = entry.as_object()?;
        (normalize_entity_id(submitted_id(entity, &terms)?) == METADATA_ID)
            .then(|| {
                entity.iter().find_map(|(key, value)| {
                    (submitted_predicate(key, &terms).as_deref()
                        == Some(vocab::schema_about().as_str()))
                    .then(|| reference_id(value, &terms))
                    .flatten()
                })
            })
            .flatten()
    })?;
    let root = entries.iter().find_map(|entry| {
        let entity = entry.as_object()?;
        (normalize_entity_id(submitted_id(entity, &terms)?) == root_id).then_some(entity)
    })?;
    let license = root.iter().find_map(|(key, value)| {
        (submitted_predicate(key, &terms).as_deref() == Some(vocab::schema_license().as_str()))
            .then_some(value)
    })?;
    serde_json::to_string(license).ok()
}

/// Insert a term mapping, warning (import path only) when it remaps an
/// already-collected term to a different IRI. Last definition wins.
fn insert_context_term(map: &mut HashMap<String, String>, term: &str, iri: String, warn: bool) {
    if warn
        && let Some(previous) = map.get(term)
        && *previous != iri
    {
        tracing::warn!(
            term = %term,
            previous = %previous,
            replacement = %iri,
            "duplicate @context term remapped to a different IRI (last definition wins)"
        );
    }
    map.insert(term.to_string(), iri);
}

/// Collect context term mappings in order, with later definitions taking precedence.
/// Optionally warn about unsupported references, definitions, and remapped duplicates.
pub(crate) fn collect_context_terms(
    context: &serde_json::Value,
    map: &mut HashMap<String, String>,
    warn: bool,
) {
    match context {
        serde_json::Value::String(url) => {
            if !supported_context(url) && warn {
                tracing::warn!(
                    context = %url,
                    "ignoring non-RO-Crate reference @context for term expansion"
                );
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                collect_context_terms(item, map, warn);
            }
        }
        serde_json::Value::Object(entries) => {
            for (term, definition) in entries {
                if term.starts_with('@') {
                    if warn {
                        tracing::warn!(
                            key = %term,
                            "ignoring @context keyword entry for term expansion"
                        );
                    }
                    continue;
                }
                match definition {
                    serde_json::Value::String(iri) => {
                        insert_context_term(map, term, iri.clone(), warn);
                    }
                    serde_json::Value::Object(definition_object) => {
                        match definition_object
                            .get("@id")
                            .and_then(serde_json::Value::as_str)
                        {
                            Some(iri) => insert_context_term(map, term, iri.to_string(), warn),
                            None if warn => tracing::warn!(
                                term = %term,
                                "ignoring complex @context term definition without a string @id for term expansion"
                            ),
                            None => {}
                        }
                    }
                    _ if warn => tracing::warn!(
                        term = %term,
                        "ignoring complex @context term definition for term expansion"
                    ),
                    _ => {}
                }
            }
        }
        _ => {}
    }
}

fn rocrate_triples(rocrate: &RoCrate) -> Result<BTreeSet<TripleKey>, RoCrateError> {
    let rdf_graph = rocrate_to_rdf(
        rocrate,
        ContextResolverBuilder::default(),
        ConversionOptions::AllowRelative,
    )?;

    let mut triples = BTreeSet::new();
    for triple in rdf_graph {
        triples.insert(triple_key(&triple)?);
    }
    Ok(triples)
}

fn triple_key(triple: &Triple) -> Result<TripleKey, RoCrateError> {
    Ok((
        EncodedTerm::from(&triple.subject),
        EncodedTerm::from_named_node(&triple.predicate),
        EncodedTerm::from_term(&triple.object)?,
    ))
}

fn normalize_rocrate(rocrate: &mut RoCrate) {
    for entry in &mut rocrate.graph {
        if let GraphVector::MetadataDescriptor(metadata) = entry {
            normalize_metadata_descriptor(metadata);
        }
    }
}

fn normalize_metadata_descriptor(metadata: &mut MetadataDescriptor) {
    if let Some(dynamic) = &mut metadata.dynamic_entity
        && let Some(value) = dynamic
            .remove("conformsTo")
            .or_else(|| dynamic.remove("schema:conformsTo"))
            .or_else(|| dynamic.remove("http://schema.org/conformsTo"))
            .or_else(|| dynamic.remove("https://schema.org/conformsTo"))
            .or_else(|| dynamic.remove(DCTERMS_CONFORMS_IRI))
        && let Some(id) = first_identifier(&value)
    {
        metadata.conforms_to = Id::Id(id);
    }

    if let Id::Id(id) = &metadata.conforms_to
        && let Ok(Some(version)) = context_version(id)
    {
        metadata.conforms_to = Id::Id(version.specification_url().to_string());
    }
}

fn first_identifier(value: &EntityValue) -> Option<String> {
    match value {
        EntityValue::EntityId(Id::Id(id)) => Some(id.clone()),
        EntityValue::EntityId(Id::IdArray(ids)) => preferred_identifier(ids),
        EntityValue::EntityVec(values) => values.iter().find_map(first_identifier),
        _ => None,
    }
}

fn preferred_identifier(ids: &[String]) -> Option<String> {
    ids.iter()
        .find(|id| !supported_context(id))
        .cloned()
        .or_else(|| ids.first().cloned())
}

fn normalize_property(property: &str) -> String {
    property
        .strip_prefix("schema:")
        .or_else(|| property.strip_prefix("http://schema.org/"))
        .or_else(|| property.strip_prefix("https://schema.org/"))
        .map(str::to_string)
        .unwrap_or_else(|| property.to_string())
}

fn normalize_term(term: &str) -> String {
    normalize_property(term)
}

fn normalize_entity_id(id: &str) -> String {
    if id == METADATA_ID
        || id.starts_with("./")
        || id.starts_with("../")
        || id.starts_with('#')
        || id.starts_with("_:")
        || id.contains("://")
        || (id.contains(':') && !id.contains('/'))
    {
        id.to_string()
    } else {
        format!("./{id}")
    }
}

fn license_from_str(license: &str) -> Result<License, RoCrateError> {
    if looks_like_identifier(license) {
        Ok(License::Id(Id::Id(
            encoded_reference_term(license)?
                .to_named_node()
                .map(|node| node.as_str().to_string())
                .unwrap_or_else(|| license.to_string()),
        )))
    } else {
        Ok(License::Description(license.to_string()))
    }
}

fn looks_like_identifier(value: &str) -> bool {
    value.starts_with("./")
        || value.starts_with("../")
        || value.starts_with('#')
        || value.starts_with("_:")
        || value.contains("://")
        || (value.contains(':') && !value.contains(' '))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    fn labeled(mut value: serde_json::Value) -> serde_json::Value {
        let mut terms = HashMap::new();
        if let Some(context) = value.get("@context") {
            collect_context_terms(context, &mut terms, false);
        }
        label_blank_nodes(&mut value, "", true, &terms);
        value
    }

    /// A crate whose files, texts and faults follow from its number.
    fn numbered_crate(number: usize) -> serde_json::Value {
        let files = (0..number % 5).map(|file| {
            let kind = ["File", "ImageObject"][file % 2];
            let mut entity = serde_json::json!({
                "@id": format!("file-{number}-{file}"),
                "@type": kind,
                "name": format!("File {file} \"of\" {number}"),
                "contentSize": file * number,
                "position": number as f64 / 4.0,
            });
            // A node without `@id`, which gets a name from its place because it has a type.
            if number.is_multiple_of(3) {
                entity["author"] = serde_json::json!({"@type": "Person", "name": "Someone"});
            }
            entity
        });
        let mut graph = vec![
            serde_json::json!({
                "@id": METADATA_ID, "@type": "CreativeWork", "about": {"@id": "./"},
                "conformsTo": {"@id": ROCRATE_SPEC_URL},
            }),
            serde_json::json!({"@id": "./", "@type": "Dataset", "name": format!("Crate {number}")}),
        ];
        graph.extend(files);
        let context = match number % 7 {
            0 => serde_json::json!("https://example.org/unknown-context"),
            1 => serde_json::json!([ROCRATE_CONTEXT_URL, {"own": "https://example.org/own"}]),
            _ => serde_json::json!(ROCRATE_CONTEXT_URL),
        };
        serde_json::json!({"@context": context, "@graph": graph})
    }

    /// Crates read again give the quads and the refusals of a first reading, whatever limits the
    /// earlier readings had.
    #[test]
    fn kept_quads_equal() {
        let outcome = |quads: Result<Vec<Quad>, RoCrateError>| quads.map_err(|e| e.to_string());
        let mut refused = 0;
        for number in 0..140 {
            let value = numbered_crate(number);
            let limits = RoCrateImportLimits {
                max_expanded_triples: 1 + number % 23,
                max_blank_nodes: number % 3,
                max_literal_bytes: 20 + number,
                ..RoCrateImportLimits::production()
            };
            for limits in [None, Some(&limits), Some(&limits), None] {
                let expected = outcome(parse_document(&value, limits));
                let read = jsonld_quads_bounded(&value, limits).map(|quads| quads.to_vec());
                assert_eq!(outcome(read), expected, "crate {number}");
                refused += usize::from(limits.is_some() && expected.is_err());
            }
            let digests = [(), ()].map(|()| canonicalize_value(&value).ok());
            assert_eq!(digests[0], digests[1]);
        }
        assert!((41..280).contains(&refused), "{refused}");
    }

    #[test]
    fn rewritten_text_shared() {
        let value = numbered_crate(9);
        let [indented, compact] = [
            serde_json::to_string_pretty(&value).unwrap(),
            serde_json::to_string(&value).unwrap(),
        ]
        .map(|text| jsonld_quads(&serde_json::from_str(&text).unwrap()).unwrap());
        assert!(Arc::ptr_eq(&indented, &compact));
        let other = jsonld_quads(&numbered_crate(10)).unwrap();
        assert_ne!(other, compact);
    }

    /// Nodes that the parser names at random stay apart in two readings of one document.
    #[test]
    fn unnamed_nodes_apart() {
        let mut value = numbered_crate(2);
        value["@graph"][1]["author"] = serde_json::json!({"name": "Someone"});
        let names = [(), ()].map(|()| {
            let quads = jsonld_quads(&value).unwrap();
            let names: BTreeSet<String> = quads
                .iter()
                .filter_map(|quad| match &quad.object {
                    Term::BlankNode(node) => Some(node.as_str().to_owned()),
                    _ => None,
                })
                .collect();
            assert_eq!(names.len(), 1);
            names
        });
        assert_ne!(names[0], names[1]);
    }

    /// Inlining only the used context terms must not change the expanded triples.
    #[test]
    fn inlined_context_equivalent() {
        let fixtures = [
            "valid-1.1.json",
            "valid-1.2.json",
            "valid-1.3.json",
            "array-1.3.json",
            "bioschemas-1.3.json",
            "custom-1.3.json",
        ]
        .map(|name| {
            let path = format!(
                "{}/tests/fixtures/rocrate/{name}",
                env!("CARGO_MANIFEST_DIR")
            );
            serde_json::from_str::<serde_json::Value>(&std::fs::read_to_string(path).unwrap())
                .unwrap()
        });
        let synthetic = serde_json::json!({
            "@context": [ROCRATE_CONTEXT_11, {"extra": "rdf:value"}],
            "@graph": [
                {"@id": "ro-crate-metadata.json", "@type": "CreativeWork", "about": {"@id": "./"}},
                {"@id": "./", "@type": ["Dataset", "schema:Thing"], "name": "Root",
                 "hasPart": [{"@id": "data.csv"}], "extra": "kept", "encodingFormat": "HTML",
                 "author": {"@type": "Person", "name": "Nested"},
                 "@reverse": {"isPartOf": {"@id": "#part"}}},
                {"@id": "data.csv", "@type": "File", "contentSize": "12"}
            ]
        });
        let mut changed = 0;
        for document in fixtures.into_iter().chain([synthetic]) {
            let document = labeled(document);
            let mut full = parse_jsonld(&serde_json::to_vec(&document).unwrap(), None).unwrap();
            let mut inlined = document.clone();
            inline_used_context(&mut inlined);
            changed += usize::from(inlined["@context"] != document["@context"]);
            let mut pruned = parse_jsonld(&serde_json::to_vec(&inlined).unwrap(), None).unwrap();
            full.sort_by_key(ToString::to_string);
            pruned.sort_by_key(ToString::to_string);
            assert!(!full.is_empty());
            assert_eq!(full, pruned, "{document}");
        }
        assert!(
            changed >= 5,
            "only {changed} documents used an embedded context"
        );
    }

    use crate::sync::{
        CraqleGraphEvent, CraqleGraphSync, CraqleSyncError, SyncResult, TopicCatchup,
    };
    use irokle::reducer::EventRecord;

    /// A [`CraqleGraphSync`] decorator that can fail ordinary change events or
    /// the single atomic RO-Crate data-plus-render-hints event.
    struct FlakySync {
        inner: Arc<dyn CraqleGraphSync>,
        fail_changes: AtomicBool,
        fail_context: AtomicBool,
    }

    impl FlakySync {
        fn new(inner: Arc<dyn CraqleGraphSync>) -> Self {
            Self {
                inner,
                fail_changes: AtomicBool::new(false),
                fail_context: AtomicBool::new(false),
            }
        }
    }

    impl CraqleGraphSync for FlakySync {
        fn publish_mutation(
            &self,
            store: &crate::store::GraphStore,
            mutation: crate::sync::OutgoingMutation,
        ) -> SyncResult<EventRecord<CraqleGraphEvent>> {
            if self.fail_changes.load(Ordering::SeqCst)
                || (mutation.render_hints.is_some() && self.fail_context.load(Ordering::SeqCst))
            {
                return Err(CraqleSyncError::InvalidEvent(
                    "injected atomic RO-Crate publish failure".to_owned(),
                ));
            }
            self.inner.publish_mutation(store, mutation)
        }

        fn publish_changes(
            &self,
            store: &crate::store::GraphStore,
            graph: &GraphId,
            changes: Vec<MaterializedQuadChange>,
        ) -> SyncResult<EventRecord<CraqleGraphEvent>> {
            if self.fail_changes.load(Ordering::SeqCst) {
                return Err(CraqleSyncError::InvalidEvent(
                    "injected quad publish failure".to_string(),
                ));
            }
            self.inner.publish_changes(store, graph, changes)
        }

        fn publish_rocrate_mutation(
            &self,
            store: &crate::store::GraphStore,
            graph: &GraphId,
            changes: Vec<MaterializedQuadChange>,
            render_hints: crate::core::TaggedRenderHints,
        ) -> SyncResult<EventRecord<CraqleGraphEvent>> {
            if self.fail_changes.load(Ordering::SeqCst) || self.fail_context.load(Ordering::SeqCst)
            {
                return Err(CraqleSyncError::InvalidEvent(
                    "injected atomic RO-Crate publish failure".to_owned(),
                ));
            }
            self.inner
                .publish_rocrate_mutation(store, graph, changes, render_hints)
        }

        fn publish_policy(
            &self,
            store: &crate::store::GraphStore,
            graph: &GraphId,
            tagged: crate::core::TaggedGraphPolicy,
        ) -> SyncResult<EventRecord<CraqleGraphEvent>> {
            self.inner.publish_policy(store, graph, tagged)
        }

        fn publish_delete(
            &self,
            store: &crate::store::GraphStore,
            tombstone: crate::core::GraphTombstone,
        ) -> SyncResult<EventRecord<CraqleGraphEvent>> {
            self.inner.publish_delete(store, tombstone)
        }

        fn graph_topic_id(
            &self,
            store: &crate::store::GraphStore,
            graph: &GraphId,
        ) -> SyncResult<Option<irokle::TopicId>> {
            self.inner.graph_topic_id(store, graph)
        }

        fn ensure_graph_topic(
            &self,
            store: &crate::store::GraphStore,
            graph: &GraphId,
        ) -> SyncResult<irokle::TopicId> {
            self.inner.ensure_graph_topic(store, graph)
        }

        fn ensure_topic_guarded(
            &self,
            store: &crate::store::GraphStore,
            graph: &GraphId,
        ) -> SyncResult<irokle::TopicId> {
            self.inner.ensure_topic_guarded(store, graph)
        }

        fn bind_graph_topic(
            &self,
            store: &crate::store::GraphStore,
            graph: &GraphId,
            topic_id: irokle::TopicId,
        ) -> SyncResult<()> {
            self.inner.bind_graph_topic(store, graph, topic_id)
        }

        fn bind_existing_topic(
            &self,
            store: &crate::store::GraphStore,
            graph: &GraphId,
        ) -> SyncResult<Option<irokle::TopicId>> {
            self.inner.bind_existing_topic(store, graph)
        }

        fn mint_graph_topic(
            &self,
            store: &crate::store::GraphStore,
            graph: &GraphId,
            initial_peers: std::collections::BTreeSet<irokle::PeerId>,
        ) -> SyncResult<irokle::TopicId> {
            self.inner.mint_graph_topic(store, graph, initial_peers)
        }

        fn craqle_topic_ids(&self) -> SyncResult<Vec<irokle::TopicId>> {
            self.inner.craqle_topic_ids()
        }

        fn history_entry(
            &self,
            topic: irokle::TopicId,
            id: irokle::OpId,
        ) -> SyncResult<Option<crate::history::HistoryEntry>> {
            self.inner.history_entry(topic, id)
        }

        fn topic_records_since(
            &self,
            topic_id: irokle::TopicId,
            cursor: Option<&[u8]>,
        ) -> SyncResult<TopicCatchup> {
            self.inner.topic_records_since(topic_id, cursor)
        }

        fn topic_frontier(
            &self,
            topic_id: irokle::TopicId,
        ) -> SyncResult<crate::sync::TopicFrontier> {
            self.inner.topic_frontier(topic_id)
        }

        fn is_local_record(
            &self,
            topic_id: irokle::TopicId,
            record: &EventRecord<CraqleGraphEvent>,
        ) -> bool {
            self.inner.is_local_record(topic_id, record)
        }

        fn add_peer(
            &self,
            store: &crate::store::GraphStore,
            graph: &GraphId,
            peer: irokle::PeerId,
        ) -> SyncResult<()> {
            self.inner.add_peer(store, graph, peer)
        }

        fn remove_peer(
            &self,
            store: &crate::store::GraphStore,
            graph: &GraphId,
            peer: irokle::PeerId,
        ) -> SyncResult<()> {
            self.inner.remove_peer(store, graph, peer)
        }

        fn sync_status(
            &self,
            store: &crate::store::GraphStore,
            graph: &GraphId,
        ) -> SyncResult<Vec<irokle::SyncPeerStatus>> {
            self.inner.sync_status(store, graph)
        }
    }

    /// A store plus a manager whose sync layer can fail publication on demand.
    fn flaky_manager() -> (
        tempfile::TempDir,
        Arc<crate::store::GraphStore>,
        Arc<FlakySync>,
        RoCrateManager,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(crate::store::GraphStore::open(dir.path()).unwrap());
        let search = Arc::new(crate::search::SearchIndex::open_in_memory().unwrap());
        let sparql = Arc::new(crate::sparql::SparqlEngine::new(store.clone(), search));

        let node = irokle::Irokle::builder().build().unwrap();
        let inner: Arc<dyn CraqleGraphSync> = Arc::new(crate::sync::IrokleGraphSync::new(
            node,
            crate::sync::CraqleIrokleOptions::new(),
        ));
        let flaky = Arc::new(FlakySync::new(inner));
        let sync: Arc<dyn CraqleGraphSync> = flaky.clone();

        let engine = Arc::new(ReplicationEngine::new_with_sync(
            store.clone(),
            sparql,
            crate::core::ActorId::random(),
            Some(sync),
        ));
        (dir, store.clone(), flaky, RoCrateManager::new(engine))
    }

    /// Everything a write is allowed to move, read in one shot so a failed
    /// publish can be compared against the state that preceded it.
    #[derive(Debug, PartialEq)]
    struct LocalState {
        fingerprint: (u64, [u8; 32], [u8; 32]),
        clock: crate::core::VectorClock,
        diagnostics: crate::core::GraphDiagnostics,
        context: Option<String>,
        context_tag: crate::core::ContextTag,
    }

    impl LocalState {
        fn read(store: &crate::store::GraphStore, graph: &GraphId) -> Self {
            Self {
                fingerprint: store.graph_fingerprint(graph).unwrap(),
                clock: store.get_vector_clock(graph).unwrap(),
                diagnostics: store.graph_diagnostics(graph).unwrap(),
                context: store.graph_context(graph).unwrap(),
                context_tag: store.graph_context_tag(graph).unwrap(),
            }
        }
    }

    /// Publish-first: a failed graph-event publication moves no local state.
    /// Every field a write can touch is compared, not just the quad count.
    #[test]
    fn publish_persists_nothing() {
        let (_dir, store, flaky, manager) = flaky_manager();
        let graph = GraphId::new("urn:test:quad-publish-failure");
        let document = |extra: &str| {
            serde_json::json!({
                "@context": ROCRATE_CONTEXT_URL,
                "@graph": [
                    {
                        "@id": METADATA_ID,
                        "@type": "CreativeWork",
                        "conformsTo": {"@id": ROCRATE_SPEC_URL},
                        "about": {"@id": graph.as_str()}
                    },
                    {
                        "@id": graph.as_str(),
                        "@type": "Dataset",
                        "name": "Publish First Crate",
                        "description": extra,
                        "datePublished": "2025-01-01",
                        "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"}
                    }
                ]
            })
            .to_string()
        };

        manager
            .import_jsonld(graph.clone(), &document("baseline"))
            .unwrap();
        let before = LocalState::read(&store, &graph);
        assert!(before.fingerprint.0 > 0, "the baseline import must land");

        flaky.fail_changes.store(true, Ordering::SeqCst);
        let failed = manager.import_jsonld(graph.clone(), &document("amended"));
        assert!(
            failed.is_err(),
            "the import must surface the injected quad publish failure"
        );
        assert_eq!(
            before,
            LocalState::read(&store, &graph),
            "a failed quad publish moved local state"
        );

        // And the failure is not terminal: retrying once the fault clears lands.
        flaky.fail_changes.store(false, Ordering::SeqCst);
        manager
            .import_jsonld(graph.clone(), &document("amended"))
            .unwrap();
        assert_ne!(
            before,
            LocalState::read(&store, &graph),
            "the retried import must apply"
        );
    }

    /// The same guarantee on a graph that does not exist yet: a failed quad
    /// publish must not leave a half-created graph behind.
    #[test]
    fn publish_creates_nothing() {
        let (_dir, store, flaky, manager) = flaky_manager();
        let graph = GraphId::new("urn:test:quad-publish-failure-fresh");
        flaky.fail_changes.store(true, Ordering::SeqCst);

        let document = serde_json::json!({
            "@context": ROCRATE_CONTEXT_URL,
            "@graph": [
                {
                    "@id": METADATA_ID,
                    "@type": "CreativeWork",
                    "conformsTo": {"@id": ROCRATE_SPEC_URL},
                    "about": {"@id": graph.as_str()}
                },
                {
                    "@id": graph.as_str(),
                    "@type": "Dataset",
                    "name": "Never Published",
                    "description": "nothing may survive this",
                    "datePublished": "2025-01-01",
                    "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"}
                }
            ]
        });

        assert!(
            manager
                .import_jsonld(graph.clone(), &document.to_string())
                .is_err()
        );
        assert!(
            store.graph_is_empty(&graph).unwrap(),
            "a failed quad publish must leave no quads"
        );
        assert!(
            store.get_vector_clock(&graph).unwrap().0.is_empty(),
            "a failed quad publish must not advance the clock"
        );
        assert_eq!(
            crate::core::ContextTag::GENESIS,
            store.graph_context_tag(&graph).unwrap(),
            "failed atomic publication must not mint a render-hint tag"
        );
    }

    #[test]
    fn rocrate_import_limits() {
        let (_dir, _store, _flaky, manager) = flaky_manager();
        let graph = GraphId::new("urn:test:rocrate-import-limits");
        let document = serde_json::json!({
            "@context": [ROCRATE_CONTEXT_URL, {"custom": "urn:custom:"}],
            "@graph": [
                {
                    "@id": METADATA_ID,
                    "@type": "CreativeWork",
                    "conformsTo": {"@id": ROCRATE_SPEC_URL},
                    "about": {"@id": graph.as_str()}
                },
                {
                    "@id": graph.as_str(),
                    "@type": "Dataset",
                    "name": "Bounded import",
                    "description": "literal allocation is bounded",
                    "datePublished": "2025-01-01",
                    "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"},
                    "hasPart": {"@id": "_:part"}
                },
                {"@id": "_:part", "@type": "File", "name": "part"}
            ]
        })
        .to_string();

        let mut cases = Vec::new();
        let mut limits = RoCrateImportLimits::production();
        limits.max_input_bytes = document.len() - 1;
        cases.push(("max_input_bytes", limits));
        let mut limits = RoCrateImportLimits::production();
        limits.max_entities = 2;
        cases.push(("max_entities", limits));
        let mut limits = RoCrateImportLimits::production();
        limits.max_expanded_triples = 1;
        cases.push(("max_expanded_triples", limits));
        let mut limits = RoCrateImportLimits::production();
        limits.max_context_entries = 1;
        cases.push(("max_context_entries", limits));
        let mut limits = RoCrateImportLimits::production();
        limits.max_blank_nodes = 0;
        cases.push(("max_blank_nodes", limits));
        let mut limits = RoCrateImportLimits::production();
        limits.max_literal_bytes = 1;
        cases.push(("max_literal_bytes", limits));
        let mut limits = RoCrateImportLimits::production();
        limits.max_changes = 1;
        cases.push(("max_changes", limits));

        for (expected, limits) in cases {
            let error = manager
                .prepare_jsonld(
                    &graph,
                    &document,
                    &PrepareRoCrateOptions {
                        limits,
                        ..PrepareRoCrateOptions::default()
                    },
                )
                .unwrap_err();
            assert!(
                matches!(
                    error,
                    RoCrateError::ImportLimitExceeded { limit, .. } if limit == expected
                ),
                "expected {expected}, got {error}"
            );
        }
    }

    thread_local! {
        /// Runs in each export of this thread after the page and the context were read.
        static EXPORT_PAUSE: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
            const { std::cell::RefCell::new(None) };
    }

    pub(super) fn pause_export() {
        EXPORT_PAUSE.with_borrow_mut(|pause| pause.as_mut().map(|pause| pause()));
    }

    /// Replaces the whole crate: its title, its only file and the term its root uses.
    fn write_state(manager: &RoCrateManager, graph: &GraphId, number: usize) {
        let file = format!("file-{number}.txt");
        let term = format!("term{number}");
        let document = serde_json::json!({
            "@context": [
                ROCRATE_CONTEXT_URL,
                {(term.clone()): format!("https://example.org/{term}")}
            ],
            "@graph": [
                {
                    "@id": METADATA_ID,
                    "@type": "CreativeWork",
                    "conformsTo": {"@id": ROCRATE_SPEC_URL},
                    "about": {"@id": graph.as_str()}
                },
                {
                    "@id": graph.as_str(),
                    "@type": "Dataset",
                    "name": format!("Title {number}"),
                    "description": "One state",
                    "datePublished": "2026-12-25",
                    "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"},
                    (term): "used",
                    "hasPart": [{"@id": file.clone()}]
                },
                {"@id": file, "@type": "File", "name": format!("File {number}")}
            ]
        });
        manager
            .import_jsonld(graph.clone(), &document.to_string())
            .unwrap();
    }

    type Export = fn(&RoCrateManager, &GraphId) -> Result<String, RoCrateError>;

    /// Exports while the first `writes` reads are each interrupted by a new state. Returns the
    /// export and the number of reads that it took.
    fn export_between(
        manager: &Arc<RoCrateManager>,
        graph: &GraphId,
        writes: usize,
        export: Export,
    ) -> (String, usize) {
        let reads = std::rc::Rc::new(std::cell::Cell::new(0));
        let (writer, target, counted) = (manager.clone(), graph.clone(), reads.clone());
        EXPORT_PAUSE.set(Some(Box::new(move || {
            counted.set(counted.get() + 1);
            if counted.get() <= writes {
                write_state(&writer, &target, counted.get());
            } else if counted.get() > 3 {
                assert!(writer.engine.store().commit_guard_held(&target));
            }
        })));
        let exported = export(manager, graph).unwrap();
        EXPORT_PAUSE.set(None);
        (exported, reads.get())
    }

    /// An export shows one state of its graph, also when each of its reads meets a new one.
    #[test]
    fn exports_one_state() {
        let exports: [(&str, Export); 2] = [
            ("full", RoCrateManager::export_jsonld),
            ("summary", RoCrateManager::export_jsonld_summary),
        ];
        for (name, export) in exports {
            for writes in [1, 3] {
                let (_dir, _store, _flaky, manager) = flaky_manager();
                let manager = Arc::new(manager);
                let graph = GraphId::new("urn:test:one-state");
                write_state(&manager, &graph, 0);
                let (observed, reads) = export_between(&manager, &graph, writes, export);
                assert_eq!(
                    observed,
                    export(&manager, &graph).unwrap(),
                    "{name}, {writes} writes"
                );
                assert_eq!(reads, writes + 1, "{name}");
            }
        }
    }

    /// Render hints and RDF data commit as one mutation, preserving the old pair on failure.
    #[test]
    fn atomic_render_hints() {
        let (_dir, store, flaky, manager) = flaky_manager();
        flaky.fail_context.store(true, Ordering::SeqCst);

        let graph = GraphId::new("urn:test:context-publish-failure");
        let organism_iri = "https://w3id.org/aruna/profiles/proteomics#organism";
        let document = serde_json::json!({
            "@context": [
                "https://w3id.org/ro/crate/1.2/context",
                { "organism": organism_iri }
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
                    "name": "Failure Mode Crate",
                    "description": "Context publish fails then heals",
                    "datePublished": "2025-01-01",
                    "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"},
                    "organism": "Homo sapiens"
                }
            ]
        });

        let first = manager.import_jsonld(graph.clone(), &document.to_string());
        assert!(
            first.is_err(),
            "import should surface the injected atomic publish failure"
        );

        assert!(
            store.graph_is_empty(&graph).unwrap(),
            "failed publication must leave no candidate quads"
        );
        assert_eq!(store.graph_context(&graph).unwrap(), None);
        assert_eq!(
            store.graph_context_tag(&graph).unwrap(),
            crate::core::ContextTag::GENESIS
        );

        flaky.fail_context.store(false, Ordering::SeqCst);
        let second = manager.import_jsonld(graph.clone(), &document.to_string());
        assert!(second.is_ok(), "retry should commit the pair: {second:?}");

        let stored = store.graph_context(&graph).unwrap();
        assert!(
            stored
                .as_deref()
                .is_some_and(|context| context.contains(organism_iri)),
            "healed context should carry the profile IRI: {stored:?}"
        );
        assert!(
            manager
                .current_triples(&manager.crate_ctx(&graph).unwrap())
                .unwrap()
                .iter()
                .any(|(_, predicate, _)| predicate
                    .to_named_node()
                    .is_some_and(|node| node.as_str() == organism_iri)),
            "the committed data must match the committed custom context"
        );
        let healed_tag = store.graph_context_tag(&graph).unwrap();
        assert_eq!(
            1, healed_tag.counter,
            "the heal must mint exactly one tag past genesis"
        );

        let unchanged = manager
            .import_jsonld(graph.clone(), &document.to_string())
            .unwrap();
        assert!(unchanged.ops.is_empty());
        assert_eq!(unchanged.counter, 0);
        assert_eq!(store.graph_context(&graph).unwrap(), stored);
        assert_eq!(
            store.graph_context_tag(&graph).unwrap(),
            healed_tag,
            "an unchanged re-import must not mint a new context tag"
        );

        let before_failed_commit = LocalState::read(&store, &graph);
        let mut amended = document.clone();
        amended["@graph"][1]["description"] =
            serde_json::Value::String("durable commit must be atomic".to_owned());
        amended["@context"][1]["organism"] =
            serde_json::Value::String("https://example.org/replacement-organism".to_owned());
        store.arm_commit_failure();
        assert!(
            manager
                .import_jsonld(graph.clone(), &amended.to_string())
                .is_err()
        );
        assert_eq!(
            before_failed_commit,
            LocalState::read(&store, &graph),
            "failed commit must retain old data plus old render hints"
        );
    }

    /// A scaffold for a graph that somebody created or filled meanwhile is a conflict.
    #[test]
    fn late_scaffold_refused() {
        let (_synced_dir, synced_store, _, synced) = flaky_manager();
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(crate::store::GraphStore::open(dir.path()).unwrap());
        let search = Arc::new(crate::search::SearchIndex::open_in_memory().unwrap());
        let sparql = Arc::new(crate::sparql::SparqlEngine::new(store.clone(), search));
        let actor = crate::core::ActorId::random();
        let engine = Arc::new(ReplicationEngine::new(store.clone(), sparql, actor));
        let version = RoCrateVersion::default();
        for (store, manager) in [(synced_store, synced), (store, RoCrateManager::new(engine))] {
            for exists in [false, true] {
                let graph = GraphId::new(&format!("urn:test:late:{exists}"));
                if exists {
                    store.create_graph(&graph).unwrap();
                }
                let base = manager.graph_base(&graph).unwrap();
                let first = ["First", "Text", "2026-01-01"];
                manager
                    .create_crate_version(
                        graph.clone(),
                        first[0],
                        first[1],
                        first[2],
                        None,
                        version,
                    )
                    .unwrap();
                let before = LocalState::read(&store, &graph);
                let changes =
                    scaffold_with_license(&graph, "Second", first[1], first[2], None, version);
                let late = manager.commit_scaffold(&graph, (base, changes));
                assert_eq!(
                    late.unwrap_err().kind(),
                    crate::CraqleErrorKind::StalePreparedState
                );
                assert_eq!(before, LocalState::read(&store, &graph));
            }
        }
    }

    #[test]
    fn summary_filters_artifacts() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(crate::store::GraphStore::open(dir.path()).unwrap());
        let search = Arc::new(crate::search::SearchIndex::open_in_memory().unwrap());
        let sparql = Arc::new(crate::sparql::SparqlEngine::new(store.clone(), search));
        let engine = Arc::new(ReplicationEngine::new(
            store,
            sparql,
            crate::core::ActorId::random(),
        ));
        let manager = RoCrateManager::new(engine);
        let graph = GraphId::new("urn:test:profile-summary-artifacts");
        let document = serde_json::json!({
            "@context": [
                ROCRATE_CONTEXT_URL,
                {
                    "hasResource": "http://www.w3.org/ns/dx/prof#hasResource",
                    "hasArtifact": PROF_ARTIFACT_IRI,
                    "text": "http://schema.org/text"
                }
            ],
            "@graph": [
                {
                    "@id": METADATA_ID,
                    "@type": "CreativeWork",
                    "conformsTo": {"@id": ROCRATE_SPEC_URL},
                    "about": {"@id": graph.as_str()}
                },
                {
                    "@id": graph.as_str(),
                    "@type": "Dataset",
                    "name": "Profile Crate",
                    "description": "Profile rules and an ordinary data file",
                    "datePublished": "2025-01-01",
                    "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"},
                    "conformsTo": {"@id": "#profile"},
                    // Profile artifacts are data entities, so RO-Crate 1.2
                    // requires the root to link them by `hasPart` as well.
                    "hasPart": [
                        {"@id": "./data/plain.txt"},
                        {"@id": "./mode.json"},
                        {"@id": "./schema.json"}
                    ]
                },
                {
                    "@id": "#profile",
                    "@type": "http://www.w3.org/ns/dx/prof#Profile",
                    "name": "Test Profile",
                    "hasResource": [
                        {"@id": "#mode-descriptor"},
                        {"@id": "#schema-descriptor"}
                    ]
                },
                {
                    "@id": "#mode-descriptor",
                    "@type": PROF_DESCRIPTOR_IRI,
                    "name": "Mode Rules",
                    "hasArtifact": {"@id": "./mode.json"}
                },
                {
                    "@id": "#schema-descriptor",
                    "@type": PROF_DESCRIPTOR_IRI,
                    "name": "Schema Rules",
                    "hasArtifact": {"@id": "./schema.json"}
                },
                {
                    "@id": "./mode.json",
                    "@type": "File",
                    "name": "Mode Rules",
                    "text": "{\"mode\":\"strict\"}"
                },
                {
                    "@id": "./schema.json",
                    "@type": "File",
                    "name": "Schema Rules",
                    "text": "{\"required\":[\"name\"]}"
                },
                {
                    "@id": "./data/plain.txt",
                    "@type": "File",
                    "name": "Plain Data",
                    "text": "ordinary data content"
                }
            ]
        });

        manager
            .import_jsonld(graph.clone(), &document.to_string())
            .unwrap();
        let summary_json = manager.export_jsonld_summary(&graph).unwrap();
        let summary: serde_json::Value = serde_json::from_str(&summary_json).unwrap();
        let entries = summary["@graph"].as_array().unwrap();
        let mode = entries
            .iter()
            .find(|entity| entity["@id"].as_str() == Some("./mode.json"))
            .unwrap();
        let schema = entries
            .iter()
            .find(|entity| entity["@id"].as_str() == Some("./schema.json"))
            .unwrap();
        assert_eq!(mode["text"], serde_json::json!("{\"mode\":\"strict\"}"));
        assert_eq!(
            schema["text"],
            serde_json::json!("{\"required\":[\"name\"]}")
        );
        assert!(
            entries
                .iter()
                .all(|entity| entity["@id"].as_str() != Some("./data/plain.txt")),
            "ordinary root hasPart files must stay out of summary exports"
        );

        let roundtrip_graph = GraphId::new("urn:test:profile-summary-artifacts-roundtrip");
        manager
            .import_jsonld(roundtrip_graph.clone(), &summary_json)
            .unwrap();
        let roundtrip: serde_json::Value =
            serde_json::from_str(&manager.export_jsonld_summary(&roundtrip_graph).unwrap())
                .unwrap();
        let roundtrip_entries = roundtrip["@graph"].as_array().unwrap();
        assert!(roundtrip_entries.iter().any(|entity| {
            entity["@id"].as_str() == Some("./mode.json")
                && entity["text"] == serde_json::json!("{\"mode\":\"strict\"}")
        }));
        assert!(roundtrip_entries.iter().any(|entity| {
            entity["@id"].as_str() == Some("./schema.json")
                && entity["text"] == serde_json::json!("{\"required\":[\"name\"]}")
        }));
    }
}
