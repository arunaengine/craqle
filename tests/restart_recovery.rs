//! Verifies reopened nodes expose exactly the committed public state.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

mod support;

use crate::support::TestWriteExt as _;
use craqle::{
    AllowAllAuthorizer, CraqleErrorKind, CraqleNode, CraqleOptions, CreateCrateRequest,
    EncodedTerm, GraphDiagnostics, GraphId, GraphPolicy, MaterializedQuadChange, QueryIndexState,
    QueryResults, SearchStorage, vocab,
};
#[cfg(feature = "search")]
use craqle::{GrantAuthorizer, MemoryBudget, PermissionGrant, PermissionLevel, SearchRequest};

#[cfg(feature = "search")]
fn writer_auth() -> GrantAuthorizer {
    GrantAuthorizer::new(vec![PermissionGrant {
        pattern: "*".to_string(),
        level: PermissionLevel::Write,
    }])
}

fn public_policy() -> GraphPolicy {
    GraphPolicy {
        public: true,
        permission_paths: vec!["*".to_string()],
    }
}

fn named(iri: &str) -> EncodedTerm {
    EncodedTerm::from_named_node(&oxrdf::NamedNode::new_unchecked(iri))
}

fn orphan_triples(entity: &str) -> Vec<(EncodedTerm, EncodedTerm, EncodedTerm)> {
    vec![(
        named(entity),
        EncodedTerm::from_named_node(&vocab::rdf_type()),
        EncodedTerm::from_named_node(&vocab::schema_media_object()),
    )]
}

fn inserts(
    graph: &GraphId,
    triples: Vec<(EncodedTerm, EncodedTerm, EncodedTerm)>,
) -> Vec<MaterializedQuadChange> {
    triples
        .into_iter()
        .map(
            |(subject, predicate, object)| MaterializedQuadChange::Insert {
                graph: graph.clone(),
                subject,
                predicate,
                object,
            },
        )
        .collect()
}

fn write_fixture(
    node: &CraqleNode,
    graph: &GraphId,
    triples: Vec<(EncodedTerm, EncodedTerm, EncodedTerm)>,
) {
    node.apply_changes_unchecked(graph, inserts(graph, triples))
        .unwrap();
}

fn orphans(diagnostics: &GraphDiagnostics) -> Vec<String> {
    let mut entities = diagnostics.orphaned_entities.clone();
    entities.sort();
    entities
}

fn open_node(dir: &std::path::Path, graph: &GraphId) -> CraqleNode {
    let node = CraqleNode::open(dir).unwrap();
    if !node.contains_graph(graph).unwrap() {
        node.import_graph_policy(graph, public_policy()).unwrap();
    }
    node
}

/// Diagnostics are durable: a reopened node reports the same orphan set it
/// reported before shutdown, without being told to rebuild.
#[test]
fn diagnostics_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let graph = GraphId::new("urn:test:restart:diagnostics-persist");

    {
        let node = open_node(dir.path(), &graph);
        write_fixture(&node, &graph, orphan_triples("urn:orphan:a"));
        assert_eq!(
            vec!["urn:orphan:a".to_string()],
            orphans(&node.graph_diagnostics(&graph).unwrap())
        );
    }

    let node = open_node(dir.path(), &graph);
    assert_eq!(
        vec!["urn:orphan:a".to_string()],
        orphans(&node.graph_diagnostics(&graph).unwrap()),
        "a reopened node must report the persisted orphan set"
    );
}

/// Reopen must preserve bulk-ingest count, fingerprint, clock, and dot sets.
#[test]
fn reopen_fingerprint_matches() {
    const ENTITIES: usize = 1_500;

    let dir = tempfile::tempdir().unwrap();
    let graph = GraphId::new("urn:test:restart:fingerprint");

    let (fingerprint, clock, mut snapshot) = {
        let node = open_node(dir.path(), &graph);
        let name = EncodedTerm::from_named_node(&vocab::schema_name());
        let quads = (0..ENTITIES)
            .map(|index| {
                (
                    named(&format!("urn:bulk:entity-{index}")),
                    name.clone(),
                    EncodedTerm(format!("\"bulk entity {index}\"")),
                )
            })
            .collect();
        write_fixture(&node, &graph, quads);

        (
            node.graph_fingerprint(&graph).unwrap(),
            node.vector_clock(&graph).unwrap(),
            node.graph_snapshot(&graph).unwrap(),
        )
    };
    assert_eq!(ENTITIES as u64, fingerprint.0);

    let node = open_node(dir.path(), &graph);
    let mut reopened = node.graph_snapshot(&graph).unwrap();
    assert_eq!(fingerprint, node.graph_fingerprint(&graph).unwrap());
    assert_eq!(clock, node.vector_clock(&graph).unwrap());

    // Snapshot order is index order, which is not part of the contract.
    let sort_key = |state: &craqle::SnapshotQuadState| {
        (
            state.subject.0.clone(),
            state.predicate.0.clone(),
            state.object.0.clone(),
        )
    };
    snapshot.quads.sort_by_key(sort_key);
    reopened.quads.sort_by_key(sort_key);
    assert_eq!(snapshot, reopened);
}

/// A deleted graph's tombstone survives reopen and permanently prevents reuse
/// of the graph ID.
#[test]
fn tombstone_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let graph = GraphId::new("urn:test:restart:clock-resurrection");

    {
        let node = open_node(dir.path(), &graph);
        write_fixture(&node, &graph, orphan_triples("urn:orphan:a"));
        assert!(!node.vector_clock(&graph).unwrap().0.is_empty());

        node.delete_graph_unchecked(&graph).unwrap();
        assert!(!node.contains_graph(&graph).unwrap());
    }

    let node = CraqleNode::open(dir.path()).unwrap();
    let error = node
        .create_crate(
            &AllowAllAuthorizer,
            CreateCrateRequest::new(
                graph.clone(),
                "recreated",
                "description",
                "2026-08-22",
                None,
                public_policy(),
            ),
        )
        .unwrap_err();
    assert_eq!(error.kind(), CraqleErrorKind::Conflict);
    assert!(!node.contains_graph(&graph).unwrap());
}

/// A store folder that Craqle wrote at revision 1654f49, as postcard rows of path, length and bytes.
/// The path of a folder ends with a slash. Zeros at the end of a file are left out.
const OLDER_STORE: &[u8] = include_bytes!("fixtures/older_store.golden");
/// The same from revision c78ece1, with a text index and a text that is too large for 16 KiB.
#[cfg(feature = "search")]
const OLDER_INDEX: &[u8] = include_bytes!("fixtures/older_index.golden");

fn unpacked(store: &[u8]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let files: Vec<(String, u64, Vec<u8>)> = postcard::from_bytes(store).unwrap();
    for (name, length, bytes) in files {
        let path = dir.path().join(&name);
        if name.ends_with('/') {
            std::fs::create_dir(path).unwrap();
            continue;
        }
        std::fs::write(&path, bytes).unwrap();
        let file = std::fs::File::options().write(true).open(path).unwrap();
        file.set_len(length).unwrap();
    }
    dir
}

/// Rows in table files, rows only in the write log and a deleted graph all read as before.
#[test]
fn older_store_opens() {
    let dir = unpacked(OLDER_STORE);
    let options = CraqleOptions::new().with_search_storage(SearchStorage::Memory);
    let node = CraqleNode::open_with_options(dir.path(), options).unwrap();
    let status = node.query_index_status().unwrap();
    assert_eq!(status.state, QueryIndexState::Ready);
    assert!(node.verify_query_indexes(true).unwrap().valid);

    let names = |text: &str| {
        let QueryResults::Solutions(rows) = node.query(&AllowAllAuthorizer, text).unwrap() else {
            panic!("expected solutions");
        };
        let mut names: Vec<_> = rows.into_iter().map(|row| row["name"].0.clone()).collect();
        names.sort();
        names
    };
    let expected = |label: &str, range: std::ops::Range<usize>| {
        let mut names: Vec<_> = range.map(|index| format!("\"{label} {index}\"")).collect();
        names.sort();
        names
    };
    let tables = expected("tables", 1..12);
    let journal = expected("journal", 0..5);
    let named = |label: &str| {
        names(&format!(
            "SELECT ?name WHERE {{ GRAPH <urn:fixture:{label}> {{ ?s <http://schema.org/name> ?name }} }}"
        ))
    };
    assert_eq!(named("tables"), tables);
    assert_eq!(named("journal"), journal);
    assert_eq!(
        names("SELECT ?name WHERE { ?s <http://schema.org/name> ?name }"),
        [journal, tables].concat()
    );
    let deleted = GraphId::new("urn:fixture:deleted");
    assert!(!node.contains_graph(&deleted).unwrap());
}

/// The first opening replaces the text index. A text that stays out hides no other graph, neither
/// then nor right after the next opening.
#[cfg(feature = "search")]
#[test]
fn older_index_replaced() {
    let dir = unpacked(OLDER_INDEX);
    let open = || {
        let memory = MemoryBudget::default().with_prepared_work(16 << 10);
        let options = CraqleOptions::new().with_memory_budget(memory);
        CraqleNode::open_with_options(dir.path(), options).unwrap()
    };
    let expected = ["first", "second", "third"].map(|name| format!("urn:fixture:{name}"));
    let node = open();
    let left_out = node.flush_search_updates().unwrap_err();
    assert_eq!(left_out.kind(), craqle::CraqleErrorKind::QueryLimit);
    assert_eq!(quokka_hits(&node, &writer_auth()), expected);
    drop(node);

    let node = open();
    assert_eq!(quokka_hits(&node, &writer_auth()), expected);
}

#[cfg(feature = "search")]
fn quokka_hits(node: &CraqleNode, auth: &GrantAuthorizer) -> Vec<String> {
    let mut hits: Vec<String> = node
        .search(
            auth,
            SearchRequest {
                query: "quokka",
                limit: 10,
            },
        )
        .unwrap()
        .into_iter()
        .map(|hit| hit.subject_iri)
        .collect();
    hits.sort();
    hits
}

/// Queue tokens must resume after restart so old and new debt both reach search.
/// The test leaves debt queued and never requests a full reindex.
#[cfg(feature = "search")]
#[test]
fn updates_survive_restart() {
    let dir = tempfile::tempdir().unwrap();
    let graph = GraphId::new("urn:test:restart:fts-tokens");
    let auth = writer_auth();
    let name = EncodedTerm::from_named_node(&vocab::schema_name());

    {
        let node = open_node(dir.path(), &graph);
        write_fixture(
            &node,
            &graph,
            vec![(
                named("urn:entity:before"),
                name.clone(),
                EncodedTerm("\"quokka before restart\"".to_string()),
            )],
        );
    }

    let node = open_node(dir.path(), &graph);
    write_fixture(
        &node,
        &graph,
        vec![(
            named("urn:entity:after"),
            name,
            EncodedTerm("\"quokka after restart\"".to_string()),
        )],
    );
    node.flush_search_updates().unwrap();

    assert_eq!(
        vec![
            "urn:entity:after".to_string(),
            "urn:entity:before".to_string()
        ],
        quokka_hits(&node, &auth),
        "a subject queued after the restart must not be dropped by a pre-restart token"
    );

    // The repair is durable: a second reopen serves both without re-indexing.
    drop(node);
    let reopened = open_node(dir.path(), &graph);
    assert_eq!(
        vec![
            "urn:entity:after".to_string(),
            "urn:entity:before".to_string()
        ],
        quokka_hits(&reopened, &auth),
        "the reopened index must serve what the previous session committed"
    );
}
