//! Checks public API authorization, durability, and replication contracts.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

mod support;

use craqle::*;
use serde::{Deserialize, Serialize};

use support::{CraqleCluster, SimulationQueryOptions, with_watchdog};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, irokle::Event)]
#[irokle(type_id = "craqle.test.other-app.v1")]
struct OtherAppEvent {
    value: String,
}

#[test]
fn release_excludes_loader() {
    let manifest = include_str!("../Cargo.toml");
    let library = include_str!("../src/lib.rs");
    assert!(!manifest.contains("bench-internals"));
    assert!(!library.contains("apply_bulk_deferred"));
    assert!(!library.contains("Benchmark-only"));
}

#[test]
fn public_categories_stable() {
    let dir = tempfile::tempdir().unwrap();
    let node = CraqleNode::open(dir.path()).unwrap();
    assert_eq!(DISK_FORMAT_VERSION, node.disk_format_version());

    let error = node.prepare_query("SELECT WHERE {").unwrap_err();
    assert_eq!(CraqleErrorKind::InvalidInput, error.kind());

    let denied = DenyAllAuthorizer;
    let graph = GraphId::new("urn:test:error-category:hidden");
    node.create_crate(
        &writer_auth(),
        CreateCrateRequest::new(
            graph.clone(),
            "Hidden",
            "Error category fixture",
            "2026-01-01",
            None,
            GraphPolicy {
                public: false,
                permission_paths: vec!["/datasets/private/hidden".to_owned()],
            },
        ),
    )
    .unwrap();
    let error = node.export_rocrate(&denied, &graph).unwrap_err();
    assert_eq!(CraqleErrorKind::Unauthorized, error.kind());
}

fn writer_auth() -> GrantAuthorizer {
    GrantAuthorizer::new(vec![PermissionGrant::new(
        "/datasets/**",
        PermissionLevel::Write,
    )])
}

fn reader_auth() -> GrantAuthorizer {
    GrantAuthorizer::new(vec![PermissionGrant::new(
        "/datasets/public/**",
        PermissionLevel::Read,
    )])
}

#[test]
fn public_graphs_visible() {
    let dir = tempfile::tempdir().unwrap();
    let node = CraqleNode::open(dir.path()).unwrap();
    let graph = GraphId::new("urn:test:public");

    node.create_crate(
        &writer_auth(),
        CreateCrateRequest::new(
            graph.clone(),
            "Public Dataset",
            "Visible to everyone",
            "2025-01-01",
            Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            GraphPolicy {
                public: true,
                permission_paths: vec!["/datasets/public/demo".to_string()],
            },
        ),
    )
    .unwrap();

    let anonymous = GrantAuthorizer::default();
    let rows = match node
        .query(&anonymous, "SELECT ?name WHERE { ?s schema:name ?name }")
        .unwrap()
    {
        QueryResults::Solutions(rows) => rows,
        other => panic!("expected solutions, got {other:?}"),
    };

    assert!(!rows.is_empty());
    assert!(node.export_rocrate(&anonymous, &graph).is_ok());
}

#[test]
fn default_durability_syncs() {
    let dir = tempfile::tempdir().unwrap();

    assert_eq!(
        CraqlePersistMode::SyncAll,
        CraqleOptions::default().graph_store_persist_mode()
    );
    assert_eq!(
        CraqlePersistMode::SyncAll,
        CraqleOptions::new().graph_store_persist_mode()
    );

    let node = CraqleNode::open(dir.path()).unwrap();
    assert_eq!(CraqlePersistMode::SyncAll, node.graph_store_persist_mode());
}

#[test]
fn explicit_buffer_retained() {
    let dir = tempfile::tempdir().unwrap();
    let options = CraqleOptions::new().with_graph_store_persist_mode(CraqlePersistMode::Buffer);

    assert_eq!(
        CraqlePersistMode::Buffer,
        options.graph_store_persist_mode()
    );

    let node = CraqleNode::open_with_options(dir.path(), options).unwrap();
    assert_eq!(CraqlePersistMode::Buffer, node.graph_store_persist_mode());
}

#[test]
fn memory_database_used() {
    check_database_used(commonstorage::DatabaseKind::Memory);
}

#[cfg(feature = "sqlite")]
#[test]
fn sqlite_database_used() {
    check_database_used(commonstorage::DatabaseKind::Sqlite);
}

/// Every public path works on another database, and a history projection stays on it.
fn check_database_used(kind: commonstorage::DatabaseKind) {
    let dir = tempfile::tempdir().unwrap();
    let irokle = irokle::Irokle::builder().build().unwrap();
    let options = CraqleOptions::new()
        .with_database(kind)
        .with_irokle(irokle.clone(), CraqleIrokleOptions::new());
    let node = CraqleNode::open_with_options(dir.path().join("node"), options).unwrap();
    assert_eq!(node.store_database().kind(), kind);

    let graph = GraphId::new("urn:test:chosen-database");
    let term = |iri: &str| EncodedTerm(format!("<{iri}>"));
    let quad = (term("urn:s"), term("urn:p"), term("urn:o"));
    node.insert_quads(&AllowAllAuthorizer, &graph, vec![quad])
        .unwrap();
    node.persist_store().unwrap();
    node.manual_compact_store().unwrap();
    let text = "SELECT ?s WHERE { ?s <urn:p> <urn:o> }";
    let count = |node: &CraqleNode| match node.query(&AllowAllAuthorizer, text).unwrap() {
        QueryResults::Solutions(rows) => rows.len(),
        other => panic!("expected solutions, got {other:?}"),
    };
    assert_eq!(count(&node), 1);

    let request = GraphHistory {
        graph: graph.clone(),
        heads: node.graph_heads(&AllowAllAuthorizer, &graph).unwrap(),
        directory: dir.path().join("projection"),
        max_operations: 100,
        max_bytes: 1024 * 1024,
    };
    let projection = node.project_history(&AllowAllAuthorizer, &request).unwrap();
    assert_eq!(projection.node.store_database().kind(), kind);
    assert_eq!(count(&projection.node), 1);
}

#[test]
fn graph_queries_filter() {
    let dir = tempfile::tempdir().unwrap();
    let node = CraqleNode::open(dir.path()).unwrap();
    let writer = writer_auth();
    for (graph, name) in [
        ("urn:test:lazy:one", "Lazy One"),
        ("urn:test:lazy:two", "Lazy Two"),
    ] {
        node.create_crate(
            &writer,
            CreateCrateRequest::new(
                GraphId::new(graph),
                name,
                "Predicate visibility test",
                "2025-01-01",
                Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
                GraphPolicy {
                    public: true,
                    permission_paths: vec!["/datasets/public/demo".to_string()],
                },
            ),
        )
        .unwrap();
    }

    let rows = match support::query_with_visibility(
        &node,
        |graph: &GraphId| graph.as_str() == "urn:test:lazy:one",
        "SELECT ?name WHERE { ?s schema:name ?name }",
    )
    .unwrap()
    {
        QueryResults::Solutions(rows) => rows,
        other => panic!("expected solutions, got {other:?}"),
    };
    assert!(!rows.is_empty());
    assert!(
        rows.iter()
            .all(|row| row.values().all(|value| !value.0.contains("Lazy Two")))
    );

    assert_eq!(
        support::query_with_visibility(&node, |_: &GraphId| false, "ASK { ?s ?p ?o }").unwrap(),
        QueryResults::Boolean(false)
    );
}

/// Lazy and explicit visibility must agree above and below the graph threshold.
#[test]
fn query_matches_visible() {
    // Small visible set: explicit-dataset regime.
    assert_regimes_agree(6, 2);
    // 40 visible graphs: crosses the explicit-dataset threshold.
    assert_regimes_agree(40, 8);
}

fn assert_regimes_agree(readable: usize, unreadable: usize) {
    let dir = tempfile::tempdir().unwrap();
    let node = CraqleNode::open(dir.path()).unwrap();
    let reader = reader_auth();

    for idx in 0..readable {
        create_policy_crate(
            &node,
            &format!("urn:test:regime:readable-{idx:03}"),
            &format!("Readable Regime {idx}"),
            GraphPolicy {
                public: false,
                permission_paths: vec!["/datasets/public/regime".to_string()],
            },
        );
    }
    for idx in 0..unreadable {
        create_policy_crate(
            &node,
            &format!("urn:test:regime:hidden-{idx:03}"),
            &format!("Hidden Regime {idx}"),
            GraphPolicy {
                public: false,
                permission_paths: vec!["/datasets/private/regime".to_string()],
            },
        );
    }

    let visible = node.visible_graphs(&reader).unwrap();
    assert_eq!(visible.len(), readable, "visible set size");

    for (sparql, needs_unbounded) in [
        ("SELECT ?s ?name WHERE { ?s schema:name ?name }", false),
        (
            "SELECT ?g ?name WHERE { GRAPH ?g { ?s schema:name ?name } }",
            false,
        ),
        (
            "SELECT ?name WHERE { ?s schema:name ?name } ORDER BY ?name LIMIT 5",
            true,
        ),
    ] {
        let mut options = QueryOptions::default();
        if needs_unbounded {
            options.limits = QueryLimits::unbounded();
        }
        let prepared = node.prepare_query(sparql).unwrap();
        assert_eq!(
            canonical_rows(
                node.execute_prepared(&reader, &prepared, &options)
                    .unwrap()
                    .results,
            ),
            canonical_rows(
                node.execute_prepared_in_graphs(
                    &AllowAllAuthorizer,
                    &visible,
                    &prepared,
                    &options,
                )
                .unwrap()
                .results,
            ),
            "query and query_graphs(visible_graphs) disagree on `{sparql}` \
             with {readable} readable / {unreadable} unreadable graphs"
        );
    }

    assert_eq!(
        node.query(&reader, "ASK { ?s ?p ?o }").unwrap(),
        node.query_in_graphs(&AllowAllAuthorizer, &visible, "ASK { ?s ?p ?o }")
            .unwrap()
    );

    // No hidden graph data may appear through either visibility path.
    let rows = canonical_rows(
        node.query(&reader, "SELECT ?name WHERE { ?s schema:name ?name }")
            .unwrap(),
    );
    assert!(!rows.is_empty());
    assert!(
        rows.iter().all(|row| row
            .iter()
            .all(|(_, value)| !value.contains("Hidden Regime"))),
        "unreadable graph leaked into query results"
    );
}

fn create_policy_crate(node: &CraqleNode, graph: &str, name: &str, policy: GraphPolicy) {
    node.create_crate(
        &writer_auth(),
        CreateCrateRequest::new(
            GraphId::new(graph),
            name,
            "Regime equivalence fixture",
            "2025-01-01",
            Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            policy,
        ),
    )
    .unwrap();
}

/// Order-independent, comparable form of a solution sequence.
fn canonical_rows(results: QueryResults) -> Vec<Vec<(String, String)>> {
    let QueryResults::Solutions(rows) = results else {
        panic!("expected solutions, got {results:?}");
    };
    let mut canonical: Vec<Vec<(String, String)>> = rows
        .into_iter()
        .map(|row| {
            let mut row: Vec<(String, String)> =
                row.into_iter().map(|(name, term)| (name, term.0)).collect();
            row.sort_unstable();
            row
        })
        .collect();
    canonical.sort_unstable();
    canonical
}

#[test]
fn grants_enforce_paths() {
    let dir = tempfile::tempdir().unwrap();
    let node = CraqleNode::open(dir.path()).unwrap();
    let graph = GraphId::new("urn:test:private");
    let writer = writer_auth();

    node.create_crate(
        &writer,
        CreateCrateRequest::new(
            graph.clone(),
            "Private Dataset",
            "Only path-matched users can see this",
            "2025-01-01",
            Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            GraphPolicy {
                public: false,
                permission_paths: vec!["/datasets/private/project-a".to_string()],
            },
        ),
    )
    .unwrap();

    let no_access = GrantAuthorizer::new(vec![PermissionGrant::new(
        "/datasets/public/**",
        PermissionLevel::Read,
    )]);
    let rows = match node
        .query(&no_access, "SELECT ?name WHERE { ?s schema:name ?name }")
        .unwrap()
    {
        QueryResults::Solutions(rows) => rows,
        other => panic!("expected solutions, got {other:?}"),
    };
    assert!(rows.is_empty());
    assert!(matches!(
        node.export_rocrate(&no_access, &graph),
        Err(CraqleError::Authorization(_))
    ));

    let writer_rows = match node
        .query(&writer, "SELECT ?name WHERE { ?s schema:name ?name }")
        .unwrap()
    {
        QueryResults::Solutions(rows) => rows,
        other => panic!("expected solutions, got {other:?}"),
    };
    assert!(!writer_rows.is_empty());
}

/// Wrapped: this hung once under extreme load, and a hang is a defect the
/// harness should report rather than a run it should burn.
#[test]
fn updates_require_write() {
    with_watchdog("write_access_is_required_for_updates", || {
        let dir = tempfile::tempdir().unwrap();
        let node = CraqleNode::open(dir.path()).unwrap();
        let graph = GraphId::new("urn:test:update");
        let writer = writer_auth();
        let reader = reader_auth();

        node.create_crate(
            &writer,
            CreateCrateRequest::new(
                graph.clone(),
                "Protected Dataset",
                "Only writers may mutate this crate",
                "2025-01-01",
                Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
                GraphPolicy {
                    public: false,
                    permission_paths: vec!["/datasets/public/demo".to_string()],
                },
            ),
        )
        .unwrap();

        let err = node
            .apply_sparql_update(
                &reader,
                "INSERT DATA { GRAPH <urn:test:update> { <urn:test:item> schema:name \"forbidden\" } }",
            )
            .unwrap_err();
        assert!(matches!(err, CraqleError::Authorization(_)));

        let mut options = UpdateOptions::default();
        options.limits = UpdateLimits::unbounded();
        node.apply_sparql_update_with_options(
            &writer,
            "INSERT { GRAPH <urn:test:update> { ?root schema:hasPart <urn:test:item> . <urn:test:item> rdf:type schema:MediaObject . <urn:test:item> schema:name \"allowed\" } } WHERE { GRAPH <urn:test:update> { ?root rdf:type schema:Dataset . ?root schema:datePublished ?date . } }",
            &options,
        )
        .unwrap();
    });
}

#[test]
fn updates_reject_exfiltration() {
    let dir = tempfile::tempdir().unwrap();
    let node = CraqleNode::open(dir.path()).unwrap();
    let writer = writer_auth();
    let public = GraphId::new("urn:test:update-exfiltration:public");
    let private = GraphId::new("urn:test:update-exfiltration:private");
    for (graph, path) in [
        (public.clone(), "/datasets/public/update-exfiltration"),
        (private.clone(), "/datasets/private/update-exfiltration"),
    ] {
        node.create_crate(
            &writer,
            CreateCrateRequest::new(
                graph,
                "Update authorization fixture",
                "Private-read exfiltration regression",
                "2026-08-21",
                None,
                GraphPolicy {
                    public: false,
                    permission_paths: vec![path.to_owned()],
                },
            ),
        )
        .unwrap();
    }
    node.apply_sparql_update(
        &writer,
        "INSERT DATA { GRAPH <urn:test:update-exfiltration:private> { \
         <urn:test:update-exfiltration:private> schema:hasPart <urn:item> . \
         <urn:item> rdf:type schema:MediaObject ; schema:name \"Private item\" ; \
         <urn:secret> \"classified\" . } }",
    )
    .unwrap();

    let public_for_auth = public.clone();
    let public_writer = move |graph: &GraphId, _policy: &GraphPolicy, action: Action| {
        if graph == &public_for_auth && action == Action::Write {
            Ok(())
        } else {
            Err(AuthorizationError::PermissionDenied {
                action,
                graph: graph.as_str().to_owned(),
            })
        }
    };
    let error = node
        .apply_sparql_update(
            &public_writer,
            "INSERT { GRAPH <urn:test:update-exfiltration:public> { \
             <urn:leak> <urn:value> ?secret } } \
             WHERE { GRAPH <urn:test:update-exfiltration:private> { \
             <urn:item> <urn:secret> ?secret } }",
        )
        .unwrap_err();
    assert_eq!(CraqleErrorKind::Unauthorized, error.kind());

    assert_eq!(
        QueryResults::Boolean(false),
        node.query_in_graphs(
            &AllowAllAuthorizer,
            std::slice::from_ref(&public),
            "ASK { <urn:leak> <urn:value> ?secret }",
        )
        .unwrap()
    );
}

#[test]
fn irokle_shares_topics() {
    let dir = tempfile::tempdir().unwrap();
    let irokle = irokle::Irokle::builder().build().unwrap();
    let other_topic = irokle
        .create_topic::<OtherAppEvent>(irokle::TopicConfig::default())
        .unwrap();
    other_topic
        .publish(OtherAppEvent {
            value: "owned by another app".to_string(),
        })
        .unwrap();

    let node = CraqleNode::open_with_options(
        dir.path(),
        CraqleOptions::new().with_irokle(irokle.clone(), CraqleIrokleOptions::new()),
    )
    .unwrap();
    let graph = GraphId::new("urn:test:shared-irokle");

    node.create_crate(
        &writer_auth(),
        CreateCrateRequest::new(
            graph.clone(),
            "Shared Irokle Dataset",
            "Craqle uses one graph topic beside other app topics",
            "2025-01-01",
            Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            GraphPolicy {
                public: true,
                permission_paths: vec!["/datasets/public/shared".to_string()],
            },
        ),
    )
    .unwrap();

    let craqle_topic = node.irokle_topic_id(&graph).unwrap().unwrap();
    assert_ne!(craqle_topic, other_topic.id());
    assert_eq!(irokle.list_topics().unwrap().len(), 2);
    assert_eq!(
        other_topic
            .history(irokle::history::HistoryOrder::OldestFirst)
            .unwrap()[0]
            .event
            .value,
        "owned by another app"
    );
}

#[test]
fn durable_creation_unpublished() {
    let dir = tempfile::tempdir().unwrap();
    let irokle = irokle::Irokle::builder().build().unwrap();
    let node = CraqleNode::open_with_options(
        dir.path(),
        CraqleOptions::new().with_irokle(irokle.clone(), CraqleIrokleOptions::new()),
    )
    .unwrap();
    let graph = GraphId::new("urn:test:wal-local-create");

    node.create_crate_with_durability(
        &writer_auth(),
        CreateCrateRequest::new(
            graph.clone(),
            "WAL Local Dataset",
            "Materialized from an external WAL",
            "2025-01-01",
            Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            GraphPolicy {
                public: true,
                permission_paths: vec!["/datasets/public/wal-local-create".to_string()],
            },
        ),
        CraqleRequestDurability::WalAlreadyDurable,
    )
    .unwrap();

    assert!(node.contains_graph(&graph).unwrap());
    assert!(node.export_rocrate(&reader_auth(), &graph).is_ok());
    assert!(node.irokle_topic_id(&graph).unwrap().is_none());
    assert!(irokle.list_topics().unwrap().is_empty());
}

#[test]
fn durable_apply_unpublished() {
    let dir = tempfile::tempdir().unwrap();
    let irokle = irokle::Irokle::builder().build().unwrap();
    let node = CraqleNode::open_with_options(
        dir.path(),
        CraqleOptions::new().with_irokle(irokle.clone(), CraqleIrokleOptions::new()),
    )
    .unwrap();
    let graph = GraphId::new("urn:test:wal-local-rocrate");
    let jsonld = r#"{
        "@context": "https://w3id.org/ro/crate/1.2/context",
        "@graph": [
            {
                "@id": "ro-crate-metadata.json",
                "@type": "CreativeWork",
                "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"},
                "about": {"@id": "urn:test:wal-local-rocrate"}
            },
            {
                "@id": "urn:test:wal-local-rocrate",
                "@type": "Dataset",
                "name": "WAL Local RO-Crate",
                "description": "Materialized from an external WAL",
                "datePublished": "2025-01-01",
                "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"}
            }
        ]
    }"#;

    node.apply_rocrate_document_checked_with_policy_and_durability(
        &writer_auth(),
        graph.clone(),
        jsonld,
        GraphPolicy {
            public: true,
            permission_paths: vec!["/datasets/public/wal-local-rocrate".to_string()],
        },
        CraqleRequestDurability::WalAlreadyDurable,
    )
    .unwrap();

    assert!(node.contains_graph(&graph).unwrap());
    assert!(node.export_rocrate(&reader_auth(), &graph).is_ok());
    assert!(node.irokle_topic_id(&graph).unwrap().is_none());
    assert!(irokle.list_topics().unwrap().is_empty());
}

#[test]
fn patch_preserves_properties() {
    let dir = tempfile::tempdir().unwrap();
    let irokle = irokle::Irokle::builder().build().unwrap();
    let node = CraqleNode::open_with_options(
        dir.path(),
        CraqleOptions::new().with_irokle(irokle.clone(), CraqleIrokleOptions::new()),
    )
    .unwrap();
    let graph = GraphId::new("urn:test:wal-local-patch");
    let durability = CraqleRequestDurability::WalAlreadyDurable;

    node.create_crate_with_durability_as(
        &writer_auth(),
        CreateCrateRequest::new(
            graph.clone(),
            "Patch Dataset",
            "Materialized from an external WAL",
            "2026-01-01",
            None,
            GraphPolicy {
                public: true,
                permission_paths: vec!["/datasets/public/wal-local-patch".to_string()],
            },
        ),
        durability,
        Some(ActorId::from_bytes([1u8; 32])),
    )
    .unwrap();

    let description = oxrdf::Term::Literal(oxrdf::Literal::new_simple_literal("preserved"));
    node.patch_data_with(
        &writer_auth(),
        PatchEntityRequest {
            entity: CreateEntityRequest {
                graph: graph.clone(),
                entity_id: "./file.txt".to_string(),
                entity_type: "File".to_string(),
                name: "before".to_string(),
                additional_triples: vec![(vocab::schema_description(), description.clone())],
            },
            replaced_predicates: vec![vocab::schema_description()],
        },
        durability,
        Some(ActorId::from_bytes([2u8; 32])),
    )
    .unwrap();

    let batch = node
        .patch_data_with(
            &writer_auth(),
            PatchEntityRequest {
                entity: CreateEntityRequest {
                    graph: graph.clone(),
                    entity_id: "./file.txt".to_string(),
                    entity_type: "File".to_string(),
                    name: "after".to_string(),
                    additional_triples: Vec::new(),
                },
                replaced_predicates: Vec::new(),
            },
            durability,
            Some(ActorId::from_bytes([3u8; 32])),
        )
        .unwrap();
    assert_eq!(batch.actor, ActorId::from_bytes([3u8; 32]));

    let properties = node
        .describe_subject(
            &reader_auth(),
            DescribeRequest {
                graph: &graph,
                subject_id: "./file.txt",
            },
        )
        .unwrap();
    assert!(properties.contains(&(
        EncodedTerm::from_named_node(&vocab::schema_description()),
        EncodedTerm::from_term(&description).unwrap(),
    )));
    assert!(
        properties.contains(&(
            EncodedTerm::from_named_node(&vocab::schema_name()),
            EncodedTerm::from_term(&oxrdf::Term::Literal(oxrdf::Literal::new_simple_literal(
                "after"
            ),))
            .unwrap(),
        ))
    );

    node.patch_data_with(
        &writer_auth(),
        PatchEntityRequest {
            entity: CreateEntityRequest {
                graph: graph.clone(),
                entity_id: "./file.txt".to_string(),
                entity_type: "File".to_string(),
                name: "after".to_string(),
                additional_triples: Vec::new(),
            },
            replaced_predicates: vec![vocab::schema_description()],
        },
        durability,
        Some(ActorId::from_bytes([4u8; 32])),
    )
    .unwrap();
    assert!(
        node.describe_subject(
            &reader_auth(),
            DescribeRequest {
                graph: &graph,
                subject_id: "./file.txt",
            },
        )
        .unwrap()
        .iter()
        .all(|(predicate, _)| {
            predicate != &EncodedTerm::from_named_node(&vocab::schema_description())
        })
    );
    assert!(node.irokle_topic_id(&graph).unwrap().is_none());
    assert!(irokle.list_topics().unwrap().is_empty());
}

#[test]
fn opening_replays_events() {
    let dir = tempfile::tempdir().unwrap();
    let craqle_dir = dir.path().join("craqle");
    let irokle_dir = dir.path().join("irokle");
    let graph = GraphId::new("urn:test:irokle-replay");
    let signer;
    let open_database = || {
        let options = commonstorage::OpenOptions::default();
        let kind = commonstorage::DatabaseKind::default();
        commonstorage::Database::open(kind, &irokle_dir, options).unwrap()
    };

    {
        let irokle = irokle::Irokle::builder()
            .with_database_durability(open_database(), commonstorage::Durability::Buffer)
            .unwrap()
            .build()
            .unwrap();
        signer = irokle.signer().clone();
        let topic = irokle
            .create_topic::<CraqleGraphEvent>(irokle::TopicConfig::default())
            .unwrap();
        topic
            .publish(CraqleGraphEvent::QuadChanges {
                graph: graph.clone(),
                changes: vec![MaterializedQuadChange::Insert {
                    graph: graph.clone(),
                    subject: EncodedTerm::from_named_node(&graph.0),
                    predicate: EncodedTerm::from_named_node(&vocab::schema_name()),
                    object: EncodedTerm("\"Recovered From Irokle\"".to_string()),
                }],
            })
            .unwrap();
    }

    let irokle = irokle::Irokle::builder()
        .with_signer(signer)
        .with_database_durability(open_database(), commonstorage::Durability::Buffer)
        .unwrap()
        .build()
        .unwrap();
    let node = CraqleNode::open_with_options(
        &craqle_dir,
        CraqleOptions::new().with_irokle(irokle, CraqleIrokleOptions::new()),
    )
    .unwrap();

    assert!(node.contains_graph(&graph).unwrap());
    assert!(node.irokle_topic_id(&graph).unwrap().is_some());
    let rows = match node
        .query_in_graphs(
            &AllowAllAuthorizer,
            std::slice::from_ref(&graph),
            "SELECT ?name WHERE { GRAPH <urn:test:irokle-replay> { ?s <http://schema.org/name> ?name } }",
        )
        .unwrap()
    {
        QueryResults::Solutions(rows) => rows,
        other => panic!("expected solutions, got {other:?}"),
    };
    assert!(rows.iter().any(|row| {
        row.values()
            .any(|value| value.0.contains("Recovered From Irokle"))
    }));
}

/// Asserts on real tantivy hits, which the `search`-off stub cannot produce.
#[cfg(feature = "search")]
#[test]
fn search_filters_private() {
    let dir = tempfile::tempdir().unwrap();
    let node = CraqleNode::open(dir.path()).unwrap();
    let writer = writer_auth();
    let public_graph = GraphId::new("urn:test:public-search");

    node.create_crate(
        &writer,
        CreateCrateRequest::new(
            public_graph.clone(),
            "Public Proteomics",
            "Visible search document",
            "2025-01-01",
            Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            GraphPolicy {
                public: true,
                permission_paths: vec!["/datasets/public/demo".to_string()],
            },
        ),
    )
    .unwrap();
    node.create_crate(
        &writer,
        CreateCrateRequest::new(
            GraphId::new("urn:test:private-search"),
            "Private Proteomics",
            "Hidden search document",
            "2025-01-01",
            Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            GraphPolicy {
                public: false,
                permission_paths: vec!["/datasets/private/project-a".to_string()],
            },
        ),
    )
    .unwrap();
    node.flush_search_updates().unwrap();

    let anonymous_hits = node
        .search(
            &GrantAuthorizer::default(),
            SearchRequest {
                query: "proteomics",
                limit: 10,
            },
        )
        .unwrap();
    assert_eq!(anonymous_hits.len(), 1);
    assert_eq!(anonymous_hits[0].subject_iri, public_graph.as_str());

    let writer_hits = node
        .search(
            &writer,
            SearchRequest {
                query: "proteomics",
                limit: 10,
            },
        )
        .unwrap();
    assert_eq!(writer_hits.len(), 2);
}

/// Asserts on real tantivy hits, which the `search`-off stub cannot produce.
#[cfg(feature = "search")]
#[test]
fn search_scopes_retention() {
    let dir = tempfile::tempdir().unwrap();
    let node = CraqleNode::open(dir.path()).unwrap();
    let writer = writer_auth();
    let selected_a = GraphId::new("urn:test:search-graphs:selected-a");
    let selected_b = GraphId::new("urn:test:search-graphs:selected-b");
    let hidden_selected = GraphId::new("urn:test:search-graphs:hidden-selected");

    for idx in 0..70 {
        let graph_iri = format!("urn:test:search-graphs:unselected-{idx:03}");
        node.create_crate(
            &writer,
            CreateCrateRequest::new(
                GraphId::new(&graph_iri),
                format!("Dominant Unselected {idx}"),
                "needle ".repeat(40),
                "2025-01-01",
                Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
                GraphPolicy {
                    public: true,
                    permission_paths: vec!["/datasets/public/search-graphs".to_string()],
                },
            ),
        )
        .unwrap();
    }

    node.create_crate(
        &writer,
        CreateCrateRequest::new(
            hidden_selected.clone(),
            "Hidden Selected",
            "needle ".repeat(40),
            "2025-01-01",
            Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            GraphPolicy {
                public: false,
                permission_paths: vec!["/datasets/private/search-graphs".to_string()],
            },
        ),
    )
    .unwrap();

    for graph in [&selected_a, &selected_b] {
        node.create_crate(
            &writer,
            CreateCrateRequest::new(
                graph.clone(),
                format!("Selected {}", graph.as_str()),
                "needle",
                "2025-01-01",
                Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
                GraphPolicy {
                    public: true,
                    permission_paths: vec!["/datasets/public/search-graphs".to_string()],
                },
            ),
        )
        .unwrap();
    }
    node.flush_search_updates().unwrap();

    let hits = node
        .search_graphs(
            &GrantAuthorizer::default(),
            GraphSearchRequest {
                graphs: &[hidden_selected, selected_a.clone(), selected_b.clone()],
                query: "needle",
                limit: 2,
            },
        )
        .unwrap();

    assert_eq!(hits.len(), 2);
    let mut subjects: Vec<_> = hits.iter().map(|hit| hit.subject_iri.as_str()).collect();
    subjects.sort_unstable();
    assert_eq!(subjects, vec![selected_a.as_str(), selected_b.as_str()]);
}

/// Large-set and per-graph search must return the same authorized page.
/// This requires real Tantivy hits and does not run with the search stub.
#[cfg(feature = "search")]
#[test]
fn search_crosses_threshold() {
    let dir = tempfile::tempdir().unwrap();
    let node = CraqleNode::open(dir.path()).unwrap();
    let writer = writer_auth();
    let mut selected = Vec::new();

    for idx in 0..24 {
        let graph = GraphId::new(&format!("urn:test:graphset:visible-{idx:03}"));
        node.create_crate(
            &writer,
            CreateCrateRequest::new(
                graph.clone(),
                format!("Graph Set {idx}"),
                "graphsetneedle",
                "2025-01-01",
                Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
                GraphPolicy {
                    public: true,
                    permission_paths: vec!["/datasets/public/graphset".to_string()],
                },
            ),
        )
        .unwrap();
        selected.push(graph);
    }

    // Selected but unreadable: must never appear from either path.
    let hidden = GraphId::new("urn:test:graphset:hidden");
    node.create_crate(
        &writer,
        CreateCrateRequest::new(
            hidden.clone(),
            "Graph Set Hidden",
            "graphsetneedle ".repeat(40),
            "2025-01-01",
            Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            GraphPolicy {
                public: false,
                permission_paths: vec!["/datasets/private/graphset".to_string()],
            },
        ),
    )
    .unwrap();
    node.flush_search_updates().unwrap();

    let anonymous = GrantAuthorizer::default();
    let search = |graphs: &[GraphId], limit: usize| {
        let mut subjects: Vec<String> = node
            .search_graphs(
                &anonymous,
                GraphSearchRequest {
                    graphs,
                    query: "graphsetneedle",
                    limit,
                },
            )
            .unwrap()
            .into_iter()
            .map(|hit| hit.subject_iri)
            .collect();
        subjects.sort_unstable();
        subjects
    };

    // Small selection stays on the per-graph path; the large one crosses to the
    // single filtered search. Their overlap must agree.
    let mut small_selection: Vec<GraphId> = selected[..4].to_vec();
    small_selection.push(hidden.clone());
    let small = search(&small_selection, 10);
    assert_eq!(small.len(), 4);

    let mut large_selection = selected.clone();
    large_selection.push(hidden);
    let large = search(&large_selection, 100);
    assert_eq!(large.len(), 24);
    assert!(
        small.iter().all(|subject| large.contains(subject)),
        "per-graph and filtered paths disagree"
    );
    assert!(
        large.iter().all(|subject| !subject.contains("hidden")),
        "unreadable selected graph leaked into results"
    );
}

/// Asserts on real tantivy hits, which the `search`-off stub cannot produce.
#[cfg(feature = "search")]
#[test]
fn search_hydrates_hits() {
    let dir = tempfile::tempdir().unwrap();
    let node = CraqleNode::open(dir.path()).unwrap();
    let writer = writer_auth();
    let reader = GrantAuthorizer::default();
    let graph = GraphId::new("urn:test:hydrate-search");

    node.create_crate(
        &writer,
        CreateCrateRequest::new(
            graph.clone(),
            "Hydrated Search Dataset",
            "Search results can be hydrated from RDF",
            "2025-01-01",
            Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            GraphPolicy {
                public: true,
                permission_paths: vec!["/datasets/public/hydrate-search".to_string()],
            },
        ),
    )
    .unwrap();
    node.flush_search_updates().unwrap();

    let hits = node
        .search(
            &reader,
            SearchRequest {
                query: "hydrated",
                limit: 10,
            },
        )
        .unwrap();
    assert_eq!(hits.len(), 1);

    let hydrated = node.hydrate_search_hits(&reader, &hits).unwrap();
    assert_eq!(hydrated.len(), 1);
    assert!(
        hydrated[0]
            .properties
            .iter()
            .any(|(predicate, object)| predicate
                == &EncodedTerm::from_named_node(&vocab::schema_name())
                && object.0.contains("Hydrated Search Dataset"))
    );

    let hydrated_search = node
        .search_resources(
            &reader,
            SearchRequest {
                query: "hydrated",
                limit: 10,
            },
        )
        .unwrap();
    assert_eq!(hydrated_search.len(), 1);
}

#[test]
fn cluster_sync_converges() {
    let dir = tempfile::tempdir().unwrap();
    let mut cluster = CraqleCluster::new(2, dir.path()).unwrap();
    let graph = GraphId::new("urn:test:cluster");
    let writer = writer_auth();
    let anonymous = GrantAuthorizer::default();

    cluster
        .peer(0)
        .create_crate(
            &writer,
            CreateCrateRequest::new(
                graph.clone(),
                "Cluster Dataset",
                "Synced via simulation helper",
                "2025-01-01",
                Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
                GraphPolicy {
                    public: true,
                    permission_paths: vec!["/datasets/public/cluster".to_string()],
                },
            ),
        )
        .unwrap();
    cluster
        .peer(0)
        .add_data_entity(
            &writer,
            &graph,
            "data/cluster.txt",
            "http://schema.org/MediaObject",
            "Cluster File",
        )
        .unwrap();

    cluster.sync_until_converged(10).unwrap();

    let exported = cluster.peer(1).export_rocrate(&anonymous, &graph).unwrap();
    assert!(exported.contains("Cluster File"));

    #[cfg(feature = "search")]
    {
        cluster.reindex_search().unwrap();
        let hits = cluster
            .peer(1)
            .search(
                &anonymous,
                SearchRequest {
                    query: "cluster",
                    limit: 10,
                },
            )
            .unwrap();
        assert!(!hits.is_empty());
    }

    cluster.partition(0, 1);
    cluster.heal(0, 1);
}

#[test]
fn cluster_queries_fanout() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = CraqleCluster::new(2, dir.path()).unwrap();
    let writer = writer_auth();
    let anonymous = GrantAuthorizer::default();

    cluster
        .peer(0)
        .create_crate(
            &writer,
            CreateCrateRequest::new(
                GraphId::new("urn:test:peer0"),
                "Peer Zero Dataset",
                "Lives only on peer zero",
                "2025-01-01",
                Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
                GraphPolicy {
                    public: true,
                    permission_paths: vec!["/datasets/public/peer0".to_string()],
                },
            ),
        )
        .unwrap();
    cluster
        .peer(1)
        .create_crate(
            &writer,
            CreateCrateRequest::new(
                GraphId::new("urn:test:peer1"),
                "Peer One Dataset",
                "Lives only on peer one",
                "2025-01-01",
                Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
                GraphPolicy {
                    public: true,
                    permission_paths: vec!["/datasets/public/peer1".to_string()],
                },
            ),
        )
        .unwrap();

    let local_rows = match cluster
        .query_from_peer(
            0,
            &anonymous,
            "SELECT ?name WHERE { ?s schema:name ?name }",
            SimulationQueryOptions { local_only: true },
        )
        .unwrap()
    {
        QueryResults::Solutions(rows) => rows,
        other => panic!("expected solutions, got {other:?}"),
    };
    assert_eq!(local_rows.len(), 1);

    let federated_rows = match cluster
        .query_from_peer(
            0,
            &anonymous,
            "SELECT ?name WHERE { ?s schema:name ?name }",
            SimulationQueryOptions { local_only: false },
        )
        .unwrap()
    {
        QueryResults::Solutions(rows) => rows,
        other => panic!("expected solutions, got {other:?}"),
    };
    assert!(federated_rows.len() > local_rows.len());

    #[cfg(feature = "search")]
    {
        cluster.flush_search_updates().unwrap();
        let hits = cluster
            .search_from_peer(
                0,
                &anonymous,
                "peer",
                10,
                SimulationQueryOptions { local_only: false },
            )
            .unwrap();
        assert!(hits.iter().any(|hit| hit.graph_id == "urn:test:peer1"));
    }
}

#[test]
fn federated_queries_authorize() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = CraqleCluster::new(2, dir.path()).unwrap();
    let writer = writer_auth();
    let anonymous = GrantAuthorizer::default();

    cluster
        .peer(0)
        .create_crate(
            &writer,
            CreateCrateRequest::new(
                GraphId::new("urn:test:federated-public"),
                "Public Federated Dataset",
                "Visible everywhere",
                "2025-01-01",
                Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
                GraphPolicy {
                    public: true,
                    permission_paths: vec!["/datasets/public/federated".to_string()],
                },
            ),
        )
        .unwrap();
    cluster
        .peer(1)
        .create_crate(
            &writer,
            CreateCrateRequest::new(
                GraphId::new("urn:test:federated-private"),
                "Private Federated Dataset",
                "Must not leak through remote fanout",
                "2025-01-01",
                Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
                GraphPolicy {
                    public: false,
                    permission_paths: vec!["/datasets/private/federated".to_string()],
                },
            ),
        )
        .unwrap();

    let rows = match cluster
        .query_from_peer(
            0,
            &anonymous,
            "SELECT ?name WHERE { ?s schema:name ?name }",
            SimulationQueryOptions { local_only: false },
        )
        .unwrap()
    {
        QueryResults::Solutions(rows) => rows,
        other => panic!("expected solutions, got {other:?}"),
    };

    let names: Vec<String> = rows
        .iter()
        .map(|row| row.get("name").unwrap().0.clone())
        .collect();
    assert!(
        names
            .iter()
            .any(|name| name.contains("Public Federated Dataset"))
    );
    assert!(
        !names
            .iter()
            .any(|name| name.contains("Private Federated Dataset"))
    );

    #[cfg(feature = "search")]
    {
        cluster.flush_search_updates().unwrap();
        let hits = cluster
            .search_from_peer(
                0,
                &anonymous,
                "federated",
                10,
                SimulationQueryOptions { local_only: false },
            )
            .unwrap();
        assert!(
            hits.iter()
                .any(|hit| hit.graph_id == "urn:test:federated-public")
        );
        assert!(
            !hits
                .iter()
                .any(|hit| hit.graph_id == "urn:test:federated-private")
        );
    }
}

#[test]
fn imports_nested_objects() {
    let dir = tempfile::tempdir().unwrap();
    let node = CraqleNode::open(dir.path()).unwrap();
    let graph = GraphId::new("urn:test:inline-object");
    let writer = writer_auth();

    node.create_crate(
        &writer,
        CreateCrateRequest::new(
            graph.clone(),
            "Inline Object Test",
            "Used to validate RO-Crate import semantics",
            "2025-01-01",
            Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            GraphPolicy {
                public: true,
                permission_paths: vec!["/datasets/public/inline-object".to_string()],
            },
        ),
    )
    .unwrap();

    let document = format!(
        r#"
    {{
      "@context": "https://w3id.org/ro/crate/1.2/context",
      "@graph": [
        {{
          "@id": "ro-crate-metadata.json",
          "@type": "CreativeWork",
          "conformsTo": {{"@id": "https://w3id.org/ro/crate/1.2"}},
          "about": {{"@id": "{}"}}
        }},
        {{
          "@id": "{}",
          "@type": "Dataset",
          "name": "Inline Object Test",
          "description": "Nested entities are supported",
          "datePublished": "2025-01-01",
          "license": {{"@id": "https://creativecommons.org/licenses/by/4.0/"}},
          "creator": {{
            "@type": "Person",
            "name": "Nested Person"
          }}
        }}
      ]
    }}
    "#,
        graph.as_str(),
        graph.as_str()
    );

    node.apply_rocrate_document(&writer, graph.clone(), &document)
        .unwrap();
    let exported = node.export_rocrate(&writer, &graph).unwrap();
    assert!(exported.contains("Nested Person"));
    assert!(exported.contains("creator"));
}

#[test]
fn rejects_unknown_properties() {
    let dir = tempfile::tempdir().unwrap();
    let node = CraqleNode::open(dir.path()).unwrap();
    let graph = GraphId::new("urn:test:unknown-property");
    let writer = writer_auth();

    node.create_crate(
        &writer,
        CreateCrateRequest::new(
            graph.clone(),
            "Unknown Property Test",
            "Reject unsupported compact properties",
            "2025-01-01",
            Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            GraphPolicy {
                public: true,
                permission_paths: vec!["/datasets/public/unknown-property".to_string()],
            },
        ),
    )
    .unwrap();

    let err = node
        .update_property(&writer, &graph, graph.as_str(), "foo:bar", None, "value")
        .unwrap_err();

    assert!(matches!(
        err,
        CraqleError::RoCrate(RoCrateError::UnsupportedTerm(term)) if term == "foo:bar"
    ));
}

#[test]
fn rejects_unknown_types() {
    let dir = tempfile::tempdir().unwrap();
    let node = CraqleNode::open(dir.path()).unwrap();
    let graph = GraphId::new("urn:test:unknown-type");
    let writer = writer_auth();

    node.create_crate(
        &writer,
        CreateCrateRequest::new(
            graph.clone(),
            "Unknown Type Test",
            "Reject unsupported compact type names",
            "2025-01-01",
            Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            GraphPolicy {
                public: true,
                permission_paths: vec!["/datasets/public/unknown-type".to_string()],
            },
        ),
    )
    .unwrap();

    let err = node
        .add_data_entity(&writer, &graph, "data/file.txt", "foo:Thing", "Bad Type")
        .unwrap_err();

    assert!(matches!(
        err,
        CraqleError::RoCrate(RoCrateError::UnsupportedTerm(term)) if term == "foo:Thing"
    ));
}

#[test]
fn preview_canonicalizes_changes() {
    let dir = tempfile::tempdir().unwrap();
    let node = CraqleNode::open(dir.path()).unwrap();
    let graph = GraphId::new("urn:test:preview-rocrate");
    let writer = writer_auth();

    node.create_crate(
        &writer,
        CreateCrateRequest::new(
            graph.clone(),
            "Preview Dataset",
            "Original description",
            "2025-01-01",
            Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
            GraphPolicy {
                public: true,
                permission_paths: vec!["/datasets/public/preview-rocrate".to_string()],
            },
        ),
    )
    .unwrap();

    let updated = format!(
        r#"
    {{
      "@context": "https://w3id.org/ro/crate/1.2/context",
      "@graph": [
        {{
          "@id": "ro-crate-metadata.json",
          "@type": "CreativeWork",
          "conformsTo": {{"@id": "https://w3id.org/ro/crate/1.2"}},
          "about": {{"@id": "{}"}}
        }},
        {{
          "@id": "{}",
          "@type": "Dataset",
          "name": "Preview Dataset",
          "description": "Updated description",
          "datePublished": "2025-01-01",
          "license": {{"@id": "https://creativecommons.org/licenses/by/4.0/"}}
        }}
      ]
    }}
    "#,
        graph.as_str(),
        graph.as_str()
    );

    let changes = node
        .preview_rocrate_update(&writer, &graph, &updated)
        .unwrap();
    assert!(changes.iter().any(|change| {
        matches!(
            change,
            MaterializedQuadChange::Delete { object, .. } if object.0.contains("Original description")
        )
    }));
    assert!(changes.iter().any(|change| {
        matches!(
            change,
            MaterializedQuadChange::Insert { object, .. } if object.0.contains("Updated description")
        )
    }));
}

#[test]
fn creation_validation_pure() {
    let dir = tempfile::tempdir().unwrap();
    let irokle = irokle::Irokle::builder().build().unwrap();
    let node = CraqleNode::open_with_options(
        dir.path(),
        CraqleOptions::new().with_irokle(irokle.clone(), CraqleIrokleOptions::new()),
    )
    .unwrap();
    let graph = GraphId::new("urn:test:validate-create");

    let changes = node
        .validate_create_crate(
            &writer_auth(),
            CreateCrateRequest::new(
                graph.clone(),
                "Validated Dataset",
                "Validated without committing",
                "2025-01-01",
                Some("https://creativecommons.org/licenses/by/4.0/".to_string()),
                GraphPolicy {
                    public: true,
                    permission_paths: vec!["/datasets/public/validate-create".to_string()],
                },
            ),
        )
        .unwrap();

    assert!(!changes.is_empty());
    assert!(!node.contains_graph(&graph).unwrap());
    assert!(node.graphs().unwrap().is_empty());
    assert!(node.irokle_topic_id(&graph).unwrap().is_none());
    assert!(irokle.list_topics().unwrap().is_empty());
}

#[test]
fn policy_validation_pure() {
    let dir = tempfile::tempdir().unwrap();
    let irokle = irokle::Irokle::builder().build().unwrap();
    let node = CraqleNode::open_with_options(
        dir.path(),
        CraqleOptions::new().with_irokle(irokle.clone(), CraqleIrokleOptions::new()),
    )
    .unwrap();
    let graph = GraphId::new("urn:test:validate-rocrate");
    let policy = GraphPolicy {
        public: true,
        permission_paths: vec!["/datasets/public/validate-rocrate".to_string()],
    };
    let valid = format!(
        r#"{{
        "@context": "https://w3id.org/ro/crate/1.2/context",
        "@graph": [
            {{
                "@id": "ro-crate-metadata.json",
                "@type": "CreativeWork",
                "conformsTo": {{"@id": "https://w3id.org/ro/crate/1.2"}},
                "about": {{"@id": "{}"}}
            }},
            {{
                "@id": "{}",
                "@type": "Dataset",
                "name": "Validated RO-Crate",
                "description": "Validated without committing",
                "datePublished": "2025-01-01",
                "license": {{"@id": "https://creativecommons.org/licenses/by/4.0/"}}
            }}
        ]
    }}"#,
        graph.as_str(),
        graph.as_str()
    );

    let changes = node
        .validate_rocrate_document_checked_with_policy(
            &writer_auth(),
            graph.clone(),
            &valid,
            policy.clone(),
        )
        .unwrap();

    assert!(!changes.is_empty());
    assert!(!node.contains_graph(&graph).unwrap());
    assert!(node.graphs().unwrap().is_empty());
    assert!(node.irokle_topic_id(&graph).unwrap().is_none());
    assert!(irokle.list_topics().unwrap().is_empty());

    let invalid = format!(
        r#"{{
        "@context": "https://w3id.org/ro/crate/1.2/context",
        "@graph": [
            {{
                "@id": "ro-crate-metadata.json",
                "@type": "CreativeWork",
                "conformsTo": {{"@id": "https://w3id.org/ro/crate/1.2"}},
                "about": {{"@id": "{}"}}
            }},
            {{
                "@id": "{}",
                "@type": "Dataset",
                "description": "Missing required name",
                "datePublished": "2025-01-01",
                "license": {{"@id": "https://creativecommons.org/licenses/by/4.0/"}}
            }}
        ]
    }}"#,
        graph.as_str(),
        graph.as_str()
    );

    let err = node
        .validate_rocrate_document_checked_with_policy(
            &writer_auth(),
            graph.clone(),
            &invalid,
            policy,
        )
        .unwrap_err();

    assert!(matches!(
        err,
        CraqleError::RoCrate(RoCrateError::Update(UpdateError::ValidationFailed(violations)))
            if violations.iter().any(|violation|
                violation.code == "missing_required_property"
                    && violation.message.contains("schema:name")
            )
    ));
    assert!(!node.contains_graph(&graph).unwrap());
    assert!(node.graphs().unwrap().is_empty());
    assert!(node.irokle_topic_id(&graph).unwrap().is_none());
    assert!(irokle.list_topics().unwrap().is_empty());
}
