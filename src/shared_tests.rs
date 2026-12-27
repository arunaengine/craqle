//! Checks nodes that keep their rows in a database of somebody else.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::path::Path;

use commonstorage::{Database, DatabaseKind, KeyspaceOptions, OpenOptions};

use crate::store::StoreError;
use crate::{
    ActorId, AllowAllAuthorizer, CraqleError, CraqleErrorKind, CraqleNode, CraqleOptions,
    EncodedTerm, GraphId, GraphPolicy, MaterializedQuadChange, QueryResults, SearchStorage,
    SharedStore,
};

/// Runs `check` on an empty database of every kind that this build has and that keeps its rows.
pub(crate) fn each_database(check: impl Fn(&Path, DatabaseKind)) {
    let kinds = [
        DatabaseKind::Fjall,
        #[cfg(feature = "sqlite")]
        DatabaseKind::Sqlite,
    ];
    for kind in kinds {
        let folder = tempfile::tempdir().unwrap();
        check(folder.path(), kind);
    }
}

pub(crate) fn open_database(folder: &Path, kind: DatabaseKind) -> Database {
    Database::open(kind, folder.join("database"), OpenOptions::default()).unwrap()
}

pub(crate) fn open_node(database: &Database, prefix: &str) -> crate::Result<CraqleNode> {
    let shared = SharedStore {
        database: database.clone(),
        prefix,
        search_folder: Path::new("unused"),
    };
    let options = CraqleOptions::new()
        .with_actor(ActorId::from_bytes([7; 32]))
        .with_search_storage(SearchStorage::Memory);
    CraqleNode::open_shared(shared, options)
}

fn insert(graph: &GraphId, subject: &str) -> MaterializedQuadChange {
    let [subject, predicate, object] = [subject, "urn:test:predicate", "urn:test:object"]
        .map(|term| EncodedTerm(format!("<{term}>")));
    MaterializedQuadChange::Insert {
        graph: graph.clone(),
        subject,
        predicate,
        object,
    }
}

fn subject_count(node: &CraqleNode) -> usize {
    let sparql = "SELECT ?s WHERE { ?s <urn:test:predicate> ?o }";
    match node.query(&AllowAllAuthorizer, sparql).unwrap() {
        QueryResults::Solutions(rows) => rows.len(),
        other => panic!("expected rows: {other:?}"),
    }
}

/// Two nodes and the owner share a database without seeing rows of each other, also after it was
/// opened again.
#[test]
fn prefixes_part_nodes() {
    each_database(|folder, kind| {
        let graph = GraphId::new("urn:test:graph");
        let policy = GraphPolicy {
            public: true,
            permission_paths: vec!["/test".to_owned()],
        };
        let write = |node: &CraqleNode, subjects: &[&str]| {
            let changes = subjects.iter().map(|subject| insert(&graph, subject));
            node.apply_changes(&AllowAllAuthorizer, &graph, changes.collect())
                .unwrap();
        };
        {
            let database = open_database(folder, kind);
            let rows = database.keyspace("terms", KeyspaceOptions::default());
            rows.unwrap().insert("own", "row").unwrap();
            let [first, second] =
                ["first/", "second/"].map(|prefix| open_node(&database, prefix).unwrap());
            write(&first, &["urn:test:a"]);
            write(&second, &["urn:test:a", "urn:test:b"]);
            second
                .set_graph_policy(&AllowAllAuthorizer, &graph, policy.clone())
                .unwrap();
        }
        let database = open_database(folder, kind);
        for name in database.keyspace_names().unwrap() {
            let known = ["first/", "second/"]
                .iter()
                .any(|own| name.starts_with(own));
            assert!(known || name == "terms", "{name} has no prefix");
        }
        let [first, second] =
            ["first/", "second/"].map(|prefix| open_node(&database, prefix).unwrap());
        assert_eq!([&first, &second].map(subject_count), [1, 2]);
        assert_eq!(first.graph_policy(&graph).unwrap(), GraphPolicy::default());
        assert_eq!(second.graph_policy(&graph).unwrap(), policy);
        for node in [&first, &second] {
            assert!(node.verify_query_indexes(true).unwrap().valid);
        }
        let rows = database.keyspace("terms", KeyspaceOptions::default());
        assert_eq!(rows.unwrap().iter().count(), 1);
    });
}

/// The files of the search index lie in the folder that was named for them.
#[cfg(feature = "search")]
#[test]
fn search_folder_separate() {
    let folder = tempfile::tempdir().unwrap();
    let search = folder.path().join("search");
    let database = Database::memory();
    let open = || {
        let shared = SharedStore {
            database: database.clone(),
            prefix: "graphs/",
            search_folder: &search,
        };
        CraqleNode::open_shared(shared, CraqleOptions::new()).unwrap()
    };
    let graph = GraphId::new("urn:test:searched");
    let text = MaterializedQuadChange::Insert {
        graph: graph.clone(),
        subject: EncodedTerm("<urn:test:subject>".to_owned()),
        predicate: EncodedTerm("<http://schema.org/name>".to_owned()),
        object: EncodedTerm("\"needle\"".to_owned()),
    };
    let node = open();
    node.apply_changes(&AllowAllAuthorizer, &graph, vec![text])
        .unwrap();
    node.flush_search_updates().unwrap();
    drop(node);
    assert!(search.read_dir().unwrap().next().is_some());
    let request = crate::SearchRequest {
        query: "needle",
        limit: 10,
    };
    let hits = open().search(&AllowAllAuthorizer, request).unwrap();
    assert_eq!(hits.len(), 1);
}

/// Locks and numbers belong to one node, so nobody opens a second one on the same rows. A
/// database that finds no conflicts is refused as well.
#[test]
fn rows_open_once() {
    let database = Database::memory();
    let first = open_node(&database, "graphs/").unwrap();
    let Err(second) = open_node(&database, "graphs/") else {
        panic!("two nodes share the same rows");
    };
    assert!(matches!(
        &second,
        CraqleError::Store(StoreError::AlreadyOpen(prefix)) if prefix == "graphs/"
    ));
    assert_eq!(second.kind(), CraqleErrorKind::Conflict);
    open_node(&database, "others/").unwrap();
    drop(first);
    open_node(&database, "graphs/").unwrap();

    let folder = tempfile::tempdir().unwrap();
    let options = OpenOptions::default().transactions(false);
    let database = Database::open(DatabaseKind::Fjall, folder.path(), options).unwrap();
    assert!(open_node(&database, "graphs/").is_err());
}
