//! Checks changes that a caller commits together with rows of its own.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use commonstorage::{Database, DatabaseKind, Keyspace, KeyspaceOptions, WriteTransaction};

use crate::commit_tests::{
    Choices, SHARED_GRAPHS, answers, assert_same, author_batches, insert, shared_graph,
};
use crate::shared_tests::{each_database, open_database, open_node};
use crate::{
    ActorId, AllowAllAuthorizer, Batch, BatchWrite, CraqleErrorKind, CraqleNode,
    CraqleRequestDurability, CrateWrite, CreateCrateRequest, DenyAllAuthorizer, GraphId,
    GraphPolicy, PolicyWrite, QuadWrite, RoCrateVersion, RoCrateWrite, StagedChange,
};

const WAL: CraqleRequestDurability = CraqleRequestDurability::WalAlreadyDurable;
const DEADLINE: Duration = Duration::from_secs(60);

/// The rows that the owner of the database commits with its documents.
fn owner_rows(database: &Database) -> Keyspace {
    let rows = database.keyspace("owner", KeyspaceOptions::default());
    rows.unwrap()
}

fn policy(path: &str) -> GraphPolicy {
    GraphPolicy {
        public: true,
        permission_paths: vec![path.to_owned()],
    }
}

fn document(graph: &GraphId, name: &str) -> String {
    serde_json::json!({
        "@context": "https://w3id.org/ro/crate/1.2/context",
        "@graph": [
            {"@id": "ro-crate-metadata.json", "@type": "CreativeWork",
             "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"},
             "about": {"@id": graph.as_str()}},
            {"@id": graph.as_str(), "@type": "Dataset", "name": name,
             "description": "A staged document", "datePublished": "2026-12-23",
             "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"}}
        ]
    })
    .to_string()
}

fn merge(
    change: &mut StagedChange,
    tx: &mut WriteTransaction,
    batch: &Batch,
) -> crate::Result<bool> {
    let write = BatchWrite {
        batch,
        policy: Some(policy("/merged")),
        durability: WAL,
    };
    Ok(change.stage(tx).merge_batch(write)?.applied)
}

fn write_document(change: &mut StagedChange, tx: &mut WriteTransaction, names: (&GraphId, &str)) {
    let (graph, name) = names;
    let write = RoCrateWrite {
        graph: graph.clone(),
        jsonld: &document(graph, name),
        policy: policy("/document"),
        durability: WAL,
        actor: Some(ActorId::from_bytes([3; 32])),
        commit: None,
    };
    let mut writer = change.stage(tx);
    writer.apply_rocrate(&AllowAllAuthorizer, write).unwrap();
}

fn names_of(node: &CraqleNode, graph: &GraphId) -> Vec<String> {
    let graph = graph.as_str();
    answers(
        node,
        &format!(
            "SELECT ?n WHERE {{ GRAPH <{graph}> {{ <{graph}> <http://schema.org/name> ?n }} }}"
        ),
    )
}

/// Waits until nothing of an ended change is left in memory.
fn await_settled(node: &CraqleNode) {
    let started = Instant::now();
    while node.store.unsettled() != [0; 3] {
        assert!(
            started.elapsed() < DEADLINE,
            "left: {:?}",
            node.store.unsettled()
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn assert_whole(node: &CraqleNode) {
    node.wait_query_index().unwrap();
    let report = node.verify_query_indexes(true).unwrap();
    assert!(report.valid, "{report:?}");
}

/// Documents, policies and rows of the owner are there together or not at all, nobody sees them
/// before the commit, and they are what the functions of the node write by themselves.
#[test]
fn change_commits_whole() {
    each_database(|folder, kind| {
        let database = open_database(folder, kind);
        let rows = owner_rows(&database);
        let [node, single] =
            ["staged/", "single/"].map(|prefix| open_node(&database, prefix).unwrap());
        let [created, merged, replaced, removed] = ["created", "merged", "replaced", "removed"]
            .map(|name| GraphId::new(&format!("https://example.org/{name}/")));
        let received = Batch {
            graph: merged.clone(),
            ..author_batches(1, 1).remove(0)
        };
        let request = || CrateWrite {
            request: CreateCrateRequest::new(
                created.clone(),
                "Created",
                "A staged crate",
                "2026-12-23",
                None,
                policy("/created"),
            ),
            version: RoCrateVersion::default(),
            durability: CraqleRequestDurability::Durable,
            actor: None,
        };
        for node in [&node, &single] {
            for graph in [&replaced, &removed] {
                let change = insert(graph, ["urn:test:old", "urn:test:is", "urn:test:there"]);
                node.apply_changes(&AllowAllAuthorizer, graph, vec![change])
                    .unwrap();
            }
        }
        let graphs = [&created, &merged, &replaced, &removed];
        let before = graphs.map(|graph| node.graph_fingerprint(graph).unwrap());
        let run = |commit: bool| {
            let named = graphs.map(GraphId::clone);
            let mut change = node.begin_change(named).unwrap();
            let mut tx = database.transaction().unwrap();
            tx.insert(&rows, "document", "row");
            let mut writer = change.stage(&mut tx);
            writer.create_crate(&AllowAllAuthorizer, request()).unwrap();
            let write = QuadWrite {
                graph: &replaced,
                changes: vec![insert(
                    &replaced,
                    ["urn:test:new", "urn:test:is", "urn:test:there"],
                )],
                durability: WAL,
                actor: None,
            };
            writer.apply_changes(&AllowAllAuthorizer, write).unwrap();
            let write = PolicyWrite {
                graph: &replaced,
                policy: policy("/replaced"),
                durability: WAL,
            };
            writer.set_policy(&AllowAllAuthorizer, write).unwrap();
            writer.delete_graph(&AllowAllAuthorizer, &removed).unwrap();
            assert!(merge(&mut change, &mut tx, &received).unwrap());
            let seen = graphs.map(|graph| node.graph_fingerprint(graph).unwrap());
            assert_eq!(seen, before, "seen before the commit");
            assert_eq!(change.durability(), node.store.persist_mode());
            if commit {
                tx.commit().unwrap();
                change.publish().follow_up().unwrap();
            }
        };
        run(false);
        await_settled(&node);
        assert_eq!(
            graphs.map(|graph| node.graph_fingerprint(graph).unwrap()),
            before
        );
        assert!(rows.get("document").unwrap().is_none());
        assert_whole(&node);

        run(true);
        assert!(rows.get("document").unwrap().is_some());
        single
            .create_crate_with_options(
                &AllowAllAuthorizer,
                request().request,
                crate::CreateCrateOptions::default(),
            )
            .unwrap();
        let change = insert(&replaced, ["urn:test:new", "urn:test:is", "urn:test:there"]);
        single
            .apply_changes(&AllowAllAuthorizer, &replaced, vec![change])
            .unwrap();
        single
            .set_graph_policy(&AllowAllAuthorizer, &replaced, policy("/replaced"))
            .unwrap();
        single.delete_graph(&AllowAllAuthorizer, &removed).unwrap();
        single
            .merge_batch_with(BatchWrite {
                batch: &received,
                policy: Some(policy("/merged")),
                durability: WAL,
            })
            .unwrap();
        for graph in graphs {
            assert_eq!(
                node.graph_snapshot(graph).unwrap(),
                single.graph_snapshot(graph).unwrap()
            );
            assert_eq!(
                node.graph_policy(graph).unwrap(),
                single.graph_policy(graph).unwrap()
            );
            assert_eq!(
                node.graph_diagnostics(graph).unwrap(),
                single.graph_diagnostics(graph).unwrap()
            );
        }
        assert!(!node.contains_graph(&removed).unwrap());
        assert_whole(&node);
        await_settled(&node);
    });
}

/// Several writes of one graph see each other in their transaction, and a write that is refused
/// leaves the others alone.
#[test]
fn writes_build_up() {
    let database = Database::memory();
    let node = open_node(&database, "graphs/").unwrap();
    let graph = GraphId::new("https://example.org/built/");
    let mut change = node.begin_change([graph.clone()]).unwrap();
    let mut tx = database.transaction().unwrap();
    for name in ["First", "Second", "Third"] {
        write_document(&mut change, &mut tx, (&graph, name));
    }
    let write = PolicyWrite {
        graph: &graph,
        policy: policy("/denied"),
        durability: WAL,
    };
    let denied = change.stage(&mut tx).set_policy(&DenyAllAuthorizer, write);
    assert_eq!(denied.unwrap_err().kind(), CraqleErrorKind::Unauthorized);
    let unnamed = GraphId::new("https://example.org/unnamed/");
    let write = PolicyWrite {
        graph: &unnamed,
        policy: policy("/unnamed"),
        durability: WAL,
    };
    let unnamed = change.stage(&mut tx).set_policy(&AllowAllAuthorizer, write);
    assert_eq!(unnamed.unwrap_err().kind(), CraqleErrorKind::InvalidInput);
    tx.commit().unwrap();
    change.publish().follow_up().unwrap();
    assert_eq!(names_of(&node, &graph).len(), 1);
    assert!(names_of(&node, &graph)[0].contains("Third"));
    assert_eq!(node.graph_policy(&graph).unwrap(), policy("/document"));
    let clock = node.vector_clock(&graph).unwrap();
    assert_eq!(clock.0.values().copied().collect::<Vec<_>>(), [3]);
    assert_whole(&node);
}

/// A change waits for the one that has its graph. One that was decided on an older state does not
/// commit, so no dot is used twice.
#[test]
fn stale_change_refused() {
    each_database(|folder, kind| {
        let database = open_database(folder, kind);
        let node = open_node(&database, "graphs/").unwrap();
        let graph = GraphId::new("https://example.org/contested/");
        let ended = AtomicBool::new(false);
        let mut first = node.begin_change([graph.clone()]).unwrap();
        let mut stale = database.transaction().unwrap();
        let mut tx = database.transaction().unwrap();
        write_document(&mut first, &mut tx, (&graph, "First"));
        std::thread::scope(|scope| {
            let second = scope.spawn(|| {
                let change = node.begin_change([graph.clone()]).unwrap();
                assert!(ended.load(Ordering::SeqCst), "two changes had one graph");
                change
            });
            // Other graphs do not wait.
            let other = insert(&shared_graph(0), ["urn:test:a", "urn:test:b", "urn:test:c"]);
            node.apply_changes(&AllowAllAuthorizer, &shared_graph(0), vec![other])
                .unwrap();
            tx.commit().unwrap();
            ended.store(true, Ordering::SeqCst);
            let _ = first.publish();
            let mut second = second.join().unwrap();
            write_document(&mut second, &mut stale, (&graph, "Second"));
            let refused = stale.commit().unwrap_err();
            assert!(refused.is_conflict(), "{refused}");
            second.refuse(&refused);
        });
        let mut second = node.begin_change([graph.clone()]).unwrap();
        let mut tx = database.transaction().unwrap();
        write_document(&mut second, &mut tx, (&graph, "Second"));
        tx.commit().unwrap();
        let _ = second.publish();
        assert!(names_of(&node, &graph)[0].contains("Second"));
        let snapshot = node.graph_snapshot(&graph).unwrap();
        assert_eq!(snapshot.clock.0.values().copied().collect::<Vec<_>>(), [2]);
        assert_whole(&node);
    });
}

/// After a commit and before its publication, and also in another order than the commits, readers
/// see what is committed.
#[test]
fn publish_order_free() {
    let database = Database::memory();
    let node = open_node(&database, "graphs/").unwrap();
    let graphs: Vec<GraphId> = (0..4)
        .map(|index| GraphId::new(&format!("https://example.org/ordered/{index}/")))
        .collect();
    for round in 0..3 {
        let name = format!("Round {round}");
        let mut changes = Vec::new();
        for graph in &graphs {
            // Caches of the state before are filled.
            let _ = node.export_rocrate(&AllowAllAuthorizer, graph);
            let mut change = node.begin_change([graph.clone()]).unwrap();
            let mut tx = database.transaction().unwrap();
            write_document(&mut change, &mut tx, (graph, &name));
            tx.commit().unwrap();
            changes.push(change);
        }
        let check = || {
            for graph in &graphs {
                let exported = node.export_rocrate(&AllowAllAuthorizer, graph).unwrap();
                assert!(exported.contains(&name), "{exported}");
                assert!(names_of(&node, graph)[0].contains(&name));
            }
        };
        check();
        while let Some(change) = changes.pop() {
            let _ = change.publish();
            check();
        }
        await_settled(&node);
        assert_whole(&node);
    }
}

/// A refused change gives its graph back at once and leaves no trace.
#[test]
fn refused_change_frees() {
    let database = Database::memory();
    let node = open_node(&database, "graphs/").unwrap();
    let rows = owner_rows(&database);
    let graph = GraphId::new("https://example.org/refused/");
    node.store.pause_index_worker(true);
    let names = database.keyspace_names().unwrap();
    let stored = || {
        let space = |name: &String| {
            let space = database.keyspace(name, KeyspaceOptions::default());
            space.unwrap().iter().count()
        };
        names.iter().map(space).collect::<Vec<_>>()
    };
    rows.insert("own", "row").unwrap();
    let before = stored();
    let mut change = node.begin_change([graph.clone()]).unwrap();
    let mut tx = database.transaction().unwrap();
    assert!(
        commonstorage::Readable::get(&tx, &rows, "own")
            .unwrap()
            .is_some()
    );
    write_document(&mut change, &mut tx, (&graph, "Refused"));
    assert_ne!(node.store.unsettled(), [0; 3]);
    rows.insert("own", "changed").unwrap();
    let refused = tx.commit().unwrap_err();
    assert!(refused.is_conflict());
    change.refuse(&refused);
    assert_eq!(node.store.unsettled(), [0; 3]);
    assert_eq!(stored(), before);
    node.store.pause_index_worker(false);
    drop(node.begin_change([graph.clone()]).unwrap());
}

/// Nobody tells what became of a dropped change. If it was committed, the worker finds it. If not,
/// its transaction never commits later, and the memory is in use again without a restart.
#[test]
fn dropped_change_settles() {
    each_database(|folder, kind| {
        let database = open_database(folder, kind);
        let node = open_node(&database, "graphs/").unwrap();
        for committed in [true, false] {
            let graph = GraphId::new(&format!("https://example.org/dropped/{committed}/"));
            let mut change = node.begin_change([graph.clone()]).unwrap();
            let mut tx = database.transaction().unwrap();
            write_document(&mut change, &mut tx, (&graph, "Dropped"));
            if committed {
                tx.commit().unwrap();
                drop(change);
                assert!(names_of(&node, &graph)[0].contains("Dropped"));
                await_settled(&node);
            } else {
                drop(change);
                await_settled(&node);
                let refused = tx.commit().unwrap_err();
                assert!(refused.is_conflict(), "{refused}");
            }
            assert_eq!(node.contains_graph(&graph).unwrap(), committed);
            assert_whole(&node);
            // The graph takes new changes, with dots after those that were committed.
            let mut change = node.begin_change([graph.clone()]).unwrap();
            let mut tx = database.transaction().unwrap();
            write_document(&mut change, &mut tx, (&graph, "Next"));
            tx.commit().unwrap();
            let _ = change.publish();
            assert!(names_of(&node, &graph)[0].contains("Next"));
            let clock = node.vector_clock(&graph).unwrap();
            let last = clock.0.values().copied().collect::<Vec<_>>();
            assert_eq!(last, [1 + u64::from(committed)]);
        }
    });
}

/// Terms of a change that came to nothing are not taken for stored ones.
#[test]
fn dropped_terms_absent() {
    let folder = tempfile::tempdir().unwrap();
    let kind = DatabaseKind::default();
    let graphs = ["dropped", "kept"].map(|name| GraphId::new(&format!("urn:test:{name}")));
    let batches = graphs.clone().map(|graph| Batch {
        graph,
        ..author_batches(1, 1).remove(0)
    });
    {
        let database = open_database(folder.path(), kind);
        let node = open_node(&database, "graphs/").unwrap();
        let mut change = node.begin_change([graphs[0].clone()]).unwrap();
        let mut tx = database.transaction().unwrap();
        assert!(merge(&mut change, &mut tx, &batches[0]).unwrap());
        // A second write reads the terms of the first one.
        assert!(!merge(&mut change, &mut tx, &batches[0]).unwrap());
        drop((change, tx));
        assert!(node.merge_batch(&batches[1]).unwrap().applied);
    }
    let database = open_database(folder.path(), kind);
    let node = open_node(&database, "graphs/").unwrap();
    let snapshot = node.graph_snapshot(&graphs[1]).unwrap();
    assert!(!snapshot.quads.is_empty());
    assert!(!node.contains_graph(&graphs[0]).unwrap());
}

/// A stage that panics or fails halfway leaves a transaction that cannot be committed.
#[test]
fn broken_stage_spoils() {
    let database = Database::memory();
    let node = open_node(&database, "graphs/").unwrap();
    let rows = owner_rows(&database);
    let graph = GraphId::new("https://example.org/broken/");
    for panics in [false, true] {
        let mut change = node.begin_change([graph.clone()]).unwrap();
        let mut tx = database.transaction().unwrap();
        tx.insert(&rows, "own", "row");
        write_document(&mut change, &mut tx, (&graph, "Whole"));
        let broken = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let store = node.store.clone();
            change.part().lend((&store, &mut tx), |view| {
                let mut batch = view.new_batch();
                view.stage_graph(&mut batch, &graph).unwrap();
                view.enqueue_fts_reindex(&mut batch, crate::store::TermId(1))?;
                view.commit(batch)?;
                assert!(!panics, "a stage that panics");
                Err::<(), _>(crate::store::StoreError::ReceiptConflict)
            })
        }));
        assert_eq!(broken.is_err(), panics);
        let refused = tx.commit().unwrap_err();
        assert!(refused.is_unapplied(), "{refused}");
        drop(change);
        assert_eq!(node.store.unsettled(), [0; 3]);
        assert!(rows.get("own").unwrap().is_none());
        assert!(!node.contains_graph(&graph).unwrap());
    }
}
