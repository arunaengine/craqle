//! Checks changes that a caller commits together with rows of its own.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use commonstorage::{Database, DatabaseKind, Keyspace, KeyspaceOptions, WriteTransaction};

use crate::commit_tests::{
    Choices, SHARED_GRAPHS, answers, assert_same, author_batches, insert, shared_graph, stop_search,
};
use crate::shared_tests::{each_database, open_database, open_node};
use crate::store::StoreError;
use crate::{
    ActorId, AllowAllAuthorizer, Batch, BatchWrite, CraqleError, CraqleErrorKind, CraqleNode,
    CraqleRequestDurability, CrateWrite, CreateCrateRequest, DenyAllAuthorizer, EncodedTerm,
    GraphId, GraphPolicy, MaterializedQuadChange, PersistenceOutcome, PolicyWrite, QuadOp,
    QuadWrite, RoCrateVersion, RoCrateWrite, StagedChange, UpdateError, VectorClock,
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

pub(crate) fn document(graph: &GraphId, name: &str) -> String {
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

/// A create that was accepted before is built from the log of its caller, whatever the rules for its
/// date are by now, also a second time. A new one is refused.
#[test]
fn old_creates_built() {
    each_database(|folder, kind| {
        let database = open_database(folder, kind);
        let node = open_node(&database, "old/").unwrap();
        let [alone, staged] =
            ["alone", "staged"].map(|name| GraphId::new(&format!("https://example.org/{name}/")));
        let create = |graph: &GraphId, durability| {
            let write = CrateWrite {
                request: CreateCrateRequest::new(
                    graph.clone(),
                    "Old",
                    "A crate with the year alone",
                    "2024",
                    None,
                    policy("/old"),
                ),
                version: RoCrateVersion::default(),
                durability,
                actor: None,
            };
            if *graph == alone {
                return node.create_crate_with_durability(
                    &AllowAllAuthorizer,
                    write.request,
                    durability,
                );
            }
            let mut change = node.begin_change([graph.clone()]).unwrap();
            let mut tx = database.transaction().unwrap();
            let batch = change
                .stage(&mut tx)
                .create_crate(&AllowAllAuthorizer, write)?;
            tx.commit().unwrap();
            change.publish().follow_up().unwrap();
            Ok(batch)
        };
        for graph in [&alone, &staged] {
            let refused = create(graph, CraqleRequestDurability::Durable).unwrap_err();
            assert!(refused.to_string().contains("invalid_date_published"));
            assert!(!node.contains_graph(graph).unwrap());
            assert!(!create(graph, WAL).unwrap().ops.is_empty());
            assert!(create(graph, WAL).unwrap().ops.is_empty());
            let refused = create(graph, CraqleRequestDurability::Durable).unwrap_err();
            assert!(refused.to_string().contains("invalid_date_published"));
            let stored = node.graph_snapshot(graph).unwrap();
            assert!(format!("{stored:?}").contains("2024"));
        }
        await_settled(&node);
    });
}

/// A raw document that was accepted before is built from the log of its caller, whatever the rules
/// for its date and its version are by now. A new one is refused, and so is each other fault.
#[test]
fn old_documents_built() {
    let dir = tempfile::tempdir().unwrap();
    let node = CraqleNode::open(dir.path()).unwrap();
    let version = |number: &str| format!("https://w3id.org/ro/crate/{number}");
    let changed = |name: &str, change: &dyn Fn(&mut serde_json::Value)| {
        let graph = GraphId::new(&format!("https://example.org/{name}/"));
        let mut text = serde_json::from_str(&document(&graph, "Old document")).unwrap();
        change(&mut text);
        (graph, text.to_string())
    };
    let old = [
        changed("year", &|text| {
            text["@graph"][1]["datePublished"] = "2024".into()
        }),
        changed("number", &|text| {
            text["@graph"][1]["datePublished"] = 2024.into()
        }),
        changed("context", &|text| {
            text["@context"] = version("1.1/context").into()
        }),
        changed("descriptor", &|text| {
            text["@graph"][0]["conformsTo"]["@id"] = version("1.1").into();
        }),
    ];
    let refused_always = [
        changed("list", &|text| *text = serde_json::json!([])),
        changed("root", &|text| text["@graph"][1]["@type"] = "Person".into()),
        changed("untitled", &|text| {
            text["@graph"][1].as_object_mut().unwrap().remove("name");
        }),
        changed("dates", &|text| {
            text["@graph"][1]["datePublished"] = serde_json::json!(["2024", "2025"]);
        }),
        changed("unlisted", &|text| {
            let file = serde_json::json!({"@id": "a.txt", "@type": "File", "name": "A"});
            text["@graph"].as_array_mut().unwrap().push(file);
        }),
        changed("missing", &|text| {
            text.as_object_mut().unwrap().remove("@context");
        }),
        changed("foreign", &|text| {
            text["@context"] = "https://schema.org/".into()
        }),
        changed("later", &|text| {
            text["@context"] = version("9.9/context").into()
        }),
        changed("unknown", &|text| {
            text["@graph"][0]["conformsTo"]["@id"] = version("9.9").into();
        }),
    ];
    let build = |graph: &GraphId, jsonld: &str, durability| {
        let write = RoCrateWrite {
            graph: graph.clone(),
            jsonld,
            policy: policy("/old"),
            durability,
            actor: None,
            commit: None,
        };
        node.apply_rocrate_with(&AllowAllAuthorizer, write)
    };
    let assert_refused = |graph: &GraphId, jsonld: &str| {
        build(graph, jsonld, CraqleRequestDurability::Durable).unwrap_err();
        node.apply_rocrate_document(&AllowAllAuthorizer, graph.clone(), jsonld)
            .unwrap_err();
        node.validate_rocrate_document_checked_with_policy(
            &AllowAllAuthorizer,
            graph.clone(),
            jsonld,
            policy("/old"),
        )
        .unwrap_err();
    };
    for (graph, jsonld) in &old {
        assert_refused(graph, jsonld);
        assert!(!node.contains_graph(graph).unwrap());
        assert!(
            !build(graph, jsonld, WAL).unwrap().ops.is_empty(),
            "{graph}"
        );
        assert!(build(graph, jsonld, WAL).unwrap().ops.is_empty(), "{graph}");
        assert_refused(graph, jsonld);
        node.export_rocrate(&AllowAllAuthorizer, graph).unwrap();
    }
    for (graph, jsonld) in &refused_always {
        assert_refused(graph, jsonld);
        build(graph, jsonld, WAL).unwrap_err();
        assert!(!node.contains_graph(graph).unwrap(), "{graph}");
    }
}

/// A change reads its own documents as the node does after the commit, so that a row made from
/// them can be part of that commit. A refused one leaves nothing of them.
#[test]
fn change_reads_itself() {
    each_database(|folder, kind| {
        let database = open_database(folder, kind);
        let rows = owner_rows(&database);
        let node = open_node(&database, "staged/").unwrap();
        let auth = &AllowAllAuthorizer;
        let [written, merged] =
            ["written", "merged"].map(|name| GraphId::new(&format!("https://example.org/{name}/")));
        for (round, commits) in [(1, false), (1, true), (2, true)] {
            let named = [written.clone(), merged.clone()];
            let mut change = node.begin_change(named).unwrap();
            let mut tx = database.transaction().unwrap();
            let title = format!("Round {round}");
            write_document(&mut change, &mut tx, (&written, &title));
            let actor = ActorId::from_bytes([4; 32]);
            let mut base_clock = VectorClock::new();
            if round > 1 {
                base_clock.advance(actor, round - 1);
            }
            let changes = vec![insert(&merged, ["urn:s", "urn:p", &format!("\"{title}\"")])];
            let time = chrono::Utc::now();
            let received =
                Batch::from_changes(merged.clone(), actor, round, base_clock, changes, time)
                    .unwrap();
            assert!(merge(&mut change, &mut tx, &received).unwrap());
            let mut writer = change.stage(&mut tx);
            let denied = writer.export_rocrate(&DenyAllAuthorizer, &written);
            assert_eq!(denied.unwrap_err().kind(), CraqleErrorKind::Unauthorized);
            let jsonld = writer.export_rocrate(auth, &written).unwrap();
            let summary = writer.export_summary(auth, &written).unwrap();
            assert!(jsonld.contains(&title) && summary.contains(&title));
            let states = [&written, &merged].map(|graph| writer.graph_state(graph).unwrap());
            let quads = writer.graph_snapshot(&merged).unwrap();
            tx.insert(&rows, "summary", summary.as_bytes());
            assert_ne!(node.vector_clock(&written).unwrap(), states[0].clock);
            if !commits {
                drop(tx);
                drop(change);
                await_settled(&node);
                assert!(!node.contains_graph(&written).unwrap());
                continue;
            }
            tx.commit().unwrap();
            let _ = change.publish();
            assert_eq!(node.export_rocrate(auth, &written).unwrap(), jsonld);
            let exported = node.export_rocrate_summary(auth, &written).unwrap();
            assert_eq!(exported, summary);
            assert_eq!(
                rows.get("summary").unwrap().as_deref(),
                Some(summary.as_bytes())
            );
            assert_eq!(node.graph_snapshot(&merged).unwrap(), quads);
            for (graph, state) in [&written, &merged].into_iter().zip(states) {
                assert!(state.exists);
                assert_eq!(node.vector_clock(graph).unwrap(), state.clock);
                assert_eq!(node.graph_policy(graph).unwrap(), state.policy);
                assert_eq!(node.graph_diagnostics(graph).unwrap(), state.diagnostics);
            }
        }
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
    // The rules know the document although only this transaction holds it.
    let gone = QuadWrite {
        graph: &graph,
        changes: vec![MaterializedQuadChange::Delete {
            graph: graph.clone(),
            subject: EncodedTerm::from_named_node(&graph.0),
            predicate: EncodedTerm("<http://schema.org/name>".to_owned()),
            object: EncodedTerm("\"Third\"".to_owned()),
        }],
        durability: WAL,
        actor: None,
    };
    let gone = change
        .stage(&mut tx)
        .apply_changes(&AllowAllAuthorizer, gone);
    assert!(
        matches!(
            &gone,
            Err(CraqleError::Update(UpdateError::ValidationFailed(_)))
        ),
        "{gone:?}"
    );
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

/// Rows that were cached before a change are out of reach once it is published. A view of a change
/// on an older state neither uses newer cached rows nor leaves its own there.
#[test]
fn caches_follow_publish() {
    let database = Database::memory();
    let node = open_node(&database, "graphs/").unwrap();
    // A pass of the worker drops cached rows too, which would hide a stale one.
    stop_search(&node);
    node.store.pause_index_worker(true);
    let graph = GraphId::new("https://example.org/cached/");
    let id = crate::store::hash_term(&EncodedTerm::from_named_node(&graph.0));
    let write = |tx: &mut WriteTransaction, name: &str| {
        let mut change = node.begin_change([graph.clone()]).unwrap();
        write_document(&mut change, tx, (&graph, name));
        change
    };
    let named = |store: &crate::store::GraphStore, name: &str| {
        let name = EncodedTerm(format!("\"{name}\""));
        let triples = store.triples_for_subject(id, id).unwrap();
        triples.iter().any(|(_, object)| *object == name)
    };
    let mut tx = database.transaction().unwrap();
    let change = write(&mut tx, "First");
    tx.commit().unwrap();
    let _ = change.publish();
    assert!(named(&node.store, "First"));

    let mut old = database.transaction().unwrap();
    let mut tx = database.transaction().unwrap();
    let change = write(&mut tx, "Second");
    tx.commit().unwrap();
    let _ = change.publish();
    let seen = |view: &std::sync::Arc<crate::store::GraphStore>| {
        Ok::<_, StoreError>(["First", "Second"].map(|name| named(view, name)))
    };
    let store = node.store.clone();
    let mut change = node.begin_change([graph.clone()]).unwrap();
    let before = change.part().lend((&store, &mut old), seen).unwrap();
    assert_eq!(before, [true, false], "a view shows another state");
    assert!(named(&node.store, "Second"), "cached rows are stale");
    let before = change.part().lend((&store, &mut old), seen).unwrap();
    assert_eq!(before, [true, false], "a view shows cached rows");
    drop((change, old));
    assert!(named(&node.store, "Second"));
    node.store.pause_index_worker(false);
}

/// A function of the node whose commit meets a conflict decides again on what is there now.
#[test]
fn conflict_decides_again() {
    let database = Database::memory();
    let node = open_node(&database, "graphs/").unwrap();
    let [graph, other] = ["graph", "other"].map(|name| GraphId::new(&format!("urn:test:{name}")));
    let id = crate::store::hash_term(&EncodedTerm::from_named_node(&graph.0));
    let tries = std::cell::Cell::new(0);
    let seen = node.store.commit_change(id, |view| {
        tries.set(tries.get() + 1);
        let seen = view.graph_policy(&other)?;
        if tries.get() == 1 {
            let set = node.set_graph_policy(&AllowAllAuthorizer, &other, policy("/other"));
            set.unwrap();
        }
        view.create_graph(&graph)?;
        Ok::<_, StoreError>(seen)
    });
    assert_eq!(seen.unwrap(), policy("/other"));
    assert_eq!(tries.get(), 2);
    assert!(node.contains_graph(&graph).unwrap());
    await_settled(&node);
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
        let mut second = batches[0].clone();
        second.counter = 2;
        for op in &mut second.ops {
            if let QuadOp::Add { dot, .. } = op {
                dot.counter = 2;
            }
        }
        assert!(merge(&mut change, &mut tx, &second).unwrap());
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
                Err::<(), _>(StoreError::ReceiptConflict)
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

/// A change that waits for the thread that alone commits.
struct Waiting {
    change: StagedChange,
    tx: WriteTransaction,
    answer: mpsc::Sender<commonstorage::Result<()>>,
}

/// Ends the threads that watch it, also after a panic.
pub(crate) struct Ended<'a>(pub(crate) &'a AtomicBool);

impl Drop for Ended<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Commits all that wait as one, publishes them in their order and only then answers. Some
/// changes are dropped instead of published, as if the thread had lost them.
fn run_writer(database: &Database, waiting: mpsc::Receiver<Waiting>, mut losses: Choices) {
    while let Ok(first) = waiting.recv() {
        let group = std::iter::once(first).chain(waiting.try_iter().take(31));
        let mut members = Vec::new();
        let mut changes = Vec::new();
        for Waiting { change, tx, answer } in group {
            members.push(tx);
            changes.push((change, answer));
        }
        let durability = changes.iter().map(|(change, _)| change.durability()).max();
        let answers = database.commit_joined(members, durability.unwrap(), |_, _, _| Ok(()));
        let mut published = Vec::new();
        for ((change, answer), outcome) in changes.into_iter().zip(answers) {
            match &outcome {
                _ if losses.below(10) == 0 => drop(change),
                Ok(()) => published.push(change.publish()),
                Err(error) => change.refuse(error),
            }
            let _ = answer.send(outcome);
        }
        for published in published {
            published.follow_up().unwrap();
        }
    }
}

/// A thread that stages and leaves the commit to the writer.
struct Lane<'a> {
    node: &'a CraqleNode,
    database: &'a Database,
    writer: mpsc::Sender<Waiting>,
}

impl Lane<'_> {
    /// Stages with `stage` until the change is committed.
    fn commit(&self, graph: &GraphId, stage: impl Fn(&mut StagedChange, &mut WriteTransaction)) {
        loop {
            let mut change = self.node.begin_change([graph.clone()]).unwrap();
            let mut tx = self.database.transaction().unwrap();
            stage(&mut change, &mut tx);
            let (answer, outcome) = mpsc::channel();
            self.writer.send(Waiting { change, tx, answer }).unwrap();
            match outcome.recv_timeout(DEADLINE).unwrap() {
                Ok(()) => return,
                Err(error) => assert!(error.is_conflict(), "{error}"),
            }
        }
    }
}

/// A snapshot asks for the durability that the call of the node has, also one without quads, and
/// its receipt states it.
#[test]
fn staged_snapshot_synced() {
    each_database(|folder, kind| {
        let database = open_database(folder, kind);
        let [source, node] =
            ["source/", "joined/"].map(|prefix| open_node(&database, prefix).unwrap());
        let [filled, empty, last] =
            ["filled", "empty", "last"].map(|name| GraphId::new(&format!("urn:test:{name}")));
        for graph in [&filled, &last] {
            let change = insert(graph, ["urn:test:s", "urn:test:p", "urn:test:o"]);
            source.apply_unchecked(graph, vec![change]).unwrap();
        }
        for graph in [&filled, &empty] {
            let snapshot = source.graph_snapshot(graph).unwrap();
            let mut change = node.begin_change([graph.clone()]).unwrap();
            let mut tx = database.transaction().unwrap();
            let installed = change.stage(&mut tx).install_snapshot(&snapshot).unwrap();
            assert_eq!(installed.applied, *graph == filled);
            assert_eq!(change.durability(), node.store.persist_mode(), "{graph}");
            tx.commit().unwrap();
            change.publish().follow_up().unwrap();
            assert!(node.contains_graph(graph).unwrap());
        }
        let snapshot = source.graph_snapshot(&last).unwrap();
        let mut change = node.begin_change([last.clone()]).unwrap();
        let mut tx = database.transaction().unwrap();
        let installed = change.part().lend((&node.store, &mut tx), |view| {
            node.replication
                .within(view)
                .install_with_receipt(&snapshot)
        });
        tx.commit().unwrap();
        change.publish().follow_up().unwrap();
        let id = installed.unwrap().receipt.unwrap().id;
        let receipt = node.store.mutation_receipt(&id).unwrap().unwrap();
        assert_eq!(receipt.persistence, PersistenceOutcome::FullySynced);
    });
}

/// Documents that wait together commit as one although they share new terms, and one that is
/// refused leaves the others alone.
#[test]
fn joined_documents_commit() {
    each_database(|folder, kind| {
        let database = open_database(folder, kind);
        let node = open_node(&database, "graphs/").unwrap();
        let rows = owner_rows(&database);
        let graphs: Vec<GraphId> = (0..12)
            .map(|index| GraphId::new(&format!("https://example.org/joined/{index}/")))
            .collect();
        let stage = |graph: &GraphId| {
            let mut change = node.begin_change([graph.clone()]).unwrap();
            let mut tx = database.transaction().unwrap();
            write_document(&mut change, &mut tx, (graph, "Joined"));
            tx.insert(&rows, graph.as_str(), "row");
            (change, tx)
        };
        let (changes, members): (Vec<_>, Vec<_>) = graphs.iter().map(stage).unzip();
        let refused = commonstorage::Error::new(commonstorage::ErrorKind::Invalid, "refused");
        let durability = node.store.persist_mode();
        let answers = database.commit_joined(members, durability, |place, _, _| match place {
            5 => Err(refused.clone()),
            _ => Ok(()),
        });
        // Whoever commits publishes, and no other commit may run meanwhile.
        let mut changes: Vec<_> = changes.into_iter().zip(answers).collect();
        let (refused, accepted): (Vec<_>, Vec<_>) = changes
            .drain(..)
            .enumerate()
            .partition(|(place, _)| *place == 5);
        for (_, (change, answer)) in refused {
            change.refuse(&answer.unwrap_err());
        }
        std::thread::scope(|scope| {
            let publisher = scope.spawn(|| {
                database.commit_joined(
                    vec![database.transaction().unwrap()],
                    durability,
                    |_, _, _| Ok(()),
                );
                for (_, (change, answer)) in accepted {
                    answer.unwrap();
                    let _ = change.publish();
                }
            });
            publisher.join().unwrap();
        });
        for (place, graph) in graphs.iter().enumerate() {
            assert_eq!(node.contains_graph(graph).unwrap(), place != 5);
            let row = rows.get(graph.as_str()).unwrap();
            assert_eq!(row.is_some(), place != 5);
        }
        await_settled(&node);
        assert_whole(&node);
    });
}

/// Publishing needs neither a commit nor a lock that others hold while they commit.
#[test]
fn publish_waits_never() {
    let (sender, ended) = mpsc::channel();
    // In a thread of its own, so that waiting for ever fails instead of hanging.
    std::thread::spawn(move || {
        let database = Database::memory();
        let node = open_node(&database, "graphs/").unwrap();
        let graph = GraphId::new("https://example.org/free/");
        let mut change = node.begin_change([graph.clone()]).unwrap();
        let mut tx = database.transaction().unwrap();
        write_document(&mut change, &mut tx, (&graph, "Free"));
        tx.commit().unwrap();
        let mut change = Some(change);
        std::thread::scope(|scope| {
            let member = database.transaction().unwrap();
            // Every other commit waits until this closure ends, also those of the workers.
            let durability = node.store.persist_mode();
            let _ = database.commit_joined(vec![member], durability, |_, _, _| {
                let writer = scope.spawn(|| {
                    let other = insert(&shared_graph(1), ["urn:a", "urn:b", "urn:c"]);
                    node.apply_changes(&AllowAllAuthorizer, &shared_graph(1), vec![other])
                });
                std::thread::sleep(Duration::from_millis(50));
                assert!(!writer.is_finished());
                let _ = change.take().map(StagedChange::publish);
                Ok(())
            });
        });
        await_settled(&node);
        assert_whole(&node);
        sender.send(()).unwrap();
    });
    let ended = ended.recv_timeout(DEADLINE / 3);
    assert!(ended.is_ok(), "publishing waits for a commit");
}

/// Authors whose changes are staged, joined, lost, refused or written by the node itself end with
/// the state that the same changes give one by one, also after a restart.
#[test]
fn parallel_changes_agree() {
    each_database(|folder, kind| {
        let database = open_database(folder, kind);
        let node = open_node(&database, "parallel/").unwrap();
        let serial = open_node(&database, "serial/").unwrap();
        let rows = owner_rows(&database);
        let authors: Vec<Vec<Batch>> = (1..=6).map(|author| author_batches(author, 25)).collect();
        for batch in authors.iter().flatten() {
            assert!(serial.merge_batch(batch).unwrap().applied);
        }
        let done = AtomicBool::new(false);
        let written = AtomicU64::new(0);
        std::thread::scope(|scope| {
            let _ended = Ended(&done);
            let (sender, receiver) = mpsc::channel();
            scope.spawn(|| run_writer(&database, receiver, Choices(7)));
            let mut lanes = Vec::new();
            for (author, batches) in authors.iter().enumerate() {
                let (node, database, rows, written) = (&node, &database, &rows, &written);
                let writer = sender.clone();
                lanes.push(scope.spawn(move || {
                    let lane = Lane {
                        node,
                        database,
                        writer,
                    };
                    let mut choices = Choices(author as u64 + 31);
                    for batch in batches {
                        match choices.below(6) {
                            0 => {
                                node.merge_batch(batch).unwrap();
                                continue;
                            }
                            1 => {
                                // Somebody else's failure must not end this change.
                                node.store.arm_index_failure(0);
                            }
                            2 => {
                                let mut change = node.begin_change([batch.graph.clone()]).unwrap();
                                let mut tx = database.transaction().unwrap();
                                merge(&mut change, &mut tx, batch).unwrap();
                                drop(change);
                                // It may still be committed, but never after the next change.
                                if choices.below(2) == 0 {
                                    let _ = tx.commit();
                                }
                            }
                            _ => {}
                        }
                        let key = format!("{} {} {}", batch.graph, batch.actor, batch.counter);
                        lane.commit(&batch.graph, |change, tx| {
                            merge(change, tx, batch).unwrap();
                            tx.insert(rows, key.as_str(), "row");
                        });
                        written.fetch_add(1, Ordering::SeqCst);
                    }
                }));
            }
            drop(sender);
            let (node, done) = (&node, &done);
            let reader = scope.spawn(move || {
                while !done.load(Ordering::SeqCst) {
                    for index in 0..SHARED_GRAPHS {
                        let graph = shared_graph(index);
                        let _ = node.export_rocrate(&AllowAllAuthorizer, &graph);
                        let listed = format!(
                            "SELECT ?s ?p ?o WHERE {{ GRAPH <{}> {{ ?s ?p ?o }} }}",
                            graph.as_str()
                        );
                        answers(node, &listed);
                    }
                }
            });
            lanes.into_iter().for_each(|lane| lane.join().unwrap());
            done.store(true, Ordering::SeqCst);
            reader.join().unwrap();
        });
        node.store.arm_index_failure(usize::MAX);
        await_settled(&node);
        assert_same(&node, &serial);
        assert_eq!(rows.iter().count() as u64, written.load(Ordering::SeqCst));
        drop((node, serial));
        let [node, serial] =
            ["parallel/", "serial/"].map(|prefix| open_node(&database, prefix).unwrap());
        assert_same(&node, &serial);
    });
}

const KILLED_FOLDER: &str = "CRAQLE_KILLED_FOLDER";
const KILLED_KIND: &str = "CRAQLE_KILLED_KIND";

fn killed_graph(lane: usize, index: usize) -> GraphId {
    GraphId::new(&format!("https://example.org/killed/{lane}/{index}/"))
}

/// Stages documents until the parent kills the process, and prints each one that was answered.
#[test]
fn killed_child() {
    let Ok(folder) = std::env::var(KILLED_FOLDER) else {
        return;
    };
    let kinds = [DatabaseKind::Fjall, DatabaseKind::Sqlite];
    let kind = kinds[std::env::var(KILLED_KIND)
        .unwrap()
        .parse::<usize>()
        .unwrap()];
    let database = open_database(Path::new(&folder), kind);
    let node = open_node(&database, "graphs/").unwrap();
    let rows = owner_rows(&database);
    std::thread::scope(|scope| {
        let (sender, receiver) = mpsc::channel();
        scope.spawn(|| run_writer(&database, receiver, Choices(3)));
        for lane in 0..4 {
            let (node, database, rows) = (&node, &database, &rows);
            let writer = sender.clone();
            scope.spawn(move || {
                let own = Lane {
                    node,
                    database,
                    writer,
                };
                for index in 0..1_000_000 {
                    let graph = killed_graph(lane, index);
                    own.commit(&graph, |change, tx| {
                        write_document(change, tx, (&graph, "Killed"));
                        tx.insert(rows, graph.as_str(), "row");
                    });
                    println!("answered {lane} {index}");
                }
            });
        }
    });
}

/// After a kill at any moment, every answered document is there with the row of the owner, no
/// document is there in part, and the index follows without them being written again.
#[test]
fn killed_process_recovers() {
    each_database(|folder, kind| {
        let mut answered = std::collections::BTreeMap::<usize, usize>::new();
        for round in 0..3_u64 {
            let place = folder.join(round.to_string());
            std::fs::create_dir_all(&place).unwrap();
            answered.clear();
            let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["staged_tests::killed_child", "--exact", "--nocapture"])
                .env(KILLED_FOLDER, &place)
                .env(
                    KILLED_KIND,
                    usize::from(kind == DatabaseKind::Sqlite).to_string(),
                )
                .stdout(std::process::Stdio::piped())
                .spawn()
                .unwrap();
            let output = std::io::BufReader::new(child.stdout.take().unwrap());
            for line in std::io::BufRead::lines(output) {
                let line = line.unwrap();
                let Some(place) = line.split_once("answered ").map(|(_, place)| place) else {
                    continue;
                };
                let (lane, index) = place.split_once(' ').unwrap();
                answered.insert(lane.parse().unwrap(), index.parse().unwrap());
                if answered.values().sum::<usize>() as u64 > 20 + round * 30 {
                    // Lines that are printed until it is dead count as well.
                    let _ = child.kill();
                }
            }
            child.wait().unwrap();

            let database = open_database(&place, kind);
            let node = open_node(&database, "graphs/").unwrap();
            let rows = owner_rows(&database);
            for (lane, last) in &answered {
                for index in 0..=*last {
                    assert!(node.contains_graph(&killed_graph(*lane, index)).unwrap());
                }
            }
            let graphs = node.graphs().unwrap();
            assert!(!graphs.is_empty());
            assert_eq!(rows.iter().count(), graphs.len());
            for graph in &graphs {
                assert!(rows.get(graph.as_str()).unwrap().is_some());
                assert_eq!(node.graph_snapshot(graph).unwrap().quads.len(), 8);
                assert_eq!(node.graph_policy(graph).unwrap(), policy("/document"));
            }
            assert_whole(&node);
            assert_eq!(
                answers(&node, "SELECT ?s WHERE { ?s <http://schema.org/name> ?n }").len(),
                graphs.len()
            );
            await_settled(&node);
        }
    });
}

#[cfg(feature = "shacl-core")]
mod rules {
    use std::time::Duration;

    use commonstorage::{Database, WriteTransaction};

    use super::{StagedChange, each_database, insert, open_database, open_node};
    use crate::commit_tests::rules::{binding, shape};
    use crate::{
        AllowAllAuthorizer, Batch, CraqleError, CraqleNode, CraqleRequestDurability, GraphId,
        MaterializedQuadChange, PersistenceOutcome, QuadWrite, RepairOutcome, ShaclBinding,
        ShaclValidationState, ShaclWritePolicy, SourceOutcome, UpdateError,
    };

    fn value(graph: &GraphId) -> MaterializedQuadChange {
        insert(graph, ["urn:test:focus", "urn:test:value", "urn:test:one"])
    }

    fn write(
        change: &mut StagedChange,
        tx: &mut WriteTransaction,
        (graph, changes): (&GraphId, Vec<MaterializedQuadChange>),
    ) -> crate::Result<Batch> {
        let write = QuadWrite {
            graph,
            changes,
            durability: CraqleRequestDurability::Durable,
            actor: None,
        };
        change.stage(tx).apply_changes(&AllowAllAuthorizer, write)
    }

    fn state(node: &CraqleNode, graph: &GraphId) -> ShaclValidationState {
        node.store.shacl_binding_statuses(graph).unwrap()[0].state
    }

    /// Rules that are judged before a change staged anything leave the index to its worker, also
    /// while commits wait for it.
    #[test]
    fn judging_spares_index() {
        let database = Database::memory();
        let node = open_node(&database, "graphs/").unwrap();
        let [data, shapes, other] =
            ["data", "shapes", "other"].map(|name| GraphId::new(&format!("urn:test:{name}")));
        node.apply_unchecked(&shapes, shape(&shapes)).unwrap();
        node.apply_unchecked(&data, vec![value(&data)]).unwrap();
        let binding = ShaclBinding {
            policy: ShaclWritePolicy::Enforce,
            ..binding(&data, &shapes, false)
        };
        node.bind_shacl(&AllowAllAuthorizer, &binding).unwrap();
        node.wait_query_index().unwrap();
        node.store.pause_index_worker(true);
        crate::commit_tests::stop_search(&node);
        // Nobody publishes this commit, so the index never counts as too late for the next change.
        let mut change = node.begin_change([other.clone()]).unwrap();
        let mut tx = database.transaction().unwrap();
        write(&mut change, &mut tx, (&other, vec![value(&other)])).unwrap();
        tx.commit().unwrap();
        drop(change);
        assert_eq!(node.store.waiting_rows(), 1);
        let mut change = node.begin_change([data.clone()]).unwrap();
        let mut tx = database.transaction().unwrap();
        let second = ["urn:test:focus", "urn:test:value", "urn:test:two"];
        let second = vec![insert(&data, second)];
        write(&mut change, &mut tx, (&data, second)).unwrap();
        assert_eq!(node.store.waiting_rows(), 1);
        tx.commit().unwrap();
        let _ = change.publish();
        node.store.pause_index_worker(false);
    }

    /// Rules that must hold refuse a staged write, also by what the transaction holds already.
    /// Rules that only advise judge it after its commit.
    #[test]
    fn rules_judge_staged() {
        let database = Database::memory();
        let node = open_node(&database, "graphs/").unwrap();
        let [strict, advised, shapes] =
            ["strict", "advised", "shapes"].map(|name| GraphId::new(&format!("urn:test:{name}")));
        node.apply_unchecked(&shapes, shape(&shapes)).unwrap();
        for (graph, policy) in [
            (&strict, ShaclWritePolicy::Enforce),
            (&advised, ShaclWritePolicy::Advisory),
        ] {
            node.apply_unchecked(graph, vec![value(graph)]).unwrap();
            let binding = ShaclBinding {
                policy,
                ..binding(graph, &shapes, false)
            };
            node.bind_shacl(&AllowAllAuthorizer, &binding).unwrap();
            assert_eq!(state(&node, graph), ShaclValidationState::Valid);
        }
        let remove = |graph: &GraphId| match value(graph) {
            MaterializedQuadChange::Insert {
                graph,
                subject,
                predicate,
                object,
            } => MaterializedQuadChange::Delete {
                graph,
                subject,
                predicate,
                object,
            },
            change => change,
        };
        let mut change = node
            .begin_change([strict.clone(), advised.clone()])
            .unwrap();
        let mut tx = database.transaction().unwrap();
        let broken = write(&mut change, &mut tx, (&strict, vec![remove(&strict)]));
        assert!(matches!(
            broken,
            Err(CraqleError::Update(UpdateError::ShaclValidationFailed(_)))
        ));
        let other = insert(
            &strict,
            ["urn:test:focus", "urn:test:value", "urn:test:two"],
        );
        write(&mut change, &mut tx, (&strict, vec![other])).unwrap();
        // Only with the staged value in place the first one may go.
        write(&mut change, &mut tx, (&strict, vec![remove(&strict)])).unwrap();
        let batch = write(&mut change, &mut tx, (&advised, vec![remove(&advised)])).unwrap();
        tx.commit().unwrap();
        let published = change.publish();
        assert_eq!(state(&node, &strict), ShaclValidationState::Pending);
        assert_eq!(state(&node, &advised), ShaclValidationState::Pending);
        published.follow_up().unwrap();
        assert_eq!(state(&node, &strict), ShaclValidationState::Valid);
        assert_eq!(state(&node, &advised), ShaclValidationState::Invalid);
        let crate::MutationStatus::Known(receipt) =
            node.replication.receipt_for_batch(&batch).unwrap()
        else {
            panic!("a staged change has a receipt");
        };
        assert_eq!(receipt.source, SourceOutcome::Applied);
        assert_eq!(receipt.repairs.shacl, RepairOutcome::Complete);
        assert_eq!(receipt.persistence, PersistenceOutcome::FullySynced);
    }

    /// Rules are judged also for changes whose receipts are gone by then.
    #[test]
    fn expired_receipts_followed() {
        let database = Database::memory();
        let node = open_node(&database, "graphs/").unwrap();
        let [one, two, shapes] =
            ["one", "two", "shapes"].map(|name| GraphId::new(&format!("urn:test:{name}")));
        node.apply_unchecked(&shapes, shape(&shapes)).unwrap();
        for graph in [&one, &two] {
            node.apply_unchecked(graph, vec![value(graph)]).unwrap();
            let binding = ShaclBinding {
                policy: ShaclWritePolicy::Advisory,
                ..binding(graph, &shapes, false)
            };
            node.bind_shacl(&AllowAllAuthorizer, &binding).unwrap();
        }
        let mut change = node.begin_change([one.clone(), two.clone()]).unwrap();
        let mut tx = database.transaction().unwrap();
        let batches = [&one, &two].map(|graph| {
            let added = insert(graph, ["urn:test:focus", "urn:test:value", "urn:test:two"]);
            write(&mut change, &mut tx, (graph, vec![added])).unwrap()
        });
        tx.commit().unwrap();
        let published = change.publish();
        for batch in &batches {
            let status = node.replication.receipt_for_batch(batch).unwrap();
            let crate::MutationStatus::Known(receipt) = status else {
                panic!("a staged change has a receipt");
            };
            node.store.expire_receipt(&receipt.id);
        }
        published.follow_up().unwrap();
        for graph in [&one, &two] {
            assert_eq!(state(&node, graph), ShaclValidationState::Valid);
        }
    }

    /// The receipt of a staged snapshot is pending until its rules are settled, and is synced
    /// together with their verdict.
    #[test]
    fn snapshot_rules_synced() {
        each_database(|folder, kind| {
            let database = open_database(folder, kind);
            let [source, node] =
                ["source/", "joined/"].map(|prefix| open_node(&database, prefix).unwrap());
            let [data, shapes] =
                ["data", "shapes"].map(|name| GraphId::new(&format!("urn:test:{name}")));
            node.apply_unchecked(&shapes, shape(&shapes)).unwrap();
            node.apply_unchecked(&data, vec![value(&data)]).unwrap();
            let binding = ShaclBinding {
                policy: ShaclWritePolicy::Advisory,
                ..binding(&data, &shapes, false)
            };
            node.bind_shacl(&AllowAllAuthorizer, &binding).unwrap();
            node.wait_query_index().unwrap();
            // Both write as the same actor, so the source is one change ahead of the node.
            let added = insert(&data, ["urn:test:focus", "urn:test:value", "urn:test:two"]);
            for change in [value(&data), added] {
                source.apply_unchecked(&data, vec![change]).unwrap();
            }
            let snapshot = source.graph_snapshot(&data).unwrap();

            // Nothing but the rules may change the receipt.
            crate::commit_tests::stop_search(&node);
            node.store.pause_index_worker(true);
            let mut change = node.begin_change([data.clone()]).unwrap();
            let mut tx = database.transaction().unwrap();
            let installed = change.part().lend((&node.store, &mut tx), |view| {
                node.replication
                    .within(view)
                    .install_with_receipt(&snapshot)
            });
            let id = installed.unwrap().receipt.unwrap().id;
            assert_eq!(change.durability(), node.store.persist_mode());
            tx.commit().unwrap();
            let published = change.publish();
            let outcome = || {
                let receipt = node.store.mutation_receipt(&id).unwrap().unwrap();
                (receipt.repairs.shacl, receipt.persistence)
            };
            let pending = (RepairOutcome::Pending, PersistenceOutcome::Pending);
            assert_eq!(outcome(), pending);
            let synced = node.store.receipt_work().persists;
            published.follow_up().unwrap();
            assert_eq!(node.store.receipt_work().persists, synced + 1);
            let settled = (RepairOutcome::Complete, PersistenceOutcome::FullySynced);
            assert_eq!(outcome(), settled);
            assert_eq!(state(&node, &data), ShaclValidationState::Valid);
            assert_eq!(node.graph_snapshot(&data).unwrap(), snapshot);
            node.store.pause_index_worker(false);
        });
    }

    /// A binding waits for staged changes of its graphs and then sees them.
    #[test]
    fn binding_awaits_change() {
        let database = Database::memory();
        let node = open_node(&database, "graphs/").unwrap();
        let [data, shapes] =
            ["data", "shapes"].map(|name| GraphId::new(&format!("urn:test:{name}")));
        node.apply_unchecked(&data, vec![value(&data)]).unwrap();
        node.apply_unchecked(&shapes, shape(&shapes)).unwrap();
        let mut change = node.begin_change([shapes.clone()]).unwrap();
        let mut tx = database.transaction().unwrap();
        let more = insert(&shapes, ["urn:test:more", "urn:test:is", "urn:test:there"]);
        write(&mut change, &mut tx, (&shapes, vec![more])).unwrap();
        std::thread::scope(|scope| {
            let bound = scope.spawn(|| {
                let binding = binding(&data, &shapes, false);
                node.bind_shacl(&AllowAllAuthorizer, &binding).unwrap()
            });
            std::thread::sleep(Duration::from_millis(100));
            assert!(!bound.is_finished(), "a binding passed a staged change");
            tx.commit().unwrap();
            let _ = change.publish();
            let status = bound.join().unwrap();
            let version = node.store.graph_version_digest(&shapes).unwrap();
            assert_eq!(status.shapes_version, version);
        });
        let mut change = node.begin_change([data.clone()]).unwrap();
        let mut tx = database.transaction().unwrap();
        write(&mut change, &mut tx, (&data, vec![value(&data)])).unwrap();
        tx.commit().unwrap();
        change.publish().follow_up().unwrap();
        assert_eq!(state(&node, &data), ShaclValidationState::Valid);
    }
}
