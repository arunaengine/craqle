//! Checks that each call decides by the policy that belongs to what it reads or writes.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use commonstorage::DatabaseKind;

use crate::shared_tests::each_database;
use crate::staged_tests::document;
use crate::{
    Action, AllowAllAuthorizer, AuthorizationError, Authorizer, CraqleErrorKind,
    CraqleIrokleOptions, CraqleNode, CraqleOptions, CraqleRequestDurability, CreateCrateRequest,
    CreateEntityRequest, DescribeRequest, EncodedTerm, GraphId, GraphPolicy, GraphReplicaSnapshot,
    HistoryRestore, MaterializedQuadChange, MutationId, MutationRequest, NewDataEntity,
    PatchEntityRequest, PolicyWrite, QuadWrite, ReconcileRequest, ReconcileSource,
    RejectedReplicationRecord, RemoveEntityRequest, RepairMode, Result, RoCrateWrite,
    SearchStorage,
};

const ALL: &AllowAllAuthorizer = &AllowAllAuthorizer;
const WAL: CraqleRequestDurability = CraqleRequestDurability::WalAlreadyDurable;
/// Ends a test that hangs. Nothing is decided by it.
const PATIENCE: Duration = Duration::from_secs(180);

type Decision = std::result::Result<(), AuthorizationError>;
type Call = fn(&CraqleNode, &GraphId, &dyn Authorizer) -> Result<()>;
type Read = fn(&CraqleNode, &GraphId, &dyn Authorizer) -> Result<String>;

fn paths(path: &str) -> GraphPolicy {
    GraphPolicy {
        public: false,
        permission_paths: vec![path.to_owned()],
    }
}

/// Lets those in whose path the policy names.
fn by_path(path: &str) -> impl Fn(&GraphId, &GraphPolicy, Action) -> Decision + Send + Sync {
    move |graph, policy, action| match policy.permission_paths.iter().any(|known| known == path) {
        true => Ok(()),
        false => Err(AuthorizationError::PermissionDenied {
            action,
            graph: graph.as_str().to_owned(),
        }),
    }
}

fn open(folder: &Path, kind: DatabaseKind, synced: bool) -> CraqleNode {
    let mut options = CraqleOptions::new()
        .with_database(kind)
        .with_search_storage(SearchStorage::Memory);
    if synced {
        let irokle = irokle::Irokle::builder().build().unwrap();
        options = options.with_irokle(irokle, CraqleIrokleOptions::new());
    }
    CraqleNode::open_with_options(folder.join(format!("synced-{synced}")), options).unwrap()
}

fn keyword(graph: &GraphId, word: &str) -> MaterializedQuadChange {
    MaterializedQuadChange::Insert {
        graph: graph.clone(),
        subject: EncodedTerm::from_named_node(&graph.0),
        predicate: EncodedTerm("<http://schema.org/keywords>".to_owned()),
        object: EncodedTerm(format!("\"{word}\"")),
    }
}

fn update(graph: &GraphId) -> String {
    let triple = format!("<{graph}> <http://schema.org/keywords> \"late\"");
    format!("INSERT DATA {{ GRAPH <{graph}> {{ {triple} }} }}")
}

fn request(graph: &GraphId) -> CreateCrateRequest {
    let policy = paths("/writer");
    CreateCrateRequest::new(graph.clone(), "first", "text", "2026-12-23", None, policy)
}

fn entity(graph: &GraphId, id: &str) -> CreateEntityRequest {
    CreateEntityRequest {
        graph: graph.clone(),
        entity_id: id.to_owned(),
        entity_type: "File".to_owned(),
        name: "changed".to_owned(),
        additional_triples: Vec::new(),
    }
}

fn patch(graph: &GraphId) -> PatchEntityRequest {
    PatchEntityRequest {
        entity: entity(graph, "a.csv"),
        replaced_predicates: Vec::new(),
    }
}

/// A crate with one file that `/writer` may change.
fn with_crate(node: &CraqleNode, name: &str) -> GraphId {
    let graph = GraphId::new(&format!("urn:test:rights:{name}"));
    node.create_crate(ALL, request(&graph)).unwrap();
    node.add_data_entity_with(ALL, entity(&graph, "a.csv"))
        .unwrap();
    graph
}

fn write<'a>(graph: &GraphId, jsonld: &'a str, policy: GraphPolicy) -> RoCrateWrite<'a> {
    RoCrateWrite {
        graph: graph.clone(),
        jsonld,
        policy,
        durability: WAL,
        actor: None,
        commit: None,
    }
}

/// Notes the newest record of a graph as rejected, though it can be applied.
fn reject(node: &CraqleNode, graph: &GraphId) -> (irokle::TopicId, irokle::OpId) {
    let topic = node.irokle_topic_id(graph).unwrap().unwrap();
    let record_id = node.graph_heads(ALL, graph).unwrap()[0];
    let record = RejectedReplicationRecord {
        topic,
        record_id,
        actor: irokle::ActorId::from_bytes([7; 32]),
        sequence: 1,
        graph: Some(graph.clone()),
        payload_digest: [0; 32],
        error_kind: CraqleErrorKind::Storage,
        reason: "a failure that is over".to_owned(),
        seen_count: 0,
        acknowledged: false,
    };
    node.store
        .record_replication_rejection(record, None)
        .unwrap();
    (topic, record_id)
}

/// Asks to replace a graph by an empty one.
fn repair(node: &CraqleNode, graph: &GraphId, mode: RepairMode) -> ReconcileRequest {
    let empty = node.graph_snapshot(&GraphId::new("urn:test:absent"));
    let snapshot = GraphReplicaSnapshot {
        graph: graph.clone(),
        ..empty.unwrap()
    };
    ReconcileRequest {
        id: MutationId::new(),
        graph: graph.clone(),
        mode,
        source: ReconcileSource::HealthySnapshot {
            source: "peer".to_owned(),
            digest: *blake3::hash(&postcard::to_allocvec(&snapshot).unwrap()).as_bytes(),
            snapshot,
        },
    }
}

/// All calls that check a right and wait for a graph, and whether they need Irokle.
const CALLS: &[(&str, bool, Call)] = &[
    ("create_crate", false, |node, graph, auth| {
        node.create_crate(auth, request(graph)).map(drop)
    }),
    ("insert_quads", false, |node, graph, auth| {
        let name = EncodedTerm::from_named_node(&graph.0);
        let quad = (name.clone(), name.clone(), name);
        node.insert_quads(auth, graph, vec![quad]).map(drop)
    }),
    ("apply_changes", false, |node, graph, auth| {
        let changes = vec![keyword(graph, "late")];
        node.apply_changes(auth, graph, changes).map(drop)
    }),
    ("apply_mutation", false, |node, graph, auth| {
        let request = MutationRequest {
            id: MutationId::new(),
            admission_sequence: None,
            graph: graph.clone(),
            changes: vec![keyword(graph, "late")],
        };
        node.apply_mutation(auth, request).map(drop)
    }),
    ("apply_sparql_update", false, |node, graph, auth| {
        node.apply_sparql_update(auth, &update(graph)).map(drop)
    }),
    ("update_property", false, |node, graph, auth| {
        let (entity, predicate) = (graph.as_str(), "schema:keywords");
        node.update_property(auth, graph, entity, predicate, None, "late")
            .map(drop)
    }),
    ("add_data_entity", false, |node, graph, auth| {
        node.add_data_entity_with(auth, entity(graph, "b.csv"))
            .map(drop)
    }),
    ("patch_data", false, |node, graph, auth| {
        node.patch_data_with(auth, patch(graph), WAL, None)
            .map(drop)
    }),
    ("add_contextual_entity", false, |node, graph, auth| {
        node.add_contextual_entity_with(auth, entity(graph, "#b"))
            .map(drop)
    }),
    ("patch_contextual", false, |node, graph, auth| {
        node.patch_contextual_with(auth, patch(graph), WAL, None)
            .map(drop)
    }),
    ("append_entities", false, |node, graph, auth| {
        let entity = NewDataEntity {
            entity_id: "b.csv".to_owned(),
            entity_type: "File".to_owned(),
            name: "b".to_owned(),
            additional_triples: Vec::new(),
        };
        node.append_new_root_data_entities(auth, graph, vec![entity])
            .map(drop)
    }),
    ("apply_rocrate_document", false, |node, graph, auth| {
        node.apply_rocrate_document(auth, graph.clone(), &document(graph, "late"))
            .map(drop)
    }),
    ("apply_rocrate_with", false, |node, graph, auth| {
        let jsonld = document(graph, "late");
        node.apply_rocrate_with(auth, write(graph, &jsonld, paths("/writer")))
            .map(drop)
    }),
    #[cfg(feature = "shacl-core")]
    ("commit_prepared", false, |node, graph, auth| {
        let jsonld = document(graph, "late");
        let options = crate::PrepareRoCrateOptions::default();
        let prepared = node.prepare_rocrate_document(ALL, graph, &jsonld, &options)?;
        let mode = crate::PreparedCommitMode::StructuralOnly;
        node.commit_prepared_rocrate_document(auth, prepared, None, mode)
            .map(drop)
    }),
    ("set_policy_with", false, |node, graph, auth| {
        let write = PolicyWrite {
            graph,
            policy: paths("/mine"),
            durability: WAL,
        };
        node.set_policy_with(auth, write)
    }),
    ("delete_graph", false, |node, graph, auth| {
        node.delete_graph(auth, graph)
    }),
    ("reconcile_graph", false, |node, graph, auth| {
        node.reconcile_graph(auth, repair(node, graph, RepairMode::Apply))
            .map(drop)
    }),
    ("dry reconcile_graph", false, |node, graph, auth| {
        node.reconcile_graph(auth, repair(node, graph, RepairMode::DryRun))
            .map(drop)
    }),
    ("restore_history", true, |node, graph, auth| {
        let request = HistoryRestore {
            graph: graph.clone(),
            heads: node.graph_heads(ALL, graph)?,
            expected: None,
            id: None,
            max_operations: 100,
            max_bytes: 1024 * 1024,
            commit: None,
        };
        node.restore_history(auth, &request).map(drop)
    }),
    ("retry_rejected", true, |node, graph, auth| {
        let (topic, record) = reject(node, graph);
        node.retry_rejected_replication_record(auth, topic, record)
            .map(drop)
    }),
    ("acknowledge_rejected", true, |node, graph, auth| {
        let (topic, record) = reject(node, graph);
        node.acknowledge_rejected_replication_record(auth, topic, record)
            .map(drop)
    }),
    ("delete_rejected", true, |node, graph, auth| {
        let (topic, record) = reject(node, graph);
        node.delete_rejected_replication_record(auth, topic, record)
            .map(drop)
    }),
    ("repair_cursor", true, |node, graph, auth| {
        let topic = node.irokle_topic_id(graph)?.unwrap();
        let digest = node.applied_cursor_digest(ALL, topic)?.unwrap();
        node.repair_irokle_topic_cursor(auth, topic, digest, irokle::ActorClock::default())
            .map(drop)
    }),
];

/// Runs `call` while a change of the owner has the graph, which commits once the call waits for
/// the graph or asked for its right. That change withdraws the right.
fn run_waiting(node: &CraqleNode, graph: &GraphId, call: Call) -> Result<()> {
    let mut change = node.begin_change([graph.clone()]).unwrap();
    let mut tx = node.store_database().transaction().unwrap();
    let withdrawal = PolicyWrite {
        graph,
        policy: paths("/owner"),
        durability: WAL,
    };
    let mut writer = change.stage(&mut tx);
    writer.set_policy(ALL, withdrawal).unwrap();

    let (signal, reached) = mpsc::channel();
    let waits = signal.clone();
    *node.before_graph_lock.lock().unwrap() = Some(Box::new(move |_: &CraqleNode| {
        let _ = waits.send(());
    }));
    let auth = |graph: &GraphId, policy: &GraphPolicy, action: Action| {
        let _ = signal.send(());
        by_path("/writer")(graph, policy, action)
    };
    std::thread::scope(|scope| {
        let call = scope.spawn(|| call(node, graph, &auth));
        reached.recv_timeout(PATIENCE).unwrap();
        tx.commit().unwrap();
        change.publish().follow_up().unwrap();
        call.join().unwrap()
    })
}

/// A right that ends while a call waits does not count any more.
#[test]
fn waiting_calls_refused() {
    each_database(|folder, kind| {
        let mut accepted = Vec::new();
        for synced in [false, true] {
            let node = open(folder, kind, synced);
            for (name, _, call) in CALLS.iter().filter(|(_, needed, _)| synced || !needed) {
                let graph = with_crate(&node, &name.replace(' ', "-"));
                node.reconcile_irokle().unwrap();
                let before = node.graph_snapshot(&graph).unwrap();
                match run_waiting(&node, &graph, *call) {
                    Err(error) => assert_eq!(error.kind(), CraqleErrorKind::Unauthorized, "{name}"),
                    Ok(()) => accepted.push((synced, *name)),
                }
                if accepted.is_empty() {
                    assert_eq!(node.graph_snapshot(&graph).unwrap(), before, "{name}");
                    assert_eq!(node.graph_policy(&graph).unwrap(), paths("/owner"));
                }
            }
        }
        assert!(accepted.is_empty(), "accepted on {kind:?}: {accepted:?}");
    });
}

/// An update whose wait for the graph ended without it must not go on.
#[test]
fn update_needs_graph() {
    each_database(|folder, kind| {
        let node = open(folder, kind, false);
        let graph = with_crate(&node, "busy");
        let before = node.graph_snapshot(&graph).unwrap();
        node.store.arm_turn_failure();
        let error = node.apply_sparql_update(ALL, &update(&graph)).unwrap_err();
        assert_eq!(error.kind(), CraqleErrorKind::Conflict);
        assert_eq!(node.graph_snapshot(&graph).unwrap(), before);
    });
}

/// An update replaces the value that is there when it gets the graph. It is evaluated a second
/// time only if the graph changed during its wait.
#[test]
fn update_sees_wait() {
    each_database(|folder, kind| {
        let node = open(folder, kind, false);
        let decisions = [false, true].map(|changes| {
            let graph = with_crate(&node, &format!("replaced-{changes}"));
            let named = graph.clone();
            *node.before_graph_lock.lock().unwrap() = Some(Box::new(move |node: &CraqleNode| {
                let other = GraphId::new("urn:test:rights:other");
                let graph = if changes { named } else { other };
                let mut change = node.begin_change([graph.clone()]).unwrap();
                let mut tx = node.store_database().transaction().unwrap();
                let write = QuadWrite {
                    graph: &graph,
                    changes: vec![keyword(&graph, "two")],
                    durability: WAL,
                    actor: None,
                };
                change.stage(&mut tx).apply_changes(ALL, write).unwrap();
                tx.commit().unwrap();
                change.publish().follow_up().unwrap();
            }));
            let word = format!("<{graph}> <http://schema.org/keywords>");
            let update = format!(
                "DELETE {{ GRAPH <{graph}> {{ {word} ?old }} }} \
                 INSERT {{ GRAPH <{graph}> {{ {word} \"three\" }} }} \
                 WHERE {{ OPTIONAL {{ GRAPH <{graph}> {{ {word} ?old }} }} }}"
            );
            let checks = AtomicUsize::new(0);
            // Each evaluation asks equally often for the right to read the graph.
            let auth = |asked: &GraphId, _: &GraphPolicy, action: Action| -> Decision {
                let counts = *asked == graph && action == Action::Read;
                checks.fetch_add(usize::from(counts), Ordering::SeqCst);
                Ok(())
            };
            node.apply_sparql_update(&auth, &update).unwrap();
            let quads = node.graph_snapshot(&graph).unwrap().quads;
            let has = |word: &str| quads.iter().any(|quad| quad.object.0.contains(word));
            assert_eq!(["two", "three"].map(has), [false, true]);
            checks.into_inner()
        });
        assert!(decisions[0] > 0);
        assert_eq!(decisions[1], 2 * decisions[0], "evaluations on {kind:?}");
    });
}

/// Policies that are set at the same time get tags of their own. With equal ones, replicas keep
/// the first of them and the author the last.
#[test]
fn policies_converge() {
    each_database(|folder, kind| {
        let node = open(folder, kind, false);
        for round in 0..10 {
            let graph = with_crate(&node, &format!("tags-{round}"));
            let before = node.store.graph_tagged_policy(&graph).unwrap().tag.counter;
            let held = node.begin_change([graph.clone()]).unwrap();
            let (signal, started) = mpsc::channel();
            std::thread::scope(|scope| {
                for path in ["/first", "/second"] {
                    let (node, graph, signal) = (&node, &graph, signal.clone());
                    scope.spawn(move || {
                        signal.send(()).unwrap();
                        node.set_graph_policy(ALL, graph, paths(path)).unwrap();
                    });
                }
                for _ in 0..2 {
                    started.recv_timeout(PATIENCE).unwrap();
                }
                // Lets both come to their wait, which only a faulty order of steps needs.
                (0..5_000).for_each(|_| std::thread::yield_now());
                drop(held);
            });
            let after = node.store.graph_tagged_policy(&graph).unwrap().tag.counter;
            assert_eq!(after, before + 2, "two policies share a tag on {kind:?}");
        }
    });
}
