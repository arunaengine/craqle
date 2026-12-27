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
    Action, AllowAllAuthorizer, AuthorizationError, Authorizer, ChangeWriter, CraqleError,
    CraqleErrorKind, CraqleIrokleOptions, CraqleNode, CraqleOptions, CraqleRequestDurability,
    CrateWrite, CreateCrateRequest, CreateEntityRequest, DescribeRequest, EncodedTerm,
    GrantAuthorizer, GraphId, GraphPolicy, GraphReplicaSnapshot, HistoryRestore,
    MaterializedQuadChange, MutationId, MutationRequest, NewDataEntity, PatchEntityRequest,
    PermissionGrant, PermissionLevel, PolicyWrite, QuadWrite, ReconcileRequest, ReconcileSource,
    RejectedReplicationRecord, RemoveEntityRequest, RepairMode, Result, RoCrateVersion,
    RoCrateWrite, SearchStorage,
};

pub(crate) const ALL: &AllowAllAuthorizer = &AllowAllAuthorizer;
const WAL: CraqleRequestDurability = CraqleRequestDurability::WalAlreadyDurable;
/// Ends a test that hangs. Nothing is decided by it.
const PATIENCE: Duration = Duration::from_secs(180);

pub(crate) type Decision = std::result::Result<(), AuthorizationError>;
type Call = fn(&CraqleNode, &GraphId, &dyn Authorizer) -> Result<()>;
type Read = fn(&CraqleNode, &GraphId, &dyn Authorizer) -> Result<String>;
type Staged = fn(&mut ChangeWriter<'_>, &GraphId, &dyn Authorizer) -> Result<()>;

pub(crate) fn paths(path: &str) -> GraphPolicy {
    GraphPolicy {
        public: false,
        permission_paths: vec![path.to_owned()],
    }
}

/// Lets those in whose path the policy names.
pub(crate) fn by_path(
    path: &str,
) -> impl Fn(&GraphId, &GraphPolicy, Action) -> Decision + Send + Sync {
    move |graph, policy, action| match policy.permission_paths.iter().any(|known| known == path) {
        true => Ok(()),
        false => Err(AuthorizationError::PermissionDenied {
            action,
            graph: graph.as_str().to_owned(),
        }),
    }
}

pub(crate) fn open(folder: &Path, kind: DatabaseKind, synced: bool) -> CraqleNode {
    let mut options = CraqleOptions::new()
        .with_database(kind)
        .with_search_storage(SearchStorage::Memory);
    if synced {
        let irokle = irokle::Irokle::builder().build().unwrap();
        options = options.with_irokle(irokle, CraqleIrokleOptions::new());
    }
    CraqleNode::open_with_options(folder.join(format!("synced-{synced}")), options).unwrap()
}

pub(crate) fn keyword(graph: &GraphId, word: &str) -> MaterializedQuadChange {
    MaterializedQuadChange::Insert {
        graph: graph.clone(),
        subject: EncodedTerm::from_named_node(&graph.0),
        predicate: EncodedTerm("<http://schema.org/keywords>".to_owned()),
        object: EncodedTerm(format!("\"{word}\"")),
    }
}

pub(crate) fn removed(change: MaterializedQuadChange) -> MaterializedQuadChange {
    match change {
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
        removed => removed,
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
pub(crate) fn with_crate(node: &CraqleNode, name: &str) -> GraphId {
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
    reject_as(node, graph, Some(graph.clone()))
}

fn reject_as(
    node: &CraqleNode,
    graph: &GraphId,
    noted: Option<GraphId>,
) -> (irokle::TopicId, irokle::OpId) {
    let topic = node.irokle_topic_id(graph).unwrap().unwrap();
    let record_id = node.graph_heads(ALL, graph).unwrap()[0];
    let record = RejectedReplicationRecord {
        topic,
        record_id,
        actor: irokle::ActorId::from_bytes([7; 32]),
        sequence: 1,
        graph: noted,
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

/// All calls of a staged change that check a right.
const STAGED: &[(&str, Staged)] = &[
    ("create_crate", |writer, graph, auth| {
        let write = CrateWrite {
            request: request(graph),
            version: RoCrateVersion::V1_2,
            durability: WAL,
            actor: None,
        };
        writer.create_crate(auth, write).map(drop)
    }),
    ("apply_rocrate", |writer, graph, auth| {
        let jsonld = document(graph, "late");
        let write = write(graph, &jsonld, paths("/writer"));
        writer.apply_rocrate(auth, write).map(drop)
    }),
    ("apply_changes", |writer, graph, auth| {
        let write = QuadWrite {
            graph,
            changes: vec![keyword(graph, "late")],
            durability: WAL,
            actor: None,
        };
        writer.apply_changes(auth, write).map(drop)
    }),
    ("set_policy", |writer, graph, auth| {
        let write = PolicyWrite {
            graph,
            policy: paths("/writer"),
            durability: WAL,
        };
        writer.set_policy(auth, write)
    }),
    ("delete_graph", |writer, graph, auth| {
        writer.delete_graph(auth, graph)
    }),
    ("export_rocrate", |writer, graph, auth| {
        writer.export_rocrate(auth, graph).map(drop)
    }),
    ("export_summary", |writer, graph, auth| {
        writer.export_summary(auth, graph).map(drop)
    }),
];

/// A staged call decides by the policy that its change leaves, also by one staged just before.
#[test]
fn staged_calls_refused() {
    each_database(|folder, kind| {
        let node = open(folder, kind, false);
        let mut accepted = Vec::new();
        for (name, call) in STAGED {
            for withdrawn in ["not", "before", "within"] {
                let graph = with_crate(&node, &format!("{name}-{withdrawn}"));
                if withdrawn == "before" {
                    node.set_graph_policy(ALL, &graph, paths("/owner")).unwrap();
                }
                let mut change = node.begin_change([graph.clone()]).unwrap();
                let mut tx = node.store_database().transaction().unwrap();
                let mut writer = change.stage(&mut tx);
                if withdrawn == "within" {
                    let write = PolicyWrite {
                        graph: &graph,
                        policy: paths("/owner"),
                        durability: WAL,
                    };
                    writer.set_policy(ALL, write).unwrap();
                }
                let before = writer.graph_snapshot(&graph).unwrap();
                let result = call(&mut writer, &graph, &by_path("/writer"));
                let kind = result.err().map(|error| error.kind());
                let refused = kind == Some(CraqleErrorKind::Unauthorized);
                if refused != (withdrawn != "not") {
                    accepted.push((*name, withdrawn, kind));
                }
                if refused {
                    assert_eq!(writer.graph_snapshot(&graph).unwrap(), before, "{name}");
                    let policy = writer.graph_state(&graph).unwrap().policy;
                    assert_eq!(policy, paths("/owner"), "{name}");
                }
            }
        }
        assert!(
            accepted.is_empty(),
            "decided wrongly on {kind:?}: {accepted:?}"
        );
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

pub(crate) fn has(node: &CraqleNode, graph: &GraphId, word: &str) -> bool {
    let quads = node.graph_snapshot(graph).unwrap().quads;
    quads.iter().any(|quad| quad.object.0.contains(word))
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
            let batch = node.apply_sparql_update(&auth, &update).unwrap();
            assert_eq!(batch.unwrap().graph, graph);
            assert_eq!(
                ["two", "three"].map(|word| has(&node, &graph, word)),
                [false, true]
            );
            checks.into_inner()
        });
        assert!(decisions[0] > 0);
        assert_eq!(decisions[1], 2 * decisions[0], "evaluations on {kind:?}");
    });
}

/// What an update finds after its wait can lie in another graph, in several ones or nowhere.
#[test]
fn update_finds_graph() {
    each_database(|folder, kind| {
        let node = open(folder, kind, false);
        for (case, marked) in [("other", vec![1]), ("both", vec![0, 1]), ("none", vec![])] {
            let graphs = [0, 1].map(|index| with_crate(&node, &format!("{case}-{index}")));
            let mark = format!("mark-{case}");
            node.apply_changes(ALL, &graphs[0], vec![keyword(&graphs[0], &mark)])
                .unwrap();
            let (named, word, places) = (graphs.clone(), mark.clone(), marked.clone());
            *node.before_graph_lock.lock().unwrap() = Some(Box::new(move |node: &CraqleNode| {
                for (index, graph) in named.iter().enumerate() {
                    // The first graph changes in every case, since the update waits for it.
                    let mut changes = vec![keyword(graph, "touched")];
                    match (index, places.contains(&index)) {
                        (0, false) => changes.push(removed(keyword(graph, &word))),
                        (1, true) => changes.push(keyword(graph, &word)),
                        _ => {}
                    }
                    node.apply_changes(ALL, graph, changes).unwrap();
                }
            }));
            let update = format!(
                "DELETE {{ GRAPH ?g {{ ?g <http://schema.org/keywords> \"{mark}\" }} }} \
                 INSERT {{ GRAPH ?g {{ ?g <http://schema.org/keywords> \"done\" }} }} \
                 WHERE {{ GRAPH ?g {{ ?g <http://schema.org/keywords> \"{mark}\" }} }}"
            );
            let result = node.apply_sparql_update(ALL, &update);
            match case {
                "other" => assert_eq!(result.unwrap().unwrap().graph, graphs[1]),
                "both" => assert!(matches!(
                    result,
                    Err(CraqleError::MultiGraphUpdateUnsupported)
                )),
                _ => assert!(result.unwrap().is_none()),
            }
            let done = graphs.map(|graph| has(&node, &graph, "done"));
            assert_eq!(done, [false, case == "other"], "{case}");
        }
    });
}

/// Policies that are set at the same time get tags of their own. With equal ones, replicas keep
/// the first of them and the author the last.
#[test]
fn policies_converge() {
    each_database(|folder, kind| {
        let nodes = [false, true].map(|synced| open(folder, kind, synced));
        for (round, node) in (0..10).flat_map(|round| nodes.iter().map(move |node| (round, node))) {
            let graph = with_crate(node, &format!("tags-{round}"));
            let before = node.store.graph_tagged_policy(&graph).unwrap().tag.counter;
            let held = node.begin_change([graph.clone()]).unwrap();
            let (signal, started) = mpsc::channel();
            std::thread::scope(|scope| {
                for path in ["/first", "/second"] {
                    let (graph, signal) = (&graph, signal.clone());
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

/// Changes the graph right after its `at`th positive decision, before the call goes on.
pub(crate) struct Interrupted<'a> {
    pub(crate) node: &'a CraqleNode,
    pub(crate) graph: &'a GraphId,
    pub(crate) at: usize,
    pub(crate) checks: AtomicUsize,
    pub(crate) change: fn(&CraqleNode, &GraphId),
}

impl Authorizer for Interrupted<'_> {
    fn authorize(&self, graph: &GraphId, policy: &GraphPolicy, action: Action) -> Decision {
        by_path("/writer")(graph, policy, action)?;
        if graph == self.graph && self.checks.fetch_add(1, Ordering::SeqCst) + 1 == self.at {
            (self.change)(self.node, graph);
        }
        Ok(())
    }
}

/// Stores a text for others only, in one commit with their policy.
pub(crate) fn hide_secret(node: &CraqleNode, graph: &GraphId) {
    let mut jsonld: serde_json::Value =
        serde_json::from_str(&document(graph, "secretword")).unwrap();
    let entities = jsonld["@graph"].as_array_mut().unwrap();
    entities[1]["hasPart"] = serde_json::json!([{"@id": "a.csv"}]);
    entities.push(serde_json::json!({"@id": "a.csv", "@type": "File", "name": "secretword"}));
    node.apply_rocrate_with(ALL, write(graph, &jsonld.to_string(), paths("/owner")))
        .unwrap();
}

#[cfg(feature = "shacl-core")]
fn withdraw(node: &CraqleNode, graph: &GraphId) {
    node.set_graph_policy(ALL, graph, paths("/owner")).unwrap();
}

/// Calls that show content of a graph.
const READS: &[(&str, Read)] = &[
    ("export_rocrate", |node, graph, auth| {
        node.export_rocrate(auth, graph)
    }),
    ("export_rocrate_summary", |node, graph, auth| {
        node.export_rocrate_summary(auth, graph)
    }),
    ("export_rocrate_page", |node, graph, auth| {
        node.export_rocrate_page(auth, graph, 0, 10)
            .map(|page| format!("{page:?}"))
    }),
    ("export_rocrate_page_after", |node, graph, auth| {
        node.export_rocrate_page_after(auth, graph, None, 10)
            .map(|page| format!("{page:?}"))
    }),
    ("describe_subject", |node, graph, auth| {
        let subject_id = graph.as_str();
        node.describe_subject(auth, DescribeRequest { graph, subject_id })
            .map(|found| format!("{found:?}"))
    }),
    ("plan_rocrate_document", |node, graph, auth| {
        node.plan_rocrate_document_checked(auth, graph, &document(graph, "mine"))
            .map(|plan| format!("{plan:?}"))
    }),
    ("plan_patch_data", |node, graph, auth| {
        node.plan_patch_data(auth, &patch(graph))
            .map(|plan| format!("{plan:?}"))
    }),
    ("plan_patch_contextual", |node, graph, auth| {
        node.plan_patch_contextual(auth, &patch(graph))
            .map(|plan| format!("{plan:?}"))
    }),
    ("plan_remove_data", |node, graph, auth| {
        let request = RemoveEntityRequest {
            graph: graph.clone(),
            entity_id: "a.csv".to_owned(),
        };
        node.plan_remove_data(auth, &request)
            .map(|plan| format!("{plan:?}"))
    }),
    ("validate_rocrate_document", |node, graph, auth| {
        let (jsonld, policy) = (document(graph, "mine"), paths("/writer"));
        node.validate_rocrate_document_checked_with_policy(auth, graph.clone(), &jsonld, policy)
            .map(|plan| format!("{plan:?}"))
    }),
    ("validate_create_crate", |node, graph, auth| {
        node.validate_create_crate(auth, request(graph))
            .map(|plan| format!("{plan:?}"))
    }),
    ("preview_rocrate_update", |node, graph, auth| {
        node.preview_rocrate_update(auth, graph, &document(graph, "mine"))
            .map(|plan| format!("{plan:?}"))
    }),
    ("query", |node, _, auth| {
        node.query(auth, "SELECT ?o WHERE { ?s ?p ?o }")
            .map(|rows| format!("{rows:?}"))
    }),
    ("query_in_graphs", |node, graph, auth| {
        let graphs = std::slice::from_ref(graph);
        node.query_in_graphs(auth, graphs, "SELECT ?o WHERE { ?s ?p ?o }")
            .map(|rows| format!("{rows:?}"))
    }),
    #[cfg(feature = "search")]
    ("search_resources", |node, _, auth| {
        node.flush_search_updates()?;
        let (query, limit) = ("first", 1_000);
        node.search_resources(auth, crate::SearchRequest { query, limit })
            .map(|hits| format!("{hits:?}"))
    }),
];

/// Nobody sees a text that no policy ever let them read, whenever it is written during a read.
#[test]
fn reads_match_policy() {
    each_database(|folder, kind| {
        let node = open(folder, kind, false);
        let mut shown = Vec::new();
        for (name, read) in READS {
            for exists in [true, false] {
                for at in 1.. {
                    let graph = match exists {
                        true => with_crate(&node, &format!("{name}-{at}")),
                        false => GraphId::new(&format!("urn:test:rights:new-{name}-{at}")),
                    };
                    let auth = Interrupted {
                        node: &node,
                        graph: &graph,
                        at,
                        checks: AtomicUsize::new(0),
                        change: hide_secret,
                    };
                    let answer = read(&node, &graph, &auth);
                    if let Err(error) = &answer {
                        assert_eq!(error.kind(), CraqleErrorKind::Unauthorized, "{name}");
                    }
                    if auth.checks.into_inner() < at {
                        // Nothing came between, so whoever has the right gets an answer.
                        assert!((at > 1 && answer.is_ok()) || !exists, "{name}: {answer:?}");
                        break;
                    }
                    if answer.is_ok_and(|text| text.contains("secretword")) {
                        shown.push((*name, exists, at));
                    }
                }
            }
        }
        assert!(shown.is_empty(), "shown on {kind:?}: {shown:?}");
    });
}

/// A former reader gets no rows, also while the index waits for commits or cannot follow them.
#[test]
fn lagging_index_hides() {
    each_database(|folder, kind| {
        let node = open(folder, kind, false);
        let reader = by_path("/writer");
        let ask = || format!("{:?}", node.query(&reader, "SELECT ?o WHERE { ?s ?p ?o }"));
        for failing in [false, true] {
            let graph = with_crate(&node, &format!("lagging-{failing}"));
            assert!(ask().contains("first"));
            node.store.pause_index_worker(true);
            node.store
                .arm_index_failure(if failing { 0 } else { usize::MAX });
            hide_secret(&node, &graph);
            let answer = ask();
            assert!(!answer.contains("secretword") && !answer.contains("first"));
            node.store.arm_index_failure(usize::MAX);
            node.store.pause_index_worker(false);
        }
    });
}

/// Neither an error nor a list names a graph to those who may not read it.
#[test]
fn errors_hide_graphs() {
    each_database(|folder, kind| {
        let node = open(folder, kind, true);
        let [mine, hidden, deleted] =
            ["mine", "hidden", "deleted"].map(|name| with_crate(&node, name));
        for graph in [&mine, &hidden] {
            reject(&node, graph);
        }
        for graph in [&hidden, &deleted] {
            node.set_graph_policy(ALL, graph, paths("/owner")).unwrap();
        }
        let auth = by_path("/writer");
        let listed = node.list_rejected_replication_records(&auth).unwrap();
        let graphs: Vec<_> = listed.into_iter().map(|record| record.graph).collect();
        assert_eq!(graphs, [Some(mine)]);

        node.delete_graph(ALL, &deleted).unwrap();
        let error = node.create_crate(&auth, request(&deleted)).unwrap_err();
        assert_eq!(error.kind(), CraqleErrorKind::Unauthorized, "{error}");
        let error = node.create_crate(ALL, request(&deleted)).unwrap_err();
        assert_ne!(error.kind(), CraqleErrorKind::Unauthorized, "{error}");
    });
}

/// A list that could not be checked is an error and not an empty one.
#[test]
fn broken_grants_fail() {
    each_database(|folder, kind| {
        let node = open(folder, kind, true);
        reject(&node, &with_crate(&node, "broken"));
        let grant = PermissionGrant::new("/writer[", PermissionLevel::Write);
        let listed = node.list_rejected_replication_records(&GrantAuthorizer::new(vec![grant]));
        assert!(matches!(
            listed,
            Err(CraqleError::Authorization(
                AuthorizationError::InvalidPattern { .. }
            ))
        ));
    });
}

/// A record without a graph keeps nobody from seeing the others.
#[test]
fn unbound_records_hidden() {
    each_database(|folder, kind| {
        let node = open(folder, kind, true);
        let [bound, unbound] = ["bound", "unbound"].map(|name| with_crate(&node, name));
        reject(&node, &bound);
        let (topic, record) = reject_as(&node, &unbound, None);
        let listed = node.list_rejected_replication_records(ALL).unwrap();
        let graphs: Vec<_> = listed.into_iter().map(|record| record.graph).collect();
        assert_eq!(graphs, [Some(bound)]);
        let single = node.inspect_rejected_replication_record(ALL, topic, record);
        assert!(matches!(single, Err(CraqleError::SyncInputRejected(_))));
    });
}

/// Rules are bound only by those who may read them at the commit.
#[test]
#[cfg(feature = "shacl-core")]
fn unread_rules_refused() {
    use crate::commit_tests::rules::{binding, shape};

    each_database(|folder, kind| {
        let node = open(folder, kind, false);
        let data = with_crate(&node, "data");
        let shapes = GraphId::new("urn:test:rights:shapes");
        node.apply_unchecked(&shapes, shape(&shapes)).unwrap();
        node.set_graph_policy(ALL, &shapes, paths("/writer"))
            .unwrap();
        let auth = Interrupted {
            node: &node,
            graph: &shapes,
            // The decision on the compiled rules, before they are validated and bound.
            at: 3,
            checks: AtomicUsize::new(0),
            change: withdraw,
        };
        let error = node
            .bind_shacl(&auth, &binding(&data, &shapes, false))
            .unwrap_err();
        assert_eq!(error.kind(), CraqleErrorKind::Unauthorized, "{error}");
        assert!(node.shacl_bindings(ALL, &data).unwrap().is_empty());
    });
}
