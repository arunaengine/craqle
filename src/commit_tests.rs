//! Checks that commits of independent graphs overlap and lose no concurrent change.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use crate::{
    ActorId, AllowAllAuthorizer, Batch, BatchWrite, CraqleNode, CraqleOptions,
    CraqleRequestDurability, Dot, EncodedTerm, GraphId, GraphPolicy, MaterializedQuadChange,
    MutationLookup, MutationStatus, QuadOp, QueryResults, RepairOutcome, SearchStorage,
    VectorClock,
};

pub(crate) const TYPE: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";

fn open_node(root: &std::path::Path) -> Arc<CraqleNode> {
    let options = CraqleOptions::new().with_search_storage(SearchStorage::Memory);
    Arc::new(CraqleNode::open_with_options(root, options).unwrap())
}

pub(crate) fn insert(graph: &GraphId, terms: [&str; 3]) -> MaterializedQuadChange {
    let [subject, predicate, object] = terms.map(|term| match term.starts_with('"') {
        true => EncodedTerm(term.to_owned()),
        false => EncodedTerm(format!("<{term}>")),
    });
    MaterializedQuadChange::Insert {
        graph: graph.clone(),
        subject,
        predicate,
        object,
    }
}

/// Graphs whose commits take different graph locks.
fn separate_graphs(count: usize) -> Vec<GraphId> {
    let mut shards = std::collections::HashSet::new();
    (0..)
        .map(|index| GraphId::new(&format!("urn:test:commits:{index}")))
        .filter(|graph| {
            let term = crate::store::hash_term(&EncodedTerm::from_named_node(&graph.0));
            shards.insert(term.0 % 64)
        })
        .take(count)
        .collect()
}

#[test]
fn separate_commits_overlap() {
    let directory = tempfile::tempdir().unwrap();
    let node = open_node(directory.path());
    let graphs = separate_graphs(4);
    node.store.set_commit_stall(Duration::from_millis(500));
    let start = Barrier::new(graphs.len());
    std::thread::scope(|scope| {
        for graph in &graphs {
            scope.spawn(|| {
                start.wait();
                let change = insert(graph, ["urn:test:subject", TYPE, "urn:test:Thing"]);
                node.apply_unchecked(graph, vec![change]).unwrap();
            });
        }
    });
    assert!(node.store.peak_commit_stalls() >= 2);
}

/// A small generator, so that every run makes the same choices.
pub(crate) struct Choices(pub(crate) u64);

impl Choices {
    pub(crate) fn below(&mut self, limit: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % limit
    }
}

pub(crate) const SHARED_GRAPHS: u64 = 3;

pub(crate) fn shared_graph(index: u64) -> GraphId {
    GraphId::new(&format!("urn:test:shared:{index}"))
}

/// The changes of one author to few shared graphs: additions, and removals of what it added.
pub(crate) fn author_batches(author: u8, count: u64) -> Vec<Batch> {
    let mut choices = Choices(u64::from(author) * 7_919 + 1);
    let actor = ActorId::from_bytes([author; 32]);
    let mut clocks = vec![VectorClock::new(); SHARED_GRAPHS as usize];
    let mut added = vec![Vec::new(); SHARED_GRAPHS as usize];
    (0..count)
        .map(|_| {
            let place = choices.below(SHARED_GRAPHS) as usize;
            let base_clock = clocks[place].clone();
            let counter = base_clock.0.get(&actor).copied().unwrap_or(0) + 1;
            clocks[place].advance(actor, counter);
            let mut ops = Vec::new();
            for _ in 0..=choices.below(3) {
                // Few names, so that authors add the same quads.
                let name =
                    |kind: &str, index: u64| EncodedTerm(format!("<urn:test:{kind}:{index}>"));
                let terms = (
                    name("subject", choices.below(5)),
                    name("predicate", choices.below(3)),
                    name("object", choices.below(4)),
                );
                added[place].push(terms.clone());
                let (subject, predicate, object) = terms;
                let dot = Dot { actor, counter };
                ops.push(QuadOp::Add {
                    subject,
                    predicate,
                    object,
                    dot,
                });
            }
            if choices.below(2) == 0 {
                let known = added[place].len() as u64;
                let (subject, predicate, object) =
                    added[place][choices.below(known) as usize].clone();
                let witnessed = base_clock.clone();
                ops.push(QuadOp::Remove {
                    subject,
                    predicate,
                    object,
                    witnessed,
                });
            }
            Batch {
                graph: shared_graph(place as u64),
                actor,
                counter,
                base_clock,
                ops,
                timestamp: chrono::Utc::now(),
            }
        })
        .collect()
}

pub(crate) fn answers(node: &CraqleNode, sparql: &str) -> Vec<String> {
    let QueryResults::Solutions(rows) = node.query(&AllowAllAuthorizer, sparql).unwrap() else {
        panic!("expected rows");
    };
    let ordered = |row: &HashMap<String, EncodedTerm>| {
        format!("{:?}", row.iter().collect::<BTreeMap<_, _>>())
    };
    let mut rows: Vec<String> = rows.iter().map(ordered).collect();
    rows.sort_unstable();
    rows
}

/// Everything two nodes must agree on after the same changes.
pub(crate) fn assert_same(left: &CraqleNode, right: &CraqleNode) {
    for index in 0..SHARED_GRAPHS {
        let graph = shared_graph(index);
        assert_eq!(
            left.graph_snapshot(&graph).unwrap(),
            right.graph_snapshot(&graph).unwrap()
        );
        assert_eq!(
            left.graph_diagnostics(&graph).unwrap(),
            right.graph_diagnostics(&graph).unwrap()
        );
    }
    for sparql in [
        "SELECT ?g ?s ?p ?o WHERE { GRAPH ?g { ?s ?p ?o } }",
        "SELECT ?s ?o WHERE { ?s <urn:test:predicate:1> ?o }",
        "SELECT ?s WHERE { ?s ?p <urn:test:object:2> }",
        "SELECT ?p (COUNT(*) AS ?n) WHERE { GRAPH ?g { ?s ?p ?o } } GROUP BY ?p",
        "SELECT ?a ?b WHERE { ?a <urn:test:predicate:0> ?o . ?b <urn:test:predicate:2> ?o }",
    ] {
        assert_eq!(answers(left, sparql), answers(right, sparql), "{sparql}");
    }
    for node in [left, right] {
        let report = node.verify_query_indexes(true).unwrap();
        assert!(report.valid, "{report:?}");
    }
}

/// Parallel authors with failing commits end like the same changes one after another, also after
/// the node was opened again.
#[test]
fn parallel_matches_serial() {
    let directory = tempfile::tempdir().unwrap();
    let parallel = open_node(&directory.path().join("parallel"));
    let serial = open_node(&directory.path().join("serial"));
    let authors: Vec<Vec<Batch>> = (1..=6).map(|author| author_batches(author, 40)).collect();
    for batch in authors.iter().flatten() {
        assert!(serial.merge_batch(batch).unwrap().applied);
    }
    let start = Barrier::new(authors.len());
    std::thread::scope(|scope| {
        for (author, batches) in authors.iter().enumerate() {
            let (parallel, start) = (&parallel, &start);
            scope.spawn(move || {
                let mut choices = Choices(author as u64 + 99);
                start.wait();
                for batch in batches {
                    match choices.below(12) {
                        0 => parallel.store.arm_commit_failure(),
                        1 => parallel.store.arm_index_failure(0),
                        _ => {}
                    }
                    // A failed commit changed nothing, so the change is simply made again.
                    while parallel.merge_batch(batch).is_err() {}
                }
            });
        }
    });
    parallel.store.arm_index_failure(usize::MAX);
    parallel.wait_query_index().unwrap();
    assert_same(&parallel, &serial);
    drop(parallel);
    let parallel = open_node(&directory.path().join("parallel"));
    assert_same(&parallel, &serial);
}

/// Ends search in the background, which settles the index and commits whenever a change wakes it.
pub(crate) fn stop_search(node: &CraqleNode) {
    node.search_worker.stop();
    while (node.search_worker.handle.as_ref()).is_some_and(|handle| !handle.is_finished()) {
        std::thread::yield_now();
    }
}

/// A document and its policy are one commit, and one that fails leaves no part of them.
#[test]
fn document_commits_once() {
    let directory = tempfile::tempdir().unwrap();
    let node = open_node(directory.path());
    node.store.pause_index_worker(true);
    let policy = GraphPolicy {
        public: true,
        permission_paths: vec!["/test/path".to_owned()],
    };
    stop_search(&node);
    let settle = || {
        node.wait_query_index().unwrap();
        node.store.read_snapshot().sequence()
    };
    let commits = |change: &dyn Fn()| {
        let before = settle();
        change();
        node.store.read_snapshot().sequence() - before
    };
    let batch = author_batches(1, 1).remove(0);
    let merge = || {
        node.merge_batch_with(BatchWrite {
            batch: &batch,
            policy: Some(policy.clone()),
            durability: CraqleRequestDurability::Durable,
        })
    };
    settle();
    node.store.arm_commit_failure();
    assert!(merge().is_err());
    assert!(!node.contains_graph(&batch.graph).unwrap());
    assert_eq!(commits(&|| assert!(merge().unwrap().applied)), 1);
    assert_eq!(node.graph_policy(&batch.graph).unwrap(), policy);

    let created = GraphId::new("https://example.org/created/");
    let document = serde_json::json!({
        "@context": "https://w3id.org/ro/crate/1.2/context",
        "@graph": [
            {"@id": "ro-crate-metadata.json", "@type": "CreativeWork",
             "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"},
             "about": {"@id": created.as_str()}},
            {"@id": created.as_str(), "@type": "Dataset", "name": "Created",
             "description": "One commit", "datePublished": "2026-12-23",
             "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"}}
        ]
    });
    let create = || {
        node.apply_rocrate_document_checked_with_policy_and_durability_as(
            &AllowAllAuthorizer,
            created.clone(),
            &document.to_string(),
            policy.clone(),
            CraqleRequestDurability::WalAlreadyDurable,
            None,
        )
        .unwrap();
    };
    assert_eq!(commits(&create), 1);
    assert_eq!(node.graph_policy(&created).unwrap(), policy);
}

/// While others write, a query sees every commit that ended before it, and only whole commits.
#[test]
fn queries_see_commits() {
    let directory = tempfile::tempdir().unwrap();
    let node = open_node(directory.path());
    let graph = GraphId::new("urn:test:pairs");
    let done = AtomicBool::new(false);
    let written = AtomicU64::new(0);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let mut index = 0;
            while !done.load(Ordering::SeqCst) {
                let noise = GraphId::new(&format!("urn:test:noise:{}", index % 20));
                let subject = format!("urn:test:noise:subject:{index}");
                let change = insert(
                    &noise,
                    [subject.as_str(), "urn:test:noise", "urn:test:value"],
                );
                node.apply_unchecked(&noise, vec![change]).unwrap();
                index += 1;
            }
        });
        scope.spawn(|| {
            for index in 1..=60 {
                let value = format!("urn:test:value:{index}");
                let subject = format!("urn:test:pair:{index}");
                let pair = ["urn:test:left", "urn:test:right"];
                let changes =
                    pair.map(|side| insert(&graph, [subject.as_str(), side, value.as_str()]));
                node.apply_unchecked(&graph, changes.into()).unwrap();
                written.store(index, Ordering::SeqCst);
            }
            done.store(true, Ordering::SeqCst);
        });
        while !done.load(Ordering::SeqCst) {
            let known = written.load(Ordering::SeqCst);
            let left = answers(&node, "SELECT ?s WHERE { ?s <urn:test:left> ?v }");
            assert!(
                left.len() as u64 >= known,
                "{} rows after {known} commits",
                left.len()
            );
            let whole = answers(
                &node,
                "SELECT ?s WHERE { ?s <urn:test:left> ?v FILTER NOT EXISTS { ?s <urn:test:right> ?v } }",
            );
            assert!(whole.is_empty(), "a commit was seen in part: {whole:?}");
        }
    });
}

/// Between a commit and the update of the caches, reads of the graph show the commit.
#[test]
fn caches_skip_changes() {
    let directory = tempfile::tempdir().unwrap();
    let node = open_node(directory.path());
    let graph = GraphId::new("urn:test:cached");
    let [subject, predicate] =
        ["urn:test:subject", "urn:test:predicate"].map(|name| EncodedTerm(format!("<{name}>")));
    let write = |object: &str| {
        let change = insert(&graph, ["urn:test:subject", "urn:test:predicate", object]);
        node.apply_unchecked(&graph, vec![change]).unwrap();
    };
    let count = || {
        let key = crate::store::GraphSubjectPredicate {
            graph: &graph,
            subject: &subject,
            predicate: &predicate,
        };
        let page = crate::store::PageRequest {
            cursor: crate::store::PageCursor::Offset(0),
            limit: 10,
        };
        let (total, _) = node.store.objects_page(key, page).unwrap();
        let counted = node
            .store
            .count_matching_objects(&graph, &subject, &predicate);
        (total, counted.unwrap())
    };
    // A pass of the worker drops cached rows too, which would hide a stale cache.
    node.store.pause_index_worker(true);
    write("urn:test:first");
    node.wait_query_index().unwrap();
    assert_eq!(count(), (1, 1));
    node.store.set_commit_stall(Duration::from_millis(500));
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| write("urn:test:second"));
        while !node.store.commit_stalled() && !writer.is_finished() {
            std::thread::yield_now();
        }
        assert_eq!(count(), (2, 2));
    });
    assert_eq!(count(), (2, 2));
}

/// Commits that the worker does not settle in time settle the index themselves.
#[test]
fn lag_stays_bounded() {
    let directory = tempfile::tempdir().unwrap();
    let node = open_node(directory.path());
    // The search thread would catch the index up too.
    stop_search(&node);
    let graph = GraphId::new("urn:test:lag");
    let write = |range: std::ops::Range<usize>| {
        let changes = range.map(|index| {
            let subject = format!("urn:test:subject:{index}");
            insert(
                &graph,
                [subject.as_str(), "urn:test:predicate", "urn:test:object"],
            )
        });
        node.apply_unchecked(&graph, changes.collect()).unwrap();
    };
    let waiting = || node.store.waiting_rows();
    node.wait_query_index().unwrap();
    node.store.pause_index_worker(true);
    write(0..1);
    assert_eq!(waiting(), 1);
    // A large change is not left to the worker.
    write(1..2_000);
    assert_eq!(waiting(), 0);
    // Neither is a small one once the oldest change waits for too long. The next commit settles
    // all before it, or itself too.
    let started = std::time::Instant::now();
    let mut index = 2_000;
    loop {
        let before = waiting();
        write(index..index + 1);
        index += 1;
        if waiting() <= before {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "the index never caught up"
        );
    }
    node.store.pause_index_worker(false);
}

/// A receipt states that queries show its change only once the index holds it.
#[test]
fn receipt_awaits_index() {
    let directory = tempfile::tempdir().unwrap();
    let node = open_node(directory.path());
    // The search thread would catch the index up too.
    stop_search(&node);
    let [batch, other] = [1, 2].map(|author| author_batches(author, 1).remove(0));
    node.merge_batch(&other).unwrap();
    node.wait_query_index().unwrap();
    node.store.pause_index_worker(true);
    node.merge_batch(&batch).unwrap();
    let MutationStatus::Known(receipt) = node.replication.receipt_for_batch(&batch).unwrap() else {
        panic!("a merged batch has a receipt");
    };
    let lookup = || MutationLookup {
        graph: receipt.graph.clone(),
        id: receipt.id,
        admission_sequence: Some(receipt.admission_sequence),
    };
    let query_view = || match node.mutation_status(&AllowAllAuthorizer, lookup()).unwrap() {
        MutationStatus::Known(receipt) => receipt.repairs.query_view,
        status => panic!("the receipt is gone: {status:?}"),
    };
    let behind = node.query_index_position().unwrap();
    assert_eq!(query_view(), RepairOutcome::Pending);
    assert_eq!(node.store.waiting_rows(), 1);

    assert!(node.wait_query_index().unwrap() > behind);
    assert_eq!(query_view(), RepairOutcome::Complete);
    node.store.pause_index_worker(false);
}

#[cfg(feature = "shacl-core")]
pub(crate) mod rules {
    use super::{TYPE, insert, open_node};
    use crate::store::BindingPhase;
    use crate::sync::CraqleGraphEvent;
    use crate::{
        ActorId, AllowAllAuthorizer, CraqleError, Dot, EncodedTerm, EventId, GraphId,
        GraphReplicaSnapshot, GraphTombstone, MaterializedQuadChange, MutationId, ReconcileRequest,
        ReconcileSource, RepairMode, RepairOutcome, ShaclBinding, ShaclBindingOptions, ShaclError,
        ShaclValidationState, ShaclWritePolicy, SnapshotQuadState, VectorClock,
    };
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Barrier, Mutex, mpsc};
    use std::time::Duration;

    const SHACL: &str = "http://www.w3.org/ns/shacl#";

    pub(crate) fn shape(graph: &GraphId) -> Vec<MaterializedQuadChange> {
        let shacl = |name: &str| format!("{SHACL}{name}");
        let count = "\"1\"^^<http://www.w3.org/2001/XMLSchema#integer>";
        vec![
            insert(graph, ["urn:test:shape", TYPE, &shacl("NodeShape")]),
            insert(
                graph,
                ["urn:test:shape", &shacl("targetNode"), "urn:test:focus"],
            ),
            insert(
                graph,
                ["urn:test:shape", &shacl("property"), "urn:test:property"],
            ),
            insert(graph, ["urn:test:property", TYPE, &shacl("PropertyShape")]),
            insert(
                graph,
                ["urn:test:property", &shacl("path"), "urn:test:value"],
            ),
            insert(graph, ["urn:test:property", &shacl("minCount"), count]),
        ]
    }

    pub(crate) fn binding(data: &GraphId, shapes: &GraphId, imports: bool) -> ShaclBinding {
        ShaclBinding {
            data_graph: data.clone(),
            shapes_graph: shapes.clone(),
            policy: ShaclWritePolicy::Advisory,
            validation_options: ShaclBindingOptions {
                allow_local_imports: imports,
                ..ShaclBindingOptions::default()
            },
        }
    }

    #[test]
    fn bound_graphs_exclusive() {
        let directory = tempfile::tempdir().unwrap();
        let node = open_node(directory.path());
        let [data, shapes, imported, other] = ["data", "shapes", "imported", "other"]
            .map(|name| GraphId::new(&format!("urn:{name}")));
        let imports = "http://www.w3.org/2002/07/owl#imports";
        node.apply_unchecked(&imported, shape(&imported)).unwrap();
        let import = insert(&shapes, ["urn:test:ontology", imports, imported.as_str()]);
        node.apply_unchecked(&shapes, vec![import]).unwrap();
        for graph in [&data, &other] {
            let change = insert(graph, ["urn:test:focus", "urn:test:value", "urn:test:one"]);
            node.apply_unchecked(graph, vec![change]).unwrap();
        }
        let shared = |graph: &GraphId| node.store.rules_guard(graph).unwrap().is_shared();
        assert!(
            [&data, &shapes, &imported, &other]
                .map(shared)
                .iter()
                .all(|shared| *shared)
        );

        let binding = binding(&data, &shapes, true);
        node.bind_shacl(&AllowAllAuthorizer, &binding).unwrap();
        assert_eq!(
            [&data, &shapes, &imported, &other].map(shared),
            [false, false, false, true]
        );

        node.unbind_shacl(&AllowAllAuthorizer, &data, &shapes)
            .unwrap();
        assert!(
            [&data, &shapes, &imported]
                .map(shared)
                .iter()
                .all(|shared| *shared)
        );
    }

    /// A commit to the shapes graph overlaps the binding that names it for the first time.
    #[test]
    fn binding_sees_commits() {
        let directory = tempfile::tempdir().unwrap();
        let node = open_node(directory.path());
        for round in 0..60 {
            let data = GraphId::new(&format!("urn:test:race:data:{round}"));
            let shapes = GraphId::new(&format!("urn:test:race:shapes:{round}"));
            let value = insert(&data, ["urn:test:focus", "urn:test:value", "urn:test:one"]);
            node.apply_unchecked(&data, vec![value]).unwrap();
            node.apply_unchecked(&shapes, shape(&shapes)).unwrap();
            let start = Barrier::new(2);
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    start.wait();
                    let binding = binding(&data, &shapes, false);
                    let changed = |error: &CraqleError| {
                        matches!(
                            error,
                            CraqleError::Shacl(ShaclError::SchemaChangedDuringValidation { .. })
                        )
                    };
                    // A binding is refused while its shapes change, and then made again.
                    while let Err(error) = node.bind_shacl(&AllowAllAuthorizer, &binding) {
                        assert!(changed(&error), "round {round}: {error}");
                    }
                });
                scope.spawn(|| {
                    start.wait();
                    let closed = "\"2\"^^<http://www.w3.org/2001/XMLSchema#integer>";
                    let predicate = format!("{SHACL}minCount");
                    let change = insert(&shapes, ["urn:test:other", &predicate, closed]);
                    let target = format!("{SHACL}targetNode");
                    let path = format!("{SHACL}path");
                    let changes = vec![
                        insert(
                            &shapes,
                            ["urn:test:other", TYPE, &format!("{SHACL}PropertyShape")],
                        ),
                        insert(&shapes, ["urn:test:other", &target, "urn:test:focus"]),
                        insert(&shapes, ["urn:test:other", &path, "urn:test:value"]),
                        change,
                    ];
                    node.apply_unchecked(&shapes, changes).unwrap();
                });
            });
            node.replication.replay_pending_bindings().unwrap();
            let statuses = node.store.shacl_binding_statuses(&data).unwrap();
            let version = node.store.graph_version_digest(&shapes).unwrap();
            assert_eq!(statuses.len(), 1);
            assert_eq!(statuses[0].shapes_version, version, "round {round}");
            assert_eq!(
                statuses[0].state,
                ShaclValidationState::Invalid,
                "round {round}"
            );
        }
    }

    /// A snapshot of rules cannot mark its receipt complete while a concurrent bind kept old rules.
    #[test]
    fn binding_sees_snapshot() {
        let directory = tempfile::tempdir().unwrap();
        let node = open_node(directory.path());
        let data = GraphId::new("urn:test:snap:data");
        let shapes = GraphId::new("urn:test:snap:shapes");
        let value = insert(&data, ["urn:test:focus", "urn:test:value", "urn:test:one"]);
        node.apply_unchecked(&data, vec![value]).unwrap();
        node.apply_unchecked(&shapes, shape(&shapes)).unwrap();

        let mut snapshot = node.graph_snapshot(&shapes).unwrap();
        let dot = Dot {
            actor: ActorId::from_bytes([9; 32]),
            counter: 1,
        };
        snapshot.clock.advance(dot.actor, dot.counter);
        let term = |value: &str| match value.starts_with('"') {
            true => EncodedTerm(value.to_owned()),
            false => EncodedTerm(format!("<{value}>")),
        };
        let closed = "\"2\"^^<http://www.w3.org/2001/XMLSchema#integer>";
        for triple in [
            ["urn:test:other", TYPE, &format!("{SHACL}PropertyShape")],
            [
                "urn:test:other",
                &format!("{SHACL}targetNode"),
                "urn:test:focus",
            ],
            ["urn:test:other", &format!("{SHACL}path"), "urn:test:value"],
            ["urn:test:other", &format!("{SHACL}minCount"), closed],
        ] {
            snapshot.quads.push(SnapshotQuadState {
                subject: term(triple[0]),
                predicate: term(triple[1]),
                object: term(triple[2]),
                dots: vec![dot],
            });
        }

        let (tx_in, rx_in) = mpsc::channel();
        let (tx_out, rx_out) = mpsc::channel();
        let rx_out = Arc::new(Mutex::new(rx_out));
        let fired = Arc::new(AtomicBool::new(false));
        let hook = node.store.set_binding_hook(Arc::new(move |phase| {
            if phase == BindingPhase::StagePending && !fired.swap(true, Ordering::SeqCst) {
                let _ = tx_in.send(());
                let _ = rx_out
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_millis(150));
            }
        }));
        let installed = std::thread::scope(|scope| {
            let (node, data, shapes) = (&node, &data, &shapes);
            let bind = scope.spawn(move || {
                rx_in.recv().unwrap();
                let rule = binding(data, shapes, false);
                node.bind_shacl(&AllowAllAuthorizer, &rule).unwrap();
                let _ = tx_out.send(());
            });
            let installed = node.replication.install_with_receipt(&snapshot).unwrap();
            bind.join().unwrap();
            installed
        });
        drop(hook);

        let receipt = installed.receipt.unwrap();
        assert_eq!(receipt.repairs.shacl, RepairOutcome::Complete);
        let statuses = node.store.shacl_binding_statuses(&data).unwrap();
        let version = node.store.graph_version_digest(&shapes).unwrap();
        assert_eq!(statuses.len(), 1);
        assert_eq!(statuses[0].shapes_version, version);
        assert_eq!(statuses[0].state, ShaclValidationState::Invalid);
    }

    /// A repair of a shapes graph cannot resurrect a binding removed at the same time.
    #[test]
    fn unbind_survives_repair() {
        let directory = tempfile::tempdir().unwrap();
        let node = open_node(directory.path());
        let data = GraphId::new("urn:test:repair:data");
        let shapes = GraphId::new("urn:test:repair:shapes");
        let value = insert(&data, ["urn:test:focus", "urn:test:value", "urn:test:one"]);
        node.apply_unchecked(&data, vec![value]).unwrap();
        node.apply_unchecked(&shapes, shape(&shapes)).unwrap();
        let rule = binding(&data, &shapes, false);
        node.bind_shacl(&AllowAllAuthorizer, &rule).unwrap();

        let empty = node
            .graph_snapshot(&GraphId::new("urn:test:repair:absent"))
            .unwrap();
        let snapshot = GraphReplicaSnapshot {
            graph: shapes.clone(),
            ..empty
        };
        let digest = *blake3::hash(&postcard::to_allocvec(&snapshot).unwrap()).as_bytes();
        let request = ReconcileRequest {
            id: MutationId::new(),
            graph: shapes.clone(),
            mode: RepairMode::Apply,
            source: ReconcileSource::HealthySnapshot {
                source: "peer".to_owned(),
                digest,
                snapshot,
            },
        };

        let (tx_in, rx_in) = mpsc::channel();
        let (tx_out, rx_out) = mpsc::channel();
        let rx_out = Arc::new(Mutex::new(rx_out));
        let fired = Arc::new(AtomicBool::new(false));
        let hook = node.store.set_binding_hook(Arc::new(move |phase| {
            if phase == BindingPhase::StagePending && !fired.swap(true, Ordering::SeqCst) {
                let _ = tx_in.send(());
                let _ = rx_out
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_millis(150));
            }
        }));
        std::thread::scope(|scope| {
            let (node, data, shapes) = (&node, &data, &shapes);
            let unbind = scope.spawn(move || {
                rx_in.recv().unwrap();
                node.unbind_shacl(&AllowAllAuthorizer, data, shapes)
                    .unwrap();
                let _ = tx_out.send(());
            });
            node.reconcile_graph(&AllowAllAuthorizer, request).unwrap();
            unbind.join().unwrap();
        });
        drop(hook);

        assert!(
            node.shacl_bindings(&AllowAllAuthorizer, &data)
                .unwrap()
                .is_empty()
        );
        assert!(node.pending_shacl_queue().unwrap().is_empty());
    }

    /// Deleting a shapes graph while its binding is removed must not fail as damaged storage.
    #[test]
    fn delete_survives_unbind() {
        let directory = tempfile::tempdir().unwrap();
        let node = open_node(directory.path());
        let data = GraphId::new("urn:test:del:data");
        let shapes = GraphId::new("urn:test:del:shapes");
        let value = insert(&data, ["urn:test:focus", "urn:test:value", "urn:test:one"]);
        node.apply_unchecked(&data, vec![value]).unwrap();
        node.apply_unchecked(&shapes, shape(&shapes)).unwrap();
        let rule = binding(&data, &shapes, false);
        node.bind_shacl(&AllowAllAuthorizer, &rule).unwrap();

        let (tx_in, rx_in) = mpsc::channel();
        let (tx_out, rx_out) = mpsc::channel();
        let rx_out = Arc::new(Mutex::new(rx_out));
        let fired = Arc::new(AtomicBool::new(false));
        let hook = node.store.set_binding_hook(Arc::new(move |phase| {
            if phase == BindingPhase::AfterKeys && !fired.swap(true, Ordering::SeqCst) {
                let _ = tx_in.send(());
                let _ = rx_out
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_millis(150));
            }
        }));
        std::thread::scope(|scope| {
            let (node, data, shapes) = (&node, &data, &shapes);
            let unbind = scope.spawn(move || {
                rx_in.recv().unwrap();
                node.unbind_shacl(&AllowAllAuthorizer, data, shapes)
                    .unwrap();
                let _ = tx_out.send(());
            });
            node.delete_graph(&AllowAllAuthorizer, shapes).unwrap();
            unbind.join().unwrap();
        });
        drop(hook);

        assert!(!node.contains_graph(&shapes).unwrap());
    }

    /// Applying a replicated delete record while its binding is removed must not fail as damage.
    #[test]
    fn tombstone_survives_unbind() {
        let directory = tempfile::tempdir().unwrap();
        let node = open_node(directory.path());
        let data = GraphId::new("urn:test:tomb:data");
        let shapes = GraphId::new("urn:test:tomb:shapes");
        let value = insert(&data, ["urn:test:focus", "urn:test:value", "urn:test:one"]);
        node.apply_unchecked(&data, vec![value]).unwrap();
        node.apply_unchecked(&shapes, shape(&shapes)).unwrap();
        let rule = binding(&data, &shapes, false);
        node.bind_shacl(&AllowAllAuthorizer, &rule).unwrap();

        let actor = ActorId::from_bytes([7; 32]);
        let mut clock = VectorClock::default();
        clock.advance(actor, 1);
        let tombstone = GraphTombstone {
            graph: shapes.clone(),
            delete_event: EventId::graph_delete(&shapes, actor, &clock),
            delete_actor: actor,
            delete_clock: clock,
        };
        let record = irokle::reducer::EventRecord {
            event: CraqleGraphEvent::GraphDeleted { tombstone },
            meta: irokle::reducer::OpMeta {
                op_id: irokle::OpId::from_bytes([7; 32]),
                actor_id: irokle::ActorId::from_bytes([7; 32]),
                actor_seq: 1,
                observed_clock: irokle::ActorClock::default(),
            },
        };

        let (tx_in, rx_in) = mpsc::channel();
        let (tx_out, rx_out) = mpsc::channel();
        let rx_out = Arc::new(Mutex::new(rx_out));
        let fired = Arc::new(AtomicBool::new(false));
        let hook = node.store.set_binding_hook(Arc::new(move |phase| {
            if phase == BindingPhase::AfterKeys && !fired.swap(true, Ordering::SeqCst) {
                let _ = tx_in.send(());
                let _ = rx_out
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_millis(150));
            }
        }));
        std::thread::scope(|scope| {
            let (node, data, shapes) = (&node, &data, &shapes);
            let unbind = scope.spawn(move || {
                rx_in.recv().unwrap();
                node.unbind_shacl(&AllowAllAuthorizer, data, shapes)
                    .unwrap();
                let _ = tx_out.send(());
            });
            node.replication.apply_delete_record(&record).unwrap();
            unbind.join().unwrap();
        });
        drop(hook);

        assert!(!node.contains_graph(&shapes).unwrap());
    }

    /// Removing a binding right after a snapshot clears its pending mark and completes the receipt.
    #[test]
    fn unbind_clears_pending() {
        let directory = tempfile::tempdir().unwrap();
        let node = open_node(directory.path());
        let data = GraphId::new("urn:test:mark:data");
        let shapes = GraphId::new("urn:test:mark:shapes");
        let value = insert(&data, ["urn:test:focus", "urn:test:value", "urn:test:one"]);
        node.apply_unchecked(&data, vec![value]).unwrap();
        node.apply_unchecked(&shapes, shape(&shapes)).unwrap();
        let rule = binding(&data, &shapes, false);
        node.bind_shacl(&AllowAllAuthorizer, &rule).unwrap();

        let mut snapshot = node.graph_snapshot(&shapes).unwrap();
        let dot = Dot {
            actor: ActorId::from_bytes([8; 32]),
            counter: 1,
        };
        snapshot.clock.advance(dot.actor, dot.counter);
        snapshot.quads.push(SnapshotQuadState {
            subject: EncodedTerm("<urn:test:extra>".to_owned()),
            predicate: EncodedTerm("<urn:test:is>".to_owned()),
            object: EncodedTerm("<urn:test:here>".to_owned()),
            dots: vec![dot],
        });

        let fired = Arc::new(AtomicBool::new(false));
        let pending_after = Arc::new(AtomicBool::new(true));
        let hook_node = Arc::clone(&node);
        let hook_data = data.clone();
        let hook_shapes = shapes.clone();
        let hook_pending = Arc::clone(&pending_after);
        let hook = node.store.set_binding_hook(Arc::new(move |phase| {
            if phase == BindingPhase::BeforeJudged && !fired.swap(true, Ordering::SeqCst) {
                hook_node
                    .unbind_shacl(&AllowAllAuthorizer, &hook_data, &hook_shapes)
                    .unwrap();
                let pending = hook_node.store.shacl_graph_pending(&hook_data).unwrap();
                hook_pending.store(pending, Ordering::SeqCst);
            }
        }));
        let installed = node.replication.install_with_receipt(&snapshot).unwrap();
        drop(hook);

        assert!(!pending_after.load(Ordering::SeqCst));
        assert!(!node.store.shacl_graph_pending(&data).unwrap());
        assert!(node.pending_shacl_queue().unwrap().is_empty());
        assert_eq!(
            installed.receipt.unwrap().repairs.shacl,
            RepairOutcome::Complete
        );

        let other_data = GraphId::new("urn:test:mark:other");
        let first_shapes = GraphId::new("urn:test:mark:first");
        let second_shapes = GraphId::new("urn:test:mark:second");
        let initial = insert(
            &other_data,
            ["urn:test:focus", "urn:test:value", "urn:test:one"],
        );
        node.apply_unchecked(&other_data, vec![initial]).unwrap();
        node.apply_unchecked(&first_shapes, shape(&first_shapes))
            .unwrap();
        node.apply_unchecked(&second_shapes, shape(&second_shapes))
            .unwrap();
        let first_rule = binding(&other_data, &first_shapes, false);
        let second_rule = binding(&other_data, &second_shapes, false);
        node.bind_shacl(&AllowAllAuthorizer, &first_rule).unwrap();
        node.bind_shacl(&AllowAllAuthorizer, &second_rule).unwrap();

        node.replication.arm_settle_failure();
        let added = insert(
            &other_data,
            ["urn:test:focus", "urn:test:value", "urn:test:two"],
        );
        node.apply_unchecked(&other_data, vec![added]).unwrap();
        assert!(node.store.shacl_graph_pending(&other_data).unwrap());

        node.unbind_shacl(&AllowAllAuthorizer, &other_data, &first_shapes)
            .unwrap();
        assert!(node.store.shacl_graph_pending(&other_data).unwrap());

        node.bind_shacl(&AllowAllAuthorizer, &second_rule).unwrap();
        assert!(!node.store.shacl_graph_pending(&other_data).unwrap());
        assert!(node.pending_shacl_queue().unwrap().is_empty());
    }
}

// Changes that wait for the index when a store closes get their search numbers at the next opening.
// Those go on behind the ones given out before, or a wait for the search ends too early.
#[cfg(feature = "search")]
#[test]
fn numbers_survive_restart() {
    let dir = tempfile::tempdir().unwrap();
    let graph = GraphId::new("urn:test:restart");
    let write = |node: &CraqleNode, word| {
        let quad = insert(
            &graph,
            [graph.as_str(), "http://schema.org/description", word],
        );
        let changed = node.apply_changes(&AllowAllAuthorizer, &graph, vec![quad]);
        changed.unwrap();
    };
    let node = CraqleNode::open(dir.path()).unwrap();
    for word in ["\"first\"", "\"second\"", "\"third\""] {
        write(&node, word);
        node.flush_search_updates().unwrap();
    }
    let before = node.store.current_dirty_token();
    stop_search(&node);
    node.store.pause_index_worker(true);
    write(&node, "\"fourth\"");
    assert_eq!(node.store.waiting_rows(), 1);
    drop(node);

    let node = CraqleNode::open(dir.path()).unwrap();
    assert!(node.store.current_dirty_token() > before);
    node.flush_search_updates().unwrap();
    let request = crate::SearchRequest {
        query: "fourth",
        limit: 10,
    };
    let hits = node.search(&AllowAllAuthorizer, request).unwrap();
    assert_eq!(hits.len(), 1);
}

/// A store that the release at revision 1654f49 wrote, see `tests/restart_recovery.rs`.
const OLDER_STORE: &[u8] = include_bytes!("../tests/fixtures/older_store.golden");

fn older_store() -> tempfile::TempDir {
    let folder = tempfile::tempdir().unwrap();
    let files: Vec<(String, u64, Vec<u8>)> = postcard::from_bytes(OLDER_STORE).unwrap();
    for (name, length, bytes) in files {
        let path = folder.path().join(&name);
        if name.ends_with('/') {
            std::fs::create_dir(path).unwrap();
            continue;
        }
        std::fs::write(&path, bytes).unwrap();
        let file = std::fs::File::options().write(true).open(path).unwrap();
        file.set_len(length).unwrap();
    }
    folder
}

/// The first opening converts an older store in several commits. Wherever it stops, every graph,
/// policy and answer of the next one is what the release gave, and its worker ends the index.
#[test]
fn stopped_opening_resumes() {
    let left = &crate::store::COMMITS_LEFT;
    for stop in 0.. {
        let folder = older_store();
        let options = || CraqleOptions::new().with_search_storage(SearchStorage::Memory);
        left.set(stop);
        let first = CraqleNode::open_with_options(folder.path(), options());
        left.set(usize::MAX);
        let whole = first.is_ok();
        drop(first);

        let node = open_node(folder.path());
        let mut graphs = node.graphs().unwrap();
        graphs.sort_by(|left, right| left.as_str().cmp(right.as_str()));
        let mut found = blake3::Hasher::new();
        for graph in &graphs {
            let state = (
                node.graph_policy(graph).unwrap(),
                node.graph_snapshot(graph).unwrap(),
            );
            found.update(&postcard::to_allocvec(&state).unwrap());
        }
        for row in answers(&node, "SELECT ?g ?s ?p ?o WHERE { GRAPH ?g { ?s ?p ?o } }") {
            found.update(row.as_bytes());
        }
        assert_eq!(
            found.finalize().to_hex().as_str(),
            "1b2bdff1c25f6b84fa302f08835981da08e500d23cbeea2f1198adafa8936cee",
            "after {stop} commits"
        );
        node.schedule_search_update();
        let deadline = Instant::now() + Duration::from_secs(180);
        while !(node.verify_query_indexes(true)).is_ok_and(|index| index.valid) {
            assert!(Instant::now() < deadline, "no index after {stop} commits");
            std::thread::yield_now();
        }
        if whole {
            assert!(stop > 1, "the opening converted nothing");
            break;
        }
    }
}
