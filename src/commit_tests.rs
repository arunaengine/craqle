//! Checks that commits of independent graphs overlap and lose no concurrent change.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::time::Duration;

use crate::{
    ActorId, AllowAllAuthorizer, Batch, CraqleNode, CraqleOptions, Dot, EncodedTerm, GraphId,
    MaterializedQuadChange, MutationLookup, MutationStatus, QuadOp, QueryResults, RepairOutcome,
    SearchStorage, VectorClock,
};

const TYPE: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";

fn open_node(root: &std::path::Path) -> Arc<CraqleNode> {
    let options = CraqleOptions::new().with_search_storage(SearchStorage::Memory);
    Arc::new(CraqleNode::open_with_options(root, options).unwrap())
}

fn insert(graph: &GraphId, terms: [&str; 3]) -> MaterializedQuadChange {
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

#[cfg(feature = "shacl-core")]
mod rules {
    use super::{TYPE, insert, open_node};
    use crate::{
        AllowAllAuthorizer, CraqleError, GraphId, MaterializedQuadChange, ShaclBinding,
        ShaclBindingOptions, ShaclError, ShaclValidationState, ShaclWritePolicy,
    };
    use std::sync::Barrier;

    const SHACL: &str = "http://www.w3.org/ns/shacl#";

    fn shape(graph: &GraphId) -> Vec<MaterializedQuadChange> {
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

    fn binding(data: &GraphId, shapes: &GraphId, imports: bool) -> ShaclBinding {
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
}
