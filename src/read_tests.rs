//! Checks that reads and updates of one graph decide by the state that they show or change.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::time::Duration;

use crate::rights_tests::{ALL, has, keyword, open, removed, with_crate};
use crate::shared_tests::each_database;
use crate::{CraqleErrorKind, CraqleNode, UpdateOptions};
#[cfg(feature = "shacl-core")]
use {
    crate::rights_tests::{Interrupted, by_path, hide_secret, paths},
    crate::staged_tests::document,
    crate::{
        AuthorizationError, Authorizer, CraqleError, EncodedTerm, GraphId, MaterializedQuadChange,
        Result,
    },
    std::sync::atomic::AtomicUsize,
};

/// Replaces a keyword in every graph that has it.
fn replace_mark(mark: &str) -> String {
    let word = "?g <http://schema.org/keywords>";
    format!(
        "DELETE {{ GRAPH ?g {{ {word} \"{mark}\" }} }} INSERT {{ GRAPH ?g {{ {word} \"done\" }} }} \
         WHERE {{ GRAPH ?g {{ {word} \"{mark}\" }} }}"
    )
}

/// All evaluations of an update share its deadline, in the graph it began with and in another one.
#[test]
fn update_shares_deadline() {
    const DEADLINE: Duration = Duration::from_secs(2);
    each_database(|folder, kind| {
        let node = open(folder, kind, false);
        let mut options = UpdateOptions::default();
        options.limits.deadline = Some(DEADLINE);
        let write = |node: &CraqleNode, graph: &GraphId, changes: Vec<_>| {
            node.replication
                .local_apply_changes(graph, changes)
                .unwrap();
        };
        let ends = [false, true].map(|moves| {
            let graphs =
                ["first", "other"].map(|name| with_crate(&node, &format!("{name}-{moves}")));
            let mark = format!("mark-{moves}");
            node.apply_changes(ALL, &graphs[0], vec![keyword(&graphs[0], &mark)])
                .unwrap();
            let ([first, other], word) = (graphs.clone(), mark.clone());
            // The hooks let the deadline pass, so nothing depends on how fast an evaluation is.
            *node.before_graph_lock.lock().unwrap() = Some(Box::new(move |node: &CraqleNode| {
                if !moves {
                    write(node, &first, vec![keyword(&first, "touched")]);
                    return std::thread::sleep(DEADLINE);
                }
                // Each wait leaves enough for an evaluation, but both together do not.
                let part = DEADLINE * 3 / 5;
                write(node, &other, vec![keyword(&other, &word)]);
                write(node, &first, vec![removed(keyword(&first, &word))]);
                *node.before_graph_lock.lock().unwrap() =
                    Some(Box::new(move |node: &CraqleNode| {
                        write(node, &other, vec![keyword(&other, "touched")]);
                        std::thread::sleep(part);
                    }));
                std::thread::sleep(part);
            }));
            let result = node.apply_sparql_update_with_options(ALL, &replace_mark(&mark), &options);
            let done = graphs.map(|graph| has(&node, &graph, "done"));
            (result.err().map(|error| error.kind()), done)
        });
        assert_eq!(ends, [(Some(CraqleErrorKind::QueryLimit), [false; 2]); 2]);
    });
}

/// A document is prepared from a graph only under the policy that let the caller in.
#[test]
#[cfg(feature = "shacl-core")]
fn preparation_checks_policy() {
    each_database(|folder, kind| {
        let node = open(folder, kind, false);
        let options = crate::PrepareRoCrateOptions::default();
        // Nothing comes between in the second case, since the right is asked for only once.
        for (at, kind) in [(1, Some(CraqleErrorKind::StalePreparedState)), (2, None)] {
            let graph = with_crate(&node, &format!("prepared-{at}"));
            let jsonld = document(&graph, "mine");
            let auth = Interrupted {
                node: &node,
                graph: &graph,
                at,
                checks: AtomicUsize::new(0),
                change: hide_secret,
            };
            let prepared = node.prepare_rocrate_document(&auth, &graph, &jsonld, &options);
            assert_eq!(prepared.err().map(|error| error.kind()), kind, "{at}");
        }
    });
}

/// Rules that every keyword of `data` breaks, as its value is no number.
#[cfg(feature = "shacl-core")]
fn number_rules(shapes: &GraphId, data: &GraphId) -> Vec<MaterializedQuadChange> {
    let sh = |name: &str| format!("http://www.w3.org/ns/shacl#{name}");
    let rdf_type = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type".to_owned();
    let term = |text: &str| EncodedTerm(format!("<{text}>"));
    let (shape, property) = ("urn:test:shape", "urn:test:property");
    [
        (shape, rdf_type.clone(), sh("NodeShape")),
        (shape, sh("targetNode"), data.as_str().to_owned()),
        (shape, sh("property"), property.to_owned()),
        (property, rdf_type, sh("PropertyShape")),
        (
            property,
            sh("path"),
            "http://schema.org/keywords".to_owned(),
        ),
        (
            property,
            sh("datatype"),
            "http://www.w3.org/2001/XMLSchema#integer".to_owned(),
        ),
    ]
    .map(
        |(subject, predicate, object)| MaterializedQuadChange::Insert {
            graph: shapes.clone(),
            subject: term(subject),
            predicate: term(&predicate),
            object: term(&object),
        },
    )
    .into()
}

/// A graph that `/writer` may not read. Its name comes before those of the other graphs.
#[cfg(feature = "shacl-core")]
const HIDDEN: &str = "urn:test:hidden";

/// Stores a graph without a crate that only those of the path may read.
#[cfg(feature = "shacl-core")]
fn with_rules(node: &CraqleNode, name: &str, path: &str) -> GraphId {
    let graph = GraphId::new(name);
    node.apply_unchecked(&graph, vec![keyword(&graph, "word")])
        .unwrap();
    node.set_graph_policy(ALL, &graph, paths(path)).unwrap();
    graph
}

#[cfg(feature = "shacl-core")]
fn import(graph: &GraphId, imported: &str) -> MaterializedQuadChange {
    MaterializedQuadChange::Insert {
        graph: graph.clone(),
        subject: EncodedTerm::from_named_node(&graph.0),
        predicate: EncodedTerm("<http://www.w3.org/2002/07/owl#imports>".to_owned()),
        object: EncodedTerm(format!("<{imported}>")),
    }
}

#[cfg(feature = "shacl-core")]
fn advisory(data: &GraphId, shapes: &GraphId) -> crate::ShaclBinding {
    crate::ShaclBinding {
        data_graph: data.clone(),
        shapes_graph: shapes.clone(),
        policy: crate::ShaclWritePolicy::Advisory,
        validation_options: crate::ShaclBindingOptions::default(),
    }
}

/// The graph that a refusal names, or what came instead.
#[cfg(feature = "shacl-core")]
fn refused<T: std::fmt::Debug>(result: Result<T>) -> String {
    match result {
        Err(CraqleError::Authorization(AuthorizationError::PermissionDenied { graph, .. })) => {
            graph
        }
        other => format!("{other:?}"),
    }
}

/// An error about rules names no import from content that the caller may not read.
#[test]
#[cfg(feature = "shacl-core")]
fn compilation_checks_policy() {
    type Compile = fn(&CraqleNode, &GraphId, &dyn Authorizer, bool) -> Result<()>;
    let calls: [(&str, Compile); 2] = [
        ("compile_shacl", |node, rules, auth, imports| {
            let options = crate::ShaclCompileOptions {
                allow_local_imports: imports,
                ..Default::default()
            };
            node.compile_shacl(auth, rules, &options).map(drop)
        }),
        ("bind_shacl", |node, rules, auth, imports| {
            let mut binding = advisory(&GraphId::new("urn:test:rights:data"), rules);
            binding.validation_options.allow_local_imports = imports;
            node.bind_shacl(auth, &binding).map(drop)
        }),
    ];
    each_database(|folder, kind| {
        let node = open(folder, kind, false);
        with_crate(&node, "data");
        with_rules(&node, HIDDEN, "/owner");
        let (mut named, mut expected) = (Vec::new(), Vec::new());
        for (call, compile) in calls {
            let cases = [
                ("closed", false),
                ("closed", true),
                ("opened", true),
                ("nested", true),
            ];
            for (case, imports) in cases {
                let name = format!("urn:test:rights:{call}-{case}-{imports}");
                let rules = with_rules(&node, &name, "/writer");
                let mut change: fn(&CraqleNode, &GraphId) = |node, rules| {
                    node.set_graph_policy(ALL, rules, paths("/owner")).unwrap();
                    node.apply_unchecked(rules, vec![import(rules, HIDDEN)])
                        .unwrap();
                };
                let mut closed = rules.clone();
                if case != "closed" {
                    let inner = with_rules(&node, &format!("{name}:inner"), "/writer");
                    node.apply_unchecked(&rules, vec![import(&rules, inner.as_str())])
                        .unwrap();
                    closed = inner;
                }
                if case == "opened" {
                    // The imported rules are opened once their own import is gone.
                    node.apply_unchecked(&closed, vec![import(&closed, HIDDEN)])
                        .unwrap();
                    node.set_graph_policy(ALL, &closed, paths("/owner"))
                        .unwrap();
                    change = |node, rules| {
                        let inner = GraphId::new(&format!("{}:inner", rules.as_str()));
                        node.apply_unchecked(&inner, vec![removed(import(&inner, HIDDEN))])
                            .unwrap();
                        node.set_graph_policy(ALL, &inner, paths("/writer"))
                            .unwrap();
                    };
                }
                if case == "nested" {
                    // Nothing changes, but the imports of the imported rules are closed.
                    let deep = with_rules(&node, &format!("{name}:deep"), "/owner");
                    node.apply_unchecked(&deep, vec![import(&deep, "urn:test:private")])
                        .unwrap();
                    node.apply_unchecked(&closed, vec![import(&closed, deep.as_str())])
                        .unwrap();
                    closed = deep;
                    change = |_, _| {};
                }
                let auth = Interrupted {
                    node: &node,
                    graph: &rules,
                    at: 1,
                    checks: AtomicUsize::new(0),
                    change,
                };
                named.push((call, case, refused(compile(&node, &rules, &auth, imports))));
                expected.push((call, case, closed.as_str().to_owned()));
            }
        }
        assert_eq!(named, expected);
    });
}

/// A refusal names the closed rules, not what they import, whose name comes first.
#[test]
#[cfg(feature = "shacl-core")]
fn refusals_follow_imports() {
    each_database(|folder, kind| {
        let node = open(folder, kind, false);
        let data = with_crate(&node, "data");
        let root = with_rules(&node, "urn:test:rules", "/writer");
        let inner = with_rules(&node, "urn:test:inner", "/owner");
        with_rules(&node, HIDDEN, "/owner");
        node.apply_unchecked(&inner, vec![import(&inner, HIDDEN)])
            .unwrap();
        let mut changes = number_rules(&root, &data);
        changes.push(import(&root, inner.as_str()));
        node.apply_unchecked(&root, changes).unwrap();

        let options = crate::ShaclCompileOptions {
            allow_local_imports: true,
            ..Default::default()
        };
        let schema = node.compile_shacl(ALL, &root, &options).unwrap();
        let policy = node.compile_rocrate_policy(ALL, &root, &options).unwrap();
        let mut binding = advisory(&data, &root);
        binding.validation_options.allow_local_imports = true;
        let mut state = node.bind_shacl(ALL, &binding).unwrap();

        let auth = &by_path("/writer");
        let (jsonld, limits) = (document(&data, "mine"), Default::default());
        let mut named = vec![
            refused(node.validate_shacl(auth, &data, &schema, &limits)),
            refused(node.validate_shacl_delta(auth, &data, &schema, &[], &limits)),
            refused(node.conforms_shacl(auth, &data, &schema, &limits)),
            refused(node.validate_rocrate_document(
                auth,
                &data,
                &jsonld,
                &policy,
                &Default::default(),
            )),
            refused(node.shacl_binding_statuses(auth, &data)),
            refused(node.shacl_bindings(auth, &data)),
        ];
        // Earlier releases stored the versions in the order of the names.
        state
            .shape_versions
            .sort_by_key(|(graph, _)| graph.to_string());
        let mut batch = node.store.new_batch();
        node.store.stage_binding_status(&mut batch, &state).unwrap();
        node.store.commit(batch).unwrap();
        named.push(refused(node.shacl_binding_statuses(auth, &data)));

        // An evaluation that fails keeps the order.
        node.bind_shacl(ALL, &binding).unwrap();
        node.delete_graph(ALL, &inner).unwrap();
        named.push(refused(node.shacl_binding_statuses(auth, &data)));
        let replay = node.replay_pending_shacl(1, Duration::MAX).unwrap();
        assert!(replay.failures.is_empty());
        named.push(refused(node.shacl_binding_statuses(auth, &data)));
        assert_eq!(named, [inner.as_str(); 9]);
    });
}

/// The state of a binding shows values of its graph only to those who may read them.
#[test]
#[cfg(feature = "shacl-core")]
fn states_match_policy() {
    each_database(|folder, kind| {
        let node = open(folder, kind, false);
        // Nobody comes between in the second case, and the state shows the value.
        for (at, word) in [(1, "secretword"), (9, "openword")] {
            let data = with_crate(&node, &format!("data-{at}"));
            let shapes = GraphId::new(&format!("urn:test:rights:shapes-{at}"));
            node.apply_unchecked(&shapes, number_rules(&shapes, &data))
                .unwrap();
            node.set_graph_policy(ALL, &shapes, paths("/writer"))
                .unwrap();
            node.bind_shacl(ALL, &advisory(&data, &shapes)).unwrap();
            node.apply_changes(ALL, &data, vec![keyword(&data, "openword")])
                .unwrap();
            let auth = Interrupted {
                node: &node,
                graph: &data,
                at,
                checks: AtomicUsize::new(0),
                change: |node, graph| {
                    node.apply_changes(ALL, graph, vec![keyword(graph, "secretword")])
                        .unwrap();
                    node.set_graph_policy(ALL, graph, paths("/owner")).unwrap();
                    // The refusal does not name rules that were bound after that.
                    let hidden = with_rules(node, HIDDEN, "/owner");
                    node.bind_shacl(ALL, &advisory(graph, &hidden)).unwrap();
                },
            };
            let states = node.shacl_binding_statuses(&auth, &data);
            match word {
                "openword" => assert!(format!("{:?}", states.unwrap()).contains(word)),
                _ => assert_eq!(refused(states), data.as_str()),
            }
        }
    });
}
