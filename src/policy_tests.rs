//! Checks that unreadable graph policy fails default-union queries instead of hiding rows.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::{
    Action, AllowAllAuthorizer, AuthorizationError, CraqleErrorKind, CraqleNode, CraqleOptions,
    EncodedTerm, GraphId, GraphPolicy, MaterializedQuadChange, QueryOptions, QueryRequest,
    QueryResults, Result, RoCrateWrite, SearchStorage, vocab,
};
#[cfg(feature = "search")]
use crate::{Authorizer, GraphSearchRequest, SearchRequest};

const ALLOWED: &str = "urn:test:policy:allowed";
const DENIED: &str = "urn:test:policy:denied";
const FAILING: &str = "urn:test:policy:failing";
const ROWS: &str = "SELECT ?s WHERE { ?s <http://schema.org/keywords> \"race\" }";

/// Reads public graphs and denies private ones, as a real policy decision.
fn public_only(
    graph: &GraphId,
    policy: &GraphPolicy,
    action: Action,
) -> std::result::Result<(), AuthorizationError> {
    if policy.public {
        Ok(())
    } else {
        Err(AuthorizationError::PermissionDenied {
            action,
            graph: graph.as_str().to_owned(),
        })
    }
}

fn fixture() -> (tempfile::TempDir, CraqleNode) {
    let directory = tempfile::tempdir().unwrap();
    let node = CraqleNode::open_with_options(
        directory.path(),
        CraqleOptions::new().with_search_storage(SearchStorage::Memory),
    )
    .unwrap();
    for (graph, public) in [(ALLOWED, true), (DENIED, false), (FAILING, true)] {
        let graph = GraphId::new(graph);
        let policy = GraphPolicy {
            public,
            permission_paths: Vec::new(),
        };
        node.store.set_graph_policy(&graph, &policy).unwrap();
        node.apply_unchecked(
            &graph,
            vec![MaterializedQuadChange::Insert {
                graph: graph.clone(),
                subject: EncodedTerm::from_named_node(&graph.0),
                predicate: EncodedTerm::from_named_node(&vocab::schema_keywords()),
                object: EncodedTerm("\"race\"".to_string()),
            }],
        )
        .unwrap();
    }
    (directory, node)
}

fn subjects(results: &QueryResults) -> Vec<String> {
    let QueryResults::Solutions(rows) = results else {
        panic!("expected solutions, got {results:?}");
    };
    let mut subjects: Vec<String> = rows
        .iter()
        .map(|row| row["s"].0.trim_matches(['<', '>']).to_owned())
        .collect();
    subjects.sort();
    subjects
}

fn count(results: &QueryResults) -> String {
    let QueryResults::Solutions(rows) = results else {
        panic!("expected solutions, got {results:?}");
    };
    rows[0]["n"].0.clone()
}

/// Every entry point that evaluates snapshot policy for the default union.
fn run_all(node: &CraqleNode, sparql: &str) -> Vec<(&'static str, Result<QueryResults>)> {
    let auth = &public_only;
    let options = QueryOptions::default();
    let cheap = QueryOptions {
        collect_plan_statistics: false,
        ..QueryOptions::default()
    };
    let prepared = node.prepare_query(sparql).unwrap();
    let request = |options| QueryRequest { sparql, options };
    vec![
        ("query", node.query(auth, sparql)),
        (
            "options",
            node.query_with_options(auth, request(&options))
                .map(|execution| execution.results),
        ),
        (
            "results only",
            node.query_with_options(auth, request(&cheap))
                .map(|execution| execution.results),
        ),
        (
            "statistics",
            node.query_with_statistics(auth, sparql)
                .map(|execution| execution.results),
        ),
        (
            "prepared",
            node.execute_prepared(auth, &prepared, &cheap)
                .map(|execution| execution.results),
        ),
        (
            "analyze",
            node.analyze_prepared(auth, &prepared, &options)
                .map(|_| QueryResults::Boolean(true)),
        ),
    ]
}

fn assert_failed(label: &str, result: Result<QueryResults>) {
    let error = result.expect_err(label);
    assert_eq!(CraqleErrorKind::Storage, error.kind(), "{label}: {error}");
    let message = error.to_string();
    assert!(
        !message.contains(DENIED) && !message.contains(FAILING),
        "{label}: {message}"
    );
}

#[test]
fn denied_stays_hidden() {
    let (_directory, node) = fixture();
    for (label, result) in run_all(&node, ROWS) {
        let results = result.unwrap_or_else(|error| panic!("{label}: {error}"));
        if label != "analyze" {
            assert_eq!(vec![ALLOWED, FAILING], subjects(&results), "{label}");
        }
    }
    let ask = format!("ASK {{ <{DENIED}> <http://schema.org/keywords> \"race\" }}");
    assert!(matches!(
        node.query(&public_only, &ask).unwrap(),
        QueryResults::Boolean(false)
    ));
}

#[test]
fn policy_failure_fails() {
    let (_directory, node) = fixture();
    node.store.fail_policy_reads(Some(GraphId::new(FAILING)));
    for (label, result) in run_all(&node, ROWS) {
        assert_failed(label, result);
    }
    let counted = "SELECT (COUNT(*) AS ?n) WHERE { ?s <http://schema.org/keywords> \"race\" }";
    for (label, result) in run_all(&node, counted) {
        assert_failed(label, result);
    }
    let ask = format!("ASK {{ <{FAILING}> <http://schema.org/keywords> \"race\" }}");
    for (label, result) in run_all(&node, &ask) {
        assert_failed(label, result);
    }

    node.store.fail_policy_reads(None);
    let counted = node.query(&public_only, counted).unwrap();
    assert!(count(&counted).starts_with("\"2\""), "{counted:?}");
}

#[test]
fn early_limit_completes() {
    let (_directory, node) = fixture();
    node.store.fail_policy_reads(Some(GraphId::new(FAILING)));
    let limited = format!("{ROWS} LIMIT 1");
    // A limit met before the failing graph is a complete answer; otherwise the query fails.
    for (label, result) in run_all(&node, &limited) {
        match result {
            Ok(results) if label != "analyze" => {
                assert_eq!(vec![ALLOWED], subjects(&results), "{label}");
            }
            Ok(_) => {}
            Err(error) => assert_eq!(CraqleErrorKind::Storage, error.kind(), "{label}"),
        }
    }
}

#[test]
fn explicit_scope_fails() {
    let (_directory, node) = fixture();
    node.store.fail_policy_reads(Some(GraphId::new(FAILING)));
    let graphs = [GraphId::new(ALLOWED), GraphId::new(FAILING)];
    let error = node
        .query_in_graphs(&public_only, &graphs, ROWS)
        .expect_err("explicit scope with unreadable policy");
    assert_ne!(CraqleErrorKind::Unauthorized, error.kind(), "{error}");
    let allowed = node
        .query_in_graphs(&public_only, &graphs[..1], ROWS)
        .unwrap();
    assert_eq!(vec![ALLOWED], subjects(&allowed));
}

/// Graph-level native plans hide denied graphs and fail on unreadable policy.
#[test]
fn graph_level_policy() {
    let (_directory, node) = fixture();
    let distinct =
        "SELECT DISTINCT ?s WHERE { GRAPH ?g { ?s <http://schema.org/keywords> \"race\" } }";
    let counted = "SELECT (COUNT(DISTINCT ?g) AS ?n) WHERE { GRAPH ?g { \
                   ?s <http://schema.org/keywords> \"race\" } }";
    for (label, result) in run_all(&node, distinct) {
        let results = result.unwrap_or_else(|error| panic!("{label}: {error}"));
        if label != "analyze" {
            assert_eq!(vec![ALLOWED, FAILING], subjects(&results), "{label}");
        }
    }
    let runs = || crate::sparql::GRAPH_DISTINCT_RUNS.with(std::cell::Cell::get);
    let before = runs();
    let visible = node.query(&public_only, counted).unwrap();
    assert!(count(&visible).starts_with("\"2\""), "{visible:?}");
    assert_eq!(runs(), before + 1, "the count must use the native plan");

    node.store.fail_policy_reads(Some(GraphId::new(FAILING)));
    for sparql in [distinct, counted] {
        for (label, result) in run_all(&node, sparql) {
            assert_failed(label, result);
        }
    }
}

/// How many hits a word has for a caller, by the text search and by SPARQL, over all graphs and
/// over a chosen one.
#[cfg(feature = "search")]
fn hits(node: &CraqleNode, auth: &dyn Authorizer, (graph, word): (&GraphId, &str)) -> [usize; 4] {
    let graphs = std::slice::from_ref(graph);
    let (query, limit) = (word, 10);
    let chosen = GraphSearchRequest {
        graphs,
        query,
        limit,
    };
    let sparql = format!(
        "SELECT ?s WHERE {{ SERVICE <urn:craqle:fts> {{ ?s <urn:craqle:fts:query> \"{word}\" }} }}"
    );
    [
        node.search(auth, SearchRequest { query, limit })
            .unwrap()
            .len(),
        node.search_graphs(auth, chosen).unwrap().len(),
        subjects(&node.query(auth, &sparql).unwrap()).len(),
        // A chosen graph that the caller may not read is an error.
        node.query_in_graphs(auth, graphs, &sparql)
            .map_or(0, |results| subjects(&results).len()),
    ]
}

/// A word finds a text only for those who could read the revision that had it, also while the
/// index still has an earlier revision than the graph.
#[test]
#[cfg(feature = "search")]
fn old_words_hidden() {
    let directory = tempfile::tempdir().unwrap();
    let node = CraqleNode::open(directory.path()).unwrap();
    let [first, second] = ["first", "second"].map(|name| GraphId::new(&format!("urn:test:{name}")));
    let paths = |paths: &[&str], public| GraphPolicy {
        public,
        permission_paths: paths.iter().map(|path| (*path).to_owned()).collect(),
    };
    let write = |node: &CraqleNode, graph: &GraphId, word: &str, policy: GraphPolicy| {
        let write = RoCrateWrite {
            graph: graph.clone(),
            jsonld: &crate::staged_tests::document(graph, word),
            policy,
            durability: crate::CraqleRequestDurability::Durable,
            actor: None,
            commit: None,
        };
        node.apply_rocrate_with(&AllowAllAuthorizer, write).unwrap();
    };
    let member = |graph: &GraphId, policy: &GraphPolicy, action: Action| match policy
        .permission_paths
        .iter()
        .any(|path| path == "/b")
    {
        true => Ok(()),
        false => public_only(graph, policy, action),
    };
    write(&node, &first, "hiddenword", paths(&["/a"], false));
    write(&node, &second, "keptword", paths(&["/a"], false));
    node.flush_search_updates().unwrap();
    crate::commit_tests::stop_search(&node);
    let old = (&first, "hiddenword");
    assert_eq!(hits(&node, &AllowAllAuthorizer, old), [1; 4]);
    assert_eq!(hits(&node, &public_only, old), [0; 4]);

    // The index does not follow yet: more people may read the new text, but not the old one.
    write(&node, &first, "sharedword", paths(&["/a", "/b"], false));
    assert_eq!(hits(&node, &member, old), [0; 4]);
    write(&node, &first, "openword", paths(&["/a"], true));
    for auth in [&public_only as &dyn Authorizer, &member] {
        assert_eq!(hits(&node, auth, old), [0; 4]);
    }
    assert_eq!(hits(&node, &AllowAllAuthorizer, old), [1; 4]);
    // A graph whose policy alone changes comes to its new readers with the index, too.
    let public = paths(&["/a"], true);
    node.store.set_graph_policy(&second, &public).unwrap();
    assert_eq!(hits(&node, &public_only, (&second, "keptword")), [0; 4]);
    drop(node);

    let node = CraqleNode::open(directory.path()).unwrap();
    node.flush_search_updates().unwrap();
    for (word, count) in [
        ((&first, "openword"), 1),
        (old, 0),
        ((&second, "keptword"), 1),
    ] {
        assert_eq!(hits(&node, &public_only, word), [count; 4], "{word:?}");
    }
    // Who loses the right to read finds nothing at once.
    let private = paths(&["/a"], false);
    node.store.set_graph_policy(&second, &private).unwrap();
    assert_eq!(hits(&node, &public_only, (&second, "keptword")), [0; 4]);
}

/// A query on one graph sees each commit that ended before it began, with the content and the
/// policy of one state, whether or not the index follows.
#[test]
fn own_commit_seen() {
    let directory = tempfile::tempdir().unwrap();
    let node = CraqleNode::open(directory.path()).unwrap();
    let graph = GraphId::new("urn:test:own-commit");
    let ended = AtomicUsize::new(0);
    let sparql = format!("SELECT ?o WHERE {{ <{graph}> <http://schema.org/name> ?o }}");
    let write = |version: usize| {
        node.store.pause_index_worker(version % 20 < 5);
        let write = RoCrateWrite {
            graph: graph.clone(),
            jsonld: &crate::staged_tests::document(&graph, &format!("v{version}")),
            policy: GraphPolicy {
                public: true,
                permission_paths: vec![format!("/v{version}")],
            },
            durability: crate::CraqleRequestDurability::WalAlreadyDurable,
            actor: None,
            commit: None,
        };
        node.apply_rocrate_with(&AllowAllAuthorizer, write).unwrap();
        ended.store(version, Ordering::SeqCst);
    };
    write(1);
    std::thread::scope(|scope| {
        scope.spawn(|| (2..=200).for_each(write));
        for _ in 0..2 {
            scope.spawn(|| {
                while ended.load(Ordering::SeqCst) < 200 {
                    let least = ended.load(Ordering::SeqCst);
                    let seen = Mutex::new(Vec::new());
                    let auth = |_: &GraphId,
                                policy: &GraphPolicy,
                                _: Action|
                     -> std::result::Result<(), AuthorizationError> {
                        let paths = policy.permission_paths.clone();
                        seen.lock().unwrap().extend(paths);
                        Ok(())
                    };
                    let graphs = std::slice::from_ref(&graph);
                    let results = node.query_in_graphs(&auth, graphs, &sparql).unwrap();
                    let QueryResults::Solutions(rows) = results else {
                        panic!("expected solutions, got {results:?}");
                    };
                    assert_eq!(rows.len(), 1);
                    let version = rows[0]["o"].0.trim_matches('"').to_owned();
                    assert!(version[1..].parse::<usize>().unwrap() >= least);
                    for path in seen.into_inner().unwrap() {
                        assert_eq!(path[1..], version);
                    }
                }
            });
        }
    });
}
