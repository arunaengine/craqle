//! Checks that reads and updates of one graph decide by the state that they show or change.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crate::{
    Action, AllowAllAuthorizer, AuthorizationError, Authorizer, CraqleError, CraqleErrorKind,
    CraqleIrokleOptions, CraqleNode, CraqleOptions, CraqleRequestDurability, CreateCrateRequest,
    CreateEntityRequest, DescribeRequest, EncodedTerm, GrantAuthorizer, GraphId, GraphPolicy,
    MaterializedQuadChange, PatchEntityRequest, PermissionGrant, PermissionLevel,
    RejectedReplicationRecord, RemoveEntityRequest, Result, RoCrateWrite, SearchStorage,
    UpdateOptions,
};

const ALL: &AllowAllAuthorizer = &AllowAllAuthorizer;

type Decision = std::result::Result<(), AuthorizationError>;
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

fn open(folder: &tempfile::TempDir, synced: bool) -> CraqleNode {
    let mut options = CraqleOptions::new().with_search_storage(SearchStorage::Memory);
    if synced {
        let irokle = irokle::Irokle::builder().build().unwrap();
        options = options.with_irokle(irokle, CraqleIrokleOptions::new());
    }
    CraqleNode::open_with_options(folder.path(), options).unwrap()
}

fn keyword(graph: &GraphId, word: &str) -> MaterializedQuadChange {
    MaterializedQuadChange::Insert {
        graph: graph.clone(),
        subject: EncodedTerm::from_named_node(&graph.0),
        predicate: EncodedTerm("<http://schema.org/keywords>".to_owned()),
        object: EncodedTerm(format!("\"{word}\"")),
    }
}

fn removed(change: MaterializedQuadChange) -> MaterializedQuadChange {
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

/// A document with one file, both of this name.
fn document(graph: &GraphId, name: &str) -> String {
    serde_json::json!({
        "@context": "https://w3id.org/ro/crate/1.2/context",
        "@graph": [
            {"@id": "ro-crate-metadata.json", "@type": "CreativeWork",
             "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"},
             "about": {"@id": graph.as_str()}},
            {"@id": graph.as_str(), "@type": "Dataset", "name": name,
             "description": "A document", "datePublished": "2026-12-23",
             "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"},
             "hasPart": [{"@id": "a.csv"}]},
            {"@id": "a.csv", "@type": "File", "name": name}
        ]
    })
    .to_string()
}

/// Changes the graph right after its `at`th positive decision, before the call goes on.
struct Interrupted<'a> {
    node: &'a CraqleNode,
    graph: &'a GraphId,
    at: usize,
    checks: AtomicUsize,
    change: fn(&CraqleNode, &GraphId),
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

/// Stores a text for others only, and the policy that keeps the former readers out.
fn hide_secret(node: &CraqleNode, graph: &GraphId) {
    let write = RoCrateWrite {
        graph: graph.clone(),
        jsonld: &document(graph, "secretword"),
        policy: paths("/owner"),
        durability: CraqleRequestDurability::WalAlreadyDurable,
        actor: None,
        commit: None,
    };
    node.apply_rocrate_with(ALL, write).unwrap();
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

/// Nobody sees a text that no policy ever let them read, if it is written during a read.
#[test]
fn reads_match_policy() {
    let folder = tempfile::tempdir().unwrap();
    let node = open(&folder, false);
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
    assert!(shown.is_empty(), "shown: {shown:?}");
}

fn has(node: &CraqleNode, graph: &GraphId, word: &str) -> bool {
    let quads = node.graph_snapshot(graph).unwrap().quads;
    quads.iter().any(|quad| quad.object.0.contains(word))
}

/// An update replaces the value that is there when it gets the graph. It is evaluated a second
/// time only if the graph changed during its wait.
#[test]
fn update_sees_wait() {
    let folder = tempfile::tempdir().unwrap();
    let node = open(&folder, false);
    let reads = [false, true].map(|changes| {
        let graph = with_crate(&node, &format!("replaced-{changes}"));
        let named = graph.clone();
        *node.before_graph_lock.lock().unwrap() = Some(Box::new(move |node: &CraqleNode| {
            let other = GraphId::new("urn:test:rights:other");
            let graph = if changes { named } else { other };
            let change = vec![keyword(&graph, "two")];
            node.replication
                .local_apply_changes(&graph, change)
                .unwrap();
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
    assert!(reads[0] > 0);
    assert_eq!(reads[1], 2 * reads[0], "evaluations");
}

/// Replaces a keyword in every graph that has it.
fn replace_mark(mark: &str) -> String {
    let word = "?g <http://schema.org/keywords>";
    format!(
        "DELETE {{ GRAPH ?g {{ {word} \"{mark}\" }} }} INSERT {{ GRAPH ?g {{ {word} \"done\" }} }} \
         WHERE {{ GRAPH ?g {{ {word} \"{mark}\" }} }}"
    )
}

/// What an update finds after its wait can lie in another graph, in several ones or nowhere.
#[test]
fn update_finds_graph() {
    let folder = tempfile::tempdir().unwrap();
    let node = open(&folder, false);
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
                node.replication
                    .local_apply_changes(graph, changes)
                    .unwrap();
            }
        }));
        let result = node.apply_sparql_update(ALL, &replace_mark(&mark));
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
}

/// All evaluations of an update share its deadline, in the graph it began with and in another one.
#[test]
fn update_shares_deadline() {
    const DEADLINE: Duration = Duration::from_secs(2);
    let folder = tempfile::tempdir().unwrap();
    let node = open(&folder, false);
    let mut options = UpdateOptions::default();
    options.limits.deadline = Some(DEADLINE);
    let write = |node: &CraqleNode, graph: &GraphId, changes: Vec<_>| {
        node.replication
            .local_apply_changes(graph, changes)
            .unwrap();
    };
    let ends = [false, true].map(|moves| {
        let graphs = ["first", "other"].map(|name| with_crate(&node, &format!("{name}-{moves}")));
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
            *node.before_graph_lock.lock().unwrap() = Some(Box::new(move |node: &CraqleNode| {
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
}

/// A document is prepared from a graph only under the policy that let the caller in.
#[test]
#[cfg(feature = "shacl-core")]
fn preparation_checks_policy() {
    let folder = tempfile::tempdir().unwrap();
    let node = open(&folder, false);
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
}

/// Notes the newest record of a graph as rejected, with or without the name of the graph.
pub(crate) fn reject(
    node: &CraqleNode,
    graph: &GraphId,
    named: bool,
) -> (irokle::TopicId, irokle::OpId) {
    let topic = node.irokle_topic_id(graph).unwrap().unwrap();
    let record_id = node.graph_heads(ALL, graph).unwrap()[0];
    let record = RejectedReplicationRecord {
        topic,
        record_id,
        actor: irokle::ActorId::from_bytes([7; 32]),
        sequence: 1,
        graph: named.then(|| graph.clone()),
        payload_digest: [0; 32],
        error_kind: CraqleErrorKind::Storage,
        reason: "a failure".to_owned(),
        seen_count: 0,
        acknowledged: false,
    };
    node.store
        .record_replication_rejection(record, None)
        .unwrap();
    (topic, record_id)
}

/// Neither an error nor a list names a graph to those who may not read it.
#[test]
fn errors_hide_graphs() {
    let folder = tempfile::tempdir().unwrap();
    let node = open(&folder, true);
    let [mine, hidden, deleted] = ["mine", "hidden", "deleted"].map(|name| with_crate(&node, name));
    for graph in [&mine, &hidden] {
        reject(&node, graph, true);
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
}

/// A list that could not be checked is an error and not an empty one.
#[test]
fn broken_grants_fail() {
    let folder = tempfile::tempdir().unwrap();
    let node = open(&folder, true);
    reject(&node, &with_crate(&node, "broken"), true);
    let grant = PermissionGrant::new("/writer[", PermissionLevel::Write);
    let listed = node.list_rejected_replication_records(&GrantAuthorizer::new(vec![grant]));
    assert!(matches!(
        listed,
        Err(CraqleError::Authorization(
            AuthorizationError::InvalidPattern { .. }
        ))
    ));
}

/// A record without a graph keeps nobody from seeing the others.
#[test]
fn unbound_records_hidden() {
    let folder = tempfile::tempdir().unwrap();
    let node = open(&folder, true);
    let [bound, unbound] = ["bound", "unbound"].map(|name| with_crate(&node, name));
    reject(&node, &bound, true);
    let (topic, record) = reject(&node, &unbound, false);
    let listed = node.list_rejected_replication_records(ALL).unwrap();
    let graphs: Vec<_> = listed.into_iter().map(|record| record.graph).collect();
    assert_eq!(graphs, [Some(bound)]);
    let single = node.inspect_rejected_replication_record(ALL, topic, record);
    assert!(matches!(single, Err(CraqleError::SyncInputRejected(_))));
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
    let folder = tempfile::tempdir().unwrap();
    let node = open(&folder, false);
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
}

/// A refusal names the closed rules, not what they import, whose name comes first.
#[test]
#[cfg(feature = "shacl-core")]
fn refusals_follow_imports() {
    let folder = tempfile::tempdir().unwrap();
    let node = open(&folder, false);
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
        refused(node.validate_rocrate_document(auth, &data, &jsonld, &policy, &Default::default())),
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
}

/// The state of a binding shows values of its graph only to those who may read them.
#[test]
#[cfg(feature = "shacl-core")]
fn states_match_policy() {
    let folder = tempfile::tempdir().unwrap();
    let node = open(&folder, false);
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
}

/// Rules are bound only by those who may read them at the commit.
#[test]
#[cfg(feature = "shacl-core")]
fn unread_rules_refused() {
    let folder = tempfile::tempdir().unwrap();
    let node = open(&folder, false);
    let data = with_crate(&node, "data");
    let shapes = GraphId::new("urn:test:rights:shapes");
    let term = |text: &str| EncodedTerm(format!("<{text}>"));
    let rule = MaterializedQuadChange::Insert {
        graph: shapes.clone(),
        subject: term("urn:test:shape"),
        predicate: term("http://www.w3.org/1999/02/22-rdf-syntax-ns#type"),
        object: term("http://www.w3.org/ns/shacl#NodeShape"),
    };
    node.apply_unchecked(&shapes, vec![rule]).unwrap();
    node.set_graph_policy(ALL, &shapes, paths("/writer"))
        .unwrap();
    let auth = Interrupted {
        node: &node,
        graph: &shapes,
        // The decision on the compiled rules, before they are validated and bound.
        at: 3,
        checks: AtomicUsize::new(0),
        change: |node, graph| node.set_graph_policy(ALL, graph, paths("/owner")).unwrap(),
    };
    let binding = crate::ShaclBinding {
        data_graph: data.clone(),
        shapes_graph: shapes.clone(),
        policy: crate::ShaclWritePolicy::Advisory,
        validation_options: crate::ShaclBindingOptions::default(),
    };
    let error = node.bind_shacl(&auth, &binding).unwrap_err();
    assert_eq!(error.kind(), CraqleErrorKind::Unauthorized, "{error}");
    assert!(node.shacl_bindings(ALL, &data).unwrap().is_empty());
}
