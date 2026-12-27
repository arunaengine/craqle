<!-- Describes Craqle read boundaries with a runnable crate example. -->
<!-- Copyright (c) 2026 ArunaStorage Team @ JLU Giessen -->
<!-- SPDX-License-Identifier: MIT -->

# Visibility boundaries

Craqle has several read boundaries. They are not one transaction across indexes.

- A SPARQL query reads one store snapshot. Graph policy for default-union
  visibility comes from the same snapshot. The query returns complete rows or an
  error, including when required policy cannot be read.
- The query index follows each commit within about a second. A query waits until the
  index covers every commit that ended before the query began. If that takes longer,
  it reads the source rows, or fails when only the index can answer it. Reads, exports
  and validation of one graph never use an index that is behind.
- A query on one chosen graph does not wait for commits of other graphs. While commits of
  that graph wait for the index, it reads the source rows of a graph with up to 128 quads
  and waits as above for a larger one.
- [`CraqleNode::wait_query_index`] does the same wait and returns the covered database
  sequence. [`CraqleNode::query_index_position`] returns that sequence without waiting.
  Both also answer while the index is missing, failed or being built: queries read the
  graphs then, so a later query still sees at least that state. The wait fails with
  `Conflict` if others keep the index for two minutes. Its own work has no limit.
- Text search reads the last published search view, which can lag behind
  durable writes. Hits are rechecked against a store snapshot before they return.
- [`CraqleNode::flush_search`] waits until search covers every write accepted
  before the call, and its [`SearchReceipt`] reports that target. Writes or
  index repairs scheduled after the call need another flush.
- [`CraqleNode::search_resources`] hydrates hits from current store state and
  rechecks current policy, so a hit can disappear between search and hydration.
- A write decides by the policy that the graph has when the write gets it, not when it was called.
  Exports, descriptions and plans read again if the policy changes while they read.
- With Irokle, the content and the policy of one published write are two commits. Set a stricter
  policy before the content that needs it, or former readers can see that content for a moment.
- A SPARQL update reads other graphs before it waits for the graph it writes. A right to read
  them that ends during this wait can still count when the update uses its first evaluation.
- Scores of the text search count the texts of all graphs, so they hint at how common a word is
  in graphs that the caller may not read.

Cancellation and timeouts are cooperative: they are checked between units of
work, and an ended budget returns an error instead of a shortened result.

```
# fn main() -> craqle::Result<()> {
use craqle::{
    AllowAllAuthorizer, CraqleErrorKind, CraqleNode, CreateCrateRequest, DenyAllAuthorizer,
    GraphId, GraphPolicy, QueryOptions, QueryResults,
};

let directory = tempfile::tempdir()?;
let node = CraqleNode::open(directory.path())?;
let graph = GraphId::new("urn:example:soil-study");
let request = CreateCrateRequest::new(
    graph.clone(),
    "Soil study",
    "drought samples",
    "2026-09-21",
    None,
    GraphPolicy::default(),
);
node.create_crate(&AllowAllAuthorizer, request)?;

// Prepared once, executed results-only: no per-operator statistics are collected.
let prepared = node.prepare_query("ASK { ?s <http://schema.org/name> \"Soil study\" }")?;
let scope = std::slice::from_ref(&graph);
let options = QueryOptions::results_only();
let run = node.execute_prepared_in_graphs(&AllowAllAuthorizer, scope, &prepared, &options)?;
assert_eq!(run.results, QueryResults::Boolean(true));

// An unreadable explicit graph fails the whole request with a stable error kind.
let denied = node.execute_prepared_in_graphs(&DenyAllAuthorizer, scope, &prepared, &options);
assert_eq!(denied.unwrap_err().kind(), CraqleErrorKind::Unauthorized);

#[cfg(feature = "search")]
{
    use craqle::{GraphSearchRequest, GraphSearchRun, SearchFlushOptions, SearchOptions};

    // Read your writes in search: flush after the write, then search a known graph.
    let receipt = node.flush_search(&SearchFlushOptions::default())?;
    assert!(receipt.covered >= receipt.target);
    let options = SearchOptions {
        timeout: Some(std::time::Duration::from_secs(30)),
        ..SearchOptions::default()
    };
    let request = GraphSearchRequest {
        graphs: scope,
        query: "drought",
        limit: 10,
    };
    let run = GraphSearchRun {
        request,
        options: &options,
    };
    let hits = node.search_graphs_with(&AllowAllAuthorizer, run)?;
    assert_eq!(hits[0].graph_id, graph.as_str());

    // A cancelled request fails even when nothing would match.
    options.cancellation.cancel();
    let request = GraphSearchRequest {
        graphs: scope,
        query: "absent",
        limit: 10,
    };
    let run = GraphSearchRun {
        request,
        options: &options,
    };
    let error = node.search_graphs_with(&AllowAllAuthorizer, run).unwrap_err();
    assert_eq!(error.kind(), CraqleErrorKind::Cancelled);
}
# Ok(())
# }
```

# Changes in a transaction of the caller

[`CraqleNode::open_shared`] opens a node in a database that its owner uses for other rows too. The
owner can then store a document and its own rows in one commit. The owner chooses how durable its
commits are. [`CraqleOptions::with_graph_store_persist_mode`] names that durability to the node,
which states it in receipts and uses it for commits of its own. The steps of a change are:

1. [`CraqleNode::begin_change`] names all graphs of the transaction and waits for their turns.
2. The caller opens a transaction and stages with [`StagedChange::stage`], before or after writing
   rows of its own. Every row a decision depends on is read through that transaction.
   [`ChangeWriter::graph_state`] and the exports beside it read a graph with all that is staged so
   far, so that rows made from it can be part of the same commit.
3. The caller commits it, at least as durable as [`StagedChange::durability`], alone or together
   with others in `Database::commit_joined`.
4. [`StagedChange::publish`] follows a commit and [`StagedChange::refuse`] a failed one, before
   anyone is answered.
5. [`PublishedChange::follow_up`] may run at any time and in any thread.

- **Turns.** From `begin_change` until the change is published, refused or dropped, every other
  change of its graphs waits, also those of the functions of the node. Changes of other graphs go
  on. A change of a graph that SHACL rules name keeps all other changes waiting. Nothing limits
  how long a change may take, but whoever waits gives up after 60 seconds with an error of the kind
  `Conflict`. A call can wait for several turns one after another, each of them for that long.
  A thread that has a change must not begin another one, so name all graphs at once. If other turns
  are needed too, such as those of Irokle topics, take them in the same order everywhere.
- **Conflicts.** The commit fails with `Conflict` if somebody else changed what was read. Refuse the
  change, drop the transaction and begin again. New terms that several documents share are no
  conflict: a term is stored under its hash, never changes and is never removed.
- **Errors while staging.** A write that is refused before it stored anything, for example by a
  permission or by validation, leaves the transaction as it was. After any other error the
  transaction cannot be committed any more.
- **Publishing** updates the memory of the node. It reads and writes no database, waits for nobody
  who does and cannot fail, so the thread that commits may call it. The order of several changes
  does not matter. Between the commit and `publish` readers see the commit, but use no cache for
  the graph.
- **Dropping** a change without `publish` or `refuse` means that its outcome is unknown. The turns
  are free at once. The caches of its graphs stay unused until a thread of the node has settled it,
  within about half a second and without a restart. It writes a key that the transaction has read,
  so a transaction that was not committed by then never will be. If it was committed, nothing is
  missing. If the node could not start that thread, a later commit settles the change instead. A
  batch that is merged again before the change is settled gets a second receipt, and the status of
  the first one can be `Unknown`.
- **Order.** Nothing here has to be decided in commit order, so `prepare` of `commit_joined` stays
  free for the owner. The rows of one graph in the index queue rise with its commits because of its
  turn. Search tokens are given out later by the thread that settles that queue, one after another.
  Receipts take a number when they are staged, which only tells expired receipts from unknown ones.
- **Upkeep.** The query index, search and the removal of old receipts commit through the same
  database in threads of the node, in small commits.
- A staged change publishes no Irokle event. In a node with Irokle it has to be written with
  [`CraqleRequestDurability::WalAlreadyDurable`].

```
# fn main() -> craqle::Result<()> {
use std::sync::mpsc;

use craqle::commonstorage::{self, Database, DatabaseKind, KeyspaceOptions, OpenOptions};
use craqle::commonstorage::{Durability, WriteTransaction};
use craqle::{
    AllowAllAuthorizer, CraqleNode, CraqleOptions, CraqleRequestDurability, GraphId, GraphPolicy,
    RoCrateWrite, SharedStore, StagedChange,
};

struct Commit {
    change: StagedChange,
    transaction: WriteTransaction,
    answer: mpsc::Sender<commonstorage::Result<()>>,
}

/// The only thread that commits for others: all that wait become one commit.
fn storage_thread(database: Database, waiting: mpsc::Receiver<Commit>) {
    while let Ok(first) = waiting.recv() {
        let (mut members, mut changes) = (Vec::new(), Vec::new());
        let mut durability = Durability::Buffer;
        for commit in std::iter::once(first).chain(waiting.try_iter().take(255)) {
            durability = durability.max(commit.change.durability());
            members.push(commit.transaction);
            changes.push((commit.change, commit.answer));
        }
        let outcomes = database.commit_joined(members, durability, |_place, _view, _member| Ok(()));
        // First the memory of the node in the order of the commits, then the answers.
        let mut settled = Vec::new();
        for ((change, answer), outcome) in changes.into_iter().zip(outcomes) {
            let published = match &outcome {
                Ok(()) => Some(change.publish()),
                Err(error) => {
                    change.refuse(error);
                    None
                }
            };
            settled.push((answer, outcome, published));
        }
        for (answer, outcome, published) in settled {
            let _ = answer.send(outcome);
            // Without SHACL rules there is nothing left to do, and any other thread can do it.
            if let Some(published) = published {
                let _ = published.follow_up();
            }
        }
    }
}

let folder = tempfile::tempdir()?;
let kind = DatabaseKind::default();
let database = Database::open(kind, folder.path().join("rows"), OpenOptions::default())
    .map_err(std::io::Error::other)?;
let shared = SharedStore {
    database: database.clone(),
    prefix: "graphs/",
    search_folder: &folder.path().join("search"),
};
let node = CraqleNode::open_shared(shared, CraqleOptions::new())?;
let documents = database
    .keyspace("documents", KeyspaceOptions::default())
    .map_err(std::io::Error::other)?;
let (sender, receiver) = mpsc::channel();
let thread = std::thread::spawn({
    let database = database.clone();
    move || storage_thread(database, receiver)
});

let graph = GraphId::new("https://example.org/study/");
let jsonld = r#"{
    "@context": "https://w3id.org/ro/crate/1.2/context",
    "@graph": [
        {"@id": "ro-crate-metadata.json", "@type": "CreativeWork",
         "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"},
         "about": {"@id": "https://example.org/study/"}},
        {"@id": "https://example.org/study/", "@type": "Dataset", "name": "Study",
         "description": "Soil samples", "datePublished": "2026-12-23",
         "license": {"@id": "https://creativecommons.org/licenses/by/4.0/"}}
    ]
}"#;
loop {
    let mut change = node.begin_change([graph.clone()])?;
    let mut transaction = database.transaction().map_err(std::io::Error::other)?;
    let write = RoCrateWrite {
        graph: graph.clone(),
        jsonld,
        policy: GraphPolicy::default(),
        durability: CraqleRequestDurability::WalAlreadyDurable,
        actor: None,
        commit: None,
    };
    let mut writer = change.stage(&mut transaction);
    writer.apply_rocrate(&AllowAllAuthorizer, write)?;
    // What the caller makes from the new graph becomes part of the same commit.
    let summary = writer.export_summary(&AllowAllAuthorizer, &graph)?;
    let version = writer.graph_state(&graph)?.clock;
    transaction.insert(&documents, graph.as_str(), summary.as_bytes());
    let (answer, outcome) = mpsc::channel();
    sender
        .send(Commit { change, transaction, answer })
        .map_err(std::io::Error::other)?;
    match outcome.recv().map_err(std::io::Error::other)? {
        Ok(()) => {
            assert_eq!(node.vector_clock(&graph)?, version);
            break;
        }
        Err(error) if error.is_conflict() => continue,
        Err(error) => return Err(std::io::Error::other(error).into()),
    }
}
let stored = documents.get(graph.as_str()).map_err(std::io::Error::other)?;
let exported = node.export_rocrate_summary(&AllowAllAuthorizer, &graph)?;
assert_eq!(stored.as_deref(), Some(exported.as_bytes()));
# drop(sender);
# thread.join().unwrap();
# Ok(())
# }
```

# Diagnostics and errors

Preparing a query saves parsing on each run, but it does not choose how much is measured.
`QueryOptions::default()` collects per-operator statistics; `QueryOptions::results_only()`
does not. A caller that cannot read every graph receives a reduced diagnostic view, marked by
`details_withheld`, instead of zeros that could be mistaken for measurements.

Handle a denial differently from a failure. `Unauthorized` means the caller may not read a
graph. `Storage` and `CorruptDerivedData` mean Craqle could not produce a complete answer;
derived-index damage is repaired automatically, so a later retry can succeed.

```
# fn main() -> craqle::Result<()> {
use craqle::{
    Action, AllowAllAuthorizer, AuthorizationError, CraqleErrorKind, CraqleNode,
    CreateCrateRequest, DenyAllAuthorizer, GraphId, GraphPolicy, QueryOptions,
};

let directory = tempfile::tempdir()?;
let node = CraqleNode::open(directory.path())?;
let study = GraphId::new("urn:example:diagnostics");
let request = CreateCrateRequest::new(
    study.clone(),
    "Diagnostics study",
    "diagnostic example",
    "2026-09-21",
    None,
    GraphPolicy::default(),
);
node.create_crate(&AllowAllAuthorizer, request)?;
let scope = std::slice::from_ref(&study);
let prepared = node.prepare_query("SELECT ?s WHERE { ?s ?p ?o }")?;

// Detailed statistics are an explicit choice, even for a prepared query.
let detailed = QueryOptions::default();
let full = node.execute_prepared_in_graphs(&AllowAllAuthorizer, scope, &prepared, &detailed)?;
assert!(!full.statistics.details_withheld());

// This caller reads only one graph, so plan details that could reflect others are withheld.
let one_graph = |graph: &GraphId, _: &GraphPolicy, action: Action| {
    if graph.as_str() == "urn:example:diagnostics" {
        Ok(())
    } else {
        Err(AuthorizationError::PermissionDenied {
            action,
            graph: graph.as_str().to_owned(),
        })
    }
};
let reduced = node.execute_prepared_in_graphs(&one_graph, scope, &prepared, &detailed)?;
assert!(reduced.statistics.details_withheld());
assert_eq!(full.statistics.result_rows, reduced.statistics.result_rows);

match node.query_in_graphs(&DenyAllAuthorizer, scope, "ASK { ?s ?p ?o }") {
    Err(error) if error.kind() == CraqleErrorKind::Unauthorized => {}
    Err(error) if error.kind() == CraqleErrorKind::Storage => panic!("retry later: {error}"),
    Err(error) if error.kind() == CraqleErrorKind::CorruptDerivedData => {
        panic!("repair is scheduled; retry later: {error}")
    }
    other => panic!("unexpected outcome: {other:?}"),
}
# Ok(())
# }
```

# RO-Crate graphs and scoped search

A convenient convention stores each crate in its own named graph whose IRI is the crate
root. A query for one crate then names that graph, and a query over a chosen set of crates
passes the set explicitly, so Craqle reads only those graphs' index ranges where it can.

Relative entity ids other than the root are stored as written, for example `./data/a.csv`,
and blank node labels are not renamed per document. The same relative path or label in two
crates therefore names one RDF node. Use absolute IRIs for entities that must stay distinct.

```
# fn main() -> craqle::Result<()> {
use craqle::{
    AllowAllAuthorizer, CraqleNode, CreateCrateRequest, GraphId, GraphPolicy, QueryOptions,
    QueryResults,
};

let directory = tempfile::tempdir()?;
let node = CraqleNode::open(directory.path())?;
let crates: Vec<GraphId> = ["urn:example:crate:1", "urn:example:crate:2"]
    .into_iter()
    .map(GraphId::new)
    .collect();
for (index, graph) in crates.iter().enumerate() {
    let request = CreateCrateRequest::new(
        graph.clone(),
        &format!("Survey {index}"),
        "coastal sediment",
        "2026-09-21",
        None,
        GraphPolicy::default(),
    );
    node.create_crate(&AllowAllAuthorizer, request)?;
}

// One crate: name its graph in the query.
let open = node.prepare_query(
    "SELECT ?name WHERE { GRAPH <urn:example:crate:1> { \
     <urn:example:crate:1> <http://schema.org/name> ?name } }",
)?;
let options = QueryOptions::results_only();
let run = node.execute_prepared(&AllowAllAuthorizer, &open, &options)?;
let QueryResults::Solutions(rows) = run.results else {
    panic!("SELECT returns solutions")
};
assert_eq!(rows.len(), 1);

// A chosen set of crates: pass the graphs; their union is the default graph.
let names = node.prepare_query("SELECT ?name WHERE { ?s <http://schema.org/name> ?name }")?;
let run = node.execute_prepared_in_graphs(&AllowAllAuthorizer, &crates, &names, &options)?;
assert_eq!(run.statistics.result_rows, 2);

#[cfg(feature = "search")]
{
    use craqle::{SearchOptions, SearchRequest, SearchRun};

    // One budget covers the search, the final permission recheck, and hydration.
    node.flush_search_updates()?;
    let options = SearchOptions {
        timeout: Some(std::time::Duration::from_secs(30)),
        ..SearchOptions::default()
    };
    let request = SearchRequest {
        query: "sediment",
        limit: 10,
    };
    let hydrated = node.search_resources_with(
        &AllowAllAuthorizer,
        SearchRun {
            request,
            options: &options,
        },
    )?;
    assert!(!hydrated.is_empty());
    assert!(hydrated.iter().all(|hit| !hit.properties.is_empty()));
}
# Ok(())
# }
```
