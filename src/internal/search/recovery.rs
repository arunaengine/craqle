//! Exercises durable search recovery across process termination and damage repair.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use tempfile::tempdir;

use super::tests::{
    RAW_GRAPH, RawDoc, crate_request, drain_all, queued_reindex, raw_search, write_needle,
    write_raw, write_text,
};
use super::*;
use crate::core::{ActorId, EventId, GraphId, GraphPolicy, GraphTombstone, VectorClock};
use crate::search::queue::{CleanupScan, GenerationRequest};
use crate::store::GraphStore;
use crate::{AllowAllAuthorizer, CraqleNode, CreateCrateRequest, SearchRequest};

const CHILD_ENV: &str = "CRAQLE_SEARCH_CRASH_CHILD";
const ROOT_ENV: &str = "CRAQLE_SEARCH_CRASH_ROOT";
const GRAPH_ENV: &str = "CRAQLE_SEARCH_CRASH_GRAPH";
const CHECKPOINT: &str = "CRAQLE_SEARCH_CRASH_CHECKPOINT";
const TEST_NAME: &str = "search::recovery_tests::search_crash_cuts";
const WATCHDOG: Duration = Duration::from_secs(30);

#[derive(Clone, Copy)]
enum Cut {
    Page,
    Stage,
    Switch,
    Cleanup,
}

impl Cut {
    fn name(self) -> &'static str {
        match self {
            Self::Page => "page",
            Self::Stage => "stage",
            Self::Switch => "switch",
            Self::Cleanup => "cleanup",
        }
    }

    fn parse(value: &str) -> Self {
        match value {
            "page" => Self::Page,
            "stage" => Self::Stage,
            "switch" => Self::Switch,
            "cleanup" => Self::Cleanup,
            _ => panic!("unknown search crash cut {value}"),
        }
    }
}

fn prepare_fixture(root: &Path, graph: &GraphId) {
    {
        let node = CraqleNode::open(root).expect("open fixture node");
        node.create_crate(
            &AllowAllAuthorizer,
            CreateCrateRequest::new(
                graph.clone(),
                "Search crash crate",
                "currentneedle",
                "2026-09-20",
                None,
                GraphPolicy::default(),
            ),
        )
        .expect("create fixture crate");
        node.flush_search_updates().expect("index fixture crate");
    }

    let store = GraphStore::open(root.join("store")).expect("open fixture store");
    let search = SearchIndex::open(root.join("search")).expect("open fixture search");
    search.bind_store(&store).expect("bind fixture search");
    search
        .index_resource(graph.as_str(), graph.as_str(), Some("legacyneedle"))
        .expect("seed stale search text");
    search.commit().expect("commit stale search text");

    let graph_term = EncodedTerm::from_named_node(&graph.0);
    let graph_id = store
        .lookup_term(&graph_term)
        .expect("lookup fixture graph")
        .expect("fixture graph is interned");
    let mut batch = store.new_batch();
    store
        .enqueue_fts_reindex(&mut batch, graph_id)
        .expect("queue fixture rebuild");
    store.commit(batch).expect("commit fixture rebuild debt");
    store.persist().expect("persist fixture rebuild debt");
}

fn run_child(root: &Path, graph: GraphId, cut: Cut) {
    let store = Arc::new(GraphStore::open(root.join("store")).expect("open child store"));
    let search = Arc::new(SearchIndex::open(root.join("search")).expect("open child search"));
    search.bind_store(&store).expect("bind child search");

    match cut {
        Cut::Page => search.arm_page_gate(),
        Cut::Stage => search.arm_stage_gate(),
        Cut::Switch => search.arm_switch_gate(),
        Cut::Cleanup => search.arm_cleanup_gate(),
    }

    let target = store.current_dirty_token();
    let worker = {
        let store = store.clone();
        let search = search.clone();
        std::thread::spawn(move || {
            loop {
                let progress = search
                    .drain_queues(
                        &store,
                        DrainRequest {
                            bound: QueueBound {
                                chunk: 8,
                                max_token: Some(target),
                            },
                            control: DrainControl::default(),
                        },
                    )
                    .expect("drain child search debt");
                assert!(progress.failures.is_empty(), "child search item failed");
                if !progress.remaining {
                    panic!("child drain completed before crash checkpoint");
                }
            }
        })
    };

    match cut {
        Cut::Page => search.await_page_gate(),
        Cut::Stage => search.await_stage_gate(),
        Cut::Switch => search.await_switch_gate(),
        Cut::Cleanup => search.await_cleanup_gate(),
    }
    eprintln!("{CHECKPOINT}:{}:{}", cut.name(), graph.as_str());
    let _ = worker.join();
    panic!("child search gate was unexpectedly released");
}

enum ChildEvent {
    Line(String),
    End,
}

fn crash_child(root: &Path, graph: &GraphId, cut: Cut) {
    let mut child = Command::new(std::env::current_exe().expect("resolve test executable"))
        .arg("--exact")
        .arg(TEST_NAME)
        .arg("--nocapture")
        .arg("--test-threads=1")
        .env(CHILD_ENV, cut.name())
        .env(ROOT_ENV, root)
        .env(GRAPH_ENV, graph.as_str())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn search crash child");
    let stderr = child.stderr.take().expect("capture child stderr");
    let (sender, receiver) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines() {
            match line {
                Ok(line) => {
                    if sender.send(ChildEvent::Line(line)).is_err() {
                        return;
                    }
                }
                Err(_) => break,
            }
        }
        let _ = sender.send(ChildEvent::End);
    });

    let expected = format!("{CHECKPOINT}:{}:{}", cut.name(), graph.as_str());
    let mut output = Vec::new();
    loop {
        match receiver.recv_timeout(WATCHDOG) {
            Ok(ChildEvent::Line(line)) if line == expected => break,
            Ok(ChildEvent::Line(line)) => output.push(line),
            Ok(ChildEvent::End) => {
                let status = child.wait().expect("wait for exited crash child");
                panic!(
                    "search crash child exited at {status}: {}",
                    output.join("\n")
                );
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                let _ = child.kill();
                let _ = child.wait();
                panic!(
                    "search crash child missed {expected}: {}",
                    output.join("\n")
                );
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                panic!("search crash child output disconnected");
            }
        }
    }
    child.kill().expect("kill search crash child");
    let status = child.wait().expect("reap search crash child");
    assert!(!status.success(), "crash child exited successfully");
    reader.join().expect("join child output reader");
}

fn verify_debt(root: &Path, graph: &GraphId, cut: Cut) {
    let store = GraphStore::open(root.join("store")).expect("open crashed store");
    assert!(
        store
            .contains_graph(graph)
            .expect("read crashed source graph")
    );
    let source = store.graph_snapshot(graph).expect("read crashed source");
    assert!(
        source
            .quads
            .iter()
            .any(|quad| quad.object.0.contains("currentneedle"))
    );
    let coverage = store
        .search_coverage()
        .expect("read crashed coverage")
        .expect("crashed coverage exists");
    assert!(coverage.covered < store.current_dirty_token());
    let rebuilds = store
        .drain_reindex_queue(2)
        .expect("read crashed rebuild debt");
    let stage = store
        .search_stage(&GenerationRequest {
            index_id: coverage.index_id,
            graph: graph.clone(),
        })
        .expect("read crashed stage");
    let cleanup = store
        .scan_search_cleanup(&CleanupScan {
            after: None,
            row_limit: 2,
            byte_limit: usize::MAX,
        })
        .expect("read crashed cleanup debt");
    match cut {
        Cut::Page | Cut::Stage => {
            assert_eq!(1, rebuilds.len());
            assert!(stage.is_some());
        }
        Cut::Switch => {
            assert_eq!(1, rebuilds.len());
            assert!(stage.is_none());
        }
        Cut::Cleanup => {
            assert!(rebuilds.is_empty());
            assert!(stage.is_none());
            assert!(!cleanup.entries.is_empty());
        }
    }
}

fn verify_reopen(root: &Path, graph: &GraphId) {
    let node = CraqleNode::open(root).expect("reopen crashed search node");
    node.flush_search_updates()
        .expect("repair crashed search debt");

    let current = node
        .search(
            &AllowAllAuthorizer,
            SearchRequest {
                query: "currentneedle",
                limit: 10,
            },
        )
        .expect("search repaired text");
    assert!(
        current
            .iter()
            .any(|hit| hit.graph_id == graph.as_str() && hit.subject_iri == graph.as_str())
    );
    assert!(
        node.search(
            &AllowAllAuthorizer,
            SearchRequest {
                query: "legacyneedle",
                limit: 10,
            },
        )
        .expect("search stale text")
        .is_empty()
    );

    let coverage = node
        .store
        .search_coverage()
        .expect("read repaired coverage")
        .expect("repaired coverage exists");
    assert_eq!(node.search.index_id(), coverage.index_id);
    assert_eq!(node.store.current_dirty_token(), coverage.covered);
    assert!(coverage.rebuild.is_none());
    assert!(
        node.store
            .drain_fts_queue(1)
            .expect("read subject debt")
            .is_empty()
    );
    assert!(
        node.store
            .drain_reindex_queue(1)
            .expect("read rebuild debt")
            .is_empty()
    );
    assert!(
        node.store
            .drain_delete_queue(1)
            .expect("read delete debt")
            .is_empty()
    );
    assert!(
        node.store
            .search_stage(&GenerationRequest {
                index_id: coverage.index_id,
                graph: graph.clone(),
            })
            .expect("read staged generation")
            .is_none()
    );
    let cleanup = node
        .store
        .scan_search_cleanup(&CleanupScan {
            after: None,
            row_limit: 1,
            byte_limit: usize::MAX,
        })
        .expect("read cleanup debt");
    assert!(cleanup.entries.is_empty() && !cleanup.remaining && cleanup.oversized.is_none());
}

#[test]
fn search_crash_cuts() {
    if let Ok(cut) = std::env::var(CHILD_ENV) {
        let root = std::env::var_os(ROOT_ENV).expect("child root is set");
        let graph = std::env::var(GRAPH_ENV).expect("child graph is set");
        run_child(Path::new(&root), GraphId::new(&graph), Cut::parse(&cut));
        return;
    }

    for cut in [Cut::Page, Cut::Stage, Cut::Switch, Cut::Cleanup] {
        let directory = tempfile::tempdir().expect("create search crash directory");
        let graph = GraphId::new(&format!("urn:test:search-crash-{}", cut.name()));
        prepare_fixture(directory.path(), &graph);
        crash_child(directory.path(), &graph, cut);
        verify_debt(directory.path(), &graph, cut);
        verify_reopen(directory.path(), &graph);
    }
}

fn hit_count(node: &CraqleNode, query: &str) -> usize {
    let request = SearchRequest { query, limit: 10 };
    node.search(&AllowAllAuthorizer, request).unwrap().len()
}

fn copy_folder(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        std::fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
    }
}

/// A power loss may keep the acknowledgement and still bring back an older commit file.
#[test]
fn lost_commit_rebuilds() {
    let dir = tempdir().unwrap();
    let graph = GraphId::new("urn:test:lost-commit");
    let (search, older) = (dir.path().join("search"), dir.path().join("older"));
    {
        let node = CraqleNode::open(dir.path()).unwrap();
        node.create_crate(
            &AllowAllAuthorizer,
            crate_request(&graph, "oldneedle", true),
        )
        .unwrap();
        node.flush_search_updates().unwrap();
    }
    copy_folder(&search, &older);
    {
        let node = CraqleNode::open(dir.path()).unwrap();
        node.update_property(
            &AllowAllAuthorizer,
            &graph,
            graph.as_str(),
            "http://schema.org/description",
            Some("oldneedle"),
            "newneedle",
        )
        .unwrap();
        node.flush_search_updates().unwrap();
        assert_eq!(
            (0, 1),
            (hit_count(&node, "oldneedle"), hit_count(&node, "newneedle"))
        );
    }
    std::fs::remove_dir_all(&search).unwrap();
    std::fs::rename(&older, &search).unwrap();

    {
        let store = GraphStore::open(dir.path().join("store")).unwrap();
        let index = SearchIndex::open(&search).unwrap();
        assert!(!index.needs_rebuild(), "the older files are a valid index");
        assert!(index.bind_store(&store).unwrap().is_some());
    }
    let node = CraqleNode::open(dir.path()).unwrap();
    node.flush_search_updates().unwrap();
    assert_eq!(
        (0, 1),
        (hit_count(&node, "oldneedle"), hit_count(&node, "newneedle"))
    );
    assert!(!rebuild_bound(&node.store));
}

/// The first index file with this extension.
fn segment_file(search: &Path, extension: &str) -> std::path::PathBuf {
    std::fs::read_dir(search)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|found| found == extension))
        .unwrap()
}

#[test]
fn unreadable_index_recreated() {
    type Damage = fn(&Path);
    let cases: [(&str, Damage); 6] = [
        ("broken commit file", |search| {
            std::fs::write(search.join("meta.json"), "{").unwrap();
        }),
        ("empty commit file", |search| {
            std::fs::write(search.join("meta.json"), "").unwrap();
        }),
        ("broken file list", |search| {
            std::fs::write(search.join(".managed.json"), "[").unwrap();
        }),
        ("missing segment", |search| {
            std::fs::remove_file(segment_file(search, "term")).unwrap();
        }),
        ("zeroed segment", |search| {
            std::fs::write(segment_file(search, "fast"), [0; 64]).unwrap();
        }),
        // Tantivy panics on a file that is shorter than its footer length.
        ("cut segment", |search| {
            std::fs::write(segment_file(search, "store"), [0; 5]).unwrap();
        }),
    ];
    let dir = tempdir().unwrap();
    let graph = GraphId::new("urn:test:unreadable");
    let mut node = CraqleNode::open(dir.path()).unwrap();
    let request = crate_request(&graph, "keptneedle", true);
    node.create_crate(&AllowAllAuthorizer, request).unwrap();
    node.flush_search_updates().unwrap();
    for (name, damage) in cases {
        let before = node.search.index_id();
        drop(node);
        damage(&dir.path().join("search"));
        node = CraqleNode::open(dir.path()).unwrap_or_else(|error| panic!("{name}: {error}"));
        node.flush_search_updates().unwrap();
        assert_ne!(before, node.search.index_id(), "{name}");
        assert_eq!(1, hit_count(&node, "keptneedle"), "{name}");
    }
}

#[test]
fn machine_failures_kept() {
    let io = |kind| TantivyError::IoError(Arc::new(std::io::Error::from(kind)));
    assert!(index_damaged(&io(std::io::ErrorKind::InvalidData)));
    for kind in [
        std::io::ErrorKind::PermissionDenied,
        std::io::ErrorKind::StorageFull,
    ] {
        assert!(!index_damaged(&io(kind)));
        let read = OpenReadError::wrap_io_error(kind.into(), "meta.json".into());
        assert!(!index_damaged(&read.into()));
    }

    // A folder in the place of the commit file cannot be read, but is no damaged content.
    let dir = tempdir().unwrap();
    let commit = dir.path().join("meta.json");
    std::fs::create_dir(&commit).unwrap();
    assert!(SearchIndex::open(dir.path()).is_err());
    assert!(
        commit.is_dir(),
        "a failure of the machine must not delete the index"
    );
}

/// A bound store and index with settled coverage and an empty raw graph.
fn settled(dir: &Path) -> (GraphStore, SearchIndex) {
    let store = GraphStore::open(dir).unwrap();
    let index = SearchIndex::open_in_memory().unwrap();
    index.bind_store(&store).unwrap();
    let graph = GraphId::new(RAW_GRAPH);
    store.create_graph(&graph).unwrap();
    store
        .set_graph_diagnostics(&graph, &crate::GraphDiagnostics::default())
        .unwrap();
    let target = drain_all(&index, &store);
    index.complete_coverage(&store, target).unwrap();
    assert!(store.search_coverage().unwrap().unwrap().rebuild.is_none());
    (store, index)
}

/// Writes documents of different sizes into the settled graph, each as a subject of its own.
fn write_needles(store: &GraphStore, numbers: std::ops::Range<u64>) {
    for number in numbers {
        let text = format!(
            "fullneedle{number} {}",
            "word ".repeat(30 + number as usize * 7 % 30)
        );
        write_text(store, &GraphId::new(RAW_GRAPH), (number, &text));
    }
}

fn whole_queue(store: &GraphStore) -> DrainRequest {
    DrainRequest {
        bound: QueueBound {
            chunk: 500,
            max_token: Some(store.current_dirty_token()),
        },
        control: DrainControl::default(),
    }
}

fn found(index: &mut SearchIndex, query: &str) -> usize {
    let budget = std::mem::replace(&mut index.prepared_bytes, usize::MAX);
    let hits = index.search(query, 1_000).unwrap();
    index.prepared_bytes = budget;
    hits.len()
}

/// Documents that one budget has no room for are indexed by later passes, however many wait.
#[test]
fn full_passes_continue() {
    let dir = tempdir().unwrap();
    let (store, mut index) = settled(dir.path());
    index.prepared_bytes = 16 * 1_024;
    write_needles(&store, 0..200);
    drain_all(&index, &store);
    assert_eq!(found(&mut index, "fullneedle"), 200);
}

/// The oldest documents come first, also while more arrive than a pass can take.
#[test]
fn oldest_documents_first() {
    let dir = tempdir().unwrap();
    let (store, mut index) = settled(dir.path());
    index.prepared_bytes = 16 * 1_024;
    for round in 0..16 {
        write_needles(&store, round * 20..(round + 1) * 20);
        index.drain_queues(&store, whole_queue(&store)).unwrap();
    }
    index.prepared_bytes = usize::MAX;
    let hits = index.search("fullneedle", 1_000).unwrap();
    let hits: HashSet<_> = hits.into_iter().map(|hit| hit.subject_iri).collect();
    let first = (0..60).map(|number| format!("urn:test:rebuild-writes#s{number}"));
    assert!(hits.is_superset(&first.collect()), "{} found", hits.len());
}

/// A document that is too large on its own is noted once, and those behind it are indexed.
#[test]
fn large_document_passed() {
    let dir = tempdir().unwrap();
    let (store, mut index) = settled(dir.path());
    index.prepared_bytes = 16 * 1_024;
    write_needles(&store, 0..5);
    let graph = GraphId::new(RAW_GRAPH);
    let large = format!("largeneedle {}", "word ".repeat(1_000));
    for number in 60..70 {
        write_text(&store, &graph, (number, &large));
    }
    write_needles(&store, 5..60);
    let mut failures = Vec::new();
    for _ in 0..20 {
        let progress = index.drain_queues(&store, whole_queue(&store)).unwrap();
        failures.extend(progress.failures);
    }
    assert!(failures.iter().all(|failure| failure.attempts == 1));
    assert_eq!(failures[0].code, "item-too-large");
    assert_eq!(found(&mut index, "fullneedle"), 60);
    // With room for them, their next change brings them in.
    index.prepared_bytes = 256 * 1_024;
    for number in 60..70 {
        write_text(&store, &graph, (number, &large));
    }
    drain_all(&index, &store);
    assert_eq!(found(&mut index, "largeneedle"), 10);
}

/// A pass that is repeated, since the store never heard of the first one, adds nothing twice.
#[test]
fn repeated_pass_unique() {
    let dir = tempdir().unwrap();
    let (store, index) = settled(dir.path());
    let count = || index.pin_view().searcher.num_docs();
    write_needles(&store, 0..5);
    // The generation of the graph is there, so the first commit takes the entries off the queue.
    store.arm_commit_failure();
    index.drain_queues(&store, whole_queue(&store)).unwrap_err();
    assert_eq!(count(), 5);
    drain_all(&index, &store);
    assert_eq!(count(), 5);
    let token = store.current_dirty_token();
    drain_all(&index, &store);
    assert_eq!((count(), store.current_dirty_token()), (5, token));
}

/// Creates graphs with settled diagnostics and gives each a number of subjects with this text.
fn write_graphs(store: &GraphStore, graphs: &[GraphId], (subjects, text): (u64, &str)) {
    for graph in graphs {
        if !store.contains_graph(graph).unwrap() {
            store.create_graph(graph).unwrap();
            let diagnostics = crate::GraphDiagnostics::default();
            store.set_graph_diagnostics(graph, &diagnostics).unwrap();
        }
        for number in 0..subjects {
            write_text(store, graph, (number, text));
        }
    }
}

/// Entries that are prepared in several parts are each found once, also those that found no room
/// in the share of their part and stayed queued.
#[test]
fn parts_cover_queue() {
    let dir = tempdir().unwrap();
    let (store, mut index) = settled(dir.path());
    index.prepared_bytes = 64 * 1_024;
    index.hooks.parts.store(3, Ordering::SeqCst);
    let graphs: Vec<_> = (0..20)
        .map(|number| GraphId::new(&format!("urn:test:parts:{number}")))
        .collect();
    let text = format!("partneedle {}", "word ".repeat(80));
    write_graphs(&store, &graphs, (3, &text));
    drain_all(&index, &store);
    assert_eq!(found(&mut index, "partneedle"), 60);
    assert_eq!(index.pin_view().searcher.num_docs(), 60);

    // A pass acknowledges only what it prepared.
    write_graphs(&store, &graphs, (3, "partneedle again"));
    write_graphs(&store, &graphs, (3, &text.replace("word", "longer words")));
    let mut covered = 0;
    let mut passes = 0;
    while covered < 60 {
        let progress = index.drain_queues(&store, whole_queue(&store)).unwrap();
        assert!(progress.covered > 0 && progress.failures.is_empty());
        covered += progress.covered;
        passes += 1;
        assert_eq!(found(&mut index, "again"), covered);
    }
    assert!(passes > 2, "{passes} passes");
    assert_eq!(index.pin_view().searcher.num_docs(), 60);
}

/// A pass takes several pages, of which each is committed while the next one is prepared. When a
/// commit fails, nothing leaves the queue for it.
#[test]
fn pages_follow_on() {
    let dir = tempdir().unwrap();
    let (store, mut index) = settled(dir.path());
    let few = || {
        let mut request = whole_queue(&store);
        request.bound.chunk = 50;
        request
    };
    write_needles(&store, 0..100);
    let progress = index.drain_queues(&store, few()).unwrap();
    assert_eq!(progress.covered, 100);
    assert_eq!(found(&mut index, "fullneedle"), 100);

    write_needles(&store, 100..200);
    index.hooks.commit_failure.store(true, Ordering::SeqCst);
    index.drain_queues(&store, few()).unwrap_err();
    assert_eq!(found(&mut index, "fullneedle"), 100);
    assert_eq!(store.drain_fts_queue(1_000).unwrap().len(), 100);
    drain_all(&index, &store);
    assert_eq!(found(&mut index, "fullneedle"), 200);
    assert_eq!(index.pin_view().searcher.num_docs(), 200);
}

/// A pass that takes long goes on with what was queued since, which is read once.
#[test]
fn long_pass_continues() {
    let dir = tempdir().unwrap();
    let (store, mut index) = settled(dir.path());
    let store = Arc::new(store);
    write_needles(&store, 0..20);
    let later = store.clone();
    let mut first = true;
    *index.hooks.snapshot.lock().unwrap() = Some(Box::new(move || {
        if std::mem::take(&mut first) {
            write_needles(&later, 20..50);
        }
    }));
    let mut request = whole_queue(&store);
    request.control.overlap = Some(Duration::ZERO);
    let progress = index.drain_queues(&store, request).unwrap();
    assert_eq!((progress.covered, progress.remaining), (50, false));
    assert_eq!(found(&mut index, "fullneedle"), 50);
    assert_eq!(index.pin_view().searcher.num_docs(), 50);
    assert!(store.drain_fts_queue(100).unwrap().is_empty());
}

/// Texts and policy of a graph come from one state, also when they change while a pass in several
/// parts prepares it. So nobody finds an old text by the new policy.
#[test]
fn graph_stays_whole() {
    let dir = tempdir().unwrap();
    let (store, index) = settled(dir.path());
    let store = Arc::new(store);
    let graphs: Vec<_> = (0..12)
        .map(|number| GraphId::new(&format!("urn:test:whole:{number}")))
        .collect();
    write_graphs(&store, &graphs, (8, "oldneedle"));
    index.hooks.parts.store(3, Ordering::SeqCst);
    let (changed, changes) = (store.clone(), graphs.clone());
    let mut snapshots = 0;
    *index.hooks.snapshot.lock().unwrap() = Some(Box::new(move || {
        snapshots += 1;
        // The graph of the oldest entry is read before, the graphs of other parts are not.
        if snapshots == 2 {
            write_graphs(&changed, &changes, (8, "newneedle"));
            let policy = GraphPolicy {
                public: true,
                permission_paths: Vec::new(),
            };
            for graph in &changes {
                changed.set_graph_policy(graph, &policy).unwrap();
            }
        }
    }));
    let progress = index.drain_queues(&store, whole_queue(&store)).unwrap();
    assert!(progress.covered >= 96);
    let hits = |query: &str, public: bool| {
        let allows = |_: &str, policy: &[u8]| Ok(!public || GraphPolicy::from_index(policy).public);
        let request = AuthorizedQuery {
            query,
            limit: 1_000,
            subject: None,
            allows: &allows,
        };
        let mut counts = BTreeMap::<String, usize>::new();
        for hit in index.search_authorized(request).unwrap() {
            *counts.entry(hit.graph_id).or_default() += 1;
        }
        counts
    };
    assert_eq!(hits("oldneedle", false).values().sum::<usize>(), 96);
    let new = hits("newneedle", false);
    assert!((1..12).contains(&new.len()), "{new:?}");
    assert!(new.values().all(|count| *count == 8), "{new:?}");
    assert_eq!(hits("oldneedle", true), new);
    drain_all(&index, &store);
    assert_eq!(hits("newneedle", true).values().sum::<usize>(), 96);
}

/// What changes while its graph is indexed as a whole waits for that and is not lost.
#[test]
fn staged_graph_updates() {
    let dir = tempdir().unwrap();
    let (store, mut index) = settled(dir.path());
    let graph = GraphId::new(RAW_GRAPH);
    write_needles(&store, 0..40);
    drain_all(&index, &store);
    store.ensure_reindex(&graph).unwrap();
    let mut few = whole_queue(&store);
    few.bound.chunk = 50;
    index.drain_queues(&store, few).unwrap();
    assert!(store.has_search_stages().unwrap());
    for number in 0..40 {
        write_text(&store, &graph, (number, "laterneedle"));
    }
    drain_all(&index, &store);
    assert!(!store.has_search_stages().unwrap());
    assert_eq!(found(&mut index, "laterneedle"), 40);
}

/// Unreachable entities that a pass could not read keep no document out once it can, whether there
/// were too many of them or they were out of date until the last attempt.
#[test]
fn readable_list_retried() {
    for too_many in [true, false] {
        let dir = tempdir().unwrap();
        let (store, mut index) = settled(dir.path());
        index.prepared_bytes = 16 * 1_024;
        let graph = GraphId::new(RAW_GRAPH);
        for number in 0..3 {
            write_needle(&store, &graph, number);
        }
        if too_many {
            let entities = [1, 2].map(|number| format!("urn:test:rebuild-writes#s{number}"));
            let diagnostics = crate::GraphDiagnostics::from_orphaned_entities(entities.into());
            store.set_graph_diagnostics(&graph, &diagnostics).unwrap();
        } else {
            *index.hooks.fail_graph.lock().unwrap() = Some(RAW_GRAPH.to_owned());
        }
        for attempt in 1..=u64::from(MAX_RETRY_ATTEMPTS) {
            index.set_retry_now(attempt * (RETRY_MAX_MS + 1));
            let progress = index.drain_queues(&store, whole_queue(&store)).unwrap();
            let left_out = progress
                .failures
                .iter()
                .any(|failure| failure.retry_at_ms == u64::MAX);
            let last = attempt == u64::from(MAX_RETRY_ATTEMPTS);
            assert_eq!(left_out, too_many || last, "{too_many}, {attempt}");
        }
        // Only the entities that can be reached again change.
        *index.hooks.fail_graph.lock().unwrap() = None;
        if too_many {
            for number in 1..3 {
                write_needle(&store, &graph, number);
            }
        }
        let diagnostics = crate::GraphDiagnostics::default();
        store.set_graph_diagnostics(&graph, &diagnostics).unwrap();
        crate::flush_search_queue(&store, &index).unwrap();
        for number in 0..3 {
            assert_eq!(found(&mut index, &format!("rebuildneedle{number}")), 1);
        }
    }
}

/// Graphs with too many unreachable entities keep no other graph out that is prepared beside them.
#[test]
fn unlisted_graphs_passed() {
    for parts in 1..=4 {
        let dir = tempdir().unwrap();
        let (store, mut index) = settled(dir.path());
        index.prepared_bytes = 16 * 1_024;
        index.hooks.parts.store(parts, Ordering::SeqCst);
        for number in 0..24 {
            let graph = GraphId::new(&format!("urn:test:beside:{}", number % 8));
            store.create_graph(&graph).unwrap();
            write_needle(&store, &graph, number);
            let entities = [1, 2].map(|entity| format!("urn:test:rebuild-writes#s{entity}"));
            let entities = match number % 2 {
                0 => entities.into(),
                _ => Vec::new(),
            };
            let diagnostics = crate::GraphDiagnostics::from_orphaned_entities(entities);
            store.set_graph_diagnostics(&graph, &diagnostics).unwrap();
        }
        for _ in 0..60 {
            index.drain_queues(&store, whole_queue(&store)).unwrap();
        }
        assert_eq!(found(&mut index, "rebuildneedle"), 12, "{parts} parts");
        crate::flush_search_queue(&store, &index).unwrap_err();
    }
}

/// A graph that fails in each pass keeps no other out whose text was queued at the same time.
#[test]
fn tied_subjects_progress() {
    let dir = tempdir().unwrap();
    let (store, mut index) = settled(dir.path());
    index.prepared_bytes = 16 * 1_024;
    index.hooks.parts.store(2, Ordering::SeqCst);

    let first = GraphId::new(RAW_GRAPH);
    let part = |g: &GraphId| GenerationView::part_of(g.as_str()) % 2;
    let second = (0..)
        .map(|n| GraphId::new(&format!("urn:test:other:{n}")))
        .find(|g| part(g) != part(&first))
        .unwrap();
    store.create_graph(&second).unwrap();

    write_needle(&store, &first, 0);
    store.catch_up_index().unwrap();
    let old = store.drain_fts_queue(1).unwrap();
    let text = format!("healthyneedle {}", "word ".repeat(260));
    write_text(&store, &second, (1, &text));
    write_text(&store, &first, (0, &text));
    store.catch_up_index().unwrap();
    store.acknowledge_fts_queue(&old).unwrap();

    let page = store
        .scan_fts_subjects(&QueueScan {
            after: None,
            max_token: None,
            row_limit: 2,
            byte_limit: 2_048,
        })
        .unwrap();
    let rows = page.entries;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].tokens.oldest, rows[1].tokens.oldest);

    let names = (0..3).map(|n| format!("urn:test:orphan:{n}")).collect();
    let diagnostics = crate::GraphDiagnostics::from_orphaned_entities(names);
    store
        .set_graph_diagnostics(&rows[0].graph, &diagnostics)
        .unwrap();

    for _ in 0..4 {
        index.drain_queues(&store, whole_queue(&store)).unwrap();
    }
    assert_eq!(found(&mut index, "healthyneedle"), 1);
}

/// The unreachable entities of a graph have the same room whichever document asks for them first, so
/// one with a long name keeps no other out.
#[test]
fn long_subject_passed() {
    let dir = tempdir().unwrap();
    let (store, mut index) = settled(dir.path());
    index.prepared_bytes = 6 * 1_024;
    let graph = GraphId::new(RAW_GRAPH);
    let term = |term: EncodedTerm| store.encode_term(&term).unwrap();
    let name = format!("urn:test:{}", "x".repeat(512));
    let long = crate::store::FtsSubject {
        graph_id: term(EncodedTerm::from_named_node(&graph.0)),
        subject: term(EncodedTerm::from_subject_id(&name)),
    };
    let mut batch = store.new_batch();
    store.enqueue_fts(&mut batch, long).unwrap();
    store.commit(batch).unwrap();
    write_needle(&store, &graph, 1);
    crate::flush_search_queue(&store, &index).unwrap();
    assert_eq!(found(&mut index, "rebuildneedle1"), 1);
}

/// Graphs that are indexed as a whole wait for each other when they need too much together.
#[test]
fn staged_graphs_wait() {
    let dir = tempdir().unwrap();
    let (store, mut index) = settled(dir.path());
    index.prepared_bytes = 16 * 1_024;
    for number in 0..100 {
        let graph = GraphId::new(&format!("urn:test:staged:{number}"));
        store.create_graph(&graph).unwrap();
        write_needle(&store, &graph, number);
        let diagnostics = crate::GraphDiagnostics::default();
        store.set_graph_diagnostics(&graph, &diagnostics).unwrap();
        store.ensure_reindex(&graph).unwrap();
    }
    // Each of these passes sees one row of the queue, and none stages a graph without room.
    for _ in 0..120 {
        let mut request = whole_queue(&store);
        request.bound.chunk = 5;
        index.drain_queues(&store, request).unwrap();
        assert!(index.stage_bytes() <= index.prepared_bytes / 2 + STAGE_SOURCE_BYTES);
    }
    drain_all(&index, &store);
    assert_eq!(found(&mut index, "rebuildneedle"), 100);
}

/// The sum of what staged graphs hold is right after each step that adds or removes one, and starts
/// anew when the index opens again.
#[test]
fn staged_bytes_counted() {
    let held = |index: &SearchIndex| {
        let sources = index.stage_sources.lock().unwrap();
        let bytes = sources.by_generation.values().map(StageRead::bytes);
        assert_eq!(sources.bytes, bytes.sum::<usize>());
        sources.by_generation.len()
    };
    let dir = tempdir().unwrap();
    let (mut store, mut index) = first_rebuild(dir.path());
    Arc::get_mut(&mut index).unwrap().prepared_bytes = 16 * 1_024;
    let graphs = [0, 1, 2, 3].map(|number| queue_graph(&store, number, number as u64));
    write_text(&store, &graphs[0], (0, &"word ".repeat(1_000)));
    let pass = |store: &GraphStore, index: &SearchIndex| {
        index.drain_queues(store, whole_queue(store)).unwrap();
        held(index)
    };
    // The graph with the too large text is given up, and others are staged together.
    let staged = (0..4).map(|_| pass(&store, &index)).max();
    assert!(staged >= Some(2), "{staged:?}");
    for reopened in [false, true] {
        let again = GraphId::new("urn:test:held:again");
        store.create_graph(&again).unwrap();
        write_needle(&store, &again, 4);
        store.ensure_reindex(&again).unwrap();
        while held(&index) == 0 {
            index.drain_queues(&store, whole_queue(&store)).unwrap();
        }
        {
            let mut sources = index.stage_sources.lock().unwrap();
            let (generation, read) = sources.by_generation.iter().next().unwrap();
            let (generation, read) = (*generation, read.clone());
            sources.insert(generation, read);
        }
        held(&index);
        if reopened {
            store.persist().unwrap();
            drop((store, index));
            store = Arc::new(GraphStore::open(dir.path().join("store")).unwrap());
            index = Arc::new(SearchIndex::open(dir.path().join("search")).unwrap());
            index.bind_store(&store).unwrap();
            assert_eq!(held(&index), 0);
        } else {
            store.delete_graph(&again).unwrap();
        }
        for _ in 0..8 {
            pass(&store, &index);
        }
        assert_eq!(held(&index), 0);
    }
}

/// Runs passes as a flush does it, or says that they never end. A pass may raise the target.
fn passes_end(index: &SearchIndex, store: &GraphStore, mut target: u64) -> bool {
    (0..60).any(|_| {
        let bound = QueueBound {
            chunk: 500,
            max_token: Some(target),
        };
        let control = DrainControl::default();
        let request = DrainRequest { bound, control };
        let progress = index.drain_queues(store, request).unwrap();
        let raised = progress.recovery.is_some_and(|recovery| recovery > target);
        target = target.max(progress.recovery.unwrap_or(0));
        !progress.remaining && !raised
    })
}

/// A rebuild takes the same texts as the queue of subjects, also when each is the first one.
#[test]
fn rebuild_limit_equal() {
    let dir = tempdir().unwrap();
    let (store, mut index) = settled(dir.path());
    for number in 0..20 {
        let graph = GraphId::new(&format!("urn:test:sizes:{number:02}"));
        store.create_graph(&graph).unwrap();
        let text = format!("sizeneedle {}", "word ".repeat(340 + 4 * number));
        write_text(&store, &graph, (number as u64, &text));
    }
    let target = store.current_dirty_token();
    index.prepared_bytes = 16 * 1_024;
    assert!(passes_end(&index, &store, target));
    let queued = found(&mut index, "sizeneedle");
    assert!((1..20).contains(&queued), "{queued}");

    let mut rebuilt = SearchIndex::open_in_memory().unwrap();
    rebuilt.prepared_bytes = 16 * 1_024;
    rebuilt.bind_store(&store).unwrap();
    for _ in 0..4 {
        passes_end(&rebuilt, &store, store.current_dirty_token());
    }
    assert_eq!(found(&mut rebuilt, "sizeneedle"), queued);
    // The texts that stay out do not hide the others at the next opening.
    rebuilt.bind_store(&store).unwrap();
    assert_eq!(found(&mut rebuilt, "sizeneedle"), queued);
}

/// A graph with one text whose rebuild is queued.
fn queue_graph(store: &GraphStore, number: usize, text: u64) -> GraphId {
    let graph = GraphId::new(&format!("urn:test:held:{number}"));
    store.create_graph(&graph).unwrap();
    write_needle(store, &graph, text);
    store.ensure_reindex(&graph).unwrap();
    graph
}

/// 33 staged graphs that hold all the room, a last one that waits for it, and the target of a
/// flush for all of them.
fn full_room(root: &Path) -> (GraphStore, SearchIndex, Vec<GraphId>, u64) {
    let (store, mut index) = settled(root);
    index.prepared_bytes = 16 * 1_024;
    let mut held: Vec<_> = (0..34)
        .map(|number| queue_graph(&store, number, 0))
        .collect();
    let target = store.current_dirty_token();
    // One pass reads only some of the graphs.
    for _ in 0..2 {
        index.drain_queues(&store, whole_queue(&store)).unwrap();
    }
    held.retain(|graph| {
        let request = GenerationRequest {
            index_id: index.index_id,
            graph: graph.clone(),
        };
        store.search_stage(&request).unwrap().is_some()
    });
    assert_eq!(held.len(), 33);
    (store, index, held, target)
}

/// A flush ends although the graphs that hold all the room are deleted for good and replaced
/// again and again, while one that it waits for finds no room.
#[test]
fn replaced_graphs_yield() {
    let dir = tempdir().unwrap();
    let (store, mut index, held, begun) = full_room(dir.path());
    let mut target = begun;
    let ended = (0..60).any(|round| {
        if round % 3 == 0 {
            // By now the graphs of this range are staged, and the next one waits.
            let first = round / 3 * held.len();
            let staged = first..first + held.len();
            for number in staged.clone() {
                queue_graph(&store, number + held.len() + 1, 1);
            }
            for number in staged {
                let graph = GraphId::new(&format!("urn:test:held:{number}"));
                store.delete_graph(&graph).unwrap();
                store.set_graph_tombstone(&graph).unwrap();
            }
        }
        let mut request = whole_queue(&store);
        request.bound.max_token = Some(target);
        let progress = index.drain_queues(&store, request).unwrap();
        assert!(progress.failures.is_empty(), "{:?}", progress.failures);
        let raised = progress.recovery.is_some_and(|recovery| recovery > target);
        target = target.max(progress.recovery.unwrap_or(0));
        !progress.remaining && !raised
    });
    assert!(ended, "the flush never ends");
    assert_eq!(target, begun, "the flush covers nothing that came after it");
    index.complete_coverage(&store, target).unwrap();
    drain_all(&index, &store);
    assert_eq!(0, index.stage_bytes());
    assert_eq!(found(&mut index, "rebuildneedle0"), 1);
}

/// A flush ends although graphs that were deleted since hold all the room for staged ones, also
/// when each pass finds more new graphs than it can stage.
#[test]
fn deleted_graphs_yield() {
    for (new, for_good) in [(0, true), (100, true), (0, false), (100, false)] {
        let dir = tempdir().unwrap();
        let (store, mut index, held, mut target) = full_room(dir.path());
        let mut expected = target;
        for graph in &held {
            store.delete_graph(graph).unwrap();
            if for_good {
                store.set_graph_tombstone(graph).unwrap();
            } else {
                // Without a tombstone the graph may come back, so the flush covers the deletion.
                expected = store.current_dirty_token();
            }
        }
        let ended = (0..60).any(|round| {
            for number in 0..new {
                let graph = GraphId::new(&format!("urn:test:new:{round}:{number}"));
                store.create_graph(&graph).unwrap();
                write_needle(&store, &graph, 1);
                store.ensure_reindex(&graph).unwrap();
            }
            let mut request = whole_queue(&store);
            request.bound.max_token = Some(target);
            let progress = index.drain_queues(&store, request).unwrap();
            assert!(progress.failures.is_empty(), "{:?}", progress.failures);
            let raised = progress.recovery.is_some_and(|recovery| recovery > target);
            target = target.max(progress.recovery.unwrap_or(0));
            !progress.remaining && !raised
        });
        assert!(ended, "the flush never ends, {new} new graphs a pass");
        assert_eq!(
            target, expected,
            "{new} new graphs, deleted for good: {for_good}"
        );
        index.complete_coverage(&store, target).unwrap();
        if new == 0 {
            drain_all(&index, &store);
            assert_eq!(0, index.stage_bytes());
            assert_eq!(found(&mut index, "rebuildneedle0"), 1);
        }
    }
}

/// A graph that a too large text kept out is indexed once that text is gone, also when it goes
/// while the graph is still indexed from an older snapshot, alone or in a change of many.
#[test]
fn corrected_graph_indexed() {
    for (noted, many) in [(true, false), (false, false), (false, true)] {
        let dir = tempdir().unwrap();
        let store = GraphStore::open(dir.path()).unwrap();
        let graph = GraphId::new(RAW_GRAPH);
        store.create_graph(&graph).unwrap();
        let subject = |number: u64| {
            let name = format!("urn:test:rebuild-writes#s{number}");
            store
                .encode_term(&EncodedTerm::from_subject_id(&name))
                .unwrap()
        };
        // A graph is indexed in the order of the ids, so the large text comes last.
        let last = (0..12).max_by_key(|number| subject(*number)).unwrap();
        for number in 0..12 {
            match number == last {
                true => write_text(&store, &graph, (number, &"word ".repeat(1_000))),
                false => write_needle(&store, &graph, number),
            }
        }
        let mut index = SearchIndex::open_in_memory().unwrap();
        index.prepared_bytes = 16 * 1_024;
        index.bind_store(&store).unwrap();
        // So small a pass indexes only a part of the graph.
        let pass = || {
            let bound = QueueBound {
                chunk: 25,
                max_token: Some(store.current_dirty_token()),
            };
            let control = DrainControl::default();
            let request = DrainRequest { bound, control };
            index.drain_queues(&store, request).unwrap()
        };
        let request = GenerationRequest {
            index_id: index.index_id,
            graph: graph.clone(),
        };
        let begun = (0..300).any(|_| {
            let failures = pass().failures;
            let left_out = |failure: &DrainFailure| failure.retry_at_ms == u64::MAX;
            match noted {
                true => failures.iter().any(left_out),
                false => store.search_stage(&request).unwrap().is_some(),
            }
        });
        assert!(begun);

        let quads = store.quads_for_pattern(None, Some(subject(last)), None, None);
        let clock = store.get_vector_clock(&graph).unwrap();
        let mut batch = store.new_batch();
        for quad in quads.unwrap() {
            let witnessed = &clock;
            let removal = crate::store::QuadRemove { quad, witnessed };
            assert!(store.remove_quad(&mut batch, removal).unwrap());
            let subject = crate::store::FtsSubject {
                graph_id: quad.graph,
                subject: quad.subject,
            };
            match many {
                true => store.enqueue_fts_reindex(&mut batch, quad.graph).unwrap(),
                false => store.enqueue_fts(&mut batch, subject).unwrap(),
            }
        }
        store.commit(batch).unwrap();
        let ended = (0..300).any(|_| {
            let progress = pass();
            !progress.remaining && progress.failures.is_empty()
        });
        assert!(ended, "stays out, noted before: {noted}, many: {many}");
        let target = store.current_dirty_token();
        index.complete_coverage(&store, target).unwrap();
        assert_eq!(found(&mut index, "rebuildneedle"), 11);
    }
}

/// A text that was too large is indexed once the store opens with a budget that has room for it.
#[test]
fn larger_budget_retries() {
    let dir = tempdir().unwrap();
    let graph = GraphId::new(RAW_GRAPH);
    let open = |kibibytes: u64| {
        let memory = MemoryBudget::new(1 << 30, 256 << 20).with_prepared_work(kibibytes << 10);
        let folder = dir.path().join("store");
        let store = GraphStore::open_with_budget(
            folder,
            crate::store::StoreOptions {
                kind: Default::default(),
                persist_mode: commonstorage::Durability::Buffer,
                memory,
            },
        )
        .unwrap();
        let index = SearchIndex::open_with_budget(dir.path().join("search"), memory).unwrap();
        index.bind_store(&store).unwrap();
        (store, index)
    };
    let (store, index) = open(16);
    store.create_graph(&graph).unwrap();
    write_needle(&store, &graph, 0);
    crate::flush_search_queue(&store, &index).unwrap();
    write_text(&store, &graph, (1, &"word ".repeat(1_000)));
    crate::flush_search_queue(&store, &index).unwrap_err();
    store.persist().unwrap();
    drop((store, index));

    let (store, index) = open(256);
    crate::flush_search_queue(&store, &index).unwrap();
    assert_eq!(index.search("word", 8).unwrap().len(), 1);
}

/// A node whose index has lost the texts of all its graphs, and these in the order in which they are
/// indexed anew.
fn lost_texts(root: &Path) -> (CraqleNode, Vec<GraphId>) {
    let memory = MemoryBudget::new(1 << 30, 256 << 20).with_prepared_work(64 << 10);
    let options = crate::CraqleOptions::default().with_memory_budget(memory);
    let node = CraqleNode::open_with_options(root, options).unwrap();
    let graphs = (0..4).map(|number| GraphId::new(&format!("urn:test:anew:{number}")));
    let mut graphs: Vec<_> = graphs.collect();
    graphs.sort_by_key(|graph| crate::store::hash_term(&EncodedTerm::from_named_node(&graph.0)));
    for graph in &graphs {
        let request = crate_request(graph, "anewneedle", true);
        node.create_crate(&AllowAllAuthorizer, request).unwrap();
    }
    node.flush_search_updates().unwrap();
    for graph in &graphs {
        node.search.delete_graph_documents(graph.as_str()).unwrap();
    }
    node.search.commit().unwrap();
    assert!(node.search.search("anewneedle", 8).unwrap().is_empty());
    (node, graphs)
}

/// A graph with a too large text is named at the end, after all others were indexed anew.
#[test]
fn reindex_goes_on() {
    let dir = tempdir().unwrap();
    let (node, graphs) = lost_texts(dir.path());
    write_text(&node.store, &graphs[0], (0, &"word ".repeat(10_000)));
    let diagnostics = crate::GraphDiagnostics::default();
    let stored = node.store.set_graph_diagnostics(&graphs[0], &diagnostics);
    stored.unwrap();
    let ended = node.reindex_search().unwrap_err();
    assert_eq!(ended.kind(), crate::CraqleErrorKind::QueryLimit, "{ended}");
    let crate::CraqleError::ReindexIncomplete {
        graphs: left,
        source,
    } = ended
    else {
        panic!("{ended}");
    };
    assert_eq!(left, graphs[..1]);
    assert_eq!(node.search.search("anewneedle", 8).unwrap().len(), 3);
    // The error lists all graphs, and its message only the first ones.
    let graphs = [0, 1, 2, 3, 4].map(|number| GraphId::new(&format!("urn:g{number}")));
    let graphs = graphs.to_vec();
    let message = crate::CraqleError::ReindexIncomplete { graphs, source }.to_string();
    assert!(
        message.contains(": 5 (urn:g0, urn:g1, urn:g2, ...), "),
        "{message}"
    );
}

/// A graph that is deleted while the others are indexed anew is no failure.
#[test]
fn reindex_skips_deleted() {
    let dir = tempdir().unwrap();
    let (node, graphs) = lost_texts(dir.path());
    let (reached, scanned) = mpsc::channel();
    let (release, go) = mpsc::channel();
    node.set_reindex_gate(reached, go);
    std::thread::scope(|scope| {
        let ended = scope.spawn(|| node.reindex_search());
        scanned.recv().unwrap();
        node.delete_graph(&AllowAllAuthorizer, &graphs[1]).unwrap();
        release.send(()).unwrap();
        ended.join().unwrap().unwrap();
    });
    node.flush_search_updates().unwrap();
    assert_eq!(node.search.search("anewneedle", 8).unwrap().len(), 3);
}

/// Graphs that could not be indexed anew keep their texts at the next opening, although the worker
/// did not run in between.
#[test]
fn reindex_retains_texts() {
    let dir = tempdir().unwrap();
    let (mut node, graphs) = lost_texts(dir.path());
    node.reindex_search().unwrap();
    node.flush_search_updates().unwrap();
    assert!(node.search_worker.shutdown());
    write_text(&node.store, &graphs[0], (0, &"word ".repeat(10_000)));
    node.reindex_search().unwrap_err();
    for _ in 0..2 {
        let hits = node.search.search("anewneedle", 8).unwrap();
        assert_eq!(hits.len(), graphs.len());
        assert_eq!(node.search.bind_store(&node.store).unwrap(), None);
    }
}

/// A reindex that ends well certifies what it changed, so the next opening builds nothing anew.
#[test]
fn reindex_certifies_texts() {
    let dir = tempdir().unwrap();
    let (mut node, graphs) = lost_texts(dir.path());
    assert!(node.search_worker.shutdown());
    node.reindex_search().unwrap();
    let texts = node
        .store
        .search_manifest_digest(node.search.index_id())
        .unwrap();
    drop(node);

    let node = CraqleNode::open(dir.path()).unwrap();
    let hits = node.search.search("anewneedle", 8).unwrap();
    assert_eq!(hits.len(), graphs.len());
    let coverage = node.store.search_coverage().unwrap().unwrap();
    assert_eq!(
        (coverage.rebuild, coverage.manifest_hash),
        (None, texts.hash)
    );
}

/// A change that comes after a flush stays above what the flush certified, although the reindex
/// acknowledges its graph with an earlier token.
#[test]
fn reindex_after_flush() {
    let dir = tempdir().unwrap();
    let (mut node, graphs) = lost_texts(dir.path());
    assert!(node.search_worker.shutdown());
    let (reached, scanned) = mpsc::channel();
    let (release, go) = mpsc::channel();
    node.set_reindex_gate(reached, go);
    std::thread::scope(|scope| {
        let ended = scope.spawn(|| node.reindex_search());
        scanned.recv().unwrap();
        crate::flush_search_queue(&node.store, &node.search).unwrap();
        for graph in &graphs[..2] {
            write_text(&node.store, graph, (0, &"word ".repeat(10_000)));
        }
        release.send(()).unwrap();
        ended.join().unwrap().unwrap_err();
    });
    assert_eq!(node.search.bind_store(&node.store).unwrap(), None);
}

/// Graphs that could not be indexed anew hold memory only until the next pass over the queue.
#[test]
fn reindex_frees_sources() {
    let dir = tempdir().unwrap();
    let (mut node, _) = lost_texts(dir.path());
    assert!(node.search_worker.shutdown());
    let large = [0, 1, 2].map(|number| GraphId::new(&format!("urn:test:large:{number}")));
    for graph in &large {
        node.store.create_graph(graph).unwrap();
        write_text(&node.store, graph, (0, &"word ".repeat(10_000)));
        let diagnostics = crate::GraphDiagnostics::default();
        let stored = node.store.set_graph_diagnostics(graph, &diagnostics);
        stored.unwrap();
    }
    node.reindex_search().unwrap_err();
    assert_ne!(node.search.stage_bytes(), 0);
    crate::flush_search_queue(&node.store, &node.search).unwrap_err();
    assert_eq!(node.search.stage_bytes(), 0);
    let queued = node.store.drain_reindex_queue(8).unwrap();
    assert_eq!(queued.len(), large.len());
    for graph in &large {
        let id = graph_queue_id(QueueKind::Reindex, graph);
        let note = node.store.fts_failure(&id).unwrap().unwrap();
        assert_eq!(
            (note.retry_at_ms, &*note.code),
            (u64::MAX, "item-too-large")
        );
    }
}

/// A store with a text that is left out finds all others right after it opens again, whatever
/// happened to other graphs before. The text itself is still owed.
#[test]
fn left_out_reopens() {
    for case in ["nothing", "changed", "created", "deleted", "indexed anew"] {
        let dir = tempdir().unwrap();
        let open = || {
            let memory = MemoryBudget::new(1 << 30, 256 << 20).with_prepared_work(64 << 10);
            let options = crate::CraqleOptions::default().with_memory_budget(memory);
            CraqleNode::open_with_options(dir.path(), options).unwrap()
        };
        let graphs = [0, 1, 2, 3].map(|number| GraphId::new(&format!("urn:test:left:{number}")));
        let [large, other, last, new] = &graphs;
        let create = |node: &CraqleNode, graph: &GraphId| {
            let request = crate_request(graph, "leftneedle", true);
            node.create_crate(&AllowAllAuthorizer, request).unwrap();
        };
        let node = open();
        for graph in [large, other, last] {
            create(&node, graph);
        }
        node.flush_search_updates().unwrap();
        write_text(&node.store, large, (0, &"word ".repeat(10_000)));
        let diagnostics = crate::GraphDiagnostics::default();
        let stored = node.store.set_graph_diagnostics(large, &diagnostics);
        stored.unwrap();
        let mut expected = vec![large, other, last];
        match case {
            "changed" => write_text(&node.store, other, (1, "changed")),
            "created" => {
                create(&node, new);
                expected.push(new);
            }
            "deleted" => {
                node.delete_graph(&AllowAllAuthorizer, last).unwrap();
                expected.pop();
            }
            "indexed anew" => {
                node.store.ensure_reindex(other).unwrap();
            }
            _ => {}
        }
        node.flush_search_updates().unwrap_err();
        drop(node);

        let node = open();
        let hits = node.search.search("leftneedle", 20).unwrap();
        let mut found: Vec<_> = hits.into_iter().map(|hit| hit.graph_id).collect();
        found.sort();
        found.dedup();
        let expected: Vec<_> = expected.into_iter().map(GraphId::as_str).collect();
        assert_eq!(found, expected, "{case}");
        let coverage = node.store.search_coverage().unwrap().unwrap();
        assert_eq!(coverage.rebuild, None, "{case}: the index is built anew");
        node.flush_search_updates().unwrap_err();
    }
}

/// Only the certificate makes the next opening trust a graph that changed. It keeps its token, and
/// a pending rebuild of the whole index gets none.
#[test]
fn certificate_keeps_token() {
    for renewed in [false, true] {
        let dir = tempdir().unwrap();
        let (store, mut index) = settled(dir.path());
        index.prepared_bytes = 16 * 1_024;
        let graph = GraphId::new(RAW_GRAPH);
        write_text(&store, &graph, (0, &"word ".repeat(1_000)));
        let new = GraphId::new("urn:test:new");
        store.create_graph(&new).unwrap();
        write_needle(&store, &new, 1);
        crate::flush_search_queue(&store, &index).unwrap_err();
        let before = store.search_coverage().unwrap().unwrap();
        if renewed {
            index.renew_certificate(&store).unwrap();
            let after = store.search_coverage().unwrap().unwrap();
            assert_ne!(after.manifest_hash, before.manifest_hash);
            assert_eq!(after.covered, before.covered);
        }
        assert_eq!(index.bind_store(&store).unwrap().is_none(), renewed);
        let bound = store.search_coverage().unwrap();
        index.renew_certificate(&store).unwrap();
        assert_eq!(store.search_coverage().unwrap(), bound);
    }
}

/// A flush ends although each pass finds a new graph and an update of the whole last one.
#[test]
fn flush_stays_bounded() {
    let dir = tempdir().unwrap();
    let (store, index) = settled(dir.path());
    let add = |number: u64| {
        let graph = GraphId::new(&format!("urn:test:late:{number}"));
        store.create_graph(&graph).unwrap();
        write_needle(&store, &graph, number);
        store.ensure_reindex(&graph).unwrap();
        graph
    };
    let mut last = add(1);
    let mut target = store.current_dirty_token();
    let ended = (2..10).any(|number| {
        let next = add(number);
        let mut batch = store.new_batch();
        let term = crate::store::hash_term(&EncodedTerm::from_named_node(&last.0));
        store.enqueue_fts_reindex(&mut batch, term).unwrap();
        store.commit(batch).unwrap();
        last = next;
        let mut request = whole_queue(&store);
        request.bound.max_token = Some(target);
        let progress = index.drain_queues(&store, request).unwrap();
        assert!(progress.failures.is_empty(), "{:?}", progress.failures);
        let raised = progress.recovery.is_some_and(|recovery| recovery > target);
        target = target.max(progress.recovery.unwrap_or(0));
        !progress.remaining && !raised
    });
    assert!(ended, "the flush never ends");
    index.complete_coverage(&store, target).unwrap();
    assert_eq!(index.search("rebuildneedle1", 8).unwrap().len(), 1);
}

/// A graph that is deleted after a pass read its entries fails neither the pass nor other graphs.
#[test]
fn deletion_meanwhile_passed() {
    let dir = tempdir().unwrap();
    let (store, index) = settled(dir.path());
    let [gone, kept] = ["urn:test:gone", "urn:test:kept"].map(GraphId::new);
    for graph in [&gone, &kept] {
        store.create_graph(graph).unwrap();
        write_needle(&store, graph, 0);
    }
    // More than one page of so small a pass.
    for number in 1..4 {
        write_needle(&store, &kept, number);
    }
    let guard = index.lock_graph(gone.as_str());
    let passed = std::thread::scope(|scope| {
        let pass = scope.spawn(|| {
            let mut request = whole_queue(&store);
            request.bound.chunk = 5;
            index.drain_queues(&store, request)
        });
        // A pass notes where the next page begins once it read one, and then waits for the graph.
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        while index.scan_cursors.lock().unwrap().subjects.is_none() {
            assert!(std::time::Instant::now() < deadline, "no page was read");
            std::thread::yield_now();
        }
        store.delete_graph(&gone).unwrap();
        store.set_graph_tombstone(&gone).unwrap();
        drop(guard);
        pass.join().unwrap()
    });
    assert!(passed.unwrap().remaining);
    crate::flush_search_queue(&store, &index).unwrap();
    assert_eq!(index.search("rebuildneedle0", 8).unwrap().len(), 1);

    // An entry of the deleted graph that is still in the queue is settled as well.
    let term = |term: EncodedTerm| store.lookup_term(&term).unwrap().unwrap();
    let late = crate::store::FtsSubject {
        graph_id: term(EncodedTerm::from_named_node(&gone.0)),
        subject: term(EncodedTerm::from_subject_id("urn:test:rebuild-writes#s0")),
    };
    let mut batch = store.new_batch();
    store.enqueue_fts(&mut batch, late).unwrap();
    store.commit(batch).unwrap();
    crate::flush_search_queue(&store, &index).unwrap();
    assert!(store.drain_fts_queue(1).unwrap().is_empty());
}

/// Entries whose graph was deleted after a pass read them count as progress, so a document that was
/// left out before them does not hold up the ones behind them. Here they are queued again for that.
#[test]
fn leftover_entries_counted() {
    let dir = tempdir().unwrap();
    let (store, mut index) = settled(dir.path());
    index.prepared_bytes = 16 * 1_024;
    let [gone, kept] = ["urn:test:gone", "urn:test:kept"].map(GraphId::new);
    for graph in [&gone, &kept] {
        store.create_graph(graph).unwrap();
    }
    for number in 0..80 {
        write_needle(&store, &gone, number);
    }
    store.delete_graph(&gone).unwrap();
    store.set_graph_tombstone(&gone).unwrap();
    drain_all(&index, &store);
    write_text(&store, &kept, (0, &"word ".repeat(1_000)));
    let term = |term: EncodedTerm| store.lookup_term(&term).unwrap().unwrap();
    // More than one pass of so small a size reads.
    for number in 0..80 {
        let subject = format!("urn:test:rebuild-writes#s{number}");
        let late = crate::store::FtsSubject {
            graph_id: term(EncodedTerm::from_named_node(&gone.0)),
            subject: term(EncodedTerm::from_subject_id(&subject)),
        };
        let mut batch = store.new_batch();
        store.enqueue_fts(&mut batch, late).unwrap();
        store.commit(batch).unwrap();
    }
    write_needle(&store, &kept, 1);
    // The worker pauses after a pass that reports a failure.
    let reported = (0..20).any(|_| {
        let mut request = whole_queue(&store);
        request.bound.chunk = 25;
        let progress = index.drain_queues(&store, request).unwrap();
        !progress.failures.is_empty()
    });
    assert!(reported, "the large text is left out");
    assert_eq!(found(&mut index, "rebuildneedle1"), 1);
}

/// A flush that waits for the work up to this token, and where its answer arrives.
fn waiting_flush(target: u64) -> (Vec<crate::FlushRequest>, mpsc::Receiver<crate::SearchReply>) {
    let (reply, answer) = mpsc::channel();
    match crate::SearchWorkerMessage::flush_reply(reply, target) {
        crate::SearchWorkerMessage::Flush(waiter) => (vec![waiter], answer),
        _ => unreachable!(),
    }
}

/// A flush gets the error of a graph with a too large text also while other documents of the graph
/// keep changing. The graph stays in the queue and comes in once there is room.
#[test]
fn busy_graph_fails() {
    let dir = tempdir().unwrap();
    let (store, mut index) = settled(dir.path());
    let graph = GraphId::new(RAW_GRAPH);
    write_text(&store, &graph, (0, &"word ".repeat(1_000)));
    crate::flush_search_queue(&store, &index).unwrap();
    let room = std::mem::replace(&mut index.prepared_bytes, 16 * 1_024);
    let (target, _) = store.ensure_reindex(&graph).unwrap();
    let (mut pending, answer) = waiting_flush(target);
    let mut failed = 0;
    for number in 0..2 * MAX_RETRY_ATTEMPTS {
        write_text(&store, &graph, (1, &format!("edit{number}")));
        let mut request = whole_queue(&store);
        request.bound.max_token = Some(target);
        let progress = index.drain_queues(&store, request).unwrap();
        failed += usize::from(!progress.failures.is_empty());
        crate::settle_search_failures(&mut pending, &progress.failures);
        if pending.is_empty() {
            break;
        }
    }
    assert!(matches!(answer.try_recv(), Ok(Err(_))), "no answer");
    assert_eq!(failed, 2, "the first failure is tried again");
    index.prepared_bytes = room;
    crate::flush_search_queue(&store, &index).unwrap();
}

/// Of two graphs with a too large text and changing documents, each fails while the other one makes
/// progress. A flush gets that error as well.
#[test]
fn alternating_failures_settle() {
    let dir = tempdir().unwrap();
    let (store, mut index) = settled(dir.path());
    let graphs = [RAW_GRAPH, "urn:test:second"].map(GraphId::new);
    store.create_graph(&graphs[1]).unwrap();
    // A graph is indexed in the order of the ids, so the large text comes last.
    let mut subjects = [0, 1, 2, 3];
    subjects.sort_by_key(|number| {
        let name = format!("urn:test:rebuild-writes#s{number}");
        crate::store::hash_term(&EncodedTerm::from_subject_id(&name))
    });
    for (graph, large) in graphs.iter().zip([2, 3]) {
        for number in &subjects[..large] {
            write_needle(&store, graph, *number);
        }
        write_text(&store, graph, (subjects[large], &"word ".repeat(1_000)));
    }
    crate::flush_search_queue(&store, &index).unwrap();
    index.prepared_bytes = 16 * 1_024;
    store.ensure_reindex(&graphs[0]).unwrap();
    let (target, _) = store.ensure_reindex(&graphs[1]).unwrap();
    let (mut pending, answer) = waiting_flush(target);
    for number in 0..4 {
        for graph in &graphs {
            write_text(&store, graph, (subjects[0], &format!("edit{number}")));
        }
        // So small a pass takes two texts. The first graph fails in each second one, while the
        // other one goes on.
        let mut request = whole_queue(&store);
        request.bound.chunk = 10;
        request.bound.max_token = Some(target);
        let progress = index.drain_queues(&store, request).unwrap();
        assert!(progress.remaining, "pass {number}");
        crate::settle_search_failures(&mut pending, &progress.failures);
        assert_eq!(pending.is_empty(), number == 3, "pass {number}");
    }
    assert!(matches!(answer.try_recv(), Ok(Err(_))));
}

/// A graph that is deleted just before its finished rebuild is published fails no pass.
#[test]
fn deleted_rebuild_passed() {
    let dir = tempdir().unwrap();
    let (store, index) = settled(dir.path());
    let gone = queue_graph(&store, 0, 0);
    index.arm_stage_gate();
    let passed = std::thread::scope(|scope| {
        let pass = scope.spawn(|| {
            (0..10).try_for_each(|_| index.drain_queues(&store, whole_queue(&store)).map(drop))
        });
        index.await_stage_gate();
        store.delete_graph(&gone).unwrap();
        store.set_graph_tombstone(&gone).unwrap();
        index.release_stage_gate();
        pass.join().unwrap()
    });
    passed.unwrap();
    crate::flush_search_queue(&store, &index).unwrap();
    assert!(index.search("rebuildneedle0", 8).unwrap().is_empty());
}

/// A graph that cannot be indexed and is queued again after a pass read its entry fails no pass.
#[test]
fn requeued_failure_passed() {
    let dir = tempdir().unwrap();
    let (store, mut index) = settled(dir.path());
    index.prepared_bytes = 16 * 1_024;
    let graphs = [0, 1].map(|number| queue_graph(&store, number, 0));
    write_text(&store, &graphs[0], (0, &"word ".repeat(1_000)));
    let guard = index.lock_graph(graphs[0].as_str());
    let passed = std::thread::scope(|scope| {
        let pass = scope.spawn(|| {
            let mut request = whole_queue(&store);
            // Its page of the graphs holds the first one, and the next pass begins after it.
            request.bound.chunk = 10;
            index.drain_queues(&store, request)
        });
        // A pass notes where the next page begins once it read one, and then waits for the graph.
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        while index.scan_cursors.lock().unwrap().reindexes.is_none() {
            assert!(std::time::Instant::now() < deadline, "no page was read");
            std::thread::yield_now();
        }
        let term = EncodedTerm::from_named_node(&graphs[0].0);
        let mut batch = store.new_batch();
        let term = store.lookup_term(&term).unwrap().unwrap();
        store.enqueue_fts_reindex(&mut batch, term).unwrap();
        store.commit(batch).unwrap();
        drop(guard);
        pass.join().unwrap()
    });
    let failures = passed.unwrap().failures;
    assert!(
        failures
            .iter()
            .all(|failure| failure.retry_at_ms != u64::MAX)
    );
}

/// What a stage applied before it was given up stays hidden, also when its graph is queued again.
#[test]
fn requeued_stage_isolated() {
    let dir = tempdir().unwrap();
    let (store, mut index) = settled(dir.path());
    index.prepared_bytes = 16 * 1_024;
    let graph = GraphId::new(RAW_GRAPH);
    let term = crate::store::hash_term(&EncodedTerm::from_named_node(&graph.0));
    let last = (0_u64..2)
        .max_by_key(|n| {
            let name = format!("urn:test:rebuild-writes#s{n}");
            crate::store::hash_term(&EncodedTerm::from_subject_id(&name))
        })
        .unwrap();
    for n in 0..2 {
        if n == last {
            write_text(&store, &graph, (n, &"word ".repeat(1_000)));
        } else {
            write_text(&store, &graph, (n, "abandonedneedle"));
        }
    }
    store.catch_up_index().unwrap();
    let (target, _) = store.ensure_reindex(&graph).unwrap();
    let control = DrainControl::default();
    let work = GraphWork {
        store: &store,
        graph: &graph,
        control: &control,
        byte_limit: index.work_bytes(),
    };
    let bound = StageBound {
        target,
        subjects: 2,
    };
    let error = index.stage_page(&work, bound).err().unwrap();
    assert!(matches!(error, SearchError::ItemTooLarge { .. }));

    let clock = store.get_vector_clock(&graph).unwrap();
    let mut batch = store.new_batch();
    for quad in store
        .quads_for_pattern(Some(term), None, None, None)
        .unwrap()
    {
        let removal = crate::store::QuadRemove {
            quad,
            witnessed: &clock,
        };
        assert!(store.remove_quad(&mut batch, removal).unwrap());
    }
    store.enqueue_fts_reindex(&mut batch, term).unwrap();
    store.commit(batch).unwrap();
    store.catch_up_index().unwrap();

    let id = graph_queue_id(QueueKind::Reindex, &graph);
    let input = FailureInput {
        id: &id,
        owed_from: target,
        target,
    };
    let failure = index
        .record_failure(&store, FailedItem { input, error })
        .unwrap();
    assert_eq!(failure.retry_at_ms, 0);
    index
        .commit_stages(StagedJobs {
            store: &store,
            control: &control,
            jobs: &[],
        })
        .unwrap();

    let mut request = whole_queue(&store);
    request.bound.max_token = Some(target);
    index.drain_queues(&store, request).unwrap();
    assert_eq!(found(&mut index, "abandonedneedle"), 0);
}

/// A flush ends although its graph is staged for work that came after the flush.
#[test]
fn earlier_flush_ends() {
    let dir = tempdir().unwrap();
    let (store, index) = settled(dir.path());
    let graph = GraphId::new(RAW_GRAPH);
    write_needle(&store, &graph, 0);
    let target = store.current_dirty_token();
    store.ensure_reindex(&graph).unwrap();
    index.drain_queues(&store, whole_queue(&store)).unwrap();
    assert!(passes_end(&index, &store, target), "the flush never ends");
    assert_eq!(index.search("rebuildneedle0", 8).unwrap().len(), 1);
}

/// A graph that fails and is queued again meanwhile makes no flush wait for the later change.
#[test]
fn failed_rebuild_bound() {
    let dir = tempdir().unwrap();
    let (store, mut index) = first_rebuild(dir.path());
    Arc::get_mut(&mut index).unwrap().prepared_bytes = 16 * 1_024;
    let graph = GraphId::new(RAW_GRAPH);
    write_text(&store, &graph, (1, &"word ".repeat(1_000)));
    index.drain_queues(&store, whole_queue(&store)).unwrap();

    let request = whole_queue(&store);
    let target = request.bound.max_token.unwrap();
    let term = crate::store::hash_term(&EncodedTerm::from_named_node(&graph.0));
    let mut batch = store.new_batch();
    store.enqueue_fts_reindex(&mut batch, term).unwrap();
    store.commit(batch).unwrap();
    store.catch_up_index().unwrap();

    let progress = index.drain_queues(&store, request).unwrap();
    assert!(!progress.failures.is_empty());
    assert!(progress.recovery.is_none_or(|next| next <= target));
}

/// Deletes a graph for good and leaves the queue row of the deletion to whoever comes next.
fn delete_unsettled(store: &GraphStore, graph: &GraphId) {
    let term = crate::store::hash_term(&EncodedTerm::from_named_node(&graph.0));
    let (actor, clock) = (ActorId::from_bytes([43; 32]), VectorClock::new());
    let tombstone = GraphTombstone {
        graph: graph.clone(),
        delete_event: EventId::graph_delete(graph, actor, &clock),
        delete_actor: actor,
        delete_clock: clock,
    };
    let mut change = store.begin_change([term].into()).unwrap();
    let mut tx = store.database().transaction().unwrap();
    let deleted = change.lend((store, &mut tx), |view| {
        view.delete_graph_tombstoned(&tombstone)
    });
    deleted.unwrap();
    tx.commit().unwrap();
    let _ = change.publish();
}

/// A deletion that the queue does not show yet holds up neither other graphs nor a flush for
/// work before it. If the entry cannot be removed, a pass fails and is not repeated at once.
#[test]
fn unsettled_deletion_passes() {
    let dir = tempdir().unwrap();
    let (store, index) = settled(dir.path());
    let graphs = ["kept", "first", "second"].map(|name| GraphId::new(&format!("urn:test:{name}")));
    for (number, graph) in graphs.iter().enumerate() {
        store.create_graph(graph).unwrap();
        write_needle(&store, graph, number as u64);
    }
    let hits = |number: usize| {
        let query = format!("rebuildneedle{number}");
        index.search(&query, 8).unwrap().len()
    };
    let [_, first, second] = &graphs;
    let target = store.current_dirty_token();
    let one_pass = |target: u64| {
        let bound = QueueBound {
            chunk: 500,
            max_token: Some(target),
        };
        let control = DrainControl::default();
        index.drain_queues(&store, DrainRequest { bound, control })
    };
    delete_unsettled(&store, first);
    one_pass(target).unwrap();
    assert_eq!([0, 1, 2].map(hits), [1, 0, 1]);
    assert!(passes_end(&index, &store, target), "the flush never ends");

    write_needle(&store, second, 3);
    let target = store.current_dirty_token();
    delete_unsettled(&store, second);
    store.arm_commit_failure();
    assert!(one_pass(target).is_err());
    assert!(passes_end(&index, &store, target), "the flush never ends");
    drain_all(&index, &store);
    assert_eq!([0, 1, 2, 3].map(hits), [1, 0, 0, 0]);
}

/// Creates a graph with one text, deletes it with `delete` and queues the text again after that, as
/// an earlier release could do it.
fn queue_late(
    (store, index): (&GraphStore, &SearchIndex),
    delete: impl FnOnce(&GraphStore, &GraphId),
) {
    let graph = GraphId::new("urn:test:gone");
    store.create_graph(&graph).unwrap();
    write_needle(store, &graph, 0);
    delete(store, &graph);
    drain_all(index, store);
    let term = |term: EncodedTerm| store.lookup_term(&term).unwrap().unwrap();
    let late = crate::store::FtsSubject {
        graph_id: term(EncodedTerm::from_named_node(&graph.0)),
        subject: term(EncodedTerm::from_subject_id("urn:test:rebuild-writes#s0")),
    };
    let mut batch = store.new_batch();
    store.enqueue_fts(&mut batch, late).unwrap();
    store.commit(batch).unwrap();
    store.catch_up_index().unwrap();
    assert_eq!(store.drain_fts_queue(8).unwrap().len(), 1);
}

/// A text that was queued after the deletion of its graph comes off the queue, although no
/// deletion is left that would take it along.
#[test]
fn late_text_dropped() {
    let dir = tempdir().unwrap();
    let (store, index) = settled(dir.path());
    queue_late((&store, &index), delete_unsettled);
    let target = store.current_dirty_token();
    assert!(passes_end(&index, &store, target), "the flush never ends");
    assert!(store.drain_fts_queue(8).unwrap().is_empty());
}

/// A graph that is missing without a tombstone fails the pass, which is not repeated at once.
#[test]
fn missing_graph_fails() {
    let dir = tempdir().unwrap();
    let (store, index) = settled(dir.path());
    queue_late((&store, &index), |store, graph| {
        store.delete_graph(graph).unwrap();
    });
    let passed = index.drain_queues(&store, whole_queue(&store));
    let failure = passed.map(|progress| progress.remaining).unwrap_err();
    assert!(failure.to_string().contains("urn:test:gone"), "{failure}");
}

/// A settled fixture plus one matching document with neither a scope nor a generation key.
fn unaddressed(dir: &Path) -> (GraphStore, SearchIndex) {
    let (store, index) = settled(dir);
    write_raw(
        &index,
        RawDoc {
            scope: None,
            key: None,
            ..RawDoc::valid(&index)
        },
    );
    (store, index)
}

fn one_pass(store: &GraphStore) -> DrainRequest {
    DrainRequest {
        bound: QueueBound {
            chunk: 50,
            max_token: Some(store.current_dirty_token()),
        },
        control: DrainControl::default(),
    }
}

fn rebuild_bound(store: &GraphStore) -> bool {
    store.search_coverage().unwrap().unwrap().rebuild.is_some()
}

/// Drains the durable rebuild, runs its final sweep, and checks nothing is owed afterwards.
fn finish_repair(index: &SearchIndex, store: &GraphStore) {
    let target = drain_all(index, store);
    assert!(index.rebuild_owed.pending().is_none());
    index.complete_coverage(store, target).unwrap();
    assert!(!rebuild_bound(store));
    assert!(raw_search(index).unwrap().is_empty());
    assert!(!index.queue_repairs(store));
    assert_eq!(0, index.pin_view().searcher.num_docs());
}

/// A store whose graphs each hold `subjects` matching subjects that no index covers yet.
fn needle_store(dir: &Path, graphs: u64, subjects: u64) -> (GraphStore, Vec<GraphId>) {
    let store = GraphStore::open(dir).unwrap();
    let graphs: Vec<GraphId> = (0..graphs)
        .map(|graph| GraphId::new(&format!("urn:test:needles:{graph}")))
        .collect();
    for graph in &graphs {
        store.create_graph(graph).unwrap();
        for subject in 0..subjects {
            write_needle(&store, graph, subject);
        }
    }
    (store, graphs)
}

/// Commits used to rebuild every graph into a new index, and then to remove them all.
fn shared_commits(graphs: u64, subjects: u64) -> (usize, usize) {
    let dir = tempdir().unwrap();
    let (store, graphs) = needle_store(dir.path(), graphs, subjects);
    let index = SearchIndex::open_in_memory().unwrap();
    index.bind_store(&store).unwrap();
    crate::flush_search_queue(&store, &index).unwrap();
    let rebuilt = index.commit_count();
    for subject in 0..subjects {
        let hits = index.search(&format!("rebuildneedle{subject}"), 100);
        assert_eq!(graphs.len(), hits.unwrap().len());
    }
    for graph in &graphs {
        store.delete_graph(graph).unwrap();
    }
    crate::flush_search_queue(&store, &index).unwrap();
    assert_eq!(0, index.pin_view().searcher.num_docs());
    (rebuilt, index.commit_count() - rebuilt)
}

#[test]
fn rebuild_shares_commits() {
    assert_eq!(shared_commits(2, 1), shared_commits(50, 3));
}

/// The cursors of all graphs that a pass staged are stored in one commit.
#[test]
fn cursors_share_commit() {
    let commits = |graphs: u64| {
        let dir = tempdir().unwrap();
        let (store, graphs) = needle_store(dir.path(), graphs, 1);
        let index = SearchIndex::open_in_memory().unwrap();
        index.bind_store(&store).unwrap();
        let control = DrainControl::default();
        let staged = graphs.iter().map(|graph| {
            let (target, _) = store.ensure_reindex(graph).unwrap();
            let work = GraphWork {
                store: &store,
                graph,
                control: &control,
                byte_limit: index.work_bytes(),
            };
            let bound = StageBound {
                target,
                subjects: 10,
            };
            match index.stage_page(&work, bound).unwrap() {
                StagePage::Applied { job, .. } => job,
                StagePage::Covered(_) => unreachable!(),
            }
        });
        let jobs: Vec<_> = staged.collect();
        let before = store.database().sequence().unwrap();
        let staged = StagedJobs {
            store: &store,
            control: &control,
            jobs: &jobs,
        };
        index.commit_stages(staged).unwrap();
        for (graph, job) in graphs.iter().zip(&jobs) {
            let request = GenerationRequest {
                index_id: index.index_id,
                graph: graph.clone(),
            };
            let stored = store.search_stage(&request).unwrap();
            assert_eq!(stored.as_ref(), Some(job));
        }
        store.database().sequence().unwrap() - before
    };
    assert_eq!((commits(2), commits(50)), (1, 1));
}

/// A graph that is read as a whole holds no state of the store while the index is committed. If the
/// commit fails, it is read again as another generation, so that no two states are mixed.
#[test]
fn stage_lets_go() {
    let dir = tempdir().unwrap();
    let (store, graphs) = needle_store(dir.path(), 1, 3);
    let index = SearchIndex::open_in_memory().unwrap();
    index.bind_store(&store).unwrap();
    let control = DrainControl::default();
    let (target, _) = store.ensure_reindex(&graphs[0]).unwrap();
    let work = GraphWork {
        store: &store,
        graph: &graphs[0],
        control: &control,
        byte_limit: index.work_bytes(),
    };
    let stage = || {
        let bound = StageBound {
            target,
            subjects: 10,
        };
        index.stage_page(&work, bound).unwrap()
    };
    let commit = |fails: bool| {
        let StagePage::Applied { job, subjects, .. } = stage() else {
            panic!("the graph has to be read");
        };
        assert_eq!(subjects, 3);
        let sources = index.stage_sources.lock().unwrap();
        let read = sources.by_generation.get(&job.generation);
        assert!(matches!(read, Some(StageRead::Whole { .. })));
        drop(sources);
        let generation = job.generation;
        index.hooks.commit_failure.store(fails, Ordering::SeqCst);
        let staged = index.commit_stages(StagedJobs {
            store: &store,
            control: &control,
            jobs: &[job],
        });
        (generation, staged)
    };
    let (failed, staged) = commit(true);
    assert!(staged.is_err());
    let (generation, staged) = commit(false);
    staged.unwrap();
    assert_ne!(generation, failed);
    assert!(matches!(stage(), StagePage::Covered(_)));
    for subject in 0..3 {
        let hits = index.search(&format!("rebuildneedle{subject}"), 10);
        assert_eq!(hits.unwrap().len(), 1);
    }
}

/// A reindex by hand that ends between a stage of the worker and its commit takes nothing back.
#[test]
fn rollback_preserves_graph() {
    let dir = tempdir().unwrap();
    let mut node = CraqleNode::open(dir.path()).unwrap();
    node.flush_search_updates().unwrap();
    assert!(node.search_worker.shutdown());
    let (store, index) = (&*node.store, &*node.search);
    let graph = GraphId::new(RAW_GRAPH);
    store.create_graph(&graph).unwrap();
    write_needle(store, &graph, 0);
    let upto = store.current_dirty_token();
    let index_id = index.index_id;
    store
        .bind_search_rebuild(&RebuildRequest {
            index_id,
            index_revision: index.index_revision().unwrap(),
        })
        .unwrap();
    index.reindex_from_store(store, &graph).unwrap();
    let mut scanned = vec![crate::ScannedGraph {
        graph: graph.clone(),
        upto,
    }];
    let page = store
        .queue_search_rebuild(&RebuildScan {
            index_id,
            row_limit: 10,
            byte_limit: index.work_bytes(),
        })
        .unwrap();
    assert!(!page.remaining);

    let control = DrainControl::default();
    let work = GraphWork {
        store,
        graph: &graph,
        control: &control,
        byte_limit: index.work_bytes(),
    };
    let bound = StageBound {
        target: page.target,
        subjects: 10,
    };
    let StagePage::Applied { job, .. } = index.stage_page(&work, bound).unwrap() else {
        panic!("the graph has to be staged");
    };
    index.hooks.commit_failure.store(true, Ordering::SeqCst);
    let manual = node.commit_reindexed_graphs(&mut scanned);
    let worker = index.commit_stages(StagedJobs {
        store,
        control: &control,
        jobs: &[job],
    });
    assert_ne!(manual.is_err(), worker.is_err());

    let target = drain_all(index, store);
    index.complete_coverage(store, target).unwrap();
    assert!(!rebuild_bound(store));
    assert_eq!(index.search("rebuildneedle0", 10).unwrap().len(), 1);
}

/// Drains until a pass fails, then reports which graphs have a stored stage cursor.
fn failed_stages(index: &SearchIndex, store: &GraphStore, graphs: &[GraphId]) -> Vec<bool> {
    index.bind_store(store).unwrap();
    let failed = (0..8).any(|_| index.drain_queues(store, one_pass(store)).is_err());
    assert!(failed, "no pass met the armed failure");
    let staged = |graph: &GraphId| {
        let request = GenerationRequest {
            index_id: index.index_id,
            graph: graph.clone(),
        };
        let stage = store.search_stage(&request).unwrap();
        stage.is_some_and(|stage| stage.cursor.is_some())
    };
    graphs.iter().map(staged).collect()
}

#[test]
fn failed_commit_replays() {
    let dir = tempdir().unwrap();
    let (store, graphs) = needle_store(dir.path(), 3, 2);
    let index = SearchIndex::open_in_memory().unwrap();
    index.hooks.commit_failure.store(true, Ordering::SeqCst);
    // A stored cursor would skip the documents the failed commit dropped.
    assert_eq!([false; 3], *failed_stages(&index, &store, &graphs));
    let target = drain_all(&index, &store);
    index.complete_coverage(&store, target).unwrap();
    for query in ["rebuildneedle0", "rebuildneedle1"] {
        assert_eq!(graphs.len(), index.search(query, 10).unwrap().len());
    }
}

#[test]
fn unreadable_graph_isolated() {
    let dir = tempdir().unwrap();
    let (store, graphs) = needle_store(dir.path(), 3, 2);
    let index = SearchIndex::open_in_memory().unwrap();
    index.hooks.fail_pass.store(true, Ordering::SeqCst);
    *index.hooks.fail_graph.lock().unwrap() = Some(graphs[2].as_str().to_owned());
    assert_eq!([true, true, false], *failed_stages(&index, &store, &graphs));
}

#[test]
fn revision_failure_retained() {
    let dir = tempdir().unwrap();
    let (store, index) = unaddressed(dir.path());
    let error = raw_search(&index).unwrap_err();
    assert!(matches!(error, SearchError::Damaged { .. }), "{error:?}");
    let requested = index.rebuild_owed.pending();
    assert!(requested.is_some());

    index.hooks.revision_io.store(true, Ordering::SeqCst);
    let error = index.drain_queues(&store, one_pass(&store)).unwrap_err();
    assert!(matches!(error, SearchError::Io(_)), "{error:?}");
    assert_eq!(requested, index.rebuild_owed.pending());
    assert!(!rebuild_bound(&store));

    // The next pass adopts the retained request without another search.
    finish_repair(&index, &store);
}

#[test]
fn bind_failure_retained() {
    let dir = tempdir().unwrap();
    let (store, index) = unaddressed(dir.path());
    raw_search(&index).unwrap_err();
    let requested = index.rebuild_owed.pending();

    store.arm_commit_failure();
    let error = index.drain_queues(&store, one_pass(&store)).unwrap_err();
    assert!(matches!(error, SearchError::Store(_)), "{error:?}");
    assert_eq!(requested, index.rebuild_owed.pending());
    assert!(!rebuild_bound(&store));
    finish_repair(&index, &store);
}

#[test]
fn newer_request_survives() {
    let intent = RebuildIntent::default();
    intent.request();
    let seen = intent.pending().unwrap();
    // A report racing the durable bind must outlive the acceptance of the older one.
    intent.request();
    intent.accept(seen);
    assert_eq!(Some(seen + 1), intent.pending());
    intent.accept(seen + 1);
    assert_eq!(None, intent.pending());
}

#[test]
fn column_failures_classified() {
    let index = SearchIndex::open_in_memory().unwrap();
    index.set_generation(RAW_GRAPH, Some(DIRECT_GENERATION));
    write_raw(&index, RawDoc::valid(&index));
    let io = std::io::Error::other("injected column read");
    *index.hooks.column_failure.lock().unwrap() =
        Some(tantivy::TantivyError::IoError(Arc::new(io)));
    let error = raw_search(&index).unwrap_err();
    assert!(matches!(error, SearchError::Io(_)), "{error:?}");
    assert!(!error.to_string().contains("injected"), "{error}");
    assert!(index.rebuild_owed.pending().is_none());

    *index.hooks.column_failure.lock().unwrap() = Some(tantivy::TantivyError::InvalidArgument(
        "injected corrupt column".to_owned(),
    ));
    let error = raw_search(&index).unwrap_err();
    assert!(matches!(error, SearchError::Damaged { .. }), "{error:?}");
    assert!(index.rebuild_owed.pending().is_some());
    assert_eq!(1, raw_search(&index).unwrap().len());
}

fn report(index: &SearchIndex, view: &SearchView, generation: GenerationId) {
    let scope = generation_scope(index.index_id, RAW_GRAPH, generation);
    index.mark_damaged(view, Some(&scope));
}

fn pending_generation(index: &SearchIndex) -> Option<GenerationId> {
    index.damaged.lock().unwrap().graphs.get(RAW_GRAPH).copied()
}

/// Queues the pending graph repair and drains it until a new generation is published.
fn repair_cycle(index: &SearchIndex, store: &GraphStore) -> GenerationId {
    let before = index.active_generation(RAW_GRAPH);
    assert!(index.queue_repairs(store));
    drain_all(index, store);
    let after = index.active_generation(RAW_GRAPH).unwrap();
    assert_ne!(before, Some(after));
    after
}

#[test]
fn stale_reports_ignored() {
    let dir = tempdir().unwrap();
    let (store, index) = settled(dir.path());
    let first = index.active_generation(RAW_GRAPH).unwrap();
    let first_view = index.pin_view();
    report(&index, &first_view, first);
    let second = repair_cycle(&index, &store);
    let second_view = index.pin_view();
    report(&index, &second_view, second);
    let third = repair_cycle(&index, &store);
    let third_view = index.pin_view();

    // Current first, then late reports from two older pinned views.
    report(&index, &third_view, third);
    report(&index, &first_view, first);
    report(&index, &second_view, second);
    assert_eq!(Some(third), pending_generation(&index));
    let fourth = repair_cycle(&index, &store);

    // Stale first, then current.
    report(&index, &second_view, second);
    assert_eq!(None, pending_generation(&index));
    report(&index, &index.pin_view(), fourth);
    assert_eq!(Some(fourth), pending_generation(&index));
    repair_cycle(&index, &store);

    for (view, generation) in [(&first_view, first), (&third_view, third)] {
        report(&index, view, generation);
    }
    assert_eq!(0, index.pending_repairs());
    assert!(!index.queue_repairs(&store));
    assert!(!queued_reindex(&store));
}

#[test]
fn publication_supersedes_report() {
    let dir = tempdir().unwrap();
    let (store, index) = settled(dir.path());
    let reported = index.active_generation(RAW_GRAPH).unwrap();
    report(&index, &index.pin_view(), reported);
    // An unrelated reindex publishes a newer generation before the report is queued.
    store.ensure_reindex(&GraphId::new(RAW_GRAPH)).unwrap();
    drain_all(&index, &store);
    assert_ne!(Some(reported), index.active_generation(RAW_GRAPH));
    assert!(!index.queue_repairs(&store));
    assert_eq!(0, index.pending_repairs());
    assert!(!queued_reindex(&store));
}

#[test]
fn damage_ends_rest() {
    let dir = tempdir().unwrap();
    let mut node = CraqleNode::open(dir.path()).unwrap();
    let graph = crate::tests::rest_worker(&mut node, Duration::from_secs(3_600));
    let damaged = node.search.active_generation(graph.as_str()).unwrap();
    let scope = generation_scope(node.search.index_id, graph.as_str(), damaged);
    node.search
        .mark_damaged(&node.search.pin_view(), Some(&scope));
    let deadline = std::time::Instant::now() + Duration::from_secs(180);
    while node.search.active_generation(graph.as_str()) == Some(damaged) {
        assert!(
            std::time::Instant::now() < deadline,
            "damage never repaired"
        );
        std::thread::yield_now();
    }
    assert_eq!(1, node.search.search("firstneedle", 10).unwrap().len());
}

#[test]
fn deleted_graph_ignored() {
    let dir = tempdir().unwrap();
    let (store, index) = settled(dir.path());
    let reported = index.active_generation(RAW_GRAPH).unwrap();
    let view = index.pin_view();
    report(&index, &view, reported);
    store.delete_graph(&GraphId::new(RAW_GRAPH)).unwrap();
    drain_all(&index, &store);
    assert_eq!(None, index.active_generation(RAW_GRAPH));
    assert!(!index.queue_repairs(&store));
    report(&index, &view, reported);
    assert_eq!(0, index.pending_repairs());
}

#[test]
fn failed_enqueue_rereported() {
    let dir = tempdir().unwrap();
    let (store, index) = settled(dir.path());
    let reported = index.active_generation(RAW_GRAPH).unwrap();
    index.set_retry_now(1_000);
    report(&index, &index.pin_view(), reported);
    store.arm_commit_failure();
    assert!(!index.queue_repairs(&store));
    report(&index, &index.pin_view(), reported);
    assert_eq!(Some(reported), pending_generation(&index));
    index.set_retry_now(1_000 + RETRY_MAX_MS);
    assert!(index.queue_repairs(&store));
    assert_eq!(0, index.pending_repairs());
    assert!(queued_reindex(&store));
}

#[test]
fn stale_overflow_ignored() {
    let index = SearchIndex::open_in_memory().unwrap();
    let view = index.pin_view();
    for graph in 0..DAMAGED_GRAPHS {
        let graph = format!("urn:test:capacity:{graph}");
        index.set_generation(&graph, Some(DIRECT_GENERATION));
        let scope = generation_scope(index.index_id, &graph, DIRECT_GENERATION);
        index.mark_damaged(&index.pin_view(), Some(&scope));
    }
    // A full set neither escalates nor evicts for a report the current view no longer shows.
    let stale = generation_scope(index.index_id, "urn:test:capacity:gone", GenerationId(9));
    index.mark_damaged(&view, Some(&stale));
    assert_eq!(DAMAGED_GRAPHS, index.pending_repairs());
    assert!(index.rebuild_owed.pending().is_none());
}

#[test]
fn concurrent_reports_keep() {
    let index = Arc::new(SearchIndex::open_in_memory().unwrap());
    index.set_generation(RAW_GRAPH, Some(DIRECT_GENERATION));
    let old = index.pin_view();
    let current = GenerationId(2);
    index.set_generation(RAW_GRAPH, Some(current));
    let barrier = Arc::new(std::sync::Barrier::new(8));
    std::thread::scope(|scope| {
        for reporter in 0..8 {
            let (index, old, barrier) = (Arc::clone(&index), Arc::clone(&old), barrier.clone());
            scope.spawn(move || {
                barrier.wait();
                for _ in 0..200 {
                    if reporter % 2 == 0 {
                        report(&index, &old, DIRECT_GENERATION);
                    } else {
                        report(&index, &index.pin_view(), current);
                    }
                }
            });
        }
    });
    assert_eq!(Some(current), pending_generation(&index));
    assert_eq!(1, index.pending_repairs());
}

#[test]
fn sweep_removes_unaddressed() {
    let dir = tempdir().unwrap();
    let (store, index) = settled(dir.path());
    let active = index.active_generation(RAW_GRAPH).unwrap();
    let malformed = RawDoc {
        scope: Some(vec![0; 8]),
        key: Some(b"no key of a generation".to_vec()),
        ..RawDoc::valid(&index)
    };
    let orphan_scope = generation_scope(index.index_id, "urn:test:orphan", GenerationId(77));
    let orphan = RawDoc {
        scope: Some(orphan_scope),
        key: Some(generation_key("urn:test:orphan", GenerationId(77))),
        ..RawDoc::valid(&index)
    };
    let missing = RawDoc {
        scope: None,
        key: None,
        ..RawDoc::valid(&index)
    };
    for raw in [malformed, orphan, missing] {
        write_raw(&index, raw);
    }
    let before = index.pin_view();
    raw_search(&index).unwrap_err();
    let sweeps = index.sweeps.load(Ordering::SeqCst);
    finish_repair(&index, &store);
    assert_eq!(sweeps + 1, index.sweeps.load(Ordering::SeqCst));
    assert_ne!(Some(active), index.active_generation(RAW_GRAPH));

    // A reader pinned before the sweep cannot restart the finished repair.
    index.mark_damaged(&before, None);
    assert!(index.rebuild_owed.pending().is_none());
}

#[test]
fn overflow_repair_completes() {
    let dir = tempdir().unwrap();
    let (store, index) = settled(dir.path());
    for graph in 0..=DAMAGED_GRAPHS {
        let graph = format!("urn:test:overflow:{graph}");
        index.set_generation(&graph, Some(DIRECT_GENERATION));
        let scope = generation_scope(index.index_id, &graph, DIRECT_GENERATION);
        write_raw(
            &index,
            RawDoc {
                scope: Some(scope.clone()),
                stable: None,
                key: Some(generation_key(&graph, DIRECT_GENERATION)),
                ..RawDoc::valid(&index)
            },
        );
        index.mark_damaged(&index.pin_view(), Some(&scope));
    }
    assert!(index.rebuild_owed.pending().is_some());
    finish_repair(&index, &store);
    assert_eq!(0, index.pending_repairs());
}

#[test]
fn sweep_keeps_staged() {
    let dir = tempdir().unwrap();
    let (store, index) = settled(dir.path());
    let staged = GraphId::new("urn:test:staged");
    store.create_graph(&staged).unwrap();
    let job = store
        .begin_search_stage(&StageRequest {
            index_id: index.index_id,
            graph: staged.clone(),
            target: store.current_dirty_token(),
            session: index.session,
            anew: false,
        })
        .unwrap();
    write_raw(
        &index,
        RawDoc {
            scope: Some(generation_scope(
                index.index_id,
                staged.as_str(),
                job.generation,
            )),
            key: Some(generation_key(staged.as_str(), job.generation)),
            ..RawDoc::valid(&index)
        },
    );
    let active = index.pin_view().generations.as_ref().clone();
    index.sweep_unaddressed(&store, &active).unwrap();
    assert_eq!(1, index.pin_view().searcher.num_docs());
}

#[test]
fn finish_failure_resumes() {
    let dir = tempdir().unwrap();
    let (store, index) = unaddressed(dir.path());
    raw_search(&index).unwrap_err();
    let target = drain_all(&index, &store);
    // The sweep commits, then the durable rebuild completion fails once.
    store.arm_commit_failure();
    index.complete_coverage(&store, target).unwrap_err();
    assert!(rebuild_bound(&store));
    assert_eq!(0, index.pin_view().searcher.num_docs());
    index.complete_coverage(&store, target).unwrap();
    assert!(!rebuild_bound(&store));
    assert!(raw_search(&index).unwrap().is_empty());
}

/// Damage that is reported again during its rebuild leaves no pass behind the work of that rebuild.
#[test]
fn repeated_requests_progress() {
    let dir = tempdir().unwrap();
    let (store, index) = unaddressed(dir.path());
    for _ in 0..2 {
        raw_search(&index).unwrap_err();
        index.drain_queues(&store, one_pass(&store)).unwrap();
    }
    let target = store.current_dirty_token();
    index.complete_coverage(&store, target).unwrap();
    assert!(raw_search(&index).unwrap().is_empty());
}

/// A store with one text whose new index is bound to its first rebuild.
fn first_rebuild(root: &Path) -> (Arc<GraphStore>, Arc<SearchIndex>) {
    let store = Arc::new(GraphStore::open(root.join("store")).unwrap());
    let index = Arc::new(SearchIndex::open(root.join("search")).unwrap());
    assert!(index.bind_store(&store).unwrap().is_some());
    let graph = GraphId::new(RAW_GRAPH);
    store.create_graph(&graph).unwrap();
    write_needle(&store, &graph, 0);
    (store, index)
}

/// Whether each of these graphs is found by all its needles, of which the count is given.
fn assert_complete(index: &SearchIndex, graphs: &[(GraphId, u64)], case: &str) {
    for (graph, needles) in graphs {
        for needle in 0..*needles {
            let hits = index
                .search(&format!("rebuildneedle{needle}"), 1_000)
                .unwrap();
            let hits = hits.iter().filter(|hit| hit.graph_id == graph.as_str());
            assert_eq!(hits.count(), 1, "{case}: {graph} {needle}");
        }
    }
}

/// Graphs that come during a rebuild lose no text, wherever it stands and also if it never ends.
/// Once it has listed all graphs, they are indexed text by text, as without a rebuild.
#[test]
fn late_graphs_complete() {
    let term = |graph: &GraphId| crate::store::hash_term(&EncodedTerm::from_named_node(&graph.0));
    for case in [
        "listing", "listed", "opened", "damaged", "replaced", "stuck",
    ] {
        let dir = tempdir().unwrap();
        let open = |folder: &str| {
            let mut index = SearchIndex::open(dir.path().join(folder)).unwrap();
            index.prepared_bytes = 1 << 20;
            index
        };
        let store = GraphStore::open(dir.path().join("store")).unwrap();
        let mut graphs: Vec<_> = (0..12)
            .map(|number| GraphId::new(&format!("urn:test:early:{number}")))
            .collect();
        graphs.sort_by_key(&term);
        write_graphs(&store, &graphs, (2, "early"));
        for graph in &graphs {
            (0..2).for_each(|number| write_needle(&store, graph, number));
        }
        let mut expected: Vec<_> = graphs.iter().map(|graph| (graph.clone(), 2)).collect();
        let (mut store, mut index) = (store, open("search"));
        crate::flush_search_queue(&store, &index).unwrap();
        drop(index);
        // Another index lists all graphs again, although their texts left the queue long ago.
        index = open("other");
        index.bind_store(&store).unwrap();
        assert!(store.drain_fts_queue(1).unwrap().is_empty());
        if case == "stuck" {
            write_text(&store, &graphs[0], (9, &"word ".repeat(200_000)));
        }
        let list = |store: &GraphStore, index: &SearchIndex, rows| {
            let scan = RebuildScan {
                index_id: index.index_id,
                row_limit: rows,
                byte_limit: 1 << 20,
            };
            store.queue_search_rebuild(&scan).unwrap().remaining
        };
        assert!(list(&store, &index, 6));
        // One of these lies before the place that the list has reached, one behind it.
        let names = (0..).map(|number| GraphId::new(&format!("urn:test:late:{number}")));
        let place = term(&graphs[5]);
        let before = names.clone().find(|graph| term(graph) < place).unwrap();
        let behind = names.clone().find(|graph| term(graph) > place).unwrap();
        for graph in [&before, &behind] {
            store.create_graph(graph).unwrap();
            (0..2).for_each(|number| write_needle(&store, graph, number));
            expected.push((graph.clone(), 2));
        }
        if case == "listing" {
            index.drain_queues(&store, whole_queue(&store)).unwrap();
        }
        while list(&store, &index, 6) {}
        assert!(store.rebuild_listed(index.index_id).unwrap());

        // The first of these comes in one step, the second one in several.
        let [single, stepped] = ["single", "stepped"].map(|name| {
            let graph = GraphId::new(&format!("urn:test:{name}"));
            store.create_graph(&graph).unwrap();
            graph
        });
        (0..3).for_each(|number| write_needle(&store, &single, number));
        write_needle(&store, &stepped, 0);
        match case {
            "opened" => {
                store.persist().unwrap();
                drop((store, index));
                store = GraphStore::open(dir.path().join("store")).unwrap();
                index = open("other");
                index.bind_store(&store).unwrap();
            }
            "damaged" => index.rebuild_owed.request(),
            _ => {}
        }
        index.drain_queues(&store, whole_queue(&store)).unwrap();
        let whole = store.drain_reindex_queue(100).unwrap();
        for graph in [&single, &stepped] {
            assert!(whole.iter().all(|entry| entry.graph != *graph), "{case}");
            assert!(index.active_generation(graph.as_str()).is_some(), "{case}");
        }
        if case == "replaced" {
            drop(index);
            index = open("third");
            index.bind_store(&store).unwrap();
        }
        // So many texts come at once that the queue takes the whole graph instead of them.
        write_needle(&store, &stepped, 1);
        let texts = store.drain_fts_queue(100).unwrap();
        let texts: Vec<_> = (texts.into_iter())
            .filter(|entry| entry.graph == stepped)
            .collect();
        store.acknowledge_fts_queue(&texts).unwrap();
        store.ensure_reindex(&stepped).unwrap();
        index.drain_queues(&store, whole_queue(&store)).unwrap();
        write_needle(&store, &stepped, 2);
        expected.extend([(single, 3), (stepped, 3)]);

        let flushed = crate::flush_search_queue(&store, &index);
        assert_eq!(flushed.is_err(), case == "stuck", "{case}: {flushed:?}");
        for _ in 0..8 {
            index.drain_queues(&store, whole_queue(&store)).unwrap();
        }
        assert_eq!(rebuild_bound(&store), case == "stuck", "{case}");
        let found = if case == "stuck" {
            &expected[1..]
        } else {
            &expected
        };
        assert_complete(&index, found, case);
    }
}

/// Waits until the background work has done this.
fn wait_until(done: impl Fn() -> bool, what: &str) {
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while !done() {
        assert!(std::time::Instant::now() < deadline, "{what}");
        std::thread::yield_now();
    }
}

/// While a rebuild is pending, no pass goes on to work that came after its beginning, unless a graph
/// that cannot be indexed keeps the rebuild from its end anyway.
#[test]
fn rebuild_pass_bounded() {
    for stuck in [false, true] {
        let dir = tempdir().unwrap();
        let (store, mut index) = first_rebuild(dir.path());
        Arc::get_mut(&mut index).unwrap().prepared_bytes = 1 << 20;
        if stuck {
            let large = queue_graph(&store, 0, 0);
            write_text(&store, &large, (0, &"word ".repeat(200_000)));
        }
        for _ in 0..8 {
            index.drain_queues(&store, whole_queue(&store)).unwrap();
        }
        assert!(rebuild_bound(&store));
        assert_eq!(store.has_search_failures().unwrap(), stuck);
        write_needles(&store, 0..20);
        let later = store.clone();
        let mut first = true;
        *index.hooks.snapshot.lock().unwrap() = Some(Box::new(move || {
            if std::mem::take(&mut first) {
                write_needles(&later, 20..50);
            }
        }));
        let mut request = whole_queue(&store);
        let target = request.bound.max_token;
        request.control.overlap = Some(Duration::ZERO);
        let progress = index.drain_queues(&store, request).unwrap();
        assert_eq!(progress.covered, if stuck { 50 } else { 20 });
        assert_eq!(progress.recovery > target, stuck);
    }
}

/// A rebuild ends although two documents that are indexed already change again in each pass.
#[test]
fn rewrites_release_rebuild() {
    let dir = tempdir().unwrap();
    let (store, index) = first_rebuild(dir.path());
    drain_all(&index, &store);
    write_needles(&store, 0..2);
    let rounds = Arc::new(AtomicU64::new(0));
    let (writer, count) = (store.clone(), rounds.clone());
    *index.hooks.snapshot.lock().unwrap() = Some(Box::new(move || {
        if rebuild_bound(&writer) {
            let number = count.fetch_add(1, Ordering::SeqCst);
            if number < 8 {
                let text = format!("again{number}");
                write_graphs(&writer, &[GraphId::new(RAW_GRAPH)], (2, &text));
            }
        }
    }));
    let worker = crate::SearchUpdateWorker::start(store.clone(), index.clone());
    worker.waker.wake();
    wait_until(|| !rebuild_bound(&store), "the rebuild never ends");
    assert!((1..8).contains(&rounds.load(Ordering::SeqCst)));
}

/// A graph that is queued as a whole for earlier work takes the place of that work, also when it
/// waits already at a later one, and then keeps it.
#[test]
fn reindex_takes_place() {
    for waits in [false, true] {
        let dir = tempdir().unwrap();
        let (store, index) = settled(dir.path());
        let graph = GraphId::new(RAW_GRAPH);
        write_needle(&store, &graph, 0);
        let since = store.drain_fts_queue(1).unwrap()[0].tokens.oldest;
        write_needle(&store, &graph, 1);
        if waits {
            assert!(store.ensure_reindex(&graph).unwrap().0 > since);
        }
        assert_eq!(store.reindex_since(&graph, since).unwrap(), (since, true));
        assert_eq!(store.reindex_since(&graph, since).unwrap(), (since, false));
        let queued = QueueScan {
            after: None,
            max_token: Some(since),
            row_limit: 8,
            byte_limit: 4_096,
        };
        let queued = store.scan_fts_reindexes(&queued).unwrap().entries;
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].tokens.oldest, since);
        assert_eq!(queued[0].tokens.latest, store.current_dirty_token());
        crate::flush_search_queue(&store, &index).unwrap();
        assert!(store.drain_reindex_queue(8).unwrap().is_empty());
        for needle in ["rebuildneedle0", "rebuildneedle1"] {
            assert_eq!(index.search(needle, 8).unwrap().len(), 1, "{needle}");
        }
    }
}

/// Creates a graph in each pass while a rebuild is pending, and counts them.
fn write_meanwhile(store: &Arc<GraphStore>, index: &SearchIndex) -> Arc<AtomicU64> {
    let written = Arc::new(AtomicU64::new(0));
    let (writer, counted) = (store.clone(), written.clone());
    *index.hooks.pass.lock().unwrap() = Some(Box::new(move || {
        let number = counted.load(Ordering::SeqCst);
        if number < 60 && rebuild_bound(&writer) {
            let graph = GraphId::new(&format!("urn:test:meanwhile:{number}"));
            writer.create_graph(&graph).unwrap();
            write_needle(&writer, &graph, 1);
            counted.store(number + 1, Ordering::SeqCst);
        }
    }));
    written
}

/// A rebuild ends although a graph is created in each of its passes, and no text of these is lost:
/// also when a graph came after the list was made, the store opened again or a flush waits.
#[test]
fn rebuild_outruns_writer() {
    let mut endless = Vec::new();
    for case in ["at once", "listed", "opened again", "flush"] {
        let dir = tempdir().unwrap();
        let (mut store, mut index) = first_rebuild(dir.path());
        if case != "at once" {
            index.drain_queues(&store, whole_queue(&store)).unwrap();
            let late = GraphId::new("urn:test:late");
            store.create_graph(&late).unwrap();
            write_needle(&store, &late, 2);
        }
        if case == "opened again" {
            store.persist().unwrap();
            drop((store, index));
            store = Arc::new(GraphStore::open(dir.path().join("store")).unwrap());
            index = Arc::new(SearchIndex::open(dir.path().join("search")).unwrap());
            index.bind_store(&store).unwrap();
        }
        assert!(rebuild_bound(&store), "{case}");
        let written = write_meanwhile(&store, &index);
        let worker = crate::SearchUpdateWorker::start(store.clone(), index.clone());
        match case {
            "flush" => worker.flush().unwrap(),
            _ => worker.waker.wake(),
        }
        wait_until(|| !rebuild_bound(&store), "the rebuild never ends");
        let written = written.load(Ordering::SeqCst);
        if written >= 10 {
            endless.push((case, written));
        }
        worker.flush().unwrap();
        let late = u64::from(case != "at once");
        for (needle, expected) in [(0, 1), (1, written), (2, late)] {
            let hits = index.search(&format!("rebuildneedle{needle}"), 100);
            assert_eq!(hits.unwrap().len() as u64, expected, "{case} {needle}");
        }
    }
    assert!(endless.is_empty(), "{endless:?}");
}

/// A rebuild ends also when one flush after the other gives up in the middle of a pass.
#[test]
fn abandoned_flushes_passed() {
    let dir = tempdir().unwrap();
    let (store, index) = first_rebuild(dir.path());
    let written = write_meanwhile(&store, &index);
    let write = index.hooks.pass.lock().unwrap().take();
    let worker = crate::SearchUpdateWorker::start(store.clone(), index.clone());
    let (sender, writer) = (worker.waker.sender.clone(), store.clone());
    let mut write = write.unwrap();
    let mut last: Option<DrainControl> = None;
    *index.hooks.pass.lock().unwrap() = Some(Box::new(move || {
        if let Some(control) = last.take() {
            control.cancel();
        }
        write();
        if !rebuild_bound(&writer) {
            return;
        }
        let (reply, _) = mpsc::channel();
        let target = writer.current_dirty_token();
        let request = crate::SearchWorkerMessage::flush_reply(reply, target);
        if let crate::SearchWorkerMessage::Flush(request) = &request {
            last = Some(request.control.clone());
        }
        drop(sender.try_send(request));
    }));
    worker.waker.wake();
    wait_until(|| !rebuild_bound(&store), "the rebuild never ends");
    let written = written.load(Ordering::SeqCst);
    assert!((1..10).contains(&written), "{written} passes");
}

/// The first pass of a rebuild takes the list of all graphs, however little a pass may read, so
/// graphs that come later do not move its target.
#[test]
fn rebuild_lists_once() {
    let dir = tempdir().unwrap();
    let (store, _) = needle_store(dir.path(), 20, 1);
    let index = SearchIndex::open_in_memory().unwrap();
    index.bind_store(&store).unwrap();
    let target = store.current_dirty_token();
    let covers = |target: u64| {
        let mut request = whole_queue(&store);
        request.bound.chunk = 5;
        request.bound.max_token = Some(target);
        index.drain_queues(&store, request).unwrap().recovery
    };
    let first = covers(target);
    assert!(first > Some(target));
    for number in 0..20 {
        queue_graph(&store, number, 1);
    }
    assert_eq!(covers(first.unwrap()), first);
}

/// A rebuild that a graph keeps from its end, since it can never be indexed, holds no later text up.
#[test]
fn stuck_rebuild_passed() {
    let dir = tempdir().unwrap();
    let (store, mut index) = first_rebuild(dir.path());
    Arc::get_mut(&mut index).unwrap().prepared_bytes = 16 * 1_024;
    let large = GraphId::new(RAW_GRAPH);
    write_text(&store, &large, (0, &"word ".repeat(1_000)));
    let worker = crate::SearchUpdateWorker::start(store.clone(), index.clone());
    worker.flush().unwrap_err();
    for number in 1..4 {
        let graph = GraphId::new(&format!("urn:test:late:{number}"));
        store.create_graph(&graph).unwrap();
        write_needle(&store, &graph, number);
        worker.waker.wake();
        let query = format!("rebuildneedle{number}");
        let found = || index.search(&query, 8).unwrap().len() == 1;
        wait_until(found, "a later text is never found");
        assert!(rebuild_bound(&store));
    }
}

/// Work that joins a graph while the first rebuild stages it is drained by the same flush.
#[test]
fn joined_work_drained() {
    for reopened in [false, true] {
        let dir = tempdir().unwrap();
        let (mut store, mut index) = first_rebuild(dir.path());
        while !store.has_search_stages().unwrap() {
            index.drain_queues(&store, whole_queue(&store)).unwrap();
        }
        let graph = GraphId::new(RAW_GRAPH);
        write_needle(&store, &graph, 1);
        let mut batch = store.new_batch();
        let term = EncodedTerm::from_named_node(&graph.0);
        let term = store.lookup_term(&term).unwrap().unwrap();
        store.enqueue_fts_reindex(&mut batch, term).unwrap();
        store.commit(batch).unwrap();
        if reopened {
            store.persist().unwrap();
            drop((store, index));
            store = Arc::new(GraphStore::open(dir.path().join("store")).unwrap());
            index = Arc::new(SearchIndex::open(dir.path().join("search")).unwrap());
            index.bind_store(&store).unwrap();
        }
        let worker = crate::SearchUpdateWorker::start(store.clone(), index.clone());
        worker.flush().unwrap();
        assert!(!rebuild_bound(&store));
        for needle in ["rebuildneedle0", "rebuildneedle1"] {
            assert_eq!(1, index.search(needle, 8).unwrap().len(), "{needle}");
        }
    }
}

/// Graphs that come or go while the first rebuild ends fail no flush and are settled later,
/// whether or not the index worker gave their work a place in the queue yet.
#[test]
fn late_changes_settled() {
    let late = GraphId::new("urn:test:late");
    let first = GraphId::new(RAW_GRAPH);
    let mut failed = Vec::new();
    for (name, waits, expected) in [
        ("empty", false, 1),
        ("created", false, 2),
        ("created", true, 2),
        ("deleted", false, 0),
        ("deleted", true, 0),
    ] {
        let dir = tempdir().unwrap();
        let (store, index) = first_rebuild(dir.path());
        let target = drain_all(&index, &store);
        store.pause_index_worker(true);
        let worker = waits.then(|| crate::store::IndexWorker::start(store.clone()));
        match name {
            "deleted" => store.delete_graph(&first).unwrap(),
            _ => store.create_graph(&late).unwrap(),
        }
        if name == "created" {
            write_needle(&store, &late, 1);
        }
        let ended = index.complete_coverage(&store, target);
        failed.extend(ended.err().map(|error| (name, waits, error)));
        // Opening the store again now builds nothing anew.
        assert_eq!(index.bind_store(&store).unwrap(), None, "{name}");
        let target = drain_all(&index, &store);
        let ended = index.complete_coverage(&store, target);
        failed.extend(ended.err().map(|error| (name, waits, error)));
        let hits = ["rebuildneedle0", "rebuildneedle1"].map(|needle| index.search(needle, 8));
        let hits: usize = hits.into_iter().map(|hits| hits.unwrap().len()).sum();
        assert_eq!(expected, hits, "{name}");
        drop(worker);
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

/// A graph without content that is there before the first rebuild begins fails no flush.
#[test]
fn empty_graph_rebuilt() {
    let dir = tempdir().unwrap();
    let (store, index) = first_rebuild(dir.path());
    let empty = GraphId::new("urn:test:empty");
    store.create_graph(&empty).unwrap();
    crate::flush_search_queue(&store, &index).unwrap();
    assert!(!rebuild_bound(&store));
    write_needle(&store, &empty, 1);
    crate::flush_search_queue(&store, &index).unwrap();
    assert_eq!(1, index.search("rebuildneedle1", 8).unwrap().len());
}

/// A store with a deleted graph whose index folder is gone builds a new index, which ends also when
/// another graph is deleted meanwhile, after a stop in between, and without the older search rows.
#[test]
fn lost_folder_rebuilt() {
    for case in [
        "deleted before",
        "deleted meanwhile",
        "deletion unsettled",
        "stopped",
        "rows dropped",
    ] {
        let dir = tempdir().unwrap();
        let open = || {
            let store = GraphStore::open(dir.path().join("store")).unwrap();
            let index = SearchIndex::open(dir.path().join("search")).unwrap();
            let owed = index.bind_store(&store).unwrap();
            (store, index, owed)
        };
        let graphs = [0, 1, 2].map(|number| GraphId::new(&format!("urn:test:folder:{number}")));
        let node = CraqleNode::open(dir.path()).unwrap();
        for graph in &graphs {
            let request = crate_request(graph, "folderneedle", true);
            node.create_crate(&AllowAllAuthorizer, request).unwrap();
        }
        node.flush_search_updates().unwrap();
        node.delete_graph(&AllowAllAuthorizer, &graphs[0]).unwrap();
        node.flush_search_updates().unwrap();
        drop(node);
        std::fs::remove_dir_all(dir.path().join("search")).unwrap();
        match case {
            "rows dropped" => {
                let store = GraphStore::open(dir.path().join("store")).unwrap();
                store.drop_search_rows(true);
                store.persist().unwrap();
            }
            "deleted meanwhile" | "deletion unsettled" | "stopped" => {
                let (store, index, owed) = open();
                assert!(owed.is_some(), "{case}");
                index.drain_queues(&store, whole_queue(&store)).unwrap();
                if case != "stopped" {
                    // A flush from before the deletion ends without it, also if the queue does not
                    // show the deletion yet.
                    let target = store.current_dirty_token();
                    delete_unsettled(&store, &graphs[1]);
                    if case == "deleted meanwhile" {
                        store.catch_up_index().unwrap();
                    }
                    assert!(passes_end(&index, &store, target), "{case}");
                    index.complete_coverage(&store, target).unwrap();
                }
                store.persist().unwrap();
            }
            _ => {}
        }
        let node = CraqleNode::open(dir.path()).unwrap();
        let flushed = node.flush_search_updates();
        assert!(flushed.is_ok(), "{case}: {flushed:?}");
        let expected = if case.starts_with("delet") && case != "deleted before" {
            1
        } else {
            2
        };
        assert_eq!(expected, hit_count(&node, "folderneedle"), "{case}");
        drop(node);

        let (store, index, owed) = open();
        assert_eq!(owed, None, "{case}: the index is built once");
        // A living graph that names another index is still damage.
        let living = std::slice::from_ref(&graphs[2]);
        store.ensure_search_generations([9; 16], living).unwrap();
        assert!(index.bind_store(&store).unwrap().is_some(), "{case}");
    }
}

/// Work that is due and has lost its place in the queue is damage, and no work that is to come.
#[test]
fn lost_place_refused() {
    for whole in [false, true] {
        let dir = tempdir().unwrap();
        let store = GraphStore::open(dir.path()).unwrap();
        let index = SearchIndex::open_in_memory().unwrap();
        index.bind_store(&store).unwrap();
        drain_all(&index, &store);
        let graph = GraphId::new(RAW_GRAPH);
        store.create_graph(&graph).unwrap();
        write_needle(&store, &graph, 0);
        if whole {
            store.ensure_reindex(&graph).unwrap();
        }
        store.drop_search_rows(false);
        let target = store.current_dirty_token();
        let ended = index.complete_coverage(&store, target);
        let code = "search-generation-manifest-invalid";
        let refused = |error: &SearchError| error.to_string().contains(code);
        assert!(ended.as_ref().is_err_and(refused), "{whole}: {ended:?}");
    }
}

/// Indexes one crate, then adds a matching document with no scope, key, or identity.
fn unaddressed_node(dir: &Path) -> (crate::CraqleNode, Vec<(String, String)>) {
    let graph = GraphId::new("urn:test:unaddressed");
    let node = crate::CraqleNode::open(dir).unwrap();
    node.create_crate(
        &crate::AllowAllAuthorizer,
        crate_request(&graph, "sweepneedle", true),
    )
    .unwrap();
    node.flush_search_updates().unwrap();
    let expected = sweep_search(&node).unwrap();
    assert!(!expected.is_empty());
    let mut document = TantivyDocument::default();
    document.add_text(node.search.f_all_text, "sweepneedle");
    node.search
        .writer()
        .unwrap()
        .add_document(document)
        .unwrap();
    node.search.write_epoch.fetch_add(1, Ordering::SeqCst);
    node.search.commit().unwrap();
    (node, expected)
}

fn sweep_search(node: &crate::CraqleNode) -> crate::Result<Vec<(String, String)>> {
    let hits = node.search(
        &crate::AllowAllAuthorizer,
        crate::SearchRequest {
            query: "sweepneedle",
            limit: 10,
        },
    )?;
    Ok(hits
        .into_iter()
        .map(|hit| (hit.graph_id, hit.subject_iri))
        .collect())
}

/// Waits, without searching, until the worker durably adopts the whole-rebuild request.
fn await_adopted(node: &crate::CraqleNode) {
    let deadline = std::time::Instant::now() + Duration::from_secs(180);
    while node.search.rebuild_owed.pending().is_some() {
        assert!(
            std::time::Instant::now() < deadline,
            "rebuild never adopted"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn unaddressed_repair_completes() {
    let dir = tempdir().unwrap();
    let (node, expected) = unaddressed_node(dir.path());
    let sweeps = node.search.sweeps.load(Ordering::SeqCst);
    let error = sweep_search(&node).unwrap_err();
    assert_eq!(error.kind(), crate::CraqleErrorKind::CorruptDerivedData);
    await_adopted(&node);
    // A flush requested after adoption covers the rebuild and its final sweep.
    node.flush_search_updates().unwrap();
    assert_eq!(expected, sweep_search(&node).unwrap());
    assert_eq!(sweeps + 1, node.search.sweeps.load(Ordering::SeqCst));
    assert!(node.search.rebuild_owed.pending().is_none());
    assert!(!rebuild_bound(&node.store));
}

#[test]
fn adopted_sweep_reopens() {
    let dir = tempdir().unwrap();
    let (node, expected) = unaddressed_node(dir.path());
    sweep_search(&node).unwrap_err();
    await_adopted(&node);
    drop(node);

    let node = crate::CraqleNode::open(dir.path()).unwrap();
    node.flush_search_updates().unwrap();
    assert_eq!(expected, sweep_search(&node).unwrap());
    assert!(!rebuild_bound(&node.store));
}
