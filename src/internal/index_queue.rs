//! Queues what each commit owes the query index and search, and settles many commits as one.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::collections::BTreeMap;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use commonstorage::{ByteView, Readable, Snapshot};

use super::{
    EncodedQuad, FtsQueueKey, GraphStore, IndexHeaderRead, NetQuadTransition, PendingFts,
    QV_DEBT_TAG, QV_POSITION_KEY, QuadKey, QuadMutation, Result, StoreError, StoreReadSnapshot,
    TermId, WriteBatch, coalesced_transitions,
};

/// Quad changes that one index commit takes at most, so that other commits need not wait long.
const PASS_CHANGES: usize = 16_384;
/// Longest time a waiting reader stays in line before it looks at its own limits again.
const WAIT_SLICE: Duration = Duration::from_millis(20);
/// How long a query waits for the index before it goes on without it.
const QUERY_WAIT: Duration = Duration::from_secs(1);
/// A commit with this many quad changes returns once the index holds them, so that the next query
/// need not wait for them.
const LARGE_CHANGE: usize = 512;
/// Commits wait for the index once the oldest change it lacks has this age.
const LAG_LIMIT: Duration = Duration::from_millis(500);
/// A missed wake or a failed pass is made up for after this time.
const IDLE_POLL: Duration = Duration::from_millis(500);

const ROW_VERSION: u8 = 1;
const DELETED_FLAG: u8 = 1;
const REINDEX_FLAG: u8 = 2;
const ROW_HEADER: usize = 6;
const CHANGE_BYTES: usize = 49;
const TERM_BYTES: usize = 16;

/// Work of the store that follows its commits.
pub(super) struct Follower {
    rows: Mutex<OpenRows>,
    /// The last state the index covered, kept only while later commits wait for it.
    covered: Mutex<Option<CoveredState>>,
    /// Since when the index lacks a commit, as far as this process knows.
    behind: Mutex<Option<Instant>>,
    /// Whether a worker settles the queue. Without one each commit settles it itself.
    attached: AtomicBool,
    woken: Mutex<bool>,
    changed: Condvar,
    /// Index commits that still succeed before one fails without a change.
    #[cfg(test)]
    failure_after: AtomicUsize,
    /// Quad changes per index commit.
    #[cfg(test)]
    pass_changes: AtomicUsize,
    /// Keeps the worker from settling anything.
    #[cfg(test)]
    paused: AtomicBool,
}

/// Queue rows that are not settled yet. Scans start at the lowest one, because a database may
/// pass over every settled row for a long time.
#[derive(Default)]
struct OpenRows {
    /// Highest number given out. The rows of one graph rise in the order of its commits.
    last: u64,
    graphs: BTreeMap<u64, TermId>,
}

/// What the queue held for one graph right before a snapshot was opened.
#[derive(Clone, Copy)]
pub(super) struct GraphQueue {
    graph: TermId,
    waits: bool,
    /// Rows with a higher number came later and have to be looked up.
    last: u64,
}

/// The queue rows of one commit and how much they hold.
#[derive(Default)]
pub(super) struct QueuedRows {
    numbers: Vec<u64>,
    changes: usize,
}

impl QueuedRows {
    pub(super) fn is_empty(&self) -> bool {
        self.numbers.is_empty()
    }
}

/// Index rows that cover exactly the commits `source` shows.
#[derive(Clone)]
struct CoveredState {
    source: Snapshot,
    index: Snapshot,
}

impl Default for Follower {
    fn default() -> Self {
        Self {
            rows: Mutex::default(),
            covered: Mutex::default(),
            behind: Mutex::default(),
            attached: AtomicBool::new(false),
            woken: Mutex::default(),
            changed: Condvar::new(),
            #[cfg(test)]
            failure_after: AtomicUsize::new(usize::MAX),
            #[cfg(test)]
            pass_changes: AtomicUsize::new(PASS_CHANGES),
            #[cfg(test)]
            paused: AtomicBool::new(false),
        }
    }
}

impl Follower {
    fn rows(&self) -> MutexGuard<'_, OpenRows> {
        self.rows.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn open_row(&self, graph: TermId) -> u64 {
        let mut rows = self.rows();
        rows.last += 1;
        let number = rows.last;
        rows.graphs.insert(number, graph);
        number
    }

    /// Forgets rows that are settled, or that no commit wrote.
    pub(super) fn close_rows(&self, settled: &QueuedRows) {
        let mut rows = self.rows();
        for number in &settled.numbers {
            rows.graphs.remove(number);
        }
    }

    /// No row below this number waits in a snapshot that is opened afterwards.
    pub(super) fn lowest_row(&self) -> u64 {
        let rows = self.rows();
        rows.graphs.keys().next().copied().unwrap_or(rows.last + 1)
    }

    fn graph_queue(&self, graph: TermId) -> GraphQueue {
        let rows = self.rows();
        GraphQueue {
            graph,
            waits: rows.graphs.values().any(|waiting| *waiting == graph),
            last: rows.last,
        }
    }

    fn wake(&self) {
        *self.woken.lock().unwrap_or_else(PoisonError::into_inner) = true;
        self.changed.notify_one();
    }

    fn wait_woken(&self) {
        let woken = self.woken.lock().unwrap_or_else(PoisonError::into_inner);
        let (mut woken, _) = self
            .changed
            .wait_timeout_while(woken, IDLE_POLL, |woken| !*woken)
            .unwrap_or_else(PoisonError::into_inner);
        *woken = false;
    }

    #[cfg(not(test))]
    fn pass_changes(&self) -> usize {
        PASS_CHANGES
    }

    #[cfg(test)]
    fn pass_changes(&self) -> usize {
        self.pass_changes.load(Ordering::SeqCst)
    }

    /// Whether the index commit that comes now has to fail.
    #[cfg(test)]
    fn takes_failure(&self) -> bool {
        let next = |left: usize| (left != usize::MAX).then(|| left.wrapping_sub(1));
        let left = self
            .failure_after
            .try_update(Ordering::SeqCst, Ordering::SeqCst, next);
        left == Ok(0)
    }

    pub(super) fn is_attached(&self) -> bool {
        self.attached.load(Ordering::Acquire)
    }

    /// Notes a commit that the index lacks and returns the age of the oldest one.
    fn fall_behind(&self) -> Duration {
        let mut behind = self.behind.lock().unwrap_or_else(PoisonError::into_inner);
        behind.get_or_insert_with(Instant::now).elapsed()
    }

    /// The index now lacks only commits that ended after `since`, or none.
    fn catch_up(&self, since: Option<Instant>) {
        *self.behind.lock().unwrap_or_else(PoisonError::into_inner) = since;
    }

    fn covered(&self) -> Option<CoveredState> {
        self.covered
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn cover(&self, state: Option<CoveredState>) {
        *self.covered.lock().unwrap_or_else(PoisonError::into_inner) = state;
    }
}

/// What one commit owes for one graph.
#[derive(Default)]
struct OwedChange {
    transitions: Vec<NetQuadTransition>,
    search: SearchWork,
}

#[derive(Default)]
struct SearchWork {
    deleted: bool,
    reindex: bool,
    subjects: std::collections::BTreeSet<TermId>,
}

impl OwedChange {
    fn encode(&self) -> Vec<u8> {
        let changes = self.transitions.len();
        let subjects = self.search.subjects.len();
        let mut bytes =
            Vec::with_capacity(ROW_HEADER + changes * CHANGE_BYTES + subjects * TERM_BYTES);
        let deleted = u8::from(self.search.deleted) * DELETED_FLAG;
        let reindex = u8::from(self.search.reindex) * REINDEX_FLAG;
        bytes.extend([ROW_VERSION, deleted | reindex]);
        bytes.extend((changes as u32).to_be_bytes());
        for change in &self.transitions {
            bytes.push(u8::from(change.is_live));
            for term in [
                change.quad.subject,
                change.quad.predicate,
                change.quad.object,
            ] {
                bytes.extend(term.to_be_bytes());
            }
        }
        for subject in &self.search.subjects {
            bytes.extend(subject.to_be_bytes());
        }
        bytes
    }

    /// `None` for a row this version did not write, such as the debt of an earlier one.
    fn decode(graph: TermId, bytes: &[u8]) -> Option<Self> {
        let (header, rest) = bytes.split_first_chunk::<ROW_HEADER>()?;
        let [ROW_VERSION, flags, count @ ..] = *header else {
            return None;
        };
        let changes = (u32::from_be_bytes(count) as usize).checked_mul(CHANGE_BYTES)?;
        let (changes, subjects) = rest.split_at_checked(changes)?;
        let (changes, []) = changes.as_chunks::<CHANGE_BYTES>() else {
            return None;
        };
        let (subjects, []) = subjects.as_chunks::<TERM_BYTES>() else {
            return None;
        };
        let term = |bytes: &[u8]| bytes.try_into().ok().map(TermId::from_be_bytes);
        let transitions = changes.iter().map(|change| {
            let is_live = change[0] == 1;
            let quad = EncodedQuad {
                graph,
                subject: term(&change[1..17])?,
                predicate: term(&change[17..33])?,
                object: term(&change[33..])?,
            };
            Some(NetQuadTransition {
                quad,
                was_live: !is_live,
                is_live,
            })
        });
        Some(Self {
            transitions: transitions.collect::<Option<_>>()?,
            search: SearchWork {
                deleted: flags & DELETED_FLAG != 0,
                reindex: flags & REINDEX_FLAG != 0,
                subjects: subjects
                    .iter()
                    .copied()
                    .map(TermId::from_be_bytes)
                    .collect(),
            },
        })
    }
}

/// Queue rows that one commit settles together.
#[derive(Default)]
struct IndexPass {
    keys: Vec<ByteView>,
    graphs: std::collections::BTreeSet<TermId>,
    transitions: BTreeMap<QuadKey, NetQuadTransition>,
    search: BTreeMap<TermId, SearchWork>,
    changes: usize,
    unreadable: bool,
    /// The commit up to which the index is complete after this pass.
    position: Option<u64>,
}

impl IndexPass {
    /// Adds a row after all earlier ones of its graph.
    fn add(&mut self, key: ByteView, value: &[u8]) {
        let owed = queue_graph(&key)
            .and_then(|graph| OwedChange::decode(graph, value).map(|owed| (graph, owed)));
        self.keys.push(key);
        let Some((graph, owed)) = owed else {
            self.unreadable = true;
            return;
        };
        self.graphs.insert(graph);
        self.changes += 1 + owed.transitions.len();
        for change in owed.transitions {
            let EncodedQuad {
                graph,
                subject,
                predicate,
                object,
            } = change.quad;
            self.transitions
                .entry(GraphStore::quad_key(graph, subject, predicate, object))
                .and_modify(|known| known.is_live = change.is_live)
                .or_insert(change);
        }
        let SearchWork {
            deleted,
            reindex,
            subjects,
        } = owed.search;
        if !deleted && !reindex && subjects.is_empty() {
            return;
        }
        let work = self.search.entry(graph).or_default();
        if deleted {
            *work = SearchWork::default();
        }
        work.deleted |= deleted;
        work.reindex |= reindex;
        work.subjects.extend(subjects);
    }
}

fn owed_changes(
    mutations: &[QuadMutation],
    pending_fts: &PendingFts,
) -> BTreeMap<TermId, OwedChange> {
    let mut owed = BTreeMap::<TermId, OwedChange>::new();
    for change in coalesced_transitions(mutations) {
        let entry = owed.entry(change.quad.graph).or_default();
        entry.transitions.push(change);
    }
    for key in &pending_fts.order {
        match *key {
            FtsQueueKey::Subject { graph, subject } => {
                let work = &mut owed.entry(graph).or_default().search;
                work.subjects.insert(subject);
            }
            FtsQueueKey::Reindex(graph) => owed.entry(graph).or_default().search.reindex = true,
            FtsQueueKey::Delete(graph) => owed.entry(graph).or_default().search.deleted = true,
        }
    }
    owed
}

/// Queue rows with this number or a higher one.
fn rows_from(number: u64) -> std::ops::Range<Vec<u8>> {
    let mut start = vec![QV_DEBT_TAG];
    start.extend(number.to_be_bytes());
    start..vec![QV_DEBT_TAG + 1]
}

/// The covered commit and the highest row number that was given out by then.
fn decode_position(row: &[u8]) -> (u64, u64) {
    let number = |bytes: Option<&[u8; 8]>| bytes.map_or(0, |bytes| u64::from_be_bytes(*bytes));
    (number(row.first_chunk()), number(row.last_chunk()))
}

fn queue_key(number: u64, graph: TermId) -> [u8; 25] {
    let mut key = [QV_DEBT_TAG; 25];
    key[1..9].copy_from_slice(&number.to_be_bytes());
    key[9..].copy_from_slice(&graph.to_be_bytes());
    key
}

fn row_number(key: &[u8]) -> Option<u64> {
    let number = key.get(1..)?.first_chunk::<8>()?;
    Some(u64::from_be_bytes(*number))
}

fn queue_graph(key: &[u8]) -> Option<TermId> {
    let key: &[u8; 25] = key.try_into().ok()?;
    key.last_chunk().copied().map(TermId::from_be_bytes)
}

