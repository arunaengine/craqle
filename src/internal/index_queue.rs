//! Queues what each commit owes the query index and search, and settles many commits as one.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::collections::{BTreeMap, BTreeSet, HashMap};
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use commonstorage::{ByteView, Database};

use super::dictionary::{KnownTerm, WaitingTexts};
use super::{
    EncodedQuad, FtsQueueKey, GraphStore, IndexHeaderRead, IndexSlot, NetQuadTransition,
    PendingFts, QV_DEBT_TAG, QV_POSITION_KEY, QuadMutation, Result, RowBatch, Rows, Snapshot,
    StoreError, StoreReadSnapshot, StoredIndexState, TermId, WriteBatch, coalesced_transitions,
    hash_text, is_damage, search_failure_key,
};

/// Quad changes that one index commit takes at most, so that other commits need not wait long.
const PASS_CHANGES: usize = 16_384;
/// The worker gathers commits for this time after a pass, since many are cheaper together. Who
/// needs the index earlier makes the next pass at once.
const GATHER_TIME: Duration = Duration::from_millis(200);
/// So many waiting rows are a pass of their own already.
const GATHER_ROWS: usize = 4_096;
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

/// Since 2 a row brings the texts of new terms along.
const ROW_VERSION: u8 = 2;
const TEXTLESS_VERSION: u8 = 1;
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
    /// Texts of new terms that rows of the queue bring along.
    pub(super) texts: Arc<WaitingTexts>,
    /// Index commits that still succeed before one fails without a change.
    #[cfg(test)]
    failure_after: AtomicUsize,
    /// Quad changes per index commit.
    #[cfg(test)]
    pass_changes: AtomicUsize,
    /// Keeps the worker from settling anything. The worker holds it during a pass.
    #[cfg(test)]
    paused: Mutex<bool>,
}

/// Queue rows that are not settled yet. Scans start at the lowest one, because a database may
/// pass over every settled row for a long time.
#[derive(Default)]
struct OpenRows {
    /// Highest number given out. The rows of one graph rise in the order of its commits, because
    /// a change takes its number while it has the turn of the graph.
    last: u64,
    graphs: BTreeMap<u64, TermId>,
    /// Open row numbers of each graph.
    by_graph: HashMap<TermId, BTreeSet<u64>>,
}

impl OpenRows {
    fn insert(&mut self, number: u64, graph: TermId) {
        if self.graphs.insert(number, graph).is_none() {
            self.by_graph.entry(graph).or_default().insert(number);
        }
    }

    fn remove(&mut self, number: u64) {
        let Some(graph) = self.graphs.remove(&number) else {
            return;
        };
        if let Some(numbers) = self.by_graph.get_mut(&graph) {
            numbers.remove(&number);
            if numbers.is_empty() {
                self.by_graph.remove(&graph);
            }
        }
    }
}

/// What the queue held for one graph right before a snapshot was opened.
#[derive(Clone, Copy)]
pub(super) struct GraphQueue {
    graph: TermId,
    /// No row of `graph` below this number waits in a snapshot opened afterwards.
    first: u64,
}

/// The queue rows of one commit and how much they hold.
#[derive(Default)]
pub(super) struct QueuedRows {
    rows: Vec<QueuedRow>,
    changes: usize,
}

#[derive(Clone, Copy)]
pub(super) struct QueuedRow {
    number: u64,
    graph: TermId,
}

impl QueuedRow {
    pub(super) fn key(self) -> [u8; 25] {
        queue_key(self.number, self.graph)
    }
}

impl QueuedRows {
    pub(super) fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    pub(super) fn rows(&self) -> impl Iterator<Item = QueuedRow> {
        self.rows.iter().copied()
    }

    pub(super) fn push(&mut self, row: QueuedRow) {
        self.rows.push(row);
    }

    pub(super) fn join(&mut self, later: Self) {
        self.rows.extend(later.rows);
        self.changes += later.changes;
    }
}

/// Index rows that cover exactly the commits `source` shows.
#[derive(Clone)]
struct CoveredState {
    source: Snapshot,
    index: Snapshot,
}

impl Follower {
    /// `queue` is the keyspace that holds the queue.
    pub(super) fn new(database: &Database, queue: commonstorage::Keyspace) -> Self {
        Self {
            rows: Mutex::default(),
            covered: Mutex::default(),
            behind: Mutex::default(),
            attached: AtomicBool::new(false),
            woken: Mutex::default(),
            changed: Condvar::new(),
            texts: Arc::new(WaitingTexts::new(database.clone(), queue)),
            #[cfg(test)]
            failure_after: AtomicUsize::new(usize::MAX),
            #[cfg(test)]
            pass_changes: AtomicUsize::new(PASS_CHANGES),
            #[cfg(test)]
            paused: Mutex::default(),
        }
    }

    fn rows(&self) -> MutexGuard<'_, OpenRows> {
        self.rows.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn open_row(&self, graph: TermId) -> QueuedRow {
        let mut rows = self.rows();
        rows.last += 1;
        let number = rows.last;
        rows.insert(number, graph);
        QueuedRow { number, graph }
    }

    /// Rows that are given out and not settled. Test-only.
    #[cfg(test)]
    pub(super) fn open_count(&self) -> usize {
        self.rows().graphs.len()
    }

    /// Forgets rows that are settled, or that no commit wrote.
    pub(super) fn close_rows(&self, settled: &QueuedRows) {
        self.texts.close(settled.rows().map(QueuedRow::key));
        let mut rows = self.rows();
        for row in &settled.rows {
            rows.remove(row.number);
        }
    }

    /// No row below this number waits in a snapshot that is opened afterwards.
    pub(super) fn lowest_row(&self) -> u64 {
        let rows = self.rows();
        rows.graphs.keys().next().copied().unwrap_or(rows.last + 1)
    }

    fn graph_queue(&self, graph: TermId) -> GraphQueue {
        let rows = self.rows();
        let first = rows
            .by_graph
            .get(&graph)
            .and_then(|numbers| numbers.first().copied())
            .unwrap_or(rows.last + 1);
        GraphQueue { graph, first }
    }

    /// Takes note of a commit that the index lacks and has the worker settle it.
    pub(super) fn note_commit(&self) {
        self.fall_behind();
        self.wake();
    }

    pub(super) fn wake(&self) {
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

    /// Waits until enough commits came together or they waited long enough.
    fn gather(&self, stopping: &AtomicBool) {
        let woken = self.woken.lock().unwrap_or_else(PoisonError::into_inner);
        let few = |_: &mut bool| {
            !stopping.load(Ordering::Acquire) && self.rows().graphs.len() < GATHER_ROWS
        };
        let waited = self.changed.wait_timeout_while(woken, GATHER_TIME, few);
        drop(waited);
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

    fn fall_behind(&self) {
        let mut behind = self.behind.lock().unwrap_or_else(PoisonError::into_inner);
        behind.get_or_insert_with(Instant::now);
    }

    /// Whether the oldest commit that the index lacks has waited for too long.
    fn lags(&self) -> bool {
        let behind = self.behind.lock().unwrap_or_else(PoisonError::into_inner);
        behind.is_some_and(|since| since.elapsed() >= LAG_LIMIT)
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

impl GraphStore {
    /// Stages one queue row per changed graph. The first one brings the new terms along, which
    /// are rows of their own in a batch that changes no graph.
    pub(super) fn stage_index_queue(&self, batch: &mut WriteBatch) -> QueuedRows {
        let mut owed = owed_changes(&batch.publish.quad_mutations, &batch.pending_fts);
        let texts = batch.pending_terms.iter();
        let texts = texts.map(|(id, text)| (*id, Arc::from(text.as_str())));
        match owed.values_mut().next() {
            Some(first) => first.texts = texts.collect(),
            None => {
                let rows = texts.map(|(id, text)| (id.to_be_bytes(), ByteView::from(&*text)));
                for (key, text) in rows.collect::<Vec<_>>() {
                    batch.insert(&self.terms, key, text);
                }
            }
        }
        let mut queued = QueuedRows::default();
        for (graph, owed) in owed {
            let row = self.follower.open_row(graph);
            queued.rows.push(row);
            queued.changes += 1 + owed.transitions.len();
            batch.insert(&self.qv2_meta, row.key(), owed.encode());
            self.follower.texts.add(row.key(), owed.texts);
        }
        queued
    }

    /// Settles the rows of a commit that is published. The worker does it unless there is none,
    /// the changes are many or it cannot keep up.
    pub(super) fn follow_commit(&self, queued: &QueuedRows) {
        if queued.is_empty() {
            return;
        }
        if self.follower.is_attached() && queued.changes < LARGE_CHANGE && !self.follower.lags() {
            return;
        }
        if let Err(error) = self.catch_up_index() {
            tracing::warn!(%error, "query index stays behind until the next pass");
        }
    }

    /// Holds a new change back while the index lacks commits for too long already.
    pub(crate) fn await_index(&self) {
        if self.follower.lags()
            && let Err(error) = self.catch_up_index()
        {
            tracing::warn!(%error, "query index stays behind until the next pass");
        }
    }

    /// The highest token of the search queue. Work of commits that wait for the index has none.
    pub(crate) fn queued_token(&self) -> u64 {
        self.locked_dirty_token()
    }

    /// The last commit up to which the index is complete, as its rows state it.
    pub(crate) fn index_position(&self) -> Result<u64> {
        let newest = self.read_snapshot();
        if !self.queue_waits(&newest)? {
            return Ok(newest.sequence());
        }
        let row = newest.snapshot.get(&self.qv2_meta, QV_POSITION_KEY)?;
        // Rows copied from another database may name a commit that this one has not reached.
        let position = row.map(|row| decode_position(&row).0);
        let position = position.filter(|position| *position <= newest.sequence());
        Ok(position.unwrap_or(0))
    }

    /// Brings the query index and the search queue up to every commit that has ended, and returns
    /// the database sequence they cover. After an error the owed work stays queued.
    pub(crate) fn catch_up_index(&self) -> Result<u64> {
        self.resolve_doubts()?;
        let target = self.db.sequence()?;
        let deadline = Instant::now() + self.qv_commit_wait;
        loop {
            if let Some(covered) = self.index_covers(target)? {
                return Ok(covered);
            }
            match self.qv_gate.acquire_timeout(WAIT_SLICE) {
                Some(_owner) => {
                    if self.index_covers(target)?.is_none() {
                        self.settle_index_queue()?;
                    }
                }
                None if Instant::now() >= deadline => return Err(StoreError::QueryIndexBusy),
                None => {}
            }
        }
    }

    /// The covered sequence, if it is not below `target`.
    fn index_covers(&self, target: u64) -> Result<Option<u64>> {
        let newest = self.read_snapshot();
        if !self.queue_waits(&newest)? {
            self.follower.catch_up(None);
            return Ok(Some(newest.sequence()));
        }
        let covered = self.follower.covered().map(|state| state.source.sequence());
        Ok(covered.filter(|covered| *covered >= target))
    }

    /// Source and index rows of the same commits, with every commit that ended before the call.
    /// If the index does not catch up in time, admission refuses the index of the newest state.
    pub(crate) fn query_snapshot<E: From<StoreError>>(
        &self,
        check: impl Fn() -> std::result::Result<(), E>,
    ) -> std::result::Result<StoreReadSnapshot, E> {
        if self.is_view() {
            // A change decides on what its transaction reads, and leaves the index to others.
            return Ok(self.read_snapshot());
        }
        let target = self.db.sequence().map_err(StoreError::from)?;
        let deadline = Instant::now() + QUERY_WAIT.min(self.qv_commit_wait);
        loop {
            let newest = self.committed_snapshot();
            if !self.queue_waits(&newest)? {
                return Ok(newest);
            }
            let covered = self.follower.covered();
            let covered = covered.filter(|state| state.source.sequence() >= target);
            if let Some(CoveredState { source, index }) = covered {
                return Ok(StoreReadSnapshot::covered(source, index));
            }
            check()?;
            let settled = match self.qv_gate.acquire_timeout(WAIT_SLICE) {
                Some(_owner) => self.settle_index_queue().map(drop),
                None if Instant::now() >= deadline => Err(StoreError::QueryIndexBusy),
                None => Ok(()),
            };
            if let Err(error) = settled {
                tracing::warn!(%error, "query reads the source because the index is behind");
                return Ok(self.committed_snapshot());
            }
        }
    }

    /// Whether a query with this view cannot use the index because commits wait for it.
    pub(super) fn index_behind(&self, view: &StoreReadSnapshot) -> Result<bool> {
        Ok(view.index.is_none() && self.queue_waits(view)?)
    }

    /// Whether commits of this snapshot wait for the index.
    pub(super) fn queue_waits(&self, view: &StoreReadSnapshot) -> Result<bool> {
        let rows = view
            .snapshot
            .range(&self.qv2_meta, rows_from(view.lowest_row));
        Ok(rows.has_row()?)
    }

    /// The newest state, which knows whether commits of one graph wait for the index.
    pub(crate) fn graph_view(&self, graph: TermId) -> StoreReadSnapshot {
        // A change that staged nothing for the graph yet uses it too. It has read the clock of
        // the graph, so a commit in between is a conflict.
        if self.lent.as_ref().is_some_and(|lent| !lent.is_clean(graph)) {
            return self.read_snapshot();
        }
        let queue = self.follower.graph_queue(graph);
        StoreReadSnapshot {
            queue: Some(queue),
            ..self.committed_snapshot()
        }
    }

    /// Whether commits of the graph of this view, or of any graph, wait for the index.
    pub(crate) fn view_waits(&self, view: &StoreReadSnapshot) -> Result<bool> {
        let Some(queue) = view.queue else {
            return self.queue_waits(view);
        };
        for row in view.snapshot.range(&self.qv2_meta, rows_from(queue.first)) {
            if queue_graph(&row.key()?) == Some(queue.graph) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// How many queue rows wait for the index. Test-only.
    #[cfg(test)]
    pub(crate) fn waiting_rows(&self) -> usize {
        self.qv2_meta.prefix([QV_DEBT_TAG]).count()
    }

    /// Settles every queue row of one snapshot and returns that snapshot, which the index covers
    /// then. The caller owns index maintenance.
    pub(super) fn settle_index_queue(&self) -> Result<Snapshot> {
        let settled = self.settle_queue_rows();
        let Some(error) = settled.as_ref().err().filter(|error| is_damage(error)) else {
            return settled;
        };
        let header = match self.snapshot_index_header(&self.snapshot())? {
            IndexHeaderRead::Valid(header) if header.state == StoredIndexState::Ready => header,
            _ => return settled,
        };
        // A failed index takes no changes until it is built again, so the queue still ends.
        tracing::warn!(%error, "gives up the damaged query index until it is built again");
        let mut batch = self.buffered_batch();
        self.stage_index_failure(&mut batch, Some(&header), "index-damaged");
        batch.commit()?;
        self.settle_queue_rows()
    }

    fn settle_queue_rows(&self) -> Result<Snapshot> {
        let started = Instant::now();
        let view = self.read_snapshot();
        let source = view.snapshot.clone();
        let mut rows = source.range(&self.qv2_meta, rows_from(view.lowest_row));
        let mut pass = self.read_part(&mut rows)?;
        let mut settled = false;
        while !pass.is_last {
            // The next part is prepared while this one is committed, or after it without a thread.
            let mut prepare = || self.read_part(&mut rows);
            let (ids, next) = std::thread::scope(|scope| {
                let thread = std::thread::Builder::new().name("craqle-index-next".to_owned());
                let next = thread.spawn_scoped(scope, &mut prepare).ok();
                let ids = self.commit_index_pass(pass);
                let next = next.map(|next| next.join());
                (ids, next)
            });
            let next = match next {
                Some(next) => next.unwrap_or_else(|panic| std::panic::resume_unwind(panic)),
                None => prepare(),
            };
            let ids = ids?;
            settled = true;
            pass = next?;
            pass.known.extend(ids);
        }
        if settled || !pass.keys.is_empty() {
            // Only the last commit completes the index up to this state.
            pass.position = Some(source.sequence());
            self.commit_index_pass(pass)?;
        }
        let newest = self.read_snapshot();
        let covered = self.queue_waits(&newest)?.then(|| CoveredState {
            source: source.clone(),
            index: newest.snapshot,
        });
        self.follower.catch_up(covered.is_some().then_some(started));
        self.follower.cover(covered);
        self.fit_graphs(&source);
        Ok(source)
    }

    /// Reads the next rows of the queue and what the dictionary has of their terms.
    fn read_part(&self, rows: &mut Rows) -> Result<IndexPass> {
        let mut pass = IndexPass::read(rows, self.follower.pass_changes())?;
        let snapshot = self.snapshot();
        if let IndexHeaderRead::Valid(header) = self.snapshot_index_header(&snapshot)?
            && header.state == StoredIndexState::Ready
            && let Some(slot) = IndexSlot::decode(header.active_slot)
        {
            let ids = self.query_spaces(slot).term_to_query;
            pass.known = Self::known_terms((&snapshot, ids), &pass.transitions)?;
        }
        Ok(pass)
    }

    /// Writes the index changes and removes their queue rows in the same commit. Returns the ids
    /// that it gave out.
    fn commit_index_pass(&self, pass: IndexPass) -> Result<Vec<(TermId, KnownTerm)>> {
        let mut batch = self.buffered_batch();
        let mut ids = Vec::new();
        if pass.unreadable {
            let previous = match self.snapshot_index_header(&self.snapshot())? {
                IndexHeaderRead::Valid(header) => Some(header),
                IndexHeaderRead::Absent | IndexHeaderRead::Malformed => None,
            };
            self.stage_index_failure(&mut batch, previous.as_ref(), "projection-debt-unrepaired");
        } else {
            ids = self.stage_index_update(&mut batch, (&pass.transitions, pass.known))?;
        }
        for (id, text) in &pass.texts {
            let text = (*id, text.as_bytes().into());
            batch.index.note_term(&self.terms, text)?;
        }
        let settled = pass.keys.iter().filter_map(|key| {
            let number = row_number(key)?;
            let graph = queue_graph(key).unwrap_or(TermId(0));
            Some(QueuedRow { number, graph })
        });
        let settled = QueuedRows {
            rows: settled.collect(),
            changes: pass.changes,
        };
        for key in pass.keys {
            batch.remove(&self.qv2_meta, key);
        }
        if let Some(position) = pass.position {
            let last = self.follower.rows().last;
            batch.insert(
                &self.qv2_meta,
                QV_POSITION_KEY,
                [position, last].map(u64::to_be_bytes).concat(),
            );
        }
        // Tokens rise in the order of commits only while the lock spans this one.
        let queue = (!pass.search.is_empty()).then(|| self.fts_queue_guard());
        let token = self.stage_search_work(&mut batch, &pass.search)?;
        #[cfg(test)]
        if self.follower.takes_failure() {
            return Err(StoreError::Database(
                std::io::Error::other("injected index commit failure").into(),
            ));
        }
        batch.commit()?;
        self.follower.close_rows(&settled);
        if let Some(token) = token {
            self.dirty_committed.fetch_max(token, Ordering::SeqCst);
        }
        drop(queue);
        // Caches change with the commit itself; this repairs them if it never told so.
        self.indexes_write().change_graphs(&pass.graphs);
        Ok(ids)
    }

    /// Queues the search work of a pass under fresh tokens and returns the highest of them.
    fn stage_search_work(
        &self,
        batch: &mut RowBatch,
        search: &BTreeMap<TermId, SearchWork>,
    ) -> Result<Option<u64>> {
        let mut highest = None;
        let failed = self.has_search_failures()?;
        for (graph, work) in search {
            if failed && !work.subjects.is_empty() {
                // A graph that a too large text kept out gets another try with each change.
                let reindex = FtsQueueKey::Reindex(*graph).cursor(0);
                batch.remove(&self.search_meta, search_failure_key(reindex));
            }
            if work.deleted {
                self.stage_delete_queue(batch, *graph)?;
            }
            let deleted = work.deleted.then_some(FtsQueueKey::Delete(*graph));
            let reindex = work.reindex.then_some(FtsQueueKey::Reindex(*graph));
            let subjects = work.subjects.iter().map(|subject| FtsQueueKey::Subject {
                graph: *graph,
                subject: *subject,
            });
            // A reindex reads the whole graph, so its token comes last and covers the subjects.
            for key in deleted.into_iter().chain(subjects).chain(reindex) {
                // The deletion takes the older entries of the graph along.
                let token = match work.deleted && !matches!(key, FtsQueueKey::Delete(_)) {
                    true => self.stage_fts_tokens(batch, (key, None))?,
                    false => self.stage_fts_join(batch, key)?,
                };
                highest = highest.max(Some(token));
            }
        }
        if let Some(highest) = highest {
            batch.insert(
                &self.search_meta,
                super::SEARCH_HEAD_KEY,
                highest.to_be_bytes(),
            );
        }
        Ok(highest)
    }

    /// Takes over the queue rows that an earlier process left.
    pub(super) fn restore_index_queue(&self) -> Result<()> {
        if let Some(row) = self.qv2_meta.get(QV_POSITION_KEY)? {
            // Settled rows below this number may still slow down a scan.
            self.follower.rows().last = decode_position(&row).1;
        }
        // The opening settles these rows, and with them their texts, before anybody can read.
        for row in self.qv2_meta.prefix([QV_DEBT_TAG]) {
            let key = row.key()?;
            // An earlier version named no graph, and its rows settle for all graphs at once.
            let graph = queue_graph(&key).unwrap_or(TermId(0));
            if let Some(number) = row_number(&key) {
                let mut rows = self.follower.rows();
                rows.last = rows.last.max(number);
                rows.insert(number, graph);
            }
        }
        Ok(())
    }

    /// Make one index commit fail after `commits` more succeeded. Test-only.
    #[cfg(test)]
    pub(crate) fn arm_index_failure(&self, commits: usize) {
        self.follower.failure_after.store(commits, Ordering::SeqCst);
    }

    /// Set how many quad changes one index commit takes at most. Test-only.
    #[cfg(test)]
    pub(crate) fn set_pass_changes(&self, changes: usize) {
        self.follower.pass_changes.store(changes, Ordering::SeqCst);
    }

    /// Keep the worker idle while `paused`, so that queue rows pile up. It ends a pass that runs
    /// already first. Test-only.
    #[cfg(test)]
    pub(crate) fn pause_index_worker(&self, paused: bool) {
        *lock_pause(&self.follower.paused) = paused;
    }
}

/// A thread that settles the queue soon after each commit.
pub(crate) struct IndexWorker {
    store: Arc<GraphStore>,
    stopping: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl IndexWorker {
    pub(crate) fn start(store: Arc<GraphStore>) -> Self {
        let stopping = Arc::new(AtomicBool::new(false));
        let worker = Attached::new(store.clone(), stopping.clone());
        let handle = std::thread::Builder::new()
            .name("craqle-index".to_owned())
            .spawn(move || worker.run())
            .map_err(|error| tracing::warn!(%error, "commits settle the query index themselves"))
            .ok();
        Self {
            store,
            stopping,
            handle,
        }
    }

    /// Ends the thread after its current pass. Later commits settle the queue themselves.
    pub(crate) fn stop(&mut self) {
        self.stopping.store(true, Ordering::Release);
        self.store.follower.wake();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for IndexWorker {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Tells commits that a worker runs, until it ends for whatever reason.
struct Attached {
    store: Arc<GraphStore>,
    stopping: Arc<AtomicBool>,
}

impl Attached {
    fn new(store: Arc<GraphStore>, stopping: Arc<AtomicBool>) -> Self {
        store.follower.attached.store(true, Ordering::Release);
        Self { store, stopping }
    }

    fn run(self) {
        while !self.stopping.load(Ordering::Acquire) {
            #[cfg(test)]
            let paused = lock_pause(&self.store.follower.paused);
            #[cfg(test)]
            if *paused {
                drop(paused);
                self.store.follower.wait_woken();
                continue;
            }
            let settled = self.settle();
            #[cfg(test)]
            drop(paused);
            match settled {
                Ok(true) => self.store.follower.gather(&self.stopping),
                Ok(false) => self.store.follower.wait_woken(),
                Err(error) => {
                    tracing::warn!(%error, "query index stays behind until the next pass");
                    self.store.follower.wait_woken();
                }
            }
        }
    }

    /// Settles what waits now and tells whether anything did.
    fn settle(&self) -> Result<bool> {
        self.store.resolve_doubts()?;
        let waits = self.store.queue_waits(&self.store.read_snapshot())?;
        if !waits && !self.store.has_unfit() {
            // The commit that woke this thread may have been settled before it noted its age.
            self.store.follower.catch_up(None);
            return Ok(false);
        }
        if let Some(_owner) = self.store.qv_gate.acquire_timeout(IDLE_POLL) {
            self.store.settle_index_queue()?;
        }
        Ok(true)
    }
}

impl Drop for Attached {
    fn drop(&mut self) {
        self.store.follower.attached.store(false, Ordering::Release);
    }
}

/// What one commit owes for one graph.
#[derive(Default)]
struct OwedChange {
    transitions: Vec<NetQuadTransition>,
    search: SearchWork,
    /// New terms of the commit, whose rows the index writes.
    texts: Vec<(TermId, Arc<str>)>,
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
        bytes.extend((subjects as u32).to_be_bytes());
        for subject in &self.search.subjects {
            bytes.extend(subject.to_be_bytes());
        }
        for (_, text) in &self.texts {
            bytes.extend((text.len() as u32).to_be_bytes());
            bytes.extend(text.as_bytes());
        }
        bytes
    }

    /// `None` for a row this version did not write, such as the debt of an earlier one.
    fn decode(graph: TermId, bytes: &[u8]) -> Option<Self> {
        let (header, rest) = bytes.split_first_chunk::<ROW_HEADER>()?;
        let [version, flags, count @ ..] = *header;
        if ![ROW_VERSION, TEXTLESS_VERSION].contains(&version) {
            return None;
        }
        let changes = (u32::from_be_bytes(count) as usize).checked_mul(CHANGE_BYTES)?;
        let (changes, subjects) = rest.split_at_checked(changes)?;
        let (changes, []) = changes.as_chunks::<CHANGE_BYTES>() else {
            return None;
        };
        let (subjects, mut rest) = match version {
            TEXTLESS_VERSION => (subjects, &[][..]),
            _ => {
                let (count, rest) = subjects.split_first_chunk()?;
                let size = u32::from_be_bytes(*count) as usize;
                rest.split_at_checked(size.checked_mul(TERM_BYTES)?)?
            }
        };
        let (subjects, []) = subjects.as_chunks::<TERM_BYTES>() else {
            return None;
        };
        let mut texts = Vec::new();
        while !rest.is_empty() {
            let (size, bytes) = rest.split_first_chunk()?;
            let (text, later) = bytes.split_at_checked(u32::from_be_bytes(*size) as usize)?;
            let text = std::str::from_utf8(text).ok()?;
            texts.push((hash_text(text), Arc::from(text)));
            rest = later;
        }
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
            texts,
        })
    }
}

/// Queue rows that one commit settles together.
#[derive(Default)]
struct IndexPass {
    keys: Vec<ByteView>,
    graphs: std::collections::BTreeSet<TermId>,
    /// What the rows come to for each quad, once all of them are read.
    transitions: Vec<NetQuadTransition>,
    search: BTreeMap<TermId, SearchWork>,
    texts: BTreeMap<TermId, Arc<str>>,
    /// What the dictionary has of the terms, apart from ids of the part before this one.
    known: HashMap<TermId, KnownTerm>,
    changes: usize,
    unreadable: bool,
    /// Whether no row of the queue comes after these.
    is_last: bool,
    /// The commit up to which the index is complete after this pass.
    position: Option<u64>,
}

impl IndexPass {
    /// Reads rows of the queue until they hold `most` changes or none is left.
    fn read(rows: &mut Rows, most: usize) -> Result<Self> {
        let mut pass = Self::default();
        while pass.keys.is_empty() || pass.changes < most {
            let Some(row) = rows.next() else {
                pass.is_last = true;
                break;
            };
            let (key, value) = row.into_inner()?;
            pass.add(key, &value);
        }
        pass.transitions = net_changes(std::mem::take(&mut pass.transitions));
        Ok(pass)
    }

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
        self.texts.extend(owed.texts);
        self.transitions.extend(owed.transitions);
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

/// What successive changes come to for each quad, in the order of the quads.
fn net_changes(mut changes: Vec<NetQuadTransition>) -> Vec<NetQuadTransition> {
    // The sort keeps the changes of one quad in their order.
    changes.sort_by_key(|change| {
        let quad = change.quad;
        [quad.graph, quad.subject, quad.predicate, quad.object]
    });
    changes.dedup_by(|later, first| {
        let is_same = later.quad == first.quad;
        if is_same {
            first.is_live = later.is_live;
        }
        is_same
    });
    changes.retain(|change| change.was_live != change.is_live);
    changes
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

#[cfg(test)]
fn lock_pause(paused: &Mutex<bool>) -> MutexGuard<'_, bool> {
    paused.lock().unwrap_or_else(PoisonError::into_inner)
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

#[cfg(test)]
mod tests {
    use commonstorage::Durability;

    use super::*;
    use crate::commit_tests::Choices;
    use crate::core::{ActorId, Dot, EncodedTerm, GraphId, VectorClock};
    use crate::memory::MemoryBudget;
    use crate::shared_tests::each_database;
    use crate::staged_tests::Ended;
    use crate::store::{QuadAdd, QuadRemove, StoreOptions, hash_term};

    fn named(value: &str) -> EncodedTerm {
        EncodedTerm(format!("<{value}>"))
    }

    fn quad(store: &GraphStore, graph: &GraphId, name: &str) -> EncodedQuad {
        let term = |value: &str| store.resolve_term(&named(value)).unwrap();
        EncodedQuad {
            graph: term(graph.as_str()),
            subject: term(&format!("urn:test:subject:{name}")),
            predicate: term("urn:test:predicate"),
            object: term(&format!("urn:test:object:{name}")),
        }
    }

    /// Commits a change and leaves its queue row to whoever comes next.
    fn commit_queued(store: &GraphStore, change: impl FnOnce(&mut WriteBatch)) {
        let mut batch = store.new_batch();
        change(&mut batch);
        store.commit_silently(batch);
    }

    /// Few quads that come and go, each time in a commit whose queue row waits.
    struct Toggles {
        actor: ActorId,
        witnessed: VectorClock,
        counter: u64,
        live: std::collections::HashSet<(GraphId, u64)>,
    }

    impl Toggles {
        fn new() -> Self {
            Self {
                actor: ActorId::from_bytes([4; 32]),
                witnessed: VectorClock::new(),
                counter: 0,
                live: Default::default(),
            }
        }

        fn toggle(&mut self, store: &GraphStore, (graph, name): (&GraphId, u64)) {
            let row = quad(store, graph, &name.to_string());
            let place = (graph.clone(), name);
            self.counter += 1;
            let (actor, counter) = (self.actor, self.counter);
            commit_queued(store, |batch| match self.live.remove(&place) {
                true => {
                    let removal = QuadRemove {
                        quad: row,
                        witnessed: &self.witnessed,
                    };
                    store.remove_quad(batch, removal).unwrap();
                }
                false => {
                    self.live.insert(place);
                    let dot = Dot { actor, counter };
                    let add = QuadAdd { quad: row, dot };
                    store.insert_quad(batch, add).unwrap();
                }
            });
            self.witnessed.advance(actor, counter);
        }
    }

    fn assert_covered(store: &GraphStore, rows: u64) {
        store.catch_up_index().unwrap();
        assert!(!store.queue_waits(&store.read_snapshot()).unwrap());
        assert!(store.follower.rows().graphs.is_empty());
        let report = store.verify_query_indexes(true).unwrap();
        assert!(report.valid, "{report:?}");
        assert_eq!(
            (report.source_live_quads, report.indexed_quads),
            (rows, rows)
        );
    }

    #[test]
    fn rows_round_trip() {
        let graph = hash_term(&named("urn:test:graph"));
        let term = |value: &str| hash_term(&named(value));
        let change = |is_live: bool| NetQuadTransition {
            quad: EncodedQuad {
                graph,
                subject: term("urn:s"),
                predicate: term("urn:p"),
                object: term("urn:o"),
            },
            was_live: !is_live,
            is_live,
        };
        let owed = OwedChange {
            transitions: vec![change(true), change(false)],
            search: SearchWork {
                deleted: true,
                reindex: false,
                subjects: [term("urn:s"), term("urn:other")].into(),
            },
            texts: ["urn:s", "urn:ö"]
                .map(|text| (term(text), named(text).0.into()))
                .into(),
        };
        let bytes = owed.encode();
        let read = OwedChange::decode(graph, &bytes).unwrap();
        let states = |owed: &OwedChange| -> Vec<_> {
            let changes = owed.transitions.iter();
            changes
                .map(|change| (change.quad, change.is_live))
                .collect()
        };
        assert_eq!(states(&read), states(&owed));
        assert_eq!(read.search.subjects, owed.search.subjects);
        assert!(read.search.deleted && !read.search.reindex);
        assert_eq!(read.texts, owed.texts);
        assert_eq!(queue_graph(&queue_key(7, graph)), Some(graph));
        assert_eq!(row_number(&queue_key(7, graph)), Some(7));
        for broken in [
            &[][..],
            &bytes[..bytes.len() - 1],
            &[&[9], &bytes[1..]].concat(),
        ] {
            assert!(OwedChange::decode(graph, broken).is_none());
        }
    }

    /// Rows of several commits of one graph settle in commit order after a restart, even when a
    /// later one takes back what an earlier one added.
    #[test]
    fn restart_settles_queue() {
        let directory = tempfile::tempdir().unwrap();
        let graph = GraphId::new("urn:test:queue:restart");
        let actor = ActorId::from_bytes([5; 32]);
        {
            let store = GraphStore::open(directory.path()).unwrap();
            store.create_graph(&graph).unwrap();
            let rows = ["kept", "gone", "back"].map(|name| quad(&store, &graph, name));
            for (index, row) in rows.into_iter().enumerate() {
                let dot = Dot {
                    actor,
                    counter: index as u64 + 1,
                };
                commit_queued(&store, |batch| {
                    store
                        .insert_quad(batch, QuadAdd { quad: row, dot })
                        .unwrap();
                });
            }
            let mut witnessed = VectorClock::new();
            witnessed.advance(actor, 3);
            for row in &rows[1..] {
                commit_queued(&store, |batch| {
                    let removal = QuadRemove {
                        quad: *row,
                        witnessed: &witnessed,
                    };
                    store.remove_quad(batch, removal).unwrap();
                });
            }
            commit_queued(&store, |batch| {
                let dot = Dot { actor, counter: 4 };
                let add = QuadAdd { quad: rows[2], dot };
                store.insert_quad(batch, add).unwrap();
            });
            assert_eq!(store.waiting_rows(), 6);
            store.persist().unwrap();
        }
        let store = GraphStore::open(directory.path()).unwrap();
        assert_covered(&store, 2);
        store.persist().unwrap();
        drop(store);
        // Numbers go on after those of the earlier processes, whose rows are gone by now.
        let store = GraphStore::open(directory.path()).unwrap();
        assert!(store.follower.lowest_row() > 6);
        let row = quad(&store, &graph, "later");
        commit_queued(&store, |batch| {
            let dot = Dot { actor, counter: 5 };
            store
                .insert_quad(batch, QuadAdd { quad: row, dot })
                .unwrap();
        });
        assert_covered(&store, 3);
    }

    /// A pass that fails changes nothing, and the next one applies each change once.
    #[test]
    fn failed_pass_repeats() {
        let directory = tempfile::tempdir().unwrap();
        let store = GraphStore::open(directory.path()).unwrap();
        let graph = GraphId::new("urn:test:queue:failure");
        store.create_graph(&graph).unwrap();
        let actor = ActorId::from_bytes([6; 32]);
        for counter in 1..=3 {
            let row = quad(&store, &graph, &format!("row-{counter}"));
            commit_queued(&store, |batch| {
                let dot = Dot { actor, counter };
                store
                    .insert_quad(batch, QuadAdd { quad: row, dot })
                    .unwrap();
            });
        }
        // One commit per row, so that the pass ends in its middle.
        store.follower.pass_changes.store(1, Ordering::SeqCst);
        store.arm_index_failure(1);
        assert!(store.catch_up_index().is_err());
        assert_eq!(store.waiting_rows(), 2);
        assert!(store.index_position().unwrap() < store.db.sequence().unwrap());
        assert_covered(&store, 3);
        assert_eq!(
            store.index_position().unwrap(),
            store.db.sequence().unwrap()
        );
    }

    /// The index is not ready while a commit waits that leaves the number of quads as it was.
    #[test]
    fn pending_replacement_builds() {
        let directory = tempfile::tempdir().unwrap();
        let store = GraphStore::open(directory.path()).unwrap();
        let graph = GraphId::new("urn:test:queue:replacement");
        store.create_graph(&graph).unwrap();
        let mut toggles = Toggles::new();
        toggles.toggle(&store, (&graph, 1));
        assert_covered(&store, 1);
        toggles.toggle(&store, (&graph, 1));
        toggles.toggle(&store, (&graph, 2));
        // An error that is no damage leaves the index as it is.
        store.arm_index_failure(0);
        let state = store.query_index_status().unwrap().state;
        assert_eq!(state, crate::QueryIndexState::Building);
        assert_covered(&store, 1);
    }

    /// The index equals the graphs however much a pass takes at once, at whichever commit it stops,
    /// and whether the same process goes on or the next one.
    #[test]
    fn stopped_passes_continue() {
        each_database(|folder, kind| {
            let open = || {
                let options = StoreOptions {
                    kind,
                    persist_mode: Durability::Buffer,
                    memory: MemoryBudget::default(),
                };
                GraphStore::open_with_budget(folder, options).unwrap()
            };
            let graphs = [1, 2, 3].map(|index| GraphId::new(&format!("urn:test:stops:{index}")));
            let mut store = open();
            for graph in &graphs {
                store.create_graph(graph).unwrap();
            }
            let (mut choices, mut toggles) = (Choices(17), Toggles::new());
            // The twelve changes below take so many commits.
            for (changes, needed) in [(1, 13), (5, 5), (PASS_CHANGES, 1)] {
                for commits in 0..=needed {
                    // Few quads, so that a pass often finds several changes of one.
                    for _ in 0..12 {
                        let graph = &graphs[choices.below(3) as usize];
                        toggles.toggle(&store, (graph, choices.below(6)));
                    }
                    store.set_pass_changes(changes);
                    store.arm_index_failure(commits);
                    let is_stopped = store.catch_up_index().is_err();
                    assert_eq!(is_stopped, commits < needed, "stop at commit {commits}");
                    let left = store.follower.failure_after.load(Ordering::SeqCst);
                    assert_eq!(left, if is_stopped { usize::MAX } else { 0 });
                    if commits % 2 == 1 {
                        drop(store);
                        store = open();
                    }
                    store.arm_index_failure(usize::MAX);
                    assert_covered(&store, toggles.live.len() as u64);
                }
            }
        });
    }

    /// A commit of the index forgets the rows it settled, whatever becomes of the next part.
    #[test]
    fn commit_forgets_rows() {
        let directory = tempfile::tempdir().unwrap();
        let store = GraphStore::open(directory.path()).unwrap();
        let graph = GraphId::new("urn:test:queue:forgets");
        store.create_graph(&graph).unwrap();
        store.catch_up_index().unwrap();
        Toggles::new().toggle(&store, (&graph, 1));
        assert_eq!(store.follower.open_count(), 1);
        let view = store.read_snapshot();
        let rows = rows_from(view.lowest_row);
        let mut rows = view.snapshot.range(&store.qv2_meta, rows);
        let pass = store.read_part(&mut rows).unwrap();
        store.commit_index_pass(pass).unwrap();
        assert_eq!(store.follower.open_count(), 0);
    }

    /// A writer settles an index that is far behind, and goes on if somebody else keeps it.
    #[test]
    fn writers_wait_briefly() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = GraphStore::open(directory.path()).unwrap();
        let core = Arc::get_mut(&mut store.core).expect("no other handle is open");
        core.qv_commit_wait = Duration::from_millis(50);
        let graph = GraphId::new("urn:test:queue:slow");
        store.create_graph(&graph).unwrap();
        store.catch_up_index().unwrap();
        let row = quad(&store, &graph, "waiting");
        commit_queued(&store, |batch| {
            let actor = ActorId::from_bytes([3; 32]);
            let dot = Dot { actor, counter: 1 };
            let add = QuadAdd { quad: row, dot };
            store.insert_quad(batch, add).unwrap();
        });
        store.await_index();
        assert_eq!(store.waiting_rows(), 1, "the index is not far behind yet");
        store
            .follower
            .catch_up(Instant::now().checked_sub(LAG_LIMIT));
        let held = store.qv_gate.try_acquire().unwrap();
        store.await_index();
        assert_eq!(store.waiting_rows(), 1);
        held.finish();
        store.await_index();
        assert_eq!(store.waiting_rows(), 0);
    }

    /// A query that cannot wait any longer gets a state whose index is refused.
    #[test]
    fn busy_index_refused() {
        let directory = tempfile::tempdir().unwrap();
        let store = GraphStore::open(directory.path()).unwrap();
        let graph = GraphId::new("urn:test:queue:busy");
        store.create_graph(&graph).unwrap();
        let row = quad(&store, &graph, "waiting");
        commit_queued(&store, |batch| {
            let dot = Dot {
                actor: ActorId::from_bytes([7; 32]),
                counter: 1,
            };
            store
                .insert_quad(batch, QuadAdd { quad: row, dot })
                .unwrap();
        });
        let held = store.qv_gate.try_acquire().unwrap();
        let view = store.query_snapshot(|| Ok::<_, StoreError>(())).unwrap();
        let admission = view.query_index_admission(&store).unwrap();
        assert!(!admission.trusted);
        assert_eq!(
            admission.fallback_reason,
            Some("source-commit-projection-pending")
        );
        let status = store.index_status_fast().unwrap();
        assert_eq!(status.state, crate::QueryIndexState::Building);
        let stopped = store.query_snapshot(|| Err::<(), _>(StoreError::Cancelled));
        assert!(matches!(stopped, Err(StoreError::Cancelled)));
        held.finish();
        let view = store.query_snapshot(|| Ok::<_, StoreError>(())).unwrap();
        assert!(view.query_index_admission(&store).unwrap().trusted);
    }

    /// A query on one graph uses its index rows while commits of other graphs wait. While its own
    /// commits wait, it reads the source of a small graph and settles the index of a large one.
    #[test]
    fn foreign_commit_passes() {
        let directory = tempfile::tempdir().unwrap();
        let store = Arc::new(GraphStore::open(directory.path()).unwrap());
        let search = Arc::new(crate::search::SearchIndex::open_in_memory().unwrap());
        let engine = crate::sparql::SparqlEngine::new(store.clone(), search);
        let graphs = ["own", "other"].map(|name| GraphId::new(&format!("urn:test:queue:{name}")));
        let actor = ActorId::from_bytes([9; 32]);
        let add = |graph: &GraphId, counters: std::ops::Range<u64>| {
            commit_queued(&store, |batch| {
                for counter in counters {
                    let quad = quad(&store, graph, &format!("row-{counter}"));
                    let dot = Dot { actor, counter };
                    store.insert_quad(batch, QuadAdd { quad, dot }).unwrap();
                }
            });
        };
        for graph in &graphs {
            store.create_graph(graph).unwrap();
        }
        add(&graphs[0], 1..2);
        store.catch_up_index().unwrap();
        // Nobody can settle the index from here on.
        let held = store.qv_gate.try_acquire().unwrap();
        let ask = |graph: &GraphId| {
            let sparql = "SELECT ?o WHERE { ?s <urn:test:predicate> ?o }";
            let mode = crate::QueryReadMode::Auto;
            let graphs = std::slice::from_ref(graph);
            let (results, read) = engine.query_graph_mode(sparql, graphs, mode).unwrap();
            let crate::QueryResults::Solutions(rows) = results else {
                panic!("expected rows");
            };
            (rows.len(), read.fallback_reason)
        };
        add(&graphs[1], 1..2);
        assert_eq!(ask(&graphs[0]), (1, None));
        add(&graphs[0], 2..3);
        let behind = Some("source-commit-projection-pending".to_owned());
        assert_eq!(ask(&graphs[0]), (2, behind));
        held.finish();
        add(&graphs[0], 3..200);
        assert_eq!(ask(&graphs[0]), (199, None));
    }

    /// A query that needs the index while it is behind is told to come back, not that it is wrong.
    #[test]
    fn lagging_index_refuses() {
        let directory = tempfile::tempdir().unwrap();
        let mut store = GraphStore::open(directory.path()).unwrap();
        let core = Arc::get_mut(&mut store.core).expect("no other handle is open");
        core.qv_commit_wait = Duration::from_millis(50);
        let store = Arc::new(store);
        let search = Arc::new(crate::search::SearchIndex::open_in_memory().unwrap());
        let engine = crate::sparql::SparqlEngine::new(store.clone(), search);
        let actor = ActorId::from_bytes([9; 32]);
        for counter in 1..3 {
            let graph = GraphId::new(&format!("urn:test:queue:{counter}"));
            store.create_graph(&graph).unwrap();
            commit_queued(&store, |batch| {
                let quad = quad(&store, &graph, "row");
                let dot = Dot { actor, counter };
                store.insert_quad(batch, QuadAdd { quad, dot }).unwrap();
            });
        }
        let ask = |sparql| engine.query_with_visibility(sparql, &|_: &GraphId| true);
        let queries = [
            "SELECT ?s WHERE { ?s <urn:test:predicate> ?o }",
            "SELECT DISTINCT ?s WHERE { ?s <urn:test:predicate> ?o FILTER(?s != ?o) }",
        ];
        let held = store.qv_gate.try_acquire().unwrap();
        for sparql in queries {
            let error = ask(sparql).unwrap_err();
            assert_eq!(
                error.kind(),
                crate::CraqleErrorKind::CorruptDerivedData,
                "{error}"
            );
        }
        held.finish();
        for sparql in queries {
            assert!(
                matches!(ask(sparql), Ok(crate::QueryResults::Solutions(rows)) if rows.len() == 1)
            );
        }
    }

    /// While others commit, the state that a pass covers shows the same commits in its source and
    /// in its index.
    #[test]
    fn covered_commits_equal() {
        let directory = tempfile::tempdir().unwrap();
        let store = GraphStore::open(directory.path()).unwrap();
        let graph = GraphId::new("urn:test:queue:equal");
        store.create_graph(&graph).unwrap();
        let done = AtomicBool::new(false);
        let (mut covered, mut report) = (0, None);
        std::thread::scope(|scope| {
            // Each thread ends with the other one, also after a panic.
            let _ended = Ended(&done);
            scope.spawn(|| {
                let _ended = Ended(&done);
                let mut toggles = Toggles::new();
                while !done.load(Ordering::SeqCst) {
                    toggles.toggle(&store, (&graph, toggles.counter % 5));
                }
            });
            while covered < 20 && report.is_none() && !done.load(Ordering::SeqCst) {
                store.settle_index_queue().unwrap();
                let Some(state) = store.follower.covered() else {
                    continue;
                };
                let view = StoreReadSnapshot::covered(state.source, state.index);
                let ready = crate::store::IndexVerifyState::Ready;
                let checked = store.verify_index_snapshot(&view, true, ready, None, None);
                report = Some(checked).filter(|checked| !checked.as_ref().is_ok_and(|it| it.valid));
                covered += 1;
            }
        });
        assert!(report.is_none(), "{report:?}");
    }

    /// A state that was covered stays usable while later commits wait.
    #[test]
    fn covered_state_coherent() {
        let directory = tempfile::tempdir().unwrap();
        let store = GraphStore::open(directory.path()).unwrap();
        let graph = GraphId::new("urn:test:queue:covered");
        store.create_graph(&graph).unwrap();
        let actor = ActorId::from_bytes([8; 32]);
        let add = |counter: u64| {
            let row = quad(&store, &graph, &format!("row-{counter}"));
            commit_queued(&store, |batch| {
                let dot = Dot { actor, counter };
                store
                    .insert_quad(batch, QuadAdd { quad: row, dot })
                    .unwrap();
            });
        };
        add(1);
        let source = store.settle_index_queue().unwrap();
        let index = store.snapshot();
        add(2);
        let view = StoreReadSnapshot::covered(source, index);
        assert!(view.query_index_admission(&store).unwrap().trusted);
        assert_eq!(view.qv_total_count(&store).unwrap(), Some(1));
        let report = store.verify_index_snapshot(
            &view,
            true,
            crate::store::IndexVerifyState::Ready,
            None,
            None,
        );
        assert!(report.unwrap().valid);
        assert_covered(&store, 2);
    }

    /// An open row in memory that is already gone from the snapshot does not block its index.
    #[test]
    fn open_row_absent() {
        let directory = tempfile::tempdir().unwrap();
        let store = GraphStore::open(directory.path()).unwrap();
        let graph = GraphId::new("urn:test:queue:absent");
        store.create_graph(&graph).unwrap();
        store.catch_up_index().unwrap();
        let graph_id = store
            .lookup_term(&crate::core::EncodedTerm::from_named_node(&graph.0))
            .unwrap()
            .unwrap();
        let row = store.follower.open_row(graph_id);
        let view = store.graph_view(graph_id);
        assert!(!store.view_waits(&view).unwrap());
        assert!(view.query_index_admission(&store).unwrap().trusted);
        let mut closed = QueuedRows::default();
        closed.push(row);
        store.follower.close_rows(&closed);
    }
}
