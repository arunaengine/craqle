//! Changes that are staged in a transaction, committed by whoever owns it and then published.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::collections::{BTreeSet, HashMap};
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{
    Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard as ReadGuard,
    RwLockWriteGuard as WriteGuard,
};

use commonstorage::{ByteView, Durability, Error, ErrorKind, Readable, WriteTransaction};

#[cfg(feature = "shacl-core")]
use super::RulesTurn;
use super::index_queue::QueuedRows;
use super::reading::{Keyspace, Role, State};
use super::receipts::{ReceiptName, name_of};
use super::single_row::{
    GraphKey, GraphRow, GraphSpaces, IndexRows, RowCache, RowWrite, place_rows,
};
use super::{GraphStore, GraphTurn, Result, StoreCore, StoreError, TermId, WriteBatch};

#[cfg(feature = "shacl-core")]
use crate::core::GraphId;
#[cfg(feature = "shacl-core")]
use crate::sync::MutationId;

#[cfg(test)]
thread_local! {
    /// Commits of this thread that still succeed. A test stops the opening of a store with it.
    pub(crate) static COMMITS_LEFT: std::cell::Cell<usize> = const { std::cell::Cell::new(usize::MAX) };
}

/// How often a change that the store commits itself is decided again after a conflict.
const CONFLICT_TRIES: usize = 32;

/// The transaction of a change while a view of the store reads and writes through it.
pub(crate) struct Lent {
    tx: RwLock<WriteTransaction>,
    /// Rows of graphs as the transaction sees them.
    rows: RowCache,
    graphs: BTreeSet<TermId>,
    #[cfg(feature = "shacl-core")]
    rules: RulesHold,
    effects: Arc<Mutex<Effects>>,
    /// Whether the transaction holds rows that this lending wrote.
    written: AtomicBool,
}

/// Who keeps the rules as they are while a change is staged.
#[cfg(feature = "shacl-core")]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum RulesHold {
    /// The function of the store that runs the change.
    Caller,
    Shared,
    Alone,
}

/// What a change does to the memory of the store once it is committed.
#[derive(Default)]
struct Effects {
    /// Graphs whose rows are read from no cache until the outcome is known.
    graphs: BTreeSet<TermId>,
    queued: QueuedRows,
    receipts: Vec<ReceiptName>,
    /// New terms of the change, which others see only after the commit.
    terms: HashMap<TermId, String>,
    durability: Option<Durability>,
    #[cfg(feature = "shacl-core")]
    rules: Vec<RuleWork>,
}

/// Rules that judge a graph again after a change of it is committed. Until then its bindings are
/// stored as pending.
#[cfg(feature = "shacl-core")]
pub(crate) struct RuleWork {
    pub(crate) graph: GraphId,
    /// The change whose receipt waits for the verdict.
    pub(crate) receipt: Option<MutationId>,
    /// Graphs whose rules the change concerns.
    pub(crate) concerned: Vec<GraphId>,
}

/// A dropped change of which nobody told whether it was committed.
pub(super) struct Doubt {
    effects: Effects,
    fence: Option<u64>,
}

/// A change of few graphs, from its decision until its outcome is known.
pub(crate) struct GraphChange {
    core: Arc<StoreCore>,
    graphs: BTreeSet<TermId>,
    effects: Arc<Mutex<Effects>>,
    /// A key that the lent transaction has read. Once it is written, that one never commits.
    fence: Option<u64>,
    /// No transaction that holds a part of the change can be committed.
    spoiled: bool,
    /// Given back last. Without them the caller holds the guards of the graphs.
    turns: Option<ChangeTurns>,
}

/// What is left to do after a change is published, in any order and by any thread.
pub(crate) struct Published {
    queued: QueuedRows,
    #[cfg(feature = "shacl-core")]
    pub(crate) rules: Vec<RuleWork>,
}

/// The turns of a change that its caller keeps over several calls.
struct ChangeTurns {
    #[cfg(feature = "shacl-core")]
    rules: RulesTurn,
    _commit: GraphTurn,
    _write: GraphTurn,
}

/// Rows that the upkeep of the store commits by itself.
pub(super) struct RowBatch {
    core: Arc<StoreCore>,
    rows: Vec<RowWrite>,
    /// Rows of the index that are not among the others.
    pub(super) index: IndexRows,
}

/// Gives a lent transaction back to its owner, also if the work in between panics.
struct Lending<'a> {
    owner: &'a mut WriteTransaction,
    lent: Option<Arc<Lent>>,
    spoiler: &'a commonstorage::Keyspace,
}

impl Lent {
    fn read(&self) -> ReadGuard<'_, WriteTransaction> {
        self.tx.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> WriteGuard<'_, WriteTransaction> {
        self.tx.write().unwrap_or_else(PoisonError::into_inner)
    }

    /// Reads a row as the transaction sees it, and has its commit fail if the row changes before.
    /// Terms are read without that: others only add them, and always with the same text.
    pub(super) fn get(
        &self,
        space: &Keyspace,
        key: &[u8],
    ) -> commonstorage::Result<Option<ByteView>> {
        match space.role() {
            Role::Dictionary => match self.staged_term(key) {
                Some(text) => Ok(Some(text)),
                None => space.newest(key),
            },
            _ => space.read(self, key),
        }
    }

    pub(super) fn get_many<K: AsRef<[u8]>>(
        &self,
        space: &Keyspace,
        keys: &[K],
    ) -> commonstorage::Result<Vec<Option<ByteView>>> {
        self.read().get_many(space.committed(), keys)
    }

    pub(super) fn staged_term(&self, key: &[u8]) -> Option<ByteView> {
        let id = TermId::from_be_bytes(key.try_into().ok()?);
        let effects = lock(&self.effects);
        let text = effects.terms.get(&id)?;
        Some(text.as_bytes().into())
    }

    /// Whether a term is only part of this change, so that no cache may hold it.
    pub(super) fn stages_term(&self, id: TermId) -> bool {
        lock(&self.effects).terms.contains_key(&id)
    }

    /// Whether the graph is still as its last commit left it.
    pub(super) fn is_clean(&self, graph: TermId) -> bool {
        !lock(&self.effects).graphs.contains(&graph)
    }

    /// Whether nothing of the change is staged yet.
    #[cfg(feature = "shacl-core")]
    pub(super) fn is_empty(&self) -> bool {
        lock(&self.effects).graphs.is_empty()
    }

    pub(super) fn check_graph(&self, graph: TermId) -> Result<()> {
        match self.graphs.contains(&graph) {
            true => Ok(()),
            false => Err(StoreError::GraphNotNamed),
        }
    }

    #[cfg(feature = "shacl-core")]
    pub(super) fn rules(&self) -> RulesHold {
        self.rules
    }
}

impl State for Lent {
    fn stored(
        &self,
        space: &commonstorage::Keyspace,
        key: &[u8],
    ) -> commonstorage::Result<Option<ByteView>> {
        self.read().get(space, key)
    }

    fn stored_range(
        &self,
        space: &commonstorage::Keyspace,
        range: (Bound<&[u8]>, Bound<&[u8]>),
    ) -> commonstorage::Rows {
        self.read().range::<&[u8], _>(space, range)
    }

    fn graph_row(
        &self,
        spaces: &GraphSpaces,
        graph: GraphKey,
    ) -> commonstorage::Result<Option<GraphRow>> {
        self.rows.in_change(&self.read(), (spaces, graph))
    }
}

impl GraphStore {
    /// Waits for the turns of `graphs`, in the order that all functions of the store take them,
    /// and keeps them until the change is published or dropped.
    pub(crate) fn begin_change(&self, graphs: BTreeSet<TermId>) -> Result<GraphChange> {
        let write = self.write_turns.take(graphs.clone())?;
        let commit = self.commit_turns.take(graphs.clone())?;
        let turns = ChangeTurns {
            #[cfg(feature = "shacl-core")]
            rules: self.take_rules(&graphs)?,
            _commit: commit,
            _write: write,
        };
        let mut change = GraphChange::of_caller(self, graphs);
        change.fence = Some(self.next_fence.fetch_add(1, Ordering::Relaxed));
        change.turns = Some(turns);
        Ok(change)
    }

    /// Runs `work` in a transaction of the store itself, commits it and publishes it. After a
    /// conflict `work` decides again on the new state. The caller holds the guards of `graph`.
    pub(crate) fn commit_change<R, E: From<StoreError>>(
        &self,
        graph: TermId,
        work: impl Fn(&Arc<GraphStore>) -> std::result::Result<R, E>,
    ) -> std::result::Result<R, E> {
        let mut tries = 0;
        loop {
            let mut change = GraphChange::of_caller(self, [graph].into());
            let mut tx = self.db.transaction().map_err(StoreError::from)?;
            let done = change.lend((self, &mut tx), &work)?;
            let committed = self.commit_own(tx.durability(change.durability()));
            tries += 1;
            match committed {
                Err(error) if error.is_conflict() && tries < CONFLICT_TRIES => {
                    change.refuse(&error);
                }
                outcome => {
                    self.finish_change(change, outcome)?;
                    return Ok(done);
                }
            }
        }
    }

    fn commit_own(&self, tx: WriteTransaction) -> commonstorage::Result<()> {
        #[cfg(test)]
        if self.take_commit_failure() {
            return Err(injected_failure());
        }
        tx.commit()
    }

    /// Commits a change, then tells the memory of the store and the index worker about it. In a
    /// view of a change it becomes part of the lent transaction instead.
    pub fn commit(&self, batch: WriteBatch) -> Result<()> {
        if let Some(lent) = &self.lent {
            return self.commit_lent(lent, batch);
        }
        #[cfg(test)]
        if self.take_commit_failure() {
            return Err(injected_failure().into());
        }
        let mut batch = batch;
        let change = GraphChange::of_caller(self, BTreeSet::new());
        self.note_effects(&change.effects, &mut batch);
        let rows = (batch.rows, &IndexRows::default());
        let outcome = self.core.write_rows(rows, batch.durability);
        self.finish_change(change, outcome)
    }

    /// Commits rows that no cache, index or count of the store depends on.
    pub(super) fn commit_rows(&self, batch: WriteBatch) -> Result<()> {
        if let Some(lent) = &self.lent {
            return self.commit_lent(lent, batch);
        }
        let rows = (batch.rows, &IndexRows::default());
        Ok(self.core.write_rows(rows, Durability::Buffer)?)
    }

    fn commit_lent(&self, lent: &Lent, mut batch: WriteBatch) -> Result<()> {
        for graph in batch.publish.graphs() {
            lent.check_graph(graph)?;
        }
        self.note_effects(&lent.effects, &mut batch);
        let mut tx = lent.write();
        lent.written.store(true, Ordering::Relaxed);
        Ok(place_rows(
            &mut tx,
            batch.rows,
            (&lent.rows, self.row_quads()),
        )?)
    }

    /// Adds the rows that a batch owes the index and keeps readers of its graphs off the caches.
    fn note_effects(&self, effects: &Mutex<Effects>, batch: &mut WriteBatch) {
        let queued = self.stage_index_queue(batch);
        let mut effects = lock(effects);
        let graphs = batch.publish.graphs().into_iter();
        let fresh: Vec<TermId> = graphs
            .filter(|graph| effects.graphs.insert(*graph))
            .collect();
        if !fresh.is_empty() {
            self.indexes_write().begin_changes(&fresh);
        }
        effects.queued.join(queued);
        effects
            .receipts
            .extend(batch.pending_receipts.iter().map(name_of));
        effects
            .terms
            .extend(std::mem::take(&mut batch.pending_terms));
        effects.durability = effects.durability.max(Some(batch.durability));
    }

    /// Publishes a change that the store committed itself, or ends one that failed.
    fn finish_change(&self, change: GraphChange, outcome: commonstorage::Result<()>) -> Result<()> {
        if let Err(error) = outcome {
            change.refuse(&error);
            return Err(error.into());
        }
        #[cfg(test)]
        if !lock(&change.effects).graphs.is_empty() {
            self.stall_after_commit();
        }
        self.follow_change(&change.publish());
        Ok(())
    }

    /// Does what the worker would do later if there is none, or if it would take too long.
    pub(crate) fn follow_change(&self, published: &Published) {
        self.follow_commit(&published.queued);
    }

    /// This store as `lent` sees it. What it commits becomes part of the lent transaction.
    fn view(&self, lent: &Arc<Lent>) -> Self {
        Self {
            core: Arc::clone(&self.core),
            terms: self.terms.within(lent),
            quads: self.quads.within(lent),
            graphs: self.graphs.within(lent),
            log: self.log.within(lent),
            receipts: self.receipts.within(lent),
            repair_audits: self.repair_audits.within(lent),
            repair_backups: self.repair_backups.within(lent),
            lent: Some(Arc::clone(lent)),
        }
    }

    /// Runs `work` in one change of `graph`, whose guards the caller holds: in the change of this
    /// view, or in one that the store commits itself.
    pub(crate) fn in_change<R, E: From<StoreError>>(
        &self,
        graph: TermId,
        work: impl Fn(&GraphStore) -> std::result::Result<R, E>,
    ) -> std::result::Result<R, E> {
        match self.is_view() {
            true => work(self),
            false => self.commit_change(graph, |view| work(view)),
        }
    }

    /// Whether a view shows nothing but what is committed.
    #[cfg(feature = "shacl-core")]
    pub(crate) fn is_untouched(&self) -> bool {
        self.lent.as_ref().is_none_or(|lent| lent.is_empty())
    }

    /// Leaves `work` to whoever publishes the change of this view.
    #[cfg(feature = "shacl-core")]
    pub(crate) fn owe_rules(&self, work: RuleWork) {
        if let Some(lent) = &self.lent {
            lock(&lent.effects).rules.push(work);
        }
    }

    /// Asks the commit of this view for the durability that the store is set to.
    pub(crate) fn ask_durability(&self) {
        if let Some(lent) = &self.lent {
            let mut effects = lock(&lent.effects);
            effects.durability = effects.durability.max(Some(self.persist_mode));
        }
    }

    /// The last receipt that this view staged and that `matches`.
    pub(super) fn staged_receipt(
        &self,
        matches: impl Fn(&ReceiptName) -> bool,
    ) -> Option<ReceiptName> {
        let effects = lock(&self.lent.as_ref()?.effects);
        effects.receipts.iter().rfind(|name| matches(name)).cloned()
    }

    /// Whether this is the view of a change and not the store itself.
    pub(crate) fn is_view(&self) -> bool {
        self.lent.is_some()
    }

    /// Settles the changes that were dropped without an answer. Afterwards their transactions are
    /// committed or never will be, and the memory they touched is in use again.
    pub(super) fn resolve_doubts(&self) -> Result<()> {
        let doubts = std::mem::take(&mut *lock(&self.doubts));
        let mut doubts = doubts.into_iter();
        while let Some(doubt) = doubts.next() {
            if let Err(error) = self.resolve_doubt(&doubt) {
                lock(&self.doubts).extend(std::iter::once(doubt).chain(doubts));
                return Err(error);
            }
        }
        Ok(())
    }

    fn resolve_doubt(&self, doubt: &Doubt) -> Result<()> {
        if let Some(fence) = doubt.fence {
            let mut batch = self.buffered_batch();
            batch.remove(&self.repair_audits, fence_key(fence));
            match batch.commit() {
                // Nobody commits any more, so the outcome is certain as well.
                Err(error) if error.kind() == ErrorKind::Refused => {}
                fenced => fenced?,
            }
        }
        let newest = self.snapshot();
        let mut absent = QueuedRows::default();
        for row in doubt.effects.queued.rows() {
            if !newest.contains_key(&self.qv2_meta, row.key())? {
                absent.push(row);
            }
        }
        // Rows that are there belong to a commit, and the worker settles them like all others.
        self.follower.close_rows(&absent);
        self.recover_receipts(&doubt.effects.receipts)?;
        self.core.end_changing(&doubt.effects.graphs);
        Ok(())
    }

    /// Commit a batch and tell nobody, as if the process ended right after. Test-only.
    #[cfg(test)]
    pub(crate) fn commit_silently(&self, mut batch: WriteBatch) {
        let queued = self.stage_index_queue(&mut batch);
        assert!(!queued.is_empty());
        self.commit_rows(batch).unwrap();
    }

    /// Graphs without a usable cache, open rows of the index queue and changes in doubt. Nothing
    /// is left of them once every change has ended and the worker is done. Test-only.
    #[cfg(test)]
    pub(crate) fn unsettled(&self) -> [usize; 3] {
        let changing = self.indexes_read().changing.len();
        [
            changing,
            self.follower.open_count(),
            lock(&self.doubts).len(),
        ]
    }
}

impl StoreCore {
    /// Commits rows in the form that they are stored in. The caller has the turns of the graphs or
    /// owns the index, so a conflict only tells that others wrote at the same time.
    fn write_rows(
        &self,
        (rows, index): (Vec<RowWrite>, &IndexRows),
        durability: Durability,
    ) -> commonstorage::Result<()> {
        #[cfg(test)]
        match COMMITS_LEFT.get() {
            0 => return Err(injected_failure()),
            left => COMMITS_LEFT.set(left - 1),
        }
        if index.is_empty() && rows.iter().all(|(space, key, _)| space.writes_plain(key)) {
            let mut writes = self.db.batch().durability(durability);
            for (space, key, value) in rows {
                match value {
                    Some(value) => writes.insert(space, key, value),
                    None => writes.remove(space, key),
                }
            }
            return writes.commit();
        }
        let mut tries = 0;
        loop {
            let mut tx = self.db.transaction()?.durability(durability);
            place_rows(
                &mut tx,
                rows.clone(),
                (&RowCache::default(), self.row_quads()),
            )?;
            index.place(&mut tx)?;
            tries += 1;
            match tx.commit() {
                Err(error) if error.is_conflict() && tries < CONFLICT_TRIES => {}
                outcome => return outcome,
            }
        }
    }

    /// Lets readers of `graphs` use the caches again, which hold none of their older rows.
    fn end_changing(&self, graphs: &BTreeSet<TermId>) {
        if !graphs.is_empty() {
            self.indexes_write().end_changes(graphs);
        }
    }

    /// Takes back what a change did to the memory, after nothing of it was committed.
    fn release(&self, effects: &Effects) {
        self.follower.close_rows(&effects.queued);
        self.end_changing(&effects.graphs);
    }
}

impl RowBatch {
    pub(super) fn new(core: &Arc<StoreCore>) -> Self {
        Self {
            core: Arc::clone(core),
            rows: Vec::new(),
            index: IndexRows::default(),
        }
    }

    pub(super) fn insert(
        &mut self,
        space: &Keyspace,
        key: impl Into<ByteView>,
        value: impl Into<ByteView>,
    ) {
        let (key, value) = (key.into(), value.into());
        self.rows.push((space.clone(), key, Some(value)));
    }

    pub(super) fn remove(&mut self, space: &Keyspace, key: impl Into<ByteView>) {
        self.rows.push((space.clone(), key.into(), None));
    }

    pub(super) fn commit(self) -> commonstorage::Result<()> {
        let rows = (self.rows, &self.index);
        self.core.write_rows(rows, Durability::Buffer)
    }
}

impl GraphChange {
    /// A change whose caller holds the guards of `graphs` until it ends.
    fn of_caller(store: &GraphStore, graphs: BTreeSet<TermId>) -> Self {
        Self {
            core: Arc::clone(&store.core),
            graphs,
            effects: Arc::default(),
            fence: None,
            spoiled: false,
            turns: None,
        }
    }

    /// Runs `work` on `store` as `tx` sees it, and lets it write there. After an error the commit
    /// of `tx` fails if it holds a part of the work.
    pub(crate) fn lend<R, E: From<StoreError>>(
        &mut self,
        (store, tx): (&GraphStore, &mut WriteTransaction),
        work: impl FnOnce(&Arc<GraphStore>) -> std::result::Result<R, E>,
    ) -> std::result::Result<R, E> {
        if let Some(fence) = self.fence {
            let known = tx.contains_key(&*store.repair_audits, fence_key(fence));
            known.map_err(StoreError::from)?;
        }
        let mut stand_in = store.spare.transaction().map_err(StoreError::from)?;
        spoil(&mut stand_in, &store.spare_rows);
        let lent = Arc::new(Lent {
            tx: RwLock::new(std::mem::replace(tx, stand_in)),
            rows: RowCache::default(),
            graphs: self.graphs.clone(),
            #[cfg(feature = "shacl-core")]
            rules: match &self.turns {
                None => RulesHold::Caller,
                Some(turns) if turns.rules.is_alone() => RulesHold::Alone,
                Some(_) => RulesHold::Shared,
            },
            effects: Arc::clone(&self.effects),
            written: AtomicBool::new(false),
        });
        // Set until the work is known to have ended well.
        let healthy = !std::mem::replace(&mut self.spoiled, true);
        let lending = Lending {
            owner: tx,
            lent: Some(Arc::clone(&lent)),
            spoiler: store.repair_audits.committed(),
        };
        let view = Arc::new(store.view(&lent));
        drop(lent);
        let done = work(&view);
        drop(view);
        let whole = lending.give_back(done.is_ok()).map_err(E::from)?;
        self.spoiled = !(healthy && whole);
        done
    }

    /// How durable the commit has to be at least.
    pub(crate) fn durability(&self) -> Durability {
        lock(&self.effects).durability.unwrap_or(Durability::Buffer)
    }

    /// Ends the change after the commit of its transaction failed. If that is not certain, the
    /// memory it touched stays unused until the upkeep has settled it.
    pub(crate) fn refuse(mut self, error: &Error) {
        self.spoiled |= error.is_unapplied();
    }

    /// Publishes the change after its transaction was committed. It reads and writes no database.
    pub(crate) fn publish(self) -> Published {
        let effects = std::mem::take(&mut *lock(&self.effects));
        self.core.end_changing(&effects.graphs);
        self.core.publish_receipts(effects.receipts);
        if !effects.queued.is_empty() {
            self.core.follower.note_commit();
        }
        Published {
            queued: effects.queued,
            #[cfg(feature = "shacl-core")]
            rules: effects.rules,
        }
    }
}

impl Drop for GraphChange {
    fn drop(&mut self) {
        let effects = std::mem::take(&mut *lock(&self.effects));
        if effects.is_empty() {
            return;
        }
        if self.spoiled {
            return self.core.release(&effects);
        }
        let fence = self.fence;
        lock(&self.core.doubts).push(Doubt { effects, fence });
        self.core.follower.wake();
    }
}

impl Lending<'_> {
    /// Gives the transaction back, and tells whether it holds only whole work.
    fn give_back(mut self, done: bool) -> Result<bool> {
        let written = self.take_back().ok_or(StoreError::ViewKept)?;
        let whole = done || !written;
        if !whole {
            spoil(self.owner, self.spoiler);
        }
        Ok(whole)
    }

    /// Takes the transaction from the view and tells whether the view wrote to it. If somebody
    /// kept the view, the owner is left with a stand-in whose commit fails.
    fn take_back(&mut self) -> Option<bool> {
        let lent = self.lent.take().and_then(Arc::into_inner)?;
        *self.owner = lent.tx.into_inner().unwrap_or_else(PoisonError::into_inner);
        Some(lent.written.into_inner())
    }
}

impl Drop for Lending<'_> {
    fn drop(&mut self) {
        // Only a panic leaves it to this. The change then takes back all that it staged before.
        if self.take_back().is_some() {
            spoil(self.owner, self.spoiler);
        }
    }
}

impl Effects {
    fn is_empty(&self) -> bool {
        self.graphs.is_empty() && self.queued.is_empty() && self.receipts.is_empty()
    }
}

/// An empty key breaks the contract of the database, which the commit reports as an error.
fn spoil(tx: &mut WriteTransaction, space: &commonstorage::Keyspace) {
    tx.insert(space, b"".as_slice(), b"".as_slice());
}

/// No row ever has this key: the identities in its keyspace are longer.
fn fence_key(fence: u64) -> [u8; 8] {
    fence.to_be_bytes()
}

#[cfg(test)]
pub(super) fn injected_failure() -> Error {
    Error::new(ErrorKind::Locked, "injected commit failure")
}

fn lock<T>(state: &Mutex<T>) -> MutexGuard<'_, T> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}
