//! Changes that are staged in a transaction, committed by whoever owns it and then published.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use commonstorage::{ByteView, Durability, Error, ErrorKind, Readable, Rows, WriteTransaction};

#[cfg(feature = "shacl-core")]
use super::RulesTurn;
use super::index_queue::QueuedRows;
use super::reading::{Keyspace, Role};
use super::{
    GraphStore, GraphTurn, ReceiptsAdded, Result, StoreCore, StoreError, TermId, WriteBatch,
};

#[cfg(feature = "shacl-core")]
use crate::core::GraphId;
#[cfg(feature = "shacl-core")]
use crate::sync::MutationId;

/// How often a change that the store commits itself is decided again after a conflict.
const CONFLICT_TRIES: usize = 32;

/// The transaction of a change while a view of the store reads and writes through it.
pub(super) struct Lent {
    tx: RwLock<WriteTransaction>,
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
    added: ReceiptsAdded,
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
    receipts: bool,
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

/// Gives a lent transaction back to its owner, also if the work in between panics.
struct Lending<'a> {
    owner: &'a mut WriteTransaction,
    lent: Option<Arc<Lent>>,
    spoiler: &'a commonstorage::Keyspace,
}

impl Lent {
    fn read(&self) -> RwLockReadGuard<'_, WriteTransaction> {
        self.tx.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, WriteTransaction> {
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
                None => space.committed().get(key),
            },
            _ => self.read().get(space.committed(), key),
        }
    }

    pub(super) fn get_many<K: AsRef<[u8]>>(
        &self,
        space: &Keyspace,
        keys: &[K],
    ) -> commonstorage::Result<Vec<Option<ByteView>>> {
        self.read().get_many(space.committed(), keys)
    }

    pub(super) fn range<K, R>(&self, space: &Keyspace, range: R) -> Rows
    where
        K: AsRef<[u8]>,
        R: std::ops::RangeBounds<K>,
    {
        self.read().range(space.committed(), range)
    }

    fn staged_term(&self, key: &[u8]) -> Option<ByteView> {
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

impl StoreCore {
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
        let receipts = effects.added.holds_any();
        if receipts {
            self.core.count_receipts(effects.added);
        }
        if !effects.queued.is_empty() {
            self.core.follower.note_commit();
        }
        Published {
            queued: effects.queued,
            receipts,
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
        self.graphs.is_empty() && self.queued.is_empty() && !self.added.holds_any()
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
