//! Turns of changes, which may end in another thread than the one that waited for them.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::collections::BTreeSet;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use super::{Result, StoreError, TermId};

/// Longest wait for a turn. A holder that is stuck costs others this long and never hangs them.
const TURN_PATIENCE: Duration = Duration::from_secs(60);

/// Graphs that a change has the turn of. Only one change at a time decides on a graph.
pub(super) struct GraphTurns {
    busy: Mutex<BTreeSet<TermId>>,
    freed: Condvar,
    patience: Duration,
}

/// The turns of one change, given back together when dropped.
pub(crate) struct GraphTurn {
    turns: Arc<GraphTurns>,
    graphs: BTreeSet<TermId>,
}

impl Default for GraphTurns {
    fn default() -> Self {
        Self {
            busy: Mutex::default(),
            freed: Condvar::new(),
            patience: TURN_PATIENCE,
        }
    }
}

impl GraphTurns {
    /// Waits until all `graphs` are free and takes them at once, so that no two changes wait for
    /// each other.
    pub(super) fn take(self: &Arc<Self>, graphs: BTreeSet<TermId>) -> Result<GraphTurn> {
        let deadline = Instant::now() + self.patience;
        let mut busy = lock(&self.busy);
        while !busy.is_disjoint(&graphs) {
            busy = wait_until(&self.freed, busy, deadline)?;
        }
        busy.extend(&graphs);
        Ok(GraphTurn {
            turns: Arc::clone(self),
            graphs,
        })
    }

    #[cfg(test)]
    pub(super) fn is_taken(&self, graph: TermId) -> bool {
        lock(&self.busy).contains(&graph)
    }
}

impl Drop for GraphTurn {
    fn drop(&mut self) {
        let mut busy = lock(&self.turns.busy);
        for graph in &self.graphs {
            busy.remove(graph);
        }
        drop(busy);
        self.turns.freed.notify_all();
    }
}

/// Keeps rule bindings and the changes they concern apart. Changes of graphs without rules share
/// it. Whoever changes a binding, or a graph that one names, has it alone.
#[cfg(feature = "shacl-core")]
pub(super) struct RulesTurns {
    held: Mutex<RulesHeld>,
    freed: Condvar,
    patience: Duration,
}

#[cfg(feature = "shacl-core")]
#[derive(Default)]
struct RulesHeld {
    shared: usize,
    alone: bool,
    /// New shares wait for those that want it alone, who would never get it otherwise.
    waiting: usize,
}

#[cfg(feature = "shacl-core")]
pub(crate) struct RulesTurn {
    turns: Arc<RulesTurns>,
    alone: bool,
}

#[cfg(feature = "shacl-core")]
impl Default for RulesTurns {
    fn default() -> Self {
        Self {
            held: Mutex::default(),
            freed: Condvar::new(),
            patience: TURN_PATIENCE,
        }
    }
}

#[cfg(feature = "shacl-core")]
impl RulesTurns {
    pub(super) fn share(self: &Arc<Self>) -> Result<RulesTurn> {
        let deadline = Instant::now() + self.patience;
        let mut held = lock(&self.held);
        while held.alone || held.waiting > 0 {
            held = wait_until(&self.freed, held, deadline)?;
        }
        held.shared += 1;
        Ok(RulesTurn {
            turns: Arc::clone(self),
            alone: false,
        })
    }

    pub(super) fn take_alone(self: &Arc<Self>) -> Result<RulesTurn> {
        let deadline = Instant::now() + self.patience;
        let mut held = lock(&self.held);
        held.waiting += 1;
        while held.alone || held.shared > 0 {
            held = match wait_until(&self.freed, held, deadline) {
                Ok(held) => held,
                Err(error) => {
                    lock(&self.held).waiting -= 1;
                    self.freed.notify_all();
                    return Err(error);
                }
            };
        }
        held.waiting -= 1;
        held.alone = true;
        Ok(RulesTurn {
            turns: Arc::clone(self),
            alone: true,
        })
    }
}

#[cfg(feature = "shacl-core")]
impl RulesTurn {
    pub(super) fn is_alone(&self) -> bool {
        self.alone
    }
}

#[cfg(feature = "shacl-core")]
impl Drop for RulesTurn {
    fn drop(&mut self) {
        let mut held = lock(&self.turns.held);
        match self.alone {
            true => held.alone = false,
            false => held.shared -= 1,
        }
        drop(held);
        self.turns.freed.notify_all();
    }
}

fn lock<T>(state: &Mutex<T>) -> MutexGuard<'_, T> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Waits for `freed` and gives the lock back, or fails once `deadline` has passed.
fn wait_until<'a, T>(
    freed: &Condvar,
    state: MutexGuard<'a, T>,
    deadline: Instant,
) -> Result<MutexGuard<'a, T>> {
    let left = deadline.saturating_duration_since(Instant::now());
    if left.is_zero() {
        return Err(StoreError::GraphBusy);
    }
    let waited = freed.wait_timeout(state, left);
    Ok(waited.unwrap_or_else(PoisonError::into_inner).0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn turns(patience: Duration) -> Arc<GraphTurns> {
        Arc::new(GraphTurns {
            patience,
            ..GraphTurns::default()
        })
    }

    fn graphs(ids: &[u128]) -> BTreeSet<TermId> {
        ids.iter().copied().map(TermId).collect()
    }

    /// A turn may end in another thread. Only then the next change gets its graph.
    #[test]
    fn turns_change_threads() {
        let turns = turns(TURN_PATIENCE);
        let held = turns.take(graphs(&[1, 2])).unwrap();
        drop(turns.take(graphs(&[3])).unwrap());
        let ended = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|scope| {
            let next = scope.spawn(|| {
                let _turn = turns.take(graphs(&[2, 3])).unwrap();
                ended.load(std::sync::atomic::Ordering::SeqCst)
            });
            scope.spawn(|| {
                ended.store(true, std::sync::atomic::Ordering::SeqCst);
                drop(held);
            });
            assert!(next.join().unwrap(), "two changes had the turn of a graph");
        });
        assert!(lock(&turns.busy).is_empty());
    }

    /// A stuck holder costs the next change its patience, and no graph stays taken by it.
    #[test]
    fn patience_ends_wait() {
        let turns = turns(Duration::from_millis(10));
        let held = turns.take(graphs(&[2])).unwrap();
        let refused = turns.take(graphs(&[1, 2]));
        assert!(matches!(refused, Err(StoreError::GraphBusy)));
        drop(turns.take(graphs(&[1])).unwrap());
        drop(held);
        assert!(turns.take(graphs(&[1, 2])).is_ok());
    }

    /// Shares never keep out for good who wants the rules alone, and one that gave up lets them on.
    #[cfg(feature = "shacl-core")]
    #[test]
    fn lone_turn_comes() {
        let rules = Arc::new(RulesTurns {
            patience: Duration::from_millis(50),
            ..RulesTurns::default()
        });
        let shared = rules.share().unwrap();
        drop(rules.share().unwrap());
        assert!(matches!(rules.take_alone(), Err(StoreError::GraphBusy)));
        drop(rules.share().unwrap());

        let patient = Arc::new(RulesTurns::default());
        let first = patient.share().unwrap();
        std::thread::scope(|scope| {
            let alone = scope.spawn(|| patient.take_alone().unwrap().is_alone());
            while lock(&patient.held).waiting == 0 {
                std::thread::yield_now();
            }
            let late = scope.spawn(|| drop(patient.share().unwrap()));
            drop(first);
            assert!(alone.join().unwrap());
            late.join().unwrap();
        });
        drop(shared);
        assert!(rules.take_alone().unwrap().is_alone());
    }
}
