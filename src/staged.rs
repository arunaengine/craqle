//! Document changes in a transaction that the caller commits together with rows of its own.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::collections::BTreeSet;
use std::sync::Arc;

use commonstorage::{Durability, WriteTransaction};

use crate::replication::{CommitSettings, EventExtras, ReplicationEngine, UpdateError};
use crate::rocrate::RoCrateManager;
use crate::store::{GraphChange, GraphStore, Published, hash_term};
use crate::{
    Action, ActorId, Authorizer, Batch, BatchWrite, CraqleNode, CraqleRequestDurability,
    CrateWrite, EncodedTerm, GraphAccess, GraphDiagnostics, GraphId, GraphPolicy,
    GraphReplicaSnapshot, MaterializedQuadChange, MergeResult, PolicyWrite, Result, RoCrateWrite,
    SearchWaker, VectorClock,
};

/// Craqle's part of one transaction that the caller commits, see [`CraqleNode::begin_change`].
/// Dropped without [`Self::publish`], it publishes nothing.
#[must_use = "the change is published only after the commit of its transaction"]
pub struct StagedChange {
    store: Arc<GraphStore>,
    engine: Arc<ReplicationEngine>,
    search: SearchWaker,
    /// Whether the node publishes durable writes to Irokle, which a staged one cannot do.
    publishes: bool,
    change: GraphChange,
}

/// Stages document changes in one transaction, see [`StagedChange::stage`].
pub struct ChangeWriter<'a> {
    staged: &'a mut StagedChange,
    tx: &'a mut WriteTransaction,
}

/// An explicit change set of one graph for [`ChangeWriter::apply_changes`].
#[derive(Clone, Debug)]
pub struct QuadWrite<'a> {
    pub graph: &'a GraphId,
    pub changes: Vec<MaterializedQuadChange>,
    pub durability: CraqleRequestDurability,
    /// CRDT actor of the change; `None` is the actor of the node.
    pub actor: Option<ActorId>,
}

/// A graph as a change leaves it, see [`ChangeWriter::graph_state`].
#[derive(Clone, Debug)]
pub struct StagedGraph {
    pub exists: bool,
    /// The events that the graph holds, which is its version.
    pub clock: VectorClock,
    pub policy: GraphPolicy,
    pub diagnostics: GraphDiagnostics,
}

/// A committed and published change, see [`StagedChange::publish`].
#[must_use = "rules and the index wait for `follow_up`"]
pub struct PublishedChange {
    store: Arc<GraphStore>,
    engine: Arc<ReplicationEngine>,
    published: Published,
    /// Whether the commit reached the durability of the node.
    persisted: bool,
}

impl CraqleNode {
    /// Begins a change of `graphs` for a transaction opened after it. It holds their turns, so keep
    /// it until the commit ended: others miss a later one. Fails if a turn is taken for a minute.
    pub fn begin_change(&self, graphs: impl IntoIterator<Item = GraphId>) -> Result<StagedChange> {
        self.store.await_index();
        let mut named = BTreeSet::new();
        for graph in graphs {
            self.reconcile_pending(&graph);
            named.insert(hash_term(&EncodedTerm::from_named_node(&graph.0)));
        }
        Ok(StagedChange {
            change: self.store.begin_change(named)?,
            store: self.store.clone(),
            engine: self.local_replication.clone(),
            search: self.search_worker.waker.clone(),
            publishes: self.sync.is_some(),
        })
    }
}

impl StagedChange {
    /// Stages in `tx`, which has to be the same one every time. After an error that left a part of
    /// a change behind, `tx` cannot be committed; drop both then and begin again.
    pub fn stage<'a>(&'a mut self, tx: &'a mut WriteTransaction) -> ChangeWriter<'a> {
        ChangeWriter { staged: self, tx }
    }

    /// The part of the store, for stages that no function of the writer has. Test-only.
    #[cfg(test)]
    pub(crate) fn part(&mut self) -> &mut GraphChange {
        &mut self.change
    }

    /// How durable the commit has to be at least, by what the staged writes asked for.
    pub fn durability(&self) -> Durability {
        self.change.durability()
    }

    /// Ends the change after the commit of its transaction failed with `error`. If that proves
    /// that nothing was changed, the memory of its graphs is in use again at once.
    pub fn refuse(self, error: &commonstorage::Error) {
        self.change.refuse(error);
    }

    /// Publishes the change after its transaction was committed. It reads and writes no database,
    /// waits for nobody who does, and cannot fail. The order of several changes does not matter.
    pub fn publish(self) -> PublishedChange {
        let persisted = self.change.durability() >= self.store.persist_mode();
        let published = self.change.publish();
        self.search.wake();
        PublishedChange {
            store: self.store,
            engine: self.engine,
            published,
            persisted,
        }
    }
}

impl ChangeWriter<'_> {
    /// Applies a received change as [`CraqleNode::merge_batch_with`] does.
    pub fn merge_batch(&mut self, write: BatchWrite<'_>) -> Result<MergeResult> {
        let persist = self.persists(write.durability)?;
        self.run(|engine| {
            let graph = &write.batch.graph;
            let settings = match write.policy.map(crate::GraphPolicy::normalized) {
                Some(policy) => engine.policy_settings((graph, &policy), persist)?,
                None => CommitSettings {
                    policy: None,
                    persist,
                },
            };
            Ok(engine.merge_batch(write.batch, &settings)?)
        })
    }

    /// Creates an RO-Crate as [`CraqleNode::create_crate_with_options`] does.
    pub fn create_crate(&mut self, auth: &dyn Authorizer, write: CrateWrite) -> Result<Batch> {
        let CrateWrite {
            request,
            version,
            durability,
            actor,
        } = write;
        let policy = PolicyWrite {
            graph: &request.graph,
            policy: request.policy.clone(),
            durability,
        };
        self.write_document((auth, policy, actor), |manager| {
            Ok(manager.create_from(&request, version)?)
        })
    }

    /// Replaces an RO-Crate as [`CraqleNode::apply_rocrate_with`] does.
    pub fn apply_rocrate(
        &mut self,
        auth: &dyn Authorizer,
        write: RoCrateWrite<'_>,
    ) -> Result<Batch> {
        let RoCrateWrite {
            graph,
            jsonld,
            policy,
            durability,
            actor,
            commit,
        } = write;
        let policy = PolicyWrite {
            graph: &graph,
            policy,
            durability,
        };
        self.write_document((auth, policy, actor), |manager| {
            let manager = manager.with_commit(commit);
            Ok(manager.import_jsonld_checked(graph.clone(), jsonld)?)
        })
    }

    /// Applies an explicit change set as [`CraqleNode::apply_changes`] does.
    pub fn apply_changes(&mut self, auth: &dyn Authorizer, write: QuadWrite<'_>) -> Result<Batch> {
        let settings = CommitSettings {
            policy: None,
            persist: self.persists(write.durability)?,
        };
        self.run(|engine| {
            let store = engine.store();
            GraphAccess { store, auth }.check(write.graph, Action::Write)?;
            let extras = EventExtras {
                settings,
                ..EventExtras::default()
            };
            let engine = authored_by(engine, write.actor);
            Ok(engine.apply_changes_hints(write.graph, write.changes, extras)?)
        })
    }

    /// Sets the policy of a graph as [`CraqleNode::set_policy_with`] does.
    pub fn set_policy(&mut self, auth: &dyn Authorizer, write: PolicyWrite<'_>) -> Result<()> {
        self.persists(write.durability)?;
        let policy = write.policy.normalized();
        self.run(|engine| {
            let store = engine.store();
            GraphAccess { store, auth }.check_new((write.graph, &policy), Action::Write)?;
            engine.update_policy(PolicyWrite { policy, ..write })?;
            Ok(())
        })
    }

    /// Deletes a graph for good as [`CraqleNode::delete_graph`] does. A graph with an Irokle topic
    /// is refused, because its peers would never learn of it.
    pub fn delete_graph(&mut self, auth: &dyn Authorizer, graph: &GraphId) -> Result<()> {
        let publishes = self.staged.publishes;
        self.run(|engine| {
            let store = engine.store();
            GraphAccess { store, auth }.check(graph, Action::Write)?;
            if publishes && store.irokle_topic_id(graph)?.is_some() {
                return Err(unpublished());
            }
            engine.delete_graph(graph, false)?;
            Ok(())
        })
    }

    /// Joins a replica snapshot as [`CraqleNode::install_graph_snapshot`] does.
    pub fn install_snapshot(&mut self, snapshot: &GraphReplicaSnapshot) -> Result<MergeResult> {
        self.run(|engine| Ok(engine.install_with_receipt(snapshot)?.result))
    }

    /// Exports a document as the change leaves it so far, like [`CraqleNode::export_rocrate`]. It
    /// belongs to the clock that [`Self::graph_state`] tells before the next staged change.
    pub fn export_rocrate(&mut self, auth: &dyn Authorizer, graph: &GraphId) -> Result<String> {
        self.read_document((auth, graph), |manager| Ok(manager.export_jsonld(graph)?))
    }

    /// Exports what [`CraqleNode::export_rocrate_summary`] does, as the change leaves it so far.
    pub fn export_summary(&mut self, auth: &dyn Authorizer, graph: &GraphId) -> Result<String> {
        let export = |manager: RoCrateManager| Ok(manager.export_jsonld_summary(graph)?);
        self.read_document((auth, graph), export)
    }

    /// The version, policy and diagnostics of a graph with everything staged so far.
    pub fn graph_state(&mut self, graph: &GraphId) -> Result<StagedGraph> {
        self.run(|engine| {
            let store = engine.store();
            Ok(StagedGraph {
                exists: store.contains_graph(graph)?,
                clock: store.get_vector_clock(graph)?,
                policy: store.graph_policy(graph)?,
                diagnostics: store.graph_diagnostics(graph)?,
            })
        })
    }

    /// The quads and dots of a graph with everything staged so far.
    pub fn graph_snapshot(&mut self, graph: &GraphId) -> Result<GraphReplicaSnapshot> {
        self.run(|engine| Ok(engine.store().graph_snapshot(graph)?))
    }

    fn read_document(
        &mut self,
        (auth, graph): (&dyn Authorizer, &GraphId),
        work: impl FnOnce(RoCrateManager) -> Result<String>,
    ) -> Result<String> {
        self.run(|engine| {
            let store = engine.store();
            GraphAccess { store, auth }.check(graph, Action::Read)?;
            work(RoCrateManager::new(engine.clone()))
        })
    }

    /// Writes a document and its policy with `work`, on a manager that is set up for both.
    fn write_document(
        &mut self,
        owner: (&dyn Authorizer, PolicyWrite<'_>, Option<ActorId>),
        work: impl FnOnce(RoCrateManager) -> Result<Batch>,
    ) -> Result<Batch> {
        let (auth, write, actor) = owner;
        let persist = self.persists(write.durability)?;
        self.run(|engine| {
            let policy = write.policy.normalized();
            let store = engine.store();
            GraphAccess { store, auth }.check_new((write.graph, &policy), Action::Write)?;
            let settings = engine.policy_settings((write.graph, &policy), persist)?;
            let manager = RoCrateManager::new(authored_by(engine, actor)).with_settings(settings);
            let batch = work(manager)?;
            // A document that was there already leaves a new policy to this.
            engine.update_policy(PolicyWrite { policy, ..write })?;
            Ok(batch)
        })
    }

    /// Whether the commit has to reach the durability of the node.
    fn persists(&self, durability: CraqleRequestDurability) -> Result<bool> {
        match self.staged.publishes && durability.publishes_irokle() {
            true => Err(unpublished()),
            false => Ok(durability.persists_store()),
        }
    }

    fn run<R>(&mut self, work: impl FnOnce(&Arc<ReplicationEngine>) -> Result<R>) -> Result<R> {
        let StagedChange {
            store,
            engine,
            change,
            ..
        } = &mut *self.staged;
        change.lend((store, self.tx), |view| {
            work(&Arc::new(engine.within(view)))
        })
    }
}

impl PublishedChange {
    /// Lets the rules judge the changed graphs and brings a lagging index up to them, from any
    /// thread. Without it their bindings stay pending until the graph changes or is replayed.
    pub fn follow_up(&self) -> Result<()> {
        self.store.follow_change(&self.published);
        #[cfg(feature = "shacl-core")]
        {
            // An error at one graph keeps no other one from its rules.
            let mut followed = Ok(());
            for work in &self.published.rules {
                let id = work.receipt.filter(|_| self.persisted);
                let settled = self.engine.settle_rules(work).and_then(|()| match id {
                    Some(id) => self.engine.mark_persisted(&id).map(drop),
                    None => Ok(()),
                });
                followed = followed.and(settled);
            }
            followed?;
        }
        #[cfg(not(feature = "shacl-core"))]
        let _ = (&self.engine, self.persisted);
        Ok(())
    }
}

/// The engine of a view with the dots of `actor`, or with those of the node.
fn authored_by(engine: &Arc<ReplicationEngine>, actor: Option<ActorId>) -> Arc<ReplicationEngine> {
    match actor {
        Some(actor) => Arc::new(engine.authored_by(actor)),
        None => engine.clone(),
    }
}

fn unpublished() -> crate::CraqleError {
    let message = "a staged change publishes no Irokle event; choose `WalAlreadyDurable`";
    UpdateError::InvalidChangeSet(message.to_owned()).into()
}
