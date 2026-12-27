//! Receipts of the last changes, each in the slot of its number, which a later one takes over.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{MutexGuard, PoisonError};

use commonstorage::{ByteView, Readable, WriteTransaction};

use super::{
    Batch, EncodedTerm, GraphStore, Keyspace, KeyspaceOptions, MutationId, MutationLookup,
    MutationReceipt, MutationStatus, Result, SourceOutcome, StoreCore, StoreError, TermId,
    WriteBatch, hash_term,
};
use crate::core::ActorId;

/// A receipt is kept for at least so many later ones.
pub(super) const RECEIPT_RETENTION: u64 = 4_096;
/// Numbers that no commit used take up slots too, so there are more than needed.
pub(super) const RECEIPT_SLOTS: u64 = 2 * RECEIPT_RETENTION;
/// Keyspaces of earlier releases, which stored five rows for each receipt.
const EARLIER_RECEIPTS: &str = "mutation_receipts_v1";
const EARLIER_ORDER: &str = "mutation_receipt_order_v1";

/// The event that a receipt belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub(super) struct BatchName {
    graph: u128,
    actor: ActorId,
    counter: u64,
}

/// Links an accepted receipt to the event that made it.
pub(crate) struct BatchReceiptLink {
    pub(crate) graph: TermId,
    pub(crate) actor: ActorId,
    pub(crate) counter: u64,
    pub(crate) id: MutationId,
}

/// Where a receipt lies and how it can be found.
#[derive(Clone, Debug)]
pub(super) struct ReceiptName {
    sequence: u64,
    id: MutationId,
    batch: Option<BatchName>,
}

/// The committed receipts by all their names.
#[derive(Default)]
pub(super) struct ReceiptNames {
    slots: HashMap<u64, ReceiptName>,
    ids: HashMap<MutationId, u64>,
    batches: HashMap<BatchName, u64>,
}

impl BatchReceiptLink {
    fn name(&self) -> BatchName {
        BatchName {
            graph: self.graph.0,
            actor: self.actor,
            counter: self.counter,
        }
    }
}

impl ReceiptNames {
    /// Adds a committed receipt in place of the one that had its slot.
    fn insert(&mut self, name: ReceiptName) {
        let slot = name.sequence % RECEIPT_SLOTS;
        if let Some(earlier) = self.slots.get(&slot) {
            if earlier.sequence > name.sequence {
                return;
            }
            if self.ids.get(&earlier.id) == Some(&earlier.sequence) {
                self.ids.remove(&earlier.id);
            }
            if let Some(batch) = earlier.batch
                && self.batches.get(&batch) == Some(&earlier.sequence)
            {
                self.batches.remove(&batch);
            }
        }
        self.ids.insert(name.id, name.sequence);
        if let Some(batch) = name.batch {
            self.batches.insert(batch, name.sequence);
        }
        self.slots.insert(slot, name);
    }
}

impl StoreCore {
    fn receipt_names(&self) -> MutexGuard<'_, ReceiptNames> {
        self.receipt_names
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Lets everybody find the receipts of a committed change.
    pub(super) fn publish_receipts(&self, names: Vec<ReceiptName>) {
        if names.is_empty() {
            return;
        }
        let mut known = self.receipt_names();
        names.into_iter().for_each(|name| known.insert(name));
    }
}

impl GraphStore {
    /// Stage first acceptance evidence in the caller's source batch.
    pub(crate) fn stage_receipt(
        &self,
        batch: &mut WriteBatch,
        receipt: &MutationReceipt,
    ) -> Result<Option<MutationReceipt>> {
        if let Some(existing) = self.mutation_receipt(&receipt.id)? {
            if !same_request(&existing, receipt) {
                return Err(StoreError::ReceiptConflict);
            }
            return Ok(Some(existing));
        }
        let mut stored = receipt.clone();
        if stored.admission_sequence == 0 {
            stored.admission_sequence = self.receipt_next.fetch_add(1, Ordering::SeqCst);
        }
        self.write_receipt(batch, (stored, None))?;
        Ok(None)
    }

    pub(crate) fn mutation_receipt(&self, id: &MutationId) -> Result<Option<MutationReceipt>> {
        #[cfg(test)]
        self.receipt_lookups.fetch_add(1, Ordering::Relaxed);
        let sequence = match self.staged_receipt(|name| name.id == *id) {
            Some(name) => Some(name.sequence),
            None => self.receipt_names().ids.get(id).copied(),
        };
        let found = sequence.map(|sequence| self.read_receipt(sequence));
        let found = found.transpose()?.flatten();
        Ok(found
            .map(|(receipt, _)| receipt)
            .filter(|receipt| receipt.id == *id))
    }

    pub(crate) fn bind_receipt_event(
        &self,
        id: &MutationId,
        event_id: [u8; 32],
    ) -> Result<MutationReceipt> {
        let _guard = self.receipt_guard(id);
        let mut receipt = self
            .mutation_receipt(id)?
            .ok_or(StoreError::ReceiptConflict)?;
        if receipt.source != SourceOutcome::Prepared
            || receipt.event_id.is_some_and(|current| current != event_id)
        {
            return Err(StoreError::ReceiptConflict);
        }
        receipt.event_id = Some(event_id);
        self.replace_receipt(receipt)
    }

    pub(crate) fn receipt_status(&self, lookup: &MutationLookup) -> Result<MutationStatus> {
        if let Some(receipt) = self.mutation_receipt(&lookup.id)? {
            if receipt.graph != lookup.graph
                || lookup
                    .admission_sequence
                    .is_some_and(|sequence| sequence != receipt.admission_sequence)
            {
                return Ok(MutationStatus::Unknown);
            }
            return Ok(MutationStatus::Known(Box::new(receipt)));
        }
        let kept_from =
            (self.receipt_next.load(Ordering::SeqCst)).saturating_sub(RECEIPT_RETENTION);
        Ok(match lookup.admission_sequence {
            Some(sequence) if sequence < kept_from => MutationStatus::Expired,
            Some(_) | None => MutationStatus::Unknown,
        })
    }

    pub(crate) fn stage_batch_receipt(
        &self,
        batch: &mut WriteBatch,
        link: &BatchReceiptLink,
    ) -> Result<()> {
        let name = link.name();
        let staged = (batch.pending_receipts.iter()).rfind(|(receipt, _)| receipt.id == link.id);
        let (receipt, known) = match staged.cloned() {
            Some(staged) => staged,
            None => self
                .mutation_receipt(&link.id)?
                .map(|receipt| self.read_receipt(receipt.admission_sequence))
                .transpose()?
                .flatten()
                .ok_or(StoreError::ReceiptConflict)?,
        };
        match (known, self.batch_receipt(&name)?) {
            (None, None) => self.write_receipt(batch, (receipt, Some(name))),
            (Some(known), _) if known == name => Ok(()),
            (_, Some(_)) | (Some(_), _) => Err(StoreError::ReceiptConflict),
        }
    }

    pub(crate) fn receipt_for_batch(&self, batch: &Batch) -> Result<MutationStatus> {
        let name = BatchName {
            graph: hash_term(&EncodedTerm::from_named_node(&batch.graph.0)).0,
            actor: batch.actor,
            counter: batch.counter,
        };
        let found = self.batch_receipt(&name)?.map(Box::new);
        Ok(found.map_or(MutationStatus::Unknown, MutationStatus::Known))
    }

    /// Stage the Prepared to Applied transition in the source mutation batch.
    pub(crate) fn stage_receipt_update(
        &self,
        batch: &mut WriteBatch,
        receipt: &MutationReceipt,
    ) -> Result<()> {
        let previous = self
            .mutation_receipt(&receipt.id)?
            .ok_or(StoreError::ReceiptConflict)?;
        let mut stored = receipt.clone();
        if stored.admission_sequence == 0 {
            stored.admission_sequence = previous.admission_sequence;
        }
        if !same_request(&previous, receipt)
            || previous.source != SourceOutcome::Prepared
            || stored.admission_sequence != previous.admission_sequence
        {
            return Err(StoreError::ReceiptConflict);
        }
        let known = self.read_receipt(stored.admission_sequence)?;
        self.write_receipt(batch, (stored, known.and_then(|(_, name)| name)))
    }

    /// Compare-fenced update for post-commit persistence and repair settlement.
    pub(crate) fn update_receipt(&self, receipt: &MutationReceipt) -> Result<MutationReceipt> {
        let _guard = self.receipt_guard(&receipt.id);
        let previous = self
            .mutation_receipt(&receipt.id)?
            .ok_or(StoreError::ReceiptConflict)?;
        let mut stored = receipt.clone();
        if stored.admission_sequence == 0 {
            stored.admission_sequence = previous.admission_sequence;
        }
        if !same_request(&previous, receipt)
            || previous.source_version != receipt.source_version
            || previous.admission_sequence != stored.admission_sequence
        {
            return Err(StoreError::ReceiptConflict);
        }
        // An update prepared before a sync does not take back what the sync reached.
        if stored.persistence == crate::sync::PersistenceOutcome::Pending {
            stored.persistence = previous.persistence;
        }
        self.replace_receipt(stored)
    }

    /// Lets nobody find a receipt any more, as after enough later ones. Test-only.
    #[cfg(all(test, feature = "shacl-core"))]
    pub(crate) fn expire_receipt(&self, id: &MutationId) {
        self.receipt_names().ids.remove(id);
    }

    /// Commits a receipt in place of its earlier state, whose guard the caller has.
    fn replace_receipt(&self, receipt: MutationReceipt) -> Result<MutationReceipt> {
        let known = self.read_receipt(receipt.admission_sequence)?;
        // The commit reaches a new persistence before anybody can read of it.
        let earlier = known.as_ref().map(|(earlier, _)| earlier.persistence);
        let advanced = earlier != Some(receipt.persistence);
        let durability = self.stated_durability(advanced.then_some(&receipt));
        let mut batch = self.new_batch().durability(durability);
        let name = known.and_then(|(_, name)| name);
        self.write_receipt(&mut batch, (receipt.clone(), name))?;
        self.commit(batch)?;
        #[cfg(test)]
        self.receipt_persists
            .fetch_add(u64::from(advanced), Ordering::Relaxed);
        Ok(receipt)
    }

    fn write_receipt(
        &self,
        batch: &mut WriteBatch,
        stored: (MutationReceipt, Option<BatchName>),
    ) -> Result<()> {
        #[cfg(test)]
        self.receipt_writes.fetch_add(1, Ordering::Relaxed);
        let sequence = stored.0.admission_sequence;
        batch.insert(&self.receipts, slot_key(sequence), encode(&stored)?);
        batch.pending_receipts.push(stored);
        Ok(())
    }

    /// The receipt with this number, unless a later one has its slot.
    fn read_receipt(&self, sequence: u64) -> Result<Option<(MutationReceipt, Option<BatchName>)>> {
        let row = self.receipts.get(slot_key(sequence))?;
        let stored = row.map(|row| decode(&row)).transpose()?;
        Ok(stored.filter(|(receipt, _)| receipt.admission_sequence == sequence))
    }

    /// The receipt of an event. The names may be newer than what a change sees, so its row
    /// decides, and a change that does not see it yet conflicts with the one that wrote it.
    fn batch_receipt(&self, name: &BatchName) -> Result<Option<MutationReceipt>> {
        let sequence = match self.staged_receipt(|staged| staged.batch == Some(*name)) {
            Some(staged) => Some(staged.sequence),
            None => self.receipt_names().batches.get(name).copied(),
        };
        let found = sequence.map(|sequence| self.read_receipt(sequence));
        let found = found.transpose()?.flatten();
        Ok(found
            .filter(|(_, known)| *known == Some(*name))
            .map(|(receipt, _)| receipt))
    }

    /// Highest search token that a receipt of an earlier release states.
    pub(super) fn receipt_token(&self) -> Result<Option<u64>> {
        let mut highest = None;
        for row in self.receipts.iter() {
            highest = highest.max(decode(&row.value()?)?.0.search_token);
        }
        Ok(highest)
    }

    /// Reads the names of all stored receipts, after those of an earlier release were converted.
    pub(super) fn restore_receipts(&self, prefix: &str) -> Result<()> {
        self.convert_receipts(prefix)?;
        let mut names = Vec::new();
        for row in self.receipts.iter() {
            names.push(name_of(&decode(&row.value()?)?));
        }
        let highest = names.iter().map(|name| name.sequence).max();
        let next = highest.unwrap_or(0).saturating_add(1);
        self.receipt_next.store(next, Ordering::SeqCst);
        self.publish_receipts(names);
        Ok(())
    }

    fn convert_receipts(&self, prefix: &str) -> Result<()> {
        let open = |name: &str| {
            let name = format!("{prefix}{name}");
            match self.db.keyspace_exists(&name)? {
                true => self
                    .db
                    .keyspace(&name, KeyspaceOptions::default())
                    .map(Some),
                false => Ok(None),
            }
        };
        let (Some(earlier), order) = (open(EARLIER_RECEIPTS)?, open(EARLIER_ORDER)?) else {
            return Ok(());
        };
        let mut receipts = Vec::new();
        let mut names = HashMap::new();
        for row in earlier.iter() {
            let (key, value) = row.into_inner()?;
            match key.len() {
                32 => receipts.push(postcard::from_bytes::<MutationReceipt>(&value)?),
                58 => {
                    let (id, _): (MutationId, u64) = postcard::from_bytes(&value)?;
                    names.insert(id, earlier_name(&key));
                }
                _ => {}
            }
        }
        if receipts.is_empty() {
            return Ok(());
        }
        // Of two with the same slot the later one stays.
        receipts.sort_unstable_by_key(|receipt| receipt.admission_sequence);
        let mut batch = self.new_batch();
        for receipt in receipts {
            let name = names.remove(&receipt.id).flatten();
            self.write_receipt(&mut batch, (receipt, name))?;
        }
        self.commit(batch)?;
        self.db.sync(self.persist_mode)?;
        earlier.clear()?;
        if let Some(order) = order {
            order.clear()?;
        }
        Ok(())
    }

    /// Adds the receipts of a change in doubt that turned out to be committed.
    pub(super) fn recover_receipts(&self, names: &[ReceiptName]) -> Result<()> {
        for name in names {
            if let Some(stored) = self.read_receipt(name.sequence)?
                && stored.0.id == name.id
            {
                self.publish_receipts(vec![name_of(&stored)]);
            }
        }
        Ok(())
    }
}

/// Writes a receipt unless a later one has its slot already, which makes it an expired one.
pub(super) fn write_slot(
    tx: &mut WriteTransaction,
    (space, key, value): (&Keyspace, ByteView, ByteView),
) -> commonstorage::Result<()> {
    let sequence = |row: &ByteView| row.first_chunk::<8>().copied();
    let stored = tx.get(space, &key)?;
    if stored.is_none_or(|stored| sequence(&stored) <= sequence(&value)) {
        tx.insert(space, key, value);
    }
    Ok(())
}

pub(super) fn name_of((receipt, batch): &(MutationReceipt, Option<BatchName>)) -> ReceiptName {
    ReceiptName {
        sequence: receipt.admission_sequence,
        id: receipt.id,
        batch: *batch,
    }
}

/// Whether two receipts are for the same request, whatever became of it since.
fn same_request(left: &MutationReceipt, right: &MutationReceipt) -> bool {
    left.graph == right.graph
        && left.request_digest == right.request_digest
        && left.event_id == right.event_id
        && left.topic == right.topic
        && left.topic_epoch == right.topic_epoch
        && left.topic_genesis == right.topic_genesis
        && left.publish_after == right.publish_after
        && left.repair_graphs == right.repair_graphs
}

fn slot_key(sequence: u64) -> [u8; 2] {
    ((sequence % RECEIPT_SLOTS) as u16).to_be_bytes()
}

/// The number comes first, so that two receipts are compared without reading them.
fn encode(stored: &(MutationReceipt, Option<BatchName>)) -> Result<Vec<u8>> {
    let number = stored.0.admission_sequence.to_be_bytes().to_vec();
    Ok(postcard::to_extend(stored, number)?)
}

fn decode(row: &[u8]) -> Result<(MutationReceipt, Option<BatchName>)> {
    let stored = row.get(8..).ok_or(StoreError::InvalidEncoding {
        context: "mutation receipt",
        message: "the row has no number".to_owned(),
    })?;
    Ok(postcard::from_bytes(stored)?)
}

/// The event in a key of an earlier release: two bytes, the graph, the actor and its counter.
fn earlier_name(key: &[u8]) -> Option<BatchName> {
    Some(BatchName {
        graph: u128::from_be_bytes(key.get(2..18)?.try_into().ok()?),
        actor: ActorId::from_bytes(key.get(18..50)?.try_into().ok()?),
        counter: u64::from_be_bytes(key.get(50..58)?.try_into().ok()?),
    })
}
