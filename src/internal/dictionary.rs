//! Terms with their text and the ids that the query index gave them, one row each. The text of a
//! new term waits in the queue of the index, and in memory, until the index writes that row.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, PoisonError, RwLock};

use commonstorage::{ByteView, Error, ErrorKind, Readable, Result, WriteTransaction};

use super::TermId;
use super::graph_rows::{Input, put_number};

/// First byte of a row with ids. Rows without it are only the text, which never begins so.
const ROW_MARK: u8 = 1;

/// What a keyspace shows of the rows of the dictionary.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Face {
    Text,
    /// The ids of one of the two places of the index.
    Ids(usize),
}

/// A row of the dictionary.
#[derive(Clone, Default)]
pub(super) struct TermRow {
    ids: [Option<u64>; 2],
    text: ByteView,
}

/// What changes give the row of a term, with `Some(None)` for an id that is removed.
#[derive(Default)]
pub(super) struct TermChange {
    text: Option<ByteView>,
    ids: [Option<Option<u64>>; 2],
}

pub(super) type TermChanges = BTreeMap<ByteView, TermChange>;

/// The key of a row in the queue of the index.
pub(super) type RowKey = [u8; 25];

/// Texts of terms whose rows are not written yet.
pub(super) struct WaitingTexts {
    waiting: RwLock<Waiting>,
    /// Holds the queue, which tells whether a change that brought a text is committed.
    queue: commonstorage::Keyspace,
}

#[derive(Default)]
struct Waiting {
    texts: HashMap<TermId, WaitingText>,
    /// The terms that each row of the queue brings along.
    rows: HashMap<RowKey, Vec<TermId>>,
}

struct WaitingText {
    text: Arc<str>,
    rows: Vec<RowKey>,
    /// Whether one of the rows is known to be committed, so that others can rely on the text.
    committed: bool,
}

impl TermRow {
    pub(super) fn open(bytes: ByteView) -> Result<Self> {
        if bytes.first() != Some(&ROW_MARK) {
            let ids = [None; 2];
            return Ok(Self { ids, text: bytes });
        }
        let mut input = Input::new(&bytes, 1);
        let mut ids = [None; 2];
        for id in &mut ids {
            *id = input.number().ok_or_else(damaged)?.checked_sub(1);
        }
        let text = bytes.slice(input.at..);
        Ok(Self { ids, text })
    }

    /// What `face` shows of the row.
    pub(super) fn show(self, face: Face) -> Option<ByteView> {
        match face {
            Face::Text => Some(self.text).filter(|text| !text.is_empty()),
            Face::Ids(place) => Some(self.ids[place]?.to_be_bytes().into()),
        }
    }

    fn encode(&self) -> Vec<u8> {
        if self.ids == [None; 2] {
            return self.text.to_vec();
        }
        let mut bytes = Vec::with_capacity(self.text.len() + 12);
        bytes.push(ROW_MARK);
        for id in self.ids {
            put_number(&mut bytes, id.map_or(0, |id| id + 1));
        }
        bytes.extend(&*self.text);
        bytes
    }
}

impl TermChange {
    /// Notes what a row of the keyspace with this `face` gets.
    pub(super) fn note(&mut self, face: Face, value: Option<ByteView>) -> Result<()> {
        match (face, value) {
            (Face::Text, Some(text)) => self.text = Some(text),
            (Face::Text, None) => return Err(misshapen()),
            (Face::Ids(place), value) => {
                let id = value.map(|value| match <[u8; 8]>::try_from(&*value) {
                    Ok(id) => Ok(u64::from_be_bytes(id)),
                    Err(_) => Err(misshapen()),
                });
                self.ids[place] = Some(id.transpose()?);
            }
        }
        Ok(())
    }
}

impl WaitingTexts {
    pub(super) fn new(queue: commonstorage::Keyspace) -> Self {
        let waiting = RwLock::default();
        Self { waiting, queue }
    }

    fn read<T>(&self, look: impl FnOnce(&Waiting) -> T) -> T {
        look(&self.waiting.read().unwrap_or_else(PoisonError::into_inner))
    }

    fn write(&self, change: impl FnOnce(&mut Waiting)) {
        change(&mut self.waiting.write().unwrap_or_else(PoisonError::into_inner));
    }

    pub(super) fn text(&self, id: TermId) -> Option<Arc<str>> {
        self.read(|waiting| Some(Arc::clone(&waiting.texts.get(&id)?.text)))
    }

    /// The text of a term if a commit brought it along.
    pub(super) fn committed(&self, id: TermId) -> Result<Option<Arc<str>>> {
        let known = self.read(|waiting| {
            let known = waiting.texts.get(&id)?;
            let rows = if known.committed {
                &[][..]
            } else {
                &known.rows
            };
            Some((Arc::clone(&known.text), rows.to_vec()))
        });
        let Some((text, rows)) = known else {
            return Ok(None);
        };
        if rows.is_empty() {
            return Ok(Some(text));
        }
        for row in rows {
            if self.queue.contains_key(row)? {
                self.write(|waiting| {
                    if let Some(known) = waiting.texts.get_mut(&id) {
                        known.committed = true;
                    }
                });
                return Ok(Some(text));
            }
        }
        Ok(None)
    }

    /// Keeps the texts that a row of the queue brings along, before it is committed.
    pub(super) fn add(&self, row: RowKey, terms: Vec<(TermId, Arc<str>)>) {
        if terms.is_empty() {
            return;
        }
        self.write(|waiting| {
            let ids = terms.into_iter().map(|(id, text)| {
                let known = waiting.texts.entry(id).or_insert(WaitingText {
                    text,
                    rows: Vec::new(),
                    committed: false,
                });
                known.rows.push(row);
                id
            });
            let ids = ids.collect();
            waiting.rows.insert(row, ids);
        });
    }

    /// Forgets rows of the queue that are settled, or that no commit wrote.
    pub(super) fn close(&self, rows: impl Iterator<Item = RowKey>) {
        self.write(|waiting| {
            for row in rows {
                for id in waiting.rows.remove(&row).into_iter().flatten() {
                    if let Some(known) = waiting.texts.get_mut(&id) {
                        known.rows.retain(|other| *other != row);
                        if known.rows.is_empty() {
                            waiting.texts.remove(&id);
                        }
                    }
                }
            }
        });
    }

    #[cfg(test)]
    pub(super) fn count(&self) -> usize {
        self.read(|waiting| waiting.texts.len().max(waiting.rows.len()))
    }
}

/// Writes the changes of terms into their rows. An id that others write meanwhile is a conflict.
pub(super) fn write_terms(
    tx: &mut WriteTransaction,
    space: &commonstorage::Keyspace,
    changes: TermChanges,
) -> Result<()> {
    for (key, change) in changes {
        let stored = tx.get(space, &key)?.map(TermRow::open).transpose()?;
        let mut row = stored.unwrap_or_default();
        // The text of a term never changes, and its hash is its key.
        if row.text.is_empty() {
            row.text = change.text.unwrap_or_default();
        }
        for (id, change) in row.ids.iter_mut().zip(change.ids) {
            *id = change.unwrap_or(*id);
        }
        match row.text.is_empty() && row.ids == [None; 2] {
            true => tx.remove(space, key),
            false => tx.insert(space, key, row.encode()),
        }
    }
    Ok(())
}

fn misshapen() -> Error {
    Error::new(ErrorKind::Invalid, "a row does not fit the dictionary")
}

fn damaged() -> Error {
    Error::new(ErrorKind::Damaged, "a row of the dictionary is damaged")
}
