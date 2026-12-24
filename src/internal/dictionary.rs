//! Terms with their text and the ids that the query index gave them, one row each. The text of a
//! new term waits in the queue of the index, and in memory, until the index writes that row.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::collections::{BTreeMap, HashMap};
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::{Arc, PoisonError, RwLock};

use commonstorage::{ByteView, Database, Error, ErrorKind, Readable, Result, WriteTransaction};

use super::TermId;
use super::single_row::{Input, put_number};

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
    /// Whether the owner of the index saw that the term has no row.
    pub(super) is_new: bool,
}

/// What the dictionary has of a term: its id in one place of the index, and if it has a row.
#[derive(Clone, Copy)]
pub(super) struct KnownTerm {
    pub(super) id: Option<u64>,
    pub(super) has_row: bool,
}

pub(super) type TermChanges = BTreeMap<TermId, TermChange>;

/// Something for each of many terms.
pub(super) type TermMap<V> = HashMap<TermId, V, BuildHasherDefault<TermHash>>;

/// Takes a part of a term as its hash, since a term is the hash of its text already.
#[derive(Default)]
pub(super) struct TermHash(u64);

/// The key of a row in the queue of the index.
pub(super) type RowKey = [u8; 25];

/// Texts of terms whose rows are not written yet.
pub(super) struct WaitingTexts {
    waiting: RwLock<Waiting>,
    database: Database,
    /// Holds the queue, which tells whether a change that brought a text is committed.
    queue: commonstorage::Keyspace,
}

#[derive(Default)]
struct Waiting {
    texts: TermMap<WaitingText>,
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

    /// The text in the bytes of a row.
    #[inline]
    pub(super) fn text_in(bytes: &[u8]) -> Result<&[u8]> {
        if bytes.first() != Some(&ROW_MARK) {
            return Ok(bytes);
        }
        let mut input = Input::new(bytes, 1);
        for _ in 0..2 {
            input.number().ok_or_else(damaged)?;
        }
        Ok(&bytes[input.at..])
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

impl Hasher for TermHash {
    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 = self.0.rotate_left(8) ^ u64::from(*byte);
        }
    }

    fn write_u128(&mut self, term: u128) {
        self.0 = term as u64;
    }

    fn finish(&self) -> u64 {
        self.0
    }
}

impl KnownTerm {
    pub(super) fn of_row(row: Option<ByteView>, place: usize) -> Result<Self> {
        let has_row = row.is_some();
        let row = row.map(TermRow::open).transpose()?;
        let id = row.and_then(|row| row.ids[place]);
        Ok(Self { id, has_row })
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

    /// The bytes of a row after the change, unless nothing is left of it.
    fn apply(&self, mut row: TermRow) -> Option<Vec<u8>> {
        // The text of a term never changes, and its hash is its key.
        if row.text.is_empty() {
            row.text = self.text.clone().unwrap_or_default();
        }
        for (id, change) in row.ids.iter_mut().zip(self.ids) {
            *id = change.unwrap_or(*id);
        }
        let is_empty = row.text.is_empty() && row.ids == [None; 2];
        (!is_empty).then(|| row.encode())
    }
}

impl WaitingTexts {
    pub(super) fn new(database: Database, queue: commonstorage::Keyspace) -> Self {
        Self {
            waiting: RwLock::default(),
            database,
            queue,
        }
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

    /// The text of a term that is stored in `terms` or that a commit brought along.
    pub(super) fn committed(
        &self,
        terms: &commonstorage::Keyspace,
        id: TermId,
    ) -> Result<Option<ByteView>> {
        let known = self.read(|waiting| {
            let known = waiting.texts.get(&id)?;
            let rows = if known.committed {
                &[][..]
            } else {
                &known.rows
            };
            Some((ByteView::from(known.text.as_bytes()), rows.to_vec()))
        });
        let text = |row: Option<ByteView>| -> Result<Option<ByteView>> {
            Ok((row.map(TermRow::open).transpose()?).and_then(|row| row.show(Face::Text)))
        };
        let (waiting, rows) = match known {
            Some((text, rows)) if rows.is_empty() => return Ok(Some(text)),
            Some(known) => known,
            // The index forgets a text only after the commit that wrote its row.
            None => return text(terms.get(id.to_be_bytes())?),
        };
        // The index may be writing the row now. Only one state tells whether it has replaced the
        // row of the queue, since two reads can see a part of its commit.
        let state = self.database.snapshot();
        for row in rows {
            if state.contains_key(&self.queue, row)? {
                self.write(|waiting| {
                    if let Some(known) = waiting.texts.get_mut(&id) {
                        known.committed = true;
                    }
                });
                return Ok(Some(waiting));
            }
        }
        text(state.get(terms, id.to_be_bytes())?)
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
    changes: &TermChanges,
) -> Result<()> {
    for (term, change) in changes {
        let key = term.to_be_bytes();
        // Others can only have given it the same text since. Ids come from the owner of the index,
        // and a build of a new one knows no term without a row.
        let stored = match change.is_new && change.text.is_some() {
            true => None,
            false => tx.get(space, key)?.map(TermRow::open).transpose()?,
        };
        match change.apply(stored.unwrap_or_default()) {
            Some(row) => tx.insert(space, key, row),
            None => tx.remove(space, key),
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

#[cfg(test)]
mod tests {
    use std::sync::Barrier;

    use commonstorage::{DatabaseKind, KeyspaceOptions};

    use super::*;
    use crate::commit_tests::{answers, insert, stop_search};
    use crate::shared_tests::{each_database, open_database, open_node};
    use crate::store::{GraphStore, hash_term};
    use crate::{CraqleNode, EncodedTerm, GraphId, QuadWrite, StagedChange};

    fn graph(name: &str) -> GraphId {
        GraphId::new(&format!("urn:test:{name}"))
    }

    /// Stages one quad with a predicate and an object that all graphs share.
    fn stage(change: &mut StagedChange, tx: &mut WriteTransaction, graph: &GraphId) {
        let write = QuadWrite {
            graph,
            changes: vec![insert(graph, ["urn:s", "urn:shared", "\"shared text\""])],
            durability: crate::CraqleRequestDurability::WalAlreadyDurable,
            actor: None,
        };
        let mut writer = change.stage(tx);
        writer
            .apply_changes(&crate::AllowAllAuthorizer, write)
            .unwrap();
    }

    fn assert_readable(node: &CraqleNode, graph: &GraphId) {
        let quads = node.graph_snapshot(graph).unwrap().quads;
        assert_eq!(quads[0].object.0, "\"shared text\"");
        let sparql = format!("SELECT ?o WHERE {{ GRAPH <{graph}> {{ ?s <urn:shared> ?o }} }}");
        let found = answers(node, &sparql);
        assert!(found[0].contains("shared text"), "{found:?}");
    }

    fn row_of(store: &GraphStore, text: &str) -> Option<TermRow> {
        let key = hash_term(&EncodedTerm(text.to_owned())).to_be_bytes();
        let row = store.terms.committed().get(key).unwrap();
        row.map(|row| TermRow::open(row).unwrap())
    }

    /// A term reads the same before and after the index wrote its row, also after a hard stop in
    /// between. The row then holds the text and the id.
    #[test]
    fn texts_await_index() {
        each_database(|folder, kind| {
            let graph = graph("waits");
            {
                let database = open_database(folder, kind);
                let node = open_node(&database, "graphs/").unwrap();
                node.store.pause_index_worker(true);
                stop_search(&node);
                let mut change = node.begin_change([graph.clone()]).unwrap();
                let mut tx = database.transaction().unwrap();
                stage(&mut change, &mut tx, &graph);
                tx.commit().unwrap();
                let quads = node.graph_snapshot(&graph).unwrap().quads;
                assert_eq!(quads[0].object.0, "\"shared text\"");
                assert!(row_of(&node.store, "\"shared text\"").is_none());
                // Nobody publishes the change, as if the process ended here.
                drop(change);
            }
            let database = open_database(folder, kind);
            let node = open_node(&database, "graphs/").unwrap();
            assert_readable(&node, &graph);
            let row = row_of(&node.store, "\"shared text\"").unwrap();
            assert_eq!(&*row.text, b"\"shared text\"");
            assert!(row.ids[0].is_some());
            node.wait_query_index().unwrap();
            assert_eq!(node.store.follower.texts.count(), 0);
        });
    }

    /// A term is known from its commit on, also while others see a part of the commit that takes
    /// its text out of the queue and writes its row.
    #[test]
    fn terms_stay_known() {
        each_database(|folder, kind| {
            let database = open_database(folder, kind);
            let space = |name| database.keyspace(name, KeyspaceOptions::default());
            let [terms, queue] = ["known", "waits"].map(|name| space(name).unwrap());
            let texts = WaitingTexts::new(database.clone(), queue.clone());
            for round in 0..8 {
                let row = [round; 25];
                let first = u128::from(round) * 2_000;
                let ids: Vec<_> = (first..first + 2_000).map(TermId).collect();
                let brought = ids.iter().map(|id| (*id, Arc::from("text")));
                texts.add(row, brought.collect());
                queue.insert(row, []).unwrap();
                let mut pass = database.batch();
                pass.remove(&queue, row);
                for id in &ids {
                    pass.insert(&terms, id.to_be_bytes(), "text");
                }
                let start = Barrier::new(2);
                std::thread::scope(|scope| {
                    scope.spawn(|| {
                        start.wait();
                        pass.commit().unwrap();
                        texts.close([row].into_iter());
                    });
                    start.wait();
                    // The last row is written last, and only the first look asks the queue.
                    for id in ids.iter().rev() {
                        let known = texts.committed(&terms, *id).unwrap();
                        assert!(known.is_some(), "a term was lost for a moment");
                    }
                });
            }
        });
    }

    /// A change never relies on the text of another one that may still be taken back.
    #[test]
    fn taken_back_texts() {
        each_database(|folder, kind| {
            let [dropped, kept] = ["dropped", "kept"].map(graph);
            {
                let database = open_database(folder, kind);
                let node = open_node(&database, "graphs/").unwrap();
                node.store.pause_index_worker(true);
                stop_search(&node);
                let mut first = node.begin_change([dropped.clone()]).unwrap();
                let mut tx = database.transaction().unwrap();
                stage(&mut first, &mut tx, &dropped);
                // Others can read what is staged, but no cache may take it for a stored term.
                let term = EncodedTerm("\"shared text\"".to_owned());
                assert_eq!(node.store.decode_term(hash_term(&term)).unwrap(), term);
                let mut second = node.begin_change([kept.clone()]).unwrap();
                let mut later = database.transaction().unwrap();
                stage(&mut second, &mut later, &kept);
                drop((first, tx));
                later.commit().unwrap();
                let _ = second.publish();
                assert_readable(&node, &kept);
            }
            let database = open_database(folder, kind);
            let node = open_node(&database, "graphs/").unwrap();
            assert_readable(&node, &kept);
            assert!(!node.contains_graph(&dropped).unwrap());
        });
    }

    /// A rebuild of the index gives terms new ids and takes the old ones away, but never a text.
    #[test]
    fn rebuild_keeps_texts() {
        let folder = tempfile::tempdir().unwrap();
        let database = open_database(folder.path(), DatabaseKind::default());
        let node = open_node(&database, "graphs/").unwrap();
        let graph = graph("rebuilt");
        let mut change = node.begin_change([graph.clone()]).unwrap();
        let mut tx = database.transaction().unwrap();
        stage(&mut change, &mut tx, &graph);
        tx.commit().unwrap();
        let _ = change.publish();
        for place in [1, 0, 1] {
            node.rebuild_query_indexes().unwrap();
            assert_readable(&node, &graph);
            let row = row_of(&node.store, "\"shared text\"").unwrap();
            assert!(row.ids[place].is_some() && row.ids[1 - place].is_none());
            assert!(node.verify_query_indexes(true).unwrap().valid);
        }
    }

    /// Rows are read as they were written, and those of earlier releases are only a text.
    #[test]
    fn rows_round_trip() {
        for ids in [
            [None, None],
            [Some(0), None],
            [Some(300), Some(u64::MAX - 1)],
        ] {
            let text = ByteView::from(&b"<urn:s>"[..]);
            let bytes = TermRow { ids, text }.encode();
            let row = TermRow::open(bytes.clone().into()).unwrap();
            assert_eq!((row.ids, &*row.text), (ids, &b"<urn:s>"[..]));
            assert_eq!(bytes == b"<urn:s>", ids == [None, None]);
        }
        assert!(TermRow::open(vec![ROW_MARK, 0x80].into()).is_err());
    }
}
