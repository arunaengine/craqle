//! Names of ids and counters of the query index in pages, which one read finds without a search.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::collections::BTreeMap;
use std::ops::Bound;

use commonstorage::{ByteView, Error, ErrorKind, Readable, Result, WriteTransaction};

use super::single_row::{Bounds, Input, Pair, put_number};
use super::{QV_GP_TAG, QV_GPO_TAG, QV_GRAPH_TAG, QV_PO_TAG, QV_PREDICATE_TAG, QV_VERSION_TAG};

/// Ids are dense numbers, so the page of an id is its number without the last bits.
const PAGE_NAMES: usize = 64;
const NAME_BYTES: usize = 16;
/// No term has this hash. It marks an id without a term.
const NO_NAME: [u8; NAME_BYTES] = [0; NAME_BYTES];

/// New terms of ids, with `None` for an id that is removed.
pub(super) type NameChanges = BTreeMap<u64, Option<[u8; NAME_BYTES]>>;

/// The ids of a range and their terms.
pub(super) struct NameRows {
    pages: commonstorage::Rows,
    bounds: Bounds,
    page: Option<(u64, ByteView)>,
    next: usize,
}

/// The page of an id and its place there.
fn place_of(id: u64) -> (u64, usize) {
    let size = PAGE_NAMES as u64;
    (id / size, (id % size) as usize)
}

/// The key of the page that holds an id.
pub(super) fn page_key(key: &[u8]) -> Option<[u8; 8]> {
    Some(place_of(id_of(key)?).0.to_be_bytes())
}

pub(super) fn id_of(key: &[u8]) -> Option<u64> {
    Some(u64::from_be_bytes(key.try_into().ok()?))
}

/// The term of the id `key` in its page.
pub(super) fn name_in(page: &ByteView, key: &[u8]) -> Option<ByteView> {
    let (_, place) = place_of(id_of(key)?);
    let start = place * NAME_BYTES;
    let name = page.get(start..start + NAME_BYTES)?;
    (name != NO_NAME).then(|| name.into())
}

impl NameRows {
    /// Reads `pages`, which are all pages that can hold ids within the bounds.
    pub(super) fn new(pages: commonstorage::Rows, bounds: Bounds) -> Self {
        Self {
            pages,
            bounds,
            page: None,
            next: 0,
        }
    }

    pub(super) fn next_pair(&mut self) -> Result<Option<Pair>> {
        loop {
            let Some((number, names)) = &self.page else {
                let Some(row) = self.pages.next() else {
                    return Ok(None);
                };
                let (key, names) = row.into_inner()?;
                if !names.len().is_multiple_of(NAME_BYTES) {
                    return Err(damaged());
                }
                self.page = Some((id_of(&key).ok_or_else(damaged)?, names));
                self.next = 0;
                continue;
            };
            if self.next * NAME_BYTES >= names.len() {
                self.page = None;
                continue;
            }
            let id = number * PAGE_NAMES as u64 + self.next as u64;
            self.next += 1;
            let key = ByteView::from(id.to_be_bytes());
            if self.bounds.is_behind(&key) {
                return Ok(None);
            }
            match name_in(names, &key).filter(|_| !self.bounds.is_before(&key)) {
                Some(name) => return Ok(Some((key, name))),
                None => continue,
            }
        }
    }
}

/// New values of counters by their keys, with `None` for one that is removed.
pub(super) type CountChanges = BTreeMap<ByteView, Option<u64>>;

/// Splits the key of a counter into the key of its page and its place there. All counters whose
/// keys differ in the last byte alone share a page.
pub(super) fn count_place(key: &[u8]) -> Option<(&[u8], u8)> {
    (key.len() == count_size(*key.first()?)?).then(|| (&key[..key.len() - 1], key[key.len() - 1]))
}

/// How long the key of a counter with this tag is, if there are counters with it.
pub(super) fn count_size(tag: u8) -> Option<usize> {
    match tag {
        QV_GRAPH_TAG | QV_PREDICATE_TAG | QV_VERSION_TAG => Some(1 + 8),
        QV_GP_TAG | QV_PO_TAG => Some(1 + 2 * 8),
        QV_GPO_TAG => Some(1 + 3 * 8),
        _ => None,
    }
}

/// The counters of a page: how many less one, then their places, then their values.
struct CountPage<'a> {
    places: &'a [u8],
    values: Input<'a>,
}

impl<'a> CountPage<'a> {
    fn open(bytes: &'a [u8]) -> Result<Self> {
        let mut values = Input::new(bytes, 0);
        let count = values.take(1).map(|count| usize::from(count[0]) + 1);
        let places = count.and_then(|count| values.take(count));
        let places = places.ok_or_else(damaged)?;
        Ok(Self { places, values })
    }

    /// The value at the first of the places that are left.
    fn next_value(&mut self) -> Result<u64> {
        self.values.number().ok_or_else(damaged)
    }
}

/// The pages that can hold counters of a range. A bound that names a counter names its page.
pub(super) fn count_pages<'a>(
    (lower, upper): (Bound<&'a [u8]>, Bound<&'a [u8]>),
) -> (Bound<&'a [u8]>, Bound<&'a [u8]>) {
    let page = |key: &'a [u8]| {
        let size = key.first().and_then(|tag| count_size(*tag));
        &key[..size.map_or(key.len(), |size| key.len().min(size - 1))]
    };
    let lower = match lower {
        Bound::Included(key) | Bound::Excluded(key) if !key.is_empty() => {
            Bound::Included(page(key))
        }
        _ => Bound::Unbounded,
    };
    let upper = match upper {
        Bound::Included(key) | Bound::Excluded(key) => Bound::Included(key),
        Bound::Unbounded => Bound::Unbounded,
    };
    (lower, upper)
}

/// Whether the keys of a range all begin with a tag of counters, or none of them does. A range
/// over several tags may hold both.
pub(super) fn covers_counts(range: (Bound<&[u8]>, Bound<&[u8]>)) -> Option<bool> {
    single_tag(range).map(|tag| count_size(tag).is_some())
}

/// The first byte of all keys of a range, if they have only one.
pub(super) fn single_tag(range: (Bound<&[u8]>, Bound<&[u8]>)) -> Option<u8> {
    let (Bound::Included(lower) | Bound::Excluded(lower), Bound::Excluded(upper)) = range else {
        return None;
    };
    let (from, to) = (lower.first()?, upper.first()?);
    // The upper end may be the first key behind all that begin like the lower.
    let is_single = from == to || (from.checked_add(1) == Some(*to) && upper.len() == 1);
    is_single.then_some(*from)
}

/// The value of the counter at `place` in its page.
pub(super) fn count_in(page: &[u8], place: u8) -> Result<Option<ByteView>> {
    let mut page = CountPage::open(page)?;
    let Ok(before) = page.places.binary_search(&place) else {
        return Ok(None);
    };
    for _ in 0..before {
        page.next_value()?;
    }
    Ok(Some(page.next_value()?.to_be_bytes().into()))
}

fn counts_of(page: &[u8]) -> Result<BTreeMap<u8, u64>> {
    let mut page = CountPage::open(page)?;
    let places = page.places.iter();
    places
        .map(|place| Ok((*place, page.values.number().ok_or_else(damaged)?)))
        .collect()
}

/// The counters of a range.
pub(super) struct CountRows {
    pages: commonstorage::Rows,
    bounds: Bounds,
    page: std::vec::IntoIter<Pair>,
}

impl CountRows {
    /// Reads `pages`, which are all pages that can hold counters within the bounds.
    pub(super) fn new(pages: commonstorage::Rows, bounds: Bounds) -> Self {
        let page = Vec::new().into_iter();
        Self {
            pages,
            bounds,
            page,
        }
    }

    pub(super) fn next_pair(&mut self) -> Result<Option<Pair>> {
        loop {
            if let Some((key, value)) = self.page.next() {
                if self.bounds.is_before(&key) {
                    continue;
                }
                return Ok((!self.bounds.is_behind(&key)).then_some((key, value)));
            }
            let Some(row) = self.pages.next() else {
                return Ok(None);
            };
            let (start, page) = row.into_inner()?;
            let counts = counts_of(&page)?.into_iter().map(|(place, count)| {
                let key = ByteView::fused(&start, &[place]);
                (key, ByteView::from(count.to_be_bytes()))
            });
            self.page = counts.collect::<Vec<_>>().into_iter();
        }
    }
}

/// Writes sorted changes into the pages of their counters, as the only one who writes there.
pub(super) fn write_counts(
    tx: &mut WriteTransaction,
    space: &commonstorage::Keyspace,
    changes: impl IntoIterator<Item = (ByteView, Option<u64>)>,
) -> Result<()> {
    let mut changes = changes.into_iter().peekable();
    while let Some((key, _)) = changes.peek() {
        let start = ByteView::from(count_place(key).ok_or_else(damaged)?.0);
        let stored = tx.get(space, &start)?;
        let page = stored.as_ref().map(|page| counts_of(page)).transpose()?;
        let mut page = page.unwrap_or_default();
        while let Some((key, value)) = changes.next_if(|(key, _)| key[..key.len() - 1] == *start) {
            let place = key[key.len() - 1];
            match value {
                Some(value) => drop(page.insert(place, value)),
                None => drop(page.remove(&place)),
            }
        }
        let Some(last) = page.len().checked_sub(1) else {
            if stored.is_some() {
                tx.remove(space, start);
            }
            continue;
        };
        let mut bytes = Vec::with_capacity(1 + page.len() * 3);
        bytes.push(last as u8);
        bytes.extend(page.keys());
        page.values()
            .for_each(|value| put_number(&mut bytes, *value));
        tx.insert(space, start, bytes);
    }
    Ok(())
}

/// Writes sorted changes into the pages of their ids, as the only one who writes there.
pub(super) fn write_names(
    tx: &mut WriteTransaction,
    space: &commonstorage::Keyspace,
    changes: impl IntoIterator<Item = (u64, Option<[u8; NAME_BYTES]>)>,
) -> Result<()> {
    let mut changes = changes.into_iter().peekable();
    while let Some((id, _)) = changes.peek() {
        let (number, _) = place_of(*id);
        let key = number.to_be_bytes();
        let stored = tx.get(space, key)?;
        let mut page = stored.as_ref().map_or(Vec::new(), |page| page.to_vec());
        while let Some((id, name)) = changes.next_if(|(id, _)| place_of(*id).0 == number) {
            let start = place_of(id).1 * NAME_BYTES;
            if page.len() < start + NAME_BYTES {
                page.resize(start + NAME_BYTES, 0);
            }
            page[start..start + NAME_BYTES].copy_from_slice(&name.unwrap_or(NO_NAME));
        }
        while page.ends_with(&NO_NAME) {
            page.truncate(page.len() - NAME_BYTES);
        }
        match page.is_empty() {
            true if stored.is_none() => {}
            true => tx.remove(space, key),
            false => tx.insert(space, key, page),
        }
    }
    Ok(())
}

fn damaged() -> Error {
    Error::new(ErrorKind::Damaged, "a page of the query index is damaged")
}

#[cfg(test)]
mod tests {
    use commonstorage::{Database, KeyspaceOptions};

    use super::*;
    use crate::commit_tests::Choices;

    /// Pages behave like a sorted map, also where ids are missing or removed.
    #[test]
    fn pages_match_map() {
        let database = Database::memory();
        let space = database.keyspace("names", KeyspaceOptions::default());
        let space = space.unwrap();
        let mut choices = Choices(9);
        let mut expected = BTreeMap::new();
        for round in 0..60_u64 {
            let mut changes = NameChanges::new();
            for _ in 0..choices.below(90) {
                let id = match round > 45 {
                    true => expected.keys().next().copied().unwrap_or(0),
                    false => choices.below(700),
                };
                let name = (round <= 45 && choices.below(5) > 0)
                    .then(|| (u128::from(choices.below(u64::MAX)) + 1).to_be_bytes());
                changes.insert(id, name);
                match name {
                    Some(name) => drop(expected.insert(id, name)),
                    None => drop(expected.remove(&id)),
                }
            }
            let mut tx = database.transaction().unwrap();
            write_names(&mut tx, &space, changes).unwrap();
            tx.commit().unwrap();
            let from = choices.below(700);
            for lower in [0, from] {
                let bounds = Bounds::of((Bound::Included(&lower.to_be_bytes()), Bound::Unbounded));
                let mut rows = NameRows::new(space.iter(), bounds);
                let read = std::iter::from_fn(|| rows.next_pair().unwrap());
                let read: Vec<_> = read
                    .map(|(key, name)| (id_of(&key).unwrap(), name.to_vec()))
                    .collect();
                let some = expected.range(lower..);
                let some: Vec<_> = some.map(|(id, name)| (*id, name.to_vec())).collect();
                assert_eq!(read, some);
            }
            let key = from.to_be_bytes();
            let page = space.get(page_key(&key).unwrap()).unwrap();
            let name = page.and_then(|page| name_in(&page, &key));
            assert_eq!(name.as_deref(), expected.get(&from).map(|name| &name[..]));
        }
        assert!(expected.is_empty() && space.is_empty().unwrap());
    }
    /// Pages of counters behave like a sorted map too, for all kinds of keys and ranges.
    #[test]
    fn counts_match_map() {
        let database = Database::memory();
        let space = database.keyspace("counts", KeyspaceOptions::default());
        let space = space.unwrap();
        let mut choices = Choices(31);
        let mut expected = BTreeMap::<Vec<u8>, u64>::new();
        let key = |choices: &mut Choices| {
            let tags = [QV_GRAPH_TAG, QV_PO_TAG, QV_GPO_TAG, QV_VERSION_TAG];
            let tag = tags[choices.below(4) as usize];
            let mut key = vec![tag];
            while key.len() < count_size(tag).unwrap() {
                key.extend(choices.below(600).to_be_bytes());
            }
            key
        };
        for round in 0..60 {
            let mut changes = CountChanges::new();
            let count = if round > 40 { 700 } else { choices.below(300) };
            for _ in 0..count {
                let known = expected.keys().next().cloned().filter(|_| round > 40);
                let key = known.unwrap_or_else(|| key(&mut choices));
                let size = choices.below(60);
                let value = (round <= 40).then(|| choices.below(1 << size));
                match value {
                    Some(value) => drop(expected.insert(key.clone(), value)),
                    None => drop(expected.remove(&key)),
                }
                changes.insert(key.into(), value);
            }
            let mut tx = database.transaction().unwrap();
            write_counts(&mut tx, &space, changes).unwrap();
            tx.commit().unwrap();
            for _ in 0..6 {
                let mut ends = [(); 2].map(|()| key(&mut choices));
                let cut = choices.below(27) as usize;
                ends[0].truncate(cut);
                let (lower, upper) = (Bound::Included(&ends[0][..]), Bound::Excluded(&ends[1][..]));
                let pages = space.range::<&[u8], _>(count_pages((lower, upper)));
                let mut rows = CountRows::new(pages, Bounds::of((lower, upper)));
                let read = std::iter::from_fn(|| rows.next_pair().unwrap());
                let read: Vec<_> = read.map(|(key, value)| (key.to_vec(), value)).collect();
                let within = |key: &&Vec<u8>| **key >= ends[0] && **key < ends[1];
                let some = expected.keys().filter(within).cloned();
                let some = some.map(|key| (key.clone(), expected[&key].to_be_bytes().into()));
                assert_eq!(read, some.collect::<Vec<_>>());
                let (start, place) = count_place(&ends[1]).unwrap();
                let page = space.get(start).unwrap();
                let value = page.and_then(|page| count_in(&page, place).unwrap());
                let known = expected.get(&ends[1]).map(|value| value.to_be_bytes());
                assert_eq!(value.as_deref(), known.as_ref().map(|value| &value[..]));
            }
        }
        assert!(expected.is_empty() && space.is_empty().unwrap());
    }
}
