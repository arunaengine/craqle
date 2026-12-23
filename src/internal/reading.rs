//! Rows of the store as the last commit or an open change shows them.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::ops::{Bound, RangeBounds};
use std::sync::Arc;

use commonstorage::{ByteView, Readable, Result, Rows, prefix_end};

use super::changes::Lent;

/// What the rows of a keyspace are.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Role {
    /// Texts of terms under their hash. A row is never changed or removed.
    Dictionary,
    Source,
    /// Made from the source by the upkeep alone, and never read by a change.
    Derived,
}

/// A keyspace of the store. Reads show the last commit, or in a view what its change sees.
#[derive(Clone)]
pub struct Keyspace {
    rows: commonstorage::Keyspace,
    role: Role,
    lent: Option<Arc<Lent>>,
}

/// The state of all keyspaces that a reader keeps.
#[derive(Clone)]
pub(crate) enum Snapshot {
    Committed(commonstorage::Snapshot),
    /// What a change sees, with the rows that it staged before.
    Within(Arc<Lent>),
}

impl Keyspace {
    pub(super) fn new(rows: commonstorage::Keyspace, role: Role) -> Self {
        let lent = None;
        Self { rows, role, lent }
    }

    /// The same rows as the change of `lent` sees them.
    pub(super) fn within(&self, lent: &Arc<Lent>) -> Self {
        Self {
            lent: Some(Arc::clone(lent)),
            ..self.clone()
        }
    }

    pub(super) fn role(&self) -> Role {
        self.role
    }

    pub(super) fn committed(&self) -> &commonstorage::Keyspace {
        &self.rows
    }

    #[inline]
    pub(crate) fn get<K: AsRef<[u8]>>(&self, key: K) -> Result<Option<ByteView>> {
        match &self.lent {
            None => self.rows.get(key),
            Some(lent) => lent.get(self, key.as_ref()),
        }
    }

    #[inline]
    pub(crate) fn contains_key<K: AsRef<[u8]>>(&self, key: K) -> Result<bool> {
        match &self.lent {
            None => self.rows.contains_key(key),
            Some(lent) => Ok(lent.get(self, key.as_ref())?.is_some()),
        }
    }

    pub(crate) fn range<K: AsRef<[u8]>, R: RangeBounds<K>>(&self, range: R) -> Rows {
        match &self.lent {
            None => self.rows.range(range),
            Some(lent) => lent.range(self, range),
        }
    }

    pub(crate) fn prefix<K: AsRef<[u8]>>(&self, prefix: K) -> Rows {
        with_prefix(prefix.as_ref(), |range| self.range::<&[u8], _>(range))
    }

    pub(crate) fn iter(&self) -> Rows {
        self.range::<&[u8], _>(..)
    }

    pub(crate) fn is_empty(&self) -> Result<bool> {
        self.iter().has_row().map(|found| !found)
    }
}

/// Upkeep of its files, and writes in commits of their own.
impl std::ops::Deref for Keyspace {
    type Target = commonstorage::Keyspace;

    fn deref(&self) -> &Self::Target {
        &self.rows
    }
}

impl AsRef<commonstorage::Keyspace> for Keyspace {
    fn as_ref(&self) -> &commonstorage::Keyspace {
        &self.rows
    }
}

impl From<commonstorage::Snapshot> for Snapshot {
    fn from(snapshot: commonstorage::Snapshot) -> Self {
        Self::Committed(snapshot)
    }
}

impl Snapshot {
    /// The sequence of the database when the snapshot was opened. A change has none, since the
    /// commit it will become is not there yet.
    pub(crate) fn sequence(&self) -> u64 {
        match self {
            Self::Committed(snapshot) => snapshot.sequence(),
            Self::Within(_) => 0,
        }
    }

    /// Whether this is what a change sees, for which no query index exists.
    pub(super) fn is_within(&self) -> bool {
        matches!(self, Self::Within(_))
    }

    #[inline]
    pub(crate) fn get<K: AsRef<[u8]>>(&self, space: &Keyspace, key: K) -> Result<Option<ByteView>> {
        match self {
            Self::Committed(snapshot) => snapshot.get(space, key),
            Self::Within(lent) => lent.get(space, key.as_ref()),
        }
    }

    pub(crate) fn get_many<K: AsRef<[u8]>>(
        &self,
        space: &Keyspace,
        keys: &[K],
    ) -> Result<Vec<Option<ByteView>>> {
        match self {
            Self::Committed(snapshot) => snapshot.get_many(space, keys),
            Self::Within(lent) => lent.get_many(space, keys),
        }
    }

    #[inline]
    pub(crate) fn contains_key<K: AsRef<[u8]>>(&self, space: &Keyspace, key: K) -> Result<bool> {
        match self {
            Self::Committed(snapshot) => snapshot.contains_key(space, key),
            Self::Within(lent) => Ok(lent.get(space, key.as_ref())?.is_some()),
        }
    }

    #[cfg(feature = "search")]
    #[inline]
    pub(crate) fn size_of<K: AsRef<[u8]>>(&self, space: &Keyspace, key: K) -> Result<Option<u32>> {
        match self {
            Self::Committed(snapshot) => snapshot.size_of(space, key),
            Self::Within(lent) => {
                let value = lent.get(space, key.as_ref())?;
                Ok(value.map(|value| u32::try_from(value.len()).unwrap_or(u32::MAX)))
            }
        }
    }

    pub(crate) fn range<K: AsRef<[u8]>, R: RangeBounds<K>>(
        &self,
        space: &Keyspace,
        range: R,
    ) -> Rows {
        match self {
            Self::Committed(snapshot) => snapshot.range(space, range),
            Self::Within(lent) => lent.range(space, range),
        }
    }

    pub(crate) fn prefix<K: AsRef<[u8]>>(&self, space: &Keyspace, prefix: K) -> Rows {
        with_prefix(prefix.as_ref(), |range| {
            self.range::<&[u8], _>(space, range)
        })
    }

    pub(crate) fn iter(&self, space: &Keyspace) -> Rows {
        self.range::<&[u8], _>(space, ..)
    }
}

/// Reads the range of all keys that begin with `prefix`.
fn with_prefix(prefix: &[u8], read: impl FnOnce((Bound<&[u8]>, Bound<&[u8]>)) -> Rows) -> Rows {
    let end = prefix_end(prefix);
    let end = end.as_deref().map_or(Bound::Unbounded, Bound::Excluded);
    read((Bound::Included(prefix), end))
}
