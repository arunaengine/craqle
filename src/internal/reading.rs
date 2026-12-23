//! Rows of the store as the last commit shows them.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::ops::RangeBounds;

use commonstorage::{ByteView, Readable, Result, Rows};

/// A keyspace of the store. Reads show the last commit.
#[derive(Clone)]
pub struct Keyspace(commonstorage::Keyspace);

/// The state of all keyspaces that a reader keeps.
#[derive(Clone)]
pub(crate) struct Snapshot(commonstorage::Snapshot);

impl Keyspace {
    pub(super) fn new(rows: commonstorage::Keyspace) -> Self {
        Self(rows)
    }

    #[inline]
    pub(crate) fn get<K: AsRef<[u8]>>(&self, key: K) -> Result<Option<ByteView>> {
        self.0.get(key)
    }

    #[inline]
    pub(crate) fn contains_key<K: AsRef<[u8]>>(&self, key: K) -> Result<bool> {
        self.0.contains_key(key)
    }

    pub(crate) fn range<K: AsRef<[u8]>, R: RangeBounds<K>>(&self, range: R) -> Rows {
        self.0.range(range)
    }

    pub(crate) fn prefix<K: AsRef<[u8]>>(&self, prefix: K) -> Rows {
        self.0.prefix(prefix)
    }

    pub(crate) fn iter(&self) -> Rows {
        self.0.iter()
    }

    pub(crate) fn is_empty(&self) -> Result<bool> {
        self.0.is_empty()
    }
}

/// Upkeep of its files, and writes in commits of their own.
impl std::ops::Deref for Keyspace {
    type Target = commonstorage::Keyspace;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl AsRef<commonstorage::Keyspace> for Keyspace {
    fn as_ref(&self) -> &commonstorage::Keyspace {
        &self.0
    }
}

impl From<commonstorage::Snapshot> for Snapshot {
    fn from(snapshot: commonstorage::Snapshot) -> Self {
        Self(snapshot)
    }
}

impl Snapshot {
    /// The sequence of the database when the snapshot was opened.
    pub(crate) fn sequence(&self) -> u64 {
        self.0.sequence()
    }

    #[inline]
    pub(crate) fn get<K: AsRef<[u8]>>(&self, space: &Keyspace, key: K) -> Result<Option<ByteView>> {
        self.0.get(space, key)
    }

    pub(crate) fn get_many<K: AsRef<[u8]>>(
        &self,
        space: &Keyspace,
        keys: &[K],
    ) -> Result<Vec<Option<ByteView>>> {
        self.0.get_many(space, keys)
    }

    #[inline]
    pub(crate) fn contains_key<K: AsRef<[u8]>>(&self, space: &Keyspace, key: K) -> Result<bool> {
        self.0.contains_key(space, key)
    }

    #[inline]
    pub(crate) fn size_of<K: AsRef<[u8]>>(&self, space: &Keyspace, key: K) -> Result<Option<u32>> {
        self.0.size_of(space, key)
    }

    pub(crate) fn range<K: AsRef<[u8]>, R: RangeBounds<K>>(
        &self,
        space: &Keyspace,
        range: R,
    ) -> Rows {
        self.0.range(space, range)
    }

    pub(crate) fn prefix<K: AsRef<[u8]>>(&self, space: &Keyspace, prefix: K) -> Rows {
        self.0.prefix(space, prefix)
    }

    pub(crate) fn iter(&self, space: &Keyspace) -> Rows {
        self.0.iter(space)
    }
}
