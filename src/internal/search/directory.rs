//! Keeps the files of the text index and makes the new ones durable together before a commit.
// Copyright (c) 2026 ArunaStorage Team @ JLU Giessen
// SPDX-License-Identifier: MIT

use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::ScopedJoinHandle;

use tantivy::directory::error::{DeleteError, LockError, OpenReadError, OpenWriteError};
use tantivy::directory::{
    AntiCallToken, Directory, DirectoryLock, FileHandle, INDEX_WRITER_LOCK, Lock, MmapDirectory,
    TerminatingWrite, WatchCallback, WatchHandle, WritePtr,
};

/// Names the segments of the last commit.
const COMMIT_FILE: &str = "meta.json";
/// Names all files of Tantivy, so that it can remove those it no longer needs.
const LIST_FILE: &str = ".managed.json";
/// Characters of a segment, with which the names of its files begin.
const SEGMENT_CHARS: usize = 32;
/// A file from this size on becomes durable alone, so that no commit waits for a large merge.
const LARGE_FILE: usize = 4 * 1_048_576;
const SYNC_THREADS: usize = 16;

/// The folder of a text index. New files have to be durable when a commit names them, so this
/// syncs them side by side before that. Tantivy waits for each file, and for its list before it.
#[derive(Clone, Debug)]
pub(super) struct IndexDirectory {
    stored: MmapDirectory,
    root: Arc<Path>,
    new: Arc<Mutex<NewFiles>>,
    /// Held until files are durable, so that nobody finds nothing left to do before that.
    syncing: Arc<Mutex<()>>,
}

#[derive(Debug, Default)]
struct NewFiles {
    /// Complete files that a power loss would take away.
    complete: HashMap<PathBuf, File>,
    /// The newest list, if it is not in the folder yet.
    list: Option<Vec<u8>>,
    /// Whether files got a name in the folder that is not durable.
    named: bool,
    /// Files that could not be made durable. Asking for them again may succeed without cause.
    lost: HashSet<PathBuf>,
    #[cfg(test)]
    durable: HashSet<PathBuf>,
    #[cfg(test)]
    fail_next: bool,
}

/// A file that is written, and the place that learns when it is complete.
struct NewFile {
    file: File,
    path: PathBuf,
    size: usize,
    new: Arc<Mutex<NewFiles>>,
}

impl IndexDirectory {
    pub(super) fn open(root: &Path) -> tantivy::Result<Self> {
        let directory = Self {
            stored: MmapDirectory::open(root)?,
            root: Arc::from(root.canonicalize()?),
            new: Arc::default(),
            syncing: Arc::default(),
        };
        directory.remove_unlisted()?;
        Ok(directory)
    }

    /// Removes files that a stop left behind, which neither the list nor the commit names.
    fn remove_unlisted(&self) -> io::Result<()> {
        // Whoever writes here now has such files, too.
        let Ok(_lock) = self.stored.acquire_lock(&INDEX_WRITER_LOCK) else {
            return Ok(());
        };
        let list = self.stored.atomic_read(Path::new(LIST_FILE));
        let listed: Option<HashSet<PathBuf>> = list
            .ok()
            .and_then(|list| serde_json::from_slice(&list).ok());
        let commit = self.stored.atomic_read(Path::new(COMMIT_FILE)).ok();
        let (Some(listed), Some(commit)) = (listed, commit) else {
            return Ok(());
        };
        let commit = segment_names(&commit);
        for entry in std::fs::read_dir(&self.root)? {
            let name = PathBuf::from(entry?.file_name());
            let left = segment_of(&name).is_some_and(|segment| !commit.contains(segment));
            if left && !listed.contains(&name) {
                std::fs::remove_file(self.root.join(name))?;
            }
        }
        Ok(())
    }

    /// Makes the complete files, the list and the names in the folder durable at the same time.
    fn sync_new(&self) -> io::Result<()> {
        let _order = lock(&self.syncing);
        let (list, complete) = {
            let mut new = lock(&self.new);
            // Files that are only removed need not stay removed after a power loss.
            if !std::mem::take(&mut new.named) {
                return Ok(());
            }
            (new.list.take(), std::mem::take(&mut new.complete))
        };
        let complete: Vec<_> = complete.into_iter().collect();
        let mut errors = Vec::new();
        std::thread::scope(|scope| {
            let list = list.as_deref();
            let listing = list.map(|list| {
                scope.spawn(move || self.stored.atomic_write(Path::new(LIST_FILE), list))
            });
            let folder = scope.spawn(|| self.stored.sync_directory());
            for files in complete.chunks(SYNC_THREADS) {
                let syncs = files.iter();
                let syncs = syncs.map(|(_, file)| scope.spawn(move || file.sync_data()));
                let syncs: Vec<_> = syncs.collect();
                for ((path, _), sync) in files.iter().zip(syncs) {
                    let outcome = joined(sync);
                    errors.extend(lock(&self.new).note_sync(path, outcome).err());
                }
            }
            let rest = [Some(folder), listing].into_iter().flatten();
            errors.extend(rest.filter_map(|thread| joined(thread).err()));
        });
        let Some(error) = errors.pop() else {
            return Ok(());
        };
        let mut new = lock(&self.new);
        new.named = true;
        new.list = new.list.take().or(list);
        Err(error)
    }

    /// Refuses a commit file with a segment of which a file is not durable.
    fn check_commit(&self, data: &[u8]) -> io::Result<()> {
        let new = lock(&self.new);
        if new.lost.is_empty() {
            return Ok(());
        }
        let named = segment_names(data);
        let mut lost = new.lost.iter().filter_map(|path| segment_of(path));
        match lost.any(|segment| named.contains(segment)) {
            true => Err(io::Error::other("a file of the text index is not durable")),
            false => Ok(()),
        }
    }
}

impl Directory for IndexDirectory {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        self.stored.get_file_handle(path)
    }

    fn delete(&self, path: &Path) -> Result<(), DeleteError> {
        {
            let mut new = lock(&self.new);
            new.complete.remove(path);
            new.lost.remove(path);
        }
        self.stored.delete(path)
    }

    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        self.stored.exists(path)
    }

    fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
        let mut options = OpenOptions::new();
        let file = options.write(true).create_new(true);
        let file = file.open(self.root.join(path)).map_err(|error| {
            let path = path.to_owned();
            match error.kind() {
                io::ErrorKind::AlreadyExists => OpenWriteError::FileAlreadyExists(path),
                _ => OpenWriteError::wrap_io_error(error, path),
            }
        })?;
        Ok(BufWriter::new(Box::new(NewFile {
            file,
            path: path.to_owned(),
            size: 0,
            new: self.new.clone(),
        })))
    }

    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        self.stored.atomic_read(path)
    }

    fn atomic_write(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        if path == Path::new(LIST_FILE) {
            lock(&self.new).list = Some(data.to_vec());
            return Ok(());
        }
        if path == Path::new(COMMIT_FILE) {
            self.sync_new()?;
            self.check_commit(data)?;
        }
        self.stored.atomic_write(path, data)?;
        lock(&self.new).named = true;
        Ok(())
    }

    fn sync_directory(&self) -> io::Result<()> {
        self.sync_new()
    }

    fn acquire_lock(&self, lock: &Lock) -> Result<DirectoryLock, LockError> {
        self.stored.acquire_lock(lock)
    }

    fn watch(&self, callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        self.stored.watch(callback)
    }
}

impl NewFiles {
    /// Remembers a file that could not be made durable.
    fn note_sync(&mut self, path: &Path, outcome: io::Result<()>) -> io::Result<()> {
        #[cfg(test)]
        let outcome = match std::mem::take(&mut self.fail_next) {
            true => Err(io::Error::other("injected sync failure")),
            false => outcome,
        };
        if outcome.is_err() {
            self.lost.insert(path.to_owned());
        }
        #[cfg(test)]
        if outcome.is_ok() {
            self.durable.insert(path.to_owned());
        }
        outcome
    }
}

impl Write for NewFile {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let written = self.file.write(data)?;
        self.size = self.size.saturating_add(written);
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

impl TerminatingWrite for NewFile {
    fn terminate_ref(&mut self, _: AntiCallToken) -> io::Result<()> {
        self.file.flush()?;
        if self.size >= LARGE_FILE {
            let outcome = self.file.sync_data();
            let mut new = lock(&self.new);
            new.named = true;
            return new.note_sync(&self.path, outcome);
        }
        let file = self.file.try_clone()?;
        let mut new = lock(&self.new);
        new.complete.insert(self.path.clone(), file);
        new.named = true;
        Ok(())
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn joined<T>(thread: ScopedJoinHandle<'_, T>) -> T {
    let ended = thread.join();
    ended.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}

/// The text of a commit file with its segments as the names of files give them.
fn segment_names(commit: &[u8]) -> String {
    String::from_utf8_lossy(commit).replace('-', "")
}

/// The segment that a file belongs to, as the name of the file gives it.
fn segment_of(path: &Path) -> Option<&str> {
    let (segment, rest) = path.to_str()?.split_at_checked(SEGMENT_CHARS)?;
    let named = segment.bytes().all(|byte| byte.is_ascii_hexdigit());
    (named && rest.starts_with('.')).then_some(segment)
}

#[cfg(test)]
mod tests {
    use tantivy::indexer::NoMergePolicy;
    use tantivy::schema::{STORED, Schema, TEXT};
    use tantivy::{Index, IndexSettings, IndexWriter, TantivyDocument};

    use super::*;

    /// An index with one text field that merges only when it is asked to.
    fn open_index(root: &Path) -> (IndexDirectory, Index, IndexWriter) {
        let directory = IndexDirectory::open(root).unwrap();
        let index = match directory.exists(Path::new(COMMIT_FILE)).unwrap() {
            true => Index::open(directory.clone()).unwrap(),
            false => {
                let mut schema = Schema::builder();
                schema.add_text_field("text", TEXT | STORED);
                let settings = IndexSettings::default();
                Index::create(directory.clone(), schema.build(), settings).unwrap()
            }
        };
        let writer: IndexWriter = index.writer_with_num_threads(1, 15_000_000).unwrap();
        writer.set_merge_policy(Box::new(NoMergePolicy));
        (directory, index, writer)
    }

    fn add(index: &Index, writer: &IndexWriter, text: &str) {
        let field = index.schema().get_field("text").unwrap();
        let mut document = TantivyDocument::default();
        document.add_text(field, text);
        writer.add_document(document).unwrap();
    }

    fn count(root: &Path) -> u64 {
        let index = Index::open(IndexDirectory::open(root).unwrap()).unwrap();
        index.reader().unwrap().searcher().num_docs()
    }

    /// A power loss after a commit keeps only what was made durable, and that is the whole commit.
    #[test]
    fn power_loss_survived() {
        let folder = tempfile::tempdir().unwrap();
        let (directory, index, mut writer) = open_index(folder.path());
        let list = || std::fs::read(folder.path().join(LIST_FILE)).unwrap();
        for number in 0..30_u64 {
            let old = list();
            add(&index, &writer, &format!("text {number}"));
            writer.commit().unwrap();
            if number % 10 == 9 {
                let segments = index.searchable_segment_ids().unwrap();
                writer.merge(&segments).wait().unwrap();
            }
            let rest = tempfile::tempdir().unwrap();
            let durable = lock(&directory.new).durable.clone();
            for entry in std::fs::read_dir(folder.path()).unwrap() {
                let entry = entry.unwrap();
                let name = PathBuf::from(entry.file_name());
                if segment_of(&name).is_none() || durable.contains(&name) {
                    std::fs::copy(entry.path(), rest.path().join(name)).unwrap();
                }
            }
            // The list may be an older one, which does not name the last files.
            for list in [list(), old] {
                std::fs::write(rest.path().join(LIST_FILE), list).unwrap();
                assert_eq!(count(rest.path()), number + 1);
            }
        }
        writer.wait_merging_threads().unwrap();
        assert_eq!(count(folder.path()), 30);
    }

    /// A segment with a file that is not durable is never committed, and later ones are.
    #[test]
    fn lost_file_refused() {
        let folder = tempfile::tempdir().unwrap();
        let (directory, index, mut writer) = open_index(folder.path());
        add(&index, &writer, "first");
        writer.commit().unwrap();
        add(&index, &writer, "lost");
        lock(&directory.new).fail_next = true;
        writer.commit().unwrap_err();
        // Nothing is left to sync, but the segment is still not durable.
        writer.commit().unwrap_err();
        assert_eq!(count(folder.path()), 1);
        writer.rollback().unwrap();
        add(&index, &writer, "second");
        writer.commit().unwrap();
        writer.wait_merging_threads().unwrap();
        assert_eq!(count(folder.path()), 2);
    }

    /// Files that no list names are removed once nobody writes to the folder.
    #[test]
    fn unlisted_files_removed() {
        let folder = tempfile::tempdir().unwrap();
        let (_, index, mut writer) = open_index(folder.path());
        add(&index, &writer, "kept");
        writer.commit().unwrap();
        let left = folder.path().join(format!("{}.idx", "0a".repeat(16)));
        std::fs::write(&left, "left behind").unwrap();
        IndexDirectory::open(folder.path()).unwrap();
        assert!(left.exists());
        writer.wait_merging_threads().unwrap();
        IndexDirectory::open(folder.path()).unwrap();
        assert!(!left.exists());
        assert_eq!(count(folder.path()), 1);
    }
}
