//! The public key-value engine: a write-ahead log, a memtable and levels of SSTables.
//!
//! # Write path
//!
//! A write goes to the current log, then to the memtable. When the memtable outgrows
//! [`Options::memtable_size`], the log is sealed, a new log is started, and the memtable
//! becomes immutable. The background worker writes it to a level-0 SSTable, records the
//! table in the manifest, and deletes the sealed log. Only one immutable memtable exists
//! at a time: if the next one fills up first, writes wait for the flush.
//!
//! # Read path
//!
//! The memtable, then the immutable memtable, then the SSTables level by level. The first
//! entry found is the newest one; a tombstone means the key is absent.
//!
//! # Group commit
//!
//! Concurrent writes share one log write and one sync. Each write joins a queue; the
//! first one in it while no other leads becomes the leader: it takes every write queued
//! so far (up to [`MAX_GROUP_BYTES`]), appends them all to the log with one `write` and
//! one `fdatasync`, inserts them into the memtable and hands each writer the outcome.
//! Writes that arrive meanwhile queue for the next group. Under load, a sync then costs
//! each write a fraction of its time instead of making every write wait for all the
//! syncs ahead of it.
//!
//! # Locks
//!
//! Always taken in this order: `group`, then `writer`, then `bg`, then `state`. The
//! leader releases `group` before taking `writer`. The worker never holds `state` while
//! taking `bg`.

use std::collections::{HashMap, VecDeque};
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io;
use std::mem;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock, RwLockReadGuard};
use std::thread::{self, JoinHandle};

use crate::cache::{BlockCache, CacheStats};
use crate::error::{Error, Result};
use crate::fs_util;
use crate::layout::{self, FileKind, LOCK, MANIFEST, MANIFEST_TMP};
use crate::limits::check_sizes;
use crate::manifest::Manifest;
use crate::memtable::{self, Entry, MemTable};
use crate::merge::Source;
use crate::options::Options;
use crate::snapshot::{FrozenIter, Snapshot};
use crate::sstable::{Table, TableIter};
use crate::version::{L0_STOP_WRITES, NUM_LEVELS, Version};
use crate::wal::{Record, RecoveryReport, Wal};
use crate::worker::Worker;

/// A single-node key-value store.
///
/// `Db` is `Send + Sync`: share it between threads with an `Arc`. Writes are serialized
/// by the write-ahead log; reads run in parallel with each other and with writes. A
/// background thread flushes memtables and compacts SSTables; dropping the `Db` waits
/// for its current job to finish.
#[derive(Debug)]
pub struct Db {
    inner: Arc<Inner>,
    worker: Option<JoinHandle<()>>,
}

/// One write of a [`Db::write_batch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchOp<'a> {
    /// Stores `value` under `key`.
    Put {
        /// The key.
        key: &'a [u8],
        /// The value.
        value: &'a [u8],
    },
    /// Removes `key`.
    Delete {
        /// The key.
        key: &'a [u8],
    },
}

impl<'a> BatchOp<'a> {
    fn record(self) -> Record<'a> {
        match self {
            BatchOp::Put { key, value } => Record::Put { key, value },
            BatchOp::Delete { key } => Record::Delete { key },
        }
    }
}

/// State shared by the handle and the background worker.
#[derive(Debug)]
pub(crate) struct Inner {
    pub(crate) dir: PathBuf,
    pub(crate) options: Options,
    /// Shared by every SSTable; `None` when turned off.
    pub(crate) cache: Option<Arc<BlockCache>>,
    writer: Mutex<Writer>,
    /// Writes waiting to be committed together.
    group: Mutex<Group>,
    /// Wakes writers waiting in `group`.
    group_done: Condvar,
    pub(crate) state: RwLock<State>,
    pub(crate) bg: Mutex<Bg>,
    /// Wakes the worker.
    pub(crate) bg_work: Condvar,
    /// Wakes threads waiting for the worker: stalled writers, `flush` and
    /// `wait_for_compactions`.
    pub(crate) bg_done: Condvar,
    next_file: AtomicU64,
    /// Lets the worker stop between output tables of a long compaction.
    pub(crate) shutting_down: AtomicBool,
    recovery: RecoveryReport,
    /// Holds an exclusive OS lock on the directory's `LOCK` file until the `Db` is dropped.
    _lock_file: File,
}

/// The log that writes append to.
#[derive(Debug)]
struct Writer {
    wal: Wal,
}

/// Payload bytes a group-commit leader takes at most, so one group does not hold the
/// log for too long. A single larger write still goes alone.
const MAX_GROUP_BYTES: usize = 4 * 1024 * 1024;

type Entries = Vec<(Vec<u8>, Entry)>;

/// The group-commit queue.
#[derive(Debug, Default)]
struct Group {
    /// Writes not taken by a leader yet, oldest first, with their ids.
    waiting: VecDeque<(u64, Entries)>,
    /// A leader is committing a group; others wait for it.
    leading: bool,
    /// Outcomes of committed writes, until their writer picks them up.
    finished: HashMap<u64, std::result::Result<(), Arc<Error>>>,
    next_id: u64,
}

/// What readers see. Swapped atomically by writers and the worker.
#[derive(Debug)]
pub(crate) struct State {
    pub(crate) mem: MemTable,
    pub(crate) imm: Option<Immutable>,
    pub(crate) version: Arc<Version>,
}

/// A full memtable waiting to be flushed.
#[derive(Debug, Clone)]
pub(crate) struct Immutable {
    pub(crate) mem: Arc<MemTable>,
    /// The log started when this memtable was sealed. Once the memtable is in an SSTable,
    /// every older log can be deleted.
    pub(crate) next_log: u64,
}

/// Coordination with the background worker.
#[derive(Debug, Default)]
pub(crate) struct Bg {
    /// New work may be available.
    pub(crate) pending: bool,
    pub(crate) shutdown: bool,
    /// The first background failure. Sticky: writes fail from then on.
    pub(crate) error: Option<Arc<Error>>,
}

impl Db {
    /// Opens the database stored in `dir`, creating it if it does not exist. Loads the
    /// SSTables named in the manifest and replays the write-ahead logs that are not yet in
    /// an SSTable. New directories and files are readable by their owner only.
    ///
    /// # Errors
    ///
    /// - [`Error::AlreadyOpen`] if another handle has the database open.
    /// - [`Error::Corruption`] if a log is damaged in a way that a crash cannot explain:
    ///   valid records follow the damage, the damage is longer than one record, a record
    ///   passes its checksum but does not decode, or a sealed log is damaged at all.
    /// - [`Error::CorruptFile`] if the manifest or an SSTable fails a check, or the
    ///   manifest is missing while SSTables exist.
    /// - [`Error::Io`] if a file-system call fails, or a database file is a symlink.
    pub fn open(dir: impl AsRef<Path>, options: &Options) -> Result<Self> {
        let dir = dir.as_ref();
        fs_util::create_dir(dir)?;
        let lock_file = acquire_lock(dir)?;
        remove_if_exists(&dir.join(MANIFEST_TMP))?;

        let files = list_files(dir)?;
        let manifest = match Manifest::load(dir)? {
            Some(manifest) => manifest,
            None if files.iter().any(|file| matches!(file, FileKind::Table(_))) => {
                return Err(Error::CorruptFile {
                    path: dir.join(MANIFEST),
                    reason: "manifest is missing but SSTables exist",
                });
            }
            // A new database, or a crash before its first manifest was written.
            None => Manifest::default(),
        };
        let cache = (options.block_cache_size > 0)
            .then(|| Arc::new(BlockCache::new(options.block_cache_size)));
        let version = load_version(dir, &manifest, cache.as_ref())?;

        let max_number = files
            .iter()
            .map(|&(FileKind::Log(number) | FileKind::Table(number))| number)
            .max();
        let next_file = manifest
            .next_file
            .max(max_number.map_or(1, |number| number + 1));
        let mut live_logs: Vec<u64> = files
            .iter()
            .filter_map(|&file| match file {
                FileKind::Log(number) if number >= manifest.log_number => Some(number),
                _ => None,
            })
            .collect();
        live_logs.sort_unstable();

        let (wal, next_file, memtable, recovery) =
            replay_logs(dir, options, &live_logs, next_file)?;
        let log_number = live_logs.first().copied().unwrap_or(next_file - 1);

        // Written on every open: it records a new database's first log, and a next-file
        // number past every file a crash may have left behind.
        Manifest {
            next_file,
            log_number,
            levels: version.table_numbers(),
        }
        .store(dir)?;
        delete_obsolete_files(dir, &files, &version, log_number);

        let needs_compaction = version.needs_compaction(options.table_size as u64);
        let inner = Arc::new(Inner {
            dir: dir.to_path_buf(),
            options: options.clone(),
            cache,
            writer: Mutex::new(Writer { wal }),
            group: Mutex::new(Group::default()),
            group_done: Condvar::new(),
            state: RwLock::new(State {
                mem: memtable,
                imm: None,
                version: Arc::new(version),
            }),
            bg: Mutex::new(Bg {
                pending: needs_compaction,
                ..Bg::default()
            }),
            bg_work: Condvar::new(),
            bg_done: Condvar::new(),
            next_file: AtomicU64::new(next_file),
            shutting_down: AtomicBool::new(false),
            recovery,
            _lock_file: lock_file,
        });

        let worker = Worker::new(Arc::clone(&inner), log_number);
        let worker = thread::Builder::new()
            .name("strata-bg".to_owned())
            .spawn(move || worker.run())?;
        Ok(Db {
            inner,
            worker: Some(worker),
        })
    }

    /// Returns the value stored for `key`, if any.
    ///
    /// # Errors
    ///
    /// - [`Error::CorruptFile`] if an SSTable that may hold the key fails a check.
    /// - [`Error::Io`] if reading an SSTable fails.
    /// - [`Error::Poisoned`] if a thread panicked while holding an internal lock.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let state = self.inner.read_state()?;
        let in_memtable = state.mem.get(key).cloned();
        let imm = state.imm.as_ref().map(|imm| Arc::clone(&imm.mem));
        let version = Arc::clone(&state.version);
        // Released before copying or touching the disk, so neither blocks writers.
        drop(state);

        if let Some(entry) = in_memtable.or_else(|| imm.and_then(|imm| imm.get(key).cloned())) {
            return Ok(match entry {
                Entry::Value(value) => Some(value.to_vec()),
                Entry::Tombstone => None,
            });
        }
        Ok(version.get(key)?.flatten())
    }

    /// Stores `value` under `key`, replacing any previous value.
    ///
    /// # Errors
    ///
    /// - [`Error::EmptyKey`], [`Error::KeyTooLarge`] or [`Error::ValueTooLarge`] for
    ///   arguments outside the limits.
    /// - [`Error::Io`] if the log write fails. The partial record is rolled back; if even
    ///   that fails, later writes return [`Error::WalFailed`] until the database is reopened.
    /// - [`Error::WalFailed`] also if starting a new log failed earlier.
    /// - [`Error::Background`] if a background flush or compaction has failed.
    /// - [`Error::Poisoned`] if a thread panicked while holding an internal lock.
    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        check_sizes(key, value)?;
        self.write(Record::Put { key, value })
    }

    /// Removes `key`. Deleting a key that does not exist is not an error.
    ///
    /// # Errors
    ///
    /// The same as [`Db::put`], except that there is no value to check.
    pub fn delete(&self, key: &[u8]) -> Result<()> {
        check_sizes(key, &[])?;
        self.write(Record::Delete { key })
    }

    /// Applies several writes in order, with one log write and, with
    /// [`Durability::Sync`](crate::Durability::Sync), one sync. Readers see the writes
    /// one by one, not all at once; and a crash during the batch may keep only some of
    /// its first writes.
    ///
    /// # Errors
    ///
    /// The same as [`Db::put`]. If any write is outside the limits, none is made.
    pub fn write_batch(&self, ops: &[BatchOp<'_>]) -> Result<()> {
        for op in ops {
            match *op {
                BatchOp::Put { key, value } => check_sizes(key, value)?,
                BatchOp::Delete { key } => check_sizes(key, &[])?,
            }
        }
        if ops.is_empty() {
            return Ok(());
        }
        let records: Vec<Record<'_>> = ops.iter().map(|op| op.record()).collect();
        self.write_records(&records)
    }

    /// A consistent view of every key and value, to iterate in key order. It reads from
    /// the SSTables as it goes, so it costs about one copy of the memtable up front.
    ///
    /// # Errors
    ///
    /// [`Error::Poisoned`] if a thread panicked while holding an internal lock, and
    /// whatever reading the first block of each SSTable fails with.
    pub fn snapshot(&self) -> Result<Snapshot> {
        self.scan(&[], None)
    }

    /// A consistent view of the keys from `start` (included) up to `end` (excluded, or
    /// the last key if `None`), to iterate in key order. Like [`Db::snapshot`], but it
    /// copies only the part of the memtable in the range, and in each SSTable starts
    /// reading at the block that may hold `start`.
    ///
    /// # Errors
    ///
    /// The same as [`Db::snapshot`].
    pub fn scan(&self, start: &[u8], end: Option<&[u8]>) -> Result<Snapshot> {
        let before_end = |key: &[u8]| end.is_none_or(|end| key < end);
        let state = self.inner.read_state()?;
        // The memtable keeps changing, so the range is copied; values are shared.
        let mem: Vec<(Vec<u8>, Entry)> = state
            .mem
            .range_from(start)
            .take_while(|(key, _)| before_end(key))
            .map(|(key, entry)| (key.to_vec(), entry.clone()))
            .collect();
        let imm = state.imm.as_ref().map(|imm| Arc::clone(&imm.mem));
        let version = Arc::clone(&state.version);
        drop(state);

        // Newest first, as `Merge` expects.
        let mut sources: Vec<Source> = vec![Box::new(
            mem.into_iter()
                .map(|(key, entry)| Ok((key, entry.to_slot()))),
        )];
        if let Some(imm) = imm {
            sources.push(Box::new(FrozenIter::new(imm, start)));
        }
        let in_range =
            |table: &Arc<Table>| table.largest() >= start && before_end(table.smallest());
        for table in version.level(0).iter().filter(|table| in_range(table)) {
            sources.push(Box::new(TableIter::seek(Arc::clone(table), start)));
        }
        let start = start.to_vec();
        for level in 1..NUM_LEVELS {
            let tables: Vec<Arc<Table>> = version
                .level(level)
                .iter()
                .filter(|table| in_range(table))
                .cloned()
                .collect();
            let start = start.clone();
            sources.push(Box::new(
                tables
                    .into_iter()
                    .flat_map(move |table| TableIter::seek(table, &start)),
            ));
        }
        Snapshot::new(sources, end.map(<[u8]>::to_vec))
    }

    /// Writes the memtable to a level-0 SSTable and waits until the manifest names it.
    /// Returns at once if the memtable is empty and no flush is in progress.
    ///
    /// # Errors
    ///
    /// The same as [`Db::put`], plus whatever the flush itself fails with, wrapped in
    /// [`Error::Background`].
    pub fn flush(&self) -> Result<()> {
        let mut writer = self.inner.writer.lock().map_err(|_| Error::Poisoned)?;
        self.make_room(&mut writer, true)?;
        drop(writer);
        self.inner.wait_until(|state| state.imm.is_none())
    }

    /// Waits until no flush is pending and every level is within its size limit. It does
    /// not flush the memtable first; call [`Db::flush`] for that.
    ///
    /// # Errors
    ///
    /// [`Error::Background`] if a flush or compaction fails, and [`Error::Poisoned`] if a
    /// thread panicked while holding an internal lock.
    pub fn wait_for_compactions(&self) -> Result<()> {
        self.inner.signal_work()?;
        let table_size = self.inner.options.table_size as u64;
        self.inner
            .wait_until(|state| state.imm.is_none() && !state.version.needs_compaction(table_size))
    }

    /// The number of SSTables in each level, from level 0 down.
    ///
    /// # Errors
    ///
    /// [`Error::Poisoned`] if a thread panicked while holding an internal lock.
    pub fn tables_per_level(&self) -> Result<Vec<usize>> {
        let state = self.inner.read_state()?;
        Ok((0..NUM_LEVELS)
            .map(|level| state.version.level(level).len())
            .collect())
    }

    /// Writes a consistent copy of the database to `dest`, a directory that must not
    /// exist yet, which [`Db::open`] can then open like any database. Writes wait while
    /// the memtable is flushed; the copy then holds every write acknowledged before the
    /// call. SSTables are hard-linked when `dest` is on the same file system, and copied
    /// otherwise.
    ///
    /// # Errors
    ///
    /// [`Error::Io`] if `dest` exists or a file cannot be linked, copied or synced, and
    /// the errors of [`Db::flush`].
    pub fn checkpoint(&self, dest: impl AsRef<Path>) -> Result<()> {
        let dest = dest.as_ref();
        fs_util::create_new_dir(dest)?;
        let (version, next_file) = {
            let mut writer = self.inner.writer.lock().map_err(|_| Error::Poisoned)?;
            self.make_room(&mut writer, true)?;
            self.inner.wait_until(|state| state.imm.is_none())?;
            let version = Arc::clone(&self.inner.read_state()?.version);
            (version, self.inner.next_file_number())
        };
        for table in (0..NUM_LEVELS).flat_map(|level| version.level(level)) {
            let target = layout::table_path(dest, table.number());
            if fs::hard_link(table.path(), &target).is_err() {
                // Deleted by a compaction meanwhile, or on another file system.
                let mut file =
                    fs_util::open_file(&target, OpenOptions::new().write(true).create_new(true))?;
                table.copy_to(&mut file)?;
                fs_util::sync_all(&file)?;
            }
        }
        // No log: every write is in the tables. The log the manifest names does not
        // exist, so opening the copy starts a new one after it.
        Manifest {
            next_file: next_file + 1,
            log_number: next_file,
            levels: version.table_numbers(),
        }
        .store(dest)?;
        fs_util::sync_dir(dest)?;
        Ok(())
    }

    /// Hits and misses of the block cache, or `None` if it is turned off.
    pub fn cache_stats(&self) -> Option<CacheStats> {
        self.inner.cache.as_ref().map(|cache| cache.stats())
    }

    /// What replaying the write-ahead logs found when this handle was opened.
    pub fn recovery_report(&self) -> &RecoveryReport {
        &self.inner.recovery
    }

    fn write(&self, record: Record<'_>) -> Result<()> {
        self.write_records(&[record])
    }

    fn write_records(&self, records: &[Record<'_>]) -> Result<()> {
        // Copy the bytes before taking any lock, so readers never wait on a large copy.
        let entries: Entries = records
            .iter()
            .map(|&record| memtable::owned_entry(record))
            .collect();

        let mut group = self.inner.group.lock().map_err(|_| Error::Poisoned)?;
        let id = group.next_id;
        group.next_id += 1;
        group.waiting.push_back((id, entries));
        loop {
            if let Some(outcome) = group.finished.remove(&id) {
                return outcome.map_err(|err| duplicate(&err));
            }
            if group.leading {
                group = self
                    .inner
                    .group_done
                    .wait(group)
                    .map_err(|_| Error::Poisoned)?;
                continue;
            }
            // Lead the next group: every write queued so far, up to the byte limit.
            group.leading = true;
            let mut batch = Vec::new();
            let mut bytes = 0;
            while let Some((_, entries)) = group.waiting.front() {
                let size: usize = entries
                    .iter()
                    .map(|(key, entry)| key.len() + entry.len())
                    .sum();
                if !batch.is_empty() && bytes + size > MAX_GROUP_BYTES {
                    break;
                }
                bytes += size;
                batch.push(group.waiting.pop_front().expect("peeked"));
            }
            drop(group);

            let guard = LeaderGuard {
                inner: &self.inner,
                ids: batch.iter().map(|(id, _)| *id).collect(),
            };
            let outcome = self.commit_group(batch).map_err(Arc::new);
            group = guard.finish(&outcome)?;
        }
    }

    /// Appends a group of writes to the log with one write and one sync, then inserts
    /// them into the memtable.
    fn commit_group(&self, batch: Vec<(u64, Entries)>) -> Result<()> {
        let mut writer = self.inner.writer.lock().map_err(|_| Error::Poisoned)?;
        self.make_room(&mut writer, false)?;
        // Checked before logging: a write that reached the log but not the memtable would
        // be durable yet reported as failed.
        if self.inner.state.is_poisoned() {
            return Err(Error::Poisoned);
        }
        let records: Vec<Record<'_>> = batch
            .iter()
            .flat_map(|(_, entries)| entries.iter())
            .map(|(key, entry)| entry.record(key))
            .collect();
        writer.wal.append_batch(&records)?;
        drop(records);
        let replaced: Vec<Option<Entry>> = {
            let mut state = self.inner.state.write().map_err(|_| Error::Poisoned)?;
            batch
                .into_iter()
                .flat_map(|(_, entries)| entries)
                .map(|(key, entry)| state.mem.insert(key, entry))
                .collect()
        };
        drop(writer);
        // Free the old values outside both locks.
        drop(replaced);
        Ok(())
    }

    /// Makes sure the memtable can take another write, sealing it if it is full (or, with
    /// `force`, if it holds anything). Waits while level 0 is at its limit, or while the
    /// previous immutable memtable is still being flushed.
    fn make_room(&self, writer: &mut MutexGuard<'_, Writer>, force: bool) -> Result<()> {
        let memtable_size = self.inner.options.memtable_size;
        loop {
            let (full, has_imm, level0) = {
                let state = self.inner.read_state()?;
                let full = if force {
                    !state.mem.is_empty()
                } else {
                    state.mem.size() >= memtable_size
                };
                (full, state.imm.is_some(), state.version.level(0).len())
            };
            self.inner.check_background()?;
            if level0 >= L0_STOP_WRITES {
                self.inner
                    .wait_until(|state| state.version.level(0).len() < L0_STOP_WRITES)?;
            } else if !full {
                return Ok(());
            } else if has_imm {
                self.inner.wait_until(|state| state.imm.is_none())?;
            } else {
                return self.rotate(writer);
            }
        }
    }

    /// Seals the current log and memtable, starts a new log, and wakes the worker.
    fn rotate(&self, writer: &mut MutexGuard<'_, Writer>) -> Result<()> {
        let inner = &self.inner;
        // Sealing first means a sealed log is complete on disk before any newer log
        // exists, which is what recovery relies on. After this, a failure leaves the old
        // log refusing writes, so the database must be reopened.
        writer.wal.seal()?;
        let number = inner.new_file_number();
        let (wal, _) = Wal::open(
            &layout::log_path(&inner.dir, number),
            inner.options.durability,
            |_| {},
        )?;
        fs_util::sync_dir(&inner.dir)?;
        writer.wal = wal;

        {
            let mut state = inner.state.write().map_err(|_| Error::Poisoned)?;
            let mem = mem::take(&mut state.mem);
            state.imm = Some(Immutable {
                mem: Arc::new(mem),
                next_log: number,
            });
        }
        inner.signal_work()
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        self.inner.shutting_down.store(true, Ordering::Release);
        let mut bg = self
            .inner
            .bg
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        bg.shutdown = true;
        drop(bg);
        self.inner.bg_work.notify_all();
        if let Some(worker) = self.worker.take() {
            // A panic in the worker was already recorded as a background error.
            let _ = worker.join();
        }
    }
}

impl Inner {
    pub(crate) fn read_state(&self) -> Result<RwLockReadGuard<'_, State>> {
        self.state.read().map_err(|_| Error::Poisoned)
    }

    /// Allocates a number for a new log or SSTable.
    pub(crate) fn new_file_number(&self) -> u64 {
        self.next_file.fetch_add(1, Ordering::Relaxed)
    }

    /// A number higher than every file allocated so far, for the manifest.
    pub(crate) fn next_file_number(&self) -> u64 {
        self.next_file.load(Ordering::Relaxed)
    }

    fn check_background(&self) -> Result<()> {
        let bg = self.bg.lock().map_err(|_| Error::Poisoned)?;
        match &bg.error {
            Some(err) => Err(Error::Background(Arc::clone(err))),
            None => Ok(()),
        }
    }

    fn signal_work(&self) -> Result<()> {
        self.bg.lock().map_err(|_| Error::Poisoned)?.pending = true;
        self.bg_work.notify_one();
        Ok(())
    }

    /// Blocks until `done` holds for the shared state, or the worker fails.
    fn wait_until(&self, done: impl Fn(&State) -> bool) -> Result<()> {
        let mut bg = self.bg.lock().map_err(|_| Error::Poisoned)?;
        loop {
            if let Some(err) = &bg.error {
                return Err(Error::Background(Arc::clone(err)));
            }
            // The worker changes `state` before it takes `bg` to notify, so checking under
            // `bg` cannot miss a wakeup.
            if done(&*self.read_state()?) {
                return Ok(());
            }
            bg = self.bg_done.wait(bg).map_err(|_| Error::Poisoned)?;
        }
    }
}

/// Hands the outcome of a group to its writers, or, if the leader unwinds before it
/// gets there, tells them it failed, so no writer waits forever.
struct LeaderGuard<'a> {
    inner: &'a Inner,
    ids: Vec<u64>,
}

impl<'a> LeaderGuard<'a> {
    fn finish(
        mut self,
        outcome: &std::result::Result<(), Arc<Error>>,
    ) -> Result<MutexGuard<'a, Group>> {
        let ids = std::mem::take(&mut self.ids);
        let mut group = self.inner.group.lock().map_err(|_| Error::Poisoned)?;
        for id in ids {
            group.finished.insert(id, outcome.clone());
        }
        group.leading = false;
        self.inner.group_done.notify_all();
        Ok(group)
    }
}

impl Drop for LeaderGuard<'_> {
    fn drop(&mut self) {
        if self.ids.is_empty() {
            return;
        }
        let mut group = self
            .inner
            .group
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let failed = Arc::new(Error::Poisoned);
        for &id in &self.ids {
            group.finished.insert(id, Err(Arc::clone(&failed)));
        }
        group.leading = false;
        self.inner.group_done.notify_all();
    }
}

/// A copy of `err` for each writer of a failed group.
fn duplicate(err: &Error) -> Error {
    match err {
        Error::Io(io) => Error::Io(io::Error::new(io.kind(), io.to_string())),
        Error::WalFailed => Error::WalFailed,
        Error::Poisoned => Error::Poisoned,
        Error::Background(cause) => Error::Background(Arc::clone(cause)),
        Error::AlreadyOpen(path) => Error::AlreadyOpen(path.clone()),
        Error::Corruption {
            path,
            offset,
            reason,
        } => Error::Corruption {
            path: path.clone(),
            offset: *offset,
            reason,
        },
        Error::CorruptFile { path, reason } => Error::CorruptFile {
            path: path.clone(),
            reason,
        },
        Error::EmptyKey => Error::EmptyKey,
        Error::KeyTooLarge { len, max } => Error::KeyTooLarge {
            len: *len,
            max: *max,
        },
        Error::ValueTooLarge { len, max } => Error::ValueTooLarge {
            len: *len,
            max: *max,
        },
    }
}

/// Takes an exclusive advisory lock so two handles never write the same database.
fn acquire_lock(dir: &Path) -> Result<File> {
    let file = fs_util::open_file(
        &dir.join(LOCK),
        OpenOptions::new().write(true).create(true).truncate(false),
    )?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(Error::AlreadyOpen(dir.to_path_buf())),
        Err(TryLockError::Error(err)) => Err(err.into()),
    }
}

/// Every numbered log and SSTable in `dir`.
fn list_files(dir: &Path) -> Result<Vec<FileKind>> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if let Some(kind) = entry.file_name().to_str().and_then(layout::parse) {
            files.push(kind);
        }
    }
    Ok(files)
}

/// Opens every SSTable the manifest names.
fn load_version(
    dir: &Path,
    manifest: &Manifest,
    cache: Option<&Arc<BlockCache>>,
) -> Result<Version> {
    if manifest.levels.len() > NUM_LEVELS {
        return Err(Error::CorruptFile {
            path: dir.join(MANIFEST),
            reason: "manifest has more levels than supported",
        });
    }
    let mut levels = Vec::with_capacity(manifest.levels.len());
    for numbers in &manifest.levels {
        let mut level = Vec::with_capacity(numbers.len());
        for &number in numbers {
            let path = layout::table_path(dir, number);
            let table = Table::open(&path, number, cache.cloned()).map_err(|err| match err {
                Error::Io(err) if err.kind() == io::ErrorKind::NotFound => Error::CorruptFile {
                    path,
                    reason: "SSTable named in the manifest is missing",
                },
                err => err,
            })?;
            level.push(Arc::new(table));
        }
        levels.push(level);
    }
    let version = Version::from_levels(levels);
    if !version.levels_are_disjoint() {
        return Err(Error::CorruptFile {
            path: dir.join(MANIFEST),
            reason: "SSTables in a level below 0 overlap or are out of order",
        });
    }
    Ok(version)
}

/// Replays `logs` (sorted, oldest first) into a memtable and returns the log to append
/// to, which is the newest one or a new one if there are none. Also returns the
/// next-file number, advanced if a new log was created.
fn replay_logs(
    dir: &Path,
    options: &Options,
    logs: &[u64],
    mut next_file: u64,
) -> Result<(Wal, u64, MemTable, RecoveryReport)> {
    let mut memtable = MemTable::default();
    let mut apply = |record: Record<'_>| {
        let (key, entry) = memtable::owned_entry(record);
        memtable.insert(key, entry);
    };

    let (newest, sealed) = if let Some((&newest, sealed)) = logs.split_last() {
        (newest, sealed)
    } else {
        next_file += 1;
        (next_file - 1, &[][..])
    };
    let mut sealed_records = 0;
    for &number in sealed {
        sealed_records += Wal::replay_sealed(&layout::log_path(dir, number), &mut apply)?;
    }
    let (wal, mut recovery) = Wal::open(
        &layout::log_path(dir, newest),
        options.durability,
        &mut apply,
    )?;
    recovery.records_replayed += sealed_records;
    // Make the log's directory entry durable. Done on every open: a crash may have hit
    // between creating the file and a previous sync.
    fs_util::sync_dir(dir)?;
    Ok((wal, next_file, memtable, recovery))
}

/// Deletes SSTables the manifest does not name (output of a flush or compaction that a
/// crash interrupted) and logs already in SSTables. Best effort: a file left behind is
/// retried on the next open.
fn delete_obsolete_files(dir: &Path, files: &[FileKind], version: &Version, log_number: u64) {
    let live: std::collections::HashSet<u64> =
        version.table_numbers().into_iter().flatten().collect();
    for &file in files {
        let path = match file {
            FileKind::Table(number) if !live.contains(&number) => layout::table_path(dir, number),
            FileKind::Log(number) if number < log_number => layout::log_path(dir, number),
            _ => continue,
        };
        let _ = fs::remove_file(path);
    }
}

fn remove_if_exists(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Err(err) if err.kind() != io::ErrorKind::NotFound => Err(err.into()),
        _ => Ok(()),
    }
}
