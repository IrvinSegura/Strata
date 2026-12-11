//! [`DiskStorage`]: the Raft log, vote and snapshots, in files.
//!
//! # Files
//!
//! ```text
//! LOCK                        OS lock held while the log is open
//! state                       term and vote
//! applied                     how far the application has applied the log
//! start                       index and term of the log start, once compacted
//! snapshot                    the latest snapshot
//! snapshot.incoming           a snapshot being received from the leader
//! snapshot.local              a snapshot being written by this node
//! 00000000000000000001.seg    log segment whose first entry has index 1
//! ```
//!
//! All integers are little-endian. `state` holds `| magic | term | vote (0: none) | crc32 |`,
//! `applied` holds `| magic | index | crc32 |` and `start` holds
//! `| magic | index | term | crc32 |`. Each is replaced atomically by writing a temporary
//! file, syncing it and renaming it over the old one.
//!
//! # Segments
//!
//! The log is split into segments of about 64 MiB, named after their first index, so
//! compaction drops a prefix of the log by deleting whole files; entries at or before
//! the log start that are left in the oldest segment are skipped. Each segment is a
//! sequence of records:
//!
//! ```text
//! | crc32 (u32) | len (u32) | entry (len bytes) |
//! ```
//!
//! The checksum covers `len` and the entry; entries are encoded as in
//! [`message`](crate::message). A segment is synced before the next one is created, so
//! only the newest segment can end in a torn write. Its tail is handled like the
//! storage engine's write-ahead log: zeros, or a torn record with no valid record after
//! it, are cut (a copy of non-zero bytes is saved as `<segment>.discarded-<offset>`);
//! anything else is reported as corruption and left untouched.
//!
//! # Snapshots
//!
//! A snapshot file is a 48-byte header, the data, then the membership the snapshot
//! covers (encoded as in [`message`](crate::message)):
//! `| magic | index | term | data length | data crc32 (u32) | membership length (u32) |
//! membership crc32 (u32) | header crc32 (u32) |`. Files of the first format (magic
//! `STRAFTSN`) have a 40-byte header without the two membership fields, and no
//! membership; they are still read.
//! Snapshots, received or written locally, go to their own file first; once complete and
//! synced, the file is renamed over `snapshot`. Opening the log checks the whole file.
//!
//! Installing a received snapshot whose last entry is not in the log discards the log:
//! the segments are deleted, an empty segment is created after the snapshot, and only
//! then is `start` updated. A crash in between leaves a log that does not hold the
//! snapshot's last entry, and opening it finishes the job.

use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use crate::codec::{Cursor, put_entry, put_members, put_u32, put_u64};
use crate::{
    Entry, Error, HardState, Index, Membership, Payload, SnapshotMeta, Storage, Term, fs as fsx,
};

const LOCK: &str = "LOCK";
const STATE: &str = "state";
const APPLIED: &str = "applied";
const START: &str = "start";
const SNAPSHOT: &str = "snapshot";
const SNAPSHOT_INCOMING: &str = "snapshot.incoming";
const SNAPSHOT_LOCAL: &str = "snapshot.local";
const SEGMENT_EXT: &str = "seg";

const STATE_MAGIC: u64 = u64::from_le_bytes(*b"STRAFTHS");
const APPLIED_MAGIC: u64 = u64::from_le_bytes(*b"STRAFTAP");
const START_MAGIC: u64 = u64::from_le_bytes(*b"STRAFTST");
const SNAPSHOT_MAGIC_V1: u64 = u64::from_le_bytes(*b"STRAFTSN");
const SNAPSHOT_HEADER_V1_SIZE: usize = 40;
const SNAPSHOT_HEADER_V1: u64 = SNAPSHOT_HEADER_V1_SIZE as u64;
const SNAPSHOT_MAGIC: u64 = u64::from_le_bytes(*b"STRAFTS2");
const SNAPSHOT_HEADER_SIZE: usize = 48;
const SNAPSHOT_HEADER_LEN: u64 = SNAPSHOT_HEADER_SIZE as u64;

const HEADER_LEN: usize = 8;
/// An encoded entry: term, index, kind, length and the command.
const MAX_ENTRY_LEN: usize = 8 + 8 + 1 + 4 + crate::MAX_COMMAND_LEN;
const MAX_RECORD_LEN: usize = HEADER_LEN + MAX_ENTRY_LEN;
const DEFAULT_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

/// What opening the log found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct RecoveryReport {
    /// Entries in the log after its start.
    pub entries: u64,
    /// Bytes cut from the end of the newest segment: a torn write or zero fill.
    pub truncated_bytes: u64,
    /// Where a copy of the cut bytes was saved, if they were not all zeros.
    pub discarded_tail: Option<PathBuf>,
    /// Whether an interrupted snapshot install was finished by discarding the log.
    pub finished_install: bool,
}

#[derive(Debug)]
struct Segment {
    first: Index,
    path: PathBuf,
    file: File,
    len: u64,
}

/// Where an entry is: its term, and its offset in its segment.
#[derive(Debug, Clone, Copy)]
struct Loc {
    term: Term,
    offset: u64,
    /// Whether the entry holds a membership.
    config: bool,
}

#[derive(Debug)]
struct SnapshotFile {
    meta: SnapshotMeta,
    file: File,
    /// Where the data starts: after the header, whose size depends on the format.
    data_offset: u64,
}

/// A snapshot being received.
#[derive(Debug)]
struct Incoming {
    meta: SnapshotMeta,
    file: File,
    received: u64,
    hasher: crc32fast::Hasher,
}

/// [`Storage`] in files: log segments, the term and vote, the log start and the latest
/// snapshot, each checked with a CRC32 when read.
#[derive(Debug)]
pub struct DiskStorage {
    dir: PathBuf,
    sync: bool,
    segment_bytes: u64,
    hard_state: HardState,
    applied: Index,
    /// Index and term of the log start.
    start: (Index, Term),
    /// Ordered by first index; never empty. Only the last one takes appends.
    segments: Vec<Segment>,
    /// One per entry after the log start.
    locs: Vec<Loc>,
    snapshot: Option<SnapshotFile>,
    incoming: Option<Incoming>,
    /// Set when a write fails, since the bytes on disk are then unknown.
    failed: bool,
    buf: Vec<u8>,
    report: RecoveryReport,
    _lock: File,
}

impl DiskStorage {
    /// Opens the log in `dir`, creating it if needed. With `sync`, every append is synced
    /// before it returns; without it, appends reach only the OS page cache, and a power
    /// loss can lose them, which breaks Raft's guarantees. The term and vote, the log
    /// start and snapshots are always synced.
    ///
    /// # Errors
    ///
    /// [`Error::AlreadyOpen`] if another handle holds the log, [`Error::Corrupt`] if a
    /// file is damaged in a way a crash cannot explain, and [`Error::Io`] otherwise.
    pub fn open(dir: impl AsRef<Path>, sync: bool) -> Result<DiskStorage, Error> {
        Self::open_with(dir.as_ref(), sync, DEFAULT_SEGMENT_BYTES)
    }

    fn open_with(dir: &Path, sync: bool, segment_bytes: u64) -> Result<DiskStorage, Error> {
        fsx::create_dir(dir)?;
        let lock = lock(dir)?;
        // Unfinished snapshots: a received one is sent again, a local one written again.
        for name in [SNAPSHOT_INCOMING, SNAPSHOT_LOCAL] {
            remove_if_exists(&dir.join(name))?;
        }
        let hard_state = read_state(dir)?.unwrap_or_default();
        let applied = read_applied(dir)?.unwrap_or(0);
        let start = read_start(dir)?.unwrap_or((0, 0));
        let snapshot = open_snapshot(&dir.join(SNAPSHOT))?;
        if start.0 > snapshot.as_ref().map_or(0, |s| s.meta.index) {
            return Err(Error::Corrupt {
                path: dir.join(START),
                offset: 0,
                reason: "the log starts after the latest snapshot",
            });
        }

        let mut storage = DiskStorage {
            dir: dir.to_path_buf(),
            sync,
            segment_bytes,
            hard_state,
            applied,
            start,
            segments: Vec::new(),
            locs: Vec::new(),
            snapshot,
            incoming: None,
            failed: false,
            buf: Vec::new(),
            report: RecoveryReport::default(),
            _lock: lock,
        };
        let firsts = list_segments(dir)?;
        let count = firsts.len();
        let gap = firsts.first().is_some_and(|&first| first > start.0 + 1);
        let mut next = firsts.first().copied().unwrap_or(start.0 + 1);
        // Whether no entry at the log start contradicts its recorded term.
        let mut start_matches = true;
        for (n, first) in firsts.into_iter().enumerate() {
            if first != next {
                return Err(Error::Corrupt {
                    path: storage.segment_path(first),
                    offset: 0,
                    reason: "segment does not follow the previous one",
                });
            }
            next = storage.load_segment(first, n + 1 == count, &mut start_matches)?;
        }

        // An install interrupted while discarding the log leaves a log that does not hold
        // the snapshot's last entry, or only the empty segment that follows it.
        let interrupted_install = match storage.snapshot.as_ref().map(|s| &s.meta) {
            Some(meta) if gap => {
                storage.segments.len() == 1
                    && storage.segments[0].len == 0
                    && storage.segments[0].first == meta.index + 1
            }
            Some(meta) => storage.term(meta.index) != Some(meta.term),
            None => false,
        };
        if let Some((index, term)) = storage
            .snapshot
            .as_ref()
            .map(|s| (s.meta.index, s.meta.term))
            && interrupted_install
        {
            storage.discard_log(index, term)?;
            storage.report.finished_install = true;
        } else if gap {
            return Err(Error::Corrupt {
                path: storage.segments[0].path.clone(),
                offset: 0,
                reason: "segments are missing between the log start and the oldest one",
            });
        } else if storage.segments.is_empty() {
            storage.create_segment(start.0 + 1)?;
        } else if !start_matches || next <= start.0 {
            return Err(Error::Corrupt {
                path: dir.join(START),
                offset: 0,
                reason: "the log does not reach its start",
            });
        }
        storage.report.entries = storage.locs.len() as u64;
        Ok(storage)
    }

    /// What opening the log found.
    pub fn recovery_report(&self) -> &RecoveryReport {
        &self.report
    }

    /// The applied index last saved with [`DiskStorage::save_applied`], or 0.
    pub fn applied(&self) -> Index {
        self.applied
    }

    /// Durably records that the application applied the log up to `index`. After a
    /// restart, pass it as [`Config::applied`](crate::Config::applied); it must never be
    /// ahead of what the application has made durable.
    ///
    /// # Errors
    ///
    /// [`Error::Io`] if the write fails.
    pub fn save_applied(&mut self, index: Index) -> Result<(), Error> {
        let mut bytes = Vec::with_capacity(20);
        put_u64(&mut bytes, APPLIED_MAGIC);
        put_u64(&mut bytes, index);
        seal_crc(&mut bytes);
        fsx::replace(&self.dir, APPLIED, &bytes)?;
        self.applied = index;
        Ok(())
    }

    /// Syncs appended entries to disk. Only needed without `sync`, such as before a clean
    /// shutdown.
    ///
    /// # Errors
    ///
    /// [`Error::Io`] if the sync fails.
    pub fn sync(&mut self) -> Result<(), Error> {
        fsx::sync_data(&self.active().file)?;
        Ok(())
    }

    /// Starts writing a snapshot of the state machine. The writer does not borrow the
    /// storage, so it can run on another thread; hand the result to
    /// [`DiskStorage::adopt_snapshot`]. One local snapshot may be written at a time.
    ///
    /// # Errors
    ///
    /// [`Error::Io`] if the file cannot be created.
    pub fn snapshot_writer(&self) -> Result<SnapshotWriter, Error> {
        SnapshotWriter::create(&self.dir.join(SNAPSHOT_LOCAL))
    }

    /// Makes a finished local snapshot the latest one, unless a snapshot at the same or a
    /// later index already is. Returns whether it was adopted. Follow with
    /// [`Raft::compact`](crate::Raft::compact) to drop the entries it covers.
    ///
    /// # Errors
    ///
    /// [`Error::Io`] if the rename fails.
    pub fn adopt_snapshot(&mut self, snapshot: PendingSnapshot) -> Result<bool, Error> {
        let current = self.snapshot.as_ref().map_or(0, |s| s.meta.index);
        let in_log = self.term(snapshot.meta.index) == Some(snapshot.meta.term);
        if snapshot.meta.index <= current || !in_log {
            remove_if_exists(&snapshot.path)?;
            return Ok(false);
        }
        fs::rename(&snapshot.path, self.dir.join(SNAPSHOT))?;
        fsx::sync_dir(&self.dir)?;
        self.snapshot = Some(SnapshotFile {
            meta: snapshot.meta,
            file: snapshot.file,
            data_offset: SNAPSHOT_HEADER_LEN,
        });
        Ok(true)
    }

    /// A reader of the latest snapshot's data, to load it into the state machine.
    ///
    /// # Errors
    ///
    /// [`Error::Io`] if the file handle cannot be duplicated.
    pub fn snapshot_reader(&self) -> Result<Option<(SnapshotMeta, SnapshotReader)>, Error> {
        let Some(snapshot) = &self.snapshot else {
            return Ok(None);
        };
        let reader = SnapshotReader {
            file: snapshot.file.try_clone()?,
            pos: snapshot.data_offset,
            end: snapshot.data_offset + snapshot.meta.len,
        };
        Ok(Some((snapshot.meta.clone(), reader)))
    }

    fn active(&self) -> &Segment {
        self.segments.last().expect("there is always a segment")
    }

    fn segment_path(&self, first: Index) -> PathBuf {
        self.dir.join(format!("{first:020}.{SEGMENT_EXT}"))
    }

    fn open_segment_file(path: &Path) -> io::Result<File> {
        fsx::open_file(
            path,
            OpenOptions::new().read(true).append(true).create(true),
        )
    }

    fn create_segment(&mut self, first: Index) -> Result<(), Error> {
        let path = self.segment_path(first);
        let file = Self::open_segment_file(&path)?;
        file.set_len(0)?;
        fsx::sync_dir(&self.dir)?;
        self.segments.push(Segment {
            first,
            path,
            file,
            len: 0,
        });
        Ok(())
    }

    /// Replays one segment, cutting a torn tail if it is the newest one. Entries at or
    /// before the log start are checked but not kept. Returns the index that the next
    /// segment must start at.
    fn load_segment(
        &mut self,
        first: Index,
        newest: bool,
        start_matches: &mut bool,
    ) -> Result<Index, Error> {
        let path = self.segment_path(first);
        let file = Self::open_segment_file(&path)?;
        let file_len = file.metadata()?.len();

        let mut reader = BufReader::with_capacity(64 * 1024, &file);
        let mut offset = 0u64;
        let mut record = Vec::new();
        let mut index = first;
        let mut last_term = self.locs.last().map_or(0, |loc| loc.term);
        while let Some(len) = read_record(&mut reader, offset, file_len, &mut record)? {
            let entry = match decode_entry(&record) {
                Some(entry) if entry.index == index && entry.term >= last_term => entry,
                _ => {
                    return Err(Error::Corrupt {
                        path,
                        offset,
                        reason: "record passes its checksum but is not the next entry",
                    });
                }
            };
            last_term = entry.term;
            if index == self.start.0 && entry.term != self.start.1 {
                *start_matches = false;
            }
            if index > self.start.0 {
                self.locs.push(Loc {
                    term: entry.term,
                    offset,
                    config: matches!(entry.payload, Payload::Config(_)),
                });
            }
            offset += len;
            index += 1;
        }
        drop(reader);

        if offset < file_len {
            if !newest {
                return Err(Error::Corrupt {
                    path,
                    offset,
                    reason: "damaged record in a sealed segment",
                });
            }
            if let Some(bytes) = classify_tail(&file, &path, offset, file_len)? {
                self.report.discarded_tail = Some(save_discarded(&path, offset, &bytes)?);
            }
            file.set_len(offset)?;
            fsx::sync_all(&file)?;
            self.report.truncated_bytes = file_len - offset;
        }
        self.segments.push(Segment {
            first,
            path,
            file,
            len: offset,
        });
        Ok(index)
    }

    /// The segment holding entry `index`.
    fn segment_of(&self, index: Index) -> usize {
        self.segments
            .partition_point(|segment| segment.first <= index)
            - 1
    }

    fn position(&self, index: Index) -> usize {
        usize::try_from(index - self.start.0 - 1).expect("index fits in memory")
    }

    fn write_start(&mut self, index: Index, term: Term) -> Result<(), Error> {
        let mut bytes = Vec::with_capacity(28);
        put_u64(&mut bytes, START_MAGIC);
        put_u64(&mut bytes, index);
        put_u64(&mut bytes, term);
        seal_crc(&mut bytes);
        fsx::replace(&self.dir, START, &bytes)?;
        self.start = (index, term);
        Ok(())
    }

    /// Deletes every segment and starts an empty log after `index`. Segments go first and
    /// `start` last, so a crash in between leaves a log without the snapshot's last
    /// entry, which the next open discards again.
    fn discard_log(&mut self, index: Index, term: Term) -> Result<(), Error> {
        for segment in std::mem::take(&mut self.segments).iter().rev() {
            remove_if_exists(&segment.path)?;
        }
        self.locs.clear();
        self.create_segment(index + 1)?;
        self.write_start(index, term)
    }

    /// Removes every entry at `index` and above.
    fn truncate_from(&mut self, index: Index) -> Result<(), Error> {
        let keep = self.segment_of(index) + 1;
        let removed: Vec<Segment> = self.segments.drain(keep..).collect();
        // Newest first, so a crash midway leaves a prefix of the log.
        for segment in removed.iter().rev() {
            fs::remove_file(&segment.path)?;
        }
        if !removed.is_empty() {
            fsx::sync_dir(&self.dir)?;
        }
        let pos = self.position(index);
        let offset = self.locs[pos].offset;
        let segment = self
            .segments
            .last_mut()
            .expect("kept the segment holding index");
        segment.file.set_len(offset)?;
        segment.len = offset;
        self.locs.truncate(pos);
        Ok(())
    }

    fn try_append(&mut self, entries: &[Entry]) -> Result<(), Error> {
        let first = entries[0].index;
        if first <= self.last_index() {
            self.truncate_from(first)?;
        }
        let active = self.active();
        if active.len >= self.segment_bytes {
            // Sealed segments must be complete on disk: recovery never cuts them.
            fsx::sync_data(&active.file)?;
            self.create_segment(first)?;
        }

        self.buf.clear();
        let base = self.active().len;
        let mut locs = Vec::with_capacity(entries.len());
        for entry in entries {
            locs.push(Loc {
                term: entry.term,
                offset: base + self.buf.len() as u64,
                config: matches!(entry.payload, Payload::Config(_)),
            });
            encode_record(&mut self.buf, entry);
        }
        let sync = self.sync;
        let segment = self.segments.last_mut().expect("there is always a segment");
        let mut file = &segment.file;
        file.write_all(&self.buf)?;
        if sync {
            fsx::sync_data(&segment.file)?;
        }
        segment.len += self.buf.len() as u64;
        self.locs.extend(locs);
        if self.buf.capacity() > 4 * 1024 * 1024 {
            self.buf = Vec::new();
        }
        Ok(())
    }

    fn read_entry(&self, index: Index) -> Result<Entry, Error> {
        let pos = self.position(index);
        let loc = self.locs[pos];
        let n = self.segment_of(index);
        let segment = &self.segments[n];
        let end = match self.segments.get(n + 1) {
            Some(next) if next.first == index + 1 => segment.len,
            _ => self
                .locs
                .get(pos + 1)
                .map_or(segment.len, |next| next.offset),
        };
        let corrupt = |reason| Error::Corrupt {
            path: segment.path.clone(),
            offset: loc.offset,
            reason,
        };
        let mut record = vec![0; usize::try_from(end - loc.offset).expect("records are small")];
        segment.file.read_exact_at(&mut record, loc.offset)?;
        let entry = check_record(&record)
            .and_then(decode_entry)
            .ok_or_else(|| corrupt("entry changed on disk since the log was opened"))?;
        if entry.index != index || entry.term != loc.term {
            return Err(corrupt("entry changed on disk since the log was opened"));
        }
        Ok(entry)
    }

    fn try_compact(&mut self, index: Index) -> Result<(), Error> {
        let term = self.term(index).expect("compacting inside the log");
        let drop = self.position(index) + 1;
        // `start` first: a crash before the segments are deleted only leaves entries that
        // the next open skips.
        self.write_start(index, term)?;
        self.locs.drain(..drop);
        let mut removed = false;
        while self.segments.len() > 1 && self.segments[1].first <= index + 1 {
            let segment = self.segments.remove(0);
            fs::remove_file(&segment.path)?;
            removed = true;
        }
        if removed {
            fsx::sync_dir(&self.dir)?;
        }
        Ok(())
    }

    fn try_install(&mut self, incoming: Incoming) -> Result<(), Error> {
        let meta = incoming.meta;
        let (header, members) = snapshot_header(&meta);
        incoming
            .file
            .write_all_at(&members, SNAPSHOT_HEADER_LEN + meta.len)?;
        incoming.file.write_all_at(&header, 0)?;
        fsx::sync_all(&incoming.file)?;
        fs::rename(self.dir.join(SNAPSHOT_INCOMING), self.dir.join(SNAPSHOT))?;
        fsx::sync_dir(&self.dir)?;
        let (index, term) = (meta.index, meta.term);
        self.snapshot = Some(SnapshotFile {
            meta,
            file: incoming.file,
            data_offset: SNAPSHOT_HEADER_LEN,
        });
        if self.term(index) == Some(term) {
            if index > self.start.0 {
                self.try_compact(index)?;
            }
        } else {
            self.discard_log(index, term)?;
        }
        Ok(())
    }

    /// Runs a write; if it fails, refuses later writes, since the files' contents are
    /// then unknown.
    fn guard<T>(&mut self, write: impl FnOnce(&mut Self) -> Result<T, Error>) -> Result<T, Error> {
        if self.failed {
            return Err(Error::Failed);
        }
        let result = write(self);
        if result.is_err() {
            self.failed = true;
        }
        result
    }
}

impl Storage for DiskStorage {
    fn hard_state(&self) -> HardState {
        self.hard_state
    }

    fn set_hard_state(&mut self, state: HardState) -> Result<(), Error> {
        let mut bytes = Vec::with_capacity(28);
        put_u64(&mut bytes, STATE_MAGIC);
        put_u64(&mut bytes, state.term);
        put_u64(&mut bytes, state.voted_for.unwrap_or(0));
        seal_crc(&mut bytes);
        fsx::replace(&self.dir, STATE, &bytes)?;
        self.hard_state = state;
        Ok(())
    }

    fn first_index(&self) -> Index {
        self.start.0 + 1
    }

    fn last_index(&self) -> Index {
        self.start.0 + self.locs.len() as Index
    }

    fn term(&self, index: Index) -> Option<Term> {
        if index == self.start.0 {
            return Some(self.start.1);
        }
        if index < self.start.0 {
            return None;
        }
        self.locs
            .get(usize::try_from(index - self.start.0 - 1).ok()?)
            .map(|loc| loc.term)
    }

    fn entries(&self, lo: Index, hi: Index, max_bytes: usize) -> Result<Vec<Entry>, Error> {
        let mut out = Vec::new();
        let mut size = 0;
        for index in lo.max(self.first_index())..hi.min(self.last_index() + 1) {
            let entry = self.read_entry(index)?;
            size += entry.size();
            if !out.is_empty() && size > max_bytes {
                break;
            }
            out.push(entry);
        }
        Ok(out)
    }

    fn membership_entries(&self, lo: Index) -> Result<Vec<(Index, Membership)>, Error> {
        let mut found = Vec::new();
        for index in lo.max(self.first_index())..=self.last_index() {
            if !self.locs[self.position(index)].config {
                continue;
            }
            if let Payload::Config(members) = self.read_entry(index)?.payload {
                found.push((index, members));
            }
        }
        Ok(found)
    }

    fn append(&mut self, entries: &[Entry]) -> Result<(), Error> {
        let Some(first) = entries.first() else {
            return Ok(());
        };
        assert!(
            first.index > self.start.0 && first.index <= self.last_index() + 1,
            "append at {} outside the log ({}..={})",
            first.index,
            self.first_index(),
            self.last_index() + 1
        );
        self.guard(|storage| storage.try_append(entries))
    }

    fn snapshot(&self) -> Option<SnapshotMeta> {
        self.snapshot.as_ref().map(|s| s.meta.clone())
    }

    fn read_snapshot(
        &self,
        meta: &SnapshotMeta,
        offset: u64,
        max: usize,
    ) -> Result<Option<Vec<u8>>, Error> {
        let Some(snapshot) = &self.snapshot else {
            return Ok(None);
        };
        if snapshot.meta != *meta {
            return Ok(None);
        }
        let len = (meta.len.saturating_sub(offset)).min(max as u64);
        let mut data = vec![0; usize::try_from(len).expect("bounded by max")];
        snapshot
            .file
            .read_exact_at(&mut data, snapshot.data_offset + offset)?;
        Ok(Some(data))
    }

    fn receive_snapshot(
        &mut self,
        meta: &SnapshotMeta,
        offset: u64,
        data: &[u8],
    ) -> Result<u64, Error> {
        if let Some(incoming) = &mut self.incoming
            && incoming.meta == *meta
        {
            if offset == incoming.received && incoming.received + data.len() as u64 <= meta.len {
                incoming
                    .file
                    .write_all_at(data, SNAPSHOT_HEADER_LEN + offset)?;
                incoming.hasher.update(data);
                incoming.received += data.len() as u64;
            }
            return Ok(incoming.received);
        }
        if offset != 0 || data.len() as u64 > meta.len {
            return Ok(0);
        }
        let file = fsx::open_file(
            &self.dir.join(SNAPSHOT_INCOMING),
            OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true),
        )?;
        file.write_all_at(data, SNAPSHOT_HEADER_LEN)?;
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(data);
        self.incoming = Some(Incoming {
            meta: meta.clone(),
            file,
            received: data.len() as u64,
            hasher,
        });
        Ok(data.len() as u64)
    }

    fn install_snapshot(&mut self, meta: &SnapshotMeta) -> Result<bool, Error> {
        let Some(incoming) = self.incoming.take() else {
            return Ok(false);
        };
        let complete = incoming.meta == *meta
            && incoming.received == meta.len
            && incoming.hasher.clone().finalize() == meta.crc;
        if !complete {
            drop(incoming);
            remove_if_exists(&self.dir.join(SNAPSHOT_INCOMING))?;
            return Ok(false);
        }
        self.guard(|storage| storage.try_install(incoming))?;
        Ok(true)
    }

    fn compact(&mut self, index: Index) -> Result<(), Error> {
        if index <= self.start.0 {
            return Ok(());
        }
        assert!(
            index <= self.last_index(),
            "compacting past the end of the log"
        );
        self.guard(|storage| storage.try_compact(index))
    }
}

/// Writes a local snapshot; see [`DiskStorage::snapshot_writer`].
#[derive(Debug)]
pub struct SnapshotWriter {
    path: PathBuf,
    file: BufWriter<File>,
    len: u64,
    hasher: crc32fast::Hasher,
}

impl SnapshotWriter {
    fn create(path: &Path) -> Result<SnapshotWriter, Error> {
        let file = fsx::open_file(
            path,
            OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true),
        )?;
        let mut file = BufWriter::with_capacity(256 * 1024, file);
        // Room for the header, written once the data is complete.
        file.write_all(&[0; SNAPSHOT_HEADER_SIZE])?;
        Ok(SnapshotWriter {
            path: path.to_path_buf(),
            file,
            len: 0,
            hasher: crc32fast::Hasher::new(),
        })
    }

    /// Completes the snapshot of the state machine after applying entry `index`, of
    /// `term`, when the cluster was made of `members`
    /// ([`Raft::membership_at`](crate::Raft::membership_at) tells), and syncs it.
    ///
    /// # Errors
    ///
    /// [`Error::Io`] if writing or syncing fails.
    pub fn finish(
        mut self,
        index: Index,
        term: Term,
        members: Membership,
    ) -> Result<PendingSnapshot, Error> {
        let meta = SnapshotMeta {
            index,
            term,
            members,
            len: self.len,
            crc: self.hasher.finalize(),
        };
        let (header, members) = snapshot_header(&meta);
        self.file.write_all(&members)?;
        let file = self
            .file
            .into_inner()
            .map_err(io::IntoInnerError::into_error)?;
        file.write_all_at(&header, 0)?;
        fsx::sync_all(&file)?;
        Ok(PendingSnapshot {
            meta,
            path: self.path,
            file,
        })
    }
}

impl Write for SnapshotWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = self.file.write(buf)?;
        self.hasher.update(&buf[..n]);
        self.len += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

/// A finished local snapshot, waiting for [`DiskStorage::adopt_snapshot`].
#[derive(Debug)]
pub struct PendingSnapshot {
    meta: SnapshotMeta,
    path: PathBuf,
    file: File,
}

impl PendingSnapshot {
    /// The snapshot's identity.
    pub fn meta(&self) -> &SnapshotMeta {
        &self.meta
    }
}

/// Reads a snapshot's data; see [`DiskStorage::snapshot_reader`].
#[derive(Debug)]
pub struct SnapshotReader {
    file: File,
    pos: u64,
    end: u64,
}

impl Read for SnapshotReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let left = usize::try_from(self.end - self.pos).unwrap_or(usize::MAX);
        let len = buf.len().min(left);
        if len == 0 {
            return Ok(0);
        }
        let n = self.file.read_at(&mut buf[..len], self.pos)?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "snapshot file is shorter than its header says",
            ));
        }
        self.pos += n as u64;
        Ok(n)
    }
}

/// The header of snapshot `meta`, and the membership block that follows its data.
fn snapshot_header(meta: &SnapshotMeta) -> (Vec<u8>, Vec<u8>) {
    let mut members = Vec::new();
    put_members(&mut members, &meta.members);
    let mut header = Vec::with_capacity(SNAPSHOT_HEADER_SIZE);
    put_u64(&mut header, SNAPSHOT_MAGIC);
    put_u64(&mut header, meta.index);
    put_u64(&mut header, meta.term);
    put_u64(&mut header, meta.len);
    put_u32(&mut header, meta.crc);
    put_u32(
        &mut header,
        u32::try_from(members.len()).expect("memberships are small"),
    );
    put_u32(&mut header, crc32fast::hash(&members));
    seal_crc(&mut header);
    debug_assert_eq!(header.len(), SNAPSHOT_HEADER_SIZE);
    (header, members)
}

/// The metadata in a snapshot file's header, and where its data starts.
fn read_snapshot_header(file: &File) -> Result<(SnapshotMeta, u64), &'static str> {
    let mut magic = [0u8; 8];
    file.read_exact_at(&mut magic, 0)
        .map_err(|_| "snapshot is shorter than its header")?;
    let file_len = file
        .metadata()
        .map_err(|_| "cannot read the snapshot's length")?
        .len();
    let header = match u64::from_le_bytes(magic) {
        SNAPSHOT_MAGIC_V1 => {
            let mut header = [0u8; SNAPSHOT_HEADER_V1_SIZE];
            file.read_exact_at(&mut header, 0)
                .map_err(|_| "snapshot is shorter than its header")?;
            let meta = check_record_trailer(&header)
                .and_then(|body| {
                    let mut cursor = Cursor(&body[8..]);
                    let meta = SnapshotMeta {
                        index: cursor.u64()?,
                        term: cursor.u64()?,
                        members: Membership::new(),
                        len: cursor.u64()?,
                        crc: cursor.u32()?,
                    };
                    cursor.is_empty().then_some(meta)
                })
                .ok_or("malformed snapshot header")?;
            if file_len != SNAPSHOT_HEADER_V1 + meta.len {
                return Err("snapshot length does not match its header");
            }
            (meta, SNAPSHOT_HEADER_V1)
        }
        SNAPSHOT_MAGIC => {
            let mut header = [0u8; SNAPSHOT_HEADER_SIZE];
            file.read_exact_at(&mut header, 0)
                .map_err(|_| "snapshot is shorter than its header")?;
            let (index, term, len, crc, members_len, members_crc) = check_record_trailer(&header)
                .and_then(|body| {
                    let mut cursor = Cursor(&body[8..]);
                    let fields = (
                        cursor.u64()?,
                        cursor.u64()?,
                        cursor.u64()?,
                        cursor.u32()?,
                        cursor.u32()?,
                        cursor.u32()?,
                    );
                    cursor.is_empty().then_some(fields)
                })
                .ok_or("malformed snapshot header")?;
            if Some(file_len)
                != SNAPSHOT_HEADER_LEN
                    .checked_add(len)
                    .and_then(|end| end.checked_add(u64::from(members_len)))
            {
                return Err("snapshot length does not match its header");
            }
            let mut block = vec![0; members_len as usize];
            file.read_exact_at(&mut block, SNAPSHOT_HEADER_LEN + len)
                .map_err(|_| "snapshot is shorter than its header")?;
            let members = (crc32fast::hash(&block) == members_crc)
                .then(|| {
                    let mut cursor = Cursor(&block);
                    let members = cursor.members()?;
                    cursor.is_empty().then_some(members)
                })
                .flatten()
                .ok_or("malformed snapshot membership")?;
            let meta = SnapshotMeta {
                index,
                term,
                members,
                len,
                crc,
            };
            (meta, SNAPSHOT_HEADER_LEN)
        }
        _ => return Err("malformed snapshot header"),
    };
    Ok(header)
}

/// Opens the latest snapshot and checks it whole, or returns `None` if there is none.
fn open_snapshot(path: &Path) -> Result<Option<SnapshotFile>, Error> {
    let file = match fsx::open_file(path, OpenOptions::new().read(true)) {
        Ok(file) => file,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    let corrupt = |reason| Error::Corrupt {
        path: path.to_path_buf(),
        offset: 0,
        reason,
    };
    let (meta, data_offset) = read_snapshot_header(&file).map_err(corrupt)?;
    let mut reader = BufReader::with_capacity(
        256 * 1024,
        SnapshotReader {
            file: file.try_clone()?,
            pos: data_offset,
            end: data_offset + meta.len,
        },
    );
    let mut hasher = crc32fast::Hasher::new();
    loop {
        let chunk = reader.fill_buf()?;
        if chunk.is_empty() {
            break;
        }
        hasher.update(chunk);
        let n = chunk.len();
        reader.consume(n);
    }
    if hasher.finalize() != meta.crc {
        return Err(corrupt("snapshot data checksum mismatch"));
    }
    Ok(Some(SnapshotFile {
        meta,
        file,
        data_offset,
    }))
}

fn read_start(dir: &Path) -> Result<Option<(Index, Term)>, Error> {
    let path = dir.join(START);
    let Some(bytes) = fsx::read_small(&path, 64)? else {
        return Ok(None);
    };
    let decoded = check_record_trailer(&bytes).and_then(|body| {
        let mut cursor = Cursor(body);
        let magic = cursor.u64()?;
        let index = cursor.u64()?;
        let term = cursor.u64()?;
        (magic == START_MAGIC && cursor.is_empty()).then_some((index, term))
    });
    decoded.map(Some).ok_or(Error::Corrupt {
        path,
        offset: 0,
        reason: "malformed log start",
    })
}

fn remove_if_exists(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(err) if err.kind() != io::ErrorKind::NotFound => Err(err),
        _ => Ok(()),
    }
}

fn lock(dir: &Path) -> Result<File, Error> {
    let file = fsx::open_file(
        &dir.join(LOCK),
        OpenOptions::new().read(true).write(true).create(true),
    )?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(Error::AlreadyOpen(dir.to_path_buf())),
        Err(TryLockError::Error(err)) => Err(err.into()),
    }
}

fn list_segments(dir: &Path) -> Result<Vec<Index>, Error> {
    let mut firsts = Vec::new();
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name();
        let Some(name) = name.to_str() else { continue };
        if let Some(stem) = name.strip_suffix(&format!(".{SEGMENT_EXT}"))
            && stem.len() == 20
            && stem.bytes().all(|b| b.is_ascii_digit())
        {
            firsts.push(stem.parse().map_err(|_| Error::Corrupt {
                path: dir.join(name),
                offset: 0,
                reason: "segment name is out of range",
            })?);
        }
    }
    firsts.sort_unstable();
    Ok(firsts)
}

fn read_state(dir: &Path) -> Result<Option<HardState>, Error> {
    let path = dir.join(STATE);
    let Some(bytes) = fsx::read_small(&path, 64)? else {
        return Ok(None);
    };
    let decoded = check_record_trailer(&bytes).and_then(|body| {
        let mut cursor = Cursor(body);
        let magic = cursor.u64()?;
        let term = cursor.u64()?;
        let vote = cursor.u64()?;
        (magic == STATE_MAGIC && cursor.is_empty()).then_some(HardState {
            term,
            voted_for: (vote != 0).then_some(vote),
        })
    });
    decoded.map(Some).ok_or(Error::Corrupt {
        path,
        offset: 0,
        reason: "malformed term and vote",
    })
}

fn read_applied(dir: &Path) -> Result<Option<Index>, Error> {
    let path = dir.join(APPLIED);
    let Some(bytes) = fsx::read_small(&path, 64)? else {
        return Ok(None);
    };
    let decoded = check_record_trailer(&bytes).and_then(|body| {
        let mut cursor = Cursor(body);
        let magic = cursor.u64()?;
        let index = cursor.u64()?;
        (magic == APPLIED_MAGIC && cursor.is_empty()).then_some(index)
    });
    decoded.map(Some).ok_or(Error::Corrupt {
        path,
        offset: 0,
        reason: "malformed applied index",
    })
}

/// Decodes bytes holding exactly one entry.
fn decode_entry(bytes: &[u8]) -> Option<Entry> {
    let mut cursor = Cursor(bytes);
    let entry = cursor.entry()?;
    cursor.is_empty().then_some(entry)
}

/// Appends a CRC32 of `buf` to it.
fn seal_crc(buf: &mut Vec<u8>) {
    let crc = crc32fast::hash(buf);
    put_u32(buf, crc);
}

/// Splits a CRC32 trailer off `bytes` and returns the covered bytes if it matches.
fn check_record_trailer(bytes: &[u8]) -> Option<&[u8]> {
    let (body, crc) = bytes.split_last_chunk::<4>()?;
    (crc32fast::hash(body) == u32::from_le_bytes(*crc)).then_some(body)
}

fn encode_record(buf: &mut Vec<u8>, entry: &Entry) {
    let start = buf.len();
    buf.extend_from_slice(&[0; HEADER_LEN]);
    put_entry(buf, entry);
    let len = u32::try_from(buf.len() - start - HEADER_LEN).expect("entries are bounded");
    buf[start + 4..start + 8].copy_from_slice(&len.to_le_bytes());
    let crc = crc32fast::hash(&buf[start + 4..]);
    buf[start..start + 4].copy_from_slice(&crc.to_le_bytes());
}

/// The entry bytes of a whole record, if its checksum matches.
fn check_record(record: &[u8]) -> Option<&[u8]> {
    let (header, body) = record.split_first_chunk::<HEADER_LEN>()?;
    let crc = u32::from_le_bytes(header[..4].try_into().ok()?);
    let len = u32::from_le_bytes(header[4..].try_into().ok()?) as usize;
    if len != body.len() || len > MAX_ENTRY_LEN {
        return None;
    }
    (crc32fast::hash(&record[4..]) == crc).then_some(body)
}

/// Reads the record at `offset` into `record` (entry bytes only) and returns its total
/// length, or `None` if no valid record starts there.
fn read_record(
    reader: &mut impl Read,
    offset: u64,
    file_len: u64,
    record: &mut Vec<u8>,
) -> io::Result<Option<u64>> {
    let mut header = [0u8; HEADER_LEN];
    if read_up_to(reader, &mut header)? < HEADER_LEN {
        return Ok(None);
    }
    let len = u32::from_le_bytes(header[4..].try_into().expect("4 bytes")) as usize;
    let end = offset + (HEADER_LEN + len) as u64;
    if len > MAX_ENTRY_LEN || end > file_len {
        return Ok(None);
    }
    record.resize(len, 0);
    reader.read_exact(record)?;
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&header[4..]);
    hasher.update(record);
    let crc = u32::from_le_bytes(header[..4].try_into().expect("4 bytes"));
    Ok((hasher.finalize() == crc).then_some((HEADER_LEN + len) as u64))
}

/// Decides whether the bytes after the last valid record can be cut. Returns the bytes
/// to save before cutting, or `None` if they are all zeros.
fn classify_tail(
    file: &File,
    path: &Path,
    offset: u64,
    file_len: u64,
) -> Result<Option<Vec<u8>>, Error> {
    let corrupt = |reason| Error::Corrupt {
        path: path.to_path_buf(),
        offset,
        reason,
    };
    let tail_len = file_len - offset;
    if tail_len > MAX_RECORD_LEN as u64 {
        let mut chunk = vec![0u8; 64 * 1024];
        let mut at = offset;
        while at < file_len {
            let n = usize::try_from((file_len - at).min(chunk.len() as u64)).expect("small");
            file.read_exact_at(&mut chunk[..n], at)?;
            if chunk[..n].iter().any(|&b| b != 0) {
                return Err(corrupt("damaged region is longer than one record"));
            }
            at += n as u64;
        }
        return Ok(None);
    }
    let mut bytes = vec![0; usize::try_from(tail_len).expect("bounded by MAX_RECORD_LEN")];
    file.read_exact_at(&mut bytes, offset)?;
    if bytes.iter().all(|&b| b == 0) {
        return Ok(None);
    }
    // Skip the first byte: the damaged record itself starts there.
    let later_record = (1..bytes.len()).any(|start| {
        let rest = &bytes[start..];
        rest.len() >= HEADER_LEN && {
            let len = u32::from_le_bytes(rest[4..8].try_into().expect("4 bytes")) as usize;
            rest.len() >= HEADER_LEN + len
                && check_record(&rest[..HEADER_LEN + len])
                    .and_then(decode_entry)
                    .is_some()
        }
    });
    if later_record {
        return Err(corrupt("damaged record is followed by valid records"));
    }
    Ok(Some(bytes))
}

fn save_discarded(segment: &Path, offset: u64, bytes: &[u8]) -> Result<PathBuf, Error> {
    let mut name = segment.file_name().unwrap_or_default().to_os_string();
    name.push(format!(".discarded-{offset}"));
    let path = segment.with_file_name(name);
    let mut file = fsx::open_file(
        &path,
        OpenOptions::new().write(true).create(true).truncate(true),
    )?;
    io::Write::write_all(&mut file, bytes)?;
    fsx::sync_all(&file)?;
    fsx::sync_dir(segment.parent().unwrap_or(Path::new(".")))?;
    Ok(path)
}

fn read_up_to(reader: &mut impl Read, buf: &mut [u8]) -> io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match reader.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            Err(err) => return Err(err),
        }
    }
    Ok(filled)
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;
    use crate::Payload;

    fn entry(index: Index, term: Term) -> Entry {
        Entry {
            term,
            index,
            payload: Payload::Command(format!("cmd-{index}-{term}").into_bytes()),
        }
    }

    fn entries(range: std::ops::RangeInclusive<Index>, term: Term) -> Vec<Entry> {
        range.map(|index| entry(index, term)).collect()
    }

    fn all(storage: &DiskStorage) -> Vec<Entry> {
        storage
            .entries(1, storage.last_index() + 1, usize::MAX)
            .unwrap()
    }

    fn segment_files(dir: &Path) -> Vec<Index> {
        list_segments(dir).unwrap()
    }

    #[test]
    fn entries_and_votes_survive_a_reopen() {
        let dir = TempDir::new().unwrap();
        let mut storage = DiskStorage::open(dir.path(), true).unwrap();
        assert_eq!(storage.last_index(), 0);
        assert_eq!(storage.term(0), Some(0));
        storage.append(&entries(1..=3, 1)).unwrap();
        storage
            .set_hard_state(HardState {
                term: 2,
                voted_for: Some(3),
            })
            .unwrap();
        storage.save_applied(2).unwrap();
        drop(storage);

        let storage = DiskStorage::open(dir.path(), true).unwrap();
        assert_eq!(all(&storage), entries(1..=3, 1));
        assert_eq!(
            storage.hard_state(),
            HardState {
                term: 2,
                voted_for: Some(3)
            }
        );
        assert_eq!(storage.applied(), 2);
        assert_eq!(storage.recovery_report().entries, 3);
    }

    #[test]
    fn a_second_handle_is_refused() {
        let dir = TempDir::new().unwrap();
        let _storage = DiskStorage::open(dir.path(), false).unwrap();
        assert!(matches!(
            DiskStorage::open(dir.path(), false),
            Err(Error::AlreadyOpen(_))
        ));
    }

    #[test]
    fn appending_over_a_conflict_replaces_the_tail_across_segments() {
        let dir = TempDir::new().unwrap();
        // Tiny segments: every append batch starts a new one.
        let mut storage = DiskStorage::open_with(dir.path(), false, 1).unwrap();
        for i in 0..5 {
            storage.append(&entries(i * 2 + 1..=i * 2 + 2, 1)).unwrap();
        }
        assert_eq!(segment_files(dir.path()), vec![1, 3, 5, 7, 9]);

        // Segment 3 keeps entry 3; the new entries start a segment of their own.
        storage.append(&entries(4..=5, 2)).unwrap();
        assert_eq!(storage.last_index(), 5);
        assert_eq!(segment_files(dir.path()), vec![1, 3, 4]);
        let expected: Vec<Entry> = entries(1..=3, 1)
            .into_iter()
            .chain(entries(4..=5, 2))
            .collect();
        assert_eq!(all(&storage), expected);
        drop(storage);

        let storage = DiskStorage::open_with(dir.path(), false, 1).unwrap();
        assert_eq!(all(&storage), expected);
    }

    #[test]
    fn entries_stop_at_the_byte_budget_but_return_at_least_one() {
        let dir = TempDir::new().unwrap();
        let mut storage = DiskStorage::open(dir.path(), false).unwrap();
        storage.append(&entries(1..=10, 1)).unwrap();
        assert_eq!(storage.entries(2, 11, 0).unwrap(), vec![entry(2, 1)]);
        let size = entry(1, 1).size();
        assert_eq!(storage.entries(1, 11, size * 3).unwrap().len(), 3);
        assert_eq!(
            storage.entries(4, 6, usize::MAX).unwrap(),
            entries(4..=5, 1)
        );
    }

    #[test]
    fn a_torn_final_record_is_cut_and_saved() {
        let dir = TempDir::new().unwrap();
        let mut storage = DiskStorage::open(dir.path(), true).unwrap();
        storage.append(&entries(1..=3, 1)).unwrap();
        drop(storage);
        let path = dir.path().join(format!("{:020}.seg", 1));
        let len = fs::metadata(&path).unwrap().len();
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len(len - 3).unwrap();

        let storage = DiskStorage::open(dir.path(), true).unwrap();
        assert_eq!(all(&storage), entries(1..=2, 1));
        let report = storage.recovery_report();
        assert!(report.truncated_bytes > 0);
        assert!(report.discarded_tail.as_ref().unwrap().exists());
    }

    #[test]
    fn damage_followed_by_valid_records_is_corruption() {
        let dir = TempDir::new().unwrap();
        let mut storage = DiskStorage::open(dir.path(), true).unwrap();
        storage.append(&entries(1..=3, 1)).unwrap();
        drop(storage);
        let path = dir.path().join(format!("{:020}.seg", 1));
        let mut bytes = fs::read(&path).unwrap();
        bytes[HEADER_LEN + 2] ^= 0xff; // inside the first entry
        fs::write(&path, &bytes).unwrap();

        let err = DiskStorage::open(dir.path(), true).unwrap_err();
        assert!(matches!(err, Error::Corrupt { offset: 0, .. }), "{err:?}");
        assert_eq!(fs::read(&path).unwrap(), bytes, "left untouched");
    }

    #[test]
    fn damage_in_a_sealed_segment_is_corruption() {
        let dir = TempDir::new().unwrap();
        let mut storage = DiskStorage::open_with(dir.path(), false, 1).unwrap();
        storage.append(&entries(1..=2, 1)).unwrap();
        storage.append(&entries(3..=4, 1)).unwrap();
        drop(storage);
        let path = dir.path().join(format!("{:020}.seg", 1));
        let len = fs::metadata(&path).unwrap().len();
        OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(len - 1)
            .unwrap();
        assert!(matches!(
            DiskStorage::open_with(dir.path(), false, 1),
            Err(Error::Corrupt { .. })
        ));
    }

    #[test]
    fn a_damaged_vote_is_corruption() {
        let dir = TempDir::new().unwrap();
        let mut storage = DiskStorage::open(dir.path(), true).unwrap();
        storage
            .set_hard_state(HardState {
                term: 1,
                voted_for: None,
            })
            .unwrap();
        drop(storage);
        let path = dir.path().join(STATE);
        let mut bytes = fs::read(&path).unwrap();
        bytes[9] ^= 1;
        fs::write(&path, bytes).unwrap();
        assert!(matches!(
            DiskStorage::open(dir.path(), true),
            Err(Error::Corrupt { .. })
        ));
    }

    fn members() -> Membership {
        Membership::from([(1, "a:1".to_owned()), (2, "b:2".to_owned())])
    }

    fn snapshot_meta(index: Index, term: Term, data: &[u8]) -> SnapshotMeta {
        SnapshotMeta {
            index,
            term,
            members: members(),
            len: data.len() as u64,
            crc: crc32fast::hash(data),
        }
    }

    fn read_all(storage: &DiskStorage) -> (SnapshotMeta, Vec<u8>) {
        let (meta, mut reader) = storage.snapshot_reader().unwrap().unwrap();
        let mut data = Vec::new();
        reader.read_to_end(&mut data).unwrap();
        (meta, data)
    }

    fn write_local(
        storage: &DiskStorage,
        index: Index,
        term: Term,
        data: &[u8],
    ) -> PendingSnapshot {
        let mut writer = storage.snapshot_writer().unwrap();
        writer.write_all(data).unwrap();
        writer.finish(index, term, members()).unwrap()
    }

    #[test]
    fn a_local_snapshot_is_adopted_and_compacts_the_log() {
        let dir = TempDir::new().unwrap();
        let mut storage = DiskStorage::open_with(dir.path(), false, 1).unwrap();
        for i in 0..5 {
            storage.append(&entries(i * 2 + 1..=i * 2 + 2, 1)).unwrap();
        }
        let pending = write_local(&storage, 6, 1, b"state after 6");
        assert_eq!(*pending.meta(), snapshot_meta(6, 1, b"state after 6"));
        assert!(storage.adopt_snapshot(pending).unwrap());
        assert_eq!(
            read_all(&storage),
            (
                snapshot_meta(6, 1, b"state after 6"),
                b"state after 6".to_vec()
            )
        );
        let meta = storage.snapshot().unwrap();
        assert_eq!(
            storage.read_snapshot(&meta, 6, 3).unwrap(),
            Some(b"aft".to_vec())
        );
        assert_eq!(
            storage.read_snapshot(&meta, 13, 3).unwrap(),
            Some(Vec::new())
        );

        storage.compact(6).unwrap();
        assert_eq!(storage.first_index(), 7);
        assert_eq!(storage.term(6), Some(1));
        assert_eq!(storage.term(5), None);
        assert_eq!(segment_files(dir.path()), vec![7, 9]);

        // An older snapshot, or one past the log, is not adopted.
        let older = write_local(&storage, 6, 1, b"again");
        assert!(!storage.adopt_snapshot(older).unwrap());
        let unknown = write_local(&storage, 11, 1, b"future");
        assert!(!storage.adopt_snapshot(unknown).unwrap());
        assert!(!dir.path().join(SNAPSHOT_LOCAL).exists());
        drop(storage);

        let storage = DiskStorage::open_with(dir.path(), false, 1).unwrap();
        assert_eq!(storage.snapshot(), Some(meta.clone()));
        assert_eq!(storage.first_index(), 7);
        assert_eq!(all(&storage), entries(7..=10, 1));
        assert!(!storage.recovery_report().finished_install);
    }

    #[test]
    fn a_received_snapshot_keeps_the_entries_after_it() {
        let dir = TempDir::new().unwrap();
        let mut storage = DiskStorage::open_with(dir.path(), false, 1).unwrap();
        storage.append(&entries(1..=5, 1)).unwrap();
        storage.append(&entries(6..=10, 1)).unwrap();
        let data = b"the state machine after entry 8";
        let meta = snapshot_meta(8, 1, data);
        assert_eq!(storage.receive_snapshot(&meta, 0, &data[..10]).unwrap(), 10);
        // A chunk that does not follow is ignored; a repeated one too.
        assert_eq!(
            storage.receive_snapshot(&meta, 20, &data[20..]).unwrap(),
            10
        );
        assert_eq!(storage.receive_snapshot(&meta, 0, &data[..10]).unwrap(), 10);
        let len = data.len() as u64;
        assert_eq!(
            storage.receive_snapshot(&meta, 10, &data[10..]).unwrap(),
            len
        );
        assert!(storage.install_snapshot(&meta).unwrap());

        assert_eq!(storage.snapshot(), Some(meta.clone()));
        assert_eq!(storage.first_index(), 9);
        assert_eq!(all(&storage), entries(9..=10, 1));
        assert_eq!(segment_files(dir.path()), vec![6]);
        drop(storage);

        let storage = DiskStorage::open_with(dir.path(), false, 1).unwrap();
        assert_eq!(read_all(&storage), (meta, data.to_vec()));
        assert_eq!(all(&storage), entries(9..=10, 1));
        assert!(!storage.recovery_report().finished_install);
    }

    #[test]
    fn a_received_snapshot_replaces_a_conflicting_log() {
        let dir = TempDir::new().unwrap();
        let mut storage = DiskStorage::open_with(dir.path(), false, 1).unwrap();
        storage.append(&entries(1..=5, 1)).unwrap();
        storage.append(&entries(6..=10, 1)).unwrap();
        let data = b"state of term 2";
        let meta = snapshot_meta(8, 2, data);
        storage.receive_snapshot(&meta, 0, data).unwrap();
        assert!(storage.install_snapshot(&meta).unwrap());

        assert_eq!(storage.last_index(), 8);
        assert_eq!(storage.term(8), Some(2));
        assert_eq!(segment_files(dir.path()), vec![9]);
        storage.append(&entries(9..=9, 2)).unwrap();
        drop(storage);

        let storage = DiskStorage::open_with(dir.path(), false, 1).unwrap();
        assert_eq!(storage.first_index(), 9);
        assert_eq!(all(&storage), entries(9..=9, 2));
        assert_eq!(storage.snapshot(), Some(meta.clone()));
    }

    #[test]
    fn an_incomplete_or_damaged_snapshot_is_not_installed() {
        let dir = TempDir::new().unwrap();
        let mut storage = DiskStorage::open(dir.path(), false).unwrap();
        storage.append(&entries(1..=4, 1)).unwrap();
        let data = b"0123456789";
        let meta = snapshot_meta(3, 1, data);

        storage.receive_snapshot(&meta, 0, &data[..5]).unwrap();
        assert!(!storage.install_snapshot(&meta).unwrap());
        let mut wrong = data.to_vec();
        wrong[0] ^= 1;
        storage.receive_snapshot(&meta, 0, &wrong).unwrap();
        assert!(!storage.install_snapshot(&meta).unwrap());

        assert_eq!(storage.snapshot(), None);
        assert_eq!(all(&storage), entries(1..=4, 1));
        assert!(!dir.path().join(SNAPSHOT_INCOMING).exists());
        // A chunk of another snapshot, not at its start, is refused.
        assert_eq!(storage.receive_snapshot(&meta, 5, &data[5..]).unwrap(), 0);
    }

    /// A snapshot `(8, 2)` with its data, made in a directory of its own.
    fn foreign_snapshot(data: &[u8]) -> (TempDir, SnapshotMeta) {
        let dir = TempDir::new().unwrap();
        let mut storage = DiskStorage::open(dir.path(), false).unwrap();
        storage.append(&entries(1..=8, 2)).unwrap();
        let pending = write_local(&storage, 8, 2, data);
        let meta = pending.meta().clone();
        assert!(storage.adopt_snapshot(pending).unwrap());
        (dir, meta)
    }

    #[test]
    fn an_install_interrupted_before_the_log_was_discarded_is_finished() {
        let dir = TempDir::new().unwrap();
        let mut storage = DiskStorage::open_with(dir.path(), false, 1).unwrap();
        storage.append(&entries(1..=5, 1)).unwrap();
        storage.append(&entries(6..=10, 1)).unwrap();
        drop(storage);
        // The crash came right after the received snapshot was renamed into place.
        let (other, meta) = foreign_snapshot(b"newer state");
        fs::copy(other.path().join(SNAPSHOT), dir.path().join(SNAPSHOT)).unwrap();

        let storage = DiskStorage::open_with(dir.path(), false, 1).unwrap();
        assert!(storage.recovery_report().finished_install);
        assert_eq!(storage.snapshot(), Some(meta.clone()));
        assert_eq!(storage.first_index(), 9);
        assert_eq!(storage.last_index(), 8);
        assert_eq!(storage.term(8), Some(2));
        assert_eq!(segment_files(dir.path()), vec![9]);
    }

    #[test]
    fn an_install_interrupted_before_the_log_start_was_written_is_finished() {
        let dir = TempDir::new().unwrap();
        let mut storage = DiskStorage::open_with(dir.path(), false, 1).unwrap();
        storage.append(&entries(1..=5, 1)).unwrap();
        drop(storage);
        // The crash came after the old segments were deleted and the empty one created.
        let (other, meta) = foreign_snapshot(b"newer state");
        fs::copy(other.path().join(SNAPSHOT), dir.path().join(SNAPSHOT)).unwrap();
        fs::remove_file(dir.path().join(format!("{:020}.seg", 1))).unwrap();
        fs::write(dir.path().join(format!("{:020}.seg", 9)), b"").unwrap();

        let storage = DiskStorage::open_with(dir.path(), false, 1).unwrap();
        assert!(storage.recovery_report().finished_install);
        assert_eq!(storage.snapshot(), Some(meta.clone()));
        assert_eq!((storage.first_index(), storage.last_index()), (9, 8));
        drop(storage);

        // Without a snapshot to explain it, the same gap is corruption.
        fs::remove_file(dir.path().join(SNAPSHOT)).unwrap();
        fs::remove_file(dir.path().join(START)).unwrap();
        assert!(matches!(
            DiskStorage::open_with(dir.path(), false, 1),
            Err(Error::Corrupt { .. })
        ));
    }

    #[test]
    fn a_damaged_snapshot_is_corruption_and_leftovers_are_removed() {
        let dir = TempDir::new().unwrap();
        let mut storage = DiskStorage::open(dir.path(), false).unwrap();
        storage.append(&entries(1..=3, 1)).unwrap();
        let pending = write_local(&storage, 2, 1, b"some state");
        assert!(storage.adopt_snapshot(pending).unwrap());
        drop(storage);
        fs::write(dir.path().join(SNAPSHOT_INCOMING), b"partial").unwrap();
        fs::write(dir.path().join(SNAPSHOT_LOCAL), b"partial").unwrap();
        let storage = DiskStorage::open(dir.path(), false).unwrap();
        assert!(!dir.path().join(SNAPSHOT_INCOMING).exists());
        assert!(!dir.path().join(SNAPSHOT_LOCAL).exists());
        drop(storage);

        let path = dir.path().join(SNAPSHOT);
        let mut bytes = fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 1;
        fs::write(&path, &bytes).unwrap();
        assert!(matches!(
            DiskStorage::open(dir.path(), false),
            Err(Error::Corrupt { .. })
        ));
    }

    #[test]
    fn memberships_in_the_log_are_found_after_a_reopen_and_a_truncation() {
        let dir = TempDir::new().unwrap();
        let mut storage = DiskStorage::open_with(dir.path(), false, 1).unwrap();
        let config = |index: Index, members: Membership| Entry {
            term: 1,
            index,
            payload: Payload::Config(members),
        };
        storage.append(&entries(1..=3, 1)).unwrap();
        storage.append(&[config(4, members())]).unwrap();
        storage.append(&entries(5..=6, 1)).unwrap();
        let three = Membership::from([
            (1, "a".to_owned()),
            (2, "b".to_owned()),
            (3, "c".to_owned()),
        ]);
        storage.append(&[config(7, three.clone())]).unwrap();
        assert_eq!(
            storage.membership_entries(1).unwrap(),
            vec![(4, members()), (7, three.clone())]
        );
        drop(storage);

        let mut storage = DiskStorage::open_with(dir.path(), false, 1).unwrap();
        assert_eq!(storage.membership_entries(5).unwrap(), vec![(7, three)]);
        // Overwriting entry 7 drops its membership.
        storage.append(&entries(7..=8, 2)).unwrap();
        assert_eq!(storage.membership_entries(1).unwrap(), vec![(4, members())]);
    }

    #[test]
    fn a_snapshot_of_the_first_format_is_still_read() {
        let dir = TempDir::new().unwrap();
        let data = b"old snapshot data";
        {
            let mut storage = DiskStorage::open(dir.path(), false).unwrap();
            storage.append(&entries(1..=5, 1)).unwrap();
        }
        let mut header = Vec::new();
        put_u64(&mut header, SNAPSHOT_MAGIC_V1);
        put_u64(&mut header, 3);
        put_u64(&mut header, 1);
        put_u64(&mut header, data.len() as u64);
        put_u32(&mut header, crc32fast::hash(data));
        seal_crc(&mut header);
        assert_eq!(header.len(), SNAPSHOT_HEADER_V1_SIZE);
        header.extend_from_slice(data);
        fs::write(dir.path().join(SNAPSHOT), header).unwrap();

        let storage = DiskStorage::open(dir.path(), false).unwrap();
        let meta = storage.snapshot().unwrap();
        assert_eq!((meta.index, meta.term), (3, 1));
        assert!(meta.members.is_empty());
        assert_eq!(read_all(&storage).1, data);
        assert_eq!(
            storage.read_snapshot(&meta, 4, 3).unwrap(),
            Some(b"sna".to_vec())
        );
    }
}
