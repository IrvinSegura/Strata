//! Where Raft keeps its log, its vote and its latest snapshot.

use crate::{Entry, Error, HardState, Index, Membership, Payload, SnapshotMeta, Term};

/// Durable storage for a Raft node: the log, the [`HardState`] and snapshots.
///
/// Raft calls these methods synchronously and relies on each write being durable when it
/// returns, so it never acknowledges an entry or a vote that a crash could lose.
///
/// The log may start after index 1: entries up to the *log start* were compacted away,
/// and only the start's index and term are kept. Every entry before it is covered by the
/// latest snapshot.
pub trait Storage {
    /// The persisted term and vote.
    fn hard_state(&self) -> HardState;

    /// Persists the term and vote.
    ///
    /// # Errors
    ///
    /// Any storage failure.
    fn set_hard_state(&mut self, state: HardState) -> Result<(), Error>;

    /// The index of the first entry in the log: one past the log start.
    fn first_index(&self) -> Index;

    /// The index of the last entry, or the log start if the log holds no entry.
    fn last_index(&self) -> Index;

    /// The term of the entry at `index`. Known for the log start and every entry after it
    /// (`Some(0)` for index 0); `None` before the start or past the end.
    fn term(&self, index: Index) -> Option<Term>;

    /// Entries from `lo` up to, not including, `hi`. Stops once their total
    /// [`Entry::size`] passes `max_bytes`, but always returns at least one entry when
    /// `lo < hi`. Callers only ask for entries between [`Storage::first_index`] and
    /// [`Storage::last_index`].
    ///
    /// # Errors
    ///
    /// Any storage failure.
    fn entries(&self, lo: Index, hi: Index, max_bytes: usize) -> Result<Vec<Entry>, Error>;

    /// The memberships in the log from `lo` on, with their indexes, in order. The default
    /// reads every entry; a storage that can find them faster should say so.
    ///
    /// # Errors
    ///
    /// Any storage failure.
    fn membership_entries(&self, lo: Index) -> Result<Vec<(Index, Membership)>, Error> {
        let mut found = Vec::new();
        let mut next = lo.max(self.first_index());
        while next <= self.last_index() {
            let entries = self.entries(next, self.last_index() + 1, 1024 * 1024)?;
            let Some(last) = entries.last() else { break };
            next = last.index + 1;
            found.extend(entries.into_iter().filter_map(|entry| match entry.payload {
                Payload::Config(members) => Some((entry.index, members)),
                _ => None,
            }));
        }
        Ok(found)
    }

    /// Appends `entries`, which are contiguous, after removing every entry at
    /// `entries[0].index` and above. `entries[0].index` is above the log start and at
    /// most `last_index() + 1`.
    ///
    /// # Errors
    ///
    /// Any storage failure.
    fn append(&mut self, entries: &[Entry]) -> Result<(), Error>;

    /// The latest complete snapshot, if any.
    fn snapshot(&self) -> Option<SnapshotMeta>;

    /// Up to `max` bytes of the data of snapshot `meta`, from `offset`; empty at the end.
    /// `None` if `meta` is no longer the latest snapshot.
    ///
    /// # Errors
    ///
    /// Any storage failure.
    fn read_snapshot(
        &self,
        meta: &SnapshotMeta,
        offset: u64,
        max: usize,
    ) -> Result<Option<Vec<u8>>, Error>;

    /// Stores a chunk of a snapshot being received, and returns how many bytes of it are
    /// stored so far. A chunk is kept only if it starts where the stored bytes end; a
    /// chunk at offset 0 of another snapshot starts that one over.
    ///
    /// # Errors
    ///
    /// Any storage failure.
    fn receive_snapshot(
        &mut self,
        meta: &SnapshotMeta,
        offset: u64,
        data: &[u8],
    ) -> Result<u64, Error>;

    /// Makes the snapshot being received, once complete, the latest snapshot. If the log
    /// holds the snapshot's last entry with the same term, the entries after it are kept;
    /// otherwise the whole log is discarded. Either way the log then starts at the
    /// snapshot's last entry. Returns `false`, and forgets the received bytes, if they
    /// are incomplete or fail the checksum.
    ///
    /// # Errors
    ///
    /// Any storage failure.
    fn install_snapshot(&mut self, meta: &SnapshotMeta) -> Result<bool, Error>;

    /// Drops every entry up to and including `index`, which becomes the log start. Raft
    /// only calls this for an index between the log start and the latest snapshot's.
    ///
    /// # Errors
    ///
    /// Any storage failure.
    fn compact(&mut self, index: Index) -> Result<(), Error>;
}

/// [`Storage`] in memory, for tests and simulations. Survives a simulated crash when the
/// caller keeps it, through [`Raft::into_storage`](crate::Raft::into_storage).
#[derive(Debug, Clone, Default)]
pub struct MemStorage {
    hard_state: HardState,
    /// Index and term of the log start.
    start: (Index, Term),
    entries: Vec<Entry>,
    snapshot: Option<(SnapshotMeta, Vec<u8>)>,
    incoming: Option<(SnapshotMeta, Vec<u8>)>,
}

impl MemStorage {
    /// An empty log.
    pub fn new() -> Self {
        Self::default()
    }

    /// Every entry in the log, from [`Storage::first_index`].
    pub fn all_entries(&self) -> &[Entry] {
        &self.entries
    }

    /// The latest snapshot and its data.
    pub fn snapshot_data(&self) -> Option<(&SnapshotMeta, &[u8])> {
        self.snapshot
            .as_ref()
            .map(|(meta, data)| (meta, data.as_slice()))
    }

    /// Saves `data` as a snapshot of the state machine after applying entry `index`,
    /// which must be in the log, when the cluster was made of `members`
    /// ([`Raft::membership_at`](crate::Raft::membership_at) tells).
    ///
    /// # Panics
    ///
    /// If `index` is not in the log.
    pub fn create_snapshot(
        &mut self,
        index: Index,
        members: Membership,
        data: Vec<u8>,
    ) -> SnapshotMeta {
        let term = self
            .term(index)
            .expect("the snapshot's last entry is in the log");
        let meta = SnapshotMeta {
            index,
            term,
            members,
            len: data.len() as u64,
            crc: crc32fast::hash(&data),
        };
        self.snapshot = Some((meta.clone(), data));
        meta
    }

    fn position(&self, index: Index) -> usize {
        usize::try_from(index - self.start.0 - 1).expect("index fits in memory")
    }
}

impl Storage for MemStorage {
    fn hard_state(&self) -> HardState {
        self.hard_state
    }

    fn set_hard_state(&mut self, state: HardState) -> Result<(), Error> {
        self.hard_state = state;
        Ok(())
    }

    fn first_index(&self) -> Index {
        self.start.0 + 1
    }

    fn last_index(&self) -> Index {
        self.start.0 + self.entries.len() as Index
    }

    fn term(&self, index: Index) -> Option<Term> {
        if index == self.start.0 {
            return Some(self.start.1);
        }
        if index < self.start.0 || index > self.last_index() {
            return None;
        }
        Some(self.entries[self.position(index)].term)
    }

    fn entries(&self, lo: Index, hi: Index, max_bytes: usize) -> Result<Vec<Entry>, Error> {
        let mut out = Vec::new();
        let mut size = 0;
        for index in lo.max(self.first_index())..hi.min(self.last_index() + 1) {
            let entry = &self.entries[self.position(index)];
            size += entry.size();
            if !out.is_empty() && size > max_bytes {
                break;
            }
            out.push(entry.clone());
        }
        Ok(out)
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
        let keep = self.position(first.index);
        self.entries.truncate(keep);
        self.entries.extend_from_slice(entries);
        Ok(())
    }

    fn snapshot(&self) -> Option<SnapshotMeta> {
        self.snapshot.as_ref().map(|(meta, _)| meta.clone())
    }

    fn read_snapshot(
        &self,
        meta: &SnapshotMeta,
        offset: u64,
        max: usize,
    ) -> Result<Option<Vec<u8>>, Error> {
        let Some((current, data)) = &self.snapshot else {
            return Ok(None);
        };
        if current != meta {
            return Ok(None);
        }
        let start = usize::try_from(offset)
            .unwrap_or(usize::MAX)
            .min(data.len());
        let end = start.saturating_add(max).min(data.len());
        Ok(Some(data[start..end].to_vec()))
    }

    fn receive_snapshot(
        &mut self,
        meta: &SnapshotMeta,
        offset: u64,
        data: &[u8],
    ) -> Result<u64, Error> {
        match &mut self.incoming {
            Some((current, received)) if current == meta => {
                if offset == received.len() as u64 {
                    received.extend_from_slice(data);
                }
                Ok(received.len() as u64)
            }
            _ if offset == 0 => {
                self.incoming = Some((meta.clone(), data.to_vec()));
                Ok(data.len() as u64)
            }
            _ => Ok(0),
        }
    }

    fn install_snapshot(&mut self, meta: &SnapshotMeta) -> Result<bool, Error> {
        let Some((incoming, data)) = self.incoming.take() else {
            return Ok(false);
        };
        if incoming != *meta || data.len() as u64 != meta.len || crc32fast::hash(&data) != meta.crc
        {
            return Ok(false);
        }
        if self.term(meta.index) == Some(meta.term) {
            if meta.index > self.start.0 {
                let drop = self.position(meta.index) + 1;
                self.entries.drain(..drop);
            }
        } else {
            self.entries.clear();
        }
        self.start = (meta.index, meta.term);
        self.snapshot = Some((meta.clone(), data));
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
        let term = self.term(index).expect("index is in the log");
        let drop = self.position(index) + 1;
        self.entries.drain(..drop);
        self.start = (index, term);
        Ok(())
    }
}
