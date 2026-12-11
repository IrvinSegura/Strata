//! The logic of a cluster member, without threads, sockets or a clock.
//!
//! A [`Replica`] owns the [`Raft`] state machine and the database it replicates into. Its
//! host feeds it inputs — messages from peers, client writes and reads, ticks — and after
//! each batch of inputs calls [`Replica::advance`], which applies committed entries and
//! returns a [`Ready`]: the messages to send, the outcome of client requests that
//! finished, and possibly a snapshot to write in the background.
//!
//! [`Node`](crate::Node) hosts a replica on a thread, with a real clock and TCP
//! connections to its peers. The `strata-sim` crate hosts several in one process, with a
//! simulated clock and network, so the very same logic runs under injected faults.
//!
//! - A write is answered once its entry is committed and applied on this node.
//! - A read waits for a [`ReadState`](strata_raft::ReadState), which confirms with a
//!   heartbeat round that this node is still the leader, and for the database to have
//!   applied the log up to it; then the host reads the database. Reads are linearizable.
//! - On a node that is not the leader, both fail at once with the leader's id.
//!
//! - A compare-and-set is decided when its entry applies, against the database and the
//!   writes before it in the log, so every member decides it the same way. If the key
//!   does not hold the expected value, it fails with [`ClusterError::Mismatch`].
//!
//! Every batch of entries applied to the database also writes, in the same atomic batch,
//! the index and term of its last entry under [`APPLIED_KEY`]. After a restart the log is
//! applied again from there: exactly the entries the database does not hold yet. That
//! matters for compare-and-set, whose outcome depends on what the database holds; puts
//! and deletes could be replayed over newer writes harmlessly, a compare-and-set could
//! not. If the log does not hold that entry (the database comes from a backup of another
//! cluster, or the log lost entries the database kept, without `sync`), the applied index
//! the log saved is used instead: every 1024 entries with synced writes, and on a clean
//! stop.
//!
//! # Snapshots
//!
//! Every [`NodeConfig::snapshot_entries`] applied entries, the replica hands its host a
//! [`SnapshotJob`] that writes a snapshot of the database (every live key and value, in
//! key order) into
//! the Raft directory, from a consistent view taken at the applied index. Once the host
//! returns the job's outcome with [`Replica::finish_snapshot`], the replica drops the log
//! entries the snapshot covers, except the last [`NodeConfig::snapshot_keep`] ones, which
//! let a follower that is a little behind catch up from the log.
//!
//! A follower that needs entries the leader no longer has receives the leader's snapshot
//! instead and loads it into its database before it applies the entries that follow. If
//! a crash interrupts the load, or the database lost writes the log no longer holds,
//! [`Replica::open`] loads the snapshot again.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::io::BufWriter;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Instant, SystemTime};

use strata_raft::{
    DiskStorage, Entry, Index, Membership, MembershipChange, Message, NodeId, Payload,
    PendingSnapshot, ProposeError, Raft, Role, SnapshotMeta, SnapshotWriter, Storage, Term,
};
use strata_storage::{BatchOp, Db};
use tracing::{info, warn};

use crate::cluster::{NodeConfig, NodeStatus, StartError};
use crate::command::Command;
use crate::snapshot;

/// Committed entries applied per call into Raft.
const APPLY_BYTES: usize = 4 * 1024 * 1024;
/// Applied entries between two saves of the applied index, with synced writes.
const CHECKPOINT_ENTRIES: u64 = 1024;

/// Keys that start with these bytes belong to the server, not to clients: clients can
/// neither read nor write them, and scans skip them. They sort after any key that does
/// not start with `0xff`.
pub const RESERVED_PREFIX: &[u8] = b"\xff\x00strata/";
/// Where a cluster member's database records the last log entry applied to it: its index
/// and term, as two big-endian `u64`.
pub const APPLIED_KEY: &[u8] = b"\xff\x00strata/applied";

/// Identifies a client request handed to a [`Replica`]; chosen by the host, and echoed in
/// the request's outcome.
pub type RequestId = u64;

/// Why a client request was not served.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ClusterError {
    /// This node is not the leader; the leader it knows of, if any. The request was not
    /// applied.
    #[error("not the leader")]
    NotLeader(Option<NodeId>),
    /// Leadership was lost before the write committed: it may or may not take effect.
    #[error("leadership changed before the write committed")]
    Indeterminate,
    /// The node stopped or failed. A write may or may not take effect.
    #[error("the node stopped: {0}")]
    Stopped(String),
    /// A membership change was refused: another one is in progress. Nothing was done.
    #[error("{0}")]
    Busy(String),
    /// A membership change was refused: it does not apply to the current members.
    #[error("{0}")]
    Invalid(String),
    /// A compare-and-set did not write: the key did not hold the expected value. It
    /// holds this one, or nothing.
    #[error("the key does not hold the expected value")]
    Mismatch(Option<Vec<u8>>),
}

/// The outcome of a client request.
pub type Outcome = Result<(), ClusterError>;

/// Why a [`Replica`] failed. After an error the replica must be dropped and its pending
/// messages not sent; reopening it from disk recovers.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ReplicaError {
    /// The Raft log failed.
    #[error(transparent)]
    Raft(#[from] strata_raft::Error),
    /// The database failed.
    #[error(transparent)]
    Db(#[from] strata_storage::Error),
    /// A snapshot received from the leader could not be loaded into the database.
    #[error("cannot load a snapshot into the database: {0}")]
    Snapshot(#[source] snapshot::Error),
    /// A committed entry is not a valid command.
    #[error("committed entry {0} is not a valid command")]
    InvalidEntry(Index),
}

/// What a [`Replica`] asks its host to do, returned by [`Replica::advance`].
#[derive(Debug, Default)]
#[non_exhaustive]
pub struct Ready {
    /// Messages to send to peers. Any of them may be lost.
    pub messages: Vec<Message>,
    /// Client requests that finished. A successful read means the host may now read the
    /// database.
    pub outcomes: Vec<(RequestId, Outcome)>,
    /// A snapshot to write, off the thread that drives the replica; hand its outcome to
    /// [`Replica::finish_snapshot`].
    pub snapshot: Option<SnapshotJob>,
}

/// A snapshot of the database to write; see [`Replica`].
#[derive(Debug)]
pub struct SnapshotJob {
    view: strata_storage::Snapshot,
    writer: SnapshotWriter,
    index: Index,
    term: Term,
    members: Membership,
    cancel: Arc<AtomicBool>,
}

impl SnapshotJob {
    /// The last log entry the snapshot covers.
    pub fn index(&self) -> Index {
        self.index
    }

    /// A flag that makes [`SnapshotJob::run`] give up once set.
    pub fn cancel_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.cancel)
    }

    /// Writes the snapshot and syncs it.
    pub fn run(self) -> SnapshotOutcome {
        let started = Instant::now();
        let mut out = BufWriter::with_capacity(256 * 1024, self.writer);
        let result = snapshot::write(self.view, &mut out, &self.cancel).and_then(|keys| {
            let writer = out
                .into_inner()
                .map_err(std::io::IntoInnerError::into_error)?;
            Ok((writer.finish(self.index, self.term, self.members)?, keys))
        });
        SnapshotOutcome { result, started }
    }
}

/// The outcome of a [`SnapshotJob`].
#[derive(Debug)]
pub struct SnapshotOutcome {
    /// The snapshot, with the number of keys in it.
    result: Result<(PendingSnapshot, u64), snapshot::Error>,
    started: Instant,
}

impl SnapshotOutcome {
    /// A job that could not run.
    pub(crate) fn failed(reason: impl Into<snapshot::Error>) -> SnapshotOutcome {
        SnapshotOutcome {
            result: Err(reason.into()),
            started: Instant::now(),
        }
    }
}

/// A cluster member's logic; see the [module documentation](self).
#[derive(Debug)]
pub struct Replica {
    raft: Raft<DiskStorage>,
    db: Arc<Db>,
    /// Writes proposed by this node, by log index, with the term they were proposed in.
    pending_writes: BTreeMap<Index, (Term, RequestId)>,
    /// Reads waiting for leadership to be confirmed, by read context.
    pending_reads: BTreeMap<u64, RequestId>,
    /// Reads waiting for the database to apply the log up to an index.
    waiting_reads: Vec<(Index, RequestId)>,
    /// Outcomes not yet handed to the host.
    outcomes: Vec<(RequestId, Outcome)>,
    next_ctx: u64,
    applied: Index,
    /// The applied index last saved.
    checkpointed: Index,
    sync: bool,
    last_role: Role,
    last_leader: Option<NodeId>,
    snapshot_entries: u64,
    snapshot_keep: u64,
    /// The applied index at which to start the next snapshot.
    next_snapshot: Index,
    /// Whether a [`SnapshotJob`] is out with the host.
    snapshot_running: bool,
}

impl Replica {
    /// Opens the Raft log in `raft_dir` and recovers: loads the latest snapshot into `db`
    /// if the database misses entries the log no longer holds.
    ///
    /// # Errors
    ///
    /// [`StartError`] if the configuration is invalid, the log cannot be opened or the
    /// snapshot cannot be loaded.
    pub fn open(config: &NodeConfig, db: Arc<Db>, raft_dir: &Path) -> Result<Replica, StartError> {
        let mut storage = DiskStorage::open(raft_dir, config.sync)?;
        let bootstrap = bootstrap_members(raft_dir, &config.members)?;
        let report = storage.recovery_report().clone();
        if let Some(path) = &report.discarded_tail {
            warn!(
                bytes = report.truncated_bytes,
                copy = %path.display(),
                "cut a torn write from the end of the Raft log"
            );
        }
        if report.finished_install {
            info!("finished installing a snapshot that a crash interrupted");
        }
        let mut applied = database_position(&db, &storage)?.unwrap_or(storage.applied());
        // The database misses entries that the log no longer holds: a crash interrupted
        // loading a snapshot, or the database lost writes without `sync`.
        if let Some(meta) = storage.snapshot()
            && meta.index > applied
        {
            load_snapshot(&db, &storage, &meta, config.sync).map_err(StartError::Snapshot)?;
            storage.save_applied(meta.index)?;
            applied = meta.index;
        }
        let seed = config.seed.unwrap_or_else(|| {
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .map_or(0, |elapsed| {
                    elapsed.as_secs() ^ u64::from(elapsed.subsec_nanos())
                })
        });
        let raft_config = strata_raft::Config::with_members(config.id, bootstrap)
            .ticks(config.election_ticks, config.heartbeat_ticks)
            .applied(applied)
            .seed(seed);
        let raft = Raft::new(&raft_config, storage)?;
        info!(
            id = config.id,
            members = raft.membership().len(),
            entries = report.entries,
            applied,
            term = raft.term(),
            "Raft log opened"
        );
        let last_snapshot = raft.storage().snapshot().map_or(0, |meta| meta.index);
        Ok(Replica {
            raft,
            db,
            pending_writes: BTreeMap::new(),
            pending_reads: BTreeMap::new(),
            waiting_reads: Vec::new(),
            outcomes: Vec::new(),
            next_ctx: 0,
            applied,
            checkpointed: applied,
            sync: config.sync,
            last_role: Role::Follower,
            last_leader: None,
            snapshot_entries: config.snapshot_entries,
            snapshot_keep: config.snapshot_keep,
            next_snapshot: last_snapshot.max(applied) + config.snapshot_entries,
            snapshot_running: false,
        })
    }

    /// This node's id.
    pub fn id(&self) -> NodeId {
        self.raft.id()
    }

    /// The database the replica applies the log to.
    pub fn db(&self) -> &Arc<Db> {
        &self.db
    }

    /// The node's current state. `failure` is always `None`: a replica that failed
    /// returned an error instead.
    pub fn status(&self) -> NodeStatus {
        let status = self.raft.status();
        NodeStatus {
            role: status.role,
            term: status.term,
            leader: status.leader,
            commit: status.commit,
            applied: self.applied,
            last_index: status.last_index,
            snapshot: self.raft.storage().snapshot().map_or(0, |meta| meta.index),
            members: self.raft.membership().clone(),
            failure: None,
        }
    }

    /// The members of the cluster as this node sees them, with their addresses.
    pub fn members(&self) -> &Membership {
        self.raft.membership()
    }

    /// Advances the replica's clock by one tick.
    ///
    /// # Errors
    ///
    /// [`ReplicaError`] if the Raft log fails.
    pub fn tick(&mut self) -> Result<(), ReplicaError> {
        Ok(self.raft.tick()?)
    }

    /// Handles a message from a peer.
    ///
    /// # Errors
    ///
    /// [`ReplicaError`] if the Raft log fails.
    pub fn step(&mut self, message: Message) -> Result<(), ReplicaError> {
        Ok(self.raft.step(message)?)
    }

    /// Proposes writes, each an encoded [`Command`], with one append and
    /// one sync. Each finishes once its entry is applied here, or fails.
    ///
    /// # Errors
    ///
    /// [`ReplicaError`] if the Raft log fails.
    pub fn propose(&mut self, writes: Vec<(RequestId, Vec<u8>)>) -> Result<(), ReplicaError> {
        if writes.is_empty() {
            return Ok(());
        }
        let (ids, commands): (Vec<_>, Vec<_>) = writes.into_iter().unzip();
        match self.raft.propose(commands) {
            Ok(first) => {
                let term = self.raft.term();
                for (index, id) in (first..).zip(ids) {
                    self.pending_writes.insert(index, (term, id));
                }
                Ok(())
            }
            Err(ProposeError::NotLeader(err)) => {
                let outcome = Err(ClusterError::NotLeader(err.leader));
                self.outcomes
                    .extend(ids.into_iter().map(|id| (id, outcome.clone())));
                Ok(())
            }
            Err(ProposeError::Storage(err)) => Err(err.into()),
            // Too large: commands are checked before they get here.
            Err(err) => {
                let outcome = Err(ClusterError::Stopped(err.to_string()));
                self.outcomes
                    .extend(ids.into_iter().map(|id| (id, outcome.clone())));
                Ok(())
            }
        }
    }

    /// Proposes a membership change; it finishes once committed and applied here.
    ///
    /// # Errors
    ///
    /// [`ReplicaError`] if the Raft log fails.
    pub fn change_membership(
        &mut self,
        id: RequestId,
        change: MembershipChange,
    ) -> Result<(), ReplicaError> {
        let outcome = match self.raft.propose_membership(change) {
            Ok(index) => {
                self.pending_writes.insert(index, (self.raft.term(), id));
                return Ok(());
            }
            Err(ProposeError::NotLeader(err)) => ClusterError::NotLeader(err.leader),
            Err(ProposeError::Storage(err)) => return Err(err.into()),
            Err(ProposeError::InvalidChange(reason)) => ClusterError::Invalid(reason),
            Err(err) => ClusterError::Busy(err.to_string()),
        };
        self.outcomes.push((id, Err(outcome)));
        Ok(())
    }

    /// Asks for a linearizable read. Its success means the database may be read.
    pub fn read(&mut self, id: RequestId) {
        let ctx = self.next_ctx;
        self.next_ctx += 1;
        match self.raft.read_index(ctx) {
            Ok(()) => {
                self.pending_reads.insert(ctx, id);
            }
            Err(err) => self
                .outcomes
                .push((id, Err(ClusterError::NotLeader(err.leader)))),
        }
    }

    /// Applies what was committed, and returns what the host must do.
    ///
    /// # Errors
    ///
    /// [`ReplicaError`] if the Raft log or the database fails.
    pub fn advance(&mut self) -> Result<Ready, ReplicaError> {
        let messages = self.raft.take_messages();

        // Received from the leader: it replaces the database before later entries apply.
        if let Some(meta) = self.raft.take_snapshot() {
            load_snapshot(&self.db, self.raft.storage(), &meta, self.sync)
                .map_err(ReplicaError::Snapshot)?;
            self.applied = meta.index;
            self.save_applied()?;
            self.next_snapshot = meta.index + self.snapshot_entries;
        }
        loop {
            let entries = self.raft.take_committed(APPLY_BYTES)?;
            if entries.is_empty() {
                break;
            }
            self.apply(&entries)?;
        }
        let snapshot = if !self.snapshot_running && self.applied >= self.next_snapshot {
            self.start_snapshot()
        } else {
            None
        };

        for read in self.raft.take_read_states() {
            let Some(id) = self.pending_reads.remove(&read.ctx) else {
                continue;
            };
            match read.index {
                Some(index) => self.waiting_reads.push((index, id)),
                None => self
                    .outcomes
                    .push((id, Err(ClusterError::NotLeader(self.raft.leader())))),
            }
        }
        let applied = self.applied;
        let (ready, waiting) = std::mem::take(&mut self.waiting_reads)
            .into_iter()
            .partition::<Vec<_>, _>(|&(index, _)| index <= applied);
        self.waiting_reads = waiting;
        self.outcomes
            .extend(ready.into_iter().map(|(_, id)| (id, Ok(()))));

        if self.raft.role() != Role::Leader && !self.pending_writes.is_empty() {
            for (_, (_, id)) in std::mem::take(&mut self.pending_writes) {
                self.outcomes.push((id, Err(ClusterError::Indeterminate)));
            }
        }

        if self.sync && self.applied - self.checkpointed >= CHECKPOINT_ENTRIES {
            self.checkpoint()?;
        }
        self.log_role_change();
        Ok(Ready {
            messages,
            outcomes: std::mem::take(&mut self.outcomes),
            snapshot,
        })
    }

    /// Makes a snapshot written by a [`SnapshotJob`] the latest one, and compacts the log.
    /// A snapshot that failed is logged, and another is tried after more entries.
    ///
    /// # Errors
    ///
    /// [`ReplicaError`] if the Raft log fails.
    pub fn finish_snapshot(&mut self, outcome: SnapshotOutcome) -> Result<(), ReplicaError> {
        self.snapshot_running = false;
        let (pending, keys) = match outcome.result {
            Ok(done) => done,
            Err(err) => {
                warn!(%err, "could not write a snapshot");
                return Ok(());
            }
        };
        let (index, len) = (pending.meta().index, pending.meta().len);
        // Saved first, so a snapshot is never ahead of the applied index on disk, which
        // would make the next start load it again.
        self.checkpoint()?;
        if self.raft.storage_mut().adopt_snapshot(pending)? {
            self.raft
                .compact(index.saturating_sub(self.snapshot_keep))?;
            info!(
                index,
                bytes = len,
                keys,
                elapsed_ms = outcome.started.elapsed().as_millis(),
                "saved a snapshot"
            );
        }
        Ok(())
    }

    /// Fails every request in progress with `err`, and returns their outcomes.
    pub fn fail_pending(&mut self, err: &ClusterError) -> Vec<(RequestId, Outcome)> {
        let mut outcomes = std::mem::take(&mut self.outcomes);
        let writes = std::mem::take(&mut self.pending_writes).into_values();
        let reads = std::mem::take(&mut self.pending_reads).into_values();
        let waiting = self.waiting_reads.drain(..).map(|(_, id)| id);
        let ids = writes.map(|(_, id)| id).chain(reads).chain(waiting);
        outcomes.extend(ids.map(|id| (id, Err(err.clone()))));
        outcomes
    }

    /// Makes everything durable before a clean stop: syncs the log and saves the applied
    /// index, so the next start does not replay the log.
    ///
    /// # Errors
    ///
    /// [`ReplicaError`] if a sync or a write fails.
    pub fn close(&mut self) -> Result<(), ReplicaError> {
        if !self.sync {
            self.raft.storage_mut().sync()?;
        }
        self.checkpoint()
    }

    /// Applies committed entries to the database in one batch, with the position they
    /// bring it to: one sync.
    fn apply(&mut self, entries: &[Entry]) -> Result<(), ReplicaError> {
        let Some(last) = entries.last() else {
            return Ok(());
        };
        let mut ops = Vec::with_capacity(entries.len() + 1);
        // What the batch writes so far, so a compare-and-set sees the entries before it.
        let mut written: HashMap<&[u8], Option<&[u8]>> = HashMap::new();
        let mut mismatches = BTreeMap::new();
        for entry in entries {
            let Payload::Command(data) = &entry.payload else {
                continue;
            };
            let (key, value) = match Command::decode(data) {
                Some(Command::Put { key, value }) => (key, Some(value)),
                Some(Command::Delete { key }) => (key, None),
                Some(Command::CompareAndSet {
                    key,
                    expected,
                    value,
                }) => {
                    let current = match written.get(key) {
                        Some(value) => value.map(Cow::Borrowed),
                        None => self.db.get(key)?.map(Cow::Owned),
                    };
                    if current.as_deref() != expected {
                        mismatches.insert(entry.index, current.map(Cow::into_owned));
                        continue;
                    }
                    (key, value)
                }
                None => return Err(ReplicaError::InvalidEntry(entry.index)),
            };
            written.insert(key, value);
            ops.push(match value {
                Some(value) => BatchOp::Put { key, value },
                None => BatchOp::Delete { key },
            });
        }
        let position = encode_position(last.index, last.term);
        ops.push(BatchOp::Put {
            key: APPLIED_KEY,
            value: &position,
        });
        self.db.write_batch(&ops)?;
        for entry in entries {
            self.applied = entry.index;
            if let Some((term, id)) = self.pending_writes.remove(&entry.index) {
                // Another leader's entry took this index: ours was dropped.
                let outcome = if term != entry.term {
                    Err(ClusterError::Indeterminate)
                } else if let Some(current) = mismatches.remove(&entry.index) {
                    Err(ClusterError::Mismatch(current))
                } else {
                    Ok(())
                };
                self.outcomes.push((id, outcome));
            }
        }
        Ok(())
    }

    /// Saves the applied index, after making the database hold everything up to it.
    fn checkpoint(&mut self) -> Result<(), ReplicaError> {
        if self.applied == self.checkpointed {
            return Ok(());
        }
        if !self.sync {
            // The applied index must never be past the end of the log on disk, or a power
            // loss leaves a node that cannot start.
            self.raft.storage_mut().sync()?;
            self.db.flush()?;
        }
        self.save_applied()
    }

    /// Saves the applied index, which the database already holds durably.
    fn save_applied(&mut self) -> Result<(), ReplicaError> {
        self.raft.storage_mut().save_applied(self.applied)?;
        self.checkpointed = self.applied;
        Ok(())
    }

    /// Prepares a snapshot of the database at the applied index. A failure is logged and
    /// retried after more entries.
    fn start_snapshot(&mut self) -> Option<SnapshotJob> {
        self.next_snapshot = self.applied + self.snapshot_entries;
        let index = self.applied;
        let term = self.raft.storage().term(index)?;
        // The database holds exactly the entries up to `index`: only the replica writes.
        let view = match self.db.snapshot() {
            Ok(view) => view,
            Err(err) => {
                warn!(%err, "cannot start a snapshot");
                return None;
            }
        };
        let writer = match self.raft.storage().snapshot_writer() {
            Ok(writer) => writer,
            Err(err) => {
                warn!(%err, "cannot start a snapshot");
                return None;
            }
        };
        self.snapshot_running = true;
        Some(SnapshotJob {
            view,
            writer,
            index,
            term,
            members: self.raft.membership_at(index),
            cancel: Arc::new(AtomicBool::new(false)),
        })
    }

    fn log_role_change(&mut self) {
        let status = self.raft.status();
        if status.role == self.last_role && status.leader == self.last_leader {
            return;
        }
        match status.role {
            Role::Leader => info!(term = status.term, "became the leader"),
            Role::Follower => {
                if let Some(leader) = status.leader {
                    info!(term = status.term, leader, "following a leader");
                } else {
                    info!(term = status.term, "no leader");
                }
            }
            Role::PreCandidate | Role::Candidate => {}
        }
        self.last_role = status.role;
        self.last_leader = status.leader;
    }
}

/// The value of [`APPLIED_KEY`] for entry `index` of term `term`.
fn encode_position(index: Index, term: Term) -> [u8; 16] {
    let mut bytes = [0; 16];
    bytes[..8].copy_from_slice(&index.to_be_bytes());
    bytes[8..].copy_from_slice(&term.to_be_bytes());
    bytes
}

/// The last log entry the database holds, if it says so and `storage` holds that same
/// entry, or a snapshot that ends with it.
fn database_position(db: &Db, storage: &DiskStorage) -> Result<Option<Index>, StartError> {
    let Some(bytes) = db.get(APPLIED_KEY).map_err(StartError::Db)? else {
        return Ok(None);
    };
    let Ok(bytes) = <[u8; 16]>::try_from(bytes.as_slice()) else {
        warn!("ignoring a malformed applied position in the database");
        return Ok(None);
    };
    let index = Index::from_be_bytes(bytes[..8].try_into().expect("8 bytes"));
    let term = Term::from_be_bytes(bytes[8..].try_into().expect("8 bytes"));
    let in_log = storage.term(index) == Some(term) && index <= storage.last_index();
    let in_snapshot = storage
        .snapshot()
        .is_some_and(|meta| meta.index == index && meta.term == term);
    if in_log || in_snapshot {
        Ok(Some(index))
    } else {
        warn!(
            index,
            term,
            "the database was written from another log, or this log lost entries it \
             applied; applying the log again from the applied index it saved"
        );
        Ok(None)
    }
}

/// Makes `db` hold the contents of snapshot `meta`, the storage's latest.
/// The file that keeps the members a node first started with.
const BOOTSTRAP_FILE: &str = "BOOTSTRAP";

/// The members the cluster started with: saved in `raft_dir` on the first start and read
/// back on later ones, since the log's membership entries are changes from them. Starting
/// again with other members would rewrite that history, so they are ignored.
fn bootstrap_members(raft_dir: &Path, members: &Membership) -> Result<Membership, StartError> {
    let path = raft_dir.join(BOOTSTRAP_FILE);
    let invalid = |reason: String| StartError::Config(format!("{}: {reason}", path.display()));
    match std::fs::read_to_string(&path) {
        Ok(text) => {
            let mut saved = Membership::new();
            for line in text.lines().filter(|line| !line.is_empty()) {
                let (id, addr) = line
                    .split_once('=')
                    .ok_or_else(|| invalid(format!("malformed line {line:?}")))?;
                let id = id
                    .parse()
                    .map_err(|_| invalid(format!("malformed node id {id:?}")))?;
                saved.insert(id, addr.to_owned());
            }
            if !members.is_empty() && *members != saved {
                warn!(
                    "ignoring the members given at start: the cluster's membership is kept in \
                     its log, from the members it first started with"
                );
            }
            Ok(saved)
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            let mut text = String::new();
            for (id, addr) in members {
                if addr.contains(['\n', '\r']) {
                    return Err(StartError::Config(format!(
                        "the address of node {id} holds a line break"
                    )));
                }
                let _ = writeln!(text, "{id}={addr}");
            }
            let tmp = raft_dir.join(format!("{BOOTSTRAP_FILE}.tmp"));
            let save = || -> std::io::Result<()> {
                let mut file = strata_fs::open_file(
                    &tmp,
                    std::fs::OpenOptions::new()
                        .write(true)
                        .create(true)
                        .truncate(true),
                )?;
                std::io::Write::write_all(&mut file, text.as_bytes())?;
                strata_fs::sync_all(&file)?;
                std::fs::rename(&tmp, &path)?;
                strata_fs::sync_dir(raft_dir)
            };
            save().map_err(|err| invalid(format!("cannot save: {err}")))?;
            Ok(members.clone())
        }
        Err(err) => Err(invalid(format!("cannot read: {err}"))),
    }
}

fn load_snapshot(
    db: &Db,
    storage: &DiskStorage,
    meta: &SnapshotMeta,
    sync: bool,
) -> Result<(), snapshot::Error> {
    let started = Instant::now();
    let (latest, reader) = storage
        .snapshot_reader()?
        .ok_or("the snapshot to load is missing")?;
    if latest != *meta {
        return Err(format!("expected snapshot {meta:?}, found {latest:?}").into());
    }
    let loaded = snapshot::load(db, reader)?;
    // What the database holds must be durable before the applied index says so.
    if !sync {
        db.flush()?;
    }
    info!(
        index = meta.index,
        bytes = meta.len,
        keys = loaded.keys,
        written = loaded.written,
        deleted = loaded.deleted,
        elapsed_ms = started.elapsed().as_millis(),
        "loaded a snapshot into the database"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::time::Duration;

    use strata_storage::{Durability, Options};
    use tempfile::TempDir;

    use super::*;

    fn put(index: Index, key: &str) -> Entry {
        Entry {
            term: 1,
            index,
            payload: Payload::Command(
                Command::Put {
                    key: key.as_bytes(),
                    value: b"v",
                }
                .encode(),
            ),
        }
    }

    #[test]
    fn a_snapshot_ahead_of_the_database_is_loaded_on_open() {
        let dir = TempDir::new().unwrap();
        let options = Options::default().durability(Durability::Buffered);
        // The log holds puts of k1 to k6 and a snapshot after the fourth, but the
        // database only saw a write the snapshot overrides: a crash interrupted loading it.
        let raft_dir = dir.path().join("raft");
        {
            let source = Db::open(dir.path().join("source"), &options).unwrap();
            for key in ["k1", "k2", "k3", "k4"] {
                source.put(key.as_bytes(), b"v").unwrap();
            }
            let mut storage = DiskStorage::open(&raft_dir, true).unwrap();
            let entries: Vec<Entry> = (1..=6).map(|i| put(i, &format!("k{i}"))).collect();
            storage.append(&entries).unwrap();
            let mut writer = storage.snapshot_writer().unwrap();
            snapshot::write(
                source.snapshot().unwrap(),
                &mut writer,
                &AtomicBool::new(false),
            )
            .unwrap();
            writer.flush().unwrap();
            assert!(
                storage
                    .adopt_snapshot(
                        writer
                            .finish(4, 1, BTreeMap::from([(1, "127.0.0.1:1".to_owned())]))
                            .unwrap()
                    )
                    .unwrap()
            );
            storage.compact(4).unwrap();
        }
        let db = Arc::new(Db::open(dir.path().join("kv"), &options).unwrap());
        db.put(b"stale", b"x").unwrap();

        let members = BTreeMap::from([(1, "127.0.0.1:1".to_owned())]);
        let config = NodeConfig::new(1, members)
            .tick(Duration::from_millis(5))
            .seed(1);
        let mut replica = Replica::open(&config, Arc::clone(&db), &raft_dir).unwrap();
        assert_eq!(replica.status().snapshot, 4);
        // The snapshot is loaded on open; the entries after it once a leader commits them.
        assert_eq!(db.get(b"stale").unwrap(), None);
        for _ in 0..100 {
            replica.tick().unwrap();
            replica.advance().unwrap();
            if replica.status().applied >= 6 {
                break;
            }
        }
        assert!(replica.status().applied >= 6);
        for i in 1..=6 {
            assert_eq!(
                db.get(format!("k{i}").as_bytes()).unwrap(),
                Some(b"v".to_vec())
            );
        }
    }

    /// Ticks and advances `replica` until `done`, collecting the outcomes.
    fn drive(replica: &mut Replica, done: impl Fn(&Replica) -> bool) -> Vec<(RequestId, Outcome)> {
        let mut outcomes = Vec::new();
        for _ in 0..500 {
            replica.tick().unwrap();
            outcomes.extend(replica.advance().unwrap().outcomes);
            if done(replica) {
                return outcomes;
            }
        }
        panic!("the replica never got there: {:?}", replica.status());
    }

    fn cas(key: &[u8], expected: &[u8], value: &[u8]) -> Vec<u8> {
        Command::CompareAndSet {
            key,
            expected: Some(expected),
            value: Some(value),
        }
        .encode()
    }

    #[test]
    fn compare_and_set_is_not_replayed_over_newer_writes_after_a_crash() {
        let dir = TempDir::new().unwrap();
        let options = Options::default().durability(Durability::Sync);
        let raft_dir = dir.path().join("raft");
        let members = BTreeMap::from([(1, "127.0.0.1:1".to_owned())]);
        let config = NodeConfig::new(1, members)
            .tick(Duration::from_millis(5))
            .seed(3);
        let open = |db: &Arc<Db>| Replica::open(&config, Arc::clone(db), &raft_dir).unwrap();
        let caught_up = |replica: &Replica| {
            let status = replica.status();
            status.role == Role::Leader && status.applied == status.last_index
        };

        let db = Arc::new(Db::open(dir.path().join("kv"), &options).unwrap());
        let mut replica = open(&db);
        drive(&mut replica, caught_up);
        let put = Command::Put {
            key: b"k",
            value: b"a",
        };
        replica.propose(vec![(1, put.encode())]).unwrap();
        drive(&mut replica, caught_up);
        // The log saves the applied index here, as it does every 1024 entries.
        replica.close().unwrap();
        let checkpoint = replica.status().applied;
        // Fails, since k holds a; then succeeds. Replayed over b, the first would succeed
        // and the second fail, leaving c.
        let writes = vec![(2, cas(b"k", b"b", b"c")), (3, cas(b"k", b"a", b"b"))];
        replica.propose(writes).unwrap();
        let mut outcomes = drive(&mut replica, caught_up);
        outcomes.sort_by_key(|(id, _)| *id);
        assert_eq!(
            outcomes,
            [
                (2, Err(ClusterError::Mismatch(Some(b"a".to_vec())))),
                (3, Ok(()))
            ]
        );
        assert_eq!(db.get(b"k").unwrap(), Some(b"b".to_vec()));
        // A crash: no clean stop, so the log saved no applied index since.
        assert_eq!(replica.raft.storage().applied(), checkpoint);
        drop(replica);

        let mut replica = open(&db);
        drive(&mut replica, caught_up);
        assert_eq!(db.get(b"k").unwrap(), Some(b"b".to_vec()));
        drop(replica);

        // Without the position the database records, the log is replayed from the saved
        // applied index, over b: this is what it prevents.
        db.delete(APPLIED_KEY).unwrap();
        let mut replica = open(&db);
        drive(&mut replica, caught_up);
        assert_eq!(db.get(b"k").unwrap(), Some(b"c".to_vec()));
    }

    #[test]
    fn a_position_from_another_log_is_ignored() {
        let dir = TempDir::new().unwrap();
        let options = Options::default().durability(Durability::Sync);
        let db = Arc::new(Db::open(dir.path().join("kv"), &options).unwrap());
        // A database restored from another cluster's member, which applied 500 entries.
        db.put(APPLIED_KEY, &encode_position(500, 9)).unwrap();
        let members = BTreeMap::from([(1, "127.0.0.1:1".to_owned())]);
        let config = NodeConfig::new(1, members)
            .tick(Duration::from_millis(5))
            .seed(4);
        let mut replica =
            Replica::open(&config, Arc::clone(&db), &dir.path().join("raft")).unwrap();
        assert_eq!(replica.status().applied, 0);
        drive(&mut replica, |replica| {
            replica.status().role == Role::Leader
        });
        let put = Command::Put {
            key: b"k",
            value: b"v",
        };
        replica.propose(vec![(1, put.encode())]).unwrap();
        drive(&mut replica, |replica| {
            replica.status().applied == replica.status().last_index
        });
        assert_eq!(db.get(b"k").unwrap(), Some(b"v".to_vec()));
    }

    #[test]
    fn requests_in_progress_fail_together() {
        let dir = TempDir::new().unwrap();
        let options = Options::default().durability(Durability::Buffered);
        let db = Arc::new(Db::open(dir.path().join("kv"), &options).unwrap());
        // Two members: alone, this one never wins an election.
        let members = BTreeMap::from([(1, "a".to_owned()), (2, "b".to_owned())]);
        let config = NodeConfig::new(1, members).seed(7);
        let mut replica = Replica::open(&config, db, &dir.path().join("raft")).unwrap();
        replica.read(1);
        replica.propose(vec![(2, b"x".to_vec())]).unwrap();
        let ready = replica.advance().unwrap();
        let mut ids: Vec<_> = ready.outcomes.iter().map(|(id, _)| *id).collect();
        ids.sort_unstable();
        assert_eq!(ids, [1, 2]);
        assert!(
            ready
                .outcomes
                .iter()
                .all(|(_, outcome)| *outcome == Err(ClusterError::NotLeader(None)))
        );
        assert_eq!(
            replica.fail_pending(&ClusterError::Indeterminate),
            Vec::new()
        );
    }
}
