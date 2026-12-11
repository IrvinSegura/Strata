//! Raft consensus for Strata.
//!
//! [`Raft`] is the protocol as a deterministic state machine that performs no I/O of its
//! own besides calling its [`Storage`]. The caller drives it:
//!
//! - calls [`Raft::tick`] at a fixed interval, which paces elections and heartbeats;
//! - hands it every message from a peer with [`Raft::step`];
//! - proposes commands with [`Raft::propose`] and asks for linearizable reads with
//!   [`Raft::read_index`];
//! - after each of those calls, sends [`Raft::take_messages`], applies
//!   [`Raft::take_committed`] and answers [`Raft::take_read_states`].
//!
//! Persistence is synchronous: a vote or a log entry is durable in [`Storage`] before any
//! message that depends on it is returned. Messages may be lost, duplicated or reordered;
//! the protocol tolerates all three.
//!
//! Besides the algorithm in the Raft paper, the state machine implements:
//!
//! - **Pre-vote**: a node first asks whether it could win an election, without raising
//!   its term, so a node cut off from the cluster does not disrupt it when it returns.
//! - **Check-quorum**: a leader that has not heard from a majority within an election
//!   timeout steps down, and a node that recently heard from a leader ignores votes.
//! - **`ReadIndex`**: a leader confirms it is still the leader with one heartbeat round
//!   before serving a read, so reads are linearizable without going through the log.
//!
//! # Snapshots
//!
//! The application saves a snapshot of its state machine at an applied index into the
//! storage, then calls [`Raft::compact`] to drop the log entries the snapshot covers. A
//! follower that needs entries the leader no longer has receives the snapshot instead, in
//! chunks; once it has it whole, [`Raft::take_snapshot`] tells the application to load it
//! before applying the entries that follow.
//!
//! # Membership changes
//!
//! The members of the cluster are themselves stored in the log: a
//! [`Payload::Config`] entry holds the whole new membership, and every node uses the
//! latest one in its log, committed or not, from the moment it appends it (section 4 of
//! Ongaro's thesis). [`Raft::propose_membership`] adds or removes one member at a time, so
//! a majority of the old membership and one of the new always share a node; a change is
//! refused while another one is not committed yet, or before the leader has committed an
//! entry of its own term. A leader that removes itself keeps leading until the change
//! commits, then steps down. A node outside the membership never campaigns.
//!
//! The membership a snapshot covers travels with it in [`SnapshotMeta::members`], so a
//! node that installs a snapshot knows who its peers are. A new node starts with an empty
//! membership and waits for the leader to add it and send it the log.
//!
//! [`DiskStorage`] keeps the log and the vote in files; [`MemStorage`] keeps them in
//! memory, for tests and simulations.

mod codec;
mod disk;
mod error;
mod fs;
pub mod message;
mod raft;
mod storage;

pub use disk::{DiskStorage, PendingSnapshot, RecoveryReport, SnapshotReader, SnapshotWriter};
pub use error::{Error, NotLeader, ProposeError};

pub use message::{Body, DecodeError, Message};
pub use raft::{Config, Raft, ReadState, Role, Status};
use std::collections::BTreeMap;
pub use storage::{MemStorage, Storage};

/// Identifies a member of the cluster. Never zero.
pub type NodeId = u64;
/// A Raft term: a period with at most one leader.
pub type Term = u64;
/// The position of an entry in the log, from 1.
pub type Index = u64;

/// Largest command [`Raft::propose`] accepts, in bytes: room for the largest key and value
/// the storage engine takes, plus a small header.
pub const MAX_COMMAND_LEN: usize = 16 * 1024 * 1024 + 128 * 1024;

/// The members of a cluster, each with a label that Raft carries but does not read: the
/// application keeps the member's address there.
pub type Membership = BTreeMap<NodeId, String>;

/// Longest member label [`Raft::propose_membership`] accepts, in bytes.
pub const MAX_LABEL_LEN: usize = 1024;

/// A change of membership; see [`Raft::propose_membership`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MembershipChange {
    /// Adds a member, with its label (its address).
    Add {
        /// The new member's id, which must not be a member already.
        id: NodeId,
        /// Its label, at most [`MAX_LABEL_LEN`] bytes.
        label: String,
    },
    /// Removes a member. The last member cannot be removed.
    Remove {
        /// The member to remove.
        id: NodeId,
    },
}

/// Identifies a snapshot: the last log entry it covers, the membership at that entry, and
/// its data's size and checksum.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotMeta {
    /// Index of the last entry the snapshot covers.
    pub index: Index,
    /// Term of that entry.
    pub term: Term,
    /// The members of the cluster as of that entry. Empty for a snapshot written before
    /// memberships were recorded; the configured members apply then.
    pub members: Membership,
    /// Length of the snapshot data, in bytes.
    pub len: u64,
    /// CRC32 of the snapshot data.
    pub crc: u32,
}

/// What an entry carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Payload {
    /// Appended by every new leader, so it can commit the entries of earlier terms.
    Noop,
    /// A command for the state machine, opaque to Raft.
    Command(Vec<u8>),
    /// The whole membership of the cluster from this entry on.
    Config(Membership),
}

/// One log entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// The term of the leader that created the entry.
    pub term: Term,
    /// The entry's position in the log.
    pub index: Index,
    /// What the entry carries.
    pub payload: Payload,
}

impl Entry {
    /// Approximate size of the entry, used to bound messages.
    pub fn size(&self) -> usize {
        match &self.payload {
            Payload::Noop => 17,
            Payload::Command(data) => 21 + data.len(),
            Payload::Config(members) => {
                21 + members
                    .values()
                    .map(|label| 10 + label.len())
                    .sum::<usize>()
            }
        }
    }
}

/// The state Raft must persist before answering any message: the current term and the
/// vote cast in it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HardState {
    /// The latest term this node has seen.
    pub term: Term,
    /// The candidate this node voted for in `term`, if any.
    pub voted_for: Option<NodeId>,
}
