use std::io;
use std::path::PathBuf;

use crate::NodeId;

/// Errors from Raft's storage, or from an invalid configuration.
///
/// After a storage error the [`Raft`](crate::Raft) must be dropped and its messages not
/// sent: its state in memory may be ahead of what is on disk.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// An operating-system I/O call failed.
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),

    /// A file of the Raft log fails a check that a crash cannot explain.
    #[error("{} is corrupted at byte offset {offset}: {reason}", path.display())]
    Corrupt {
        /// The damaged file.
        path: PathBuf,
        /// Where the damage starts.
        offset: u64,
        /// What check failed.
        reason: &'static str,
    },

    /// Another handle already has the log open.
    #[error("Raft log at {} is already open", .0.display())]
    AlreadyOpen(PathBuf),

    /// An earlier write failed, so the state of the log on disk is unknown. Reopen it.
    #[error("Raft log failed earlier; reopen it to recover")]
    Failed,

    /// The configuration is not valid.
    #[error("invalid Raft configuration: {0}")]
    InvalidConfig(String),
}

/// This node is not the leader, so it cannot take proposals or serve reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("not the leader")]
pub struct NotLeader {
    /// The leader this node knows of, if any. `None` while an election is in progress.
    pub leader: Option<NodeId>,
}

/// Why [`Raft::propose`](crate::Raft::propose) failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ProposeError {
    /// This node is not the leader.
    #[error(transparent)]
    NotLeader(#[from] NotLeader),
    /// A command is longer than [`MAX_COMMAND_LEN`](crate::MAX_COMMAND_LEN).
    #[error("command is {len} bytes, the limit is {}", crate::MAX_COMMAND_LEN)]
    TooLarge {
        /// Length of the rejected command.
        len: usize,
    },
    /// A membership change is not committed yet, or this leader has not committed an
    /// entry of its own term: try again shortly.
    #[error("another membership change is in progress; retry once it commits")]
    ChangeInProgress,
    /// The membership change makes no sense: adding a member twice, removing one that is
    /// not a member, or removing the last one.
    #[error("invalid membership change: {0}")]
    InvalidChange(String),
    /// Appending to the log failed. The [`Raft`](crate::Raft) must be dropped.
    #[error(transparent)]
    Storage(#[from] Error),
}
