//! What the simulated clients did and saw: the input of the linearizability checker.

use std::fmt;

use crate::queue::Micros;

/// One client operation on one key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// A read, and what it returned: `None` if the key was absent.
    Get(Option<Vec<u8>>),
    /// A write of a value no other operation writes.
    Put(Vec<u8>),
    /// A removal.
    Delete,
    /// A compare-and-set: writes `value`, or removes the key if `None`, if the key holds
    /// `expected`, or is absent if `None`.
    Cas {
        /// What the key had to hold.
        expected: Option<Vec<u8>>,
        /// What it was to hold next.
        value: Option<Vec<u8>>,
        /// How it ended.
        result: CasResult,
    },
}

/// How a compare-and-set ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CasResult {
    /// The key held the expected value, and now holds the new one.
    Swapped,
    /// The key held this instead, `None` for absent, and nothing was written.
    Mismatch(Option<Vec<u8>>),
    /// The client never learned; the operation has no end.
    Unknown,
}

/// An operation from the moment its client first sent it until the client learned its
/// outcome.
///
/// Attempts that the cluster refused outright (a member that is not the leader, or one
/// that is down) are retried within the same operation, since they had no effect. A read
/// that never got an answer is left out of the history: it had no effect either.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Op {
    /// The client that ran it.
    pub client: usize,
    /// The key it touched.
    pub key: Vec<u8>,
    /// What it did.
    pub action: Action,
    /// When the client first sent it.
    pub invoke: Micros,
    /// When the client got its answer; `None` for a write whose outcome the client never
    /// learned (a lost connection, a timeout, a change of leader), which may take effect
    /// at any point after `invoke`, or never.
    pub end: Option<Micros>,
}

fn time(f: &mut fmt::Formatter<'_>, micros: Micros) -> fmt::Result {
    write!(f, "{}.{:06}", micros / 1_000_000, micros % 1_000_000)
}

impl fmt::Display for Op {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "client {} [", self.client)?;
        time(f, self.invoke)?;
        f.write_str(", ")?;
        match self.end {
            Some(end) => time(f, end)?,
            None => f.write_str("?")?,
        }
        let key = String::from_utf8_lossy(&self.key);
        match &self.action {
            Action::Get(Some(value)) => {
                write!(f, "] get {key} -> {}", String::from_utf8_lossy(value))
            }
            Action::Get(None) => write!(f, "] get {key} -> absent"),
            Action::Put(value) => write!(f, "] put {key} = {}", String::from_utf8_lossy(value)),
            Action::Delete => write!(f, "] delete {key}"),
            Action::Cas {
                expected,
                value,
                result,
            } => {
                let show = |value: &Option<Vec<u8>>| {
                    value.as_ref().map_or_else(
                        || "absent".to_owned(),
                        |value| String::from_utf8_lossy(value).into_owned(),
                    )
                };
                write!(f, "] cas {key} {} -> {}", show(expected), show(value))?;
                match result {
                    CasResult::Swapped => write!(f, ": swapped"),
                    CasResult::Mismatch(current) => {
                        write!(f, ": mismatch, holds {}", show(current))
                    }
                    CasResult::Unknown => Ok(()),
                }
            }
        }
    }
}
