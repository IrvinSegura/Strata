//! Consistent iteration over the database, or a range of it.

use std::fmt;
use std::ops::Bound;
use std::sync::Arc;

use crate::error::Result;
use crate::memtable::MemTable;
use crate::merge::{Merge, Source};
use crate::sstable::Slot;

/// Every key in the database, or in the range given to [`Db::scan`](crate::Db::scan),
/// and its value, in key order, as they were when [`Db::snapshot`](crate::Db::snapshot)
/// or `Db::scan` was called. Writes made afterwards are not seen.
///
/// The snapshot keeps the SSTables it reads open, so flushes and compactions may go on
/// meanwhile; their old files are only freed once the snapshot is dropped.
pub struct Snapshot {
    merge: Merge,
    /// Keys from this one on are past the range.
    end: Option<Vec<u8>>,
    done: bool,
}

impl Snapshot {
    pub(crate) fn new(sources: Vec<Source>, end: Option<Vec<u8>>) -> Result<Self> {
        Ok(Snapshot {
            merge: Merge::new(sources)?,
            end,
            done: false,
        })
    }
}

impl fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Snapshot").finish_non_exhaustive()
    }
}

impl Iterator for Snapshot {
    type Item = Result<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        loop {
            match self.merge.next()? {
                Ok((key, _)) if self.end.as_ref().is_some_and(|end| key >= *end) => {
                    self.done = true;
                    return None;
                }
                Ok((key, Some(value))) => return Some(Ok((key, value))),
                // A deleted key.
                Ok((_, None)) => {}
                Err(err) => return Some(Err(err)),
            }
        }
    }
}

/// The entries of a memtable that no longer changes, in key order.
pub(crate) struct FrozenIter {
    mem: Arc<MemTable>,
    start: Vec<u8>,
    last: Option<Vec<u8>>,
    done: bool,
}

impl FrozenIter {
    /// Iterates over `mem` from `start` on.
    pub(crate) fn new(mem: Arc<MemTable>, start: &[u8]) -> Self {
        FrozenIter {
            mem,
            start: start.to_vec(),
            last: None,
            done: false,
        }
    }
}

impl Iterator for FrozenIter {
    type Item = Result<(Vec<u8>, Slot)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let lower = match &self.last {
            Some(last) => Bound::Excluded(last.as_slice()),
            None => Bound::Included(self.start.as_slice()),
        };
        let Some((key, entry)) = self.mem.next_after(lower) else {
            self.done = true;
            return None;
        };
        let item = (key.to_vec(), entry.to_slot());
        self.last = Some(item.0.clone());
        Some(Ok(item))
    }
}
