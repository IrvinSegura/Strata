//! Storage engine for Strata.
//!
//! A log-structured merge tree (LSM-tree). Every write goes to a write-ahead log and then
//! to an in-memory sorted table, the memtable. A full memtable is flushed by a background
//! thread to an immutable sorted file, an SSTable, in level 0. The same thread compacts
//! SSTables into deeper levels, each ten times larger than the one above, merging away
//! overwritten values and deletes. Each SSTable carries a bloom filter, so a lookup
//! rarely reads a table that does not hold its key.
//!
//! ```
//! use strata_storage::{Db, Options};
//!
//! # fn main() -> strata_storage::Result<()> {
//! # let dir = tempfile::tempdir()?;
//! let db = Db::open(dir.path(), &Options::default())?;
//! db.put(b"user:1", b"Ada")?;
//! assert_eq!(db.get(b"user:1")?, Some(b"Ada".to_vec()));
//! db.delete(b"user:1")?;
//! assert_eq!(db.get(b"user:1")?, None);
//! # Ok(())
//! # }
//! ```

// Durability relies on Linux semantics: fdatasync, directory fsync and flock.
#[cfg(not(target_os = "linux"))]
compile_error!("strata-storage targets Linux; on Windows, build inside WSL2");

mod bloom;
mod cache;
mod codec;
mod db;
mod error;
mod fs_util;
mod layout;
mod limits;
mod manifest;
mod memtable;
mod merge;
mod options;
mod snapshot;
mod sstable;
mod version;
mod wal;
mod worker;

pub use cache::CacheStats;
pub use db::{BatchOp, Db};
pub use error::{Error, Result};
pub use limits::{MAX_KEY_LEN, MAX_VALUE_LEN};
pub use options::{Durability, Options};
pub use snapshot::Snapshot;
pub use wal::RecoveryReport;
