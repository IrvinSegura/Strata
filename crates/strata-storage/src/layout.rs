//! Names of the files in a database directory.
//!
//! ```text
//! LOCK            OS lock held while a handle is open
//! MANIFEST        which SSTables are live, and the oldest log still needed
//! 000007.log      write-ahead log; numbered so older logs replay first
//! 000012.sst      SSTable
//! ```
//!
//! Logs and SSTables share one counter, so every number names exactly one file.

use std::path::{Path, PathBuf};

pub(crate) const LOCK: &str = "LOCK";
pub(crate) const MANIFEST: &str = "MANIFEST";
/// The next manifest is written here, then renamed over `MANIFEST`.
pub(crate) const MANIFEST_TMP: &str = "MANIFEST.tmp";

const LOG_EXT: &str = "log";
const TABLE_EXT: &str = "sst";

/// A numbered database file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FileKind {
    Log(u64),
    Table(u64),
}

pub(crate) fn log_path(dir: &Path, number: u64) -> PathBuf {
    dir.join(format!("{number:06}.{LOG_EXT}"))
}

pub(crate) fn table_path(dir: &Path, number: u64) -> PathBuf {
    dir.join(format!("{number:06}.{TABLE_EXT}"))
}

/// Parses a file name written by [`log_path`] or [`table_path`]. Anything else, such as a
/// saved `.discarded-<offset>` tail, is `None`.
pub(crate) fn parse(name: &str) -> Option<FileKind> {
    let (stem, ext) = name.split_once('.')?;
    if stem.is_empty() || !stem.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let number = stem.parse().ok()?;
    match ext {
        LOG_EXT => Some(FileKind::Log(number)),
        TABLE_EXT => Some(FileKind::Table(number)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_round_trip() {
        let dir = Path::new("db");
        let log = log_path(dir, 7);
        let table = table_path(dir, 1_234_567);
        assert_eq!(log, Path::new("db/000007.log"));
        let name = |path: &Path| path.file_name().unwrap().to_str().unwrap().to_owned();
        assert_eq!(parse(&name(&log)), Some(FileKind::Log(7)));
        assert_eq!(parse(&name(&table)), Some(FileKind::Table(1_234_567)));
    }

    #[test]
    fn other_names_are_ignored() {
        for name in [
            "LOCK",
            "MANIFEST",
            "MANIFEST.tmp",
            "000007.log.discarded-120",
            "x00007.log",
            ".log",
            "000007.txt",
            "+7.log",
        ] {
            assert_eq!(parse(name), None, "{name}");
        }
    }
}
