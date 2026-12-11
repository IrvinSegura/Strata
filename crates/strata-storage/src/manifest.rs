//! The manifest: which SSTables make up each level, and which logs still need replaying.
//!
//! # Format
//!
//! All integers are little-endian.
//!
//! ```text
//! | magic (u64) | next file number (u64) | log number (u64) | level count (u8) |
//! | per level: table count (u32), table numbers (u64 each) | crc32 |
//! ```
//!
//! Logs numbered below `log number` are already in SSTables and are never replayed.
//!
//! # Updates
//!
//! The whole manifest is rewritten on every change: it is written to `MANIFEST.tmp`,
//! synced, and renamed over `MANIFEST`, then the directory is synced. A crash leaves
//! either the old manifest or the new one, never a mix.

use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::io::{self, Read, Write};
use std::path::Path;

use crate::codec::{Cursor, check_crc, len_u32, put_u32, put_u64, seal_crc};
use crate::error::{Error, Result};
use crate::fs_util;
use crate::layout::{MANIFEST, MANIFEST_TMP};

const MAGIC: u64 = u64::from_le_bytes(*b"STRATAMF");
/// A manifest is at most a few kilobytes; anything far larger is damage.
const MAX_LEN: u64 = 64 * 1024 * 1024;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Manifest {
    /// No file in the database has a number this high or higher.
    pub(crate) next_file: u64,
    /// The oldest log whose writes may not be in an SSTable yet.
    pub(crate) log_number: u64,
    /// Table numbers per level. Level 0 is ordered newest first; deeper levels by key.
    pub(crate) levels: Vec<Vec<u64>>,
}

impl Manifest {
    /// Reads the manifest in `dir`, or returns `None` if there is none.
    pub(crate) fn load(dir: &Path) -> Result<Option<Self>> {
        let path = dir.join(MANIFEST);
        let mut file = match fs_util::open_file(&path, OpenOptions::new().read(true)) {
            Ok(file) => file,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        let mut bytes = Vec::new();
        Read::by_ref(&mut file)
            .take(MAX_LEN + 1)
            .read_to_end(&mut bytes)?;
        let corrupt = |reason| Error::CorruptFile {
            path: path.clone(),
            reason,
        };
        if bytes.len() as u64 > MAX_LEN {
            return Err(corrupt("manifest is implausibly large"));
        }
        let body = check_crc(&bytes).ok_or_else(|| corrupt("manifest checksum mismatch"))?;
        Self::decode(body)
            .map(Some)
            .ok_or_else(|| corrupt("malformed manifest"))
    }

    /// Replaces the manifest in `dir` atomically and durably.
    pub(crate) fn store(&self, dir: &Path) -> Result<()> {
        let tmp = dir.join(MANIFEST_TMP);
        let mut file = fs_util::open_file(
            &tmp,
            OpenOptions::new().write(true).create(true).truncate(true),
        )?;
        file.write_all(&self.encode())?;
        fs_util::sync_all(&file)?;
        drop(file);
        fs::rename(&tmp, dir.join(MANIFEST))?;
        fs_util::sync_dir(dir)?;
        Ok(())
    }

    fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        put_u64(&mut buf, MAGIC);
        put_u64(&mut buf, self.next_file);
        put_u64(&mut buf, self.log_number);
        buf.push(u8::try_from(self.levels.len()).expect("the level count fits in a byte"));
        for level in &self.levels {
            put_u32(&mut buf, len_u32(level.len()));
            for &number in level {
                put_u64(&mut buf, number);
            }
        }
        seal_crc(&mut buf, 0);
        buf
    }

    fn decode(body: &[u8]) -> Option<Self> {
        let mut cursor = Cursor::new(body);
        if cursor.u64()? != MAGIC {
            return None;
        }
        let next_file = cursor.u64()?;
        let log_number = cursor.u64()?;
        let level_count = cursor.u8()?;
        let mut seen = HashSet::new();
        let mut levels = Vec::with_capacity(level_count.into());
        for _ in 0..level_count {
            let count = cursor.u32()?;
            // Bounded by the remaining bytes, so a damaged count cannot over-allocate.
            if count as usize > cursor.remaining() / 8 {
                return None;
            }
            let mut level = Vec::with_capacity(count as usize);
            for _ in 0..count {
                let number = cursor.u64()?;
                if number >= next_file || !seen.insert(number) {
                    return None;
                }
                level.push(number);
            }
            levels.push(level);
        }
        (cursor.is_empty() && log_number < next_file).then_some(Manifest {
            next_file,
            log_number,
            levels,
        })
    }
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;

    fn sample() -> Manifest {
        Manifest {
            next_file: 20,
            log_number: 17,
            levels: vec![vec![15, 12], vec![3, 9, 4], vec![]],
        }
    }

    #[test]
    fn store_then_load_round_trips() {
        let dir = TempDir::new().unwrap();
        assert_eq!(Manifest::load(dir.path()).unwrap(), None);
        sample().store(dir.path()).unwrap();
        assert_eq!(Manifest::load(dir.path()).unwrap(), Some(sample()));
        assert!(!dir.path().join(MANIFEST_TMP).exists());
    }

    #[test]
    fn damage_is_reported_as_corruption() {
        let dir = TempDir::new().unwrap();
        sample().store(dir.path()).unwrap();
        let path = dir.path().join(MANIFEST);
        let mut bytes = fs::read(&path).unwrap();
        bytes[10] ^= 1;
        fs::write(&path, bytes).unwrap();
        let err = Manifest::load(dir.path()).unwrap_err();
        assert!(matches!(err, Error::CorruptFile { .. }), "got {err:?}");
    }

    #[test]
    fn decode_rejects_inconsistent_contents() {
        let decode = |manifest: &Manifest| {
            let bytes = manifest.encode();
            Manifest::decode(check_crc(&bytes).unwrap())
        };
        let mut duplicate = sample();
        duplicate.levels[2].push(12);
        assert_eq!(decode(&duplicate), None, "a table listed twice");
        let mut too_new = sample();
        too_new.levels[0].push(20);
        assert_eq!(decode(&too_new), None, "a table numbered past next_file");
        let mut log = sample();
        log.log_number = 25;
        assert_eq!(decode(&log), None, "a log numbered past next_file");
    }
}
