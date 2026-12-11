//! File-system helpers: owner-only permissions, symlink refusal and syncs, from
//! [`strata_fs`], which lets the simulation see what each sync makes durable; and atomic
//! replacement of small files.

use std::fs::{self, OpenOptions};
use std::io::{self, Read, Write};
use std::path::Path;

pub(crate) use strata_fs::{create_dir, open_file, sync_all, sync_data, sync_dir};

/// Replaces `dir/name` with `bytes` atomically and durably: a crash leaves the old
/// contents or the new ones.
pub(crate) fn replace(dir: &Path, name: &str, bytes: &[u8]) -> io::Result<()> {
    let tmp = dir.join(format!("{name}.tmp"));
    let mut file = open_file(
        &tmp,
        OpenOptions::new().write(true).create(true).truncate(true),
    )?;
    file.write_all(bytes)?;
    sync_all(&file)?;
    drop(file);
    fs::rename(&tmp, dir.join(name))?;
    sync_dir(dir)
}

/// Reads a small file whole, or `None` if it does not exist. Reads at most `limit + 1`
/// bytes, so the caller can tell an implausibly large file.
pub(crate) fn read_small(path: &Path, limit: u64) -> io::Result<Option<Vec<u8>>> {
    let file = match open_file(path, OpenOptions::new().read(true)) {
        Ok(file) => file,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err),
    };
    let mut bytes = Vec::new();
    file.take(limit + 1).read_to_end(&mut bytes)?;
    Ok(Some(bytes))
}
