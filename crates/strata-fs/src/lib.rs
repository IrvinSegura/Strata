//! The file-system calls Strata's durability rests on.
//!
//! Every file the storage engine and the Raft log create is opened with [`open_file`], and
//! every sync goes through [`sync_all`], [`sync_data`] or [`sync_dir`]. Besides the
//! permissions and checks they apply, they tell an [`Observer`], if one is installed,
//! what became durable. The simulation installs one to know, at any instant, what a power
//! loss would leave on disk: a file's contents as of its last sync, and a directory's
//! entries as of its last sync. Without an observer, each call costs one atomic load more
//! than the system call it wraps.
//!
//! `clippy.toml` forbids calling [`File::sync_all`] and [`File::sync_data`] anywhere
//! else, so a sync the simulation does not see cannot slip in.

use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::Path;
use std::sync::OnceLock;

/// Directories hold user data, so nobody but their owner may list them.
pub const DIR_MODE: u32 = 0o700;
/// Files hold user data, so nobody but their owner may read them.
pub const FILE_MODE: u32 = 0o600;

/// Learns what becomes durable. Called after the operation succeeded, on the thread that
/// performed it; it must not call back into this crate.
pub trait Observer: Send + Sync {
    /// [`open_file`] created the regular file `path`, which `file` refers to.
    fn created(&self, path: &Path, file: &File);
    /// The contents of `file` are durable as they are now.
    fn synced(&self, file: &File);
    /// The entries of directory `dir` are durable as they are now.
    fn dir_synced(&self, dir: &Path);
}

static OBSERVER: OnceLock<Box<dyn Observer>> = OnceLock::new();

/// Installs the observer of every call in this process. There is at most one, for the
/// life of the process; returns `false`, and drops `observer`, if one was installed
/// already.
pub fn observe(observer: Box<dyn Observer>) -> bool {
    OBSERVER.set(observer).is_ok()
}

fn observer() -> Option<&'static dyn Observer> {
    OBSERVER.get().map(Box::as_ref)
}

/// Creates `dir` and missing parents if needed, then makes its entry durable.
///
/// Permissions apply only to directories created here; an existing one is left as it is.
///
/// # Errors
///
/// Any error from creating the directory or syncing its parent.
pub fn create_dir(dir: &Path) -> io::Result<()> {
    DirBuilder::new()
        .recursive(true)
        .mode(DIR_MODE)
        .create(dir)?;
    sync_dir(parent(dir))
}

/// Creates `dir`, which must not exist (its parent must), with owner-only permissions,
/// and makes its entry durable.
///
/// # Errors
///
/// Any error from creating the directory or syncing its parent.
pub fn create_new_dir(dir: &Path) -> io::Result<()> {
    DirBuilder::new().mode(DIR_MODE).create(dir)?;
    sync_dir(parent(dir))
}

fn parent(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

/// Opens a file with owner-only permissions, refusing anything but a regular file, so a
/// planted symlink cannot make recovery truncate a file elsewhere.
///
/// # Errors
///
/// [`io::ErrorKind::InvalidInput`] if `path` is not a regular file, or any error from
/// opening it.
pub fn open_file(path: &Path, options: &mut OpenOptions) -> io::Result<File> {
    let existed = match fs::symlink_metadata(path) {
        Ok(meta) if !meta.file_type().is_file() => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{} is not a regular file", path.display()),
            ));
        }
        Ok(_) => true,
        Err(err) if err.kind() == io::ErrorKind::NotFound => false,
        Err(err) => return Err(err),
    };
    let file = options.mode(FILE_MODE).open(path)?;
    if !existed && let Some(observer) = observer() {
        observer.created(path, &file);
    }
    Ok(file)
}

/// Makes the contents and metadata of `file` durable (`fsync`).
///
/// # Errors
///
/// Any error from the sync.
#[allow(clippy::disallowed_methods, reason = "the one place that syncs files")]
pub fn sync_all(file: &File) -> io::Result<()> {
    file.sync_all()?;
    if let Some(observer) = observer() {
        observer.synced(file);
    }
    Ok(())
}

/// Makes the contents of `file` durable, and the metadata needed to read them back
/// (`fdatasync`).
///
/// # Errors
///
/// Any error from the sync.
#[allow(clippy::disallowed_methods, reason = "the one place that syncs files")]
pub fn sync_data(file: &File) -> io::Result<()> {
    file.sync_data()?;
    if let Some(observer) = observer() {
        observer.synced(file);
    }
    Ok(())
}

/// Makes the entries of `dir` (files created, renamed or removed in it) durable.
///
/// # Errors
///
/// Any error from opening or syncing the directory.
#[allow(clippy::disallowed_methods, reason = "the one place that syncs files")]
pub fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()?;
    if let Some(observer) = observer() {
        observer.dir_synced(dir);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    #[test]
    fn files_and_directories_are_private() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("a/b");
        create_dir(&dir).unwrap();
        let file = open_file(&dir.join("f"), OpenOptions::new().write(true).create(true)).unwrap();
        sync_all(&file).unwrap();
        sync_data(&file).unwrap();
        sync_dir(&dir).unwrap();
        let mode = |path: &Path| fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&dir), DIR_MODE);
        assert_eq!(mode(&dir.join("f")), FILE_MODE);
        assert!(create_new_dir(&dir).is_err());
    }

    #[test]
    fn symlinks_are_refused() {
        let root = tempfile::tempdir().unwrap();
        let target = root.path().join("target");
        fs::write(&target, b"x").unwrap();
        let link = root.path().join("link");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        let err = open_file(&link, OpenOptions::new().read(true)).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }
}
