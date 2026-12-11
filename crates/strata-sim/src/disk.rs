//! What a power loss leaves on disk.
//!
//! Members write real files, and a file written but not synced is still there when the
//! process that wrote it is gone: the kernel keeps it. A power loss is harsher. What is
//! durable is only:
//!
//! - a file's contents as of its last `fsync` or `fdatasync`;
//! - a directory's entries (files created, renamed or removed in it) as of its last
//!   `fsync`.
//!
//! [`Disk`] learns of every sync through [`strata_fs::Observer`], and keeps a copy of
//! what each one made durable. When a member crashes, its files are put back in that
//! state: a file whose name was never synced into its directory disappears, one that was
//! removed or renamed without a directory sync comes back, and each file holds what its
//! last sync saw, plus, for a file that only grew since, a random part of what was
//! appended after it — anything from nothing to everything, as a disk that wrote some of
//! its cache before the power went out would leave.
//!
//! A crash comes when the database's background thread is idle, so that what it takes
//! does not depend on how threads were scheduled, and a seed replays the same run: the
//! simulation never stops a member in the middle of a flush or a compaction.
//!
//! Files are known by their inode. An inode the file system hands to a new file gets a
//! new generation, so a synced file that was deleted does not lend its contents to a new
//! one that reuses its inode.
//!
//! The observer is global to the process, while tests run several simulations at once on
//! their own threads: each [`Disk`] registers its root, and every call is routed to the
//! disk whose root holds the path.

use std::collections::{BTreeMap, HashMap};
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write as _};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{DirEntryExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};

use crate::rng::Rng;

/// A file: its inode, and the generation of that inode.
type FileId = (u64, u64);

/// What a crash took away.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Loss {
    /// Files that were there and are gone, or are back after a removal that was not
    /// durable.
    pub(crate) files: u64,
    /// Bytes written but not synced, dropped from files that are still there.
    pub(crate) bytes: u64,
}

#[derive(Default)]
pub(crate) struct Disk {
    /// The directory the disk models, canonical.
    root: PathBuf,
    /// Generation of each inode, bumped whenever a new file takes it.
    generations: HashMap<u64, u64>,
    /// Each file's contents as of its last sync.
    contents: HashMap<FileId, Arc<Vec<u8>>>,
    /// The regular files of each directory as of its last sync, by canonical path.
    dirs: HashMap<PathBuf, BTreeMap<OsString, FileId>>,
    /// Member directories whose process crashed, with every file's contents at that
    /// instant, by inode. Nothing done there counts any more.
    crashed: HashMap<PathBuf, HashMap<u64, Vec<u8>>>,
}

impl Disk {
    /// A disk for the files under `root`, which must exist; it sees syncs until it is
    /// dropped.
    pub(crate) fn register(root: &Path) -> io::Result<Arc<Mutex<Disk>>> {
        install();
        let disk = Arc::new(Mutex::new(Disk {
            root: root.canonicalize()?,
            ..Disk::default()
        }));
        let mut disks = registry();
        disks.retain(|(_, weak)| weak.strong_count() > 0);
        disks.push((lock(&disk).root.clone(), Arc::downgrade(&disk)));
        Ok(disk)
    }

    fn generation(&self, ino: u64) -> u64 {
        self.generations.get(&ino).copied().unwrap_or(0)
    }

    fn new_file(&mut self, ino: u64) -> FileId {
        let generation = self.generations.entry(ino).or_insert(0);
        *generation += 1;
        (ino, *generation)
    }

    fn is_crashed(&self, path: &Path) -> bool {
        self.crashed.keys().any(|dir| path.starts_with(dir))
    }

    /// The process of the member in `dir` stops now: what it does from now on is not
    /// durable, and what it wrote so far is kept aside for [`Disk::power_loss`].
    pub(crate) fn crash(&mut self, dir: &Path) -> io::Result<()> {
        let dir = dir.canonicalize()?;
        let mut written = HashMap::new();
        for (_, ino, path) in files_under(&dir)? {
            if let Ok(bytes) = fs::read(&path) {
                written.insert(ino, bytes);
            }
        }
        self.crashed.insert(dir, written);
        Ok(())
    }

    /// Puts the files of the member in `dir`, which crashed and whose process is gone, in
    /// the state a power loss at the crash would have left. `seed` draws how much of
    /// each file's unsynced appends survives.
    pub(crate) fn power_loss(&mut self, dir: &Path, seed: u64) -> io::Result<Loss> {
        let dir = dir.canonicalize()?;
        let written = self.crashed.remove(&dir).unwrap_or_default();
        let mut loss = Loss::default();
        let mut dirs = vec![dir.clone()];
        let mut i = 0;
        while i < dirs.len() {
            for entry in fs::read_dir(&dirs[i])? {
                let entry = entry?;
                if entry.file_type()?.is_dir() {
                    dirs.push(entry.path());
                }
            }
            i += 1;
        }
        for current in dirs {
            let mut before = BTreeMap::new();
            for entry in fs::read_dir(&current)? {
                let entry = entry?;
                if entry.file_type()?.is_file() {
                    before.insert(entry.file_name(), entry.ino());
                    fs::remove_file(entry.path())?;
                }
            }
            let durable = self.dirs.get(&current).cloned().unwrap_or_default();
            loss.files += before
                .keys()
                .filter(|name| !durable.contains_key(*name))
                .count() as u64;
            loss.files += durable
                .keys()
                .filter(|name| !before.contains_key(*name))
                .count() as u64;
            let mut after = BTreeMap::new();
            for (name, id) in durable {
                let synced = self.contents.get(&id).cloned().unwrap_or_default();
                let mut bytes = synced.to_vec();
                let now = written.get(&id.0).filter(|_| self.generation(id.0) == id.1);
                if let Some(now) = now
                    && now.len() > synced.len()
                    && now.starts_with(&synced)
                {
                    let relative = current.join(&name);
                    let relative = relative.strip_prefix(&self.root).unwrap_or(&relative);
                    let mut rng = Rng::new(seed ^ hash(relative.as_os_str().as_encoded_bytes()));
                    let unsynced = (now.len() - synced.len()) as u64;
                    let kept = if rng.chance(0.5) {
                        0
                    } else {
                        rng.between(0, unsynced)
                    };
                    let kept = usize::try_from(kept).expect("fits in memory");
                    bytes.extend_from_slice(&now[synced.len()..synced.len() + kept]);
                    loss.bytes += unsynced - kept as u64;
                } else if let Some(now) = now {
                    loss.bytes += now.len().saturating_sub(synced.len()) as u64;
                }
                let path = current.join(&name);
                let mut file = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(strata_fs::FILE_MODE)
                    .open(&path)?;
                file.write_all(&bytes)?;
                let id = self.new_file(file.metadata()?.ino());
                self.contents.insert(id, Arc::new(bytes));
                after.insert(name, id);
            }
            self.dirs.insert(current, after);
        }
        Ok(loss)
    }
}

/// Every regular file under `dir`: its name, inode and path.
fn files_under(dir: &Path) -> io::Result<Vec<(OsString, u64, PathBuf)>> {
    let mut files = Vec::new();
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let kind = entry.file_type()?;
            if kind.is_dir() {
                dirs.push(entry.path());
            } else if kind.is_file() {
                files.push((entry.file_name(), entry.ino(), entry.path()));
            }
        }
    }
    Ok(files)
}

fn hash(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, &byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x100_0000_01b3)
    })
}

fn lock(disk: &Mutex<Disk>) -> MutexGuard<'_, Disk> {
    disk.lock().unwrap_or_else(PoisonError::into_inner)
}

type Registry = Vec<(PathBuf, Weak<Mutex<Disk>>)>;

fn registry() -> MutexGuard<'static, Registry> {
    static DISKS: Mutex<Registry> = Mutex::new(Vec::new());
    DISKS.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The disk whose root holds `path`, if any.
fn disk_of(path: &Path) -> Option<Arc<Mutex<Disk>>> {
    registry()
        .iter()
        .find(|(root, _)| path.starts_with(root))
        .and_then(|(_, weak)| weak.upgrade())
}

/// The path `file` was opened at, as the kernel knows it now.
fn path_of(file: &File) -> Option<PathBuf> {
    let link = fs::read_link(format!("/proc/self/fd/{}", file.as_raw_fd())).ok()?;
    // A file removed since it was opened reads as "path (deleted)".
    let text = link.to_str()?;
    Some(PathBuf::from(
        text.strip_suffix(" (deleted)").unwrap_or(text),
    ))
}

struct Recorder;

impl strata_fs::Observer for Recorder {
    fn created(&self, path: &Path, file: &File) {
        let path = path_of(file).unwrap_or_else(|| path.to_owned());
        let Ok(meta) = file.metadata() else {
            return;
        };
        if let Some(disk) = disk_of(&path) {
            let mut disk = lock(&disk);
            if !disk.is_crashed(&path) {
                disk.new_file(meta.ino());
            }
        }
    }

    fn synced(&self, file: &File) {
        let Some(path) = path_of(file) else {
            return;
        };
        let Some(disk) = disk_of(&path) else {
            return;
        };
        // Read through the descriptor, which works whatever the file was opened for, and
        // even once it was removed.
        let (Ok(meta), Ok(bytes)) = (
            file.metadata(),
            fs::read(format!("/proc/self/fd/{}", file.as_raw_fd())),
        ) else {
            return;
        };
        let mut disk = lock(&disk);
        if disk.is_crashed(&path) {
            return;
        }
        let ino = meta.ino();
        let id = (ino, disk.generation(ino));
        disk.contents.insert(id, Arc::new(bytes));
    }

    fn dir_synced(&self, dir: &Path) {
        let Ok(dir) = dir.canonicalize() else {
            return;
        };
        let Some(disk) = disk_of(&dir) else {
            return;
        };
        let Ok(entries) = fs::read_dir(&dir) else {
            return;
        };
        let mut disk = lock(&disk);
        if disk.is_crashed(&dir) {
            return;
        }
        let mut files = BTreeMap::new();
        for entry in entries.flatten() {
            if entry.file_type().is_ok_and(|kind| kind.is_file()) {
                let ino = entry.ino();
                files.insert(entry.file_name(), (ino, disk.generation(ino)));
            }
        }
        disk.dirs.insert(dir, files);
    }
}

fn install() {
    static INSTALLED: OnceLock<()> = OnceLock::new();
    INSTALLED.get_or_init(|| {
        // Another observer may be in place in a process that embeds the simulation; then
        // crashes keep what was written, as before.
        strata_fs::observe(Box::new(Recorder));
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(path: &Path, bytes: &[u8]) -> File {
        let mut file = strata_fs::open_file(
            path,
            OpenOptions::new().read(true).append(true).create(true),
        )
        .unwrap();
        file.write_all(bytes).unwrap();
        file
    }

    fn crash(disk: &Arc<Mutex<Disk>>, dir: &Path) -> Loss {
        let mut disk = lock(disk);
        disk.crash(dir).unwrap();
        disk.power_loss(dir, 7).unwrap()
    }

    #[test]
    fn only_synced_contents_and_entries_survive() {
        let root = tempfile::tempdir().unwrap();
        let node = root.path().join("n1");
        strata_fs::create_dir(&node).unwrap();
        let disk = Disk::register(root.path()).unwrap();

        // Synced, and its entry too: survives whole.
        let kept = write(&node.join("kept"), b"durable");
        strata_fs::sync_all(&kept).unwrap();
        // Synced with its entry, then removed without a directory sync: comes back.
        let removed = write(&node.join("removed"), b"back");
        strata_fs::sync_data(&removed).unwrap();
        strata_fs::sync_dir(&node).unwrap();
        fs::remove_file(node.join("removed")).unwrap();
        // Synced, but its entry never was: gone.
        let late = write(&node.join("late"), b"x");
        strata_fs::sync_all(&late).unwrap();
        drop((kept, removed, late));

        let loss = crash(&disk, &node);
        assert_eq!(fs::read(node.join("kept")).unwrap(), b"durable");
        assert_eq!(fs::read(node.join("removed")).unwrap(), b"back");
        assert!(!node.join("late").exists());
        assert_eq!(loss.files, 2);
    }

    #[test]
    fn unsynced_appends_survive_in_part_at_most() {
        let root = tempfile::tempdir().unwrap();
        let node = root.path().join("n1");
        strata_fs::create_dir(&node).unwrap();
        let disk = Disk::register(root.path()).unwrap();

        let mut log = write(&node.join("log"), b"head-");
        strata_fs::sync_all(&log).unwrap();
        strata_fs::sync_dir(&node).unwrap();
        log.write_all(b"tail-that-was-never-synced").unwrap();
        drop(log);

        let loss = crash(&disk, &node);
        let after = fs::read(node.join("log")).unwrap();
        assert!(after.starts_with(b"head-"), "{after:?}");
        assert!(b"head-tail-that-was-never-synced".starts_with(&after));
        assert_eq!(loss.bytes, 31 - after.len() as u64);
    }

    #[test]
    fn a_rewritten_file_falls_back_to_its_last_sync() {
        let root = tempfile::tempdir().unwrap();
        let node = root.path().join("n1");
        strata_fs::create_dir(&node).unwrap();
        let disk = Disk::register(root.path()).unwrap();

        let file = write(&node.join("state"), b"old");
        strata_fs::sync_all(&file).unwrap();
        strata_fs::sync_dir(&node).unwrap();
        file.set_len(0).unwrap();
        drop(file);
        drop(write(&node.join("state"), b"new"));

        crash(&disk, &node);
        assert_eq!(fs::read(node.join("state")).unwrap(), b"old");
    }
}
