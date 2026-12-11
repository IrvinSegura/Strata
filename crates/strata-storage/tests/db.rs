//! Behaviour of `Db` across writes, reopens, crashes, flushes, compactions and damaged files.

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};

use proptest::collection::vec;
use proptest::prelude::*;
use strata_storage::{BatchOp, Db, Durability, Error, MAX_KEY_LEN, MAX_VALUE_LEN, Options};
use tempfile::TempDir;

/// Byte layout of a WAL record, mirrored from `wal.rs`: crc (4) + len (4), then
/// kind (1) + key length (4), then the key and the value.
const HEADER_LEN: u64 = 8;
const PAYLOAD_PREFIX_LEN: u64 = 5;

fn buffered() -> Options {
    Options::default().durability(Durability::Buffered)
}

fn open(dir: &TempDir) -> Db {
    Db::open(dir.path(), &buffered()).unwrap()
}

/// Options that make the memtable flush every few hundred bytes and spread data over
/// several levels, so small tests exercise SSTables and compaction.
fn tiny() -> Options {
    buffered().memtable_size(512).table_size(1024)
}

fn files_with_extension(dir: &TempDir, extension: &str) -> Vec<PathBuf> {
    let mut paths: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == extension))
        .collect();
    paths.sort();
    paths
}

/// The newest write-ahead log, which writes append to.
fn wal_path(dir: &TempDir) -> PathBuf {
    files_with_extension(dir, "log")
        .pop()
        .expect("a log exists")
}

fn wal_len(dir: &TempDir) -> u64 {
    fs::metadata(wal_path(dir)).unwrap().len()
}

fn edit_wal(dir: &TempDir, edit: impl FnOnce(&mut Vec<u8>)) {
    let mut bytes = fs::read(wal_path(dir)).unwrap();
    edit(&mut bytes);
    fs::write(wal_path(dir), bytes).unwrap();
}

fn byte_index(offset: u64) -> usize {
    usize::try_from(offset).unwrap()
}

fn value_of(db: &Db, key: &[u8]) -> Option<Vec<u8>> {
    db.get(key).unwrap()
}

#[test]
fn put_get_overwrite_and_delete() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path(), &Options::default()).unwrap();

    assert_eq!(value_of(&db, b"a"), None);
    db.put(b"a", b"1").unwrap();
    assert_eq!(value_of(&db, b"a"), Some(b"1".to_vec()));
    db.put(b"a", b"2").unwrap();
    assert_eq!(value_of(&db, b"a"), Some(b"2".to_vec()));
    db.delete(b"a").unwrap();
    assert_eq!(value_of(&db, b"a"), None);
    db.delete(b"never-written").unwrap();
}

#[test]
fn empty_values_are_kept_apart_from_missing_keys() {
    let dir = TempDir::new().unwrap();
    open(&dir).put(b"a", b"").unwrap();

    assert_eq!(value_of(&open(&dir), b"a"), Some(Vec::new()));
}

#[test]
fn reopen_replays_the_log() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path(), &Options::default()).unwrap();
    db.put(b"a", b"1").unwrap();
    db.put(b"b", b"2").unwrap();
    db.put(b"a", b"3").unwrap();
    db.delete(b"b").unwrap();
    drop(db);

    let db = Db::open(dir.path(), &Options::default()).unwrap();
    assert_eq!(value_of(&db, b"a"), Some(b"3".to_vec()));
    assert_eq!(value_of(&db, b"b"), None);
    assert_eq!(db.recovery_report().records_replayed, 4);
    assert_eq!(db.recovery_report().truncated_bytes, 0);
}

#[test]
fn new_database_files_are_private_to_the_owner() {
    let parent = TempDir::new().unwrap();
    let dir = parent.path().join("db");
    drop(Db::open(&dir, &buffered()).unwrap());

    let db = Db::open(&dir, &buffered()).unwrap();
    db.put(b"a", b"1").unwrap();
    db.flush().unwrap();
    drop(db);

    let mode = |path: &Path| fs::metadata(path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&dir), 0o700);
    for entry in fs::read_dir(&dir).unwrap() {
        let path = entry.unwrap().path();
        assert_eq!(mode(&path), 0o600, "{}", path.display());
    }
    let paths: Vec<_> = fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    for extension in ["sst", "log"] {
        let found = paths
            .iter()
            .any(|path| path.extension() == Some(extension.as_ref()));
        assert!(found, "no .{extension} file in {paths:?}");
    }
    assert!(dir.join("MANIFEST").exists());
}

#[test]
fn a_symlinked_log_is_refused() {
    let dir = TempDir::new().unwrap();
    let victim = dir.path().join("victim");
    fs::write(&victim, b"not a log").unwrap();
    std::os::unix::fs::symlink(&victim, dir.path().join("000001.log")).unwrap();

    let err = Db::open(dir.path(), &buffered()).unwrap_err();
    assert!(matches!(err, Error::Io(_)), "got {err:?}");
    assert_eq!(fs::read(&victim).unwrap(), b"not a log");
}

/// Writes `a`, `b`, then `c`, and returns the log length before `c`'s record.
fn write_three_records(dir: &TempDir) -> u64 {
    let db = open(dir);
    db.put(b"a", b"1").unwrap();
    db.put(b"b", b"2").unwrap();
    let len_before_c = wal_len(dir);
    db.put(b"c", b"3").unwrap();
    len_before_c
}

#[test]
fn torn_header_is_cut_and_saved() {
    let dir = TempDir::new().unwrap();
    let len_before_c = write_three_records(&dir);
    let original = fs::read(wal_path(&dir)).unwrap();
    // Crash five bytes into the record for `c`: its header is incomplete.
    edit_wal(&dir, |bytes| bytes.truncate(byte_index(len_before_c + 5)));

    let db = open(&dir);
    let report = db.recovery_report();
    assert_eq!(report.records_replayed, 2);
    assert_eq!(report.truncated_bytes, 5);
    let saved = fs::read(report.discarded_tail.as_ref().unwrap()).unwrap();
    assert_eq!(
        saved,
        original[byte_index(len_before_c)..byte_index(len_before_c + 5)]
    );
    assert_eq!(value_of(&db, b"b"), Some(b"2".to_vec()));
    assert_eq!(value_of(&db, b"c"), None);
    assert_eq!(wal_len(&dir), len_before_c);

    db.put(b"d", b"4").unwrap();
    drop(db);
    let db = open(&dir);
    assert_eq!(value_of(&db, b"d"), Some(b"4".to_vec()));
    assert_eq!(db.recovery_report().truncated_bytes, 0);
}

#[test]
fn torn_payload_after_a_complete_header_is_cut() {
    let dir = TempDir::new().unwrap();
    let len_before_c = write_three_records(&dir);
    edit_wal(&dir, |bytes| {
        bytes.truncate(byte_index(len_before_c + HEADER_LEN + 2));
    });

    let db = open(&dir);
    assert_eq!(db.recovery_report().records_replayed, 2);
    assert_eq!(db.recovery_report().truncated_bytes, HEADER_LEN + 2);
    assert_eq!(value_of(&db, b"c"), None);
}

#[test]
fn damaged_final_record_is_treated_as_torn() {
    let dir = TempDir::new().unwrap();
    let len_before_c = write_three_records(&dir);
    edit_wal(&dir, |bytes| *bytes.last_mut().unwrap() ^= 0xFF);
    let len = wal_len(&dir);

    let db = open(&dir);
    assert_eq!(value_of(&db, b"b"), Some(b"2".to_vec()));
    assert_eq!(value_of(&db, b"c"), None);
    assert_eq!(db.recovery_report().truncated_bytes, len - len_before_c);
}

#[test]
fn zero_filled_tail_is_cut_without_a_copy() {
    let dir = TempDir::new().unwrap();
    write_three_records(&dir);
    let len = wal_len(&dir);
    // A crash after the file grew but before its data reached the disk.
    edit_wal(&dir, |bytes| bytes.extend_from_slice(&[0; 4096]));

    let db = open(&dir);
    assert_eq!(db.recovery_report().records_replayed, 3);
    assert_eq!(db.recovery_report().truncated_bytes, 4096);
    assert_eq!(db.recovery_report().discarded_tail, None);
    assert_eq!(wal_len(&dir), len);
}

#[test]
fn damaged_value_before_the_final_record_is_corruption() {
    let dir = TempDir::new().unwrap();
    write_three_records(&dir);
    // The first record is `a` = `1`: its value byte follows the one-byte key.
    let value_offset = HEADER_LEN + PAYLOAD_PREFIX_LEN + 1;
    edit_wal(&dir, |bytes| bytes[byte_index(value_offset)] ^= 0xFF);
    let len = wal_len(&dir);

    let err = Db::open(dir.path(), &buffered()).unwrap_err();
    assert!(
        matches!(err, Error::Corruption { offset: 0, .. }),
        "got {err:?}"
    );
    assert_eq!(wal_len(&dir), len, "a corrupt log is left untouched");
}

#[test]
fn damaged_length_pointing_past_the_end_is_corruption_not_a_cut() {
    let dir = TempDir::new().unwrap();
    write_three_records(&dir);
    // Large, but still under the record size limit, and far past the end of the file.
    edit_wal(&dir, |bytes| {
        bytes[4..8].copy_from_slice(&0x00F0_0000u32.to_le_bytes());
    });
    let len = wal_len(&dir);

    let err = Db::open(dir.path(), &buffered()).unwrap_err();
    assert!(
        matches!(err, Error::Corruption { offset: 0, .. }),
        "got {err:?}"
    );
    assert_eq!(
        wal_len(&dir),
        len,
        "acknowledged records after the damage are kept"
    );
}

#[test]
fn impossible_length_in_the_final_record_is_cut() {
    let dir = TempDir::new().unwrap();
    write_three_records(&dir);
    let len = wal_len(&dir);
    let mut garbage_header = vec![0xAB; 4];
    garbage_header.extend_from_slice(&u32::MAX.to_le_bytes());
    let mut file = OpenOptions::new()
        .append(true)
        .open(wal_path(&dir))
        .unwrap();
    file.write_all(&garbage_header).unwrap();
    drop(file);

    let db = open(&dir);
    assert_eq!(db.recovery_report().records_replayed, 3);
    assert_eq!(db.recovery_report().truncated_bytes, HEADER_LEN);
    assert_eq!(wal_len(&dir), len);
}

#[test]
fn a_second_handle_on_the_same_directory_is_refused() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);

    let err = Db::open(dir.path(), &buffered()).unwrap_err();
    assert!(matches!(err, Error::AlreadyOpen(_)), "got {err:?}");

    drop(db);
    open(&dir);
}

#[test]
fn arguments_outside_the_limits_are_rejected() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);

    assert!(matches!(db.put(b"", b"v"), Err(Error::EmptyKey)));
    assert!(matches!(db.delete(b""), Err(Error::EmptyKey)));
    let long_key = vec![b'k'; MAX_KEY_LEN + 1];
    assert!(matches!(
        db.put(&long_key, b"v"),
        Err(Error::KeyTooLarge { .. })
    ));
    let long_value = vec![b'v'; MAX_VALUE_LEN + 1];
    assert!(matches!(
        db.put(b"k", &long_value),
        Err(Error::ValueTooLarge { .. })
    ));

    let max_key = vec![b'k'; MAX_KEY_LEN];
    db.put(&max_key, b"v").unwrap();
    assert_eq!(value_of(&db, &max_key), Some(b"v".to_vec()));
}

#[test]
fn concurrent_writers_leave_the_memtable_in_log_order() {
    const THREADS: u8 = 8;
    const WRITES_PER_THREAD: u16 = 300;
    const KEYS: u16 = 16;

    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    // Every thread writes the same keys, so the final value of each key depends on the
    // order the writes were applied in.
    std::thread::scope(|scope| {
        for thread in 0..THREADS {
            let db = &db;
            scope.spawn(move || {
                for i in 0..WRITES_PER_THREAD {
                    let key = (i % KEYS).to_le_bytes();
                    db.put(&key, &[thread]).unwrap();
                }
            });
        }
    });
    let live: Vec<_> = (0..KEYS)
        .map(|key| value_of(&db, &key.to_le_bytes()))
        .collect();
    drop(db);

    let db = open(&dir);
    let total = u64::from(THREADS) * u64::from(WRITES_PER_THREAD);
    assert_eq!(db.recovery_report().records_replayed, total);
    let replayed: Vec<_> = (0..KEYS)
        .map(|key| value_of(&db, &key.to_le_bytes()))
        .collect();
    assert_eq!(live, replayed);
}

#[test]
fn flush_moves_the_memtable_to_an_sstable_and_drops_its_log() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    db.put(b"a", b"1").unwrap();
    db.delete(b"b").unwrap();
    let old_log = wal_path(&dir);
    db.flush().unwrap();

    assert_eq!(db.tables_per_level().unwrap(), vec![1, 0, 0, 0, 0, 0, 0]);
    assert!(!old_log.exists(), "the flushed log is deleted");
    assert_eq!(value_of(&db, b"a"), Some(b"1".to_vec()));
    db.flush().unwrap();
    assert_eq!(
        db.tables_per_level().unwrap()[0],
        1,
        "an empty memtable is not flushed"
    );
    drop(db);

    let db = open(&dir);
    assert_eq!(db.recovery_report().records_replayed, 0);
    assert_eq!(value_of(&db, b"a"), Some(b"1".to_vec()));
    assert_eq!(value_of(&db, b"b"), None);
}

fn key(i: u32) -> Vec<u8> {
    format!("key-{i:06}").into_bytes()
}

fn value(i: u32, round: u32) -> Vec<u8> {
    format!("value-{i}-{round}").into_bytes()
}

#[test]
fn compaction_moves_data_down_the_levels_and_keeps_the_latest_values() {
    const KEYS: u32 = 2_000;
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path(), &tiny()).unwrap();
    // Three rounds of overwrites, then delete every fifth key.
    for round in 0..3 {
        for i in 0..KEYS {
            db.put(&key(i), &value(i, round)).unwrap();
        }
    }
    for i in (0..KEYS).step_by(5) {
        db.delete(&key(i)).unwrap();
    }
    db.flush().unwrap();
    db.wait_for_compactions().unwrap();

    let levels = db.tables_per_level().unwrap();
    assert!(levels[0] < 4, "level 0 is compacted: {levels:?}");
    assert!(
        levels[2..].iter().sum::<usize>() > 0,
        "data reached level 2: {levels:?}"
    );
    let check = |db: &Db| {
        for i in 0..KEYS {
            let expected = (i % 5 != 0).then(|| value(i, 2));
            assert_eq!(value_of(db, &key(i)), expected, "key {i}");
        }
    };
    check(&db);
    drop(db);
    check(&Db::open(dir.path(), &tiny()).unwrap());
}

#[test]
fn deleting_everything_leaves_no_entries_behind() {
    let dir = TempDir::new().unwrap();
    // Uncompressed, so sizes compare entries: compressed values can end up smaller than the
    // tombstones of the keys whose tombstones have not reached the bottom level yet.
    let db = Db::open(dir.path(), &tiny().compression(false)).unwrap();
    for i in 0..500 {
        db.put(&key(i), &value(i, 0)).unwrap();
    }
    db.flush().unwrap();
    db.wait_for_compactions().unwrap();
    let full: u64 = files_with_extension(&dir, "sst")
        .iter()
        .map(|path| fs::metadata(path).unwrap().len())
        .sum();
    for i in 0..500 {
        db.delete(&key(i)).unwrap();
    }
    db.flush().unwrap();
    db.wait_for_compactions().unwrap();

    for i in 0..500 {
        assert_eq!(value_of(&db, &key(i)), None, "key {i}");
    }
    let remaining: u64 = files_with_extension(&dir, "sst")
        .iter()
        .map(|path| fs::metadata(path).unwrap().len())
        .sum();
    // Tombstones that reach the bottom level are dropped along with the values they hide.
    assert!(remaining < full, "{remaining} bytes left of {full}");
}

#[test]
fn readers_see_every_acknowledged_write_while_tables_are_flushed_and_compacted() {
    const KEYS: u32 = 3_000;
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path(), &tiny()).unwrap();
    // Keys below `written` have been acknowledged.
    let written = AtomicU32::new(0);

    std::thread::scope(|scope| {
        scope.spawn(|| {
            for i in 0..KEYS {
                db.put(&key(i), &value(i, 0)).unwrap();
                written.store(i + 1, Ordering::Release);
            }
        });
        for reader in 0..4u32 {
            let (db, written) = (&db, &written);
            scope.spawn(move || {
                let mut probe = reader;
                while written.load(Ordering::Acquire) < KEYS {
                    let limit = written.load(Ordering::Acquire);
                    if limit == 0 {
                        continue;
                    }
                    probe = (probe.wrapping_mul(7919).wrapping_add(13)) % limit;
                    assert_eq!(
                        value_of(db, &key(probe)),
                        Some(value(probe, 0)),
                        "key {probe}"
                    );
                }
            });
        }
    });
    db.wait_for_compactions().unwrap();
    assert!(db.tables_per_level().unwrap().iter().sum::<usize>() > 1);
}

#[test]
fn sstables_left_by_an_interrupted_flush_are_deleted_on_open() {
    let dir = TempDir::new().unwrap();
    open(&dir).put(b"a", b"1").unwrap();
    // Not named in the manifest, as if a crash hit before the manifest was written.
    let orphan = dir.path().join("000900.sst");
    fs::write(&orphan, b"half-written table").unwrap();

    let db = open(&dir);
    assert!(!orphan.exists());
    assert_eq!(value_of(&db, b"a"), Some(b"1".to_vec()));
    // File numbers continue past the orphan's, so the next table never reuses it.
    db.flush().unwrap();
    let tables = files_with_extension(&dir, "sst");
    assert_eq!(tables.len(), 1);
    assert!(tables[0].file_name().unwrap().to_str().unwrap() > "000900.sst");
}

#[test]
fn a_missing_manifest_next_to_sstables_is_corruption() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    db.put(b"a", b"1").unwrap();
    db.flush().unwrap();
    drop(db);
    fs::remove_file(dir.path().join("MANIFEST")).unwrap();

    let err = Db::open(dir.path(), &buffered()).unwrap_err();
    assert!(matches!(err, Error::CorruptFile { .. }), "got {err:?}");
    assert_eq!(
        files_with_extension(&dir, "sst").len(),
        1,
        "tables are not deleted"
    );
}

#[test]
fn a_damaged_sstable_is_reported_not_repaired() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    db.put(b"a", b"1").unwrap();
    db.flush().unwrap();
    drop(db);
    let table = files_with_extension(&dir, "sst").pop().unwrap();
    let mut bytes = fs::read(&table).unwrap();
    *bytes.last_mut().unwrap() ^= 0xFF; // the footer's checksum
    fs::write(&table, &bytes).unwrap();

    let err = Db::open(dir.path(), &buffered()).unwrap_err();
    assert!(matches!(err, Error::CorruptFile { .. }), "got {err:?}");
    assert_eq!(fs::read(&table).unwrap(), bytes);
}

#[test]
fn a_damaged_older_log_is_corruption_even_at_its_tail() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    db.put(b"a", b"1").unwrap();
    db.put(b"b", b"2").unwrap();
    drop(db);
    let older = wal_path(&dir);
    // A newer log exists, so the older one was sealed and synced before the crash.
    fs::write(dir.path().join("000050.log"), b"").unwrap();

    // Intact, both logs replay in order and writes go to the newer one.
    let db = open(&dir);
    assert_eq!(db.recovery_report().records_replayed, 2);
    db.put(b"c", b"3").unwrap();
    drop(db);
    assert_eq!(wal_path(&dir), dir.path().join("000050.log"));

    // A torn tail would be cut in the newest log; in a sealed one it is corruption.
    let len = fs::metadata(&older).unwrap().len();
    OpenOptions::new()
        .write(true)
        .open(&older)
        .unwrap()
        .set_len(len - 1)
        .unwrap();
    let err = Db::open(dir.path(), &buffered()).unwrap_err();
    assert!(matches!(err, Error::Corruption { .. }), "got {err:?}");
}

#[derive(Debug, Clone)]
enum Op {
    Put(u8, Vec<u8>),
    Delete(u8),
    Flush,
    Compact,
    Reopen,
}

fn op() -> impl Strategy<Value = Op> {
    // A small key space makes overwrites and deletes of live keys common.
    prop_oneof![
        8 => (0u8..32, vec(any::<u8>(), 0..48)).prop_map(|(key, value)| Op::Put(key, value)),
        4 => (0u8..32).prop_map(Op::Delete),
        1 => Just(Op::Flush),
        1 => Just(Op::Compact),
        1 => Just(Op::Reopen),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Any sequence of writes, flushes, compactions and reopens behaves like a plain
    /// `BTreeMap`, both while the database is open and after it is reopened.
    #[test]
    fn matches_an_in_memory_model(ops in vec(op(), 1..200)) {
        let dir = TempDir::new().unwrap();
        let options = buffered().memtable_size(256).table_size(256);
        let reopen = || Db::open(dir.path(), &options).unwrap();
        let mut db = reopen();
        let mut model = BTreeMap::new();

        for op in ops {
            match op {
                Op::Put(key, value) => {
                    db.put(&[key], &value).unwrap();
                    model.insert(key, value);
                    prop_assert_eq!(value_of(&db, &[key]), model.get(&key).cloned());
                }
                Op::Delete(key) => {
                    db.delete(&[key]).unwrap();
                    model.remove(&key);
                    prop_assert_eq!(value_of(&db, &[key]), None);
                }
                Op::Flush => db.flush().unwrap(),
                Op::Compact => db.wait_for_compactions().unwrap(),
                Op::Reopen => {
                    drop(db);
                    db = reopen();
                }
            }
        }

        for key in 0u8..32 {
            prop_assert_eq!(value_of(&db, &[key]), model.get(&key).cloned());
        }
        drop(db);
        let db = reopen();
        for key in 0u8..32 {
            prop_assert_eq!(value_of(&db, &[key]), model.get(&key).cloned());
        }
    }
}

fn snapshot_of(db: &Db) -> BTreeMap<Vec<u8>, Vec<u8>> {
    db.snapshot().unwrap().map(Result::unwrap).collect()
}

#[test]
fn a_snapshot_lists_live_keys_in_order_from_every_layer() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path(), &tiny()).unwrap();
    let mut expected = BTreeMap::new();
    for round in 0..3 {
        for i in (0..600).rev() {
            db.put(&key(i), &value(i, round)).unwrap();
            expected.insert(key(i), value(i, round));
        }
        for i in (round..600).step_by(7) {
            db.delete(&key(i)).unwrap();
            expected.remove(&key(i));
        }
    }
    // Some entries in SSTables, some in the memtable.
    db.wait_for_compactions().unwrap();
    db.put(&key(3), b"latest").unwrap();
    expected.insert(key(3), b"latest".to_vec());
    db.delete(&key(4)).unwrap();
    expected.remove(&key(4));
    assert!(db.tables_per_level().unwrap().iter().sum::<usize>() > 1);

    let pairs: Vec<_> = db.snapshot().unwrap().map(Result::unwrap).collect();
    assert!(
        pairs.windows(2).all(|w| w[0].0 < w[1].0),
        "sorted, no duplicates"
    );
    assert_eq!(pairs.into_iter().collect::<BTreeMap<_, _>>(), expected);

    let empty = TempDir::new().unwrap();
    assert_eq!(open(&empty).snapshot().unwrap().count(), 0);
}

#[test]
fn a_snapshot_ignores_later_writes_flushes_and_compactions() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path(), &tiny()).unwrap();
    for i in 0..1_000 {
        db.put(&key(i), &value(i, 0)).unwrap();
    }
    let before = snapshot_of(&db);
    let snapshot = db.snapshot().unwrap();
    for round in 1..4 {
        for i in 0..1_000 {
            db.put(&key(i), &value(i, round)).unwrap();
        }
    }
    for i in 0..500 {
        db.delete(&key(i)).unwrap();
    }
    db.flush().unwrap();
    db.wait_for_compactions().unwrap();

    let seen: BTreeMap<_, _> = snapshot.map(Result::unwrap).collect();
    assert_eq!(seen, before);
    assert_eq!(snapshot_of(&db).len(), 500);
}

#[test]
fn a_batch_applies_every_write_in_order() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path(), &Options::default()).unwrap();
    db.put(b"gone", b"x").unwrap();
    db.write_batch(&[
        BatchOp::Put {
            key: b"a",
            value: b"1",
        },
        BatchOp::Put {
            key: b"a",
            value: b"2",
        },
        BatchOp::Delete { key: b"gone" },
        BatchOp::Put {
            key: b"b",
            value: b"",
        },
    ])
    .unwrap();
    db.write_batch(&[]).unwrap();
    let check = |db: &Db| {
        assert_eq!(value_of(db, b"a"), Some(b"2".to_vec()));
        assert_eq!(value_of(db, b"b"), Some(Vec::new()));
        assert_eq!(value_of(db, b"gone"), None);
    };
    check(&db);
    drop(db);
    let db = Db::open(dir.path(), &Options::default()).unwrap();
    assert_eq!(db.recovery_report().records_replayed, 5);
    check(&db);

    // One invalid write rejects the whole batch.
    let err = db
        .write_batch(&[
            BatchOp::Put {
                key: b"c",
                value: b"3",
            },
            BatchOp::Delete { key: b"" },
        ])
        .unwrap_err();
    assert!(matches!(err, Error::EmptyKey), "{err:?}");
    assert_eq!(value_of(&db, b"c"), None);
}

#[test]
fn a_batch_larger_than_the_memtable_is_flushed_later() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path(), &tiny()).unwrap();
    let keys: Vec<_> = (0..2_000).map(key).collect();
    let values: Vec<_> = (0..2_000).map(|i| value(i, 0)).collect();
    let ops: Vec<_> = keys
        .iter()
        .zip(&values)
        .map(|(key, value)| BatchOp::Put { key, value })
        .collect();
    db.write_batch(&ops).unwrap();
    db.put(b"after", b"1").unwrap();
    db.flush().unwrap();
    db.wait_for_compactions().unwrap();
    assert_eq!(snapshot_of(&db).len(), 2_001);
    drop(db);
    let db = Db::open(dir.path(), &tiny()).unwrap();
    assert_eq!(value_of(&db, &key(1_999)), Some(value(1_999, 0)));
}

#[derive(Debug, Clone)]
enum ScanOp {
    Put(u8, Vec<u8>),
    Delete(u8),
    Flush,
    Compact,
}

fn scan_op() -> impl Strategy<Value = ScanOp> {
    prop_oneof![
        8 => (0u8..64, vec(any::<u8>(), 0..48)).prop_map(|(key, value)| ScanOp::Put(key, value)),
        3 => (0u8..64).prop_map(ScanOp::Delete),
        1 => Just(ScanOp::Flush),
        1 => Just(ScanOp::Compact),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    /// A scan of any range sees exactly the model's keys in that range, wherever the
    /// entries live: memtable, sealed memtable, or SSTables on several levels, compressed
    /// or not, with or without the block cache.
    #[test]
    fn scans_match_an_in_memory_model(
        ops in vec(scan_op(), 1..300),
        ranges in vec((0u8..70, proptest::option::of(0u8..70)), 1..12),
        compression in any::<bool>(),
        cache in any::<bool>(),
    ) {
        let dir = TempDir::new().unwrap();
        let options = buffered()
            .memtable_size(256)
            .table_size(256)
            .compression(compression)
            .block_cache_size(if cache { 4096 } else { 0 });
        let db = Db::open(dir.path(), &options).unwrap();
        let mut model = BTreeMap::new();
        for op in ops {
            match op {
                ScanOp::Put(key, value) => {
                    db.put(&[key], &value).unwrap();
                    model.insert(vec![key], value);
                }
                ScanOp::Delete(key) => {
                    db.delete(&[key]).unwrap();
                    model.remove(&vec![key]);
                }
                ScanOp::Flush => db.flush().unwrap(),
                ScanOp::Compact => db.wait_for_compactions().unwrap(),
            }
        }
        for (start, end) in ranges {
            let end = end.map(|end| vec![end]);
            let got: Vec<_> = db
                .scan(&[start], end.as_deref())
                .unwrap()
                .map(Result::unwrap)
                .collect();
            let expected: Vec<_> = model
                .range(vec![start]..)
                .take_while(|(key, _)| end.as_ref().is_none_or(|end| *key < end))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect();
            prop_assert_eq!(got, expected);
        }
    }
}

#[test]
fn a_scan_with_an_empty_start_covers_everything() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path(), &tiny()).unwrap();
    for i in 0..300 {
        db.put(&key(i), &value(i, 0)).unwrap();
    }
    db.wait_for_compactions().unwrap();
    assert_eq!(db.scan(&[], None).unwrap().count(), 300);
    assert_eq!(db.scan(&key(100), Some(&key(110))).unwrap().count(), 10);
    assert_eq!(db.scan(&key(110), Some(&key(100))).unwrap().count(), 0);
}

#[test]
fn concurrent_synced_writes_are_committed_in_groups_and_survive_a_reopen() {
    const THREADS: u32 = 16;
    const WRITES: u32 = 40;
    let dir = TempDir::new().unwrap();
    let options = Options::default().durability(Durability::Sync);
    let db = Db::open(dir.path(), &options).unwrap();
    std::thread::scope(|scope| {
        for thread in 0..THREADS {
            let db = &db;
            scope.spawn(move || {
                for i in 0..WRITES {
                    let key = format!("t{thread:02}-{i:03}");
                    db.put(key.as_bytes(), &value(i, thread)).unwrap();
                }
            });
        }
    });
    drop(db);
    let db = Db::open(dir.path(), &options).unwrap();
    assert_eq!(
        db.recovery_report().records_replayed,
        u64::from(THREADS * WRITES)
    );
    for thread in 0..THREADS {
        for i in 0..WRITES {
            let key = format!("t{thread:02}-{i:03}");
            assert_eq!(value_of(&db, key.as_bytes()), Some(value(i, thread)));
        }
    }
}

#[test]
fn a_failed_group_reports_the_error_to_every_writer() {
    let dir = TempDir::new().unwrap();
    let db = open(&dir);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            let db = &db;
            scope.spawn(move || {
                // Oversized writes fail before they queue; the others still succeed.
                let big = vec![0u8; MAX_VALUE_LEN + 1];
                assert!(matches!(
                    db.put(b"k", &big),
                    Err(Error::ValueTooLarge { .. })
                ));
                db.put(b"k", b"v").unwrap();
            });
        }
    });
    assert_eq!(value_of(&db, b"k"), Some(b"v".to_vec()));
}

#[test]
fn a_checkpoint_is_a_consistent_database_of_its_own() {
    let dir = TempDir::new().unwrap();
    let db = Db::open(dir.path(), &tiny()).unwrap();
    let mut expected = BTreeMap::new();
    for i in 0..800 {
        db.put(&key(i), &value(i, 0)).unwrap();
        expected.insert(key(i), value(i, 0));
    }
    for i in (0..800).step_by(5) {
        db.delete(&key(i)).unwrap();
        expected.remove(&key(i));
    }
    // Some writes stay in the memtable: the checkpoint must flush them.
    db.put(b"last", b"write").unwrap();
    expected.insert(b"last".to_vec(), b"write".to_vec());

    let backups = TempDir::new().unwrap();
    let dest = backups.path().join("backup");
    db.checkpoint(&dest).unwrap();
    assert!(
        db.checkpoint(&dest).is_err(),
        "an existing directory is refused"
    );

    // Later writes reach the original only.
    for i in 0..800 {
        db.put(&key(i), b"after").unwrap();
    }
    db.wait_for_compactions().unwrap();

    let copy = Db::open(&dest, &tiny()).unwrap();
    assert_eq!(snapshot_of(&copy), expected);
    copy.put(b"copy", b"writable").unwrap();
    assert_eq!(value_of(&db, b"copy"), None);
    assert_eq!(value_of(&db, &key(1)), Some(b"after".to_vec()));
}

#[test]
fn compressed_tables_round_trip_and_the_cache_serves_repeated_reads() {
    let dir = TempDir::new().unwrap();
    let options = buffered().compression(true).block_cache_size(1024 * 1024);
    let db = Db::open(dir.path(), &options).unwrap();
    // Very compressible values.
    for i in 0..2_000 {
        db.put(&key(i), &[b'x'; 200]).unwrap();
    }
    db.flush().unwrap();
    let on_disk: u64 = files_with_extension(&dir, "sst")
        .iter()
        .map(|path| fs::metadata(path).unwrap().len())
        .sum();
    assert!(
        on_disk < 2_000 * 200 / 4,
        "{on_disk} bytes on disk for 400 KB of values"
    );

    for _ in 0..3 {
        for i in (0..2_000).step_by(97) {
            assert_eq!(value_of(&db, &key(i)), Some(vec![b'x'; 200]));
        }
    }
    let stats = db.cache_stats().unwrap();
    assert!(stats.hits > stats.misses, "{stats:?}");
    drop(db);

    // Reopened without compression, the old compressed tables still read.
    let db = Db::open(dir.path(), &buffered().compression(false)).unwrap();
    assert_eq!(value_of(&db, &key(1_999)), Some(vec![b'x'; 200]));
    assert!(db.cache_stats().is_some());
    let db_without_cache = {
        drop(db);
        Db::open(dir.path(), &buffered().block_cache_size(0)).unwrap()
    };
    assert!(db_without_cache.cache_stats().is_none());
}
