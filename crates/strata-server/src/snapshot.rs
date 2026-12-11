//! Snapshots of the key-value database, as stored in the Raft log directory and sent to
//! followers that fell behind the compacted log.
//!
//! A snapshot is every live key with its value, in key order:
//!
//! ```text
//! | key length u32 LE | key | value length u32 LE | value | ...
//! ```
//!
//! Loading one turns the database into an exact copy: keys the snapshot lacks are
//! deleted, and only keys whose value differs are written.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};

use strata_storage::{BatchOp, Db, MAX_KEY_LEN, MAX_VALUE_LEN, Snapshot};

pub(crate) type Error = Box<dyn std::error::Error + Send + Sync>;

/// A key and its value.
type Pair = (Vec<u8>, Vec<u8>);

/// Bytes of writes gathered into one batch while loading a snapshot.
const BATCH_BYTES: usize = 4 * 1024 * 1024;

/// Writes every key and value of `snapshot` to `out`, returning how many keys there
/// were. Gives up with an error once `cancel` is set.
pub(crate) fn write(
    snapshot: Snapshot,
    out: &mut impl Write,
    cancel: &AtomicBool,
) -> Result<u64, Error> {
    let mut keys = 0;
    for item in snapshot {
        if cancel.load(Ordering::Relaxed) {
            return Err("cancelled".into());
        }
        let (key, value) = item?;
        for bytes in [&key, &value] {
            let len = u32::try_from(bytes.len()).expect("keys and values are size-checked");
            out.write_all(&len.to_le_bytes())?;
            out.write_all(bytes)?;
        }
        keys += 1;
    }
    out.flush()?;
    Ok(keys)
}

/// What loading a snapshot changed.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Loaded {
    /// Keys in the snapshot.
    pub(crate) keys: u64,
    /// Keys written because they were missing or held another value.
    pub(crate) written: u64,
    /// Keys deleted because the snapshot lacks them.
    pub(crate) deleted: u64,
}

/// Makes `db` hold exactly the keys and values of the snapshot in `data`.
///
/// Not atomic: if it fails or the process stops midway, the database holds a mix of its
/// old contents and the snapshot's, and loading the snapshot again repairs it.
pub(crate) fn load(db: &Db, data: impl Read) -> Result<Loaded, Error> {
    let mut theirs = Records::new(data);
    let mut ours = db.snapshot()?;
    let mut batch = Batch::default();
    let mut loaded = Loaded::default();

    let mut mine = ours.next().transpose()?;
    let mut incoming = theirs.next()?;
    loop {
        match (mine.take(), incoming.take()) {
            (None, None) => break,
            (Some((key, _)), next) if next.as_ref().is_none_or(|(k, _)| key < *k) => {
                batch.push(db, key, None)?;
                loaded.deleted += 1;
                mine = ours.next().transpose()?;
                incoming = next;
            }
            (current, Some((key, value))) => {
                loaded.keys += 1;
                let same = match current {
                    Some((ours_key, ours_value)) if ours_key == key => {
                        let same = ours_value == value;
                        mine = ours.next().transpose()?;
                        same
                    }
                    other => {
                        mine = other;
                        false
                    }
                };
                if !same {
                    batch.push(db, key, Some(value))?;
                    loaded.written += 1;
                }
                incoming = theirs.next()?;
            }
            (Some(_), None) => unreachable!("handled by the deletion arm"),
        }
    }
    batch.flush(db)?;
    Ok(loaded)
}

#[derive(Default)]
struct Batch {
    writes: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    bytes: usize,
}

impl Batch {
    fn push(&mut self, db: &Db, key: Vec<u8>, value: Option<Vec<u8>>) -> Result<(), Error> {
        self.bytes += key.len() + value.as_ref().map_or(0, Vec::len);
        self.writes.push((key, value));
        if self.bytes >= BATCH_BYTES {
            self.flush(db)?;
        }
        Ok(())
    }

    fn flush(&mut self, db: &Db) -> Result<(), Error> {
        let ops: Vec<BatchOp<'_>> = self
            .writes
            .iter()
            .map(|(key, value)| match value {
                Some(value) => BatchOp::Put { key, value },
                None => BatchOp::Delete { key },
            })
            .collect();
        db.write_batch(&ops)?;
        self.writes.clear();
        self.bytes = 0;
        Ok(())
    }
}

/// Decodes the records of a snapshot, checking that keys are valid and ascending.
struct Records<R> {
    reader: BufReader<R>,
    last: Option<Vec<u8>>,
}

impl<R: Read> Records<R> {
    fn new(data: R) -> Self {
        Records {
            reader: BufReader::with_capacity(256 * 1024, data),
            last: None,
        }
    }

    fn next(&mut self) -> Result<Option<Pair>, Error> {
        // A clean end falls between records.
        if self.reader.fill_buf()?.is_empty() {
            return Ok(None);
        }
        let mut len = [0; 4];
        self.reader.read_exact(&mut len).map_err(truncated)?;
        let key = self.field(len, MAX_KEY_LEN)?;
        self.reader.read_exact(&mut len).map_err(truncated)?;
        let value = self.field(len, MAX_VALUE_LEN)?;
        if key.is_empty() || self.last.as_ref().is_some_and(|last| *last >= key) {
            return Err("snapshot keys are empty or out of order".into());
        }
        self.last = Some(key.clone());
        Ok(Some((key, value)))
    }

    fn field(&mut self, len: [u8; 4], max: usize) -> Result<Vec<u8>, Error> {
        let len = u32::from_le_bytes(len) as usize;
        if len > max {
            return Err(format!("snapshot holds a field of {len} bytes").into());
        }
        let mut bytes = vec![0; len];
        self.reader.read_exact(&mut bytes).map_err(truncated)?;
        Ok(bytes)
    }
}

fn truncated(err: io::Error) -> Error {
    if err.kind() == io::ErrorKind::UnexpectedEof {
        "snapshot ends inside a record".into()
    } else {
        err.into()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use strata_storage::{Durability, Options};
    use tempfile::TempDir;

    use super::*;

    fn open(dir: &TempDir) -> Db {
        Db::open(
            dir.path(),
            &Options::default().durability(Durability::Buffered),
        )
        .unwrap()
    }

    fn contents(db: &Db) -> BTreeMap<Vec<u8>, Vec<u8>> {
        db.snapshot().unwrap().map(Result::unwrap).collect()
    }

    fn encode(db: &Db) -> Vec<u8> {
        let mut out = Vec::new();
        write(db.snapshot().unwrap(), &mut out, &AtomicBool::new(false)).unwrap();
        out
    }

    #[test]
    fn loading_a_snapshot_copies_the_source_exactly() {
        let (a, b) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let (source, target) = (open(&a), open(&b));
        for i in 0..300u32 {
            source
                .put(format!("k{i:03}").as_bytes(), &i.to_le_bytes())
                .unwrap();
        }
        source.put(b"empty", b"").unwrap();
        // The target shares some keys, holds others with different values, and has
        // keys the source lacks, before, between and after the source's.
        for i in (0..400u32).step_by(3) {
            let value = if i % 2 == 0 { i } else { i + 1 };
            target
                .put(format!("k{i:03}").as_bytes(), &value.to_le_bytes())
                .unwrap();
        }
        target.put(b"a-first", b"x").unwrap();
        target.put(b"z-last", b"x").unwrap();

        let data = encode(&source);
        let loaded = load(&target, data.as_slice()).unwrap();
        assert_eq!(contents(&target), contents(&source));
        assert_eq!(loaded.keys, 301);
        // Keys 0..300 step 3 with odd i held another value; 300..400 step 3 and the two
        // extra keys are not in the source.
        assert_eq!(loaded.deleted, (300..400).step_by(3).count() as u64 + 2);
        let same = (0..300).step_by(3).filter(|i| i % 2 == 0).count() as u64;
        assert_eq!(loaded.written, 301 - same);

        // Loading it again changes nothing.
        let again = load(&target, data.as_slice()).unwrap();
        assert_eq!((again.written, again.deleted), (0, 0));
        // An empty snapshot empties the database.
        load(&target, &[][..]).unwrap();
        assert!(contents(&target).is_empty());
    }

    #[test]
    fn malformed_snapshots_are_refused() {
        let dir = TempDir::new().unwrap();
        let db = open(&dir);
        let record = |key: &[u8], value: &[u8]| {
            let mut out = Vec::new();
            for bytes in [key, value] {
                out.extend_from_slice(&u32::try_from(bytes.len()).unwrap().to_le_bytes());
                out.extend_from_slice(bytes);
            }
            out
        };
        let good = record(b"a", b"1");
        assert!(load(&db, &good[..good.len() - 1]).is_err(), "truncated");
        assert!(load(&db, &good[..2]).is_err(), "truncated length");
        let unordered = [record(b"b", b"1"), record(b"a", b"1")].concat();
        assert!(load(&db, unordered.as_slice()).is_err());
        assert!(load(&db, record(b"", b"1").as_slice()).is_err());
        let mut huge = u32::MAX.to_le_bytes().to_vec();
        huge.extend_from_slice(b"k");
        assert!(load(&db, huge.as_slice()).is_err());
    }

    #[test]
    fn writing_stops_when_cancelled() {
        let dir = TempDir::new().unwrap();
        let db = open(&dir);
        db.put(b"k", b"v").unwrap();
        let result = write(
            db.snapshot().unwrap(),
            &mut Vec::new(),
            &AtomicBool::new(true),
        );
        assert!(result.is_err());
    }
}
