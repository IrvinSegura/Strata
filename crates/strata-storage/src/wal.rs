//! Write-ahead log (WAL).
//!
//! Every write is appended here before it reaches the memtable, so the memtable can be
//! rebuilt after a crash by replaying the log.
//!
//! # Record format
//!
//! All integers are little-endian.
//!
//! ```text
//! +-------------+-------------+------------------------------+
//! | crc32 (u32) | len (u32)   | payload (len bytes)          |
//! +-------------+-------------+------------------------------+
//!
//! payload = | kind (u8) | key_len (u32) | key | value |
//! ```
//!
//! `value` is the rest of the payload and is empty for deletes. The checksum covers `len`
//! and the payload, so a damaged length field is caught as well.
//!
//! # Recovery
//!
//! Replay stops at the first record that fails a check. The bytes from there to the end of
//! the file (the tail) are then classified:
//!
//! - **All zeros**: the file grew but its data never reached the disk. The tail is cut.
//! - **At most one record long, with no valid record inside**: a torn final write. A copy
//!   is saved as `wal.log.discarded-<offset>` and the tail is cut.
//! - **Anything else**: acknowledged writes may follow the damage, so opening fails with
//!   [`Error::Corruption`] and the file is left untouched.
//!
//! A record that passes its checksum but does not decode is always corruption.
//!
//! These rules apply only to the newest log. When the memtable fills up, its log is synced
//! and sealed before the next one is created, so an older log that still awaits its flush
//! must be intact: any damage in it is corruption.

use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::error::{Error, Result, corruption};
use crate::fs_util;
use crate::limits::{MAX_KEY_LEN, MAX_VALUE_LEN};
use crate::options::Durability;

const CRC_LEN: usize = 4;
const HEADER_LEN: usize = CRC_LEN + 4;
const PAYLOAD_PREFIX_LEN: usize = 1 + 4;
const MAX_PAYLOAD_LEN: usize = PAYLOAD_PREFIX_LEN + MAX_KEY_LEN + MAX_VALUE_LEN;
const MAX_RECORD_LEN: usize = HEADER_LEN + MAX_PAYLOAD_LEN;

const KIND_PUT: u8 = 1;
const KIND_DELETE: u8 = 2;

const READ_BUFFER_CAPACITY: usize = 64 * 1024;
/// Encode buffers larger than this are freed after a write instead of kept for reuse,
/// so one huge value does not pin its memory for the life of the log.
const RETAINED_BUFFER_CAPACITY: usize = 1024 * 1024;

/// What replaying the log found when the database was opened.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct RecoveryReport {
    /// Records applied to the memtable.
    pub records_replayed: u64,
    /// Bytes cut from the end of the log: a torn final write or zero fill.
    pub truncated_bytes: u64,
    /// Where a copy of the cut bytes was saved. `None` when nothing was cut or the cut
    /// bytes were all zeros.
    pub discarded_tail: Option<PathBuf>,
}

/// One logged operation. Borrows its bytes, so encoding needs no extra copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Record<'a> {
    Put { key: &'a [u8], value: &'a [u8] },
    Delete { key: &'a [u8] },
}

/// Append-only handle to the log file.
#[derive(Debug)]
pub(crate) struct Wal {
    file: File,
    durability: Durability,
    /// Length of the log made of complete, acknowledged records.
    len: u64,
    /// Set when a failed append could not be rolled back, since the bytes on disk are then
    /// unknown and appending more could bury a damaged record mid-log; and once the log is
    /// sealed, since recovery expects a sealed log to be exactly what was synced.
    failed: bool,
    encode_buf: Vec<u8>,
    #[cfg(test)]
    fault: Option<Fault>,
}

/// Failures the unit tests inject into [`Wal::append`].
#[cfg(test)]
#[derive(Debug, Clone, Copy)]
enum Fault {
    /// Write half of the record, then fail.
    Write,
    /// As `Write`, and the rollback fails too.
    WriteAndRollback,
}

impl Wal {
    /// Opens or creates the log at `path` and replays every valid record into `apply`.
    pub(crate) fn open(
        path: &Path,
        durability: Durability,
        mut apply: impl FnMut(Record<'_>),
    ) -> Result<(Self, RecoveryReport)> {
        let file = fs_util::open_file(
            path,
            OpenOptions::new().read(true).append(true).create(true),
        )?;
        let file_len = file.metadata()?.len();

        let replayed = replay(&file, path, file_len, &mut apply)?;
        let mut report = RecoveryReport {
            records_replayed: replayed.records,
            ..RecoveryReport::default()
        };
        if replayed.valid_len < file_len {
            if let Tail::Torn(bytes) = classify_tail(&file, path, replayed.valid_len, file_len)? {
                report.discarded_tail = Some(save_discarded(path, replayed.valid_len, &bytes)?);
            }
            file.set_len(replayed.valid_len)?;
            fs_util::sync_all(&file)?;
            report.truncated_bytes = file_len - replayed.valid_len;
        }

        let wal = Wal {
            file,
            durability,
            len: replayed.valid_len,
            failed: false,
            encode_buf: Vec::new(),
            #[cfg(test)]
            fault: None,
        };
        Ok((wal, report))
    }

    /// Replays a sealed log: one that a newer log replaced. Unlike [`Wal::open`], it
    /// never cuts anything, because damage in a sealed log cannot come from a crash.
    pub(crate) fn replay_sealed(path: &Path, mut apply: impl FnMut(Record<'_>)) -> Result<u64> {
        let file = fs_util::open_file(path, OpenOptions::new().read(true))?;
        let file_len = file.metadata()?.len();
        let replayed = replay(&file, path, file_len, &mut apply)?;
        if replayed.valid_len < file_len {
            return Err(corruption(
                path,
                replayed.valid_len,
                "damaged record in a sealed log",
            ));
        }
        Ok(replayed.records)
    }

    /// Syncs the log so it is complete on disk before a newer log replaces it, whatever
    /// the durability setting. No record may be appended afterwards.
    pub(crate) fn seal(&mut self) -> Result<()> {
        if self.failed {
            return Err(Error::WalFailed);
        }
        self.failed = true;
        fs_util::sync_data(&self.file).map_err(Error::Io)
    }

    /// Appends one record. Returns only once the record is as durable as `durability` says.
    #[cfg(test)]
    pub(crate) fn append(&mut self, record: Record<'_>) -> Result<()> {
        self.append_batch(&[record])
    }

    /// Appends records with one write and at most one sync, returning once they are as
    /// durable as `durability` says. A crash can keep a prefix of them: replay cuts the
    /// log at the first incomplete record.
    pub(crate) fn append_batch(&mut self, records: &[Record<'_>]) -> Result<()> {
        if self.failed {
            return Err(Error::WalFailed);
        }

        self.encode_buf.clear();
        for &record in records {
            encode(record, &mut self.encode_buf);
        }
        let written = self.encode_buf.len() as u64;
        let result = self.write_encoded();
        if self.encode_buf.capacity() > RETAINED_BUFFER_CAPACITY {
            self.encode_buf = Vec::new();
        }

        match result {
            Ok(()) => {
                self.len += written;
                Ok(())
            }
            Err(err) => {
                // After a failed fsync Linux may mark the record's pages clean without
                // writing them, so a reopen in this boot could still read it back. Cut it.
                if self.rollback().is_err() {
                    self.failed = true;
                }
                Err(Error::Io(err))
            }
        }
    }

    fn write_encoded(&mut self) -> io::Result<()> {
        #[cfg(test)]
        if self.fault.is_some() {
            let half = self.encode_buf.len() / 2;
            self.file.write_all(&self.encode_buf[..half])?;
            return Err(io::Error::other("injected write failure"));
        }

        self.file.write_all(&self.encode_buf)?;
        match self.durability {
            Durability::Sync => fs_util::sync_data(&self.file),
            Durability::Buffered => Ok(()),
        }
    }

    /// Cuts the log back to its last acknowledged record.
    fn rollback(&mut self) -> io::Result<()> {
        #[cfg(test)]
        if let Some(Fault::WriteAndRollback) = self.fault.take() {
            return Err(io::Error::other("injected rollback failure"));
        }

        self.file.set_len(self.len)?;
        fs_util::sync_all(&self.file)
    }
}

struct Replay {
    /// Length of the prefix of the file made of complete, valid records.
    valid_len: u64,
    records: u64,
}

fn replay(
    file: &File,
    path: &Path,
    file_len: u64,
    apply: &mut impl FnMut(Record<'_>),
) -> Result<Replay> {
    let mut reader = BufReader::with_capacity(READ_BUFFER_CAPACITY, file);
    let mut header = [0u8; HEADER_LEN];
    let mut payload = Vec::new();
    let mut offset = 0u64;
    let mut records = 0u64;

    loop {
        let stop = Replay {
            valid_len: offset,
            records,
        };

        if read_up_to(&mut reader, &mut header)? < HEADER_LEN {
            return Ok(stop);
        }
        let (stored_crc, len_bytes) = parse_header(header);
        let len = u32::from_le_bytes(len_bytes) as usize;
        // Checked before allocating, so a damaged length cannot trigger a huge allocation.
        if len > MAX_PAYLOAD_LEN {
            return Ok(stop);
        }
        let record_end = offset + (HEADER_LEN + len) as u64;
        if record_end > file_len {
            return Ok(stop);
        }

        payload.resize(len, 0);
        reader.read_exact(&mut payload)?;
        if checksum(len_bytes, &payload) != stored_crc {
            return Ok(stop);
        }

        let record = decode(&payload).ok_or_else(|| {
            corruption(
                path,
                offset,
                "record passes its checksum but does not decode",
            )
        })?;
        apply(record);
        records += 1;
        offset = record_end;
    }
}

/// The bytes after the last valid record, once they are known to be safe to cut.
enum Tail {
    Zeros,
    Torn(Vec<u8>),
}

fn classify_tail(file: &File, path: &Path, offset: u64, file_len: u64) -> Result<Tail> {
    let tail_len = file_len - offset;
    let mut reader = BufReader::with_capacity(READ_BUFFER_CAPACITY, file);
    reader.seek(SeekFrom::Start(offset))?;
    let mut reader = reader.take(tail_len);

    if tail_len > MAX_RECORD_LEN as u64 {
        // Too long to be one torn record; acceptable only as zero fill.
        if all_zeros(&mut reader)? {
            return Ok(Tail::Zeros);
        }
        return Err(corruption(
            path,
            offset,
            "damaged region is longer than one record",
        ));
    }

    let mut bytes = Vec::new();
    reader.read_to_end(&mut bytes)?;
    if bytes.iter().all(|&byte| byte == 0) {
        return Ok(Tail::Zeros);
    }
    // Skip the first byte: the damaged record itself starts there.
    if contains_valid_record(&bytes[1..]) {
        return Err(corruption(
            path,
            offset,
            "damaged record is followed by valid records",
        ));
    }
    Ok(Tail::Torn(bytes))
}

/// Whether a valid record starts at any byte of `bytes`.
fn contains_valid_record(bytes: &[u8]) -> bool {
    (0..bytes.len()).any(|start| decode_record_at(&bytes[start..]).is_some())
}

fn decode_record_at(bytes: &[u8]) -> Option<Record<'_>> {
    let (header, rest) = bytes.split_first_chunk::<HEADER_LEN>()?;
    let (stored_crc, len_bytes) = parse_header(*header);
    let len = u32::from_le_bytes(len_bytes) as usize;
    if len > MAX_PAYLOAD_LEN || len > rest.len() {
        return None;
    }
    let payload = &rest[..len];
    if checksum(len_bytes, payload) != stored_crc {
        return None;
    }
    decode(payload)
}

/// Saves bytes about to be cut from the log next to it, durably, before they are cut.
fn save_discarded(wal_path: &Path, offset: u64, bytes: &[u8]) -> Result<PathBuf> {
    let mut name = wal_path.file_name().unwrap_or_default().to_os_string();
    name.push(format!(".discarded-{offset}"));
    let path = wal_path.with_file_name(name);

    let mut file = fs_util::open_file(
        &path,
        OpenOptions::new().write(true).create(true).truncate(true),
    )?;
    file.write_all(bytes)?;
    fs_util::sync_all(&file)?;
    fs_util::sync_dir(wal_path.parent().unwrap_or(Path::new(".")))?;
    Ok(path)
}

fn all_zeros(reader: &mut impl Read) -> io::Result<bool> {
    let mut chunk = vec![0u8; READ_BUFFER_CAPACITY];
    loop {
        match reader.read(&mut chunk) {
            Ok(0) => return Ok(true),
            Ok(n) if chunk[..n].iter().any(|&byte| byte != 0) => return Ok(false),
            Ok(_) => {}
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            Err(err) => return Err(err),
        }
    }
}

/// Fills as much of `buf` as the reader has left; returns how many bytes were read.
fn read_up_to(reader: &mut impl Read, buf: &mut [u8]) -> io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match reader.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            Err(err) => return Err(err),
        }
    }
    Ok(filled)
}

fn parse_header(header: [u8; HEADER_LEN]) -> (u32, [u8; 4]) {
    let [c0, c1, c2, c3, l0, l1, l2, l3] = header;
    (u32::from_le_bytes([c0, c1, c2, c3]), [l0, l1, l2, l3])
}

fn checksum(len_bytes: [u8; 4], payload: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&len_bytes);
    hasher.update(payload);
    hasher.finalize()
}

fn encode(record: Record<'_>, buf: &mut Vec<u8>) {
    let (kind, key, value) = match record {
        Record::Put { key, value } => (KIND_PUT, key, value),
        Record::Delete { key } => (KIND_DELETE, key, &[][..]),
    };
    debug_assert!(
        crate::limits::check_sizes(key, value).is_ok(),
        "callers check sizes first"
    );

    let start = buf.len();
    let payload_len = PAYLOAD_PREFIX_LEN + key.len() + value.len();
    buf.reserve(HEADER_LEN + payload_len);
    buf.extend_from_slice(&[0; CRC_LEN]); // filled in below
    buf.extend_from_slice(&encoded_len(payload_len).to_le_bytes());
    buf.push(kind);
    buf.extend_from_slice(&encoded_len(key.len()).to_le_bytes());
    buf.extend_from_slice(key);
    buf.extend_from_slice(value);

    let crc = crc32fast::hash(&buf[start + CRC_LEN..]);
    buf[start..start + CRC_LEN].copy_from_slice(&crc.to_le_bytes());
}

fn encoded_len(len: usize) -> u32 {
    u32::try_from(len).expect("record sizes are bounded by check_sizes")
}

fn decode(payload: &[u8]) -> Option<Record<'_>> {
    let (&kind, rest) = payload.split_first()?;
    let (key_len, rest) = rest.split_first_chunk::<4>()?;
    let key_len = u32::from_le_bytes(*key_len) as usize;
    if key_len == 0 || key_len > MAX_KEY_LEN || key_len > rest.len() {
        return None;
    }
    let (key, value) = rest.split_at(key_len);
    match kind {
        KIND_PUT if value.len() <= MAX_VALUE_LEN => Some(Record::Put { key, value }),
        KIND_DELETE if value.is_empty() => Some(Record::Delete { key }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use tempfile::TempDir;

    use super::*;

    type OwnedRecord = (Vec<u8>, Option<Vec<u8>>);

    fn encoded(record: Record<'_>) -> Vec<u8> {
        let mut buf = Vec::new();
        encode(record, &mut buf);
        buf
    }

    fn put(key: &'static [u8]) -> Record<'static> {
        Record::Put { key, value: b"v" }
    }

    fn owned(record: Record<'_>) -> OwnedRecord {
        match record {
            Record::Put { key, value } => (key.to_vec(), Some(value.to_vec())),
            Record::Delete { key } => (key.to_vec(), None),
        }
    }

    fn open(path: &Path) -> (Wal, Vec<OwnedRecord>, RecoveryReport) {
        let mut replayed = Vec::new();
        let (wal, report) = Wal::open(path, Durability::Buffered, |record| {
            replayed.push(owned(record));
        })
        .unwrap();
        (wal, replayed, report)
    }

    fn file_len(path: &Path) -> u64 {
        fs::metadata(path).unwrap().len()
    }

    #[test]
    fn encode_then_decode_round_trips() {
        let put = Record::Put {
            key: b"key",
            value: b"value",
        };
        let delete = Record::Delete { key: b"key" };
        for record in [put, delete] {
            assert_eq!(decode_record_at(&encoded(record)), Some(record));
        }
    }

    #[test]
    fn encode_writes_header_length_and_checksum() {
        let buf = encoded(Record::Put {
            key: b"k",
            value: b"vv",
        });
        let len = u32::from_le_bytes(buf[4..8].try_into().unwrap()) as usize;
        assert_eq!(len, buf.len() - HEADER_LEN);
        let crc = u32::from_le_bytes(buf[..4].try_into().unwrap());
        assert_eq!(crc, crc32fast::hash(&buf[CRC_LEN..]));
    }

    #[test]
    fn decode_rejects_malformed_payloads() {
        assert_eq!(decode(&[]), None);
        assert_eq!(decode(&[KIND_PUT, 1, 0]), None, "truncated key length");
        assert_eq!(decode(&[KIND_PUT, 0, 0, 0, 0]), None, "empty key");
        assert_eq!(
            decode(&[KIND_PUT, 5, 0, 0, 0, b'k']),
            None,
            "key runs past payload"
        );
        assert_eq!(decode(&[9, 1, 0, 0, 0, b'k']), None, "unknown kind");
        assert_eq!(
            decode(&[KIND_DELETE, 1, 0, 0, 0, b'k', b'v']),
            None,
            "delete with value"
        );
    }

    #[test]
    fn failed_append_is_rolled_back_and_the_log_stays_usable() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("wal.log");
        let (mut wal, _, _) = open(&path);
        wal.append(put(b"a")).unwrap();
        let len_after_a = file_len(&path);

        wal.fault = Some(Fault::Write);
        assert!(matches!(wal.append(put(b"b")), Err(Error::Io(_))));
        assert_eq!(
            file_len(&path),
            len_after_a,
            "the half-written record is cut"
        );
        wal.append(put(b"c")).unwrap();
        drop(wal);

        let (_, replayed, report) = open(&path);
        assert_eq!(replayed, vec![owned(put(b"a")), owned(put(b"c"))]);
        assert_eq!(report.truncated_bytes, 0);
    }

    #[test]
    fn failed_rollback_refuses_later_appends() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("wal.log");
        let (mut wal, _, _) = open(&path);
        wal.append(put(b"a")).unwrap();

        wal.fault = Some(Fault::WriteAndRollback);
        assert!(matches!(wal.append(put(b"b")), Err(Error::Io(_))));
        assert!(matches!(wal.append(put(b"c")), Err(Error::WalFailed)));
        drop(wal);

        // Recovery on reopen cuts the half-written record and keeps a copy of it.
        let (_, replayed, report) = open(&path);
        assert_eq!(replayed, vec![owned(put(b"a"))]);
        assert!(report.truncated_bytes > 0);
        assert!(report.discarded_tail.is_some());
    }

    #[test]
    fn sealed_log_replays_but_never_cuts_damage() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("wal.log");
        let (mut wal, _, _) = open(&path);
        wal.append(put(b"a")).unwrap();
        wal.append(put(b"b")).unwrap();
        wal.seal().unwrap();
        assert!(matches!(wal.append(put(b"c")), Err(Error::WalFailed)));
        drop(wal);

        let mut replayed = Vec::new();
        let records = Wal::replay_sealed(&path, |record| replayed.push(owned(record))).unwrap();
        assert_eq!(records, 2);
        assert_eq!(replayed, vec![owned(put(b"a")), owned(put(b"b"))]);

        // A torn tail that the newest log would cut is corruption in a sealed one.
        let len = file_len(&path);
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len(len - 1).unwrap();
        let err = Wal::replay_sealed(&path, |_| {}).unwrap_err();
        assert!(matches!(err, Error::Corruption { .. }), "got {err:?}");
        assert_eq!(file_len(&path), len - 1, "a sealed log is left untouched");
    }

    #[test]
    fn record_that_passes_its_checksum_but_does_not_decode_is_corruption() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("wal.log");
        let payload = [9u8, 1, 0, 0, 0, b'k']; // unknown kind
        let len_bytes = u32::try_from(payload.len()).unwrap().to_le_bytes();
        let mut bytes = checksum(len_bytes, &payload).to_le_bytes().to_vec();
        bytes.extend_from_slice(&len_bytes);
        bytes.extend_from_slice(&payload);
        fs::write(&path, &bytes).unwrap();

        let err = Wal::open(&path, Durability::Buffered, |_| {}).unwrap_err();
        assert!(
            matches!(err, Error::Corruption { offset: 0, .. }),
            "got {err:?}"
        );
        assert_eq!(
            file_len(&path),
            bytes.len() as u64,
            "a corrupt log is left untouched"
        );
    }
}
