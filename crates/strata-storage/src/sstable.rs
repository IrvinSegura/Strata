//! Sorted string tables (SSTables): immutable files of sorted key-value entries.
//!
//! # Format
//!
//! All integers are little-endian.
//!
//! ```text
//! | data block 0 | data block 1 | ... | filter block | index block | footer |
//!
//! data block   = | contents | compression (u8) | crc32 |
//! contents     = entry*, or those entries compressed with LZ4 (block format, with the
//!                uncompressed length prepended as a u32)
//! entry        = | kind (u8) | key_len (u32) | value_len (u32) | key | value |
//! filter block = bloom filter (see `bloom.rs`) crc32
//! index block  = | smallest key (u32 len + bytes) | block count (u32) | handle* | crc32
//! handle       = | last key (u32 len + bytes) | offset (u64) | len (u32) |
//! footer       = | filter offset (u64) | filter len (u32) | index offset (u64) |
//!                | index len (u32) | entry count (u64) | magic (u64) | crc32 |
//! ```
//!
//! Each `crc32` covers the bytes of its own block before it, and every block length
//! includes its checksum. Keys are strictly increasing across the whole table. `kind` is
//! 1 for a value and 2 for a tombstone, which has an empty value. `compression` is 0 for
//! entries stored as they are and 1 for LZ4; a block is compressed only if that saves at
//! least an eighth of it.
//!
//! Tables of the first format (magic `STRATA01`) have no `compression` byte: their data
//! blocks are `entry* crc32`. They are still read; new tables use `STRATA02`.
//!
//! A table is fully written and synced before the manifest names it, so a damaged table
//! is never a crash artifact: every failed check is reported as corruption.

use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::bloom::{Bloom, BloomBuilder};
use crate::cache::BlockCache;
use crate::codec::{Cursor, check_crc, len_u32, put_bytes, put_u32, put_u64, seal_crc};
use crate::error::{Error, Result};
use crate::fs_util;
use crate::limits::{MAX_KEY_LEN, MAX_VALUE_LEN};

/// Data blocks are cut once they reach this size. A larger entry gets a block of its own.
const BLOCK_SIZE: usize = 4 * 1024;
const FOOTER_LEN: usize = 8 + 4 + 8 + 4 + 8 + 8 + 4;
const MAGIC_V1: u64 = u64::from_le_bytes(*b"STRATA01");
const MAGIC: u64 = u64::from_le_bytes(*b"STRATA02");
const CRC_LEN: usize = 4;

const RAW: u8 = 0;
const LZ4: u8 = 1;
/// No data block decompresses to more than this: one entry of the largest key and value,
/// or a block's worth of smaller ones.
const MAX_BLOCK_LEN: usize = 2 * (MAX_KEY_LEN + MAX_VALUE_LEN);

const KIND_VALUE: u8 = 1;
const KIND_TOMBSTONE: u8 = 2;

/// What a table stores for a key: a value, or `None` for a tombstone.
pub(crate) type Slot = Option<Vec<u8>>;

/// Writes one SSTable. Keys must be added in strictly increasing order.
#[derive(Debug)]
pub(crate) struct TableBuilder {
    path: PathBuf,
    file: BufWriter<File>,
    /// Bytes written to `file` so far.
    offset: u64,
    block: Vec<u8>,
    smallest: Option<Vec<u8>>,
    last_key: Vec<u8>,
    handles: Vec<u8>,
    block_count: u32,
    bloom: BloomBuilder,
    entries: u64,
    compress: bool,
}

impl TableBuilder {
    /// Starts a table at `path`; with `compress`, data blocks are compressed when it
    /// pays.
    pub(crate) fn create(path: &Path, compress: bool) -> Result<Self> {
        let file = fs_util::open_file(
            path,
            OpenOptions::new().write(true).create(true).truncate(true),
        )?;
        Ok(TableBuilder {
            path: path.to_path_buf(),
            file: BufWriter::with_capacity(64 * 1024, file),
            offset: 0,
            block: Vec::with_capacity(BLOCK_SIZE + 1024),
            smallest: None,
            last_key: Vec::new(),
            handles: Vec::new(),
            block_count: 0,
            bloom: BloomBuilder::default(),
            entries: 0,
            compress,
        })
    }

    /// Adds `key` with `value`, or a tombstone when `value` is `None`.
    pub(crate) fn add(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<()> {
        debug_assert!(
            self.smallest.is_none() || key > self.last_key.as_slice(),
            "keys must be added in increasing order"
        );
        let (kind, value) = match value {
            Some(value) => (KIND_VALUE, value),
            None => (KIND_TOMBSTONE, &[][..]),
        };
        self.block.push(kind);
        put_u32(&mut self.block, len_u32(key.len()));
        put_u32(&mut self.block, len_u32(value.len()));
        self.block.extend_from_slice(key);
        self.block.extend_from_slice(value);

        if self.smallest.is_none() {
            self.smallest = Some(key.to_vec());
        }
        self.last_key.clear();
        self.last_key.extend_from_slice(key);
        self.bloom.add(key);
        self.entries += 1;

        if self.block.len() >= BLOCK_SIZE {
            self.flush_block()?;
        }
        Ok(())
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.entries == 0
    }

    /// Approximate size of the finished file, used to split compaction output.
    pub(crate) fn estimated_size(&self) -> u64 {
        self.offset + self.block.len() as u64
    }

    fn flush_block(&mut self) -> Result<()> {
        if self.block.is_empty() {
            return Ok(());
        }
        let compressed = self
            .compress
            .then(|| lz4_flex::block::compress_prepend_size(&self.block))
            .filter(|compressed| compressed.len() <= self.block.len() - self.block.len() / 8);
        let mut block = if let Some(mut compressed) = compressed {
            compressed.push(LZ4);
            compressed
        } else {
            let mut raw = std::mem::take(&mut self.block);
            raw.push(RAW);
            raw
        };
        seal_crc(&mut block, 0);
        self.file.write_all(&block)?;
        put_bytes(&mut self.handles, &self.last_key);
        put_u64(&mut self.handles, self.offset);
        put_u32(&mut self.handles, len_u32(block.len()));
        self.block_count += 1;
        self.offset += block.len() as u64;
        // Reuse the larger of the two buffers for the next block.
        if block.capacity() > self.block.capacity() {
            self.block = block;
        }
        self.block.clear();
        Ok(())
    }

    /// Writes the filter, index and footer, then syncs the file. The caller syncs the
    /// directory before the table is named in the manifest.
    pub(crate) fn finish(mut self) -> Result<PathBuf> {
        assert!(!self.is_empty(), "an SSTable needs at least one entry");
        self.flush_block()?;

        let mut filter = self.bloom.finish();
        seal_crc(&mut filter, 0);
        let filter_offset = self.offset;
        self.file.write_all(&filter)?;
        self.offset += filter.len() as u64;

        let mut index = Vec::with_capacity(self.handles.len() + 64);
        put_bytes(&mut index, self.smallest.as_deref().unwrap_or_default());
        put_u32(&mut index, self.block_count);
        index.extend_from_slice(&self.handles);
        seal_crc(&mut index, 0);
        let index_offset = self.offset;
        self.file.write_all(&index)?;

        let mut footer = Vec::with_capacity(FOOTER_LEN);
        put_u64(&mut footer, filter_offset);
        put_u32(&mut footer, len_u32(filter.len()));
        put_u64(&mut footer, index_offset);
        put_u32(&mut footer, len_u32(index.len()));
        put_u64(&mut footer, self.entries);
        put_u64(&mut footer, MAGIC);
        seal_crc(&mut footer, 0);
        debug_assert_eq!(footer.len(), FOOTER_LEN);
        self.file.write_all(&footer)?;

        let file = self
            .file
            .into_inner()
            .map_err(io::IntoInnerError::into_error)?;
        fs_util::sync_all(&file)?;
        Ok(self.path)
    }
}

/// The footer's fields, before they are checked against the file.
struct Footer {
    filter_offset: u64,
    filter_len: u32,
    index_offset: u64,
    index_len: u32,
    magic: u64,
}

impl Footer {
    fn decode(bytes: &[u8]) -> Option<Self> {
        let mut cursor = Cursor::new(bytes);
        let filter_offset = cursor.u64()?;
        let filter_len = cursor.u32()?;
        let index_offset = cursor.u64()?;
        let index_len = cursor.u32()?;
        let _entries = cursor.u64()?;
        let magic = cursor.u64()?;
        Some(Footer {
            filter_offset,
            filter_len,
            index_offset,
            index_len,
            magic,
        })
    }
}

#[derive(Debug)]
struct BlockHandle {
    last_key: Vec<u8>,
    offset: u64,
    len: u32,
}

/// An open SSTable. Its index and filter are kept in memory; data blocks are read with
/// positional reads, so any number of threads can read one table at once.
#[derive(Debug)]
pub(crate) struct Table {
    number: u64,
    path: PathBuf,
    file: File,
    size: u64,
    smallest: Vec<u8>,
    blocks: Vec<BlockHandle>,
    bloom: Bloom,
    /// Whether data blocks end in a compression byte (format 2).
    tagged: bool,
    cache: Option<Arc<BlockCache>>,
}

impl Table {
    /// Opens the table at `path` and loads its index and filter. Data blocks read for
    /// lookups go through `cache`.
    pub(crate) fn open(path: &Path, number: u64, cache: Option<Arc<BlockCache>>) -> Result<Self> {
        let file = fs_util::open_file(path, OpenOptions::new().read(true))?;
        let size = file.metadata()?.len();
        let corrupt = |reason| corrupt(path, reason);

        let footer_offset = size
            .checked_sub(FOOTER_LEN as u64)
            .ok_or_else(|| corrupt("file is shorter than its footer"))?;
        let mut footer = [0u8; FOOTER_LEN];
        file.read_exact_at(&mut footer, footer_offset)?;
        let footer = check_crc(&footer).ok_or_else(|| corrupt("footer checksum mismatch"))?;
        let footer = Footer::decode(footer).ok_or_else(|| corrupt("footer is truncated"))?;
        let Footer {
            filter_offset,
            filter_len,
            index_offset,
            index_len,
            magic,
        } = footer;
        if magic != MAGIC && magic != MAGIC_V1 {
            return Err(corrupt("not an SSTable (bad magic number)"));
        }
        if filter_offset.checked_add(u64::from(filter_len)) != Some(index_offset)
            || index_offset.checked_add(u64::from(index_len)) != Some(footer_offset)
        {
            return Err(corrupt("footer points outside the file"));
        }

        let filter = read_checked(&file, filter_offset, filter_len, path)?;
        let bloom = Bloom::decode(&filter).ok_or_else(|| corrupt("malformed bloom filter"))?;

        let index = read_checked(&file, index_offset, index_len, path)?;
        let (smallest, blocks) =
            decode_index(&index, filter_offset).ok_or_else(|| corrupt("malformed index block"))?;

        Ok(Table {
            number,
            path: path.to_path_buf(),
            file,
            size,
            smallest,
            blocks,
            bloom,
            tagged: magic == MAGIC,
            cache,
        })
    }

    pub(crate) fn number(&self) -> u64 {
        self.number
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Size of the file in bytes.
    pub(crate) fn size(&self) -> u64 {
        self.size
    }

    pub(crate) fn smallest(&self) -> &[u8] {
        &self.smallest
    }

    pub(crate) fn largest(&self) -> &[u8] {
        // `decode_index` rejects tables without blocks.
        &self.blocks[self.blocks.len() - 1].last_key
    }

    /// Whether `key` falls inside the table's key range.
    pub(crate) fn covers(&self, key: &[u8]) -> bool {
        self.smallest() <= key && key <= self.largest()
    }

    /// Whether the table's key range intersects `[smallest, largest]`.
    pub(crate) fn overlaps(&self, smallest: &[u8], largest: &[u8]) -> bool {
        self.smallest() <= largest && smallest <= self.largest()
    }

    /// Looks `key` up. `Ok(None)` means the table has no entry for it; `Ok(Some(None))`
    /// means it holds a tombstone.
    pub(crate) fn get(&self, key: &[u8]) -> Result<Option<Slot>> {
        if !self.covers(key) || !self.bloom.may_contain(key) {
            return Ok(None);
        }
        let index = self
            .blocks
            .partition_point(|block| block.last_key.as_slice() < key);
        if index == self.blocks.len() {
            return Ok(None);
        }
        let block = self.read_block(index, true)?;
        let mut cursor = Cursor::new(&block);
        while !cursor.is_empty() {
            let (entry_key, value) = decode_entry(&mut cursor)
                .ok_or_else(|| corrupt(&self.path, "malformed data block entry"))?;
            match entry_key.cmp(key) {
                std::cmp::Ordering::Less => {}
                std::cmp::Ordering::Equal => return Ok(Some(value.map(<[u8]>::to_vec))),
                std::cmp::Ordering::Greater => break,
            }
        }
        Ok(None)
    }

    /// Data block `index`'s entries, from the cache or from disk. A block read from disk
    /// is added to the cache only with `fill`: scans and compactions read each block
    /// once and would only push out the blocks lookups need.
    fn read_block(&self, index: usize, fill: bool) -> Result<Arc<[u8]>> {
        let key = (
            self.number,
            u32::try_from(index).expect("block count is a u32"),
        );
        if let Some(block) = self.cache.as_ref().and_then(|cache| cache.get(key)) {
            return Ok(block);
        }
        let handle = &self.blocks[index];
        let mut block = read_checked(&self.file, handle.offset, handle.len, &self.path)?;
        if self.tagged {
            block = match block.pop() {
                Some(RAW) => block,
                Some(LZ4) => decompress(&block).ok_or_else(|| {
                    corrupt(&self.path, "compressed data block does not decompress")
                })?,
                _ => return Err(corrupt(&self.path, "unknown data block compression")),
            };
        }
        let block: Arc<[u8]> = Arc::from(block);
        if fill && let Some(cache) = &self.cache {
            cache.insert(key, Arc::clone(&block));
        }
        Ok(block)
    }

    /// Copies the table's file to `dest`. Works even if the file was deleted meanwhile,
    /// since it reads from the open handle.
    pub(crate) fn copy_to(&self, dest: &mut File) -> Result<()> {
        let mut offset = 0;
        let mut buf = vec![0u8; 1024 * 1024];
        while offset < self.size {
            let len = usize::try_from((self.size - offset).min(buf.len() as u64))
                .expect("at most the buffer length");
            self.file.read_exact_at(&mut buf[..len], offset)?;
            dest.write_all(&buf[..len])?;
            offset += len as u64;
        }
        Ok(())
    }
}

/// Iterates over every entry of a table in key order, one block in memory at a time.
#[derive(Debug)]
pub(crate) struct TableIter {
    table: Arc<Table>,
    next_block: usize,
    block: Arc<[u8]>,
    pos: usize,
    last_key: Option<Vec<u8>>,
    /// Entries before this key are skipped.
    start: Option<Vec<u8>>,
    done: bool,
}

impl TableIter {
    pub(crate) fn new(table: Arc<Table>) -> Self {
        TableIter {
            table,
            next_block: 0,
            block: Arc::from(Vec::new()),
            pos: 0,
            last_key: None,
            start: None,
            done: false,
        }
    }

    /// Iterates over the entries from `start` on, beginning with the only block that
    /// can hold `start`.
    pub(crate) fn seek(table: Arc<Table>, start: &[u8]) -> Self {
        let next_block = table
            .blocks
            .partition_point(|block| block.last_key.as_slice() < start);
        TableIter {
            next_block,
            start: (!start.is_empty()).then(|| start.to_vec()),
            ..TableIter::new(table)
        }
    }

    fn advance(&mut self) -> Result<Option<(Vec<u8>, Slot)>> {
        loop {
            let Some(entry) = self.advance_one()? else {
                return Ok(None);
            };
            if self.start.as_ref().is_some_and(|start| entry.0 < *start) {
                continue;
            }
            self.start = None;
            return Ok(Some(entry));
        }
    }

    fn advance_one(&mut self) -> Result<Option<(Vec<u8>, Slot)>> {
        while self.pos == self.block.len() {
            if self.next_block == self.table.blocks.len() {
                return Ok(None);
            }
            self.block = self.table.read_block(self.next_block, false)?;
            self.next_block += 1;
            self.pos = 0;
        }
        let mut cursor = Cursor::new(&self.block[self.pos..]);
        let (key, value) = decode_entry(&mut cursor)
            .ok_or_else(|| corrupt(&self.table.path, "malformed data block entry"))?;
        if self.last_key.as_deref().is_some_and(|last| last >= key) {
            return Err(corrupt(&self.table.path, "keys are out of order"));
        }
        let entry = (key.to_vec(), value.map(<[u8]>::to_vec));
        self.pos = self.block.len() - cursor.remaining();
        self.last_key = Some(entry.0.clone());
        Ok(Some(entry))
    }
}

impl Iterator for TableIter {
    type Item = Result<(Vec<u8>, Slot)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let item = self.advance().transpose();
        if !matches!(item, Some(Ok(_))) {
            self.done = true;
        }
        item
    }
}

fn corrupt(path: &Path, reason: &'static str) -> Error {
    Error::CorruptFile {
        path: path.to_path_buf(),
        reason,
    }
}

/// Reads `len` bytes at `offset` and strips their checksum after verifying it.
fn read_checked(file: &File, offset: u64, len: u32, path: &Path) -> Result<Vec<u8>> {
    let mut buf = vec![0u8; len as usize];
    file.read_exact_at(&mut buf, offset)?;
    if check_crc(&buf).is_none() {
        return Err(corrupt(path, "block checksum mismatch"));
    }
    buf.truncate(buf.len() - CRC_LEN);
    Ok(buf)
}

fn decompress(bytes: &[u8]) -> Option<Vec<u8>> {
    let len = u32::from_le_bytes(bytes.get(..4)?.try_into().ok()?) as usize;
    if len > MAX_BLOCK_LEN {
        return None;
    }
    lz4_flex::block::decompress_size_prepended(bytes).ok()
}

fn decode_entry<'a>(cursor: &mut Cursor<'a>) -> Option<(&'a [u8], Option<&'a [u8]>)> {
    let kind = cursor.u8()?;
    let key_len = cursor.u32()? as usize;
    let value_len = cursor.u32()? as usize;
    if key_len == 0 || key_len > MAX_KEY_LEN || value_len > MAX_VALUE_LEN {
        return None;
    }
    let key = cursor.take(key_len)?;
    let value = cursor.take(value_len)?;
    match kind {
        KIND_VALUE => Some((key, Some(value))),
        KIND_TOMBSTONE if value.is_empty() => Some((key, None)),
        _ => None,
    }
}

/// Decodes the index block. Every handle must lie before `data_end`, follow the previous
/// one, and end in a strictly greater key.
fn decode_index(index: &[u8], data_end: u64) -> Option<(Vec<u8>, Vec<BlockHandle>)> {
    let mut cursor = Cursor::new(index);
    let smallest = cursor.bytes()?.to_vec();
    let count = cursor.u32()?;
    if count == 0 || smallest.is_empty() {
        return None;
    }
    let mut blocks: Vec<BlockHandle> = Vec::new();
    let mut expected_offset = 0u64;
    for _ in 0..count {
        let last_key = cursor.bytes()?.to_vec();
        let offset = cursor.u64()?;
        let len = cursor.u32()?;
        let in_order = match blocks.last() {
            Some(previous) => previous.last_key < last_key,
            None => smallest <= last_key,
        };
        if !in_order || offset != expected_offset || (len as usize) <= CRC_LEN {
            return None;
        }
        expected_offset = offset.checked_add(u64::from(len))?;
        blocks.push(BlockHandle {
            last_key,
            offset,
            len,
        });
    }
    (cursor.is_empty() && expected_offset == data_end).then_some((smallest, blocks))
}

#[cfg(test)]
mod tests {
    use std::fs;

    use tempfile::TempDir;

    use super::*;

    fn key(i: u32) -> Vec<u8> {
        format!("key-{i:08}").into_bytes()
    }

    /// Writes keys `0..count`; every third one is a tombstone.
    fn write_table(dir: &TempDir, count: u32) -> Arc<Table> {
        let path = dir.path().join("000001.sst");
        let mut builder = TableBuilder::create(&path, true).unwrap();
        for i in 0..count {
            let value = format!("value-{i}").into_bytes();
            let value = (i % 3 != 0).then_some(value.as_slice());
            builder.add(&key(i), value).unwrap();
        }
        let path = builder.finish().unwrap();
        Arc::new(Table::open(&path, 1, None).unwrap())
    }

    #[test]
    fn get_finds_values_and_tombstones() {
        let dir = TempDir::new().unwrap();
        let table = write_table(&dir, 2_000);
        assert!(table.blocks.len() > 1, "the test needs several blocks");

        for i in 0..2_000 {
            let expected = (i % 3 != 0).then(|| format!("value-{i}").into_bytes());
            assert_eq!(table.get(&key(i)).unwrap(), Some(expected), "key {i}");
        }
        assert_eq!(table.get(b"key-").unwrap(), None, "before the first key");
        assert_eq!(table.get(b"key-00000000x").unwrap(), None, "between keys");
        assert_eq!(table.get(b"zzz").unwrap(), None, "after the last key");
        assert_eq!(table.smallest(), key(0));
        assert_eq!(table.largest(), key(1_999));
    }

    #[test]
    fn iterator_yields_every_entry_in_order() {
        let dir = TempDir::new().unwrap();
        let table = write_table(&dir, 1_500);
        let entries: Vec<_> = TableIter::new(table).map(Result::unwrap).collect();
        assert_eq!(entries.len(), 1_500);
        for (i, (entry_key, value)) in (0..).zip(entries) {
            assert_eq!(entry_key, key(i));
            assert_eq!(value.is_none(), i % 3 == 0);
        }
    }

    #[test]
    fn a_value_larger_than_a_block_gets_a_block_of_its_own() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("000001.sst");
        let big = vec![7u8; 3 * BLOCK_SIZE];
        let mut builder = TableBuilder::create(&path, true).unwrap();
        builder.add(b"a", Some(b"small")).unwrap();
        builder.add(b"b", Some(&big)).unwrap();
        builder.add(b"c", None).unwrap();
        let table = Table::open(&builder.finish().unwrap(), 1, None).unwrap();

        assert_eq!(table.get(b"b").unwrap(), Some(Some(big)));
        assert_eq!(table.get(b"c").unwrap(), Some(None));
    }

    #[test]
    fn damaged_data_block_is_reported_as_corruption() {
        let dir = TempDir::new().unwrap();
        let table = write_table(&dir, 100);
        let path = table.path().to_path_buf();
        drop(table);
        let mut bytes = fs::read(&path).unwrap();
        bytes[20] ^= 0xFF;
        fs::write(&path, bytes).unwrap();

        let table = Table::open(&path, 1, None).unwrap();
        let err = table.get(&key(1)).unwrap_err();
        assert!(matches!(err, Error::CorruptFile { .. }), "got {err:?}");
        let mut iter = TableIter::new(Arc::new(table));
        assert!(matches!(iter.next(), Some(Err(Error::CorruptFile { .. }))));
        assert!(iter.next().is_none(), "the iterator stops after an error");
    }

    #[test]
    fn damaged_footer_or_index_fails_to_open() {
        let dir = TempDir::new().unwrap();
        let path = write_table(&dir, 100).path().to_path_buf();
        let original = fs::read(&path).unwrap();
        let len = original.len();

        for (what, offset) in [("footer", len - 10), ("index", len - FOOTER_LEN - 10)] {
            let mut bytes = original.clone();
            bytes[offset] ^= 0xFF;
            fs::write(&path, bytes).unwrap();
            let err = Table::open(&path, 1, None).unwrap_err();
            assert!(matches!(err, Error::CorruptFile { .. }), "{what}: {err:?}");
        }

        fs::write(&path, &original[..FOOTER_LEN - 1]).unwrap();
        assert!(matches!(
            Table::open(&path, 1, None),
            Err(Error::CorruptFile { .. })
        ));
    }
}
