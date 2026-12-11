//! In-memory table holding the writes that are not yet in an SSTable.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;

use crate::wal::Record;

/// The latest state of one key in the memtable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Entry {
    /// Shared so readers can take the value under the lock without copying it.
    Value(Arc<[u8]>),
    /// The key was deleted. Kept rather than removed so that, once SSTables exist,
    /// the delete hides older values of the key stored on disk.
    Tombstone,
}

/// Copies a record into the owned key and entry the memtable stores.
pub(crate) fn owned_entry(record: Record<'_>) -> (Vec<u8>, Entry) {
    match record {
        Record::Put { key, value } => (key.to_vec(), Entry::Value(Arc::from(value))),
        Record::Delete { key } => (key.to_vec(), Entry::Tombstone),
    }
}

/// Bytes of bookkeeping counted per entry on top of its key and value, so a memtable of
/// many tiny entries still fills up.
const ENTRY_OVERHEAD: usize = 32;

/// Sorted map from key to its latest entry. Sorted so it can be flushed as an SSTable.
#[derive(Debug, Default)]
pub(crate) struct MemTable {
    entries: BTreeMap<Vec<u8>, Entry>,
    /// Approximate memory held by the entries.
    size: usize,
}

impl Entry {
    /// The log record that writes this entry under `key`.
    pub(crate) fn record<'a>(&'a self, key: &'a [u8]) -> Record<'a> {
        match self {
            Entry::Value(value) => Record::Put { key, value },
            Entry::Tombstone => Record::Delete { key },
        }
    }

    /// Bytes of the value, or 0 for a tombstone.
    pub(crate) fn len(&self) -> usize {
        match self {
            Entry::Value(value) => value.len(),
            Entry::Tombstone => 0,
        }
    }

    /// The entry as an SSTable slot: `None` for a tombstone.
    pub(crate) fn to_slot(&self) -> Option<Vec<u8>> {
        match self {
            Entry::Value(value) => Some(value.to_vec()),
            Entry::Tombstone => None,
        }
    }
}

impl MemTable {
    /// Stores `entry` under `key` and returns the entry it replaced.
    pub(crate) fn insert(&mut self, key: Vec<u8>, entry: Entry) -> Option<Entry> {
        let key_len = key.len();
        self.size += entry_size(key_len, &entry);
        let replaced = self.entries.insert(key, entry);
        if let Some(old) = &replaced {
            self.size -= entry_size(key_len, old);
        }
        replaced
    }

    pub(crate) fn get(&self, key: &[u8]) -> Option<&Entry> {
        self.entries.get(key)
    }

    /// Approximate memory held by the entries, in bytes.
    pub(crate) fn size(&self) -> usize {
        self.size
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The first entry within `lower`, which bounds keys from below.
    pub(crate) fn next_after(&self, lower: Bound<&[u8]>) -> Option<(&[u8], &Entry)> {
        self.entries
            .range::<[u8], _>((lower, Bound::Unbounded))
            .next()
            .map(|(key, entry)| (key.as_slice(), entry))
    }

    /// Entries in key order.
    /// Entries from `start` on, in key order.
    pub(crate) fn range_from<'a>(
        &'a self,
        start: &'a [u8],
    ) -> impl Iterator<Item = (&'a [u8], &'a Entry)> + 'a {
        self.entries
            .range::<[u8], _>((Bound::Included(start), Bound::Unbounded))
            .map(|(key, entry)| (key.as_slice(), entry))
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&[u8], &Entry)> {
        self.entries
            .iter()
            .map(|(key, entry)| (key.as_slice(), entry))
    }
}

fn entry_size(key_len: usize, entry: &Entry) -> usize {
    let value_len = match entry {
        Entry::Value(value) => value.len(),
        Entry::Tombstone => 0,
    };
    key_len + value_len + ENTRY_OVERHEAD
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn size_tracks_inserts_and_overwrites() {
        let mut memtable = MemTable::default();
        assert!(memtable.is_empty());
        memtable.insert(b"key".to_vec(), Entry::Value(Arc::from(&b"value"[..])));
        assert_eq!(memtable.size(), 3 + 5 + ENTRY_OVERHEAD);
        memtable.insert(b"key".to_vec(), Entry::Tombstone);
        assert_eq!(memtable.size(), 3 + ENTRY_OVERHEAD);
        memtable.insert(b"a".to_vec(), Entry::Tombstone);
        let keys: Vec<_> = memtable.iter().map(|(key, _)| key.to_vec()).collect();
        assert_eq!(keys, vec![b"a".to_vec(), b"key".to_vec()]);
    }
}
