//! A cache of SSTable data blocks, shared by every table of a database.
//!
//! Blocks are kept decompressed and checked, keyed by table number and block index;
//! numbers are never reused, so a deleted table's blocks are simply never asked for
//! again and age out. Eviction is least-recently-used, by bytes.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

/// Identifies a block: its table's number and its position in the table.
pub(crate) type BlockKey = (u64, u32);

/// Hits and misses of the block cache since the database was opened.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct CacheStats {
    /// Lookups served from the cache.
    pub hits: u64,
    /// Lookups that read the block from disk.
    pub misses: u64,
    /// Bytes of blocks held now.
    pub bytes: u64,
    /// The cache's capacity in bytes.
    pub capacity: u64,
}

#[derive(Debug)]
pub(crate) struct BlockCache {
    capacity: usize,
    inner: Mutex<Lru>,
    hits: AtomicU64,
    misses: AtomicU64,
}

#[derive(Debug, Default)]
struct Lru {
    blocks: HashMap<BlockKey, (Arc<[u8]>, u64)>,
    /// Blocks by the tick of their last use, oldest first.
    order: BTreeMap<u64, BlockKey>,
    tick: u64,
    bytes: usize,
}

impl BlockCache {
    pub(crate) fn new(capacity: usize) -> Self {
        BlockCache {
            capacity,
            inner: Mutex::new(Lru::default()),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    pub(crate) fn get(&self, key: BlockKey) -> Option<Arc<[u8]>> {
        let mut lru = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        lru.tick += 1;
        let tick = lru.tick;
        let Some((block, used)) = lru.blocks.get_mut(&key) else {
            drop(lru);
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        };
        let old = std::mem::replace(used, tick);
        let block = Arc::clone(block);
        lru.order.remove(&old);
        lru.order.insert(tick, key);
        drop(lru);
        self.hits.fetch_add(1, Ordering::Relaxed);
        Some(block)
    }

    /// Adds a block, evicting the least recently used ones to make room. A block larger
    /// than an eighth of the cache is not kept, so one huge value cannot empty it.
    pub(crate) fn insert(&self, key: BlockKey, block: Arc<[u8]>) {
        if block.len() > self.capacity / 8 {
            return;
        }
        let mut lru = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        lru.tick += 1;
        let tick = lru.tick;
        let len = block.len();
        if let Some((old, used)) = lru.blocks.insert(key, (block, tick)) {
            lru.bytes -= old.len();
            lru.order.remove(&used);
        }
        lru.order.insert(tick, key);
        lru.bytes += len;
        while lru.bytes > self.capacity {
            let Some((_, oldest)) = lru.order.pop_first() else {
                break;
            };
            if let Some((evicted, _)) = lru.blocks.remove(&oldest) {
                lru.bytes -= evicted.len();
            }
        }
    }

    pub(crate) fn stats(&self) -> CacheStats {
        let bytes = self
            .inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .bytes;
        CacheStats {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            bytes: bytes as u64,
            capacity: self.capacity as u64,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block(len: usize) -> Arc<[u8]> {
        Arc::from(vec![0u8; len])
    }

    #[test]
    fn evicts_the_least_recently_used_blocks() {
        let cache = BlockCache::new(800);
        cache.insert((1, 0), block(100));
        cache.insert((1, 1), block(100));
        cache.insert((1, 2), block(100));
        assert!(cache.get((1, 0)).is_some(), "touch block 0");
        for i in 3..9 {
            cache.insert((1, i), block(100));
        }
        // 900 bytes were inserted into 800: block 1 was the least recently used.
        assert!(cache.get((1, 1)).is_none());
        assert!(cache.get((1, 0)).is_some());
        assert!(cache.get((1, 2)).is_some());
        let stats = cache.stats();
        assert_eq!(stats.bytes, 800);
        assert_eq!((stats.hits, stats.misses), (3, 1));
    }

    #[test]
    fn large_blocks_are_not_kept() {
        let cache = BlockCache::new(800);
        cache.insert((1, 0), block(101));
        assert!(cache.get((1, 0)).is_none());
        cache.insert((1, 0), block(100));
        cache.insert((1, 0), block(50));
        assert_eq!(
            cache.stats().bytes,
            50,
            "replacing a block frees the old one"
        );
    }
}
