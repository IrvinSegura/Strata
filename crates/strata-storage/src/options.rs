//! Settings for opening a database.

/// When a write counts as durable.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Durability {
    /// Each write calls `fdatasync` before it returns, so it survives a power loss.
    #[default]
    Sync,
    /// Each write reaches the OS page cache only. It survives a process crash but can be
    /// lost on a power loss or kernel panic. Much faster; useful for tests and benchmarks.
    Buffered,
}

/// Settings for [`Db::open`](crate::Db::open).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Options {
    /// When a write counts as durable. Defaults to [`Durability::Sync`].
    pub durability: Durability,
    /// Approximate memory the memtable may hold before it is flushed to an SSTable.
    /// Larger memtables mean fewer, larger level-0 tables. Defaults to 4 MiB.
    pub memtable_size: usize,
    /// Size at which compaction starts a new output SSTable. Level 1 holds up to five
    /// tables of this size, and every deeper level ten times more than the one above it.
    /// Defaults to 2 MiB.
    pub table_size: usize,
    /// Memory for recently read SSTable blocks, shared by every table; 0 turns the cache
    /// off. Defaults to 8 MiB.
    pub block_cache_size: usize,
    /// Whether new SSTables compress their data blocks with LZ4. Defaults to true.
    pub compression: bool,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            durability: Durability::default(),
            memtable_size: 4 * 1024 * 1024,
            table_size: 2 * 1024 * 1024,
            block_cache_size: 8 * 1024 * 1024,
            compression: true,
        }
    }
}

impl Options {
    /// Sets [`Options::memtable_size`].
    #[must_use]
    pub fn memtable_size(mut self, bytes: usize) -> Self {
        self.memtable_size = bytes;
        self
    }

    /// Sets [`Options::table_size`].
    #[must_use]
    pub fn table_size(mut self, bytes: usize) -> Self {
        self.table_size = bytes;
        self
    }

    /// Sets [`Options::block_cache_size`].
    #[must_use]
    pub fn block_cache_size(mut self, bytes: usize) -> Self {
        self.block_cache_size = bytes;
        self
    }

    /// Sets [`Options::compression`].
    #[must_use]
    pub fn compression(mut self, compress: bool) -> Self {
        self.compression = compress;
        self
    }

    /// Sets [`Options::durability`].
    #[must_use]
    pub fn durability(mut self, durability: Durability) -> Self {
        self.durability = durability;
        self
    }
}
