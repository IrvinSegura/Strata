//! A version: the set of live SSTables, arranged in levels.
//!
//! - **Level 0** holds memtable flushes. Its tables may overlap, so a lookup checks every
//!   table whose range covers the key, newest first.
//! - **Levels 1 and deeper** each form one sorted run: their tables never overlap, so a
//!   lookup checks at most one table per level.
//!
//! Newer data always sits in a shallower level, or earlier in level 0, so the first entry
//! found for a key is its latest. Versions are immutable: a flush or compaction builds a
//! new one, and readers keep using the one they started with.

use std::collections::HashSet;
use std::sync::Arc;

use crate::error::Result;
use crate::sstable::{Slot, Table};

/// Levels 0 to 6.
pub(crate) const NUM_LEVELS: usize = 7;
/// Level 0 is compacted into level 1 once it holds this many tables.
pub(crate) const L0_COMPACTION_TRIGGER: usize = 4;
/// Writes wait for compaction while level 0 holds this many tables, so lookups never have
/// to check an unbounded number of overlapping tables.
pub(crate) const L0_STOP_WRITES: usize = 12;
/// Level 1 holds up to this many tables' worth of data.
const LEVEL1_TABLES: u64 = 5;
/// Every level below 1 holds this many times more data than the one above it.
const LEVEL_MULTIPLIER: u64 = 10;

#[derive(Debug, Clone)]
pub(crate) struct Version {
    levels: Vec<Vec<Arc<Table>>>,
}

impl Default for Version {
    fn default() -> Self {
        Version {
            levels: vec![Vec::new(); NUM_LEVELS],
        }
    }
}

/// Tables removed from and added to a version by a flush or compaction.
#[derive(Debug, Default)]
pub(crate) struct Edit {
    pub(crate) removed: HashSet<u64>,
    pub(crate) added: Vec<(usize, Arc<Table>)>,
}

/// One compaction: merge `inputs` from `level` with the `overlapping` tables of the next
/// level, and write the result to the next level.
#[derive(Debug)]
pub(crate) struct Compaction {
    pub(crate) level: usize,
    pub(crate) inputs: Vec<Arc<Table>>,
    pub(crate) overlapping: Vec<Arc<Table>>,
}

impl Compaction {
    /// A single table that overlaps nothing below can move down without being rewritten.
    pub(crate) fn is_trivial_move(&self) -> bool {
        self.level > 0 && self.inputs.len() == 1 && self.overlapping.is_empty()
    }

    pub(crate) fn output_level(&self) -> usize {
        self.level + 1
    }

    pub(crate) fn all_tables(&self) -> impl Iterator<Item = &Arc<Table>> {
        self.inputs.iter().chain(&self.overlapping)
    }
}

impl Version {
    /// Builds a version from tables already arranged by level.
    pub(crate) fn from_levels(mut levels: Vec<Vec<Arc<Table>>>) -> Self {
        levels.resize(NUM_LEVELS, Vec::new());
        Version { levels }
    }

    pub(crate) fn level(&self, level: usize) -> &[Arc<Table>] {
        &self.levels[level]
    }

    /// Table numbers per level, as the manifest stores them.
    pub(crate) fn table_numbers(&self) -> Vec<Vec<u64>> {
        self.levels
            .iter()
            .map(|level| level.iter().map(|table| table.number()).collect())
            .collect()
    }

    /// Checks that every level below 0 is sorted and free of overlaps.
    pub(crate) fn levels_are_disjoint(&self) -> bool {
        self.levels[1..].iter().all(|level| {
            level
                .windows(2)
                .all(|pair| pair[0].largest() < pair[1].smallest())
        })
    }

    /// Looks `key` up level by level. `Ok(Some(None))` means the newest entry found is a
    /// tombstone.
    pub(crate) fn get(&self, key: &[u8]) -> Result<Option<Slot>> {
        for table in self.levels[0].iter().filter(|table| table.covers(key)) {
            if let Some(slot) = table.get(key)? {
                return Ok(Some(slot));
            }
        }
        for level in 1..NUM_LEVELS {
            if let Some(table) = self.table_covering(level, key)
                && let Some(slot) = table.get(key)?
            {
                return Ok(Some(slot));
            }
        }
        Ok(None)
    }

    /// The table of a sorted level whose range covers `key`, if any.
    fn table_covering(&self, level: usize, key: &[u8]) -> Option<&Arc<Table>> {
        debug_assert!(level > 0, "level 0 tables may overlap");
        let tables = &self.levels[level];
        let index = tables.partition_point(|table| table.largest() < key);
        tables.get(index).filter(|table| table.covers(key))
    }

    /// Whether no level below `level` can hold an entry for `key`. Compaction drops a
    /// tombstone only then: anywhere else it still hides an older value.
    pub(crate) fn is_bottom_for(&self, level: usize, key: &[u8]) -> bool {
        (level + 1..NUM_LEVELS).all(|deeper| self.table_covering(deeper, key).is_none())
    }

    /// Returns a new version with `edit` applied.
    pub(crate) fn apply(&self, edit: &Edit) -> Version {
        let mut levels: Vec<Vec<Arc<Table>>> = self
            .levels
            .iter()
            .map(|level| {
                level
                    .iter()
                    .filter(|table| !edit.removed.contains(&table.number()))
                    .cloned()
                    .collect()
            })
            .collect();
        for (level, table) in &edit.added {
            levels[*level].push(Arc::clone(table));
        }
        // File numbers only grow, so a higher number in level 0 is a newer flush.
        levels[0].sort_by_key(|table| std::cmp::Reverse(table.number()));
        for level in &mut levels[1..] {
            level.sort_by(|a, b| a.smallest().cmp(b.smallest()));
        }
        let version = Version { levels };
        debug_assert!(
            version.levels_are_disjoint(),
            "an edit made a level overlap"
        );
        version
    }

    /// How far each level is over its limit; a level needs compaction at 1.0 or more.
    fn scores(&self, table_size: u64) -> impl Iterator<Item = (usize, f64)> + '_ {
        // The last level has nowhere to compact to.
        (0..NUM_LEVELS - 1).map(move |level| {
            #[allow(clippy::cast_precision_loss)] // scores only need to be roughly right
            let score = if level == 0 {
                self.levels[0].len() as f64 / L0_COMPACTION_TRIGGER as f64
            } else {
                let bytes: u64 = self.levels[level].iter().map(|table| table.size()).sum();
                bytes as f64 / max_bytes(level, table_size) as f64
            };
            (level, score)
        })
    }

    pub(crate) fn needs_compaction(&self, table_size: u64) -> bool {
        self.scores(table_size).any(|(_, score)| score >= 1.0)
    }

    /// Picks the compaction for the level furthest over its limit, if any is over.
    ///
    /// `pointers[level]` is the largest key compacted out of that level last time; the
    /// next table after it is picked, so compaction cycles through the key space.
    pub(crate) fn pick_compaction(
        &self,
        table_size: u64,
        pointers: &[Vec<u8>],
    ) -> Option<Compaction> {
        let (level, _) = self
            .scores(table_size)
            .filter(|&(_, score)| score >= 1.0)
            .max_by(|a, b| a.1.total_cmp(&b.1))?;

        let inputs = if level == 0 {
            self.levels[0].clone()
        } else {
            let tables = &self.levels[level];
            let pointer = pointers[level].as_slice();
            let next = tables
                .iter()
                .find(|table| pointer.is_empty() || table.largest() > pointer)
                .unwrap_or(&tables[0]);
            vec![Arc::clone(next)]
        };

        let smallest = inputs.iter().map(|table| table.smallest()).min()?;
        let largest = inputs.iter().map(|table| table.largest()).max()?;
        let overlapping = self.levels[level + 1]
            .iter()
            .filter(|table| table.overlaps(smallest, largest))
            .cloned()
            .collect();
        Some(Compaction {
            level,
            inputs,
            overlapping,
        })
    }
}

/// The size limit of a level below 0.
fn max_bytes(level: usize, table_size: u64) -> u64 {
    debug_assert!(level > 0);
    let multiplier = (1..level).fold(1u64, |acc, _| acc.saturating_mul(LEVEL_MULTIPLIER));
    table_size
        .max(1)
        .saturating_mul(LEVEL1_TABLES)
        .saturating_mul(multiplier)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use tempfile::TempDir;

    use super::*;
    use crate::layout::table_path;
    use crate::sstable::TableBuilder;

    /// Writes a table holding `entries` (a `None` value is a tombstone).
    fn table(dir: &Path, number: u64, entries: &[(&str, Option<&str>)]) -> Arc<Table> {
        let mut builder = TableBuilder::create(&table_path(dir, number), true).unwrap();
        for (key, value) in entries {
            builder
                .add(key.as_bytes(), value.map(str::as_bytes))
                .unwrap();
        }
        Arc::new(Table::open(&builder.finish().unwrap(), number, None).unwrap())
    }

    fn add(version: &Version, level: usize, table: Arc<Table>) -> Version {
        version.apply(&Edit {
            removed: HashSet::new(),
            added: vec![(level, table)],
        })
    }

    fn value(version: &Version, key: &str) -> Option<Slot> {
        version.get(key.as_bytes()).unwrap()
    }

    #[test]
    fn newer_tables_shadow_older_ones() {
        let dir = TempDir::new().unwrap();
        let dir = dir.path();
        let mut version = Version::default();
        version = add(
            &version,
            2,
            table(dir, 1, &[("a", Some("old")), ("b", Some("old"))]),
        );
        version = add(
            &version,
            1,
            table(dir, 2, &[("a", Some("mid")), ("c", Some("mid"))]),
        );
        version = add(
            &version,
            0,
            table(dir, 3, &[("a", Some("l0-old")), ("b", None)]),
        );
        version = add(&version, 0, table(dir, 4, &[("a", Some("new"))]));

        assert_eq!(value(&version, "a"), Some(Some(b"new".to_vec())));
        assert_eq!(value(&version, "b"), Some(None), "the tombstone wins");
        assert_eq!(value(&version, "c"), Some(Some(b"mid".to_vec())));
        assert_eq!(value(&version, "d"), None);
        let level0: Vec<_> = version.level(0).iter().map(|t| t.number()).collect();
        assert_eq!(level0, vec![4, 3], "level 0 is newest first");
    }

    #[test]
    fn bottom_check_looks_only_below_the_level() {
        let dir = TempDir::new().unwrap();
        let dir = dir.path();
        let mut version = Version::default();
        version = add(
            &version,
            1,
            table(dir, 1, &[("a", Some("1")), ("m", Some("1"))]),
        );
        version = add(
            &version,
            3,
            table(dir, 2, &[("p", Some("1")), ("z", Some("1"))]),
        );

        assert!(version.is_bottom_for(1, b"c"));
        assert!(!version.is_bottom_for(1, b"q"), "level 3 covers q");
        assert!(version.is_bottom_for(3, b"q"));
    }

    #[test]
    fn level0_compaction_takes_every_level0_table_and_the_overlaps_below() {
        let dir = TempDir::new().unwrap();
        let dir = dir.path();
        let mut version = Version::default();
        version = add(
            &version,
            1,
            table(dir, 1, &[("a", Some("1")), ("b", Some("1"))]),
        );
        version = add(
            &version,
            1,
            table(dir, 2, &[("x", Some("1")), ("y", Some("1"))]),
        );
        for number in 3..3 + L0_COMPACTION_TRIGGER as u64 {
            version = add(
                &version,
                0,
                table(dir, number, &[("c", Some("1")), ("d", Some("1"))]),
            );
        }

        let compaction = version.pick_compaction(1 << 20, &[]).unwrap();
        assert_eq!(compaction.level, 0);
        assert_eq!(compaction.inputs.len(), L0_COMPACTION_TRIGGER);
        assert!(compaction.overlapping.is_empty(), "a..b and x..y miss c..d");
    }

    #[test]
    fn sorted_levels_compact_round_robin() {
        let dir = TempDir::new().unwrap();
        let dir = dir.path();
        let mut version = Version::default();
        version = add(&version, 1, table(dir, 1, &[("a", Some("1"))]));
        version = add(&version, 1, table(dir, 2, &[("m", Some("1"))]));
        version = add(
            &version,
            2,
            table(dir, 3, &[("l", Some("1")), ("n", Some("1"))]),
        );
        // A tiny table size puts level 1 far over its limit.
        let mut pointers = vec![Vec::new(); NUM_LEVELS];

        let first = version.pick_compaction(1, &pointers).unwrap();
        assert_eq!((first.level, first.inputs[0].number()), (1, 1));
        assert!(first.is_trivial_move());

        pointers[1] = b"a".to_vec();
        let second = version.pick_compaction(1, &pointers).unwrap();
        assert_eq!(second.inputs[0].number(), 2);
        let overlapping: Vec<_> = second.overlapping.iter().map(|t| t.number()).collect();
        assert_eq!(overlapping, vec![3]);
        assert!(!second.is_trivial_move());
    }

    #[test]
    fn level_limits_grow_tenfold() {
        assert_eq!(max_bytes(1, 100), 500);
        assert_eq!(max_bytes(2, 100), 5_000);
        assert_eq!(max_bytes(3, 100), 50_000);
    }
}
