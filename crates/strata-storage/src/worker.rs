//! The background worker: flushes immutable memtables and compacts SSTables.
//!
//! One thread does all of it, so versions and the manifest change in one place only. A
//! flush always goes before a compaction, and a long compaction stops between output
//! tables to flush a memtable that filled up meanwhile, so writers are not kept waiting.
//!
//! Every change follows the same steps: write and sync the new SSTables, sync the
//! directory, store the new manifest, publish the new version to readers, and only then
//! delete files the new version no longer needs. A crash at any step leaves a manifest
//! that names only complete files.

use std::fs;
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};

use crate::db::{Immutable, Inner, State};
use crate::error::{Error, Result};
use crate::fs_util;
use crate::layout::{self, FileKind};
use crate::manifest::Manifest;
use crate::memtable::Entry;
use crate::merge::{Merge, Source};
use crate::sstable::{Table, TableBuilder, TableIter};
use crate::version::{Compaction, Edit, NUM_LEVELS, Version};

pub(crate) struct Worker {
    inner: Arc<Inner>,
    /// The oldest log not yet in an SSTable, as the manifest records it.
    log_number: u64,
    /// Per level, the largest key of the last table compacted out of it.
    pointers: Vec<Vec<u8>>,
}

/// Whether a job ran to completion or stopped because the database is closing.
enum Outcome {
    Done,
    Aborted,
}

impl Worker {
    pub(crate) fn new(inner: Arc<Inner>, log_number: u64) -> Self {
        Worker {
            inner,
            log_number,
            pointers: vec![Vec::new(); NUM_LEVELS],
        }
    }

    pub(crate) fn run(mut self) {
        let _guard = PanicGuard(Arc::clone(&self.inner));
        loop {
            {
                let Ok(mut bg) = self.inner.bg.lock() else {
                    return;
                };
                while !(bg.shutdown || bg.pending && bg.error.is_none()) {
                    bg = match self.inner.bg_work.wait(bg) {
                        Ok(bg) => bg,
                        Err(_) => return,
                    };
                }
                if bg.shutdown {
                    return;
                }
                bg.pending = false;
            }

            loop {
                let result = self.step();
                let Ok(mut bg) = self.inner.bg.lock() else {
                    return;
                };
                let more = match result {
                    Ok(Some(Outcome::Done)) => true,
                    Ok(Some(Outcome::Aborted)) => return,
                    Ok(None) => false,
                    Err(err) => {
                        bg.error.get_or_insert(Arc::new(err));
                        false
                    }
                };
                drop(bg);
                self.inner.bg_done.notify_all();
                if !more || self.inner.shutting_down.load(Ordering::Acquire) {
                    break;
                }
            }
        }
    }

    /// Runs the most urgent job, or returns `None` if there is nothing to do.
    fn step(&mut self) -> Result<Option<Outcome>> {
        let (imm, version) = {
            let state = self.inner.read_state()?;
            (state.imm.clone(), Arc::clone(&state.version))
        };
        if let Some(imm) = imm {
            self.flush(&imm)?;
            return Ok(Some(Outcome::Done));
        }
        let table_size = self.inner.options.table_size as u64;
        match version.pick_compaction(table_size, &self.pointers) {
            Some(compaction) => self.compact(&version, &compaction).map(Some),
            None => Ok(None),
        }
    }

    /// Writes an immutable memtable to a level-0 table and drops the logs it came from.
    fn flush(&mut self, imm: &Immutable) -> Result<()> {
        let mut edit = Edit::default();
        if !imm.mem.is_empty() {
            let number = self.inner.new_file_number();
            let mut builder = TableBuilder::create(
                &layout::table_path(&self.inner.dir, number),
                self.inner.options.compression,
            )?;
            for (key, entry) in imm.mem.iter() {
                let value = match entry {
                    Entry::Value(value) => Some(&value[..]),
                    Entry::Tombstone => None,
                };
                builder.add(key, value)?;
            }
            let path = builder.finish()?;
            fs_util::sync_dir(&self.inner.dir)?;
            edit.added.push((
                0,
                Arc::new(Table::open(&path, number, self.inner.cache.clone())?),
            ));
        }

        self.install(&edit, imm.next_log, |state| state.imm = None)?;
        self.delete_logs_before(imm.next_log);
        Ok(())
    }

    /// Flushes the immutable memtable if there is one. Called between the output tables
    /// of a compaction.
    fn flush_pending(&mut self) -> Result<()> {
        let imm = self.inner.read_state()?.imm.clone();
        if let Some(imm) = imm {
            self.flush(&imm)?;
            self.inner.bg_done.notify_all();
        }
        Ok(())
    }

    fn compact(&mut self, version: &Version, compaction: &Compaction) -> Result<Outcome> {
        let output_level = compaction.output_level();
        let mut edit = Edit {
            removed: compaction
                .all_tables()
                .map(|table| table.number())
                .collect(),
            added: Vec::new(),
        };

        if compaction.is_trivial_move() {
            edit.added
                .push((output_level, Arc::clone(&compaction.inputs[0])));
        } else {
            match self.merge(version, compaction)? {
                Some(outputs) => edit
                    .added
                    .extend(outputs.into_iter().map(|table| (output_level, table))),
                None => return Ok(Outcome::Aborted),
            }
        }

        let largest = compaction
            .inputs
            .iter()
            .map(|table| table.largest())
            .max()
            .unwrap_or_default();
        self.pointers[compaction.level] = largest.to_vec();
        self.install(&edit, self.log_number, |_| {})?;

        if !compaction.is_trivial_move() {
            for table in compaction.all_tables() {
                // Best effort: readers that still hold the table keep their open file.
                let _ = fs::remove_file(table.path());
            }
        }
        Ok(Outcome::Done)
    }

    /// Merges the compaction's tables into new tables for the output level. Returns
    /// `None` if the database started closing; the partial output is then deleted.
    fn merge(
        &mut self,
        version: &Version,
        compaction: &Compaction,
    ) -> Result<Option<Vec<Arc<Table>>>> {
        let output_level = compaction.output_level();
        let table_size = self.inner.options.table_size as u64;

        // Newest first: level 0 tables are already newest first, and each one may overlap
        // the others, so each is its own source. A sorted level is one run.
        let mut sources: Vec<Source> = Vec::new();
        if compaction.level == 0 {
            for table in &compaction.inputs {
                sources.push(Box::new(TableIter::new(Arc::clone(table))));
            }
        } else {
            sources.push(run(&compaction.inputs));
        }
        sources.push(run(&compaction.overlapping));

        let mut outputs = Vec::new();
        let mut builder: Option<(u64, TableBuilder)> = None;
        let result = (|| {
            for item in Merge::new(sources)? {
                let (key, slot) = item?;
                if slot.is_none() && version.is_bottom_for(output_level, &key) {
                    // Nothing older remains below for this tombstone to hide.
                    continue;
                }
                if builder.is_none() {
                    let number = self.inner.new_file_number();
                    let path = layout::table_path(&self.inner.dir, number);
                    builder = Some((
                        number,
                        TableBuilder::create(&path, self.inner.options.compression)?,
                    ));
                }
                let (_, table) = builder.as_mut().expect("created above");
                table.add(&key, slot.as_deref())?;

                if table.estimated_size() >= table_size {
                    let (number, table) = builder.take().expect("just used");
                    outputs.push(Arc::new(Table::open(
                        &table.finish()?,
                        number,
                        self.inner.cache.clone(),
                    )?));
                    if self.inner.shutting_down.load(Ordering::Acquire) {
                        return Ok(false);
                    }
                    self.flush_pending()?;
                }
            }
            if let Some((number, table)) = builder.take() {
                outputs.push(Arc::new(Table::open(
                    &table.finish()?,
                    number,
                    self.inner.cache.clone(),
                )?));
            }
            fs_util::sync_dir(&self.inner.dir)?;
            Ok(true)
        })();

        if let Ok(true) = result {
            return Ok(Some(outputs));
        }
        // Named by no manifest; the next open would delete them too.
        for table in &outputs {
            let _ = fs::remove_file(table.path());
        }
        if let Some((number, _)) = builder {
            let _ = fs::remove_file(layout::table_path(&self.inner.dir, number));
        }
        result.map(|_| None)
    }

    /// Stores a manifest with `edit` applied, then publishes the new version to readers.
    fn install(
        &mut self,
        edit: &Edit,
        log_number: u64,
        update: impl FnOnce(&mut State),
    ) -> Result<()> {
        let current = Arc::clone(&self.inner.read_state()?.version);
        let next = current.apply(edit);
        Manifest {
            next_file: self.inner.next_file_number(),
            log_number,
            levels: next.table_numbers(),
        }
        .store(&self.inner.dir)?;
        self.log_number = log_number;

        let mut state = self.inner.state.write().map_err(|_| Error::Poisoned)?;
        state.version = Arc::new(next);
        update(&mut state);
        Ok(())
    }

    /// Deletes logs whose writes are all in SSTables. Best effort, like other deletes.
    fn delete_logs_before(&self, log_number: u64) {
        let Ok(entries) = fs::read_dir(&self.inner.dir) else {
            return;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            if let Some(FileKind::Log(number)) = name.to_str().and_then(layout::parse)
                && number < log_number
            {
                let _ = fs::remove_file(entry.path());
            }
        }
    }
}

/// The entries of non-overlapping tables sorted by key, as one stream.
fn run(tables: &[Arc<Table>]) -> Source {
    let tables = tables.to_vec();
    Box::new(tables.into_iter().flat_map(TableIter::new))
}

/// Records a panic in the worker as a background error, so waiting writers wake up and
/// fail instead of waiting forever.
struct PanicGuard(Arc<Inner>);

impl Drop for PanicGuard {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let mut bg = self.0.bg.lock().unwrap_or_else(PoisonError::into_inner);
            bg.error.get_or_insert_with(|| Arc::new(Error::Poisoned));
            drop(bg);
            self.0.bg_done.notify_all();
        }
    }
}
