//! Storage engine benchmarks: writes with and without `fdatasync`, batches, reads from
//! each layer of the tree, and full scans.
//!
//! ```text
//! cargo bench -p strata-storage                 # everything
//! cargo bench -p strata-storage -- get/         # only the reads
//! ```
//!
//! The database lives in the system's temporary directory, or in `STRATA_BENCH_DIR` if
//! set: point it at a real disk, since `/tmp` is often in memory and makes `fdatasync`
//! free.

#![allow(missing_docs)]

use std::hint::black_box;
use std::path::PathBuf;
use std::time::Duration;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use strata_storage::{BatchOp, Db, Durability, Options};
use tempfile::TempDir;

/// Keys in the tables the reads run against.
const KEYS: u64 = 200_000;
const VALUE: usize = 100;

fn temp_dir() -> TempDir {
    let mut builder = tempfile::Builder::new();
    builder.prefix("strata-bench-");
    match std::env::var_os("STRATA_BENCH_DIR") {
        Some(dir) => builder.tempdir_in(PathBuf::from(dir)),
        None => builder.tempdir(),
    }
    .expect("cannot create a temporary directory")
}

fn key(i: u64) -> [u8; 16] {
    // Spread over the key space, like hashed ids, so writes do not arrive in order.
    let mut key = [0; 16];
    key[..4].copy_from_slice(b"key:");
    let mixed = i.wrapping_mul(0x9e37_79b9_7f4a_7c15).rotate_left(17);
    key[4..12].copy_from_slice(&mixed.to_be_bytes());
    key
}

fn open(dir: &TempDir, durability: Durability) -> Db {
    Db::open(dir.path(), &Options::default().durability(durability)).expect("open")
}

fn writes(c: &mut Criterion) {
    let mut group = c.benchmark_group("put");
    for (name, durability) in [
        ("buffered", Durability::Buffered),
        ("sync", Durability::Sync),
    ] {
        for size in [VALUE, 4096] {
            let dir = temp_dir();
            let db = open(&dir, durability);
            let value = vec![0xab; size];
            let mut i = 0u64;
            group.throughput(Throughput::Bytes(size as u64));
            group.bench_function(BenchmarkId::new(name, size), |b| {
                b.iter(|| {
                    i += 1;
                    db.put(&key(i), &value).expect("put");
                });
            });
        }
    }
    group.finish();

    // One log write and one sync for the whole batch.
    let mut group = c.benchmark_group("write_batch");
    for batch in [10, 100, 1000] {
        let dir = temp_dir();
        let db = open(&dir, Durability::Sync);
        let value = vec![0xab; VALUE];
        let mut i = 0u64;
        group.throughput(Throughput::Elements(batch));
        group.bench_function(BenchmarkId::new("sync", batch), |b| {
            b.iter(|| {
                let keys: Vec<[u8; 16]> = (0..batch)
                    .map(|_| {
                        i += 1;
                        key(i)
                    })
                    .collect();
                let ops: Vec<BatchOp<'_>> = keys
                    .iter()
                    .map(|key| BatchOp::Put { key, value: &value })
                    .collect();
                db.write_batch(&ops).expect("write_batch");
            });
        });
    }
    group.finish();
}

/// A database whose keys are all in SSTables, compacted.
fn filled(keys: u64) -> (TempDir, Db) {
    let dir = temp_dir();
    let db = open(&dir, Durability::Buffered);
    let value = vec![0xab; VALUE];
    let keys: Vec<[u8; 16]> = (0..keys).map(key).collect();
    for chunk in keys.chunks(1000) {
        let ops: Vec<BatchOp<'_>> = chunk
            .iter()
            .map(|key| BatchOp::Put { key, value: &value })
            .collect();
        db.write_batch(&ops).expect("write_batch");
    }
    db.flush().expect("flush");
    db.wait_for_compactions().expect("compactions");
    (dir, db)
}

fn reads(c: &mut Criterion) {
    let mut group = c.benchmark_group("get");

    // Keys still in the memtable.
    let dir = temp_dir();
    let db = open(&dir, Durability::Buffered);
    for i in 0..10_000 {
        db.put(&key(i), &[0xab; VALUE]).expect("put");
    }
    let mut i = 0u64;
    group.bench_function("memtable", |b| {
        b.iter(|| {
            i = (i + 7919) % 10_000;
            black_box(db.get(&key(i)).expect("get")).expect("present");
        });
    });
    drop(db);

    // Keys spread over the levels; each lookup reads at most one block per table that
    // its bloom filter cannot rule out.
    let (_dir, db) = filled(KEYS);
    eprintln!(
        "tables per level: {:?}",
        db.tables_per_level().expect("levels")
    );
    group.bench_function("sstable", |b| {
        b.iter(|| {
            i = (i + 7919) % KEYS;
            black_box(db.get(&key(i)).expect("get")).expect("present");
        });
    });
    // Absent keys: the bloom filters answer most of them without reading a block.
    group.bench_function("missing", |b| {
        b.iter(|| {
            i = (i + 7919) % KEYS;
            assert!(db.get(&key(KEYS + i)).expect("get").is_none());
        });
    });
    group.finish();

    let mut group = c.benchmark_group("scan");
    group.throughput(Throughput::Elements(KEYS));
    group.sample_size(10);
    group.bench_function("snapshot", |b| {
        b.iter(|| {
            let count = db.snapshot().expect("snapshot").count();
            assert_eq!(count as u64, KEYS);
        });
    });
    group.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default().measurement_time(Duration::from_secs(5));
    targets = writes, reads
}
criterion_main!(benches);
