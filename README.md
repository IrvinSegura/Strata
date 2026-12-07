# Strata

A distributed key-value store with an LSM-tree storage engine and Raft consensus, written in Rust.
Everything that matters is built from scratch: the write-ahead log, the LSM-tree, the consensus
protocol and the network protocol.

## Workspace

| Crate | What it holds |
|---|---|
| [`strata-storage`](crates/strata-storage) | Write-ahead log, memtable and (phase 2) SSTables and compaction |
| [`strata-raft`](crates/strata-raft) | Leader election, log replication, snapshots |
| [`strata-server`](crates/strata-server) | The `strata` node binary and its network protocol |
| [`strata-cli`](crates/strata-cli) | Command-line client |

## Roadmap

1. **Single-node KV with a write-ahead log**: crash recovery, torn-write handling *(in progress)*
2. **LSM-tree**: SSTables, bloom filters, background compaction
3. **Network server**: `tokio`, a binary protocol and a CLI client
4. **Raft**: leader election and log replication across 3–5 nodes
5. **Snapshots**: log compaction and `InstallSnapshot`
6. **Deterministic simulation**: simulated network and clock, fault injection
7. **Benchmarks**: `criterion`, flamegraphs, p99 latency

## Durability guarantees (phase 1)

- With `Durability::Sync` (the default), `put` and `delete` return only after `fdatasync`.
  `Durability::Buffered` skips it: faster, but recent writes can be lost on a power loss.
- Every WAL record carries a CRC32 over its length and payload.
- On open, a torn final record or a zero-filled tail is cut off, and a copy of any non-zero
  bytes cut is saved as `wal.log.discarded-<offset>`. Damage that a crash cannot explain
  (valid records after it) is reported as corruption and the log is left untouched.
- A failed write or fsync is rolled back by truncating the log to its last acknowledged
  record, because Linux may already have dropped the dirty pages. If the rollback fails too,
  the log refuses further writes until it is reopened.
- The directory and its files are created readable by their owner only, and symlinked
  database files are refused.
- An OS file lock stops two handles from writing the same database.

## Development

Strata targets Linux. On Windows, use WSL2 and keep the repository inside the WSL file system.

```bash
cargo build --workspace
cargo test --workspace                       # or: cargo nextest run --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
```
