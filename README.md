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
- Every WAL record carries a CRC32 over its length and payload.
- On open, a torn final record is cut off; damage anywhere else is reported as corruption.
- After a failed write or fsync the log refuses further writes until it is reopened, because
  Linux may already have dropped the dirty pages.
- An OS file lock stops two handles from writing the same database.

## Development

Strata targets Linux (on Windows, use WSL2 and keep the repository inside the WSL file system).

```bash
cargo build
cargo nextest run        # or: cargo test
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```
# Strata
# Strata
# Strata
# Strata
# Strata
# Strata
# Strata
