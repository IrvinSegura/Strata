//! The consensus protocol alone: a three-node cluster in memory, with messages handed
//! from node to node directly. It measures what Raft itself costs per committed entry,
//! apart from the disk and the network.
//!
//! ```text
//! cargo bench -p strata-raft
//! ```

#![allow(missing_docs)]

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use strata_raft::{Config, MemStorage, Message, Raft, Role};

struct Cluster {
    nodes: Vec<Raft<MemStorage>>,
    queue: VecDeque<Message>,
    leader: usize,
    /// Entries applied by the slowest follower, to keep the leader from racing ahead.
    applied: Vec<u64>,
}

impl Cluster {
    fn new(size: u64) -> Cluster {
        let ids: Vec<u64> = (1..=size).collect();
        let nodes = ids
            .iter()
            .map(|&id| Raft::new(&Config::new(id, ids.clone()), MemStorage::new()).expect("new"))
            .collect();
        let mut cluster = Cluster {
            nodes,
            queue: VecDeque::new(),
            leader: 0,
            applied: vec![0; usize::try_from(size).expect("small")],
        };
        // Tick node 1 alone until it campaigns, then let the election finish.
        while cluster.nodes[0].role() != Role::Leader {
            cluster.nodes[0].tick().expect("tick");
            cluster.deliver();
        }
        cluster
    }

    fn collect(&mut self) {
        for node in &mut self.nodes {
            self.queue.extend(node.take_messages());
        }
    }

    /// Delivers messages until none is left, applying what each node commits.
    fn deliver(&mut self) {
        self.collect();
        while let Some(message) = self.queue.pop_front() {
            let to = usize::try_from(message.to - 1).expect("small");
            self.nodes[to].step(message).expect("step");
            self.queue.extend(self.nodes[to].take_messages());
            loop {
                let entries = self.nodes[to]
                    .take_committed(usize::MAX)
                    .expect("committed");
                let Some(last) = entries.last() else { break };
                self.applied[to] = last.index;
            }
        }
    }

    /// Proposes `batch` commands in one call and runs the cluster until every node has
    /// applied them.
    fn commit(&mut self, commands: Vec<Vec<u8>>) {
        let index = self.nodes[self.leader].propose(commands).expect("propose");
        self.deliver();
        // Followers learn the new commit index with the next append or heartbeat.
        while self.applied.iter().any(|&applied| applied < index) {
            self.nodes[self.leader].tick().expect("tick");
            self.deliver();
        }
    }
}

/// Entries a cluster commits before it is replaced by a fresh one. The in-memory log is
/// never compacted, so this keeps every measurement on a log of similar size.
const ENTRIES_PER_CLUSTER: u64 = 50_000;

fn replication(c: &mut Criterion) {
    let mut group = c.benchmark_group("commit");
    for size in [3, 5] {
        for batch in [1usize, 64] {
            group.throughput(Throughput::Elements(batch as u64));
            group.bench_function(BenchmarkId::new(format!("{size}-nodes"), batch), |b| {
                b.iter_custom(|iters| {
                    let mut total = Duration::ZERO;
                    let mut left = iters;
                    while left > 0 {
                        let mut cluster = Cluster::new(size);
                        let rounds = left.min(ENTRIES_PER_CLUSTER / batch as u64);
                        let start = Instant::now();
                        for _ in 0..rounds {
                            cluster.commit(vec![vec![0xab; 100]; batch]);
                        }
                        total += start.elapsed();
                        left -= rounds;
                    }
                    total
                });
            });
        }
    }
    group.finish();
}

criterion_group!(benches, replication);
criterion_main!(benches);
