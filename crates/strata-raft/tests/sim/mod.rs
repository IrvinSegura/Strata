//! A small simulated cluster: in-memory storage, a message queue that can drop and
//! reorder, partitions and crashes. Checks Raft's safety properties as it runs.

#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use strata_raft::{
    Config, Entry, MemStorage, Membership, MembershipChange, Message, NodeId, Payload, Raft,
    ReadState, Role, Storage, Term,
};

pub struct Sim {
    pub nodes: BTreeMap<NodeId, Option<Raft<MemStorage>>>,
    /// Storage of crashed nodes, kept for their restart.
    crashed: BTreeMap<NodeId, MemStorage>,
    queue: VecDeque<Message>,
    /// Nodes that can only reach nodes in the same group. Empty: everyone reaches everyone.
    groups: BTreeMap<NodeId, u32>,
    /// What each node applied since it last started.
    pub applied: BTreeMap<NodeId, Vec<Entry>>,
    pub reads: BTreeMap<NodeId, Vec<ReadState>>,
    /// Every committed entry any node ever applied, by index: they must agree.
    committed: BTreeMap<u64, Entry>,
    leaders: BTreeMap<Term, NodeId>,
    pub drop_percent: u64,
    pub reorder: bool,
    rng: u64,
    seed: u64,
    election_ticks: u32,
    /// Take a snapshot every this many applied entries, and compact the log up to
    /// `snapshot_margin` entries before it.
    pub snapshot_every: Option<u64>,
    pub snapshot_margin: u64,
    /// Bytes per append message and snapshot chunk.
    pub chunk_bytes: usize,
    /// Snapshots installed from a leader, over the whole run.
    pub snapshots_installed: usize,
    /// The members the cluster started with; nodes added later start with none.
    initial: Vec<NodeId>,
}

pub fn config(id: NodeId, voters: &[NodeId], seed: u64, election_ticks: u32) -> Config {
    Config::new(id, voters.iter().copied())
        .seed(seed.wrapping_add(id))
        .ticks(election_ticks, 1)
}

/// The simulated state machine's snapshot: every applied entry.
fn encode_snapshot(entries: &[Entry]) -> Vec<u8> {
    let mut buf = Vec::new();
    for entry in entries {
        buf.extend_from_slice(&entry.term.to_le_bytes());
        buf.extend_from_slice(&entry.index.to_le_bytes());
        match &entry.payload {
            Payload::Noop => buf.push(0),
            Payload::Command(data) => {
                buf.push(1);
                buf.extend_from_slice(&u32::try_from(data.len()).unwrap().to_le_bytes());
                buf.extend_from_slice(data);
            }
            Payload::Config(members) => {
                buf.push(2);
                buf.extend_from_slice(&u32::try_from(members.len()).unwrap().to_le_bytes());
                for (id, label) in members {
                    buf.extend_from_slice(&id.to_le_bytes());
                    buf.extend_from_slice(&u32::try_from(label.len()).unwrap().to_le_bytes());
                    buf.extend_from_slice(label.as_bytes());
                }
            }
        }
    }
    buf
}

fn decode_snapshot(bytes: &[u8]) -> Vec<Entry> {
    let u64_at = |pos: usize| u64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap());
    let mut pos = 0;
    let mut entries = Vec::new();
    while pos < bytes.len() {
        let (term, index, kind) = (u64_at(pos), u64_at(pos + 8), bytes[pos + 16]);
        pos += 17;
        let u32_at = |pos: usize| u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap());
        let payload = match kind {
            0 => Payload::Noop,
            1 => {
                let len = u32_at(pos) as usize;
                pos += 4 + len;
                Payload::Command(bytes[pos - len..pos].to_vec())
            }
            _ => {
                let count = u32_at(pos);
                pos += 4;
                let mut members = Membership::new();
                for _ in 0..count {
                    let id = u64_at(pos);
                    let len = u32_at(pos + 8) as usize;
                    pos += 12 + len;
                    let label = String::from_utf8(bytes[pos - len..pos].to_vec()).unwrap();
                    members.insert(id, label);
                }
                Payload::Config(members)
            }
        };
        entries.push(Entry {
            term,
            index,
            payload,
        });
    }
    entries
}

impl Sim {
    pub fn new(size: u64, seed: u64) -> Sim {
        Sim::with_election_ticks(size, seed, 10)
    }

    /// A cluster whose nodes campaign after `election_ticks` to twice that.
    pub fn with_election_ticks(size: u64, seed: u64, election_ticks: u32) -> Sim {
        let voters: Vec<NodeId> = (1..=size).collect();
        let nodes = voters
            .iter()
            .map(|&id| {
                let config = config(id, &voters, seed, election_ticks);
                let raft = Raft::new(&config, MemStorage::new()).unwrap();
                (id, Some(raft))
            })
            .collect();
        Sim {
            nodes,
            crashed: BTreeMap::new(),
            queue: VecDeque::new(),
            groups: BTreeMap::new(),
            applied: voters.iter().map(|&id| (id, Vec::new())).collect(),
            reads: voters.iter().map(|&id| (id, Vec::new())).collect(),
            committed: BTreeMap::new(),
            leaders: BTreeMap::new(),
            drop_percent: 0,
            reorder: false,
            rng: seed | 1,
            seed,
            election_ticks,
            snapshot_every: None,
            snapshot_margin: 0,
            chunk_bytes: 1024 * 1024,
            snapshots_installed: 0,
            initial: voters,
        }
    }

    /// Starts node `id` with an empty log and no membership, waiting to be added.
    pub fn add_node(&mut self, id: NodeId) {
        let seed = self.seed.wrapping_add(self.random());
        let config = config(id, &[], seed, self.election_ticks).max_append_bytes(self.chunk_bytes);
        self.nodes
            .insert(id, Some(Raft::new(&config, MemStorage::new()).unwrap()));
        self.applied.insert(id, Vec::new());
        self.reads.insert(id, Vec::new());
    }

    /// Proposes a membership change on node `id`.
    pub fn change(
        &mut self,
        id: NodeId,
        change: MembershipChange,
    ) -> Result<u64, strata_raft::ProposeError> {
        let result = self.node_mut(id).propose_membership(change);
        self.collect(id);
        result
    }

    pub fn ids(&self) -> Vec<NodeId> {
        self.nodes.keys().copied().collect()
    }

    pub fn node(&self, id: NodeId) -> &Raft<MemStorage> {
        self.nodes[&id].as_ref().expect("node is up")
    }

    pub fn node_mut(&mut self, id: NodeId) -> &mut Raft<MemStorage> {
        self.nodes
            .get_mut(&id)
            .unwrap()
            .as_mut()
            .expect("node is up")
    }

    fn random(&mut self) -> u64 {
        // xorshift64
        self.rng ^= self.rng << 13;
        self.rng ^= self.rng >> 7;
        self.rng ^= self.rng << 17;
        self.rng
    }

    fn reachable(&self, from: NodeId, to: NodeId) -> bool {
        self.groups.get(&from).copied().unwrap_or(0) == self.groups.get(&to).copied().unwrap_or(0)
    }

    /// Cuts `ids` off from the other nodes.
    pub fn isolate(&mut self, ids: &[NodeId]) {
        self.groups.clear();
        for &id in ids {
            self.groups.insert(id, 1);
        }
    }

    pub fn heal(&mut self) {
        self.groups.clear();
    }

    pub fn crash(&mut self, id: NodeId) {
        let raft = self.nodes.get_mut(&id).unwrap().take().expect("node is up");
        self.crashed.insert(id, raft.into_storage());
        self.queue.retain(|m| m.to != id);
    }

    /// Restarts a crashed node from its storage. Its state machine starts from the latest
    /// snapshot, if any, and it re-applies the log after it.
    pub fn restart(&mut self, id: NodeId) {
        let storage = self.crashed.remove(&id).expect("node is down");
        let state = storage
            .snapshot_data()
            .map(|(_, data)| decode_snapshot(data))
            .unwrap_or_default();
        let voters = if self.initial.contains(&id) {
            self.initial.clone()
        } else {
            Vec::new()
        };
        let seed = self.seed.wrapping_add(self.random());
        let config = config(id, &voters, seed, self.election_ticks)
            .applied(state.len() as u64)
            .max_append_bytes(self.chunk_bytes);
        self.nodes
            .insert(id, Some(Raft::new(&config, storage).unwrap()));
        self.applied.insert(id, state);
    }

    /// Sets the bytes per append message and snapshot chunk on every running node, by
    /// restarting it.
    pub fn set_chunk_bytes(&mut self, bytes: usize) {
        self.chunk_bytes = bytes;
        for id in self.ids() {
            if self.is_up(id) {
                self.crash(id);
                self.restart(id);
            }
        }
    }

    pub fn is_up(&self, id: NodeId) -> bool {
        self.nodes[&id].is_some()
    }

    /// Collects a node's output after a call and checks the safety properties.
    pub fn collect(&mut self, id: NodeId) {
        let Some(raft) = self.nodes.get_mut(&id).unwrap().as_mut() else {
            return;
        };
        let messages = raft.take_messages();
        if let Some(meta) = raft.take_snapshot() {
            let (stored, data) = raft.storage().snapshot_data().unwrap();
            assert_eq!(*stored, meta);
            let state = decode_snapshot(data);
            assert_eq!(
                state.len() as u64,
                meta.index,
                "snapshot covers every entry"
            );
            for entry in &state {
                if let Some(previous) = self.committed.get(&entry.index) {
                    assert_eq!(previous, entry, "node {id} installed a different entry");
                } else {
                    self.committed.insert(entry.index, entry.clone());
                }
            }
            self.applied.insert(id, state);
            self.snapshots_installed += 1;
        }
        let raft = self.nodes.get_mut(&id).unwrap().as_mut().unwrap();
        let entries = raft.take_committed(usize::MAX).unwrap();
        let reads = raft.take_read_states();
        let (role, term) = (raft.role(), raft.term());
        if role == Role::Leader {
            let leader = *self.leaders.entry(term).or_insert(id);
            assert_eq!(leader, id, "two leaders in term {term}");
        }
        for message in messages {
            assert_eq!(message.from, id);
            self.queue.push_back(message);
        }
        let applied = self.applied.get_mut(&id).unwrap();
        for entry in entries {
            assert_eq!(
                entry.index,
                applied.len() as u64 + 1,
                "node {id} applied out of order"
            );
            if let Some(previous) = self.committed.get(&entry.index) {
                assert_eq!(previous, &entry, "node {id} applied a different entry");
            } else {
                self.committed.insert(entry.index, entry.clone());
            }
            applied.push(entry);
        }
        if let Some(every) = self.snapshot_every {
            let applied = &self.applied[&id];
            let raft = self.nodes.get_mut(&id).unwrap().as_mut().unwrap();
            let last = raft.storage().snapshot().map_or(0, |meta| meta.index);
            let index = applied.len() as u64;
            if index >= last + every {
                let members = raft.membership_at(index);
                raft.storage_mut()
                    .create_snapshot(index, members, encode_snapshot(applied));
                raft.compact(index.saturating_sub(self.snapshot_margin))
                    .unwrap();
            }
        }
        self.reads.get_mut(&id).unwrap().extend(reads);
    }

    pub fn tick(&mut self, id: NodeId) {
        if let Some(raft) = self.nodes.get_mut(&id).unwrap().as_mut() {
            raft.tick().unwrap();
            self.collect(id);
        }
    }

    pub fn tick_all(&mut self) {
        for id in self.ids() {
            self.tick(id);
        }
    }

    /// Delivers one queued message, if any. Returns false when the queue is empty.
    pub fn deliver_one(&mut self) -> bool {
        if self.queue.is_empty() {
            return false;
        }
        let pick = if self.reorder {
            usize::try_from(self.random() % self.queue.len() as u64).unwrap()
        } else {
            0
        };
        let message = self.queue.remove(pick).unwrap();
        if self.drop_percent > 0 && self.random() % 100 < self.drop_percent {
            return true;
        }
        if !self.reachable(message.from, message.to) {
            return true;
        }
        let to = message.to;
        if let Some(raft) = self.nodes.get_mut(&to).unwrap().as_mut() {
            raft.step(message).unwrap();
            self.collect(to);
        }
        true
    }

    pub fn deliver_all(&mut self) {
        let mut budget = 100_000;
        while self.deliver_one() {
            budget -= 1;
            assert!(budget > 0, "messages never stop");
        }
    }

    /// Ticks every node `ticks` times, delivering all messages after each tick.
    pub fn run(&mut self, ticks: usize) {
        for _ in 0..ticks {
            self.tick_all();
            self.deliver_all();
        }
    }

    /// The node every reachable node agrees is the leader, after running until there is
    /// one.
    pub fn wait_for_leader(&mut self) -> NodeId {
        for _ in 0..200 {
            self.run(1);
            if let Some(leader) = self.leader() {
                return leader;
            }
        }
        panic!("no leader elected");
    }

    /// The leader with the highest term among nodes that are up.
    pub fn leader(&self) -> Option<NodeId> {
        self.nodes
            .values()
            .flatten()
            .filter(|raft| raft.role() == Role::Leader)
            .max_by_key(|raft| raft.term())
            .map(Raft::id)
    }

    pub fn propose(&mut self, id: NodeId, command: &[u8]) -> Option<u64> {
        let index = self.node_mut(id).propose(vec![command.to_vec()]).ok();
        self.collect(id);
        index
    }

    pub fn read(&mut self, id: NodeId, ctx: u64) -> bool {
        let ok = self.node_mut(id).read_index(ctx).is_ok();
        self.collect(id);
        ok
    }

    /// The commands a node applied, skipping leaders' no-ops.
    pub fn commands(&self, id: NodeId) -> Vec<Vec<u8>> {
        self.applied[&id]
            .iter()
            .filter_map(|entry| match &entry.payload {
                strata_raft::Payload::Command(data) => Some(data.clone()),
                _ => None,
            })
            .collect()
    }

    pub fn terms(&self) -> BTreeSet<Term> {
        self.nodes.values().flatten().map(Raft::term).collect()
    }

    /// Distinct terms that had a leader.
    pub fn leader_terms(&self) -> usize {
        self.leaders.len()
    }

    /// Highest committed index any node applied.
    pub fn committed_len(&self) -> usize {
        self.committed.len()
    }
}
