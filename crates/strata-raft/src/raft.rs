//! The Raft state machine.

use std::collections::{BTreeMap, VecDeque};

use crate::message::{Body, Message};
use crate::{
    Entry, Error, HardState, Index, MAX_LABEL_LEN, Membership, MembershipChange, NodeId, NotLeader,
    Payload, ProposeError, SnapshotMeta, Storage, Term,
};

/// What a node currently is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// Follows a leader, or waits for one.
    Follower,
    /// Asks whether it could win an election, without raising its term.
    PreCandidate,
    /// Campaigns for leadership in a new term.
    Candidate,
    /// Takes proposals and replicates the log.
    Leader,
}

/// Settings for [`Raft::new`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Config {
    /// This node's id.
    pub id: NodeId,
    /// The members of a new cluster, this node included, each with a label (such as its
    /// address). Used only until the log or a snapshot holds a membership of its own.
    /// Empty for a node that joins an existing cluster: it waits to be added.
    pub members: Membership,
    /// Ticks without hearing from a leader before a follower campaigns. The actual timeout
    /// is drawn at random between this and twice this, so candidates rarely collide.
    /// Defaults to 10.
    pub election_ticks: u32,
    /// Ticks between a leader's heartbeats. Must be below `election_ticks`. Defaults to 1.
    pub heartbeat_ticks: u32,
    /// Approximate largest size of the entries in one append message; a single larger
    /// entry is still sent alone. Defaults to 1 MiB.
    pub max_append_bytes: usize,
    /// Append messages a leader sends to one follower before waiting for answers.
    /// Defaults to 64.
    pub max_inflight: usize,
    /// Entries up to this index were already applied to the state machine, before a
    /// restart. [`Raft::take_committed`] starts after it.
    pub applied: Index,
    /// Seed for the randomized election timeouts. Give each node its own.
    pub seed: u64,
}

impl Config {
    /// The default settings for node `id` of a cluster made of `voters`, with empty
    /// labels.
    pub fn new(id: NodeId, voters: impl IntoIterator<Item = NodeId>) -> Config {
        let members = voters.into_iter().map(|id| (id, String::new())).collect();
        Config::with_members(id, members)
    }

    /// The default settings for node `id` of a cluster made of `members`; see
    /// [`Config::members`].
    pub fn with_members(id: NodeId, members: Membership) -> Config {
        Config {
            id,
            members,
            election_ticks: 10,
            heartbeat_ticks: 1,
            max_append_bytes: 1024 * 1024,
            max_inflight: 64,
            applied: 0,
            seed: id,
        }
    }

    /// Sets [`Config::election_ticks`] and [`Config::heartbeat_ticks`].
    #[must_use]
    pub fn ticks(mut self, election: u32, heartbeat: u32) -> Self {
        self.election_ticks = election;
        self.heartbeat_ticks = heartbeat;
        self
    }

    /// Sets [`Config::max_append_bytes`].
    #[must_use]
    pub fn max_append_bytes(mut self, bytes: usize) -> Self {
        self.max_append_bytes = bytes;
        self
    }

    /// Sets [`Config::max_inflight`].
    #[must_use]
    pub fn max_inflight(mut self, messages: usize) -> Self {
        self.max_inflight = messages;
        self
    }

    /// Sets [`Config::applied`].
    #[must_use]
    pub fn applied(mut self, index: Index) -> Self {
        self.applied = index;
        self
    }

    /// Sets [`Config::seed`].
    #[must_use]
    pub fn seed(mut self, seed: u64) -> Self {
        self.seed = seed;
        self
    }

    fn validate(&self) -> Result<(), String> {
        if self.id == 0 || self.members.contains_key(&0) {
            return Err("node ids must not be zero".to_owned());
        }
        if !self.members.is_empty() && !self.members.contains_key(&self.id) {
            return Err(format!(
                "node {} is not among the members; give none to join an existing cluster",
                self.id
            ));
        }
        if self.heartbeat_ticks == 0 || self.heartbeat_ticks >= self.election_ticks {
            return Err("heartbeat ticks must be at least 1 and below election ticks".to_owned());
        }
        if self.max_inflight == 0 {
            return Err("max_inflight must be at least 1".to_owned());
        }
        Ok(())
    }
}

/// A snapshot of a node's state, for monitoring.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Status {
    /// The node's id.
    pub id: NodeId,
    /// What the node is.
    pub role: Role,
    /// Its current term.
    pub term: Term,
    /// The leader it knows of.
    pub leader: Option<NodeId>,
    /// The highest entry it knows to be committed.
    pub commit: Index,
    /// The highest entry handed out by [`Raft::take_committed`], or covered by a
    /// snapshot handed out by [`Raft::take_snapshot`].
    pub applied: Index,
    /// Its first log entry: earlier ones were compacted into a snapshot.
    pub first_index: Index,
    /// Its last log entry.
    pub last_index: Index,
}

/// The outcome of a [`Raft::read_index`] request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadState {
    /// The context given to [`Raft::read_index`].
    pub ctx: u64,
    /// Once every entry up to this index is applied, the state machine may serve the
    /// read. `None` if the node lost its leadership first: retry on the new leader.
    pub index: Option<Index>,
}

/// What the leader knows about one follower.
#[derive(Debug, Clone)]
struct Progress {
    /// Highest entry known to be in the follower's log, matching the leader's.
    matched: Index,
    /// Next entry to send.
    next: Index,
    /// Whether the follower's log is known to match, so entries can be streamed. While
    /// false, the leader probes with one message at a time.
    replicating: bool,
    /// A probe is outstanding; no more until it is answered or a heartbeat is.
    probe_sent: bool,
    /// Last entry of each append message not answered yet, while replicating.
    inflight: VecDeque<Index>,
    /// Heard from since the last quorum check.
    active: bool,
    /// Highest read round the follower acknowledged.
    acked_round: u64,
    /// The snapshot being sent to the follower, and how much of it the follower holds.
    /// While set, the leader sends one chunk at a time instead of entries.
    snapshot: Option<(SnapshotMeta, u64)>,
}

impl Progress {
    fn new(last_index: Index) -> Progress {
        Progress {
            matched: 0,
            next: last_index + 1,
            replicating: false,
            probe_sent: false,
            inflight: VecDeque::new(),
            active: true,
            acked_round: 0,
            snapshot: None,
        }
    }

    fn paused(&self, max_inflight: usize) -> bool {
        if self.replicating {
            self.inflight.len() >= max_inflight
        } else {
            self.probe_sent
        }
    }

    /// Records that the follower holds every entry up to `index`. Returns whether that is
    /// news.
    fn update(&mut self, index: Index) -> bool {
        let advanced = index > self.matched;
        if advanced {
            self.matched = index;
            self.probe_sent = false;
        }
        self.next = self.next.max(index + 1);
        while self.inflight.front().is_some_and(|&last| last <= index) {
            self.inflight.pop_front();
        }
        advanced
    }

    /// Handles a rejection of the append that followed `rejected`. Returns whether the
    /// rejection was current, so the leader should try again.
    fn decrease(&mut self, rejected: Index, hint: Index) -> bool {
        // The follower already acknowledged that entry: the rejection is stale (a late or
        // duplicated answer). Retrying would only send the same probe again.
        if self.snapshot.is_some() || rejected <= self.matched {
            return false;
        }
        if self.replicating {
            self.become_probe();
            return true;
        }
        if self.next - 1 != rejected {
            return false;
        }
        self.next = rejected.min(hint + 1).max(self.matched + 1);
        self.probe_sent = false;
        true
    }

    fn become_probe(&mut self) {
        self.snapshot = None;
        self.replicating = false;
        self.probe_sent = false;
        self.inflight.clear();
        self.next = self.matched + 1;
    }

    fn become_replicate(&mut self) {
        self.snapshot = None;
        self.replicating = true;
        self.probe_sent = false;
        self.inflight.clear();
        self.next = self.matched + 1;
    }
}

/// A Raft node. See the [crate documentation](crate) for how to drive it.
#[derive(Debug)]
pub struct Raft<S> {
    id: NodeId,
    /// The membership in effect: the latest in `history`.
    members: Membership,
    /// Every member but this node.
    peers: Vec<NodeId>,
    /// A majority of `members`.
    quorum: usize,
    /// The membership as of the log start or the latest snapshot, then every membership
    /// entry in the log after it, in order. Never empty.
    history: Vec<(Index, Membership)>,
    election_ticks: u32,
    heartbeat_ticks: u32,
    max_append_bytes: usize,
    max_inflight: usize,

    storage: S,
    term: Term,
    voted_for: Option<NodeId>,
    role: Role,
    leader: Option<NodeId>,
    commit: Index,
    /// Highest entry handed out by `take_committed`.
    applied: Index,

    election_elapsed: u32,
    election_timeout: u32,
    heartbeat_elapsed: u32,
    votes: BTreeMap<NodeId, bool>,
    progress: BTreeMap<NodeId, Progress>,

    /// Read round of the latest heartbeat broadcast, or of the one about to go out.
    round: u64,
    /// Reads arrived since the last broadcast, which must go out before they can be
    /// confirmed.
    round_pending: bool,
    /// Reads waiting for their round to be confirmed: (ctx, round).
    pending_reads: VecDeque<(u64, u64)>,

    messages: Vec<Message>,
    read_states: Vec<ReadState>,
    /// A snapshot received from the leader, for the application to load.
    pending_snapshot: Option<SnapshotMeta>,
    rng: u64,
}

impl<S: Storage> Raft<S> {
    /// Starts a node from what `storage` holds, as a follower.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidConfig`] if the configuration is not valid, or if
    /// [`Config::applied`] is past the end of the log or before its start: the
    /// application must load the latest snapshot before starting a node whose log was
    /// compacted past what it applied.
    pub fn new(config: &Config, storage: S) -> Result<Self, Error> {
        config.validate().map_err(Error::InvalidConfig)?;
        if config.applied > storage.last_index() {
            return Err(Error::InvalidConfig(format!(
                "applied index {} is past the last log entry {}",
                config.applied,
                storage.last_index()
            )));
        }
        if config.applied + 1 < storage.first_index() {
            return Err(Error::InvalidConfig(format!(
                "applied index {} is before the log start {}; load the latest snapshot first",
                config.applied,
                storage.first_index() - 1
            )));
        }
        let HardState { term, voted_for } = storage.hard_state();
        // A snapshot of the first format carries no membership: the configured one held.
        let (base_index, base) = match storage.snapshot() {
            Some(meta) if !meta.members.is_empty() => (meta.index, meta.members),
            _ => (0, config.members.clone()),
        };
        let mut history = vec![(base_index, base)];
        history.extend(storage.membership_entries(base_index + 1)?);
        let mut raft = Raft {
            id: config.id,
            members: Membership::new(),
            peers: Vec::new(),
            quorum: 1,
            history,
            election_ticks: config.election_ticks,
            heartbeat_ticks: config.heartbeat_ticks,
            max_append_bytes: config.max_append_bytes,
            max_inflight: config.max_inflight,
            storage,
            term,
            voted_for,
            role: Role::Follower,
            leader: None,
            commit: config.applied,
            applied: config.applied,
            election_elapsed: 0,
            election_timeout: config.election_ticks,
            heartbeat_elapsed: 0,
            votes: BTreeMap::new(),
            progress: BTreeMap::new(),
            round: 0,
            round_pending: false,
            pending_reads: VecDeque::new(),
            messages: Vec::new(),
            read_states: Vec::new(),
            pending_snapshot: None,
            // Zero is a fixed point of nothing in splitmix64, but mix the id in anyway so
            // nodes given the same seed still differ.
            rng: config.seed ^ config.id.wrapping_mul(0x9e37_79b9_7f4a_7c15),
        };
        raft.refresh_membership();
        raft.reset_election_timer();
        Ok(raft)
    }

    /// This node's id.
    pub fn id(&self) -> NodeId {
        self.id
    }

    /// What this node currently is.
    pub fn role(&self) -> Role {
        self.role
    }

    /// The current term.
    pub fn term(&self) -> Term {
        self.term
    }

    /// The leader this node knows of.
    pub fn leader(&self) -> Option<NodeId> {
        self.leader
    }

    /// The node's state, for monitoring.
    pub fn status(&self) -> Status {
        Status {
            id: self.id,
            role: self.role,
            term: self.term,
            leader: self.leader,
            commit: self.commit,
            applied: self.applied,
            first_index: self.storage.first_index(),
            last_index: self.storage.last_index(),
        }
    }

    /// The members of the cluster as this node sees them: the latest membership in its
    /// log, committed or not.
    pub fn membership(&self) -> &Membership {
        &self.members
    }

    /// The membership in effect at entry `index`, for a snapshot taken there. `index`
    /// must not be before the log start.
    pub fn membership_at(&self, index: Index) -> Membership {
        self.history
            .iter()
            .rev()
            .find(|(at, _)| *at <= index)
            .unwrap_or(&self.history[0])
            .1
            .clone()
    }

    /// Whether this node is a member of the cluster, as it sees it.
    pub fn is_member(&self) -> bool {
        self.members.contains_key(&self.id)
    }

    /// The index of the latest membership: 0 or the snapshot's if the log holds none.
    fn latest_change(&self) -> Index {
        self.history.last().map_or(0, |(index, _)| *index)
    }

    /// Whether this node may start an election: as a member, or as a node that the latest
    /// membership leaves out but that is not committed yet. That one may still be needed
    /// to commit it, if no member holds it (section 4.2.2 of Ongaro's thesis); it
    /// campaigns without counting its own vote. A node that knows its removal committed,
    /// or that was never added, waits.
    fn may_campaign(&self) -> bool {
        let latest = self.latest_change();
        self.is_member() || (!self.members.is_empty() && latest > self.commit)
    }

    /// The storage.
    pub fn storage(&self) -> &S {
        &self.storage
    }

    /// The storage, mutably. Changing the log or the hard state behind Raft's back breaks
    /// the protocol; this is for operations Raft does not use, such as syncing.
    pub fn storage_mut(&mut self) -> &mut S {
        &mut self.storage
    }

    /// Stops the node and returns its storage, which holds everything a restarted node
    /// needs.
    pub fn into_storage(self) -> S {
        self.storage
    }

    /// Advances the logical clock by one tick.
    ///
    /// # Errors
    ///
    /// A storage failure while starting an election or stepping down.
    pub fn tick(&mut self) -> Result<(), Error> {
        if self.role == Role::Leader {
            return self.tick_leader();
        }
        self.election_elapsed += 1;
        if self.election_elapsed >= self.election_timeout {
            if self.may_campaign() {
                self.campaign(true)?;
            } else {
                self.reset_election_timer();
            }
        }
        Ok(())
    }

    fn tick_leader(&mut self) -> Result<(), Error> {
        self.heartbeat_elapsed += 1;
        self.election_elapsed += 1;
        if self.election_elapsed >= self.election_ticks {
            self.election_elapsed = 0;
            let active = usize::from(self.is_member())
                + self.progress.values().filter(|pr| pr.active).count();
            for pr in self.progress.values_mut() {
                pr.active = false;
            }
            if active < self.quorum {
                // Cut off from a majority: another leader may exist by now.
                return self.become_follower(self.term, None);
            }
        }
        if self.heartbeat_elapsed >= self.heartbeat_ticks {
            self.heartbeat_elapsed = 0;
            self.broadcast_heartbeat();
        }
        Ok(())
    }

    /// Proposes `commands` for the log, in order. Returns the index of the first one; the
    /// others follow it. The commands are durable in this node's log on return, and come
    /// out of [`Raft::take_committed`] once a majority holds them, unless a new leader
    /// overwrites them first.
    ///
    /// # Errors
    ///
    /// [`ProposeError::NotLeader`] if this node is not the leader,
    /// [`ProposeError::TooLarge`] for a command over
    /// [`MAX_COMMAND_LEN`](crate::MAX_COMMAND_LEN), and [`ProposeError::Storage`] if
    /// appending fails.
    pub fn propose(&mut self, commands: Vec<Vec<u8>>) -> Result<Index, ProposeError> {
        if self.role != Role::Leader {
            return Err(NotLeader {
                leader: self.leader,
            }
            .into());
        }
        if let Some(command) = commands.iter().find(|c| c.len() > crate::MAX_COMMAND_LEN) {
            return Err(ProposeError::TooLarge { len: command.len() });
        }
        let first = self.storage.last_index() + 1;
        self.append_local(commands.into_iter().map(Payload::Command))?;
        Ok(first)
    }

    /// Proposes a change of membership: one member added or removed. The new membership
    /// takes effect on each node as soon as it appends the entry; returns that entry's
    /// index. Raft carries the label of an added member but does not read it.
    ///
    /// # Errors
    ///
    /// [`ProposeError::NotLeader`] if this node is not the leader,
    /// [`ProposeError::ChangeInProgress`] while an earlier change is not committed or
    /// this leader has not committed an entry of its term, [`ProposeError::InvalidChange`]
    /// for a change that does not apply to the current membership, and
    /// [`ProposeError::Storage`] if appending fails.
    pub fn propose_membership(&mut self, change: MembershipChange) -> Result<Index, ProposeError> {
        if self.role != Role::Leader {
            return Err(NotLeader {
                leader: self.leader,
            }
            .into());
        }
        let latest = self.latest_change();
        if latest > self.commit || self.storage.term(self.commit) != Some(self.term) {
            return Err(ProposeError::ChangeInProgress);
        }
        let mut members = self.members.clone();
        match change {
            MembershipChange::Add { id, label } => {
                if id == 0 {
                    return Err(ProposeError::InvalidChange(
                        "node ids must not be zero".to_owned(),
                    ));
                }
                if label.len() > MAX_LABEL_LEN {
                    return Err(ProposeError::InvalidChange(format!(
                        "the label is {} bytes, the limit is {MAX_LABEL_LEN}",
                        label.len()
                    )));
                }
                if members.insert(id, label).is_some() {
                    return Err(ProposeError::InvalidChange(format!(
                        "node {id} is already a member"
                    )));
                }
            }
            MembershipChange::Remove { id } => {
                if members.remove(&id).is_none() {
                    return Err(ProposeError::InvalidChange(format!(
                        "node {id} is not a member"
                    )));
                }
                if members.is_empty() {
                    return Err(ProposeError::InvalidChange(
                        "the last member cannot be removed".to_owned(),
                    ));
                }
            }
        }
        let index = self.storage.last_index() + 1;
        self.append_local([Payload::Config(members)].into_iter())?;
        Ok(index)
    }

    /// Asks to serve a linearizable read. Once this node has confirmed it is still the
    /// leader, [`Raft::take_read_states`] returns a [`ReadState`] with `ctx` and the index
    /// the state machine must reach before reading.
    ///
    /// # Errors
    ///
    /// [`NotLeader`] if this node is not the leader.
    pub fn read_index(&mut self, ctx: u64) -> Result<(), NotLeader> {
        if self.role != Role::Leader {
            return Err(NotLeader {
                leader: self.leader,
            });
        }
        // Reads that arrive before the next broadcast share its round.
        if !self.round_pending {
            self.round += 1;
            self.round_pending = true;
        }
        self.pending_reads.push_back((ctx, self.round));
        self.advance_reads();
        Ok(())
    }

    /// Messages to send to peers. Must be called after every other call, and the messages
    /// sent only if that call succeeded.
    pub fn take_messages(&mut self) -> Vec<Message> {
        if self.round_pending {
            self.round_pending = false;
            if self.role == Role::Leader {
                self.broadcast_heartbeat();
            }
        }
        std::mem::take(&mut self.messages)
    }

    /// Committed entries not handed out yet, in order, up to about `max_bytes` (at least
    /// one entry if any is waiting). Apply them to the state machine.
    ///
    /// # Errors
    ///
    /// A storage failure while reading the entries.
    pub fn take_committed(&mut self, max_bytes: usize) -> Result<Vec<Entry>, Error> {
        if self.applied >= self.commit {
            return Ok(Vec::new());
        }
        let entries = self
            .storage
            .entries(self.applied + 1, self.commit + 1, max_bytes)?;
        if let Some(last) = entries.last() {
            self.applied = last.index;
        }
        Ok(entries)
    }

    /// Outcomes of [`Raft::read_index`] requests.
    pub fn take_read_states(&mut self) -> Vec<ReadState> {
        std::mem::take(&mut self.read_states)
    }

    /// A snapshot received from the leader, now the storage's latest. The application
    /// must replace its state machine with the snapshot's contents before it applies
    /// anything [`Raft::take_committed`] returns next.
    pub fn take_snapshot(&mut self) -> Option<SnapshotMeta> {
        self.pending_snapshot.take()
    }

    /// Drops log entries up to `index` from storage, once the application has saved a
    /// snapshot that covers them. Stops at the applied index and at the latest snapshot,
    /// whichever is lower; does nothing if that is at or before the log start.
    ///
    /// Keeping some entries before the snapshot lets a follower that is only a little
    /// behind catch up from the log rather than receive the whole snapshot.
    ///
    /// # Errors
    ///
    /// A storage failure.
    pub fn compact(&mut self, index: Index) -> Result<(), Error> {
        let covered = self.storage.snapshot().map_or(0, |snapshot| snapshot.index);
        let index = index.min(self.applied).min(covered);
        if index < self.storage.first_index() {
            return Ok(());
        }
        self.storage.compact(index)?;
        // Only the membership in effect at the new log start, and later ones, can matter.
        let keep_from = self.history.partition_point(|(at, _)| *at <= index) - 1;
        self.history.drain(..keep_from);
        Ok(())
    }

    /// Handles a message from a peer. Messages from unknown nodes, or meant for another
    /// node, are ignored.
    ///
    /// # Errors
    ///
    /// A storage failure.
    pub fn step(&mut self, message: Message) -> Result<(), Error> {
        // Messages from nodes outside the membership are handled too: a new member hears
        // from a leader it does not know yet, and a lagging node from members it has not
        // learned of.
        if message.to != self.id || message.from == self.id || message.from == 0 {
            return Ok(());
        }
        if message.term > self.term {
            if matches!(message.body, Body::Vote { .. }) && self.in_lease() {
                // A leader was heard from recently: this candidate is disruptive.
                return Ok(());
            }
            match message.body {
                // A pre-vote never changes the term, nor does a granted pre-vote: the
                // candidate raises it once a majority has granted.
                Body::Vote { pre: true, .. }
                | Body::VoteResponse {
                    pre: true,
                    reject: false,
                } => {}
                Body::Append { .. } | Body::Heartbeat { .. } | Body::Snapshot { .. } => {
                    self.become_follower(message.term, Some(message.from))?;
                }
                _ => self.become_follower(message.term, None)?,
            }
        } else if message.term < self.term {
            match message.body {
                // Tell a stale leader about the newer term so it steps down.
                Body::Append { .. } | Body::Heartbeat { .. } | Body::Snapshot { .. } => {
                    self.send(message.from, Body::HeartbeatResponse { round: 0 });
                }
                Body::Vote { pre: true, .. } => self.send(
                    message.from,
                    Body::VoteResponse {
                        pre: true,
                        reject: true,
                    },
                ),
                _ => {}
            }
            return Ok(());
        }

        let from = message.from;
        match message.body {
            Body::Vote {
                pre,
                last_index,
                last_term,
            } => self.handle_vote(from, message.term, pre, last_index, last_term),
            Body::VoteResponse { pre, reject } => self.handle_vote_response(from, pre, reject),
            Body::Append {
                prev_index,
                prev_term,
                commit,
                entries,
            } => self.handle_append(from, prev_index, prev_term, commit, &entries),
            Body::AppendResponse {
                reject,
                index,
                hint,
            } => self.handle_append_response(from, reject, index, hint),
            Body::Heartbeat { commit, round } => self.handle_heartbeat(from, commit, round),
            Body::HeartbeatResponse { round } => self.handle_heartbeat_response(from, round),
            Body::Snapshot { meta, offset, data } => {
                self.handle_snapshot(from, &meta, offset, &data)
            }
            Body::SnapshotResponse { index, received } => {
                self.handle_snapshot_response(from, index, received)
            }
        }
    }

    /// Whether a leader was heard from within the minimum election timeout.
    fn in_lease(&self) -> bool {
        self.leader.is_some() && self.election_elapsed < self.election_ticks
    }

    fn handle_vote(
        &mut self,
        from: NodeId,
        term: Term,
        pre: bool,
        last_index: Index,
        last_term: Term,
    ) -> Result<(), Error> {
        let can_vote = self.voted_for == Some(from)
            || (self.voted_for.is_none() && self.leader.is_none())
            || (pre && term > self.term);
        let my_last = self.storage.last_index();
        let my_last_term = self.last_term();
        let up_to_date =
            last_term > my_last_term || (last_term == my_last_term && last_index >= my_last);
        if can_vote && up_to_date {
            if !pre {
                self.voted_for = Some(from);
                self.persist_hard_state()?;
                self.election_elapsed = 0;
            }
            // Answer in the candidate's term, so a granted pre-vote is not taken as stale.
            self.send_with_term(from, term, Body::VoteResponse { pre, reject: false });
        } else {
            self.send(from, Body::VoteResponse { pre, reject: true });
        }
        Ok(())
    }

    fn handle_vote_response(&mut self, from: NodeId, pre: bool, reject: bool) -> Result<(), Error> {
        let expected = if pre {
            Role::PreCandidate
        } else {
            Role::Candidate
        };
        if self.role != expected || !self.members.contains_key(&from) {
            return Ok(());
        }
        self.votes.insert(from, !reject);
        let granted = self.votes.values().filter(|&&granted| granted).count();
        let rejected = self.votes.len() - granted;
        if granted >= self.quorum {
            if pre {
                self.campaign(false)?;
            } else {
                self.become_leader()?;
            }
        } else if rejected >= self.quorum {
            self.become_follower(self.term, None)?;
        }
        Ok(())
    }

    fn handle_append(
        &mut self,
        from: NodeId,
        prev_index: Index,
        prev_term: Term,
        commit: Index,
        entries: &[Entry],
    ) -> Result<(), Error> {
        if self.role == Role::Leader {
            // Two leaders in one term cannot happen; ignore rather than corrupt the log.
            return Ok(());
        }
        if self.role != Role::Follower || self.leader != Some(from) {
            self.become_follower(self.term, Some(from))?;
        }
        self.election_elapsed = 0;

        if prev_index < self.commit {
            // Everything up to the commit index already matches the leader's log.
            let index = self.commit;
            self.send(
                from,
                Body::AppendResponse {
                    reject: false,
                    index,
                    hint: 0,
                },
            );
            return Ok(());
        }

        if self.storage.term(prev_index) != Some(prev_term) {
            let hint = self.conflict_hint(prev_index.min(self.storage.last_index()), prev_term);
            self.send(
                from,
                Body::AppendResponse {
                    reject: true,
                    index: prev_index,
                    hint,
                },
            );
            return Ok(());
        }

        // Entries already present are skipped, so a stale, shorter message never cuts
        // entries a newer one appended.
        if let Some(first_new) = entries
            .iter()
            .position(|entry| self.storage.term(entry.index) != Some(entry.term))
        {
            let conflict = entries[first_new].index;
            assert!(
                conflict > self.commit,
                "leader {from} overwrites committed entry {conflict} (commit {})",
                self.commit
            );
            self.storage.append(&entries[first_new..])?;
            self.record_memberships(&entries[first_new..]);
        }
        let last_new = prev_index + entries.len() as Index;
        self.commit = self.commit.max(commit.min(last_new));
        self.send(
            from,
            Body::AppendResponse {
                reject: false,
                index: last_new,
                hint: 0,
            },
        );
        Ok(())
    }

    /// The highest index at or below `index` whose term is at most `term`: no entry above
    /// it can match a leader whose entry at `index` has `term`.
    fn conflict_hint(&self, index: Index, term: Term) -> Index {
        let mut index = index;
        while index > 0 && self.storage.term(index).is_some_and(|t| t > term) {
            index -= 1;
        }
        index
    }

    fn handle_append_response(
        &mut self,
        from: NodeId,
        reject: bool,
        index: Index,
        hint: Index,
    ) -> Result<(), Error> {
        if self.role != Role::Leader {
            return Ok(());
        }
        let Some(pr) = self.progress.get_mut(&from) else {
            return Ok(());
        };
        pr.active = true;
        if reject {
            if pr.decrease(index, hint) {
                self.send_append(from, false)?;
            }
            return Ok(());
        }
        if pr
            .snapshot
            .as_ref()
            .is_some_and(|(snapshot, _)| index >= snapshot.index)
        {
            // The follower installed the snapshot.
            pr.become_probe();
        }
        if pr.update(index) {
            if !pr.replicating && pr.snapshot.is_none() {
                pr.become_replicate();
            }
            if self.maybe_commit() {
                // Tell followers about the new commit index right away.
                self.broadcast_append(true)?;
                return self.step_down_if_removed();
            }
        }
        self.send_append(from, false)
    }

    /// A leader that removed itself leads until the change commits, then steps down.
    fn step_down_if_removed(&mut self) -> Result<(), Error> {
        let latest = self.latest_change();
        if self.role == Role::Leader && !self.is_member() && self.commit >= latest {
            self.become_follower(self.term, None)?;
        }
        Ok(())
    }

    fn handle_snapshot(
        &mut self,
        from: NodeId,
        meta: &SnapshotMeta,
        offset: u64,
        data: &[u8],
    ) -> Result<(), Error> {
        if self.role == Role::Leader {
            return Ok(());
        }
        if self.role != Role::Follower || self.leader != Some(from) {
            self.become_follower(self.term, Some(from))?;
        }
        self.election_elapsed = 0;
        if meta.index <= self.commit {
            // Already covered by what this node has committed.
            let index = self.commit;
            self.send(
                from,
                Body::AppendResponse {
                    reject: false,
                    index,
                    hint: 0,
                },
            );
            return Ok(());
        }
        let mut received = self.storage.receive_snapshot(meta, offset, data)?;
        if received == meta.len {
            if self.storage.install_snapshot(meta)? {
                self.commit = meta.index;
                self.applied = meta.index;
                self.pending_snapshot = Some(meta.clone());
                let base = if meta.members.is_empty() {
                    self.membership_at(meta.index)
                } else {
                    meta.members.clone()
                };
                self.history = vec![(meta.index, base)];
                self.history
                    .extend(self.storage.membership_entries(meta.index + 1)?);
                self.refresh_membership();
                self.send(
                    from,
                    Body::AppendResponse {
                        reject: false,
                        index: meta.index,
                        hint: 0,
                    },
                );
                return Ok(());
            }
            // Damaged in transit: the storage dropped it; start over.
            received = 0;
        }
        self.send(
            from,
            Body::SnapshotResponse {
                index: meta.index,
                received,
            },
        );
        Ok(())
    }

    fn handle_snapshot_response(
        &mut self,
        from: NodeId,
        index: Index,
        received: u64,
    ) -> Result<(), Error> {
        if self.role != Role::Leader {
            return Ok(());
        }
        let Some(pr) = self.progress.get_mut(&from) else {
            return Ok(());
        };
        pr.active = true;
        match &mut pr.snapshot {
            Some((meta, offset)) if meta.index == index => {
                *offset = received.min(meta.len);
                pr.probe_sent = false;
                self.send_append(from, false)
            }
            _ => Ok(()),
        }
    }

    fn handle_heartbeat(&mut self, from: NodeId, commit: Index, round: u64) -> Result<(), Error> {
        if self.role == Role::Leader {
            return Ok(());
        }
        if self.role != Role::Follower || self.leader != Some(from) {
            self.become_follower(self.term, Some(from))?;
        }
        self.election_elapsed = 0;
        self.commit = self.commit.max(commit.min(self.storage.last_index()));
        self.send(from, Body::HeartbeatResponse { round });
        Ok(())
    }

    fn handle_heartbeat_response(&mut self, from: NodeId, round: u64) -> Result<(), Error> {
        if self.role != Role::Leader {
            return Ok(());
        }
        let last = self.storage.last_index();
        let Some(pr) = self.progress.get_mut(&from) else {
            return Ok(());
        };
        pr.active = true;
        pr.probe_sent = false;
        pr.acked_round = pr.acked_round.max(round);
        // Messages in flight may have been lost: make room for one more, so a follower
        // behind a full window still hears from the leader.
        if pr.replicating && pr.inflight.len() >= self.max_inflight {
            pr.inflight.pop_front();
        }
        let behind = pr.matched < last;
        self.advance_reads();
        if behind {
            // Sent even if empty: if the follower lost the entries in flight, it rejects
            // this one and the leader probes back to where their logs agree.
            self.send_append(from, true)?;
        }
        Ok(())
    }

    /// Starts an election: a pre-vote round first, then, once a majority would vote, a
    /// real one in a new term.
    fn campaign(&mut self, pre: bool) -> Result<(), Error> {
        if pre {
            self.role = Role::PreCandidate;
        } else {
            self.term += 1;
            self.voted_for = Some(self.id);
            self.persist_hard_state()?;
            self.role = Role::Candidate;
        }
        self.leader = None;
        self.votes.clear();
        if self.is_member() {
            self.votes.insert(self.id, true);
        }
        self.reset_election_timer();
        if self.quorum == 1 && self.is_member() {
            return if pre {
                self.campaign(false)
            } else {
                self.become_leader()
            };
        }
        let term = if pre { self.term + 1 } else { self.term };
        let last_index = self.storage.last_index();
        let last_term = self.last_term();
        for to in self.peers.clone() {
            self.send_with_term(
                to,
                term,
                Body::Vote {
                    pre,
                    last_index,
                    last_term,
                },
            );
        }
        Ok(())
    }

    fn become_follower(&mut self, term: Term, leader: Option<NodeId>) -> Result<(), Error> {
        if term != self.term {
            self.term = term;
            self.voted_for = None;
            self.persist_hard_state()?;
        }
        if self.role == Role::Leader {
            self.progress.clear();
            self.round_pending = false;
            for (ctx, _) in self.pending_reads.drain(..) {
                self.read_states.push(ReadState { ctx, index: None });
            }
        }
        self.role = Role::Follower;
        self.leader = leader;
        self.votes.clear();
        self.reset_election_timer();
        Ok(())
    }

    fn become_leader(&mut self) -> Result<(), Error> {
        self.role = Role::Leader;
        self.leader = Some(self.id);
        self.votes.clear();
        self.election_elapsed = 0;
        self.heartbeat_elapsed = 0;
        let last = self.storage.last_index();
        self.progress = self
            .peers
            .iter()
            .map(|&peer| (peer, Progress::new(last)))
            .collect();
        // Entries of earlier terms commit only once an entry of this term does.
        self.append_local([Payload::Noop].into_iter())
    }

    /// Appends entries of the current term to the leader's own log and sends them out.
    fn append_local(&mut self, payloads: impl Iterator<Item = Payload>) -> Result<(), Error> {
        let first = self.storage.last_index() + 1;
        let entries: Vec<Entry> = payloads
            .zip(first..)
            .map(|(payload, index)| Entry {
                term: self.term,
                index,
                payload,
            })
            .collect();
        if entries.is_empty() {
            return Ok(());
        }
        self.storage.append(&entries)?;
        self.record_memberships(&entries);
        if self.maybe_commit() {
            self.broadcast_append(true)?;
            self.step_down_if_removed()
        } else {
            self.broadcast_append(false)
        }
    }

    /// Records the memberships among `entries`, just appended, after dropping those that
    /// the append overwrote, and puts the latest in effect.
    fn record_memberships(&mut self, entries: &[Entry]) {
        let Some(first) = entries.first() else {
            return;
        };
        // The first membership is at or before the commit index, which no append reaches.
        let keep = self
            .history
            .partition_point(|(at, _)| *at < first.index)
            .max(1);
        self.history.truncate(keep);
        for entry in entries {
            if let Payload::Config(members) = &entry.payload {
                self.history.push((entry.index, members.clone()));
            }
        }
        self.refresh_membership();
    }

    /// Puts the latest membership in `history` in effect: peers, quorum, and a leader's
    /// replication state.
    fn refresh_membership(&mut self) {
        let latest = &self.history.last().expect("never empty").1;
        if *latest == self.members && !self.peers.is_empty() {
            return;
        }
        self.members.clone_from(latest);
        self.peers = self
            .members
            .keys()
            .copied()
            .filter(|&id| id != self.id)
            .collect();
        self.quorum = self.members.len() / 2 + 1;
        if self.role == Role::Leader {
            let last = self.storage.last_index();
            let members = &self.members;
            self.progress.retain(|id, _| members.contains_key(id));
            for &peer in &self.peers {
                self.progress
                    .entry(peer)
                    .or_insert_with(|| Progress::new(last));
            }
        }
    }

    /// Advances the commit index to the highest entry of this term a majority holds.
    fn maybe_commit(&mut self) -> bool {
        let mut matched: Vec<Index> = self.progress.values().map(|pr| pr.matched).collect();
        if self.is_member() {
            matched.push(self.storage.last_index());
        }
        if matched.len() < self.quorum {
            return false;
        }
        matched.sort_unstable_by(|a, b| b.cmp(a));
        let candidate = matched[self.quorum - 1];
        if candidate > self.commit && self.storage.term(candidate) == Some(self.term) {
            self.commit = candidate;
            self.advance_reads();
            true
        } else {
            false
        }
    }

    fn broadcast_append(&mut self, allow_empty: bool) -> Result<(), Error> {
        for to in self.peers.clone() {
            self.send_append(to, allow_empty)?;
        }
        Ok(())
    }

    /// Sends `to` the entries it is missing, if it may take more now. An empty message
    /// still goes out when probing, or when `allow_empty` asks for one to carry the
    /// commit index.
    fn send_append(&mut self, to: NodeId, allow_empty: bool) -> Result<(), Error> {
        let last = self.storage.last_index();
        let commit = self.commit;
        let Some(pr) = self.progress.get(&to) else {
            return Ok(());
        };
        if pr.paused(self.max_inflight) {
            return Ok(());
        }
        if pr.snapshot.is_some() || pr.next < self.storage.first_index() {
            // The entries it needs were compacted away.
            return self.send_snapshot_chunk(to);
        }
        let prev_index = pr.next - 1;
        let prev_term = self
            .storage
            .term(prev_index)
            .expect("a follower's next entry is at most one past the leader's log");
        let entries = if pr.next <= last {
            self.storage
                .entries(pr.next, last + 1, self.max_append_bytes)?
        } else {
            Vec::new()
        };
        let pr = self.progress.get_mut(&to).expect("checked above");
        if entries.is_empty() && pr.replicating && !allow_empty {
            return Ok(());
        }
        if pr.replicating {
            if let Some(entry) = entries.last() {
                pr.next = entry.index + 1;
                pr.inflight.push_back(entry.index);
            }
        } else {
            pr.probe_sent = true;
        }
        self.send(
            to,
            Body::Append {
                prev_index,
                prev_term,
                commit,
                entries,
            },
        );
        Ok(())
    }

    /// Sends `to` the next chunk of the latest snapshot, starting the transfer over if a
    /// newer snapshot replaced the one being sent.
    fn send_snapshot_chunk(&mut self, to: NodeId) -> Result<(), Error> {
        let latest = self
            .storage
            .snapshot()
            .expect("a compacted log has a snapshot");
        let pr = self.progress.get_mut(&to).expect("caller checked");
        let (meta, offset) = match &pr.snapshot {
            Some((meta, offset)) if *meta == latest => (meta.clone(), *offset),
            _ => (latest, 0),
        };
        let Some(data) = self
            .storage
            .read_snapshot(&meta, offset, self.max_append_bytes)?
        else {
            return Ok(());
        };
        let pr = self.progress.get_mut(&to).expect("caller checked");
        pr.replicating = false;
        pr.inflight.clear();
        pr.snapshot = Some((meta.clone(), offset));
        pr.probe_sent = true;
        self.send(to, Body::Snapshot { meta, offset, data });
        Ok(())
    }

    fn broadcast_heartbeat(&mut self) {
        for to in self.peers.clone() {
            let matched = self.progress.get(&to).map_or(0, |pr| pr.matched);
            let body = Body::Heartbeat {
                commit: self.commit.min(matched),
                round: self.round,
            };
            self.send(to, body);
        }
    }

    /// Answers the reads whose round a majority has confirmed, once the leader has
    /// committed an entry of its own term and so knows the cluster's commit index.
    fn advance_reads(&mut self) {
        if self.role != Role::Leader
            || self.pending_reads.is_empty()
            || self.storage.term(self.commit) != Some(self.term)
        {
            return;
        }
        let mut acked: Vec<u64> = self.progress.values().map(|pr| pr.acked_round).collect();
        if self.is_member() {
            acked.push(self.round);
        }
        if acked.len() < self.quorum {
            return;
        }
        acked.sort_unstable_by(|a, b| b.cmp(a));
        let confirmed = acked[self.quorum - 1];
        while let Some(&(ctx, round)) = self.pending_reads.front() {
            if round > confirmed {
                break;
            }
            self.pending_reads.pop_front();
            self.read_states.push(ReadState {
                ctx,
                index: Some(self.commit),
            });
        }
    }

    fn last_term(&self) -> Term {
        self.storage
            .term(self.storage.last_index())
            .expect("the last entry exists")
    }

    fn persist_hard_state(&mut self) -> Result<(), Error> {
        self.storage.set_hard_state(HardState {
            term: self.term,
            voted_for: self.voted_for,
        })
    }

    fn reset_election_timer(&mut self) {
        self.election_elapsed = 0;
        let spread = u64::from(self.election_ticks);
        let extra = u32::try_from(self.next_random() % spread).expect("below election_ticks");
        self.election_timeout = self.election_ticks + extra;
    }

    /// splitmix64: deterministic for a given seed, which simulations rely on.
    fn next_random(&mut self) -> u64 {
        self.rng = self.rng.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn send(&mut self, to: NodeId, body: Body) {
        self.send_with_term(to, self.term, body);
    }

    fn send_with_term(&mut self, to: NodeId, term: Term, body: Body) {
        self.messages.push(Message {
            from: self.id,
            to,
            term,
            body,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::Progress;

    #[test]
    fn a_rejection_of_an_acknowledged_entry_is_stale() {
        // A probing leader whose follower acknowledged entry 10: a late or duplicated
        // rejection of entry 10 must not trigger the same probe again, or each copy the
        // network makes would echo between the two forever.
        let mut pr = Progress::new(20);
        pr.update(10);
        pr.become_probe();
        assert_eq!(pr.next, 11);
        assert!(!pr.decrease(10, 10));
        assert_eq!(pr.next, 11);

        // A rejection past what it acknowledged still moves the probe back.
        pr.next = 16;
        assert!(pr.decrease(15, 12));
        assert_eq!(pr.next, 13);

        // While replicating, too.
        pr.become_replicate();
        assert!(!pr.decrease(10, 10));
        assert!(pr.replicating);
        assert!(pr.decrease(11, 10));
        assert!(!pr.replicating);
    }
}
