//! The simulated world: cluster members running the real [`Replica`] on real files, the
//! clients, the network and the fault injector, all driven by one event queue.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt::Write as _;
use std::panic::{self, AssertUnwindSafe};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use strata_raft::{Body, Membership, MembershipChange, Message, NodeId, Role, Term};
use strata_server::replica::{RequestId, SnapshotOutcome};
use strata_server::{ClusterError, Command, NodeConfig, Replica};
use strata_storage::{Db, Durability, Options};
use tempfile::TempDir;

use crate::checker::{self, Failure};
use crate::client::{ATTEMPT_TIMEOUT, Client, Done, Ending, Next, Request, Response};
use crate::disk::Disk;
use crate::faults::{self, Fault};
use crate::history::Op;
use crate::network::{Network, Partition};
use crate::queue::{MS, Micros, Queue};
use crate::rng::Rng;
use crate::{Report, SimConfig, Stats};

/// How long, after the clients stop, the members have to agree on the same data.
const CONVERGE_TIMEOUT: Micros = 30_000 * MS;

/// Events allowed in one [`STORM_WINDOW`] of virtual time. A healthy run handles a few
/// per millisecond; far more means members are feeding each other messages without end
/// (a livelock), and the run would take hours of real time to reach its end.
const MAX_EVENTS_PER_WINDOW: u64 = 50_000;
const STORM_WINDOW: Micros = 100 * MS;
/// Nodes a run may add beyond its initial members, joiners never added included.
const MAX_EXTRA_NODES: u64 = 6;

#[derive(Debug)]
enum Event {
    Tick {
        node: NodeId,
        incarnation: u64,
    },
    Deliver(Message),
    Request {
        node: NodeId,
        client: usize,
        attempt: u64,
        request: Request,
    },
    Response {
        client: usize,
        attempt: u64,
        response: Response,
    },
    ClientWake(usize),
    ClientTimeout {
        client: usize,
        attempt: u64,
    },
    SnapshotDone {
        node: NodeId,
        incarnation: u64,
    },
    Fault,
    Restart(NodeId),
    /// Stops a removed member for good.
    Retire(NodeId),
    /// Ends partition number `.0`, unless another replaced it.
    Heal(u64),
    /// Ends storm number `.0`, unless another started since.
    Calm(u64),
    EndFaults,
    Drain,
    CheckConvergence,
}

impl Event {
    /// The member the event happens on, if any.
    fn node(&self) -> Option<NodeId> {
        match self {
            Event::Tick { node, .. }
            | Event::Request { node, .. }
            | Event::SnapshotDone { node, .. } => Some(*node),
            Event::Deliver(message) => Some(message.to),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// Faults are injected while clients run.
    Faults,
    /// Faults are over; clients keep running, and must make progress.
    Settling,
    /// Clients finish their operation in progress and stop.
    Draining,
    /// One client reads every key.
    FinalReads,
    /// Waiting for every member to hold the same data.
    Converging,
    Done,
}

/// A request a member is working on.
#[derive(Debug)]
struct InFlight {
    client: usize,
    attempt: u64,
    request: Request,
}

/// A member that is up.
struct Running {
    replica: Replica,
    /// The member's database, to check that it is closed once the member is gone.
    db: Weak<Db>,
    requests: BTreeMap<RequestId, InFlight>,
    /// Membership changes proposed on this member.
    changes: BTreeMap<RequestId, MembershipChange>,
    next_request: RequestId,
    /// A snapshot written, waiting for its [`Event::SnapshotDone`].
    snapshot: Option<SnapshotOutcome>,
}

struct SimNode {
    dir: PathBuf,
    running: Option<Running>,
    /// Bumped at every crash, so events meant for an earlier life are dropped.
    incarnation: u64,
    /// Length of this member's ticks: its clock runs fast or slow.
    tick: Micros,
    /// Events for the member wait until then.
    paused_until: Micros,
}

pub(crate) struct World {
    config: SimConfig,
    rng: Rng,
    queue: Queue<Event>,
    /// Holds every member's files; removed when the world is dropped.
    _root: TempDir,
    /// `root`, canonical: the members' directories are under it.
    base: PathBuf,
    /// What a power loss would leave of the members' files.
    disk: Arc<Mutex<Disk>>,
    /// Nodes that may run: the initial members and the nodes added since, but not the
    /// retired ones.
    ids: Vec<NodeId>,
    nodes: BTreeMap<NodeId, SimNode>,
    /// Removed members about to be stopped: not added again meanwhile.
    leaving: BTreeSet<NodeId>,
    /// Removed members, stopped for good.
    retired: BTreeSet<NodeId>,
    network: Network,
    partitions: u64,
    storms: u64,
    clients: Vec<Client>,
    stopped: Vec<bool>,
    history: Vec<Op>,
    phase: Phase,
    /// Successful writes when the faults ended.
    writes_at_end_of_faults: u64,
    /// Values the final reads returned, by key.
    final_values: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    converge_deadline: Micros,
    /// Start of the current [`STORM_WINDOW`], and events handled since.
    window: (Micros, u64),
    leaders: BTreeMap<Term, NodeId>,
    violations: Vec<String>,
    stats: Stats,
    fingerprint: u64,
    trace: Vec<String>,
}

impl World {
    pub(crate) fn new(config: SimConfig) -> World {
        let root = temp_root();
        let base = root
            .path()
            .canonicalize()
            .expect("cannot resolve the temporary directory");
        let disk = Disk::register(&base).expect("cannot watch the temporary directory");
        let ids: Vec<NodeId> = (1..=config.nodes).collect();
        let mut rng = Rng::new(config.seed);
        let nodes = ids
            .iter()
            .map(|&id| {
                let node = SimNode {
                    dir: base.join(format!("n{id}")),
                    running: None,
                    incarnation: 0,
                    tick: config.tick,
                    paused_until: 0,
                };
                (id, node)
            })
            .collect();
        let clients = (0..config.clients)
            .map(|id| Client::new(id, *rng.pick(&ids)))
            .collect();
        World {
            network: Network::new(config.network.clone()),
            stopped: vec![false; config.clients],
            config,
            rng,
            queue: Queue::new(),
            _root: root,
            base,
            disk,
            ids,
            nodes,
            leaving: BTreeSet::new(),
            retired: BTreeSet::new(),
            partitions: 0,
            storms: 0,
            clients,
            history: Vec::new(),
            phase: Phase::Faults,
            writes_at_end_of_faults: 0,
            final_values: BTreeMap::new(),
            converge_deadline: 0,
            window: (0, 0),
            leaders: BTreeMap::new(),
            violations: Vec::new(),
            stats: Stats::default(),
            fingerprint: 0xcbf2_9ce4_8422_2325,
            trace: Vec::new(),
        }
    }

    pub(crate) fn run(mut self) -> Report {
        for id in self.ids.clone() {
            self.start_node(id);
        }
        for client in 0..self.clients.len() {
            let delay = self.rng.between(0, 10 * MS);
            self.queue.after(delay, Event::ClientWake(client));
        }
        if self.config.faults.any() {
            let delay = self.fault_interval();
            self.queue.after(delay, Event::Fault);
        }
        self.queue.after(self.config.duration, Event::EndFaults);
        self.queue
            .after(self.config.duration + self.config.settle, Event::Drain);

        while self.phase != Phase::Done && self.violations.is_empty() {
            let Some(event) = self.queue.pop() else {
                self.violation("the event queue ran dry".to_owned());
                break;
            };
            self.stats.events += 1;
            self.record(&event);
            if self.event_storm() {
                break;
            }
            // A panic in a member's code is a failure of this seed, not of the process: the
            // report still carries the trace up to it.
            let handled = panic::catch_unwind(AssertUnwindSafe(|| self.handle(event)));
            if let Err(payload) = handled {
                let message = payload
                    .downcast_ref::<&str>()
                    .map(|s| (*s).to_owned())
                    .or_else(|| payload.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| "a panic".to_owned());
                self.violation(format!("panicked: {message}"));
            }
        }
        self.stats.virtual_time = self.queue.now();
        self.stats.leaders = self.leaders.len();

        let mut failures = Vec::new();
        if self.violations.is_empty() {
            failures = checker::check(&self.history);
            for failure in &failures {
                self.violations.push(match failure {
                    Failure::NotLinearizable { key, ops } => format!(
                        "key {} is not linearizable ({} operations)",
                        String::from_utf8_lossy(key),
                        ops.len()
                    ),
                    Failure::GaveUp { key } => format!(
                        "the checker gave up on key {}",
                        String::from_utf8_lossy(key)
                    ),
                });
            }
        }
        Report {
            config: self.config,
            violations: self.violations,
            failures,
            history: self.history,
            stats: self.stats,
            fingerprint: self.fingerprint,
            trace: self.trace,
        }
    }

    /// Folds the event into the fingerprint, and the trace if one is kept.
    fn record(&mut self, event: &Event) {
        let mut line = String::new();
        let now = self.queue.now();
        let _ = write!(line, "{}.{:06} {event:?}", now / 1_000_000, now % 1_000_000);
        for byte in line.bytes() {
            self.fingerprint = (self.fingerprint ^ u64::from(byte)).wrapping_mul(0x100_0000_01b3);
        }
        if self.config.trace {
            self.trace.push(line);
        }
    }

    /// Whether too many events happened in too little virtual time; reports it if so.
    fn event_storm(&mut self) -> bool {
        let now = self.queue.now();
        if now >= self.window.0 + STORM_WINDOW {
            self.window = (now, 0);
        }
        self.window.1 += 1;
        if self.window.1 <= MAX_EVENTS_PER_WINDOW {
            return false;
        }
        let since = self.window.0;
        self.violation(format!(
            "livelock: {MAX_EVENTS_PER_WINDOW} events between {}.{:06} and {}.{:06}",
            since / 1_000_000,
            since % 1_000_000,
            now / 1_000_000,
            now % 1_000_000
        ));
        true
    }

    fn note(&mut self, text: &str) {
        if self.config.trace {
            let now = self.queue.now();
            self.trace.push(format!(
                "{}.{:06} ** {text}",
                now / 1_000_000,
                now % 1_000_000
            ));
        }
    }

    fn violation(&mut self, text: String) {
        self.note(&format!("VIOLATION: {text}"));
        self.violations.push(text);
    }

    fn handle(&mut self, event: Event) {
        if let Some(id) = event.node() {
            let node = &self.nodes[&id];
            if node.running.is_some() && self.queue.now() < node.paused_until {
                let until = node.paused_until;
                self.queue.at(until, event);
                return;
            }
        }
        match event {
            Event::Tick { node, incarnation } => self.tick(node, incarnation),
            Event::Deliver(message) => self.deliver(message),
            Event::Request {
                node,
                client,
                attempt,
                request,
            } => self.request(node, client, attempt, request),
            Event::Response {
                client,
                attempt,
                response,
            } => {
                let now = self.queue.now();
                let step = self.clients[client].on_response(
                    &mut self.rng,
                    now,
                    &self.ids,
                    attempt,
                    response,
                );
                if let Some((next, done)) = step {
                    self.client_next(client, next, done);
                }
            }
            Event::ClientTimeout { client, attempt } => {
                let now = self.queue.now();
                let step = self.clients[client].on_timeout(&mut self.rng, now, &self.ids, attempt);
                if let Some((next, done)) = step {
                    self.client_next(client, next, done);
                }
            }
            Event::ClientWake(client) => self.wake(client),
            Event::SnapshotDone { node, incarnation } => self.snapshot_done(node, incarnation),
            Event::Fault => self.inject_fault(),
            Event::Restart(node) => self.start_node(node),
            Event::Retire(node) => self.retire(node),
            Event::Heal(partition) => {
                if partition == self.partitions {
                    self.network.partition = Partition::default();
                }
            }
            Event::Calm(storm) => {
                if storm == self.storms {
                    self.network.set_storm(false);
                }
            }
            Event::EndFaults => self.end_faults(),
            Event::Drain => self.drain(),
            Event::CheckConvergence => self.check_convergence(),
        }
    }

    // Members.

    fn node_config(&mut self, id: NodeId) -> NodeConfig {
        let config = if id <= self.config.nodes {
            let members = (1..=self.config.nodes)
                .map(|id| (id, format!("sim-{id}")))
                .collect();
            NodeConfig::new(id, members)
        } else {
            NodeConfig::join(id, format!("sim-{id}"))
        };
        config
            .ticks(self.config.election_ticks, 1)
            .snapshots(self.config.snapshot_entries, self.config.snapshot_keep)
            .sync(!self.config.unsafe_no_sync)
            .seed(self.rng.next_u64())
    }

    fn start_node(&mut self, id: NodeId) {
        if self.nodes[&id].running.is_some() || self.retired.contains(&id) {
            return;
        }
        let config = self.node_config(id);
        let skew = self.config.faults.clock_skew;
        let factor = 1.0 + skew * (2.0 * self.rng.unit() - 1.0);
        let dir = self.nodes[&id].dir.clone();
        let durability = if self.config.unsafe_no_sync {
            Durability::Buffered
        } else {
            Durability::Sync
        };
        let options = Options::default()
            .memtable_size(64 * 1024)
            .table_size(64 * 1024)
            .durability(durability);
        let db = match Db::open(dir.join("kv"), &options) {
            Ok(db) => Arc::new(db),
            Err(err) => {
                return self.violation(format!("node {id} cannot open its database: {err}"));
            }
        };
        let replica = match Replica::open(&config, db, &dir.join("raft")) {
            Ok(replica) => replica,
            Err(err) => return self.violation(format!("node {id} cannot start: {err}")),
        };
        let node = self.nodes.get_mut(&id).expect("known node");
        node.running = Some(Running {
            db: Arc::downgrade(replica.db()),
            replica,
            requests: BTreeMap::new(),
            changes: BTreeMap::new(),
            next_request: 0,
            snapshot: None,
        });
        #[allow(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            clippy::cast_precision_loss
        )]
        let tick = ((self.config.tick as f64) * factor).max(1.0) as Micros;
        node.tick = tick;
        let incarnation = node.incarnation;
        let delay = self.rng.between(0, tick);
        self.queue.after(
            delay,
            Event::Tick {
                node: id,
                incarnation,
            },
        );
        self.note(&format!("node {id} started, tick {tick}us"));
    }

    fn crash(&mut self, id: NodeId) {
        let node = self.nodes.get_mut(&id).expect("known node");
        let Some(running) = node.running.take() else {
            return;
        };
        let dir = node.dir.clone();
        let lose_unsynced = self.config.faults.lose_unsynced;
        // The database's background thread flushes and compacts on its own schedule; a
        // crash waits until it is idle, so what is lost does not depend on how the
        // threads ran and a seed replays the same run.
        let frozen = if lose_unsynced {
            running
                .replica
                .db()
                .wait_for_compactions()
                .map_err(std::io::Error::other)
                .and_then(|()| self.lock_disk().crash(&dir))
        } else {
            Ok(())
        };
        if let Err(err) = frozen {
            self.violation(format!("cannot crash node {id}: {err}"));
        }
        let node = self.nodes.get_mut(&id).expect("known node");
        node.incarnation += 1;
        node.paused_until = 0;
        self.stats.crashes += 1;
        // Clients waiting on it lose their connection.
        for request in running.requests.into_values() {
            self.respond(
                request.client,
                request.attempt,
                Response::Unknown("connection lost".to_owned()),
            );
        }
        // Dropping the replica and the database closes their files, as a process exit
        // would; nothing is synced or saved on the way out, and what the database's
        // background thread still does is not durable.
        let db = running.db;
        drop(running.replica);
        if db.strong_count() > 0 {
            return self.violation(format!("node {id} crashed but its database is still open"));
        }
        if !lose_unsynced {
            return self.note(&format!("node {id} crashed"));
        }
        let incarnation = self.nodes[&id].incarnation;
        let seed = self.config.seed ^ id.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ incarnation;
        let lost = self.lock_disk().power_loss(&dir, seed);
        match lost {
            Ok(lost) => {
                self.stats.files_lost += lost.files;
                self.stats.bytes_lost += lost.bytes;
                self.note(&format!(
                    "node {id} crashed and lost {} files and {} unsynced bytes",
                    lost.files, lost.bytes
                ));
            }
            Err(err) => self.violation(format!("cannot crash node {id}: {err}")),
        }
    }

    fn lock_disk(&self) -> std::sync::MutexGuard<'_, Disk> {
        self.disk.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Runs `f` on member `id` if it is up, then hands its output to the world. Returns
    /// whether the member's latest snapshot changed.
    fn with_replica(
        &mut self,
        id: NodeId,
        f: impl FnOnce(&mut Running) -> Result<(), String>,
    ) -> bool {
        let Some(mut running) = self.nodes.get_mut(&id).and_then(|n| n.running.take()) else {
            return false;
        };
        let snapshot_before = running.replica.status().snapshot;
        let result = f(&mut running).and_then(|()| self.advance(id, &mut running));
        let status = running.replica.status();
        self.nodes.get_mut(&id).expect("known node").running = Some(running);
        if let Err(err) = result {
            self.violation(format!("node {id} failed: {err}"));
            return false;
        }
        if status.role == Role::Leader {
            let leader = *self.leaders.entry(status.term).or_insert(id);
            if leader != id {
                self.violation(format!(
                    "nodes {leader} and {id} were both leaders in term {}",
                    status.term
                ));
            }
        }
        status.snapshot != snapshot_before
    }

    /// Collects what the replica produced: messages, answers and snapshots.
    fn advance(&mut self, id: NodeId, running: &mut Running) -> Result<(), String> {
        let ready = running.replica.advance().map_err(|err| err.to_string())?;
        for message in ready.messages {
            self.stats.messages_sent += 1;
            for delay in self.network.send(&mut self.rng, message.from, message.to) {
                self.queue.after(delay, Event::Deliver(message.clone()));
            }
        }
        for (id, outcome) in ready.outcomes {
            if let Some(change) = running.changes.remove(&id) {
                self.note(&format!("membership change {change:?}: {outcome:?}"));
                match (outcome, change) {
                    (Ok(()), MembershipChange::Add { .. }) => self.stats.members_added += 1,
                    (Ok(()), MembershipChange::Remove { id }) => {
                        self.stats.members_removed += 1;
                        // Its operator shuts it down a little later.
                        self.leaving.insert(id);
                        let delay = self.rng.between(MS, 100 * MS);
                        self.queue.after(delay, Event::Retire(id));
                    }
                    (Err(_), _) => {}
                }
                continue;
            }
            let Some(request) = running.requests.remove(&id) else {
                continue;
            };
            let response = match (outcome, &request.request) {
                (Ok(()), Request::Get(key)) => {
                    let value = running
                        .replica
                        .db()
                        .get(key)
                        .map_err(|err| err.to_string())?;
                    Response::Value(value)
                }
                (Ok(()), _) => Response::Ok,
                (Err(ClusterError::NotLeader(leader)), _) => Response::NotLeader(leader),
                (Err(ClusterError::Mismatch(current)), _) => Response::Mismatch(current),
                (Err(err), _) => Response::Unknown(err.to_string()),
            };
            self.respond(request.client, request.attempt, response);
        }
        if let Some(job) = ready.snapshot {
            // Written at once, but adopted later, as if a background thread took a while.
            running.snapshot = Some(job.run());
            self.stats.snapshots_taken += 1;
            let incarnation = self.nodes[&id].incarnation;
            let delay = self.rng.between(MS, 50 * MS);
            self.queue.after(
                delay,
                Event::SnapshotDone {
                    node: id,
                    incarnation,
                },
            );
        }
        Ok(())
    }

    fn tick(&mut self, id: NodeId, incarnation: u64) {
        let node = &self.nodes[&id];
        if node.incarnation != incarnation || node.running.is_none() {
            return;
        }
        let tick = node.tick;
        self.queue.after(
            tick,
            Event::Tick {
                node: id,
                incarnation,
            },
        );
        self.with_replica(id, |running| {
            running.replica.tick().map_err(|err| err.to_string())
        });
    }

    fn deliver(&mut self, message: Message) {
        if !self.network.arrives(message.from, message.to) {
            return;
        }
        self.stats.messages_delivered += 1;
        let to = message.to;
        if matches!(message.body, Body::Snapshot { .. }) {
            self.stats.snapshot_chunks += 1;
        }
        let installed = self.with_replica(to, |running| {
            running.replica.step(message).map_err(|err| err.to_string())
        });
        if installed {
            self.stats.snapshots_installed += 1;
        }
    }

    fn request(&mut self, id: NodeId, client: usize, attempt: u64, request: Request) {
        if self.nodes[&id].running.is_none() {
            return self.respond(client, attempt, Response::Refused);
        }
        if self.config.unsafe_local_reads
            && let Request::Get(key) = &request
        {
            let running = self.nodes[&id].running.as_ref().expect("checked above");
            match running.replica.db().get(key) {
                Ok(value) => self.respond(client, attempt, Response::Value(value)),
                Err(err) => self.violation(format!("node {id} cannot read: {err}")),
            }
            return;
        }
        self.with_replica(id, |running| {
            let request_id = running.next_request;
            running.next_request += 1;
            match &request {
                Request::Get(_) => running.replica.read(request_id),
                Request::Put(key, value) => {
                    let command = Command::Put { key, value }.encode();
                    let proposed = running.replica.propose(vec![(request_id, command)]);
                    proposed.map_err(|err| err.to_string())?;
                }
                Request::Delete(key) => {
                    let command = Command::Delete { key }.encode();
                    let proposed = running.replica.propose(vec![(request_id, command)]);
                    proposed.map_err(|err| err.to_string())?;
                }
                Request::Cas(key, expected, value) => {
                    let command = Command::CompareAndSet {
                        key,
                        expected: expected.as_deref(),
                        value: value.as_deref(),
                    }
                    .encode();
                    let proposed = running.replica.propose(vec![(request_id, command)]);
                    proposed.map_err(|err| err.to_string())?;
                }
            }
            running.requests.insert(
                request_id,
                InFlight {
                    client,
                    attempt,
                    request,
                },
            );
            Ok(())
        });
    }

    fn snapshot_done(&mut self, id: NodeId, incarnation: u64) {
        if self.nodes[&id].incarnation != incarnation {
            return;
        }
        self.with_replica(id, |running| {
            let outcome = running.snapshot.take().expect("a snapshot was written");
            running
                .replica
                .finish_snapshot(outcome)
                .map_err(|err| err.to_string())
        });
    }

    fn leader(&self) -> Option<NodeId> {
        self.nodes
            .iter()
            .filter_map(|(&id, node)| Some((id, node.running.as_ref()?.replica.status())))
            .filter(|(_, status)| status.role == Role::Leader)
            .max_by_key(|(_, status)| status.term)
            .map(|(id, _)| id)
    }

    // Clients.

    fn respond(&mut self, client: usize, attempt: u64, response: Response) {
        let delay = self.rng.between(100, 2 * MS);
        self.queue.after(
            delay,
            Event::Response {
                client,
                attempt,
                response,
            },
        );
    }

    fn wake(&mut self, client: usize) {
        if self.stopped[client] {
            return;
        }
        match self.phase {
            Phase::Draining => {
                self.stopped[client] = true;
                if self.stopped.iter().all(|&stopped| stopped) {
                    self.start_final_reads();
                }
                return;
            }
            Phase::FinalReads if self.clients[client].script.is_empty() => {
                self.stopped[client] = true;
                self.phase = Phase::Converging;
                self.converge_deadline = self.queue.now() + CONVERGE_TIMEOUT;
                self.queue.after(0, Event::CheckConvergence);
                return;
            }
            _ => {}
        }
        let now = self.queue.now();
        let next = self.clients[client].start(&mut self.rng, now, self.config.keys);
        self.client_next(client, next, None);
    }

    fn client_next(&mut self, client: usize, next: Next, done: Option<Done>) {
        if let Some(done) = done {
            self.finish_op(done);
        }
        match next {
            Next::Send {
                node,
                delay,
                attempt,
                request,
            } => {
                let delay = delay + self.rng.between(100, 2 * MS);
                self.queue.after(
                    delay,
                    Event::Request {
                        node,
                        client,
                        attempt,
                        request,
                    },
                );
                self.queue.after(
                    delay + ATTEMPT_TIMEOUT,
                    Event::ClientTimeout { client, attempt },
                );
            }
            Next::Wake(delay) => self.queue.after(delay, Event::ClientWake(client)),
        }
    }

    fn finish_op(&mut self, done: Done) {
        match done.ending {
            Ending::Ok => self.stats.ops_ok += 1,
            Ending::Failed => self.stats.ops_failed += 1,
            Ending::Unknown => self.stats.ops_unknown += 1,
        }
        if self.phase == Phase::FinalReads {
            match &done.op {
                Some(Op {
                    action: crate::history::Action::Get(value),
                    key,
                    ..
                }) => {
                    self.final_values.insert(key.clone(), value.clone());
                }
                _ => self.violation("a final read could not complete".to_owned()),
            }
        }
        if let Some(op) = done.op {
            let wrote = !matches!(
                op.action,
                crate::history::Action::Get(_)
                    | crate::history::Action::Cas {
                        result: crate::history::CasResult::Mismatch(_),
                        ..
                    }
            );
            if op.end.is_some() && wrote {
                self.stats.writes_ok += 1;
            }
            self.history.push(op);
        }
    }

    // Faults.

    fn fault_interval(&mut self) -> Micros {
        self.rng.between(0, 2 * self.config.faults.interval)
    }

    fn inject_fault(&mut self) {
        if self.phase != Phase::Faults {
            return;
        }
        let delay = self.fault_interval();
        self.queue.after(delay, Event::Fault);
        let up: Vec<NodeId> = self
            .ids
            .iter()
            .copied()
            .filter(|id| self.nodes[id].running.is_some())
            .collect();
        let leader = self.leader();
        let Some(fault) =
            faults::choose(&mut self.rng, &self.config.faults, &self.ids, &up, leader)
        else {
            return;
        };
        let duration = self.rng.between(100 * MS, self.config.faults.max_duration);
        self.note(&format!("fault: {fault:?}"));
        match fault {
            Fault::Crash(id) => {
                self.crash(id);
                self.queue.after(duration, Event::Restart(id));
            }
            Fault::Partition(partition) => {
                self.stats.partitions += 1;
                self.partitions += 1;
                self.note(&format!("partition: {partition}"));
                self.network.partition = partition;
                self.queue.after(duration, Event::Heal(self.partitions));
            }
            Fault::Pause(id, pause) => {
                self.stats.pauses += 1;
                let until = self.queue.now() + pause;
                let node = self.nodes.get_mut(&id).expect("known node");
                node.paused_until = node.paused_until.max(until);
            }
            Fault::Storm => {
                self.stats.storms += 1;
                self.storms += 1;
                self.network.set_storm(true);
                self.queue.after(duration, Event::Calm(self.storms));
            }
            Fault::Membership => self.change_membership(),
        }
    }

    /// Asks the leader to add or remove a member.
    fn change_membership(&mut self) {
        let Some(leader) = self.leader() else {
            return;
        };
        let members = self.members_of(leader);
        let size = members.len() as u64;
        let grow = size <= 3 || (size < self.config.nodes + 2 && self.rng.chance(0.5));
        let change = if grow {
            // A joiner that was never added, or a new node.
            let waiting: Vec<NodeId> = self
                .ids
                .iter()
                .copied()
                .filter(|id| !members.contains_key(id) && !self.leaving.contains(id))
                .collect();
            let id = if let Some(&id) = waiting.first() {
                id
            } else {
                let id = self
                    .ids
                    .iter()
                    .chain(&self.retired)
                    .max()
                    .copied()
                    .unwrap_or(0)
                    + 1;
                if id > self.config.nodes + MAX_EXTRA_NODES {
                    return;
                }
                self.add_node(id);
                id
            };
            MembershipChange::Add {
                id,
                label: format!("sim-{id}"),
            }
        } else {
            let others: Vec<NodeId> = members.keys().copied().filter(|&id| id != leader).collect();
            let id = if self.rng.chance(0.3) {
                leader
            } else {
                *self.rng.pick(&others)
            };
            MembershipChange::Remove { id }
        };
        self.note(&format!("node {leader} proposes {change:?}"));
        self.with_replica(leader, |running| {
            let request = running.next_request;
            running.next_request += 1;
            running
                .replica
                .change_membership(request, change.clone())
                .map_err(|err| err.to_string())?;
            running.changes.insert(request, change);
            Ok(())
        });
    }

    /// The membership as member `id` sees it.
    fn members_of(&self, id: NodeId) -> Membership {
        self.nodes[&id]
            .running
            .as_ref()
            .map(|running| running.replica.members().clone())
            .unwrap_or_default()
    }

    /// Starts a new node that waits to join.
    fn add_node(&mut self, id: NodeId) {
        let node = SimNode {
            dir: self.base.join(format!("n{id}")),
            running: None,
            incarnation: 0,
            tick: self.config.tick,
            paused_until: 0,
        };
        self.nodes.insert(id, node);
        self.ids.push(id);
        self.start_node(id);
    }

    /// Stops removed member `id` for good, once the leader confirms it is not a member:
    /// a change reported late may have been followed by one that added it back.
    fn retire(&mut self, id: NodeId) {
        let Some(leader) = self.leader() else {
            self.queue.after(50 * MS, Event::Retire(id));
            return;
        };
        self.leaving.remove(&id);
        if self.members_of(leader).contains_key(&id) {
            self.note(&format!("node {id} is a member again: not retired"));
            return;
        }
        self.retired.insert(id);
        self.ids.retain(|&other| other != id);
        let node = self.nodes.get_mut(&id).expect("known node");
        node.incarnation += 1;
        let Some(running) = node.running.take() else {
            return;
        };
        for request in running.requests.into_values() {
            self.respond(
                request.client,
                request.attempt,
                Response::Unknown("connection lost".to_owned()),
            );
        }
        drop(running.replica);
        self.note(&format!("node {id} retired"));
    }

    // The end of the run.

    fn end_faults(&mut self) {
        self.phase = Phase::Settling;
        self.network.partition = Partition::default();
        self.network.set_storm(false);
        for id in self.ids.clone() {
            self.start_node(id);
        }
        self.writes_at_end_of_faults = self.stats.writes_ok;
        self.note("faults over");
    }

    fn drain(&mut self) {
        if self.stats.writes_ok == self.writes_at_end_of_faults && self.config.clients > 0 {
            let seconds = self.config.settle / 1_000_000;
            self.violation(format!(
                "no write succeeded in the {seconds} s after the faults ended"
            ));
            return;
        }
        self.phase = Phase::Draining;
        if self.config.clients == 0 {
            self.start_final_reads();
        }
    }

    fn start_final_reads(&mut self) {
        self.phase = Phase::FinalReads;
        if self.clients.is_empty() {
            self.clients.push(Client::new(0, self.ids[0]));
            self.stopped.push(false);
        }
        let script: VecDeque<Request> = (0..self.config.keys)
            .map(|key| Request::Get(format!("k{key}").into_bytes()))
            .collect();
        self.clients[0].script = script;
        self.stopped[0] = false;
        self.queue.after(0, Event::ClientWake(0));
    }

    fn check_convergence(&mut self) {
        // Nodes outside the leader's membership, never added or removed, are left alone,
        // and so are members stopped for good after a removal that was later undone.
        let members = self.leader().map(|leader| {
            let mut members = self.members_of(leader);
            members.retain(|id, _| !self.retired.contains(id));
            members
        });
        let statuses: Vec<_> = self
            .nodes
            .iter()
            .filter(|(id, _)| {
                members
                    .as_ref()
                    .is_some_and(|members| members.contains_key(id))
            })
            .filter_map(|(_, node)| node.running.as_ref().map(|r| r.replica.status()))
            .collect();
        let commit = statuses.iter().map(|s| s.commit).max().unwrap_or(0);
        let caught_up = members
            .as_ref()
            .is_some_and(|members| statuses.len() == members.len())
            && statuses
                .iter()
                .all(|s| s.applied == commit && s.commit == commit);
        if caught_up {
            match self.compare_data() {
                Ok(()) => {
                    self.phase = Phase::Done;
                    return;
                }
                Err(err) if self.queue.now() >= self.converge_deadline => {
                    return self.violation(err);
                }
                Err(_) => {}
            }
        } else if self.queue.now() >= self.converge_deadline {
            let applied: Vec<String> = statuses
                .iter()
                .map(|s| format!("{:?} applied {} of {}", s.role, s.applied, s.commit))
                .collect();
            return self.violation(format!("members did not catch up: {}", applied.join(", ")));
        }
        self.queue.after(100 * MS, Event::CheckConvergence);
    }

    /// Checks that every member holds the same data, and the values the final reads
    /// returned.
    fn compare_data(&self) -> Result<(), String> {
        let mut members = self
            .leader()
            .map(|leader| self.members_of(leader))
            .ok_or("no leader")?;
        members.retain(|id, _| !self.retired.contains(id));
        let mut contents = Vec::new();
        for (&id, node) in self.nodes.iter().filter(|(id, _)| members.contains_key(id)) {
            let running = node.running.as_ref().ok_or(format!("node {id} is down"))?;
            let snapshot = running.replica.db().snapshot().map_err(|e| e.to_string())?;
            let data: Result<Vec<_>, _> = snapshot.collect();
            contents.push((id, data.map_err(|e| e.to_string())?));
        }
        let (first, expected) = &contents[0];
        for (id, data) in &contents[1..] {
            if data != expected {
                return Err(format!("nodes {first} and {id} hold different data"));
            }
        }
        for (key, value) in &self.final_values {
            let held = expected
                .iter()
                .find(|(k, _)| k == key)
                .map(|(_, v)| v.clone());
            if held != *value {
                return Err(format!(
                    "key {} holds {:?} but the final read returned {:?}",
                    String::from_utf8_lossy(key),
                    held.map(|v| String::from_utf8_lossy(&v).into_owned()),
                    value
                        .as_ref()
                        .map(|v| String::from_utf8_lossy(v).into_owned()),
                ));
            }
        }
        Ok(())
    }
}

/// A directory for the members' files: in memory under `/dev/shm` when there is one, so
/// syncs cost nothing, and in the system's temporary directory otherwise.
fn temp_root() -> TempDir {
    let shm = std::path::Path::new("/dev/shm");
    let builder = || {
        let mut builder = tempfile::Builder::new();
        builder.prefix("strata-sim-");
        builder
    };
    if std::env::var_os("TMPDIR").is_none()
        && shm.is_dir()
        && let Ok(dir) = builder().tempdir_in(shm)
    {
        return dir;
    }
    builder()
        .tempdir()
        .expect("cannot create a temporary directory")
}
