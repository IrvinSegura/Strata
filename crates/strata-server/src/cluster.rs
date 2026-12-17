//! A cluster member: a [`Replica`] hosted on a thread, with a real clock and TCP
//! connections to its peers.
//!
//! A dedicated thread drives the replica: it ticks it, feeds it messages from peers,
//! proposes client writes in batches (one log sync per batch), sends its messages to the
//! peer connections and writes snapshots on a background thread. Connection tasks talk
//! to it through a channel and wait on a oneshot for the outcome. See [`crate::replica`]
//! for what the replica guarantees.
//!
//! Connections to peers are opened when the node first sends to them, at the address in
//! the membership or, for a node that has just joined and does not know the membership
//! yet, the one a peer announced when it dialed in. They are closed when a membership
//! change removes the peer.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::mpsc as std_mpsc;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use ring::hmac;
use strata_raft::{Index, Membership, MembershipChange, Message, NodeId, Role, Term};
use strata_storage::Db;
use tokio::sync::{mpsc, oneshot, watch};
use tokio_rustls::rustls::ClientConfig;
use tracing::{error, warn};

use crate::peer::{self, PeerSettings};
use crate::replica::{
    ClusterError, Outcome, Ready, Replica, ReplicaError, RequestId, SnapshotJob, SnapshotOutcome,
};
use crate::snapshot;

/// Messages queued for one peer before newer ones are dropped.
const PEER_QUEUE: usize = 1024;
/// Inputs handled per loop iteration, so ticks are not starved under load.
const MAX_BATCH: usize = 1024;

/// Settings for a cluster member.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct NodeConfig {
    /// This node's id: its key in `members`.
    pub id: NodeId,
    /// Every member of the cluster, this node included, and the address (`host:port`)
    /// it serves both clients and peers on. Used only when the node starts for the first
    /// time: then the membership lives in the Raft log. Empty for a node that joins an
    /// existing cluster, which learns the membership from the leader once added.
    pub members: BTreeMap<NodeId, String>,
    /// Where the other members reach this node, sent to the peers it dials. Defaults to
    /// its entry in `members`.
    pub advertise: String,
    /// The secret every member proves it knows when it connects to another. Defaults to
    /// none, which still keeps apart clusters started with different secrets.
    pub cluster_secret: Vec<u8>,
    /// TLS settings for dialing peers, required when they serve TLS: they share the
    /// clients' port. Defaults to none.
    pub tls: Option<Arc<ClientConfig>>,
    /// Length of a Raft tick. Defaults to 100 ms.
    pub tick: Duration,
    /// Ticks without a leader before an election: the timeout is drawn between this and
    /// twice this. Defaults to 10.
    pub election_ticks: u32,
    /// Ticks between a leader's heartbeats. Defaults to 1.
    pub heartbeat_ticks: u32,
    /// Whether every log append is synced to disk. Without it, a power loss on a majority
    /// can lose acknowledged writes. Defaults to true.
    pub sync: bool,
    /// Entries applied between two snapshots of the database. Defaults to 100 000.
    pub snapshot_entries: u64,
    /// Entries kept in the log before a snapshot's index when it compacts the log.
    /// Defaults to 10 000.
    pub snapshot_keep: u64,
    /// Seeds the randomized election timeouts. Defaults to one drawn from the system
    /// clock; a simulation sets it to make runs reproducible.
    pub seed: Option<u64>,
}

impl NodeConfig {
    /// Default settings for node `id` of a cluster made of `members`.
    pub fn new(id: NodeId, members: BTreeMap<NodeId, String>) -> NodeConfig {
        NodeConfig {
            id,
            advertise: members.get(&id).cloned().unwrap_or_default(),
            members,
            cluster_secret: Vec::new(),
            tls: None,
            tick: Duration::from_millis(100),
            election_ticks: 10,
            heartbeat_ticks: 1,
            sync: true,
            snapshot_entries: 100_000,
            snapshot_keep: 10_000,
            seed: None,
        }
    }

    /// Default settings for node `id` that joins an existing cluster, reachable at
    /// `advertise`. It waits, without campaigning, until the leader adds it.
    pub fn join(id: NodeId, advertise: impl Into<String>) -> NodeConfig {
        NodeConfig::new(id, BTreeMap::new()).advertise(advertise)
    }

    /// Sets [`NodeConfig::advertise`].
    #[must_use]
    pub fn advertise(mut self, addr: impl Into<String>) -> Self {
        self.advertise = addr.into();
        self
    }

    /// Sets [`NodeConfig::cluster_secret`].
    #[must_use]
    pub fn cluster_secret(mut self, secret: impl Into<Vec<u8>>) -> Self {
        self.cluster_secret = secret.into();
        self
    }

    /// Sets [`NodeConfig::tls`].
    #[must_use]
    pub fn tls(mut self, config: Arc<ClientConfig>) -> Self {
        self.tls = Some(config);
        self
    }

    /// Sets [`NodeConfig::tick`].
    #[must_use]
    pub fn tick(mut self, tick: Duration) -> Self {
        self.tick = tick;
        self
    }

    /// Sets [`NodeConfig::election_ticks`] and [`NodeConfig::heartbeat_ticks`].
    #[must_use]
    pub fn ticks(mut self, election: u32, heartbeat: u32) -> Self {
        self.election_ticks = election;
        self.heartbeat_ticks = heartbeat;
        self
    }

    /// Sets [`NodeConfig::sync`].
    #[must_use]
    pub fn sync(mut self, sync: bool) -> Self {
        self.sync = sync;
        self
    }

    /// Sets [`NodeConfig::snapshot_entries`] (at least 1) and
    /// [`NodeConfig::snapshot_keep`].
    #[must_use]
    pub fn snapshots(mut self, every: u64, keep: u64) -> Self {
        self.snapshot_entries = every.max(1);
        self.snapshot_keep = keep;
        self
    }

    /// Sets [`NodeConfig::seed`].
    #[must_use]
    pub fn seed(mut self, seed: u64) -> Self {
        self.seed = Some(seed);
        self
    }
}

/// A node's state, for monitoring.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct NodeStatus {
    /// What the node is.
    pub role: Role,
    /// Its current term.
    pub term: Term,
    /// The leader it knows of.
    pub leader: Option<NodeId>,
    /// The highest entry it knows to be committed.
    pub commit: Index,
    /// The highest entry applied to its database.
    pub applied: Index,
    /// Its last log entry.
    pub last_index: Index,
    /// The last entry covered by its latest snapshot, or 0.
    pub snapshot: Index,
    /// The members of the cluster as it sees them, with their addresses. Empty for a
    /// node that joined and has not heard from the leader yet.
    pub members: Membership,
    /// Why the node stopped, if it failed. A failed node answers every request with an
    /// `Unavailable` error until it is restarted.
    pub failure: Option<String>,
}

type Reply = oneshot::Sender<Outcome>;

enum Input {
    Message(Message),
    Write {
        command: Vec<u8>,
        reply: Reply,
    },
    Read {
        reply: Reply,
    },
    Change {
        change: MembershipChange,
        reply: Reply,
    },
    Stop,
}

/// Addresses peers announced when they dialed in.
type Learned = Arc<Mutex<HashMap<NodeId, String>>>;

/// A running cluster member. Serve it with [`serve_node`](crate::serve_node).
#[derive(Debug)]
pub struct Node {
    id: NodeId,
    #[allow(clippy::struct_field_names)]
    peer_key: hmac::Key,
    learned: Learned,
    db: Arc<Db>,
    inbox: std_mpsc::Sender<Input>,
    status: watch::Receiver<NodeStatus>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

/// Why a node could not start.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StartError {
    /// The Raft log could not be opened, or the configuration is invalid.
    #[error(transparent)]
    Raft(#[from] strata_raft::Error),
    /// The driver thread could not be started.
    #[error("cannot start the Raft thread: {0}")]
    Thread(#[from] std::io::Error),
    /// The latest snapshot could not be loaded into the database.
    #[error("cannot load the Raft snapshot into the database: {0}")]
    Snapshot(#[source] snapshot::Error),
    /// A setting is invalid.
    #[error("{0}")]
    Config(String),
    /// The database could not be read.
    #[error("cannot read the database: {0}")]
    Db(#[source] strata_storage::Error),
}

impl Node {
    /// Opens the Raft log in `raft_dir` and starts the node, replicating into `db`. Must
    /// be called from within a Tokio runtime, which runs the connections to peers.
    ///
    /// # Errors
    ///
    /// [`StartError`] if the configuration is invalid or the log cannot be opened.
    ///
    /// # Panics
    ///
    /// If called outside a Tokio runtime.
    pub fn start(
        config: NodeConfig,
        db: Arc<Db>,
        raft_dir: &Path,
    ) -> Result<Arc<Node>, StartError> {
        if config.advertise.len() > strata_raft::MAX_LABEL_LEN {
            return Err(StartError::Config(format!(
                "the advertised address is longer than {} bytes",
                strata_raft::MAX_LABEL_LEN
            )));
        }
        let runtime = tokio::runtime::Handle::current();
        let replica = Replica::open(&config, Arc::clone(&db), raft_dir)?;
        let learned = Learned::default();
        let peer_key = peer::key(&config.cluster_secret);
        let settings = Arc::new(PeerSettings {
            id: config.id,
            advertise: config.advertise,
            key: peer_key.clone(),
            tls: config.tls,
        });

        let (status_send, status) = watch::channel(replica.status());
        let (inbox, inputs) = std_mpsc::channel();
        let (snapshot_done, snapshots) = std_mpsc::channel();
        let driver = Driver {
            members: replica.members().clone(),
            replica,
            peers: BTreeMap::new(),
            settings,
            learned: Arc::clone(&learned),
            runtime,
            status: status_send,
            replies: HashMap::new(),
            next_request: 0,
            snapshot_task: None,
            snapshot_done,
            snapshots,
        };
        let tick = config.tick;
        let thread = std::thread::Builder::new()
            .name(format!("strata-raft-{}", config.id))
            .spawn(move || driver.run(&inputs, tick))?;
        Ok(Arc::new(Node {
            id: config.id,
            peer_key,
            learned,
            db,
            inbox,
            status,
            thread: Mutex::new(Some(thread)),
        }))
    }
    /// This node's id.
    pub fn id(&self) -> NodeId {
        self.id
    }

    /// The database the node replicates into.
    pub fn db(&self) -> &Arc<Db> {
        &self.db
    }

    /// The node's current state.
    pub fn status(&self) -> NodeStatus {
        self.status.borrow().clone()
    }

    /// A receiver that sees every change of the node's state.
    pub fn subscribe(&self) -> watch::Receiver<NodeStatus> {
        self.status.clone()
    }

    /// The address of member `id`, or of a peer that announced it when it dialed in.
    pub fn address(&self, id: NodeId) -> Option<String> {
        let known = self.status.borrow().members.get(&id).cloned();
        known
            .filter(|addr| !addr.is_empty())
            .or_else(|| lock(&self.learned).get(&id).cloned())
    }

    /// The members of the cluster as this node sees them, with their addresses.
    pub fn members(&self) -> Membership {
        self.status.borrow().members.clone()
    }

    /// Adds or removes a member, and returns once the change is committed and applied
    /// here. Only the leader takes changes, one at a time.
    ///
    /// # Errors
    ///
    /// [`ClusterError::NotLeader`] on another member, [`ClusterError::Busy`] while
    /// another change is in progress, [`ClusterError::Invalid`] for a change that does
    /// not apply to the members, and the errors of a write.
    pub async fn change_membership(&self, change: MembershipChange) -> Result<(), ClusterError> {
        let (reply, outcome) = oneshot::channel();
        self.call(Input::Change { change, reply }, outcome).await
    }

    /// Stops the node: pending requests fail, the applied index is saved, and the call
    /// returns once the Raft thread has exited. Further calls do nothing.
    pub fn stop(&self) {
        let thread = self
            .thread
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(thread) = thread {
            let _ = self.inbox.send(Input::Stop);
            if thread.join().is_err() {
                error!("the Raft thread panicked");
            }
        }
    }

    /// Whether node `id` may send Raft messages here: a member, or anyone while this
    /// node is not a member itself, since it then waits to hear from a leader it may not
    /// know yet.
    pub(crate) fn is_peer(&self, id: NodeId) -> bool {
        let status = self.status.borrow();
        id != self.id
            && id != 0
            && (status.members.contains_key(&id) || !status.members.contains_key(&self.id))
    }

    pub(crate) fn peer_key(&self) -> &hmac::Key {
        &self.peer_key
    }

    /// Remembers where peer `id` said it can be reached.
    pub(crate) fn learn_address(&self, id: NodeId, addr: String) {
        if !addr.is_empty() {
            lock(&self.learned).insert(id, addr);
        }
    }

    /// Hands a message from a peer to the Raft thread.
    pub(crate) fn deliver(&self, message: Message) {
        let _ = self.inbox.send(Input::Message(message));
    }

    /// Replicates `command` and returns once it is applied here.
    pub(crate) async fn write(&self, command: Vec<u8>) -> Result<(), ClusterError> {
        let (reply, outcome) = oneshot::channel();
        self.call(Input::Write { command, reply }, outcome).await
    }

    /// Returns once this node may serve a linearizable read from its database.
    pub(crate) async fn read_barrier(&self) -> Result<(), ClusterError> {
        let (reply, outcome) = oneshot::channel();
        self.call(Input::Read { reply }, outcome).await
    }

    async fn call(
        &self,
        input: Input,
        outcome: oneshot::Receiver<Result<(), ClusterError>>,
    ) -> Result<(), ClusterError> {
        if self.inbox.send(input).is_err() {
            return Err(self.stopped());
        }
        outcome.await.unwrap_or_else(|_| Err(self.stopped()))
    }

    fn stopped(&self) -> ClusterError {
        let failure = self.status.borrow().failure.clone();
        ClusterError::Stopped(failure.unwrap_or_else(|| "the node is stopping".to_owned()))
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl Drop for Node {
    fn drop(&mut self) {
        self.stop();
    }
}

struct SnapshotTask {
    thread: JoinHandle<()>,
    cancel: Arc<std::sync::atomic::AtomicBool>,
}

struct Driver {
    replica: Replica,
    /// The queue of each peer connection, and the address it dials.
    peers: BTreeMap<NodeId, (String, mpsc::Sender<Message>)>,
    /// The membership when the peer connections were last pruned.
    members: Membership,
    settings: Arc<PeerSettings>,
    learned: Learned,
    runtime: tokio::runtime::Handle,
    status: watch::Sender<NodeStatus>,
    /// Requests handed to the replica, waiting for their outcome.
    replies: HashMap<RequestId, Reply>,
    next_request: RequestId,
    snapshot_task: Option<SnapshotTask>,
    snapshot_done: std_mpsc::Sender<SnapshotOutcome>,
    snapshots: std_mpsc::Receiver<SnapshotOutcome>,
}

impl Driver {
    fn run(mut self, inputs: &std_mpsc::Receiver<Input>, tick: Duration) {
        let failure = match self.run_loop(inputs, tick) {
            Ok(()) => None,
            Err(err) => {
                error!(%err, "Raft node failed; restart it to recover");
                Some(err.to_string())
            }
        };
        let message = failure
            .clone()
            .unwrap_or_else(|| "the node is stopping".to_owned());
        let outcomes = self.replica.fail_pending(&ClusterError::Stopped(message));
        // The whole state, not only the failure: a failed iteration may have applied
        // writes it answers now, and was never published.
        let mut status = self.replica.status();
        status.failure.clone_from(&failure);
        self.status.send_replace(status);
        self.resolve(outcomes);
        if let Some(task) = self.snapshot_task.take() {
            task.cancel.store(true, Ordering::Relaxed);
            let _ = task.thread.join();
        }
        if failure.is_none()
            && let Err(err) = self.replica.close()
        {
            warn!(%err, "could not save the applied index on stop");
        }
    }

    fn run_loop(
        &mut self,
        inputs: &std_mpsc::Receiver<Input>,
        tick: Duration,
    ) -> Result<(), ReplicaError> {
        let mut next_tick = Instant::now() + tick;
        loop {
            let wait = next_tick.saturating_duration_since(Instant::now());
            let first = match inputs.recv_timeout(wait) {
                Ok(input) => Some(input),
                Err(std_mpsc::RecvTimeoutError::Timeout) => None,
                Err(std_mpsc::RecvTimeoutError::Disconnected) => return Ok(()),
            };
            let mut writes = Vec::new();
            let mut stop = false;
            let batch = first
                .into_iter()
                .chain(std::iter::from_fn(|| inputs.try_recv().ok()))
                .take(MAX_BATCH);
            for input in batch {
                match input {
                    Input::Message(message) => self.replica.step(message)?,
                    Input::Write { command, reply } => {
                        writes.push((self.register(reply), command));
                    }
                    Input::Read { reply } => {
                        let id = self.register(reply);
                        self.replica.read(id);
                    }
                    Input::Change { change, reply } => {
                        let id = self.register(reply);
                        self.replica.change_membership(id, change)?;
                    }
                    Input::Stop => stop = true,
                }
            }
            self.replica.propose(writes)?;
            if let Ok(outcome) = self.snapshots.try_recv() {
                if let Some(task) = self.snapshot_task.take() {
                    let _ = task.thread.join();
                }
                self.replica.finish_snapshot(outcome)?;
            }
            let now = Instant::now();
            if now >= next_tick {
                self.replica.tick()?;
                next_tick += tick;
                if next_tick < now {
                    next_tick = now + tick;
                }
            }
            let ready = self.replica.advance()?;
            self.dispatch(ready)?;
            if stop {
                return Ok(());
            }
        }
    }

    fn register(&mut self, reply: Reply) -> RequestId {
        let id = self.next_request;
        self.next_request += 1;
        self.replies.insert(id, reply);
        id
    }

    fn resolve(&mut self, outcomes: Vec<(RequestId, Outcome)>) {
        for (id, outcome) in outcomes {
            if let Some(reply) = self.replies.remove(&id) {
                let _ = reply.send(outcome);
            }
        }
    }

    fn dispatch(&mut self, ready: Ready) -> Result<(), ReplicaError> {
        for message in ready.messages {
            if let Some(queue) = self.queue(message.to) {
                // A full queue means the peer is slow or gone; Raft resends what matters.
                let _ = queue.try_send(message);
            }
        }
        if *self.replica.members() != self.members {
            self.members = self.replica.members().clone();
            // Closes the connections to removed members; others reopen when needed.
            let members = &self.members;
            self.peers.retain(|id, _| members.contains_key(id));
        }
        // Published before the replies, so a client that sees its request finished also
        // sees the state that finished it.
        self.publish_status();
        self.resolve(ready.outcomes);
        if let Some(job) = ready.snapshot {
            self.spawn_snapshot(job)?;
        }
        Ok(())
    }

    fn publish_status(&self) {
        let status = self.replica.status();
        self.status.send_if_modified(|current| {
            if *current == status {
                false
            } else {
                *current = status;
                true
            }
        });
    }

    /// The queue of the connection to `peer`, opened if needed. `None` if its address is
    /// unknown.
    fn queue(&mut self, peer: NodeId) -> Option<&mpsc::Sender<Message>> {
        let addr = self
            .replica
            .members()
            .get(&peer)
            .filter(|addr| !addr.is_empty())
            .cloned()
            .or_else(|| lock(&self.learned).get(&peer).cloned())?;
        let reopen = match self.peers.get(&peer) {
            Some((current, queue)) => *current != addr || queue.is_closed(),
            None => true,
        };
        if reopen {
            let (sender, queue) = mpsc::channel(PEER_QUEUE);
            self.runtime.spawn(peer::run_outbound(
                Arc::clone(&self.settings),
                peer,
                addr.clone(),
                queue,
            ));
            self.peers.insert(peer, (addr, sender));
        }
        self.peers.get(&peer).map(|(_, queue)| queue)
    }

    /// Writes a snapshot on a background thread.
    fn spawn_snapshot(&mut self, job: SnapshotJob) -> Result<(), ReplicaError> {
        let cancel = job.cancel_flag();
        let done = self.snapshot_done.clone();
        let spawned = std::thread::Builder::new()
            .name("strata-snapshot".to_owned())
            .spawn(move || {
                let _ = done.send(job.run());
            });
        match spawned {
            Ok(thread) => {
                self.snapshot_task = Some(SnapshotTask { thread, cancel });
                Ok(())
            }
            Err(err) => self
                .replica
                .finish_snapshot(SnapshotOutcome::failed(format!(
                    "cannot start the snapshot thread: {err}"
                ))),
        }
    }
}
