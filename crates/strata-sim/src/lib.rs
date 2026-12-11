//! Deterministic simulation of a Strata cluster.
//!
//! A run puts several cluster members in one process and one thread. Each member is the
//! real [`Replica`](strata_server::Replica) — the same Raft state machine, log files,
//! LSM-tree and snapshot code as the `strata` binary — with everything around it
//! simulated:
//!
//! - **Clock.** Time is virtual: a queue of events, each due at a microsecond, and the
//!   run jumps from one to the next. Each member's ticks run up to
//!   [`FaultConfig::clock_skew`] fast or slow.
//! - **Network.** Every message gets a random delay, so messages overtake each other;
//!   some are lost or duplicated ([`NetworkConfig`]).
//! - **Faults.** Crashes and restarts, partitions (symmetric, one-way, and two halves
//!   joined by one member), pauses, and network storms ([`FaultConfig`]).
//! - **Disks.** A crash is a power loss ([`FaultConfig::lose_unsynced`]): the member's
//!   files go back to what their last syncs made durable, so whatever it wrote and did
//!   not sync is lost, wholly or in part, and so are files whose directory entry was not
//!   synced.
//! - **Clients.** They read, put unique values and delete on a few keys, follow
//!   redirects to the leader, and record every operation in a history.
//!
//! All randomness comes from one seed, and events due at the same instant run in the
//! order they were scheduled, so a seed replays the very same run: a failure found once
//! can be replayed, traced and debugged. [`Report::fingerprint`] hashes every event of
//! the run, to check that.
//!
//! After the faults stop, the run checks that:
//!
//! - no two members were leaders in the same term (checked after every event);
//! - the cluster makes progress again: a write succeeds within [`SimConfig::settle`];
//! - every member ends with the same data, which is what final reads return;
//! - the history is **linearizable** ([`checker`]): each operation took effect at one
//!   instant between its call and its answer.
//!
//! ```no_run
//! let report = strata_sim::run(strata_sim::SimConfig::swarm(42));
//! assert!(report.passed(), "{:?}", report.violations);
//! ```

pub mod checker;
mod client;
mod disk;
mod faults;
pub mod history;
mod network;
mod queue;
mod rng;
mod world;

pub use faults::FaultConfig;
pub use network::NetworkConfig;
pub use queue::{MS, Micros, SECOND};

use checker::Failure;
use history::Op;
use rng::Rng;

/// What a run simulates.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SimConfig {
    /// Seeds every random choice of the run.
    pub seed: u64,
    /// Members in the cluster.
    pub nodes: u64,
    /// Clients running operations concurrently.
    pub clients: usize,
    /// Keys the clients use; fewer keys mean more contention.
    pub keys: usize,
    /// How long faults are injected, in virtual time.
    pub duration: Micros,
    /// How long after the faults end the clients keep going; a write must succeed in
    /// that time.
    pub settle: Micros,
    /// Nominal length of a Raft tick.
    pub tick: Micros,
    /// Ticks without a leader before an election.
    pub election_ticks: u32,
    /// Entries between two snapshots; see
    /// [`NodeConfig::snapshot_entries`](strata_server::NodeConfig::snapshot_entries).
    pub snapshot_entries: u64,
    /// Entries kept in the log before a snapshot.
    pub snapshot_keep: u64,
    /// The network between members.
    pub network: NetworkConfig,
    /// The faults injected.
    pub faults: FaultConfig,
    /// Serve reads from any member's database without asking the leader. Wrong on
    /// purpose: it shows that the checker catches stale reads.
    pub unsafe_local_reads: bool,
    /// Run members without syncing the Raft log or the database, as `--durability
    /// buffered` does. Unsafe under [`FaultConfig::lose_unsynced`] on purpose: it shows
    /// that the simulation catches acknowledged writes lost in a power loss.
    pub unsafe_no_sync: bool,
    /// Keep a line per event in [`Report::trace`].
    pub trace: bool,
}

impl SimConfig {
    /// A three-member cluster under every kind of fault, with moderate settings.
    pub fn new(seed: u64) -> SimConfig {
        SimConfig {
            seed,
            nodes: 3,
            clients: 3,
            keys: 4,
            duration: 10 * SECOND,
            settle: 5 * SECOND,
            tick: 10 * MS,
            election_ticks: 10,
            snapshot_entries: 100,
            snapshot_keep: 25,
            network: NetworkConfig::default(),
            faults: FaultConfig::default(),
            unsafe_local_reads: false,
            unsafe_no_sync: false,
            trace: false,
        }
    }

    /// Settings drawn from the seed itself: cluster size, clients, keys, loss,
    /// duplication, latency, which faults and how often, clock skew and snapshot
    /// frequency. Many seeds then cover many kinds of runs, and each stays replayable
    /// from its seed alone.
    pub fn swarm(seed: u64) -> SimConfig {
        let mut rng = Rng::new(seed ^ 0x5357_4152_4d00_0000);
        let mut config = SimConfig::new(seed);
        config.nodes = *rng.pick(&[3, 3, 5]);
        config.clients = *rng.pick(&[1, 2, 3, 4, 5]);
        config.keys = *rng.pick(&[1, 2, 3, 4, 5, 6]);
        config.network.loss = *rng.pick(&[0.0, 0.01, 0.05, 0.1]);
        config.network.duplicate = *rng.pick(&[0.0, 0.01, 0.05]);
        config.network.max_latency = *rng.pick(&[MS, 5 * MS, 20 * MS]);
        config.faults.crashes = rng.chance(0.75);
        config.faults.partitions = rng.chance(0.75);
        config.faults.pauses = rng.chance(0.75);
        config.faults.storms = rng.chance(0.5);
        config.faults.interval = *rng.pick(&[300 * MS, SECOND, 3 * SECOND]);
        config.faults.clock_skew = *rng.pick(&[0.0, 0.1, 0.3]);
        config.snapshot_entries = *rng.pick(&[20, 100, 1000]);
        config.snapshot_keep = config.snapshot_entries / 4;
        config.faults.membership = rng.chance(0.5);
        config.faults.lose_unsynced = rng.chance(0.8);
        config
    }
}

/// What happened during a run.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Stats {
    /// Events handled.
    pub events: u64,
    /// Virtual time at the end of the run.
    pub virtual_time: Micros,
    /// Operations that succeeded, final reads included.
    pub ops_ok: u64,
    /// Writes among them.
    pub writes_ok: u64,
    /// Operations the cluster refused until the client gave up; they had no effect.
    pub ops_failed: u64,
    /// Writes whose outcome the client never learned.
    pub ops_unknown: u64,
    /// Terms that had a leader.
    pub leaders: usize,
    /// Members crashed.
    pub crashes: u64,
    /// Files a crash took away, or brought back after a removal that was not durable.
    pub files_lost: u64,
    /// Bytes written but not synced that crashes took away.
    pub bytes_lost: u64,
    /// Partitions started.
    pub partitions: u64,
    /// Members paused.
    pub pauses: u64,
    /// Network storms.
    pub storms: u64,
    /// Members added, counted when the change committed.
    pub members_added: u64,
    /// Members removed, counted when the change committed.
    pub members_removed: u64,
    /// Snapshots members wrote of their own database.
    pub snapshots_taken: u64,
    /// Snapshots members received from a leader and loaded.
    pub snapshots_installed: u64,
    /// Snapshot chunks delivered.
    pub snapshot_chunks: u64,
    /// Raft messages sent, and delivered.
    pub messages_sent: u64,
    /// Raft messages delivered, duplicates included.
    pub messages_delivered: u64,
}

/// The outcome of a run.
#[derive(Debug)]
#[non_exhaustive]
pub struct Report {
    /// The settings it ran with.
    pub config: SimConfig,
    /// What went wrong; empty if the run passed.
    pub violations: Vec<String>,
    /// Keys whose history is not linearizable, with their operations.
    pub failures: Vec<Failure>,
    /// Every operation the clients completed or gave up on with an unknown outcome.
    pub history: Vec<Op>,
    /// Counters.
    pub stats: Stats,
    /// A hash of every event handled, in order: equal for two runs of the same settings.
    pub fingerprint: u64,
    /// A line per event, if [`SimConfig::trace`] was set.
    pub trace: Vec<String>,
}

impl Report {
    /// Whether every check passed.
    pub fn passed(&self) -> bool {
        self.violations.is_empty()
    }
}

/// Runs one simulation.
///
/// # Panics
///
/// If no temporary directory can be created for the members' files.
pub fn run(config: SimConfig) -> Report {
    world::World::new(config).run()
}
