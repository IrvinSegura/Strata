//! Fault injection: which faults a run may suffer, and how the next one is chosen.

use strata_raft::NodeId;

use crate::network::Partition;
use crate::queue::{MS, Micros, SECOND};
use crate::rng::Rng;

/// Which faults a run injects, and how often.
#[derive(Debug, Clone)]
#[non_exhaustive]
#[allow(
    clippy::struct_excessive_bools,
    reason = "one switch per kind of fault"
)]
pub struct FaultConfig {
    /// Members crash: they lose everything in memory and restart from their files.
    pub crashes: bool,
    /// A crash is a power loss, not only the end of the process: the member's files lose
    /// what was written but not synced, partly or wholly, and files created, renamed or
    /// removed since their directory's last sync. Off, a crash keeps every byte
    /// written, as the kernel does when only the process dies.
    pub lose_unsynced: bool,
    /// The network splits: a member cut off, the leader cut off, a minority and a
    /// majority, two halves joined by one member, or a single link cut one way.
    pub partitions: bool,
    /// A member stops for a while, like a process stalled by the OS or a slow disk, then
    /// handles everything that arrived meanwhile.
    pub pauses: bool,
    /// The network loses 30% more messages and is five times slower for a while.
    pub storms: bool,
    /// The leader is asked to add a member (a new node, started to join) or to remove
    /// one (stopped for good once the removal commits). The cluster stays between three
    /// members and two more than it started with.
    pub membership: bool,
    /// How much faster or slower each member's clock runs, at most: 0.2 means its ticks
    /// last between 80% and 120% of the nominal tick. Drawn again at every restart.
    pub clock_skew: f64,
    /// Mean time between two faults. Faults overlap: a new one may start before the
    /// last one is over.
    pub interval: Micros,
    /// Longest a fault lasts.
    pub max_duration: Micros,
}

impl Default for FaultConfig {
    fn default() -> Self {
        FaultConfig {
            crashes: true,
            lose_unsynced: true,
            partitions: true,
            pauses: true,
            storms: true,
            membership: true,
            clock_skew: 0.2,
            interval: SECOND,
            max_duration: 3 * SECOND,
        }
    }
}

impl FaultConfig {
    /// No faults: only the network's normal loss and delays, and clock skew.
    pub fn none() -> FaultConfig {
        FaultConfig {
            crashes: false,
            partitions: false,
            pauses: false,
            storms: false,
            membership: false,
            ..FaultConfig::default()
        }
    }

    pub(crate) fn any(&self) -> bool {
        self.crashes || self.partitions || self.pauses || self.storms || self.membership
    }
}

/// A fault to inject now.
#[derive(Debug)]
pub(crate) enum Fault {
    Crash(NodeId),
    Partition(Partition),
    Pause(NodeId, Micros),
    Storm,
    Membership,
}

/// Picks the next fault among the enabled kinds; `None` if the one picked has no target.
pub(crate) fn choose(
    rng: &mut Rng,
    config: &FaultConfig,
    nodes: &[NodeId],
    up: &[NodeId],
    leader: Option<NodeId>,
) -> Option<Fault> {
    let mut kinds = Vec::new();
    if config.crashes {
        kinds.push(0);
    }
    if config.partitions {
        kinds.push(1);
    }
    if config.pauses {
        kinds.push(2);
    }
    if config.storms {
        kinds.push(3);
    }
    if config.membership {
        kinds.push(4);
    }
    if kinds.is_empty() {
        return None;
    }
    // Half the time, aim at the leader: that is where most of the logic is.
    let target = |rng: &mut Rng| match leader {
        Some(leader) if rng.chance(0.5) => Some(leader),
        _ if up.is_empty() => None,
        _ => Some(*rng.pick(up)),
    };
    match *rng.pick(&kinds) {
        0 => target(rng).map(Fault::Crash),
        1 => Some(Fault::Partition(partition(rng, nodes, leader))),
        2 => {
            let duration = rng.between(10 * MS, config.max_duration.min(2 * SECOND));
            target(rng).map(|node| Fault::Pause(node, duration))
        }
        3 => Some(Fault::Storm),
        _ => Some(Fault::Membership),
    }
}

fn partition(rng: &mut Rng, nodes: &[NodeId], leader: Option<NodeId>) -> Partition {
    let mut shuffled = nodes.to_vec();
    for i in (1..shuffled.len()).rev() {
        shuffled.swap(i, rng.index(i + 1));
    }
    match rng.between(0, 4) {
        0 => Partition::isolate(nodes, &shuffled[..1]),
        1 => Partition::isolate(nodes, &[leader.unwrap_or(shuffled[0])]),
        2 => Partition::isolate(nodes, &shuffled[..nodes.len() / 2]),
        3 if nodes.len() >= 3 => {
            let half = nodes.len().div_ceil(2);
            Partition::bridge(nodes, &shuffled[..half], shuffled[half - 1])
        }
        _ if nodes.len() >= 2 => Partition::one_way(shuffled[0], shuffled[1]),
        _ => Partition::default(),
    }
}
