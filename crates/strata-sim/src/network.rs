//! The simulated network between cluster members: latency, loss, duplication,
//! reordering and partitions, all drawn from the run's seed.

use std::collections::BTreeSet;

use strata_raft::NodeId;

use crate::queue::{MS, Micros};
use crate::rng::Rng;

/// How the network between members behaves when no fault is active.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct NetworkConfig {
    /// Shortest one-way delay.
    pub min_latency: Micros,
    /// Longest one-way delay, spikes aside. Messages drawn different delays overtake
    /// each other, so the network reorders.
    pub max_latency: Micros,
    /// Share of messages delayed by a spike of up to [`NetworkConfig::spike`].
    pub spike_rate: f64,
    /// Longest extra delay of a spike.
    pub spike: Micros,
    /// Share of messages lost.
    pub loss: f64,
    /// Share of messages delivered twice.
    pub duplicate: f64,
}

impl Default for NetworkConfig {
    fn default() -> Self {
        NetworkConfig {
            min_latency: 200,
            max_latency: 5 * MS,
            spike_rate: 0.01,
            spike: 100 * MS,
            loss: 0.0,
            duplicate: 0.0,
        }
    }
}

/// A partition: which directed links are cut.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Partition {
    cut: BTreeSet<(NodeId, NodeId)>,
}

impl Partition {
    /// Cuts every link between `group` and the other nodes, both ways.
    pub(crate) fn isolate(nodes: &[NodeId], group: &[NodeId]) -> Partition {
        let mut cut = BTreeSet::new();
        for &a in group {
            for &b in nodes.iter().filter(|b| !group.contains(b)) {
                cut.insert((a, b));
                cut.insert((b, a));
            }
        }
        Partition { cut }
    }

    /// Two overlapping halves: nodes on either side reach the bridge but not each other.
    pub(crate) fn bridge(nodes: &[NodeId], left: &[NodeId], bridge: NodeId) -> Partition {
        let mut cut = BTreeSet::new();
        for &a in left.iter().filter(|&&a| a != bridge) {
            for &b in nodes.iter().filter(|&&b| b != bridge && !left.contains(&b)) {
                cut.insert((a, b));
                cut.insert((b, a));
            }
        }
        Partition { cut }
    }

    /// Cuts the link from `from` to `to` only.
    pub(crate) fn one_way(from: NodeId, to: NodeId) -> Partition {
        Partition {
            cut: BTreeSet::from([(from, to)]),
        }
    }

    pub(crate) fn blocks(&self, from: NodeId, to: NodeId) -> bool {
        self.cut.contains(&(from, to))
    }
}

impl std::fmt::Display for Partition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let links: Vec<String> = self
            .cut
            .iter()
            .map(|(from, to)| format!("{from}->{to}"))
            .collect();
        write!(f, "cut {}", links.join(" "))
    }
}

/// The network's current state.
#[derive(Debug)]
pub(crate) struct Network {
    config: NetworkConfig,
    /// Loss and delays multiplied during a storm.
    storm: bool,
    pub(crate) partition: Partition,
}

impl Network {
    pub(crate) fn new(config: NetworkConfig) -> Network {
        Network {
            config,
            storm: false,
            partition: Partition::default(),
        }
    }

    pub(crate) fn set_storm(&mut self, storm: bool) {
        self.storm = storm;
    }

    /// Delays after which copies of a message sent now from `from` to `to` arrive: none
    /// if it is lost, two if it is duplicated.
    pub(crate) fn send(&self, rng: &mut Rng, from: NodeId, to: NodeId) -> Vec<Micros> {
        if self.partition.blocks(from, to) {
            return Vec::new();
        }
        let loss = if self.storm {
            (self.config.loss + 0.3).min(1.0)
        } else {
            self.config.loss
        };
        if rng.chance(loss) {
            return Vec::new();
        }
        let mut delays = vec![self.delay(rng)];
        if rng.chance(self.config.duplicate) {
            delays.push(self.delay(rng));
        }
        delays
    }

    /// Whether a message from `from` to `to` arriving now gets through: a partition
    /// that started while it was in flight drops it.
    pub(crate) fn arrives(&self, from: NodeId, to: NodeId) -> bool {
        !self.partition.blocks(from, to)
    }

    fn delay(&self, rng: &mut Rng) -> Micros {
        let mut delay = rng.between(self.config.min_latency, self.config.max_latency);
        if rng.chance(self.config.spike_rate) {
            delay += rng.between(0, self.config.spike);
        }
        if self.storm { delay * 5 } else { delay }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn isolating_cuts_both_ways_and_only_across() {
        let partition = Partition::isolate(&[1, 2, 3], &[1]);
        assert!(partition.blocks(1, 2) && partition.blocks(2, 1) && partition.blocks(3, 1));
        assert!(!partition.blocks(2, 3));
    }

    #[test]
    fn a_bridge_reaches_both_sides() {
        let partition = Partition::bridge(&[1, 2, 3, 4, 5], &[1, 2, 3], 3);
        for other in [1, 2, 4, 5] {
            assert!(!partition.blocks(3, other) && !partition.blocks(other, 3));
        }
        assert!(partition.blocks(1, 4) && partition.blocks(5, 2));
        assert!(!partition.blocks(1, 2) && !partition.blocks(4, 5));
    }

    #[test]
    fn loss_and_duplication_follow_their_rates() {
        let network = Network::new(NetworkConfig {
            loss: 0.5,
            duplicate: 0.5,
            ..NetworkConfig::default()
        });
        let mut rng = Rng::new(3);
        let copies: Vec<usize> = (0..1000)
            .map(|_| network.send(&mut rng, 1, 2).len())
            .collect();
        let lost = copies.iter().filter(|&&n| n == 0).count();
        let doubled = copies.iter().filter(|&&n| n == 2).count();
        assert!((400..600).contains(&lost), "{lost}");
        assert!((150..350).contains(&doubled), "{doubled}");
    }
}
