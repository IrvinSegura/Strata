//! Simulations of whole clusters: they pass on the real code, replay exactly from their
//! seed, and catch a bug when one is put in on purpose.

use strata_sim::checker::Failure;
use strata_sim::{Report, SECOND, SimConfig};

/// Seeds per sweep. Each covers different settings, drawn from the seed; the
/// `strata-sim` binary runs many more.
const SEEDS: u64 = 24;

fn describe(report: &Report) -> String {
    format!(
        "seed {} failed: {:?}\nreplay with: cargo run --release -p strata-sim -- --seed {} --trace",
        report.config.seed, report.violations, report.config.seed
    )
}

#[test]
fn every_seed_passes_under_faults() {
    for seed in 0..SEEDS {
        let report = strata_sim::run(SimConfig::swarm(seed));
        assert!(report.passed(), "{}", describe(&report));
        let stats = &report.stats;
        assert!(stats.writes_ok > 0, "seed {seed} wrote nothing");
        assert!(stats.leaders > 0, "seed {seed} elected no leader");
    }
}

#[test]
fn five_members_under_every_fault_pass() {
    let (mut crashes, mut partitions) = (0, 0);
    for seed in 100..104 {
        let mut config = SimConfig::new(seed);
        config.nodes = 5;
        config.clients = 4;
        let report = strata_sim::run(config);
        assert!(report.passed(), "{}", describe(&report));
        crashes += report.stats.crashes;
        partitions += report.stats.partitions;
    }
    assert!(
        crashes > 0 && partitions > 0,
        "{crashes} crashes, {partitions} partitions"
    );
}

#[test]
fn members_come_and_go_under_faults() {
    let (mut added, mut removed) = (0, 0);
    for seed in 300..306 {
        let mut config = SimConfig::new(seed);
        config.faults.interval = SECOND / 2;
        let report = strata_sim::run(config);
        assert!(report.passed(), "{}", describe(&report));
        added += report.stats.members_added;
        removed += report.stats.members_removed;
    }
    assert!(added > 0 && removed > 0, "{added} added, {removed} removed");
}

#[test]
fn frequent_snapshots_are_sent_to_followers_that_fall_behind() {
    let mut installed = 0;
    for seed in 200..206 {
        let mut config = SimConfig::new(seed);
        config.snapshot_entries = 20;
        config.snapshot_keep = 5;
        let report = strata_sim::run(config);
        assert!(report.passed(), "{}", describe(&report));
        assert!(
            report.stats.snapshots_taken > 0,
            "seed {seed} took no snapshot"
        );
        installed += report.stats.snapshots_installed;
    }
    assert!(installed > 0, "no follower ever installed a snapshot");
}

#[test]
fn a_seed_replays_the_same_run() {
    let mut config = SimConfig::swarm(7);
    config.trace = true;
    let first = strata_sim::run(config.clone());
    let second = strata_sim::run(config);
    assert!(first.passed(), "{}", describe(&first));
    assert_eq!(first.fingerprint, second.fingerprint);
    assert_eq!(first.stats, second.stats);
    assert_eq!(first.history, second.history);
    assert_eq!(first.trace, second.trace);
    assert!(
        first.trace.len() as u64 >= first.stats.events,
        "a line per event"
    );

    let other = strata_sim::run(SimConfig::swarm(8));
    assert_ne!(first.fingerprint, other.fingerprint);
}

#[test]
fn a_quiet_cluster_passes_and_converges() {
    let mut config = SimConfig::new(3);
    config.faults.crashes = false;
    config.faults.partitions = false;
    config.faults.pauses = false;
    config.faults.storms = false;
    config.faults.clock_skew = 0.0;
    config.network.loss = 0.0;
    config.network.duplicate = 0.0;
    config.duration = 2 * SECOND;
    let report = strata_sim::run(config);
    assert!(report.passed(), "{}", describe(&report));
    assert_eq!(report.stats.ops_unknown, 0);
    assert_eq!(report.stats.ops_failed, 0);
    assert_eq!(report.stats.leaders, 1, "a single election, then stability");
}

#[test]
fn stale_reads_are_caught() {
    // Reads served by any member, without confirming leadership, return stale values
    // once a member falls behind: the checker must notice in some of these runs.
    let caught = (0..40).find(|&seed| {
        let mut config = SimConfig::new(seed);
        config.unsafe_local_reads = true;
        let report = strata_sim::run(config);
        report
            .failures
            .iter()
            .any(|failure| matches!(failure, Failure::NotLinearizable { .. }))
    });
    assert!(caught.is_some(), "no run caught a stale read");
}

/// Settings where members crash often, and every crash is a power loss.
fn power_losses(seed: u64) -> SimConfig {
    let mut config = SimConfig::new(seed);
    config.faults.partitions = false;
    config.faults.pauses = false;
    config.faults.storms = false;
    config.faults.membership = false;
    config.faults.lose_unsynced = true;
    config.faults.interval = SECOND / 2;
    config.snapshot_entries = 50;
    config.snapshot_keep = 10;
    config
}

#[test]
fn power_losses_keep_every_acknowledged_write() {
    for seed in 400..406 {
        let report = strata_sim::run(power_losses(seed));
        assert!(report.passed(), "{}", describe(&report));
        assert!(report.stats.crashes > 0, "seed {seed} crashed nothing");
    }
}

#[test]
fn writes_lost_without_syncs_are_caught() {
    // Without syncs, a power loss takes away what members acknowledged: the run must
    // notice, as lost writes, a log that no longer matches, or both.
    let mut lost = 0;
    let caught = (500..540).find(|&seed| {
        let mut config = power_losses(seed);
        config.unsafe_no_sync = true;
        let report = strata_sim::run(config);
        lost += report.stats.bytes_lost;
        !report.passed()
    });
    assert!(lost > 0, "no crash lost unsynced bytes");
    assert!(caught.is_some(), "no run caught a lost write");
}
