//! `strata-sim`: runs simulations over a range of seeds and reports the ones that fail.
//!
//! ```text
//! strata-sim --seeds 500                 # seeds 0 to 499, settings drawn from each seed
//! strata-sim --seed 1234 --trace         # replay one seed, printing every event
//! strata-sim --seed 1234 --history       # print the operations of keys that failed
//! strata-sim --seeds 200 --unsafe-no-sync # skip fsync: the checker should catch the loss
//! ```

use std::process::ExitCode;
use std::time::Instant;

use clap::Parser;
use strata_sim::checker::Failure;
use strata_sim::{SECOND, SimConfig};

/// Runs deterministic simulations of a Strata cluster under faults.
#[derive(Debug, Parser)]
#[command(version)]
#[allow(clippy::struct_excessive_bools, reason = "command-line flags")]
struct Args {
    /// Run this one seed.
    #[arg(long, conflicts_with = "seeds")]
    seed: Option<u64>,
    /// Run this many seeds.
    #[arg(long, default_value_t = 100)]
    seeds: u64,
    /// First seed of the range.
    #[arg(long, default_value_t = 0)]
    first: u64,
    /// Use fixed settings instead of drawing them from each seed.
    #[arg(long)]
    fixed: bool,
    /// Members in the cluster; overrides the seed's choice.
    #[arg(long)]
    nodes: Option<u64>,
    /// Seconds of faults, in virtual time.
    #[arg(long, default_value_t = 10)]
    duration: u64,
    /// Serve reads from any member without asking the leader: wrong on purpose, to see
    /// the checker catch stale reads.
    #[arg(long)]
    unsafe_local_reads: bool,
    /// Run members without syncing their log or database: wrong on purpose, to see a
    /// power loss take acknowledged writes away.
    #[arg(long)]
    unsafe_no_sync: bool,
    /// Crashes keep every byte written, as when only the process dies, instead of losing
    /// what was not synced, as in a power loss.
    #[arg(long)]
    keep_unsynced: bool,
    /// Print every event of the run (with --seed).
    #[arg(long, requires = "seed")]
    trace: bool,
    /// Print the operations on each key that is not linearizable.
    #[arg(long)]
    history: bool,
    /// Keep going after a failing seed.
    #[arg(long)]
    keep_going: bool,
}

fn config(args: &Args, seed: u64) -> SimConfig {
    let mut config = if args.fixed {
        SimConfig::new(seed)
    } else {
        SimConfig::swarm(seed)
    };
    if let Some(nodes) = args.nodes {
        config.nodes = nodes;
    }
    config.duration = args.duration * SECOND;
    config.unsafe_local_reads = args.unsafe_local_reads;
    config.unsafe_no_sync = args.unsafe_no_sync;
    if args.keep_unsynced {
        config.faults.lose_unsynced = false;
    }
    config.trace = args.trace;
    config
}

fn main() -> ExitCode {
    let args = Args::parse();
    let seeds = match args.seed {
        Some(seed) => seed..seed + 1,
        None => args.first..args.first + args.seeds,
    };
    let mut failed = Vec::new();
    for seed in seeds {
        let started = Instant::now();
        let report = strata_sim::run(config(&args, seed));
        for line in &report.trace {
            println!("{line}");
        }
        let stats = &report.stats;
        let config = &report.config;
        println!(
            "seed {seed}: {} in {:.2}s | {} nodes, {} clients, {} keys | {} events, {} ops ok \
             ({} writes), {} unknown, {} failed | {} leaders, {} crashes ({} files, {} bytes lost), {} \
             partitions, {} pauses, {} storms, {} added, {} removed | snapshots {} taken, {} installed | \
             fingerprint {:016x}",
            if report.passed() { "ok" } else { "FAILED" },
            started.elapsed().as_secs_f64(),
            config.nodes,
            config.clients,
            config.keys,
            stats.events,
            stats.ops_ok,
            stats.writes_ok,
            stats.ops_unknown,
            stats.ops_failed,
            stats.leaders,
            stats.crashes,
            stats.files_lost,
            stats.bytes_lost,
            stats.partitions,
            stats.pauses,
            stats.storms,
            stats.members_added,
            stats.members_removed,
            stats.snapshots_taken,
            stats.snapshots_installed,
            report.fingerprint,
        );
        for violation in &report.violations {
            println!("  {violation}");
        }
        if args.history {
            for failure in &report.failures {
                if let Failure::NotLinearizable { key, ops } = failure {
                    println!("  operations on {}:", String::from_utf8_lossy(key));
                    for op in ops {
                        println!("    {op}");
                    }
                }
            }
        }
        if !report.passed() {
            failed.push(seed);
            if !args.keep_going {
                break;
            }
        }
    }
    if failed.is_empty() {
        ExitCode::SUCCESS
    } else {
        let list: Vec<String> = failed.iter().map(u64::to_string).collect();
        println!("failing seeds: {}", list.join(" "));
        println!("replay one with: strata-sim --seed <seed> --trace");
        ExitCode::FAILURE
    }
}
