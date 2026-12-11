//! `strata-bench`: measures throughput and latency percentiles of Strata over the network.
//!
//! ```text
//! strata-bench                                   # a server of its own, 16 connections
//! strata-bench --members 3 --reads 90            # a three-member cluster, 90% reads
//! strata-bench --rate 2000                       # 2000 requests/s, latency from schedule
//! strata-bench --addr 127.0.0.1:7379             # a server already running
//! ```
//!
//! Without `--addr`, it starts the servers itself, in this process, on loopback
//! addresses: one standalone server, or a cluster with `--members`. Their files go in the
//! system's temporary directory unless `--data-dir` says otherwise; use a real disk there
//! to measure `fdatasync`.

mod histogram;
mod load;
mod local;

use std::error::Error;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Parser, ValueEnum};
use strata_storage::Durability;
use tokio::task::JoinSet;
use tokio::time::Instant;

use histogram::Histogram;
use load::{Results, Workload};

/// Measures throughput and latency percentiles of a Strata server or cluster.
#[derive(Debug, Parser)]
#[command(version)]
struct Args {
    /// Servers to load, comma-separated. Without it, servers are started in-process.
    #[arg(long, value_delimiter = ',', env = "STRATA_ADDR")]
    addr: Vec<String>,
    /// Members of the in-process cluster; 1 starts a standalone server.
    #[arg(long, default_value_t = 1, conflicts_with = "addr")]
    members: u64,
    /// Durability of the in-process servers.
    #[arg(long, value_enum, default_value_t = DurabilityArg::Sync)]
    durability: DurabilityArg,
    /// Where the in-process servers keep their files (in a temporary directory inside).
    #[arg(long)]
    data_dir: Option<PathBuf>,
    /// Connections, each running one request at a time.
    #[arg(long, short = 'c', default_value_t = 16)]
    connections: u64,
    /// Seconds measured.
    #[arg(long, short = 'd', default_value_t = 10)]
    duration: u64,
    /// Seconds run before measuring, to fill caches and reach a steady state.
    #[arg(long, default_value_t = 2)]
    warmup: u64,
    /// Distinct keys the requests pick from, uniformly.
    #[arg(long, default_value_t = 10_000)]
    keys: u64,
    /// Bytes per value written.
    #[arg(long, default_value_t = 100)]
    value_size: usize,
    /// Percentage of requests that are reads; the others are writes.
    #[arg(long, default_value_t = 50, value_parser = clap::value_parser!(u8).range(0..=100))]
    reads: u8,
    /// Requests per second across all connections. Latency then counts from when each
    /// request was due, so a stall shows in the percentiles. Without it, each connection
    /// sends its next request as soon as the last is answered.
    #[arg(long)]
    rate: Option<f64>,
    /// Do not write every key before the run; reads of absent keys are cheaper.
    #[arg(long)]
    no_preload: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum DurabilityArg {
    /// Every write is synced to disk before it is answered.
    Sync,
    /// Writes reach the OS page cache only.
    Buffered,
}

fn main() -> ExitCode {
    let args = Args::parse();
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("strata-bench: {err}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: &Args) -> Result<(), Box<dyn Error>> {
    if args.connections == 0 || args.keys == 0 || args.duration == 0 {
        return Err("--connections, --keys and --duration must be positive".into());
    }
    if args
        .rate
        .is_some_and(|rate| !(rate > 0.0 && rate.is_finite()))
    {
        return Err("--rate must be positive".into());
    }
    let durability = match args.durability {
        DurabilityArg::Sync => Durability::Sync,
        DurabilityArg::Buffered => Durability::Buffered,
    };
    let preload = (!args.no_preload).then_some((args.keys, args.value_size));

    // In-process servers are dropped, and so stopped, after the clients' runtime.
    let local;
    let addrs = if args.addr.is_empty() {
        if args.members == 0 {
            return Err("--members must be positive".into());
        }
        // A standalone server is filled directly; a cluster through its leader.
        let direct = if args.members == 1 { preload } else { None };
        local = Some(local::start(
            args.members,
            durability,
            args.data_dir.as_deref(),
            direct,
        )?);
        let started = local.as_ref().expect("just set");
        let kind = if args.members == 1 {
            "a standalone server".to_owned()
        } else {
            format!("a {}-member cluster", args.members)
        };
        println!(
            "servers: {kind} in this process, {:?} durability, files in {}",
            args.durability,
            started.dir.display()
        );
        started.addrs.clone()
    } else {
        local = None;
        println!("servers: {}", args.addr.join(", "));
        args.addr.clone()
    };

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .thread_name("strata-bench")
        .enable_all()
        .build()?;
    // An in-process standalone server was filled directly; anything else is filled
    // through the network.
    let network_preload = preload.is_some() && (!args.addr.is_empty() || args.members > 1);
    let (results, seconds) = runtime.block_on(drive(args, addrs, network_preload))?;
    drop(runtime);
    drop(local);
    report(args, &results, seconds);
    Ok(())
}

/// Runs the workload; returns what it measured, and over how many seconds.
async fn drive(
    args: &Args,
    addrs: Vec<String>,
    preload: bool,
) -> Result<(Results, f64), Box<dyn Error>> {
    let now = Instant::now();
    let mut work = Workload {
        addrs,
        keys: args.keys,
        value_size: args.value_size,
        reads: args.reads,
        #[allow(clippy::cast_precision_loss)]
        rate: args.rate.map(|rate| rate / args.connections as f64),
        measure_from: now,
        until: now,
    };
    if preload {
        println!("preloading {} keys...", args.keys);
        let mut tasks = JoinSet::new();
        for i in 0..args.connections {
            let work = work.clone();
            let step = args.connections;
            tasks.spawn(async move { load::preload(&work, i, step).await });
        }
        while let Some(done) = tasks.join_next().await {
            done??;
        }
    }

    let start = Instant::now();
    work.measure_from = start + Duration::from_secs(args.warmup);
    work.until = work.measure_from + Duration::from_secs(args.duration);
    let mode = match args.rate {
        Some(rate) => format!("{rate} requests/s in all"),
        None => "closed loop".to_owned(),
    };
    println!(
        "workload: {} connections, {mode}, {}% reads, {} keys, {}-byte values; {} s warmup, \
         {} s measured",
        args.connections, args.reads, args.keys, args.value_size, args.warmup, args.duration
    );
    let mut tasks = JoinSet::new();
    for seed in 0..args.connections {
        tasks.spawn(load::run(work.clone(), seed + 1));
    }
    let mut results = Results::default();
    while let Some(done) = tasks.join_next().await {
        results.merge(&done?);
    }
    // Requests due before the end are all sent, however late: the run lasts until the
    // last is answered.
    let end = results.finished.unwrap_or(work.until).max(work.until);
    Ok((results, (end - work.measure_from).as_secs_f64()))
}

fn report(args: &Args, results: &Results, seconds: f64) {
    let mut all = Histogram::default();
    all.merge(&results.gets);
    all.merge(&results.puts);
    println!();
    println!(
        "{:<4} {:>9} {:>10} {:>9} {:>9} {:>9} {:>9} {:>9} {:>9}",
        "op", "requests", "per sec", "mean", "p50", "p90", "p99", "p99.9", "max"
    );
    for (name, histogram) in [
        ("get", &results.gets),
        ("put", &results.puts),
        ("all", &all),
    ] {
        if histogram.count() == 0 {
            continue;
        }
        #[allow(clippy::cast_precision_loss)]
        let rate = histogram.count() as f64 / seconds;
        println!(
            "{name:<4} {:>9} {rate:>10.0} {:>9} {:>9} {:>9} {:>9} {:>9} {:>9}",
            histogram.count(),
            time(histogram.mean()),
            time(histogram.quantile(0.5)),
            time(histogram.quantile(0.9)),
            time(histogram.quantile(0.99)),
            time(histogram.quantile(0.999)),
            time(histogram.max()),
        );
    }
    #[allow(clippy::cast_precision_loss)]
    let achieved = all.count() as f64 / seconds;
    if let Some(rate) = args.rate
        && achieved < rate * 0.95
    {
        println!(
            "the servers fell behind: {achieved:.0} requests/s of the {rate} asked, so latency \
             grew with the backlog; the run took {seconds:.1} s"
        );
    }
    if results.errors > 0 {
        println!(
            "errors: {} ({} leader changes); first: {}",
            results.errors,
            results.redirects,
            results.first_error.as_deref().unwrap_or("?")
        );
    }
}

/// A duration in nanoseconds, with three significant digits.
fn time(nanos: u64) -> String {
    #[allow(clippy::cast_precision_loss)]
    let (value, unit) = match nanos {
        0..1_000 => return format!("{nanos}ns"),
        1_000..1_000_000 => (nanos as f64 / 1e3, "µs"),
        1_000_000..1_000_000_000 => (nanos as f64 / 1e6, "ms"),
        _ => (nanos as f64 / 1e9, "s"),
    };
    if value >= 100.0 {
        format!("{value:.0}{unit}")
    } else if value >= 10.0 {
        format!("{value:.1}{unit}")
    } else {
        format!("{value:.2}{unit}")
    }
}

#[cfg(test)]
mod tests {
    use super::time;

    #[test]
    fn times_keep_three_significant_digits() {
        assert_eq!(time(850), "850ns");
        assert_eq!(time(1_234), "1.23µs");
        assert_eq!(time(12_345), "12.3µs");
        assert_eq!(time(123_456), "123µs");
        assert_eq!(time(1_500_000), "1.50ms");
        assert_eq!(time(999_400_000), "999ms");
        assert_eq!(time(2_345_000_000), "2.35s");
    }
}
