//! The `strata` node binary: opens a database and serves it over TCP, alone or as a member
//! of a Raft cluster.

use std::collections::BTreeMap;
use std::error::Error;
use std::future::Future;
use std::io::IsTerminal;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::{Parser, ValueEnum};
use strata_protocol::tls;
use strata_server::{Config, Metrics, Node, NodeConfig, NodeId, serve, serve_metrics, serve_node};
use strata_storage::{Db, Durability, Options};
use tokio::net::TcpListener;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::watch;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

/// A Strata key-value node.
///
/// Without `--cluster`, the node serves its database alone. With `--node-id` and
/// `--cluster`, it is one member of a Raft cluster: writes are replicated to a majority
/// before they are acknowledged, and only the leader serves requests; other members
/// redirect clients to it. With `--node-id` and `--join`, it is a new node that waits
/// until the cluster's leader adds it (`strata-cli member add`).
///
/// Secrets (`--auth-token`, `--cluster-secret`) are best passed in the environment, which
/// other users cannot read, rather than on the command line.
///
/// Logs go to stderr; set `RUST_LOG` (for example `RUST_LOG=debug`) to change how much is
/// logged. SIGINT or SIGTERM shuts the node down after the requests in progress finish.
#[derive(Debug, Parser)]
#[command(version)]
struct Args {
    /// Directory holding the database. Created if it does not exist. A cluster member
    /// keeps its database in `kv/` and its Raft log in `raft/` inside it.
    #[arg(long, env = "STRATA_DATA_DIR")]
    data_dir: PathBuf,

    /// Address to listen on. Port 0 picks a free port. Defaults to 127.0.0.1:7379, or
    /// for a cluster member to its address in `--cluster`.
    #[arg(long, env = "STRATA_LISTEN")]
    listen: Option<SocketAddr>,

    /// When a write is acknowledged: after `fdatasync` (sync), or once it reaches the OS
    /// page cache (buffered), which loses recent writes on a power loss.
    #[arg(long, value_enum, default_value_t = DurabilityArg::Sync)]
    durability: DurabilityArg,

    /// Connections served at once; further clients wait until one closes.
    #[arg(long, default_value_t = 1024, value_parser = clap::value_parser!(u32).range(1..))]
    max_connections: u32,

    /// Seconds a connection may stay idle before it is closed.
    #[arg(long, default_value_t = 300, value_parser = clap::value_parser!(u64).range(1..))]
    idle_timeout: u64,

    /// This node's id in `--cluster`, or the id it joins with.
    #[arg(long, env = "STRATA_NODE_ID")]
    node_id: Option<NodeId>,

    /// Every member of the cluster, this node included, as `id=host:port`, separated by
    /// commas: for example `1=10.0.0.1:7379,2=10.0.0.2:7379,3=10.0.0.3:7379`. Clients
    /// and the other members reach each node at its address. Ids are positive integers.
    #[arg(
        long,
        env = "STRATA_CLUSTER",
        value_delimiter = ',',
        value_parser = parse_member,
        requires = "node_id",
        conflicts_with = "join"
    )]
    cluster: Vec<(NodeId, String)>,

    /// Starts a new member of an existing cluster. It takes no part until the leader adds
    /// it, then catches up from the leader. Needs `--node-id` and `--advertise`.
    #[arg(long, env = "STRATA_JOIN", requires_all = ["node_id", "advertise"])]
    join: bool,

    /// Where the other members reach this node, as `host:port`. Defaults to its address
    /// in `--cluster`.
    #[arg(long, env = "STRATA_ADVERTISE", value_parser = parse_address)]
    advertise: Option<String>,

    /// The secret cluster members prove they share when they connect to each other. Every
    /// member needs the same one.
    #[arg(long, env = "STRATA_CLUSTER_SECRET", hide_env_values = true)]
    cluster_secret: Option<String>,

    /// The token clients must present before any request but ping.
    #[arg(long, env = "STRATA_AUTH_TOKEN", hide_env_values = true)]
    auth_token: Option<String>,

    /// PEM certificate chain to serve TLS with. Every connection, clients' and peers',
    /// then uses TLS.
    #[arg(long, env = "STRATA_TLS_CERT", requires = "tls_key")]
    tls_cert: Option<PathBuf>,

    /// PEM private key of `--tls-cert`.
    #[arg(long, env = "STRATA_TLS_KEY", requires = "tls_cert")]
    tls_key: Option<PathBuf>,

    /// PEM certificates of the authorities that signed the other members' certificates.
    /// Needed by a cluster member that serves TLS, to dial its peers.
    #[arg(long, env = "STRATA_TLS_CA", requires = "tls_cert")]
    tls_ca: Option<PathBuf>,

    /// Directory where `strata-cli checkpoint` writes backups. Without it, backups are
    /// refused.
    #[arg(long, env = "STRATA_BACKUP_DIR")]
    backup_dir: Option<PathBuf>,

    /// Address to serve Prometheus metrics (`/metrics`) and a health check (`/health`)
    /// on, over plain HTTP.
    #[arg(long, env = "STRATA_METRICS_LISTEN")]
    metrics_listen: Option<SocketAddr>,

    /// MiB of memory for caching SSTable blocks; 0 turns the cache off.
    #[arg(long, default_value_t = 8)]
    block_cache_mb: usize,

    /// Stores SSTable blocks uncompressed. By default they are compressed with LZ4.
    #[arg(long)]
    no_compression: bool,

    /// Milliseconds per Raft tick. A leader sends a heartbeat every tick; a follower that
    /// hears nothing for 10 to 20 ticks starts an election.
    #[arg(long, default_value_t = 100, value_parser = clap::value_parser!(u64).range(1..=10_000))]
    raft_tick: u64,

    /// Raft log entries applied between two snapshots of the database. After each
    /// snapshot, the log keeps only the last tenth of this many entries before it; a
    /// member further behind receives the snapshot instead.
    #[arg(long, default_value_t = 100_000, value_parser = clap::value_parser!(u64).range(1..))]
    snapshot_entries: u64,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum DurabilityArg {
    Sync,
    Buffered,
}

fn parse_address(addr: &str) -> Result<String, String> {
    let addr = addr.trim();
    if addr
        .rsplit_once(':')
        .is_none_or(|(host, port)| host.is_empty() || port.parse::<u16>().is_err())
    {
        return Err(format!("address {addr:?} is not host:port"));
    }
    Ok(addr.to_owned())
}

fn parse_member(spec: &str) -> Result<(NodeId, String), String> {
    let (id, addr) = spec
        .split_once('=')
        .ok_or_else(|| format!("expected id=host:port, got {spec:?}"))?;
    let id: NodeId = id
        .trim()
        .parse()
        .map_err(|_| format!("node id {id:?} is not a positive integer"))?;
    if id == 0 {
        return Err("node ids start at 1".to_owned());
    }
    Ok((id, parse_address(addr)?))
}

fn main() -> ExitCode {
    let args = Args::parse();
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .init();

    let result = match args.node_id {
        None => run_standalone(&args),
        Some(id) => run_member(&args, id),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            error!("{}", error_chain(err.as_ref()));
            ExitCode::FAILURE
        }
    }
}

fn run_standalone(args: &Args) -> Result<(), Box<dyn Error>> {
    if args.data_dir.join(RAFT_DIR).exists() {
        return Err(format!(
            "{} holds a cluster member's data; start it with --node-id and --cluster",
            args.data_dir.display()
        )
        .into());
    }
    if args.advertise.is_some() || args.cluster_secret.is_some() || args.tls_ca.is_some() {
        warn!("--advertise, --cluster-secret and --tls-ca apply only to cluster members");
    }
    let db = Arc::new(open_db(&args.data_dir, args)?);
    let config = server_config(args)?;
    let listen = args
        .listen
        .unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], strata_protocol::DEFAULT_PORT)));
    let runtime = runtime()?;
    runtime.block_on(async {
        let (listener, shutdown) = listen_with_signals(&listen.to_string()).await?;
        let stop = broadcast(shutdown);
        let metrics = spawn_metrics(args, &config, &db, None, &stop).await?;
        serve(listener, Arc::clone(&db), config, stopped(stop)).await;
        if let Some(metrics) = metrics {
            let _ = metrics.await;
        }
        Ok::<_, Box<dyn Error>>(())
    })?;
    // Waits for any storage call still running on the blocking pool.
    drop(runtime);
    close_db(db);
    Ok(())
}

const KV_DIR: &str = "kv";
const RAFT_DIR: &str = "raft";

fn run_member(args: &Args, id: NodeId) -> Result<(), Box<dyn Error>> {
    if id == 0 {
        return Err("node ids start at 1".into());
    }
    let mut members = BTreeMap::new();
    for (member, addr) in &args.cluster {
        if members.insert(*member, addr.clone()).is_some() {
            return Err(format!("node {member} is listed twice in --cluster").into());
        }
    }
    let own_addr = if args.join {
        args.advertise.clone().expect("clap requires --advertise")
    } else if members.is_empty() {
        return Err("--node-id needs --cluster, or --join for a new member".into());
    } else {
        members
            .get(&id)
            .cloned()
            .ok_or_else(|| format!("--node-id {id} is not one of the --cluster members"))?
    };
    if args.data_dir.join("MANIFEST").exists() {
        return Err(format!(
            "{} holds a standalone database; a cluster member needs a directory of its own",
            args.data_dir.display()
        )
        .into());
    }

    let db = Arc::new(open_db(&args.data_dir.join(KV_DIR), args)?);
    let mut node_config = NodeConfig::new(id, members)
        .advertise(args.advertise.clone().unwrap_or_else(|| own_addr.clone()))
        .tick(Duration::from_millis(args.raft_tick))
        .sync(matches!(args.durability, DurabilityArg::Sync))
        .snapshots(args.snapshot_entries, args.snapshot_entries / 10);
    if let Some(secret) = &args.cluster_secret {
        node_config = node_config.cluster_secret(secret.as_bytes());
    }
    match (&args.tls_cert, &args.tls_ca) {
        (Some(_), Some(ca)) => node_config = node_config.tls(tls::client_config(ca)?),
        (Some(_), None) => {
            return Err("a cluster member that serves TLS needs --tls-ca to dial its peers".into());
        }
        _ => {}
    }
    let config = server_config(args)?;
    let listen = args.listen.map_or(own_addr, |addr| addr.to_string());
    let runtime = runtime()?;
    let node = runtime.block_on(async {
        let (listener, shutdown) = listen_with_signals(&listen).await?;
        let stop = broadcast(shutdown);
        let node = Node::start(node_config, Arc::clone(&db), &args.data_dir.join(RAFT_DIR))
            .map_err(|err| format!("cannot start the Raft node: {err}"))?;
        let metrics = spawn_metrics(args, &config, &db, Some(&node), &stop).await?;
        serve_node(listener, Arc::clone(&node), config, stopped(stop)).await;
        if let Some(metrics) = metrics {
            let _ = metrics.await;
        }
        Ok::<_, Box<dyn Error>>(node)
    })?;
    // Stops the Raft thread and saves how far the log is applied.
    node.stop();
    drop(node);
    drop(runtime);
    close_db(db);
    Ok(())
}

fn open_db(dir: &Path, args: &Args) -> Result<Db, Box<dyn Error>> {
    let durability = match args.durability {
        DurabilityArg::Sync => Durability::Sync,
        DurabilityArg::Buffered => Durability::Buffered,
    };
    let options = Options::default()
        .durability(durability)
        .block_cache_size(args.block_cache_mb.saturating_mul(1024 * 1024))
        .compression(!args.no_compression);
    let db =
        Db::open(dir, &options).map_err(|err| format!("cannot open {}: {err}", dir.display()))?;
    let report = db.recovery_report();
    info!(
        dir = %dir.display(),
        records_replayed = report.records_replayed,
        "database opened"
    );
    if let Some(path) = &report.discarded_tail {
        warn!(
            bytes = report.truncated_bytes,
            copy = %path.display(),
            "cut a torn write from the end of the log"
        );
    }
    Ok(db)
}

fn server_config(args: &Args) -> Result<Config, Box<dyn Error>> {
    let mut config = Config::default()
        .max_connections(args.max_connections as usize)
        .idle_timeout(Duration::from_secs(args.idle_timeout));
    if let (Some(cert), Some(key)) = (&args.tls_cert, &args.tls_key) {
        config = config.tls(tls::server_config(cert, key)?);
        info!("serving TLS");
    }
    if let Some(token) = &args.auth_token {
        if token.is_empty() {
            return Err("--auth-token is empty".into());
        }
        config = config.auth_token(token.as_bytes());
    }
    if let Some(dir) = &args.backup_dir {
        config = config.backup_dir(dir);
    }
    Ok(config)
}

/// Starts serving metrics, if asked to, until `stop`.
async fn spawn_metrics(
    args: &Args,
    config: &Config,
    db: &Arc<Db>,
    node: Option<&Arc<Node>>,
    stop: &watch::Receiver<bool>,
) -> Result<Option<tokio::task::JoinHandle<()>>, Box<dyn Error>> {
    let Some(addr) = args.metrics_listen else {
        return Ok(None);
    };
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|err| format!("cannot listen for metrics on {addr}: {err}"))?;
    info!(
        "serving metrics on http://{}/metrics",
        listener.local_addr()?
    );
    let metrics: Arc<Metrics> = Arc::clone(&config.metrics);
    Ok(Some(tokio::spawn(serve_metrics(
        listener,
        metrics,
        Arc::clone(db),
        node.cloned(),
        stopped(stop.clone()),
    ))))
}

/// Lets several tasks wait for `shutdown`.
fn broadcast(shutdown: impl Future<Output = ()> + Send + 'static) -> watch::Receiver<bool> {
    let (send, receive) = watch::channel(false);
    tokio::spawn(async move {
        shutdown.await;
        send.send_replace(true);
    });
    receive
}

async fn stopped(mut stop: watch::Receiver<bool>) {
    let _ = stop.wait_for(|&stop| stop).await;
}

fn runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
}

/// Installs the signal handlers, then binds `addr`. Signals come first, so a signal never
/// kills a node that is serving.
async fn listen_with_signals(
    addr: &str,
) -> Result<(TcpListener, impl Future<Output = ()> + use<>), Box<dyn Error>> {
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|err| format!("cannot listen on {addr}: {err}"))?;
    info!("listening on {}", listener.local_addr()?);
    let shutdown = async move {
        let name = tokio::select! {
            _ = interrupt.recv() => "SIGINT",
            _ = terminate.recv() => "SIGTERM",
        };
        info!("received {name}; shutting down");
    };
    Ok((listener, shutdown))
}

/// Dropping the last handle waits for the background flush or compaction in progress.
fn close_db(db: Arc<Db>) {
    if let Ok(db) = Arc::try_unwrap(db) {
        drop(db);
        info!("database closed");
    } else {
        warn!("database still in use at exit");
    }
}

fn error_chain(err: &dyn Error) -> String {
    let mut message = err.to_string();
    let mut source = err.source();
    while let Some(err) = source {
        message.push_str(": ");
        message.push_str(&err.to_string());
        source = err.source();
    }
    message
}
