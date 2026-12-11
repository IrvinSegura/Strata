//! Counters for monitoring, and a small HTTP endpoint that serves them.
//!
//! [`serve_metrics`] answers `GET /metrics` with every counter in the Prometheus text
//! format, and `GET /health` with `200 ok` while the node runs (`503` once a cluster
//! member has failed). It speaks just enough HTTP/1.1 for scrapers and load balancers:
//! one request per connection.

use std::fmt::Write as _;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use strata_protocol::Request;
use strata_storage::Db;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio::time::timeout;
use tracing::debug;

use crate::cluster::Node;
use crate::role_name;

/// How long a metrics client may take to send its request and read the answer.
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);
/// The longest request head read.
const MAX_HEAD: usize = 8 * 1024;
/// Metrics connections served at once.
const MAX_HTTP_CONNECTIONS: usize = 16;

/// The kinds of request counted apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Op {
    Get,
    Put,
    Delete,
    Scan,
    Admin,
}

impl Op {
    const ALL: [Op; 5] = [Op::Get, Op::Put, Op::Delete, Op::Scan, Op::Admin];

    pub(crate) fn of(request: &Request) -> Op {
        match request {
            Request::Get { .. } => Op::Get,
            Request::Put { .. } => Op::Put,
            Request::Delete { .. } => Op::Delete,
            Request::Scan { .. } => Op::Scan,
            _ => Op::Admin,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Op::Get => "get",
            Op::Put => "put",
            Op::Delete => "delete",
            Op::Scan => "scan",
            Op::Admin => "admin",
        }
    }
}

#[derive(Debug, Default)]
struct OpCounters {
    requests: AtomicU64,
    errors: AtomicU64,
    micros: AtomicU64,
}

/// A server's counters. Share one between [`serve`](crate::serve) (through
/// [`Config::metrics`](crate::Config::metrics)) and [`serve_metrics`].
#[derive(Debug, Default)]
pub struct Metrics {
    connections: AtomicU64,
    open: AtomicU64,
    auth_failures: AtomicU64,
    ops: [OpCounters; Op::ALL.len()],
}

impl Metrics {
    /// Counters at zero.
    pub fn new() -> Arc<Metrics> {
        Arc::default()
    }

    /// Client connections open now.
    pub fn open_connections(&self) -> u64 {
        self.open.load(Ordering::Relaxed)
    }

    /// Requests answered since the start.
    pub fn requests(&self) -> u64 {
        self.ops
            .iter()
            .map(|op| op.requests.load(Ordering::Relaxed))
            .sum()
    }

    pub(crate) fn opened(&self) {
        self.connections.fetch_add(1, Ordering::Relaxed);
        self.open.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn closed(&self) {
        self.open.fetch_sub(1, Ordering::Relaxed);
    }

    pub(crate) fn auth_failed(&self) {
        self.auth_failures.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record(&self, op: Op, elapsed: Duration, failed: bool) {
        let counters = &self.ops[op as usize];
        counters.requests.fetch_add(1, Ordering::Relaxed);
        if failed {
            counters.errors.fetch_add(1, Ordering::Relaxed);
        }
        let micros = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
        counters.micros.fetch_add(micros, Ordering::Relaxed);
    }

    /// Every counter, and the state of `db` and `node`, in the Prometheus text format.
    // A flat list of metrics: longer, not harder to read.
    #[allow(clippy::too_many_lines)]
    pub fn render(&self, db: &Db, node: Option<&Node>) -> String {
        let mut out = String::new();
        let mut metric = |name: &str, kind: &str, help: &str, samples: &[(String, f64)]| {
            let _ = writeln!(out, "# HELP strata_{name} {help}");
            let _ = writeln!(out, "# TYPE strata_{name} {kind}");
            for (labels, value) in samples {
                let _ = writeln!(out, "strata_{name}{labels} {value}");
            }
        };
        let one = |value: u64| [(String::new(), as_f64(value))];
        let per_op = |pick: fn(&OpCounters) -> u64, scale: f64| {
            Op::ALL
                .iter()
                .map(|&op| {
                    let value = as_f64(pick(&self.ops[op as usize])) * scale;
                    (format!("{{op=\"{}\"}}", op.name()), value)
                })
                .collect::<Vec<_>>()
        };

        metric(
            "connections_total",
            "counter",
            "Client connections accepted.",
            &one(self.connections.load(Ordering::Relaxed)),
        );
        metric(
            "connections_open",
            "gauge",
            "Client connections open now.",
            &one(self.open.load(Ordering::Relaxed)),
        );
        metric(
            "auth_failures_total",
            "counter",
            "Wrong access tokens presented.",
            &one(self.auth_failures.load(Ordering::Relaxed)),
        );
        metric(
            "requests_total",
            "counter",
            "Requests answered, by kind.",
            &per_op(|op| op.requests.load(Ordering::Relaxed), 1.0),
        );
        metric(
            "request_errors_total",
            "counter",
            "Requests answered with an error, by kind.",
            &per_op(|op| op.errors.load(Ordering::Relaxed), 1.0),
        );
        metric(
            "request_seconds_total",
            "counter",
            "Time spent answering requests, by kind.",
            &per_op(|op| op.micros.load(Ordering::Relaxed), 1e-6),
        );

        if let Some(stats) = db.cache_stats() {
            metric(
                "block_cache_hits_total",
                "counter",
                "Block cache lookups that found the block.",
                &one(stats.hits),
            );
            metric(
                "block_cache_misses_total",
                "counter",
                "Block cache lookups that read the block from disk.",
                &one(stats.misses),
            );
            metric(
                "block_cache_bytes",
                "gauge",
                "Bytes held by the block cache.",
                &one(stats.bytes),
            );
        }
        if let Ok(levels) = db.tables_per_level() {
            let samples: Vec<_> = levels
                .iter()
                .enumerate()
                .map(|(level, &count)| (format!("{{level=\"{level}\"}}"), as_f64(usize_u64(count))))
                .collect();
            metric("sstables", "gauge", "SSTables, by level.", &samples);
        }

        if let Some(node) = node {
            let status = node.status();
            let role = role_name(status.role);
            metric(
                "raft_role",
                "gauge",
                "1 for the node's current Raft role.",
                &[(format!("{{role=\"{role}\"}}"), 1.0)],
            );
            metric(
                "raft_term",
                "gauge",
                "The current Raft term.",
                &one(status.term),
            );
            metric(
                "raft_commit_index",
                "gauge",
                "The highest log entry known to be committed.",
                &one(status.commit),
            );
            metric(
                "raft_applied_index",
                "gauge",
                "The highest log entry applied to the database.",
                &one(status.applied),
            );
            metric(
                "raft_last_index",
                "gauge",
                "The last log entry.",
                &one(status.last_index),
            );
            metric(
                "raft_snapshot_index",
                "gauge",
                "The last entry covered by the latest snapshot.",
                &one(status.snapshot),
            );
            metric(
                "raft_members",
                "gauge",
                "Members of the cluster, as this node sees them.",
                &one(usize_u64(status.members.len())),
            );
            metric(
                "raft_failed",
                "gauge",
                "1 if the node failed and must be restarted.",
                &one(u64::from(status.failure.is_some())),
            );
        }
        out
    }
}

#[allow(clippy::cast_precision_loss)]
fn as_f64(value: u64) -> f64 {
    value as f64
}

fn usize_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

/// Serves `/metrics` and `/health` on `listener` until `shutdown` completes.
pub async fn serve_metrics(
    listener: TcpListener,
    metrics: Arc<Metrics>,
    db: Arc<Db>,
    node: Option<Arc<Node>>,
    shutdown: impl Future<Output = ()>,
) {
    let mut shutdown = std::pin::pin!(shutdown);
    let mut connections = JoinSet::new();
    loop {
        while connections.try_join_next().is_some() {}
        let accepted = tokio::select! {
            () = &mut shutdown => break,
            accepted = listener.accept() => accepted,
        };
        let Ok((stream, peer)) = accepted else {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        if connections.len() >= MAX_HTTP_CONNECTIONS {
            continue;
        }
        let (metrics, db, node) = (Arc::clone(&metrics), Arc::clone(&db), node.clone());
        connections.spawn(async move {
            let answer = answer(stream, &metrics, &db, node.as_deref());
            if let Err(err) = timeout(HTTP_TIMEOUT, answer).await.unwrap_or_else(|_| {
                Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "metrics client was too slow",
                ))
            }) {
                debug!(%peer, %err, "metrics connection failed");
            }
        });
    }
    connections.shutdown().await;
}

async fn answer(
    mut stream: TcpStream,
    metrics: &Metrics,
    db: &Db,
    node: Option<&Node>,
) -> std::io::Result<()> {
    let mut head = Vec::new();
    let mut buf = [0; 1024];
    while !head.windows(4).any(|window| window == b"\r\n\r\n") {
        let read = stream.read(&mut buf).await?;
        if read == 0 || head.len() + read > MAX_HEAD {
            break;
        }
        head.extend_from_slice(&buf[..read]);
    }
    let line = head.split(|&byte| byte == b'\r').next().unwrap_or_default();
    let mut parts = line.split(|&byte| byte == b' ');
    let (method, path) = (parts.next(), parts.next());
    let (status, body) = match (method, path) {
        (Some(b"GET"), Some(b"/metrics")) => ("200 OK", metrics.render(db, node)),
        (Some(b"GET"), Some(b"/health")) => match node.and_then(|node| node.status().failure) {
            None => ("200 OK", "ok\n".to_owned()),
            Some(failure) => ("503 Service Unavailable", format!("failed: {failure}\n")),
        },
        (Some(b"GET"), _) => ("404 Not Found", "not found\n".to_owned()),
        _ => ("405 Method Not Allowed", "only GET is served\n".to_owned()),
    };
    let response = format!(
        "HTTP/1.1 {status}\r\ncontent-type: text/plain; version=0.0.4; charset=utf-8\r\n\
         content-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.shutdown().await
}
