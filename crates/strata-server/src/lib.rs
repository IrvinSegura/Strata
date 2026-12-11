//! Strata's network server: serves a [`Db`] over the protocol in [`strata_protocol`],
//! either alone with [`serve`] or replicated across a Raft cluster with [`serve_node`].
//!
//! Each connection gets its own task. Requests on one connection run one at a time, in
//! order, and storage calls run on Tokio's blocking pool, since a durable write waits for
//! `fdatasync`. Responses to pipelined requests are flushed together once no more
//! requests are waiting in the read buffer.
//!
//! In a cluster, the same port also takes connections from the other members, told apart
//! by their handshake (see the `peer` module). Only the leader serves reads and writes;
//! other members answer [`Response::NotLeader`] with the leader's address.
//!
//! With [`Config::tls`], every connection, clients' and peers', starts with a TLS
//! handshake. With [`Config::auth_token`], clients must present the token
//! ([`Request::Auth`]) before any request but `Ping`. Counters for monitoring are kept in
//! [`Metrics`] and served by [`serve_metrics`].
//!
//! ```no_run
//! use std::sync::Arc;
//!
//! use strata_server::{Config, serve};
//! use strata_storage::{Db, Options};
//! use tokio::net::TcpListener;
//!
//! # async fn demo() -> Result<(), Box<dyn std::error::Error>> {
//! let db = Arc::new(Db::open("data", &Options::default())?);
//! let listener = TcpListener::bind("127.0.0.1:7379").await?;
//! serve(listener, db, Config::default(), async {
//!     tokio::signal::ctrl_c().await.ok();
//! })
//! .await;
//! # Ok(())
//! # }
//! ```

mod cluster;
mod command;
mod metrics;
mod peer;
pub mod replica;
mod snapshot;

pub use cluster::{Node, NodeConfig, NodeStatus, StartError};
pub use command::Command;
pub use metrics::{Metrics, serve_metrics};
pub use replica::{APPLIED_KEY, ClusterError, RESERVED_PREFIX, Replica};
pub use strata_raft::{Membership, MembershipChange, NodeId, Role};

use std::fmt;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::{Duration, Instant};

use ring::hmac;
use ring::rand::{SecureRandom, SystemRandom};
use strata_protocol::tls::{self, Stream};
use strata_protocol::{
    DecodeError, ErrorCode, FrameError, HANDSHAKE_LEN, MAX_FRAME_LEN, MAX_SCAN_LIMIT, MIN_VERSION,
    Request, Response, VERSION,
};
use strata_storage::{Db, Error as DbError, MAX_KEY_LEN, MAX_VALUE_LEN};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader, BufWriter, ReadHalf, WriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;
use tokio::time::timeout;
use tokio_rustls::rustls::ServerConfig;
use tracing::{debug, error, info, warn};

use crate::metrics::Op;

// The largest put the storage engine accepts must fit in one frame: id, kind, and two
// length-prefixed byte strings.
const _: () = assert!(MAX_FRAME_LEN as usize >= 8 + 1 + 4 + MAX_KEY_LEN + 4 + MAX_VALUE_LEN);

/// Bytes of keys and values a scan page holds, unless its first pair alone is larger.
const SCAN_PAGE_BYTES: usize = 4 * 1024 * 1024;
// A page of one maximal pair, plus the key it continues from, fits in a frame.
const _: () =
    assert!(MAX_FRAME_LEN as usize >= 8 + 1 + 4 + 2 * (4 + MAX_KEY_LEN) + 4 + MAX_VALUE_LEN + 4);
/// The longest name of a checkpoint directory.
const MAX_CHECKPOINT_NAME: usize = 255;

/// Pause after an `accept` failure such as running out of file descriptors, so the loop
/// does not spin while the condition lasts.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(100);

/// Server settings.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Config {
    /// Connections served at once. Further clients wait in the listen backlog until one
    /// closes. Each connection may buffer one request of up to 17 MiB. Defaults to 1024.
    pub max_connections: usize,
    /// How long a connection may take to send its next request, handshake included,
    /// before the server closes it. Defaults to 5 minutes.
    pub idle_timeout: Duration,
    /// How long writing a response may take before the server gives up on a client that
    /// is not reading. Defaults to 30 seconds.
    pub write_timeout: Duration,
    /// TLS settings: when set, every connection must start with a TLS handshake. In a
    /// cluster, the members dial each other with TLS too, so each needs
    /// [`NodeConfig::tls`]. Defaults to none.
    pub tls: Option<Arc<ServerConfig>>,
    /// The token clients must present before any request but `Ping`. Defaults to none.
    pub auth_token: Option<AuthToken>,
    /// Where [`Request::Checkpoint`] writes backups; without it, they are refused.
    /// Defaults to none.
    pub backup_dir: Option<PathBuf>,
    /// The counters this server updates. Defaults to fresh ones.
    pub metrics: Arc<Metrics>,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            max_connections: 1024,
            idle_timeout: Duration::from_secs(300),
            write_timeout: Duration::from_secs(30),
            tls: None,
            auth_token: None,
            backup_dir: None,
            metrics: Metrics::new(),
        }
    }
}

/// An access token, kept so that checking a guess takes the same time whatever it is.
#[derive(Clone)]
pub struct AuthToken {
    key: hmac::Key,
    tag: hmac::Tag,
}

impl AuthToken {
    /// Wraps `token`.
    ///
    /// # Panics
    ///
    /// If the system random number generator fails.
    pub fn new(token: &[u8]) -> AuthToken {
        let mut secret = [0; 32];
        SystemRandom::new()
            .fill(&mut secret)
            .expect("the system random number generator works");
        let key = hmac::Key::new(hmac::HMAC_SHA256, &secret);
        let tag = hmac::sign(&key, token);
        AuthToken { key, tag }
    }

    /// Whether `guess` is the token.
    pub fn verify(&self, guess: &[u8]) -> bool {
        hmac::verify(&self.key, guess, self.tag.as_ref()).is_ok()
    }
}

impl fmt::Debug for AuthToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AuthToken(..)")
    }
}

impl Config {
    /// Sets [`Config::max_connections`].
    ///
    /// # Panics
    ///
    /// If `max` is zero or larger than Tokio's semaphore allows.
    #[must_use]
    pub fn max_connections(mut self, max: usize) -> Self {
        assert!(
            (1..=Semaphore::MAX_PERMITS).contains(&max),
            "max_connections must be between 1 and {}",
            Semaphore::MAX_PERMITS
        );
        self.max_connections = max;
        self
    }

    /// Sets [`Config::idle_timeout`].
    #[must_use]
    pub fn idle_timeout(mut self, timeout: Duration) -> Self {
        self.idle_timeout = timeout;
        self
    }

    /// Sets [`Config::write_timeout`].
    #[must_use]
    pub fn write_timeout(mut self, timeout: Duration) -> Self {
        self.write_timeout = timeout;
        self
    }

    /// Sets [`Config::tls`].
    #[must_use]
    pub fn tls(mut self, config: Arc<ServerConfig>) -> Self {
        self.tls = Some(config);
        self
    }

    /// Sets [`Config::auth_token`].
    #[must_use]
    pub fn auth_token(mut self, token: &[u8]) -> Self {
        self.auth_token = Some(AuthToken::new(token));
        self
    }

    /// Sets [`Config::backup_dir`].
    #[must_use]
    pub fn backup_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.backup_dir = Some(dir.into());
        self
    }

    /// Sets [`Config::metrics`].
    #[must_use]
    pub fn metrics(mut self, metrics: Arc<Metrics>) -> Self {
        self.metrics = metrics;
        self
    }
}

/// What requests are served from.
#[derive(Debug, Clone)]
enum Backend {
    /// A database served alone. Puts and deletes hold the lock shared, a compare-and-set
    /// holds it alone, so no write comes between its read and its write.
    Standalone(Arc<Db>, Arc<RwLock<()>>),
    Cluster(Arc<Node>),
}

/// Serves `db` on `listener` until `shutdown` completes.
///
/// On shutdown the server stops accepting connections, closes idle ones, lets every
/// request already being executed finish and its response be sent, and returns once all
/// connections are closed. A request still arriving when shutdown starts is dropped
/// unanswered, so the client knows it was not acknowledged.
pub async fn serve(
    listener: TcpListener,
    db: Arc<Db>,
    config: Config,
    shutdown: impl Future<Output = ()>,
) {
    let backend = Backend::Standalone(db, Arc::new(RwLock::new(())));
    serve_backend(listener, backend, config, shutdown).await;
}

/// Serves cluster member `node` on `listener` until `shutdown` completes: clients, and
/// the other members' Raft connections. Shuts down like [`serve`]; the node itself keeps
/// running until [`Node::stop`].
pub async fn serve_node(
    listener: TcpListener,
    node: Arc<Node>,
    config: Config,
    shutdown: impl Future<Output = ()>,
) {
    serve_backend(listener, Backend::Cluster(node), config, shutdown).await;
}

async fn serve_backend(
    listener: TcpListener,
    backend: Backend,
    config: Config,
    shutdown: impl Future<Output = ()>,
) {
    let config = Arc::new(config);
    let permits = Arc::new(Semaphore::new(config.max_connections));
    let (stop, stopped) = watch::channel(false);
    let mut connections = JoinSet::new();
    let mut shutdown = std::pin::pin!(shutdown);

    loop {
        // Reap finished connections so the set does not grow without bound.
        while let Some(result) = connections.try_join_next() {
            log_panic(result);
        }

        let permit = if let Ok(permit) = Arc::clone(&permits).try_acquire_owned() {
            permit
        } else {
            warn!(
                max = config.max_connections,
                "connection limit reached; new clients wait until one closes"
            );
            tokio::select! {
                () = &mut shutdown => break,
                permit = Arc::clone(&permits).acquire_owned() => {
                    // Fails only if the semaphore is closed, which it never is.
                    let Ok(permit) = permit else { break };
                    permit
                }
            }
        };

        let (stream, peer) = tokio::select! {
            () = &mut shutdown => break,
            accepted = listener.accept() => match accepted {
                Ok(accepted) => accepted,
                Err(err) if is_per_connection(&err) => {
                    debug!(%err, "accept failed for one connection");
                    continue;
                }
                Err(err) => {
                    error!(%err, "accept failed");
                    tokio::select! {
                        () = &mut shutdown => break,
                        () = tokio::time::sleep(ACCEPT_BACKOFF) => continue,
                    }
                }
            },
        };

        let connection = Connection {
            backend: backend.clone(),
            authenticated: config.auth_token.is_none(),
            config: Arc::clone(&config),
            stop: stopped.clone(),
            peer,
            close: false,
        };
        connections.spawn(async move {
            debug!(%peer, "connection opened");
            match connection.run(stream).await {
                Ok(()) => debug!(%peer, "connection closed"),
                Err(err) => debug!(%peer, %err, "connection closed with an error"),
            }
            drop(permit);
        });
    }

    while let Some(result) = connections.try_join_next() {
        log_panic(result);
    }
    info!(
        connections = connections.len(),
        "stopped accepting connections; waiting for open ones to finish"
    );
    drop(listener);
    // Receivers treat a dropped sender as a stop too, but say it explicitly.
    stop.send_replace(true);
    while let Some(result) = connections.join_next().await {
        log_panic(result);
    }
}

/// Accept errors that concern only the connection being accepted.
fn is_per_connection(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::Interrupted
    )
}

fn log_panic(result: Result<(), tokio::task::JoinError>) {
    if let Err(err) = result {
        error!(%err, "connection task failed");
    }
}

/// Why a connection was closed early.
#[derive(Debug)]
enum ConnectionError {
    Io(io::Error),
    Tls(io::Error),
    Frame(FrameError),
    NotStrata,
    UnsupportedVersion(u8),
    Peer(String),
    IdleTimeout,
    WriteTimeout,
}

impl std::fmt::Display for ConnectionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConnectionError::Io(err) => write!(f, "{err}"),
            ConnectionError::Tls(err) => write!(f, "TLS handshake failed: {err}"),
            ConnectionError::Frame(err) => write!(f, "{err}"),
            ConnectionError::NotStrata => f.write_str("client did not send a Strata handshake"),
            ConnectionError::UnsupportedVersion(version) => {
                write!(f, "client speaks unsupported protocol version {version}")
            }
            ConnectionError::Peer(reason) => write!(f, "peer connection refused: {reason}"),
            ConnectionError::IdleTimeout => f.write_str("client was idle for too long"),
            ConnectionError::WriteTimeout => f.write_str("client stopped reading responses"),
        }
    }
}

impl From<io::Error> for ConnectionError {
    fn from(err: io::Error) -> Self {
        ConnectionError::Io(err)
    }
}

/// What the first bytes of a connection announced.
enum Hello {
    /// A client speaking a version this server serves.
    Client,
    /// A client speaking another version; it was told ours and the connection closes.
    OtherVersion,
    /// Another cluster member.
    Peer { version: u8 },
}

type Reader = BufReader<ReadHalf<Stream>>;
type Writer = BufWriter<WriteHalf<Stream>>;

struct Connection {
    backend: Backend,
    config: Arc<Config>,
    stop: watch::Receiver<bool>,
    peer: SocketAddr,
    /// Whether the client presented the access token, or none is needed.
    authenticated: bool,
    /// Set to close the connection after the current response.
    close: bool,
}

impl Connection {
    async fn run(self, tcp: TcpStream) -> Result<(), ConnectionError> {
        let metrics = Arc::clone(&self.config.metrics);
        metrics.opened();
        let result = self.serve(tcp).await;
        metrics.closed();
        result
    }

    async fn serve(mut self, tcp: TcpStream) -> Result<(), ConnectionError> {
        tcp.set_nodelay(true)?;
        let stream = match &self.config.tls {
            Some(config) => timeout(
                self.config.idle_timeout,
                tls::accept(Arc::clone(config), tcp),
            )
            .await
            .map_err(|_| ConnectionError::IdleTimeout)?
            .map_err(ConnectionError::Tls)?,
            None => Stream::Plain(tcp),
        };
        let (reader, writer) = tokio::io::split(stream);
        let mut reader = BufReader::new(reader);
        let mut writer = BufWriter::new(writer);

        match self.handshake(&mut reader, &mut writer).await? {
            Hello::Client => {}
            Hello::OtherVersion => return Ok(()),
            Hello::Peer { version } => return self.run_peer(version, reader, writer).await,
        }

        let mut frame = Vec::new();
        let mut out = Vec::new();
        loop {
            let read = tokio::select! {
                biased;
                _ = self.stop.wait_for(|&stop| stop) => break,
                read = timeout(
                    self.config.idle_timeout,
                    strata_protocol::read_frame(&mut reader, &mut frame),
                ) => read,
            };
            let (id, response, keep_open) = match read {
                Err(_) => return Err(ConnectionError::IdleTimeout),
                Ok(Ok(false)) => break,
                Ok(Ok(true)) => {
                    let (id, response) = self.respond(&frame).await;
                    (id, response, !self.close)
                }
                // The rest of the frame was not read, so the stream is no longer at a frame
                // boundary: answer, then close.
                Ok(Err(err @ FrameError::TooLarge { .. })) => {
                    let response = error_response(ErrorCode::BadRequest, err.to_string());
                    (0, response, false)
                }
                Ok(Err(err)) => return Err(ConnectionError::Frame(err)),
            };

            out.clear();
            if let Err(err) = strata_protocol::encode_response(id, &response, &mut out) {
                let response = error_response(ErrorCode::Internal, err.to_string());
                strata_protocol::encode_response(id, &response, &mut out)
                    .expect("an error response fits in a frame");
            }
            // With more requests already buffered, keep their responses together.
            let flush = !keep_open || reader.buffer().is_empty();
            self.send(&mut writer, &out, flush).await?;
            if !keep_open {
                break;
            }
        }
        self.send(&mut writer, &[], true).await?;
        timeout(self.config.write_timeout, writer.shutdown())
            .await
            .map_err(|_| ConnectionError::WriteTimeout)??;
        Ok(())
    }

    /// Reads the first bytes of the connection and, for a client, answers its handshake.
    async fn handshake(
        &self,
        reader: &mut Reader,
        writer: &mut Writer,
    ) -> Result<Hello, ConnectionError> {
        let mut hello = [0; HANDSHAKE_LEN];
        timeout(self.config.idle_timeout, reader.read_exact(&mut hello))
            .await
            .map_err(|_| ConnectionError::IdleTimeout)??;
        if hello[..peer::PEER_MAGIC.len()] == peer::PEER_MAGIC {
            return Ok(Hello::Peer { version: hello[4] });
        }
        let version = strata_protocol::parse_handshake(&hello).ok_or(ConnectionError::NotStrata)?;
        // An older client is answered in its own version, whose requests are a subset.
        let supported = (MIN_VERSION..=VERSION).contains(&version);
        let answer = if supported { version } else { VERSION };
        self.send(writer, &strata_protocol::handshake(answer), true)
            .await?;
        if supported {
            Ok(Hello::Client)
        } else {
            debug!(peer = %self.peer, "{}", ConnectionError::UnsupportedVersion(version));
            Ok(Hello::OtherVersion)
        }
    }

    /// Reads Raft messages from another member and hands them to the node.
    async fn run_peer(
        mut self,
        version: u8,
        mut reader: Reader,
        mut writer: Writer,
    ) -> Result<(), ConnectionError> {
        let Backend::Cluster(node) = self.backend.clone() else {
            return Err(ConnectionError::Peer(
                "this server is not a cluster member".to_owned(),
            ));
        };
        let limit = self.config.idle_timeout.min(self.config.write_timeout);
        let from = match peer::answer(&mut reader, &mut writer, version, &node, limit).await {
            Ok((from, addr)) => {
                node.learn_address(from, addr);
                from
            }
            Err(peer::HandshakeError::Io(err)) => return Err(err.into()),
            Err(peer::HandshakeError::Refused(reason)) => {
                warn!(peer = %self.peer, %reason, "refused a peer connection");
                return Err(ConnectionError::Peer(reason));
            }
        };

        let mut frame = Vec::new();
        loop {
            let read = tokio::select! {
                biased;
                _ = self.stop.wait_for(|&stop| stop) => return Ok(()),
                read = timeout(
                    self.config.idle_timeout,
                    strata_protocol::read_frame(&mut reader, &mut frame),
                ) => read,
            };
            match read {
                Err(_) => return Err(ConnectionError::IdleTimeout),
                Ok(Ok(false)) => return Ok(()),
                Ok(Ok(true)) => {}
                Ok(Err(err)) => return Err(ConnectionError::Frame(err)),
            }
            let message = strata_raft::Message::decode(&frame)
                .map_err(|err| ConnectionError::Peer(err.to_string()))?;
            if message.from != from || message.to != node.id() {
                return Err(ConnectionError::Peer(format!(
                    "node {from} sent a message from {} to {}",
                    message.from, message.to
                )));
            }
            node.deliver(message);
        }
    }

    async fn send(
        &self,
        writer: &mut Writer,
        bytes: &[u8],
        flush: bool,
    ) -> Result<(), ConnectionError> {
        let write = async {
            writer.write_all(bytes).await?;
            if flush {
                writer.flush().await?;
            }
            Ok::<_, io::Error>(())
        };
        timeout(self.config.write_timeout, write)
            .await
            .map_err(|_| ConnectionError::WriteTimeout)??;
        Ok(())
    }

    /// Decodes and executes one request, returning the id to answer with and the answer.
    async fn respond(&mut self, frame: &[u8]) -> (u64, Response) {
        match strata_protocol::decode_request(frame) {
            Ok((id, request)) => {
                let started = Instant::now();
                let op = Op::of(&request);
                let response = self.execute(request).await;
                let failed = matches!(response, Response::Error { .. });
                self.config.metrics.record(op, started.elapsed(), failed);
                (id, response)
            }
            Err(err) => {
                let code = match err {
                    DecodeError::UnknownRequest(_) => ErrorCode::UnknownRequest,
                    _ => ErrorCode::BadRequest,
                };
                debug!(peer = %self.peer, %err, "undecodable request");
                let id = strata_protocol::peek_id(frame).unwrap_or(0);
                (id, error_response(code, err.to_string()))
            }
        }
    }

    async fn execute(&mut self, request: Request) -> Response {
        match request {
            Request::Ping => return Response::Ok,
            Request::Auth { token } => return self.authenticate(&token),
            _ if !self.authenticated => {
                return error_response(
                    ErrorCode::Unauthenticated,
                    "this server needs an access token: send it first".to_owned(),
                );
            }
            Request::Status => return self.status(),
            Request::Checkpoint { name } => return self.checkpoint(name).await,
            _ => {}
        }
        match &self.backend {
            Backend::Standalone(db, writes) => match request {
                Request::AddMember { .. } | Request::RemoveMember { .. } => error_response(
                    ErrorCode::InvalidArgument,
                    "this server is not a cluster member".to_owned(),
                ),
                request => {
                    let writes = Some(Arc::clone(writes));
                    self.execute_on(Arc::clone(db), writes, request).await
                }
            },
            Backend::Cluster(node) => self.execute_in_cluster(node, request).await,
        }
    }

    fn authenticate(&mut self, token: &[u8]) -> Response {
        match &self.config.auth_token {
            Some(expected) if !expected.verify(token) => {
                self.config.metrics.auth_failed();
                warn!(peer = %self.peer, "a client presented a wrong access token");
                // One guess per connection, so guessing costs a handshake each time.
                self.close = true;
                error_response(ErrorCode::Unauthenticated, "wrong access token".to_owned())
            }
            _ => {
                self.authenticated = true;
                Response::Ok
            }
        }
    }

    /// The server's state, as named fields.
    fn status(&self) -> Response {
        let field = |name: &str, value: String| (name.to_owned(), value);
        let mut fields = vec![field("version", env!("CARGO_PKG_VERSION").to_owned())];
        let db = match &self.backend {
            Backend::Standalone(db, _) => {
                fields.push(field("mode", "standalone".to_owned()));
                db
            }
            Backend::Cluster(node) => {
                let status = node.status();
                let members = status
                    .members
                    .iter()
                    .map(|(id, addr)| format!("{id}={addr}"))
                    .collect::<Vec<_>>()
                    .join(",");
                let leader = status.leader.map_or_else(String::new, |id| id.to_string());
                let leader_address = status
                    .leader
                    .and_then(|id| node.address(id))
                    .unwrap_or_default();
                fields.extend([
                    field("mode", "cluster".to_owned()),
                    field("id", node.id().to_string()),
                    field("role", role_name(status.role).to_owned()),
                    field("term", status.term.to_string()),
                    field("leader", leader),
                    field("leader_address", leader_address),
                    field("members", members),
                    field("commit", status.commit.to_string()),
                    field("applied", status.applied.to_string()),
                    field("last_index", status.last_index.to_string()),
                    field("snapshot", status.snapshot.to_string()),
                    field("failure", status.failure.unwrap_or_default()),
                ]);
                node.db()
            }
        };
        let metrics = &self.config.metrics;
        fields.push(field("connections", metrics.open_connections().to_string()));
        fields.push(field("requests", metrics.requests().to_string()));
        if let Ok(levels) = db.tables_per_level() {
            let levels: Vec<_> = levels.iter().map(ToString::to_string).collect();
            fields.push(field("sstables", levels.join(",")));
        }
        if let Some(stats) = db.cache_stats() {
            fields.extend([
                field("cache_hits", stats.hits.to_string()),
                field("cache_misses", stats.misses.to_string()),
                field("cache_bytes", stats.bytes.to_string()),
                field("cache_capacity", stats.capacity.to_string()),
            ]);
        }
        Response::Status(fields)
    }

    /// Writes a copy of the database under the backup directory.
    async fn checkpoint(&self, name: String) -> Response {
        let Some(dir) = &self.config.backup_dir else {
            return error_response(
                ErrorCode::InvalidArgument,
                "backups are disabled: start the server with a backup directory".to_owned(),
            );
        };
        if let Err(reason) = check_checkpoint_name(&name) {
            return error_response(ErrorCode::InvalidArgument, reason);
        }
        let dest = dir.join(&name);
        let db = match &self.backend {
            Backend::Standalone(db, _) => Arc::clone(db),
            Backend::Cluster(node) => Arc::clone(node.db()),
        };
        let peer = self.peer;
        let work = move || -> Result<(), String> {
            std::fs::create_dir_all(dest.parent().unwrap_or(Path::new(".")))
                .map_err(|err| format!("cannot create the backup directory: {err}"))?;
            if dest.exists() {
                return Err(format!("backup {name} already exists"));
            }
            db.checkpoint(&dest).map_err(|err| {
                error!(%peer, %err, "checkpoint failed");
                format!("checkpoint failed: {err}")
            })?;
            info!(dest = %dest.display(), "wrote a checkpoint");
            Ok(())
        };
        match tokio::task::spawn_blocking(work).await {
            Ok(Ok(())) => Response::Ok,
            Ok(Err(reason)) => error_response(ErrorCode::InvalidArgument, reason),
            Err(err) => {
                error!(peer = %self.peer, %err, "checkpoint panicked");
                error_response(ErrorCode::Internal, "checkpoint panicked".to_owned())
            }
        }
    }

    /// Runs `request` against the database on the blocking pool; a write takes `writes`
    /// if given.
    async fn execute_on(
        &self,
        db: Arc<Db>,
        writes: Option<Arc<RwLock<()>>>,
        request: Request,
    ) -> Response {
        // Every storage call may block: a write waits for fdatasync, a read may hit disk.
        let work = move || execute_blocking(&db, writes.as_deref(), request);
        match tokio::task::spawn_blocking(work).await {
            Ok(response) => response,
            Err(err) => {
                error!(peer = %self.peer, %err, "request handler panicked");
                error_response(ErrorCode::Internal, "request handler panicked".to_owned())
            }
        }
    }

    /// Writes go through the Raft log; reads wait until this node may serve them.
    async fn execute_in_cluster(&self, node: &Arc<Node>, request: Request) -> Response {
        let outcome = match &request {
            Request::Get { key } => {
                if let Err(response) = check_client_key(key) {
                    return response;
                }
                node.read_barrier().await
            }
            Request::Scan { limit, .. } => {
                if *limit == 0 {
                    return scan_limit_error();
                }
                node.read_barrier().await
            }
            Request::AddMember { id, address } => {
                let change = MembershipChange::Add {
                    id: *id,
                    label: address.clone(),
                };
                if address.is_empty() {
                    return error_response(
                        ErrorCode::InvalidArgument,
                        "the new member needs an address".to_owned(),
                    );
                }
                node.change_membership(change).await
            }
            Request::RemoveMember { id } => {
                node.change_membership(MembershipChange::Remove { id: *id })
                    .await
            }
            Request::Put { key, value } => {
                if let Err(response) = check_client_key(key) {
                    return response;
                }
                if let Err(err) = check_value(value) {
                    return storage_error(&err);
                }
                node.write(Command::Put { key, value }.encode()).await
            }
            Request::Delete { key } => {
                if let Err(response) = check_client_key(key) {
                    return response;
                }
                node.write(Command::Delete { key }.encode()).await
            }
            Request::CompareAndSet {
                key,
                expected,
                value,
            } => {
                let command = Command::CompareAndSet {
                    key,
                    expected: expected.as_deref(),
                    value: value.as_deref(),
                };
                if let Err(response) = check_compare_and_set(command) {
                    return response;
                }
                node.write(command.encode()).await
            }
            // Answered before the backend is chosen.
            Request::Ping | Request::Status | Request::Checkpoint { .. } | Request::Auth { .. } => {
                return Response::Ok;
            }
        };
        match outcome {
            Ok(()) if matches!(request, Request::Get { .. } | Request::Scan { .. }) => {
                self.execute_on(Arc::clone(node.db()), None, request).await
            }
            Ok(()) => Response::Ok,
            Err(ClusterError::NotLeader(leader)) => Response::NotLeader {
                leader: leader.and_then(|id| node.address(id)),
            },
            Err(ClusterError::Busy(reason)) => error_response(ErrorCode::Unavailable, reason),
            Err(ClusterError::Invalid(reason)) => {
                error_response(ErrorCode::InvalidArgument, reason)
            }
            Err(ClusterError::Indeterminate) => error_response(
                ErrorCode::Indeterminate,
                "leadership changed before the write committed; it may or may not have \
                 taken effect"
                    .to_owned(),
            ),
            Err(ClusterError::Stopped(reason)) => error_response(
                ErrorCode::Unavailable,
                format!("the cluster node is not running: {reason}"),
            ),
            Err(ClusterError::Mismatch(current)) => Response::Mismatch { current },
        }
    }
}

fn execute_blocking(db: &Db, writes: Option<&RwLock<()>>, request: Request) -> Response {
    let key = match &request {
        Request::Get { key }
        | Request::Put { key, .. }
        | Request::Delete { key }
        | Request::CompareAndSet { key, .. } => Some(key),
        _ => None,
    };
    if let Some(Err(response)) = key.map(|key| check_client_key(key)) {
        return response;
    }
    let shared = || writes.map(|lock| lock.read().unwrap_or_else(PoisonError::into_inner));
    let result = match request {
        Request::Get { key } => db
            .get(&key)
            .map(|value| value.map_or(Response::NotFound, Response::Value)),
        Request::Put { key, value } => {
            let _shared = shared();
            db.put(&key, &value).map(|()| Response::Ok)
        }
        Request::Delete { key } => {
            let _shared = shared();
            db.delete(&key).map(|()| Response::Ok)
        }
        Request::CompareAndSet {
            key,
            expected,
            value,
        } => {
            let command = Command::CompareAndSet {
                key: &key,
                expected: expected.as_deref(),
                value: value.as_deref(),
            };
            if let Err(response) = check_compare_and_set(command) {
                return response;
            }
            let _alone = writes.map(|lock| lock.write().unwrap_or_else(PoisonError::into_inner));
            compare_and_set(db, &key, expected.as_deref(), value.as_deref())
        }
        Request::Scan { start, end, limit } => return scan(db, &start, &end, limit),
        // Handled by the connection.
        Request::Ping
        | Request::Status
        | Request::AddMember { .. }
        | Request::RemoveMember { .. }
        | Request::Checkpoint { .. }
        | Request::Auth { .. } => Ok(Response::Ok),
    };
    result.unwrap_or_else(|err| storage_error(&err))
}

/// One page of the pairs from `start` to `end` (empty for no bound).
fn scan(db: &Db, start: &[u8], end: &[u8], limit: u32) -> Response {
    if limit == 0 {
        return scan_limit_error();
    }
    let limit = limit.min(MAX_SCAN_LIMIT) as usize;
    let mut pairs = Vec::new();
    let mut bytes = 0;
    let mut next = None;
    let iter = match db.scan(start, (!end.is_empty()).then_some(end)) {
        Ok(iter) => iter,
        Err(err) => return storage_error(&err),
    };
    for item in iter {
        let (key, value) = match item {
            Ok(pair) => pair,
            Err(err) => return storage_error(&err),
        };
        if key.starts_with(RESERVED_PREFIX) {
            continue;
        }
        let size = 8 + key.len() + value.len();
        if pairs.len() == limit || (!pairs.is_empty() && bytes + size > SCAN_PAGE_BYTES) {
            next = Some(key);
            break;
        }
        bytes += size;
        pairs.push((key, value));
    }
    Response::Entries { pairs, next }
}

fn scan_limit_error() -> Response {
    error_response(
        ErrorCode::InvalidArgument,
        "a scan must ask for at least one pair".to_owned(),
    )
}

/// Checkpoint names are one plain directory name.
fn check_checkpoint_name(name: &str) -> Result<(), String> {
    let allowed = |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-');
    if name.is_empty() || name.len() > MAX_CHECKPOINT_NAME {
        Err(format!(
            "a backup name has 1 to {MAX_CHECKPOINT_NAME} characters"
        ))
    } else if name.starts_with('.') || !name.chars().all(allowed) {
        Err(format!(
            "backup name {name:?} must use only letters, digits, '.', '_' and '-', and not \
             start with '.'"
        ))
    } else {
        Ok(())
    }
}

/// How a Raft role is named in the status and the metrics.
pub(crate) fn role_name(role: Role) -> &'static str {
    match role {
        Role::Leader => "leader",
        Role::Follower => "follower",
        Role::PreCandidate => "pre-candidate",
        Role::Candidate => "candidate",
    }
}

fn storage_error(err: &DbError) -> Response {
    let code = error_code(err);
    if matches!(code, ErrorCode::Internal | ErrorCode::Unavailable) {
        error!(%err, "storage error");
    }
    error_response(code, err.to_string())
}

fn check_value(value: &[u8]) -> Result<(), DbError> {
    if value.len() > MAX_VALUE_LEN {
        Err(DbError::ValueTooLarge {
            len: value.len(),
            max: MAX_VALUE_LEN,
        })
    } else {
        Ok(())
    }
}

/// Writes `value` (or removes the key) if `key` holds `expected` (or is absent); the
/// caller keeps other writers out meanwhile.
fn compare_and_set(
    db: &Db,
    key: &[u8],
    expected: Option<&[u8]>,
    value: Option<&[u8]>,
) -> Result<Response, DbError> {
    let current = db.get(key)?;
    if current.as_deref() != expected {
        return Ok(Response::Mismatch { current });
    }
    match value {
        Some(value) => db.put(key, value)?,
        None => db.delete(key)?,
    }
    Ok(Response::Ok)
}

/// Checks a key from a client: one the engine stores, and not one of the server's own.
fn check_client_key(key: &[u8]) -> Result<(), Response> {
    check_key(key).map_err(|err| storage_error(&err))?;
    if key.starts_with(RESERVED_PREFIX) {
        return Err(error_response(
            ErrorCode::InvalidArgument,
            "keys that start with 0xff 0x00 \"strata/\" are reserved for the server".to_owned(),
        ));
    }
    Ok(())
}

/// Checks a compare-and-set from a client: its key, its values, and that it fits in a log
/// entry.
fn check_compare_and_set(command: Command<'_>) -> Result<(), Response> {
    let Command::CompareAndSet {
        key,
        expected,
        value,
    } = command
    else {
        return Ok(());
    };
    check_client_key(key)?;
    for value in [expected, value].into_iter().flatten() {
        check_value(value).map_err(|err| storage_error(&err))?;
    }
    if command.encoded_len() > command::MAX_COMPARE_AND_SET_LEN {
        return Err(error_response(
            ErrorCode::InvalidArgument,
            format!(
                "the expected and new values take {} bytes together, more than the {} a \
                 compare-and-set takes",
                command.encoded_len(),
                command::MAX_COMPARE_AND_SET_LEN
            ),
        ));
    }
    Ok(())
}

fn check_key(key: &[u8]) -> Result<(), DbError> {
    if key.is_empty() {
        Err(DbError::EmptyKey)
    } else if key.len() > MAX_KEY_LEN {
        Err(DbError::KeyTooLarge {
            len: key.len(),
            max: MAX_KEY_LEN,
        })
    } else {
        Ok(())
    }
}

/// How a storage error is reported to clients.
fn error_code(err: &DbError) -> ErrorCode {
    match err {
        DbError::EmptyKey | DbError::KeyTooLarge { .. } | DbError::ValueTooLarge { .. } => {
            ErrorCode::InvalidArgument
        }
        DbError::WalFailed | DbError::Background(_) | DbError::Poisoned => ErrorCode::Unavailable,
        _ => ErrorCode::Internal,
    }
}

fn error_response(code: ErrorCode, message: String) -> Response {
    Response::Error { code, message }
}
