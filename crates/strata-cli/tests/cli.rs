//! `strata-cli` against an in-process server.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::Write;
use std::net::SocketAddr;
use std::process::{Command, Output, Stdio};
use std::sync::Arc;
use std::time::Duration;

use strata_server::{Config, Node, NodeConfig, Role, serve, serve_node};
use strata_storage::{Db, Durability, Options};
use tempfile::TempDir;

/// A server on its own runtime, stopped when the runtime is dropped.
struct Server {
    addr: SocketAddr,
    _runtime: tokio::runtime::Runtime,
    _dir: TempDir,
}

fn start_server() -> Server {
    start_server_with(Config::default())
}

fn start_server_with(config: Config) -> Server {
    let dir = tempfile::tempdir().unwrap();
    let options = Options::default().durability(Durability::Buffered);
    let db = Arc::new(Db::open(dir.path(), &options).unwrap());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let listener = runtime
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .unwrap();
    let addr = listener.local_addr().unwrap();
    runtime.spawn(serve(listener, db, config, std::future::pending()));
    Server {
        addr,
        _runtime: runtime,
        _dir: dir,
    }
}

fn cli(addr: SocketAddr, args: &[&str], stdin: &[u8]) -> Output {
    cli_at(&addr.to_string(), args, stdin)
}

fn cli_at(addrs: &str, args: &[&str], stdin: &[u8]) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_strata-cli"))
        .args(["--addr", addrs, "--timeout", "5"])
        .args(args)
        .env_remove("STRATA_ADDR")
        .env_remove("STRATA_TOKEN")
        .env_remove("STRATA_TLS_CA")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(stdin).unwrap();
    child.wait_with_output().unwrap()
}

#[test]
fn put_get_delete() {
    let server = start_server();

    let put = cli(server.addr, &["put", "name", "Ada"], b"");
    assert!(put.status.success());
    assert_eq!(put.stdout, b"OK\n");

    // Not a terminal, so no trailing newline: the value comes out byte for byte.
    let get = cli(server.addr, &["get", "name"], b"");
    assert!(get.status.success());
    assert_eq!(get.stdout, b"Ada");

    assert!(cli(server.addr, &["delete", "name"], b"").status.success());
    let missing = cli(server.addr, &["get", "name"], b"");
    assert_eq!(missing.status.code(), Some(1));
    assert_eq!(missing.stdout, b"");
}

#[test]
fn cas_writes_only_over_the_expected_value() {
    let server = start_server();

    let created = cli(server.addr, &["cas", "lock", "owner-1", "--absent"], b"");
    assert!(created.status.success(), "{created:?}");
    assert_eq!(created.stdout, b"OK\n");

    let taken = cli(server.addr, &["cas", "lock", "owner-2", "--absent"], b"");
    assert_eq!(taken.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&taken.stderr),
        "strata-cli: not written: the key holds owner-1\n"
    );

    let swapped = cli(
        server.addr,
        &["cas", "lock", "owner-2", "--expect", "owner-1"],
        b"",
    );
    assert!(swapped.status.success(), "{swapped:?}");
    let released = cli(
        server.addr,
        &["cas", "lock", "--delete", "--expect", "owner-2"],
        b"",
    );
    assert!(released.status.success(), "{released:?}");
    let gone = cli(
        server.addr,
        &["cas", "lock", "--delete", "--expect", "x"],
        b"",
    );
    assert_eq!(gone.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&gone.stderr).contains("holds no value"));

    // Either an expected value or --absent, and either a value or --delete.
    assert_eq!(
        cli(server.addr, &["cas", "lock", "v"], b"").status.code(),
        Some(2)
    );
    assert_eq!(
        cli(server.addr, &["cas", "lock", "--absent"], b"")
            .status
            .code(),
        Some(2)
    );
}

#[test]
fn put_reads_binary_values_from_stdin() {
    let server = start_server();
    let value: Vec<u8> = (0..=255).collect();

    assert!(cli(server.addr, &["put", "blob"], &value).status.success());
    assert_eq!(cli(server.addr, &["get", "blob"], b"").stdout, value);
}

#[test]
fn ping_reports_the_round_trip() {
    let server = start_server();
    let ping = cli(server.addr, &["ping"], b"");
    assert!(ping.status.success());
    assert!(
        String::from_utf8(ping.stdout)
            .unwrap()
            .starts_with("pong in ")
    );
}

#[test]
fn errors_exit_with_status_2() {
    let server = start_server();
    let empty_key = cli(server.addr, &["put", "", "v"], b"");
    assert_eq!(empty_key.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&empty_key.stderr);
    assert!(stderr.contains("invalid argument"), "{stderr}");

    // Nothing listens on the port of a dropped listener.
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = closed.local_addr().unwrap();
    drop(closed);
    let unreachable = cli(addr, &["ping"], b"");
    assert_eq!(unreachable.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&unreachable.stderr);
    assert!(stderr.contains("cannot connect"), "{stderr}");
}

/// A three-node cluster on its own runtime, stopped when dropped.
struct Cluster {
    addrs: BTreeMap<u64, String>,
    nodes: Vec<Arc<Node>>,
    runtime: Option<tokio::runtime::Runtime>,
    _dirs: Vec<TempDir>,
}

impl Drop for Cluster {
    fn drop(&mut self) {
        // Stop serving first, then stop the nodes.
        drop(self.runtime.take());
        for node in &self.nodes {
            node.stop();
        }
    }
}

fn start_cluster() -> Cluster {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let listeners: Vec<_> = (1..=3)
        .map(|_| {
            runtime
                .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
                .unwrap()
        })
        .collect();
    let addrs: BTreeMap<u64, String> = (1..)
        .zip(&listeners)
        .map(|(id, listener)| (id, listener.local_addr().unwrap().to_string()))
        .collect();
    let mut nodes = Vec::new();
    let mut dirs = Vec::new();
    for (id, listener) in (1..).zip(listeners) {
        let dir = tempfile::tempdir().unwrap();
        let options = Options::default().durability(Durability::Buffered);
        let db = Arc::new(Db::open(dir.path().join("kv"), &options).unwrap());
        let config = NodeConfig::new(id, addrs.clone())
            .tick(Duration::from_millis(20))
            .sync(false);
        let _guard = runtime.enter();
        let node = Node::start(config, db, &dir.path().join("raft")).unwrap();
        runtime.spawn(serve_node(
            listener,
            Arc::clone(&node),
            Config::default(),
            std::future::pending(),
        ));
        nodes.push(node);
        dirs.push(dir);
    }
    Cluster {
        addrs,
        nodes,
        runtime: Some(runtime),
        _dirs: dirs,
    }
}

#[test]
fn the_client_finds_the_leader_of_a_cluster() {
    let cluster = start_cluster();
    let all = cluster
        .addrs
        .values()
        .cloned()
        .collect::<Vec<_>>()
        .join(",");

    // Possibly during the first election: the client waits for a leader.
    let put = cli_at(&all, &["put", "name", "Ada"], b"");
    assert!(
        put.status.success(),
        "{}",
        String::from_utf8_lossy(&put.stderr)
    );

    let leader = cluster
        .nodes
        .iter()
        .find(|node| node.status().role == Role::Leader)
        .expect("a leader acknowledged the write");
    let follower = cluster
        .nodes
        .iter()
        .find(|node| node.id() != leader.id())
        .unwrap();
    // A follower alone redirects the client to the leader.
    let get = cli_at(&cluster.addrs[&follower.id()], &["get", "name"], b"");
    assert!(
        get.status.success(),
        "{}",
        String::from_utf8_lossy(&get.stderr)
    );
    assert_eq!(get.stdout, b"Ada");
}

#[test]
fn scan_lists_ranges_and_prefixes() {
    let server = start_server();
    for (key, value) in [
        ("user:1", "Ada"),
        ("user:2", "Grace"),
        ("user:3", "tab\there"),
        ("zeta", "z"),
    ] {
        assert!(cli(server.addr, &["put", key, value], b"").status.success());
    }
    let all = cli(server.addr, &["scan"], b"");
    assert!(all.status.success());
    assert_eq!(
        String::from_utf8(all.stdout).unwrap(),
        "user:1\tAda\nuser:2\tGrace\nuser:3\ttab\\x09here\nzeta\tz\n"
    );
    let users = cli(
        server.addr,
        &["scan", "--prefix", "user:", "--keys-only"],
        b"",
    );
    assert_eq!(users.stdout, b"user:1\nuser:2\nuser:3\n");
    let range = cli(
        server.addr,
        &[
            "scan",
            "--start",
            "user:2",
            "--end",
            "zeta",
            "--limit",
            "1",
            "--keys-only",
        ],
        b"",
    );
    assert_eq!(range.stdout, b"user:2\n");
}

#[test]
fn status_and_checkpoints() {
    let backups = tempfile::tempdir().unwrap();
    let server = start_server_with(Config::default().backup_dir(backups.path()));
    let status = cli(server.addr, &["status"], b"");
    assert!(status.status.success());
    let text = String::from_utf8(status.stdout).unwrap();
    assert!(
        text.lines()
            .any(|line| line.starts_with("mode") && line.ends_with("standalone")),
        "{text}"
    );

    assert!(cli(server.addr, &["put", "k", "v"], b"").status.success());
    let checkpoint = cli(server.addr, &["checkpoint", "first"], b"");
    assert!(
        checkpoint.status.success(),
        "{}",
        String::from_utf8_lossy(&checkpoint.stderr)
    );
    assert!(backups.path().join("first").join("MANIFEST").exists());
    let again = cli(server.addr, &["checkpoint", "first"], b"");
    assert_eq!(again.status.code(), Some(2));
}

#[test]
fn the_token_is_sent_when_given() {
    let server = start_server_with(Config::default().auth_token(b"letmein"));
    let refused = cli(server.addr, &["get", "k"], b"");
    assert_eq!(refused.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&refused.stderr).contains("access token"));
    let accepted = cli(server.addr, &["--token", "letmein", "put", "k", "v"], b"");
    assert!(
        accepted.status.success(),
        "{}",
        String::from_utf8_lossy(&accepted.stderr)
    );
}

#[test]
fn members_are_listed_from_any_node() {
    let cluster = start_cluster();
    let first = &cluster.addrs[&1];
    // Wait for a leader, so the member sees the membership settled.
    assert!(cli_at(first, &["put", "k", "v"], b"").status.success());
    let list = cli_at(first, &["member", "list"], b"");
    assert!(
        list.status.success(),
        "{}",
        String::from_utf8_lossy(&list.stderr)
    );
    let expected = cluster
        .addrs
        .iter()
        .fold(String::new(), |mut out, (id, addr)| {
            let _ = writeln!(out, "{id}\t{addr}");
            out
        });
    assert_eq!(String::from_utf8(list.stdout).unwrap(), expected);
}
