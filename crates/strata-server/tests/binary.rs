//! The `strata` binary: startup, signals and a second instance on the same directory.

use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

use strata_protocol::{Client, ClientError};

const PATIENCE: Duration = Duration::from_secs(10);

/// A running node and the lines it logs to stderr.
struct Node {
    child: Child,
    logs: mpsc::Receiver<String>,
    addr: SocketAddr,
}

impl Node {
    fn start(dir: &Path) -> Node {
        Node::spawn(node_command(dir))
    }

    fn spawn(mut command: Command) -> Node {
        let mut child = command.stderr(Stdio::piped()).spawn().unwrap();
        let stderr = BufReader::new(child.stderr.take().unwrap());
        let (send, logs) = mpsc::channel();
        std::thread::spawn(move || {
            for line in stderr.lines() {
                if send.send(line.unwrap()).is_err() {
                    break;
                }
            }
        });
        let addr = loop {
            let line = logs.recv_timeout(PATIENCE).expect("node did not start");
            if let Some((_, addr)) = line.split_once("listening on ") {
                break addr.trim().parse().unwrap();
            }
        };
        Node { child, logs, addr }
    }

    /// Sends SIGTERM and waits for a clean exit.
    fn terminate(mut self) {
        let status = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status()
            .unwrap();
        assert!(status.success());
        let deadline = std::time::Instant::now() + PATIENCE;
        let status = loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            assert!(std::time::Instant::now() < deadline, "node did not exit");
            std::thread::sleep(Duration::from_millis(20));
        };
        assert!(status.success(), "node exited with {status}");
        let logs: Vec<String> = self.logs.try_iter().collect();
        assert!(
            logs.iter().any(|line| line.contains("database closed")),
            "{logs:#?}"
        );
    }
}

fn node_command(dir: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_strata"));
    command
        .arg("--data-dir")
        .arg(dir)
        .args(["--listen", "127.0.0.1:0", "--durability", "buffered"])
        .env("RUST_LOG", "info")
        .stdin(Stdio::null())
        .stdout(Stdio::null());
    command
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

#[test]
fn data_written_before_sigterm_is_served_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime();

    let node = Node::start(dir.path());
    runtime.block_on(async {
        let mut client = Client::connect(node.addr).await.unwrap();
        client.put(b"greeting", b"hello").await.unwrap();
    });
    node.terminate();

    let node = Node::start(dir.path());
    runtime.block_on(async {
        let mut client = Client::connect(node.addr).await.unwrap();
        assert_eq!(
            client.get(b"greeting").await.unwrap(),
            Some(b"hello".to_vec())
        );
    });
    node.terminate();
}

#[test]
fn a_second_node_on_the_same_directory_refuses_to_start() {
    let dir = tempfile::tempdir().unwrap();
    let node = Node::start(dir.path());

    let output = node_command(dir.path()).output().unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("already open"), "{stderr}");

    node.terminate();
}

/// Addresses on free ports. Another process could take one before the node binds it, but
/// that is unlikely within a test.
fn free_addrs(count: usize) -> Vec<String> {
    let listeners: Vec<_> = (0..count)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    listeners
        .iter()
        .map(|listener| listener.local_addr().unwrap().to_string())
        .collect()
}

fn member_command(dir: &Path, id: usize, cluster: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_strata"));
    command
        .arg("--data-dir")
        .arg(dir)
        .args(["--node-id", &id.to_string(), "--cluster", cluster])
        .args(["--durability", "buffered", "--raft-tick", "20"])
        .env("RUST_LOG", "info")
        .stdin(Stdio::null())
        .stdout(Stdio::null());
    command
}

#[test]
fn three_processes_form_a_cluster() {
    let addrs = free_addrs(3);
    let cluster = (1..)
        .zip(&addrs)
        .map(|(id, addr)| format!("{id}={addr}"))
        .collect::<Vec<_>>()
        .join(",");
    let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
    let nodes: Vec<Node> = (1..)
        .zip(&dirs)
        .map(|(id, dir)| Node::spawn(member_command(dir.path(), id, &cluster)))
        .collect();

    runtime().block_on(async {
        // Try members until the leader takes the write, following its redirects.
        let deadline = std::time::Instant::now() + PATIENCE;
        let mut addr = addrs[0].clone();
        loop {
            assert!(
                std::time::Instant::now() < deadline,
                "no leader took the write"
            );
            let mut client = Client::connect(addr.as_str()).await.unwrap();
            match client.put(b"replicated", b"yes").await {
                Ok(()) => break,
                Err(ClientError::NotLeader {
                    leader: Some(leader),
                }) => addr = leader,
                Err(ClientError::NotLeader { leader: None }) => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(err) => panic!("{err}"),
            }
        }
        let mut client = Client::connect(addr.as_str()).await.unwrap();
        assert_eq!(
            client.get(b"replicated").await.unwrap(),
            Some(b"yes".to_vec())
        );
    });
    for node in nodes {
        node.terminate();
    }
    for dir in &dirs {
        assert!(dir.path().join("kv").join("MANIFEST").exists());
        assert!(dir.path().join("raft").join("state").exists());
    }
}

#[test]
fn cluster_settings_and_directories_are_checked() {
    let dir = tempfile::tempdir().unwrap();
    let failure = |mut command: Command| {
        let output = command.stderr(Stdio::piped()).output().unwrap();
        assert!(!output.status.success());
        String::from_utf8_lossy(&output.stderr).into_owned()
    };

    let stderr = failure(member_command(dir.path(), 4, "1=127.0.0.1:1,2=127.0.0.1:2"));
    assert!(
        stderr.contains("not one of the --cluster members"),
        "{stderr}"
    );
    let stderr = failure(member_command(dir.path(), 1, "1=127.0.0.1:1,1=127.0.0.1:2"));
    assert!(stderr.contains("listed twice"), "{stderr}");
    let stderr = failure(member_command(dir.path(), 1, "1=nohost"));
    assert!(stderr.contains("host:port"), "{stderr}");

    // A standalone database cannot become a cluster member, nor the other way round.
    let standalone = tempfile::tempdir().unwrap();
    Node::start(standalone.path()).terminate();
    let stderr = failure(member_command(standalone.path(), 1, "1=127.0.0.1:0"));
    assert!(stderr.contains("holds a standalone database"), "{stderr}");

    let addr = free_addrs(1).remove(0);
    let member = tempfile::tempdir().unwrap();
    Node::spawn(member_command(member.path(), 1, &format!("1={addr}"))).terminate();
    let stderr = failure(node_command(member.path()));
    assert!(stderr.contains("holds a cluster member's data"), "{stderr}");
}
