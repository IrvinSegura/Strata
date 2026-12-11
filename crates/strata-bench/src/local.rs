//! Servers started inside the benchmark process: one standalone server, or a whole
//! cluster on loopback addresses. They run on a Tokio runtime of their own, apart from
//! the clients'.

use std::collections::BTreeMap;
use std::error::Error;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use strata_server::{Config, Node, NodeConfig, Role, serve, serve_node};
use strata_storage::{BatchOp, Db, Durability, Options};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::load::{key, value};

/// How long a new cluster may take to elect a leader.
const ELECTION_TIMEOUT: Duration = Duration::from_secs(10);

/// Running servers; stopped and their files removed when dropped.
pub struct Local {
    pub addrs: Vec<String>,
    pub dir: PathBuf,
    runtime: Option<Runtime>,
    shutdown: watch::Sender<bool>,
    servers: Vec<JoinHandle<()>>,
    nodes: Vec<Arc<Node>>,
    /// Removed last, once every file in it is closed.
    _temp: Option<TempDir>,
}

/// Starts `members` servers: a standalone one if 1, a cluster otherwise. A standalone
/// server gets `keys` keys written straight into its database first, if `preload`.
pub fn start(
    members: u64,
    durability: Durability,
    data_dir: Option<&Path>,
    preload: Option<(u64, usize)>,
) -> Result<Local, Box<dyn Error>> {
    let temp = match data_dir {
        Some(dir) => tempfile::Builder::new()
            .prefix("strata-bench-")
            .tempdir_in(dir)?,
        None => tempfile::Builder::new().prefix("strata-bench-").tempdir()?,
    };
    let dir = temp.path().to_owned();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .thread_name("strata-server")
        .enable_all()
        .build()?;
    let (shutdown, stopped) = watch::channel(false);
    let options = Options::default().durability(durability);

    let listeners = runtime.block_on(async {
        let mut listeners = Vec::new();
        for _ in 0..members {
            listeners.push(TcpListener::bind("127.0.0.1:0").await?);
        }
        Ok::<_, std::io::Error>(listeners)
    })?;
    let addrs: Vec<String> = listeners
        .iter()
        .map(|listener| listener.local_addr().map(|addr| addr.to_string()))
        .collect::<Result<_, _>>()?;
    let until_stopped = move || {
        let mut stopped = stopped.clone();
        async move {
            let _ = stopped.wait_for(|&stop| stop).await;
        }
    };

    let mut servers = Vec::new();
    let mut nodes = Vec::new();
    if members == 1 {
        let db = Arc::new(Db::open(dir.join("kv"), &options)?);
        if let Some((keys, size)) = preload {
            fill(&db, keys, size)?;
        }
        let listener = listeners.into_iter().next().expect("one listener");
        servers.push(runtime.spawn(serve(listener, db, Config::default(), until_stopped())));
    } else {
        let members_map: BTreeMap<u64, String> = (1..=members).zip(addrs.clone()).collect();
        for (id, listener) in (1..=members).zip(listeners) {
            let node_dir = dir.join(format!("n{id}"));
            let db = Arc::new(Db::open(node_dir.join("kv"), &options)?);
            let config = NodeConfig::new(id, members_map.clone())
                .sync(durability == Durability::Sync)
                .seed(id);
            let node = {
                let _context = runtime.enter();
                Node::start(config, db, &node_dir.join("raft"))?
            };
            servers.push(runtime.spawn(serve_node(
                listener,
                Arc::clone(&node),
                Config::default(),
                until_stopped(),
            )));
            nodes.push(node);
        }
        let started = Instant::now();
        while !nodes.iter().any(|node| node.status().role == Role::Leader) {
            if started.elapsed() > ELECTION_TIMEOUT {
                return Err("the cluster elected no leader".into());
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    Ok(Local {
        addrs,
        dir,
        runtime: Some(runtime),
        shutdown,
        servers,
        nodes,
        _temp: Some(temp),
    })
}

/// Writes keys `0..keys` in batches of a thousand, then flushes them to SSTables, so reads
/// hit the tree rather than only the memtable.
fn fill(db: &Db, keys: u64, size: usize) -> Result<(), Box<dyn Error>> {
    let value = value(size);
    let all: Vec<Vec<u8>> = (0..keys).map(key).collect();
    for chunk in all.chunks(1000) {
        let ops: Vec<BatchOp<'_>> = chunk
            .iter()
            .map(|key| BatchOp::Put { key, value: &value })
            .collect();
        db.write_batch(&ops)?;
    }
    db.flush()?;
    db.wait_for_compactions()?;
    Ok(())
}

impl Drop for Local {
    fn drop(&mut self) {
        let _ = self.shutdown.send(true);
        if let Some(runtime) = self.runtime.take() {
            for server in self.servers.drain(..) {
                let _ = runtime.block_on(server);
            }
            for node in &self.nodes {
                node.stop();
            }
            self.nodes.clear();
            // Waits for storage calls still running on the blocking pool; the databases
            // close as their last handles go.
            drop(runtime);
        }
    }
}
