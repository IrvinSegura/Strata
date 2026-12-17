//! Three-node clusters over real TCP connections: replication, redirects, failover,
//! restarts and membership changes.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use strata_protocol::tls::{self, ClientConfig, ServerConfig};
use strata_protocol::{CasOutcome, Client, ClientError, ConnectOptions, ErrorCode};
use strata_server::{Config, Node, NodeConfig, NodeId, Role, serve_node};
use strata_storage::{Db, Durability, Options};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, timeout};

const PATIENCE: Duration = Duration::from_secs(20);

struct Running {
    node: Arc<Node>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

struct Member {
    dir: TempDir,
    running: Option<Running>,
}

struct TestCluster {
    addrs: BTreeMap<NodeId, String>,
    members: BTreeMap<NodeId, Member>,
    /// Snapshot every this many entries, keeping that many more in the log.
    snapshots: Option<(u64, u64)>,
    /// Nodes started to join the cluster, rather than as initial members.
    joined: BTreeSet<NodeId>,
    /// Each node's cluster secret, when not the default.
    secrets: BTreeMap<NodeId, Vec<u8>>,
    /// TLS settings for serving and for dialing peers.
    tls: Option<(Arc<ServerConfig>, Arc<ClientConfig>)>,
}

impl TestCluster {
    async fn start(size: u64) -> TestCluster {
        Self::start_with(size, None).await
    }

    async fn start_with(size: u64, snapshots: Option<(u64, u64)>) -> TestCluster {
        Self::start_with_secrets(size, snapshots, BTreeMap::new()).await
    }

    async fn start_with_secrets(
        size: u64,
        snapshots: Option<(u64, u64)>,
        secrets: BTreeMap<NodeId, Vec<u8>>,
    ) -> TestCluster {
        let mut listeners = BTreeMap::new();
        for id in 1..=size {
            listeners.insert(id, TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let addrs = listeners
            .iter()
            .map(|(&id, listener)| (id, listener.local_addr().unwrap().to_string()))
            .collect();
        let mut cluster = TestCluster {
            addrs,
            members: BTreeMap::new(),
            snapshots,
            joined: BTreeSet::new(),
            secrets,
            tls: None,
        };
        for (id, listener) in listeners {
            let dir = tempfile::tempdir().unwrap();
            cluster.members.insert(id, Member { dir, running: None });
            cluster.run(id, listener);
        }
        cluster
    }

    fn run(&mut self, id: NodeId, listener: TcpListener) {
        let member = self.members.get_mut(&id).unwrap();
        let options = Options::default().durability(Durability::Buffered);
        let db = Arc::new(Db::open(member.dir.path().join("kv"), &options).unwrap());
        // Short ticks: elections take 200 to 400 ms.
        let config = if self.joined.contains(&id) {
            NodeConfig::join(id, self.addrs[&id].clone())
        } else {
            NodeConfig::new(id, self.addrs.clone())
        };
        let mut config = config.tick(Duration::from_millis(20)).sync(false);
        if let Some(secret) = self.secrets.get(&id) {
            config = config.cluster_secret(secret.clone());
        }
        let mut server_config = Config::default();
        if let Some((server, client)) = &self.tls {
            config = config.tls(Arc::clone(client));
            server_config = server_config.tls(Arc::clone(server));
        }
        if let Some((every, keep)) = self.snapshots {
            config = config.snapshots(every, keep);
        }
        let node = Node::start(config, db, &member.dir.path().join("raft")).unwrap();
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(serve_node(
            listener,
            Arc::clone(&node),
            server_config,
            async {
                stopped.await.ok();
            },
        ));
        member.running = Some(Running { node, stop, task });
    }

    fn node(&self, id: NodeId) -> &Arc<Node> {
        &self.members[&id]
            .running
            .as_ref()
            .expect("member is up")
            .node
    }

    fn up(&self) -> Vec<NodeId> {
        self.members
            .iter()
            .filter(|(_, member)| member.running.is_some())
            .map(|(&id, _)| id)
            .collect()
    }

    async fn stop(&mut self, id: NodeId) {
        let running = self.members.get_mut(&id).unwrap().running.take().unwrap();
        running.stop.send(()).unwrap();
        timeout(PATIENCE, running.task)
            .await
            .expect("server did not stop")
            .unwrap();
        let node = running.node;
        tokio::task::spawn_blocking(move || {
            node.stop();
            drop(node);
        })
        .await
        .unwrap();
    }

    /// Starts a new node that waits to be added.
    async fn join(&mut self, id: NodeId) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        self.addrs
            .insert(id, listener.local_addr().unwrap().to_string());
        let dir = tempfile::tempdir().unwrap();
        self.members.insert(id, Member { dir, running: None });
        self.joined.insert(id);
        self.run(id, listener);
    }

    async fn restart(&mut self, id: NodeId) {
        let listener = TcpListener::bind(&self.addrs[&id]).await.unwrap();
        self.run(id, listener);
    }

    /// Running members that share the secret most running members use. The others
    /// refuse a member with another secret, so it neither leads nor follows.
    fn voters(&self) -> Vec<NodeId> {
        let up = self.up();
        let secret = |id: &NodeId| self.secrets.get(id);
        let shared = |id: &NodeId| {
            up.iter()
                .filter(|other| secret(other) == secret(id))
                .count()
        };
        up.iter()
            .filter(|id| 2 * shared(id) > up.len())
            .copied()
            .collect()
    }

    /// Waits until a member leads and every other member that shares its secret
    /// follows it.
    async fn leader(&self) -> NodeId {
        let deadline = Instant::now() + PATIENCE;
        loop {
            let statuses: Vec<_> = self
                .voters()
                .into_iter()
                .map(|id| (id, self.node(id).status()))
                .collect();
            let leaders: Vec<NodeId> = statuses
                .iter()
                .filter(|(_, status)| status.role == Role::Leader)
                .map(|&(id, _)| id)
                .collect();
            if let [leader] = leaders[..]
                && statuses
                    .iter()
                    .all(|(_, status)| status.leader == Some(leader))
            {
                return leader;
            }
            assert!(Instant::now() < deadline, "no leader: {statuses:#?}");
            sleep(Duration::from_millis(20)).await;
        }
    }

    /// Connects to member `id`, over TLS if the cluster uses it.
    async fn client(&self, id: NodeId) -> Client {
        let mut options = ConnectOptions::new();
        if let Some((_, tls)) = &self.tls {
            options = options.tls(Arc::clone(tls));
        }
        timeout(PATIENCE, Client::connect_with(&self.addrs[&id], &options))
            .await
            .expect("connect timed out")
            .unwrap()
    }

    /// Runs `request` with `client` until a leader answers it. Leadership can change
    /// under load, when a member stalls longer than an election timeout: the member then
    /// refuses the request, or cannot tell whether a write took effect. `client` then
    /// reconnects to the new leader and `request` runs again, so it must be idempotent,
    /// as gets, puts and deletes are.
    async fn on_leader<T>(
        &self,
        client: &mut Client,
        mut request: impl AsyncFnMut(&mut Client) -> Result<T, ClientError>,
    ) -> T {
        let deadline = Instant::now() + PATIENCE;
        loop {
            match request(client).await {
                Ok(answer) => return answer,
                Err(
                    err @ (ClientError::NotLeader { .. }
                    | ClientError::Server {
                        code: ErrorCode::Indeterminate,
                        ..
                    }),
                ) => {
                    assert!(Instant::now() < deadline, "no leader answered: {err:?}");
                    sleep(Duration::from_millis(20)).await;
                    *client = self.client(self.leader().await).await;
                }
                Err(err) => panic!("the request failed: {err:?}"),
            }
        }
    }

    /// Waits until member `id` has written a snapshot of more than `after` entries, and
    /// returns the last entry it covers. Snapshots are written in the background, after
    /// the entries they cover apply.
    async fn snapshotted(&self, id: NodeId, after: u64) -> u64 {
        let mut status = self.node(id).subscribe();
        timeout(PATIENCE, status.wait_for(|status| status.snapshot > after))
            .await
            .unwrap_or_else(|_| panic!("node {id} took no snapshot past {after}"))
            .unwrap()
            .snapshot
    }

    /// Waits until member `id` has applied everything a running member knows to be
    /// committed. Taking the highest commit index, rather than the leader's, keeps it
    /// right after a leadership change: a new leader may not know of every commit yet.
    async fn caught_up(&self, id: NodeId) {
        let commit = self
            .up()
            .into_iter()
            .map(|member| self.node(member).status().commit)
            .max()
            .unwrap_or_default();
        let mut status = self.node(id).subscribe();
        timeout(PATIENCE, status.wait_for(|status| status.applied >= commit))
            .await
            .expect("member did not catch up")
            .unwrap();
    }

    async fn shut_down(mut self) {
        for id in self.up() {
            self.stop(id).await;
        }
    }
}

fn db_get(node: &Node, key: &[u8]) -> Option<Vec<u8>> {
    node.db().get(key).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_on_the_leader_reach_every_member() {
    let cluster = TestCluster::start(3).await;
    let leader = cluster.leader().await;
    let mut client = cluster.client(leader).await;
    for i in 0..20u32 {
        let key = format!("k{i}");
        cluster
            .on_leader(&mut client, async |client| {
                client.put(key.as_bytes(), &i.to_le_bytes()).await
            })
            .await;
    }
    cluster
        .on_leader(&mut client, async |client| client.delete(b"k0").await)
        .await;
    assert_eq!(
        cluster
            .on_leader(&mut client, async |client| client.get(b"k7").await)
            .await,
        Some(7u32.to_le_bytes().to_vec())
    );
    assert_eq!(
        cluster
            .on_leader(&mut client, async |client| client.get(b"k0").await)
            .await,
        None
    );

    for id in cluster.up() {
        cluster.caught_up(id).await;
        let node = cluster.node(id);
        assert_eq!(
            db_get(node, b"k19"),
            Some(19u32.to_le_bytes().to_vec()),
            "node {id}"
        );
        assert_eq!(db_get(node, b"k0"), None, "node {id}");
    }
    drop(client);
    cluster.shut_down().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_acknowledged_write_shows_in_the_status() {
    // Frequent snapshots: the leader also starts snapshot jobs while it answers writes.
    let cluster = TestCluster::start_with(3, Some((5, 0))).await;
    let mut client = cluster.client(cluster.leader().await).await;
    let applied = || {
        cluster
            .up()
            .into_iter()
            .map(|id| cluster.node(id).status().applied)
            .max()
            .unwrap_or_default()
    };
    for i in 0..200u32 {
        let before = applied();
        let key = format!("k{i}");
        cluster
            .on_leader(&mut client, async |client| {
                client.put(key.as_bytes(), b"v").await
            })
            .await;
        // The member that answered applied the write, and says so by then.
        assert!(
            applied() > before,
            "write {i} acknowledged before its status"
        );
    }
    drop(client);
    cluster.shut_down().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn followers_send_clients_to_the_leader() {
    let cluster = TestCluster::start(3).await;
    let leader = cluster.leader().await;
    let follower = cluster.up().into_iter().find(|&id| id != leader).unwrap();
    let mut client = cluster.client(follower).await;

    client.ping().await.unwrap();
    let expected = Some(cluster.addrs[&leader].clone());
    match client.put(b"k", b"v").await {
        Err(ClientError::NotLeader { leader }) => assert_eq!(leader, expected),
        other => panic!("expected a redirect, got {other:?}"),
    }
    match client.get(b"k").await {
        Err(ClientError::NotLeader { leader }) => assert_eq!(leader, expected),
        other => panic!("expected a redirect, got {other:?}"),
    }
    // Invalid requests are refused before any redirect.
    match client.get(b"").await {
        Err(ClientError::Server { code, .. }) => assert_eq!(code, ErrorCode::InvalidArgument),
        other => panic!("expected an invalid argument, got {other:?}"),
    }
    drop(client);
    cluster.shut_down().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_leader_keeps_acknowledged_writes_and_the_old_one_catches_up() {
    let mut cluster = TestCluster::start(3).await;
    let mut client = cluster.client(cluster.leader().await).await;
    cluster
        .on_leader(&mut client, async |client| {
            client.put(b"before", b"1").await
        })
        .await;
    drop(client);

    // The write may have moved the leadership: stop whichever member leads now.
    let first = cluster.leader().await;
    cluster.stop(first).await;
    let mut client = cluster.client(cluster.leader().await).await;
    assert_eq!(
        cluster
            .on_leader(&mut client, async |client| client.get(b"before").await)
            .await,
        Some(b"1".to_vec())
    );
    cluster
        .on_leader(&mut client, async |client| client.put(b"after", b"2").await)
        .await;

    let second = cluster.leader().await;
    assert_ne!(second, first);
    cluster.restart(first).await;
    assert_eq!(cluster.leader().await, second);
    cluster.caught_up(first).await;
    let node = cluster.node(first);
    assert_eq!(db_get(node, b"before"), Some(b"1".to_vec()));
    assert_eq!(db_get(node, b"after"), Some(b"2".to_vec()));
    drop(client);
    cluster.shut_down().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_without_a_majority_stops_taking_writes() {
    let mut cluster = TestCluster::start(3).await;
    let mut client = cluster.client(cluster.leader().await).await;
    cluster
        .on_leader(&mut client, async |client| client.put(b"k", b"v").await)
        .await;
    // The write may have moved the leadership: cut off whichever member leads now.
    let leader = cluster.leader().await;
    let mut client = cluster.client(leader).await;
    for id in cluster.up() {
        if id != leader {
            cluster.stop(id).await;
        }
    }

    // The write cannot commit; the leader steps down within an election timeout and
    // reports that the outcome is unknown, or already refuses it.
    let result = timeout(PATIENCE, client.put(b"k", b"lost?"))
        .await
        .expect("the write never failed");
    match result {
        Err(ClientError::Server { code, .. }) => assert_eq!(code, ErrorCode::Indeterminate),
        Err(ClientError::NotLeader { leader: None }) => {}
        other => panic!("expected the write to fail, got {other:?}"),
    }
    match client.get(b"k").await {
        Err(ClientError::NotLeader { leader: None }) => {}
        other => panic!("expected no leader, got {other:?}"),
    }
    drop(client);
    cluster.shut_down().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compare_and_set_is_decided_in_log_order_on_every_member() {
    let mut cluster = TestCluster::start(3).await;
    let leader = cluster.leader().await;
    let mut client = cluster.client(leader).await;
    let swapped = client
        .compare_and_set(b"k", None, Some(b"a"))
        .await
        .unwrap();
    assert_eq!(swapped, CasOutcome::Swapped);
    let stale = client
        .compare_and_set(b"k", None, Some(b"b"))
        .await
        .unwrap();
    assert_eq!(stale, CasOutcome::Mismatch(Some(b"a".to_vec())));
    for i in 0..30u32 {
        let expected = if i == 0 {
            b"a".to_vec()
        } else {
            (i - 1).to_le_bytes().to_vec()
        };
        let outcome = client
            .compare_and_set(b"k", Some(&expected), Some(&i.to_le_bytes()))
            .await
            .unwrap();
        assert_eq!(outcome, CasOutcome::Swapped, "step {i}");
    }
    let removed = client
        .compare_and_set(b"gone", Some(b"x"), None)
        .await
        .unwrap();
    assert_eq!(removed, CasOutcome::Mismatch(None));
    drop(client);

    for id in cluster.up() {
        cluster.caught_up(id).await;
        assert_eq!(
            db_get(cluster.node(id), b"k"),
            Some(29u32.to_le_bytes().to_vec()),
            "node {id}"
        );
    }
    // Restarted, every member holds the outcome of the same decisions.
    for id in cluster.up() {
        cluster.stop(id).await;
    }
    for id in 1..=3 {
        cluster.restart(id).await;
    }
    let leader = cluster.leader().await;
    let mut client = cluster.client(leader).await;
    assert_eq!(
        client.get(b"k").await.unwrap(),
        Some(29u32.to_le_bytes().to_vec())
    );
    drop(client);
    for id in cluster.up() {
        cluster.caught_up(id).await;
        assert_eq!(
            db_get(cluster.node(id), b"k"),
            Some(29u32.to_le_bytes().to_vec()),
            "node {id}"
        );
    }
    cluster.shut_down().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cluster_restarted_from_disk_keeps_its_data() {
    let mut cluster = TestCluster::start(3).await;
    let leader = cluster.leader().await;
    let mut client = cluster.client(leader).await;
    put_many(&cluster, &mut client, 0..50).await;
    drop(client);
    for id in cluster.up() {
        cluster.stop(id).await;
    }
    for id in 1..=3 {
        cluster.restart(id).await;
    }
    let leader = cluster.leader().await;
    let mut client = cluster.client(leader).await;
    for i in 0..50u32 {
        let key = format!("k{i}");
        assert_eq!(
            cluster
                .on_leader(&mut client, async |client| client.get(key.as_bytes()).await)
                .await,
            Some(format!("v{i}").into_bytes())
        );
    }
    drop(client);
    cluster.shut_down().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peers_from_another_membership_are_refused() {
    let cluster = TestCluster::start(3).await;
    let leader = cluster.leader().await;
    let mut stream = TcpStream::connect(&cluster.addrs[&1]).await.unwrap();
    // Node 9 is not a member.
    let mut hello = b"STRR\x02".to_vec();
    hello.extend_from_slice(&9u64.to_be_bytes());
    hello.extend_from_slice(&1u64.to_be_bytes());
    hello.extend_from_slice(&[7; 16]);
    hello.extend_from_slice(&0u16.to_be_bytes());
    stream.write_all(&hello).await.unwrap();
    let mut rest = Vec::new();
    timeout(PATIENCE, stream.read_to_end(&mut rest))
        .await
        .expect("connection not closed")
        .unwrap();
    assert_eq!(
        rest.len(),
        21 + 16 + 32,
        "the node answers with its own handshake, then closes"
    );
    assert_eq!(&rest[..4], b"STRR");
    assert_eq!(cluster.leader().await, leader);
    cluster.shut_down().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_joined_node_catches_up_and_a_removed_one_leaves() {
    let mut cluster = TestCluster::start(3).await;
    let leader = cluster.leader().await;
    let mut client = cluster.client(leader).await;
    put_many(&cluster, &mut client, 0..30).await;

    cluster.join(4).await;
    // A node waiting to be added takes no part: the cluster keeps its leader.
    assert!(cluster.node(4).members().is_empty());
    let addr = cluster.addrs[&4].clone();
    client.add_member(4, &addr).await.unwrap();
    put_many(&cluster, &mut client, 30..40).await;
    cluster.caught_up(4).await;
    check_many(cluster.node(4), 0..40);
    for id in 1..=4 {
        let members = cluster.node(id).members();
        assert_eq!(members.keys().copied().collect::<Vec<_>>(), [1, 2, 3, 4]);
        assert_eq!(members[&4], addr);
    }
    // The writes may have moved the leadership.
    let leader = cluster.leader().await;
    client = cluster.client(leader).await;
    let status: BTreeMap<_, _> = client.status().await.unwrap().into_iter().collect();
    assert_eq!(status["role"], "leader");
    assert!(status["members"].contains(&format!("4={addr}")));

    // Adding it again, or a change on a follower, is refused.
    let err = client.add_member(4, &addr).await.unwrap_err();
    assert!(
        matches!(
            err,
            ClientError::Server {
                code: ErrorCode::InvalidArgument,
                ..
            }
        ),
        "{err:?}"
    );
    let follower = (1..=4).find(|&id| id != leader).unwrap();
    let mut other = cluster.client(follower).await;
    let err = other.remove_member(4).await.unwrap_err();
    assert!(matches!(err, ClientError::NotLeader { .. }), "{err:?}");
    drop(other);

    client.remove_member(follower).await.unwrap();
    cluster.stop(follower).await;
    put_many(&cluster, &mut client, 40..60).await;
    for id in cluster.up() {
        assert!(!cluster.node(id).members().contains_key(&follower));
        cluster.caught_up(id).await;
        check_many(cluster.node(id), 0..60);
    }
    drop(client);
    cluster.shut_down().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn members_with_another_secret_are_refused() {
    let secrets = BTreeMap::from([
        (1, b"right".to_vec()),
        (2, b"right".to_vec()),
        (3, b"wrong".to_vec()),
    ]);
    let cluster = TestCluster::start_with_secrets(3, None, secrets).await;
    // Nodes 1 and 2 elect one of them; node 3 takes no part.
    let leader = cluster.leader().await;
    let mut client = cluster.client(leader).await;
    put_many(&cluster, &mut client, 0..10).await;
    drop(client);
    sleep(Duration::from_millis(300)).await;
    let outsider = cluster.node(3).status();
    assert_eq!(outsider.applied, 0, "{outsider:?}");
    assert_ne!(outsider.role, Role::Leader);
    assert_ne!(outsider.leader, Some(leader), "{outsider:?}");
    cluster.shut_down().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn members_talk_over_tls_with_a_shared_secret() {
    use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};
    let certs = tempfile::tempdir().unwrap();
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = CertifiedIssuer::self_signed(ca_params, KeyPair::generate().unwrap()).unwrap();
    let key = KeyPair::generate().unwrap();
    let cert = CertificateParams::new(vec!["127.0.0.1".to_owned()])
        .unwrap()
        .signed_by(&key, &ca)
        .unwrap();
    let path = |name: &str| certs.path().join(name);
    std::fs::write(path("ca.pem"), ca.pem()).unwrap();
    std::fs::write(path("cert.pem"), cert.pem()).unwrap();
    std::fs::write(path("key.pem"), key.serialize_pem()).unwrap();
    let server = tls::server_config(&path("cert.pem"), &path("key.pem")).unwrap();
    let client = tls::client_config(&path("ca.pem")).unwrap();

    // Nodes start once TLS is set, so build the cluster by hand.
    let mut listeners = BTreeMap::new();
    for id in 1..=3 {
        listeners.insert(id, TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let mut cluster = TestCluster {
        addrs: listeners
            .iter()
            .map(|(&id, listener)| (id, listener.local_addr().unwrap().to_string()))
            .collect(),
        members: BTreeMap::new(),
        snapshots: None,
        joined: BTreeSet::new(),
        secrets: (1..=3).map(|id| (id, b"shared".to_vec())).collect(),
        tls: Some((server, client)),
    };
    for (id, listener) in listeners {
        let dir = tempfile::tempdir().unwrap();
        cluster.members.insert(id, Member { dir, running: None });
        cluster.run(id, listener);
    }
    let leader = cluster.leader().await;
    let mut client = cluster.client(leader).await;
    put_many(&cluster, &mut client, 0..20).await;
    for id in cluster.up() {
        cluster.caught_up(id).await;
        check_many(cluster.node(id), 0..20);
    }
    drop(client);
    cluster.shut_down().await;
}

/// Puts `k{i}` = `v{i}` for every `i` in `range`, through the leader.
async fn put_many(cluster: &TestCluster, client: &mut Client, range: std::ops::Range<u32>) {
    for i in range {
        let (key, value) = (format!("k{i}"), format!("v{i}"));
        cluster
            .on_leader(client, async |client| {
                client.put(key.as_bytes(), value.as_bytes()).await
            })
            .await;
    }
}

fn check_many(node: &Node, range: std::ops::Range<u32>) {
    for i in range {
        assert_eq!(
            db_get(node, format!("k{i}").as_bytes()),
            Some(format!("v{i}").into_bytes()),
            "node {} key {i}",
            node.id()
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_behind_the_compacted_log_catches_up_from_a_snapshot() {
    // A snapshot every 10 entries, and the log compacted right up to it.
    let mut cluster = TestCluster::start_with(3, Some((10, 0))).await;
    let mut client = cluster.client(cluster.leader().await).await;
    put_many(&cluster, &mut client, 0..5).await;
    // The writes may have moved the leadership: leave a follower of the current leader
    // behind, and keep the client off it.
    let leader = cluster.leader().await;
    let behind = cluster.up().into_iter().find(|&id| id != leader).unwrap();
    client = cluster.client(leader).await;
    cluster.caught_up(behind).await;
    let applied_at_stop = cluster.node(behind).status().applied;
    cluster.stop(behind).await;

    put_many(&cluster, &mut client, 5..60).await;
    // Overwrites and deletes, so loading the snapshot must change existing keys.
    cluster
        .on_leader(&mut client, async |client| {
            client.put(b"k1", b"changed").await
        })
        .await;
    cluster
        .on_leader(&mut client, async |client| client.delete(b"k2").await)
        .await;
    // Both running members compact their logs past what it holds, so whichever leads
    // when it comes back can only send it a snapshot.
    let mut snapshot = u64::MAX;
    for id in cluster.up() {
        snapshot = snapshot.min(cluster.snapshotted(id, applied_at_stop + 10).await);
    }

    cluster.restart(behind).await;
    cluster.caught_up(behind).await;
    let node = cluster.node(behind);
    // The entries it missed are gone from every log: it can only have the snapshot.
    assert!(node.status().snapshot >= snapshot, "{:?}", node.status());
    check_many(node, 3..60);
    assert_eq!(db_get(node, b"k0"), Some(b"v0".to_vec()));
    assert_eq!(db_get(node, b"k1"), Some(b"changed".to_vec()));
    assert_eq!(db_get(node, b"k2"), None);

    // It keeps replicating normally afterwards.
    put_many(&cluster, &mut client, 60..70).await;
    cluster.caught_up(behind).await;
    check_many(cluster.node(behind), 60..70);
    drop(client);
    cluster.shut_down().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cluster_with_compacted_logs_restarts_with_its_data() {
    let mut cluster = TestCluster::start_with(3, Some((7, 2))).await;
    let leader = cluster.leader().await;
    let mut client = cluster.client(leader).await;
    put_many(&cluster, &mut client, 0..50).await;
    cluster
        .on_leader(&mut client, async |client| client.delete(b"k10").await)
        .await;
    drop(client);
    for id in cluster.up() {
        cluster.caught_up(id).await;
        cluster.snapshotted(id, 0).await;
    }
    for id in cluster.up() {
        cluster.stop(id).await;
    }
    for id in 1..=3 {
        cluster.restart(id).await;
    }
    let leader = cluster.leader().await;
    let mut client = cluster.client(leader).await;
    put_many(&cluster, &mut client, 50..55).await;
    for i in (0..55u32).filter(|&i| i != 10) {
        let key = format!("k{i}");
        assert_eq!(
            cluster
                .on_leader(&mut client, async |client| client.get(key.as_bytes()).await)
                .await,
            Some(format!("v{i}").into_bytes())
        );
    }
    assert_eq!(
        cluster
            .on_leader(&mut client, async |client| client.get(b"k10").await)
            .await,
        None
    );
    drop(client);
    cluster.shut_down().await;
}
