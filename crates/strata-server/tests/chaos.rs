//! Chaos against real processes: a cluster of three `strata` binaries, clients that read,
//! write, delete and compare-and-set a few keys over TCP, and a nemesis that kills
//! members with SIGKILL (`kill -9`) and restarts them, kills a majority or the whole
//! cluster at once, and freezes members with SIGSTOP. At the end, every member must
//! hold the same data, and the history of what the clients saw must be linearizable,
//! checked with the simulation's checker.
//!
//! Where the simulation runs the real code with a simulated clock, network and disk, this
//! runs the real binaries: real threads, sockets, timers, `fsync` and process deaths.
//!
//! It is isolated: each member keeps its files in a temporary directory of its own,
//! listens on a free port of 127.0.0.1, and the nemesis only signals the processes this
//! test started. It needs no root, changes no network settings, and leaves nothing
//! behind.
//!
//! `STRATA_CHAOS_SECS` sets how long the nemesis runs (10 seconds by default), and
//! `STRATA_CHAOS_SEED` its choices and the clients'; a failure prints the seed.
//!
//! ```text
//! STRATA_CHAOS_SECS=120 cargo test --release -p strata-server --test chaos -- --nocapture
//! ```

use std::collections::{BTreeMap, VecDeque};
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use strata_protocol::{Client, Request, Response};
use strata_sim::checker::{self, Failure};
use strata_sim::history::{Action, CasResult, Op};
use strata_storage::{Db, Options};
use tempfile::TempDir;
use tokio::time::{sleep, timeout};

const MEMBERS: usize = 3;
const CLIENTS: usize = 4;
const KEYS: usize = 3;
/// How long a member may take to start listening.
const START_PATIENCE: Duration = Duration::from_secs(20);
/// How long a client waits for one answer.
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(1);
/// How long a client keeps retrying an operation the cluster refused.
const OP_DEADLINE: Duration = Duration::from_secs(5);
/// How long members have to agree once the nemesis stops.
const CONVERGE_PATIENCE: Duration = Duration::from_secs(60);

/// `SplitMix64`, enough for the nemesis' and the clients' choices.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn index(&mut self, len: usize) -> usize {
        usize::try_from(self.below(len as u64)).unwrap()
    }

    fn millis(&mut self, lo: u64, hi: u64) -> Duration {
        Duration::from_millis(lo + self.below(hi - lo + 1))
    }
}

/// One member: its directory, address and process, when it runs.
struct Member {
    id: usize,
    dir: TempDir,
    addr: String,
    child: Option<Child>,
    /// The last lines it logged, for a failure report.
    logs: Arc<Mutex<VecDeque<String>>>,
}

impl Member {
    fn start(&mut self, cluster: &str) {
        let mut child = Command::new(env!("CARGO_BIN_EXE_strata"))
            .arg("--data-dir")
            .arg(self.dir.path())
            .args(["--node-id", &self.id.to_string(), "--cluster", cluster])
            .args(["--raft-tick", "20", "--snapshot-entries", "200"])
            .env("RUST_LOG", "info")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("cannot start strata");
        let stderr = BufReader::new(child.stderr.take().unwrap());
        let (ready, listening) = mpsc::channel();
        let logs = Arc::clone(&self.logs);
        // Keeps reading until the process exits, so it never blocks on a full pipe.
        thread::spawn(move || {
            for line in stderr.lines().map_while(Result::ok) {
                if line.contains("listening on") {
                    let _ = ready.send(());
                }
                let mut logs = logs.lock().unwrap();
                if logs.len() == 50 {
                    logs.pop_front();
                }
                logs.push_back(line);
            }
        });
        listening
            .recv_timeout(START_PATIENCE)
            .unwrap_or_else(|_| panic!("member {} did not start: {:#?}", self.id, self.logs));
        self.child = Some(child);
    }

    /// `kill -9`: the process dies at once, with no chance to sync or save anything.
    fn kill(&mut self) {
        if let Some(mut child) = self.child.take() {
            child.kill().unwrap();
            child.wait().unwrap();
        }
    }

    fn signal(&self, signal: &str) {
        if let Some(child) = &self.child {
            let status = Command::new("kill")
                .args([signal, &child.id().to_string()])
                .status()
                .unwrap();
            assert!(status.success(), "kill {signal} failed");
        }
    }

    /// Stops the process cleanly with SIGTERM.
    fn terminate(&mut self) {
        self.signal("-TERM");
        if let Some(mut child) = self.child.take() {
            let status = child.wait().unwrap();
            assert!(status.success(), "member {} exited with {status}", self.id);
        }
    }
}

struct Cluster {
    members: Vec<Member>,
    spec: String,
}

impl Cluster {
    fn start() -> Cluster {
        // Free ports: bound, then released for the members. Another process could take
        // one meanwhile, which is unlikely within a test.
        let listeners: Vec<_> = (0..MEMBERS)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let addrs: Vec<String> = listeners
            .iter()
            .map(|listener| listener.local_addr().unwrap().to_string())
            .collect();
        drop(listeners);
        let spec = addrs
            .iter()
            .enumerate()
            .map(|(i, addr)| format!("{}={addr}", i + 1))
            .collect::<Vec<_>>()
            .join(",");
        let mut members: Vec<Member> = addrs
            .into_iter()
            .enumerate()
            .map(|(i, addr)| Member {
                id: i + 1,
                dir: tempfile::tempdir().unwrap(),
                addr,
                child: None,
                logs: Arc::default(),
            })
            .collect();
        for member in &mut members {
            member.start(&spec);
        }
        Cluster { members, spec }
    }

    fn addrs(&self) -> Vec<String> {
        self.members.iter().map(|m| m.addr.clone()).collect()
    }

    fn logs(&self) -> String {
        self.members
            .iter()
            .map(|m| format!("member {}:\n{:#?}", m.id, m.logs.lock().unwrap()))
            .collect::<Vec<_>>()
            .join("\n")
    }
}

/// What the nemesis did.
#[derive(Debug, Default)]
struct Faults {
    kills: u64,
    majority_kills: u64,
    pauses: u64,
}

/// Injects faults until `stop`, then leaves every member running.
fn nemesis(cluster: &mut Cluster, seed: u64, stop: &AtomicBool) -> Faults {
    let mut rng = Rng(seed);
    let mut faults = Faults::default();
    let spec = cluster.spec.clone();
    while !stop.load(Ordering::Relaxed) {
        thread::sleep(rng.millis(200, 1200));
        match rng.below(10) {
            // One member, the leader or another: the rest keep a majority.
            0..=4 => {
                let victim = rng.index(MEMBERS);
                cluster.members[victim].kill();
                faults.kills += 1;
                thread::sleep(rng.millis(50, 1500));
                cluster.members[victim].start(&spec);
            }
            // A majority, or everyone: nothing commits until they are back, and what
            // was acknowledged must come back from their disks.
            5..=6 => {
                let count = 2 + rng.index(MEMBERS - 1);
                let first = rng.index(MEMBERS);
                let victims: Vec<usize> = (0..count).map(|i| (first + i) % MEMBERS).collect();
                for &victim in &victims {
                    cluster.members[victim].kill();
                }
                faults.kills += victims.len() as u64;
                faults.majority_kills += 1;
                thread::sleep(rng.millis(50, 1000));
                for &victim in &victims {
                    cluster.members[victim].start(&spec);
                }
            }
            // A process that stops running for a while, as on an overloaded machine,
            // and then handles everything that arrived meanwhile.
            _ => {
                let victim = rng.index(MEMBERS);
                cluster.members[victim].signal("-STOP");
                faults.pauses += 1;
                thread::sleep(rng.millis(100, 1500));
                cluster.members[victim].signal("-CONT");
            }
        }
    }
    faults
}

fn micros(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_micros()).unwrap()
}

/// How one operation ended.
enum Ending {
    /// With this answer.
    Answered(Response),
    /// A write whose outcome the client never learned.
    Unknown,
    /// Refused until the deadline: it had no effect.
    Refused,
}

/// A client: one connection at a time, to the member it believes leads.
struct Session {
    addrs: Vec<String>,
    target: String,
    conn: Option<Client>,
    rng: Rng,
}

impl Session {
    /// Sends `request` until a member answers it, following redirects. A write that may
    /// have reached a member without an answer ends there: retrying it could apply it
    /// twice.
    async fn run(&mut self, request: &Request, deadline: Duration) -> Ending {
        let is_read = matches!(request, Request::Get { .. });
        let started = Instant::now();
        while started.elapsed() < deadline {
            if self.conn.is_none() {
                let connected =
                    timeout(ATTEMPT_TIMEOUT, Client::connect(self.target.as_str())).await;
                if let Ok(Ok(client)) = connected {
                    self.conn = Some(client);
                } else {
                    // Not sent: no effect, try another member.
                    self.elsewhere();
                    sleep(Duration::from_millis(20)).await;
                    continue;
                }
            }
            let conn = self.conn.as_mut().unwrap();
            let Ok(Ok(response)) = timeout(ATTEMPT_TIMEOUT, conn.call(request)).await else {
                // Sent, maybe received, never answered.
                self.conn = None;
                if is_read {
                    self.elsewhere();
                    continue;
                }
                return Ending::Unknown;
            };
            match response {
                Response::NotLeader {
                    leader: Some(leader),
                } => {
                    self.target = leader;
                    self.conn = None;
                }
                Response::NotLeader { leader: None } => {
                    self.elsewhere();
                    sleep(Duration::from_millis(50)).await;
                }
                Response::Error { code, message } => match code {
                    // Leadership changed, or the member stopped, before the write committed.
                    strata_protocol::ErrorCode::Indeterminate
                    | strata_protocol::ErrorCode::Unavailable
                        if !is_read =>
                    {
                        self.conn = None;
                        return Ending::Unknown;
                    }
                    strata_protocol::ErrorCode::Unavailable => {
                        self.conn = None;
                        self.elsewhere();
                    }
                    _ => panic!("unexpected error for {request:?}: {code}: {message}"),
                },
                response => return Ending::Answered(response),
            }
        }
        Ending::Refused
    }

    fn elsewhere(&mut self) {
        self.conn = None;
        self.target = self.addrs[self.rng.index(self.addrs.len())].clone();
    }
}

/// Runs operations until `stop`; returns what it saw.
async fn client(
    id: usize,
    addrs: Vec<String>,
    seed: u64,
    start: Instant,
    stop: Arc<AtomicBool>,
) -> Vec<Op> {
    let mut rng = Rng(seed);
    let target = addrs[rng.index(addrs.len())].clone();
    let mut session = Session {
        addrs,
        target,
        conn: None,
        rng: Rng(seed ^ 0xc11e),
    };
    let mut history = Vec::new();
    let mut latest: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
    let mut writes = 0u64;
    while !stop.load(Ordering::Relaxed) {
        let key = format!("k{}", rng.index(KEYS)).into_bytes();
        let mut value = || {
            writes += 1;
            format!("c{id}-{writes}").into_bytes()
        };
        let request = match rng.below(10) {
            0..=3 => Request::Get { key: key.clone() },
            4..=5 => Request::Put {
                key: key.clone(),
                value: value(),
            },
            6 => Request::Delete { key: key.clone() },
            _ => Request::CompareAndSet {
                key: key.clone(),
                expected: match latest.get(&key) {
                    Some(known) if rng.below(5) > 0 => known.clone(),
                    _ => None,
                },
                value: (rng.below(5) > 0).then(value),
            },
        };
        let invoke = micros(start);
        let ending = session.run(&request, OP_DEADLINE).await;
        if let Some(op) = record(id, &request, invoke, ending, micros(start)) {
            if let Some(value) = known_value(&op) {
                latest.insert(key, value);
            } else {
                latest.remove(&key);
            }
            history.push(op);
        }
    }
    history
}

/// The history entry for `request`, which ended with `ending` at `end`.
fn record(client: usize, request: &Request, invoke: u64, ending: Ending, end: u64) -> Option<Op> {
    let (end, response) = match ending {
        Ending::Answered(response) => (Some(end), Some(response)),
        Ending::Unknown => (None, None),
        Ending::Refused => return None,
    };
    let (key, action) = match (request, response) {
        (Request::Get { key }, Some(Response::Value(value))) => (key, Action::Get(Some(value))),
        (Request::Get { key }, Some(Response::NotFound)) => (key, Action::Get(None)),
        (Request::Put { key, value }, Some(Response::Ok) | None) => {
            (key, Action::Put(value.clone()))
        }
        (Request::Delete { key }, Some(Response::Ok) | None) => (key, Action::Delete),
        (
            Request::CompareAndSet {
                key,
                expected,
                value,
            },
            response,
        ) => {
            let result = match response {
                Some(Response::Ok) => CasResult::Swapped,
                Some(Response::Mismatch { current }) => CasResult::Mismatch(current),
                None => CasResult::Unknown,
                Some(other) => panic!("unexpected answer {other:?} to {request:?}"),
            };
            let action = Action::Cas {
                expected: expected.clone(),
                value: value.clone(),
                result,
            };
            (key, action)
        }
        (request, response) => panic!("unexpected answer {response:?} to {request:?}"),
    };
    Some(Op {
        client,
        key: key.clone(),
        action,
        invoke,
        end,
    })
}

/// What the key holds after `op`, if the client knows.
#[allow(clippy::option_option, reason = "absent is a value the client knows")]
fn known_value(op: &Op) -> Option<Option<Vec<u8>>> {
    match &op.action {
        _ if op.end.is_none() => None,
        Action::Get(value)
        | Action::Cas {
            value,
            result: CasResult::Swapped,
            ..
        }
        | Action::Cas {
            result: CasResult::Mismatch(value),
            ..
        } => Some(value.clone()),
        Action::Put(value) => Some(Some(value.clone())),
        Action::Delete => Some(None),
        Action::Cas { .. } => None,
    }
}

/// Every member's `(commit, applied)`, as its status reports it.
async fn indexes(addrs: &[String]) -> Option<Vec<(String, String)>> {
    let mut indexes = Vec::new();
    for addr in addrs {
        let mut client = timeout(ATTEMPT_TIMEOUT, Client::connect(addr.as_str()))
            .await
            .ok()?
            .ok()?;
        let fields = timeout(ATTEMPT_TIMEOUT, client.status()).await.ok()?.ok()?;
        let field = |name: &str| {
            fields
                .iter()
                .find(|(n, _)| n == name)
                .map(|(_, v)| v.clone())
                .unwrap_or_default()
        };
        indexes.push((field("commit"), field("applied")));
    }
    Some(indexes)
}

/// Every pair in the database of the member in `dir`, opened directly.
fn contents(dir: &Path) -> Vec<(Vec<u8>, Vec<u8>)> {
    let db = Db::open(dir.join("kv"), &Options::default()).unwrap();
    db.snapshot().unwrap().map(Result::unwrap).collect()
}

/// What the clients saw while the nemesis ran, and once it stopped.
struct Run {
    faults: Faults,
    history: Vec<Op>,
    /// When the nemesis stopped and every member was back up.
    faults_over: u64,
}

/// Runs the clients against `cluster` for `secs` seconds of faults, then two more
/// without.
fn run(
    runtime: &tokio::runtime::Runtime,
    cluster: &mut Cluster,
    seed: u64,
    secs: u64,
    start: Instant,
) -> Run {
    let addrs = cluster.addrs();
    let stop = Arc::new(AtomicBool::new(false));
    let nemesis_stop = AtomicBool::new(false);
    let faults_over = AtomicU64::new(0);
    let (faults, history) = thread::scope(|scope| {
        let nemesis = scope.spawn(|| nemesis(cluster, seed, &nemesis_stop));
        let history = runtime.block_on(async {
            let clients: Vec<_> = (0..CLIENTS)
                .map(|id| {
                    let seed = seed ^ (id as u64 + 1).wrapping_mul(0x5851_f42d_4c95_7f2d);
                    tokio::spawn(client(id, addrs.clone(), seed, start, Arc::clone(&stop)))
                })
                .collect();
            sleep(Duration::from_secs(secs)).await;
            // The nemesis stops first and brings every member back; clients run on for
            // a while, so the cluster must make progress again.
            nemesis_stop.store(true, Ordering::Relaxed);
            while !nemesis.is_finished() {
                sleep(Duration::from_millis(50)).await;
            }
            faults_over.store(micros(start), Ordering::Relaxed);
            sleep(Duration::from_secs(2)).await;
            stop.store(true, Ordering::Relaxed);
            let mut history = Vec::new();
            for client in clients {
                history.extend(client.await.unwrap());
            }
            history
        });
        (nemesis.join().unwrap(), history)
    });
    Run {
        faults,
        history,
        faults_over: faults_over.load(Ordering::Relaxed),
    }
}

/// Reads every key once the faults are over; they must be answered.
async fn final_reads(addrs: &[String], seed: u64, start: Instant) -> Vec<Op> {
    let mut session = Session {
        target: addrs[0].clone(),
        addrs: addrs.to_vec(),
        conn: None,
        rng: Rng(seed ^ 0xf1a1),
    };
    let mut finals = Vec::new();
    for key in 0..KEYS {
        let request = Request::Get {
            key: format!("k{key}").into_bytes(),
        };
        let invoke = micros(start);
        let ending = session.run(&request, CONVERGE_PATIENCE).await;
        let op = record(CLIENTS, &request, invoke, ending, micros(start));
        finals.push(op.unwrap_or_else(|| panic!("final read of k{key} failed (seed {seed})")));
    }
    finals
}

/// Waits until every member has committed and applied the same log.
async fn caught_up(addrs: &[String]) -> bool {
    let deadline = Instant::now() + CONVERGE_PATIENCE;
    while Instant::now() < deadline {
        if let Some(indexes) = indexes(addrs).await
            && indexes.iter().all(|i| *i == indexes[0] && i.0 == i.1)
        {
            return true;
        }
        sleep(Duration::from_millis(100)).await;
    }
    false
}

#[test]
fn a_cluster_of_real_processes_survives_kill_9() {
    let seed = std::env::var("STRATA_CHAOS_SEED")
        .ok()
        .and_then(|seed| seed.parse().ok())
        .unwrap_or_else(|| {
            let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
            now.map_or(0, |now| now.as_secs() ^ u64::from(now.subsec_nanos()))
        });
    let secs = std::env::var("STRATA_CHAOS_SECS")
        .ok()
        .and_then(|secs| secs.parse().ok())
        .unwrap_or(10);
    eprintln!("chaos: seed {seed}, {secs} s (STRATA_CHAOS_SEED and STRATA_CHAOS_SECS)");

    let mut cluster = Cluster::start();
    let addrs = cluster.addrs();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let start = Instant::now();
    let Run {
        faults,
        mut history,
        faults_over,
    } = run(&runtime, &mut cluster, seed, secs, start);
    let wrote_after_faults = history.iter().any(|op| {
        op.invoke >= faults_over && op.end.is_some() && !matches!(op.action, Action::Get(_))
    });
    let finals = runtime.block_on(final_reads(&addrs, seed, start));
    history.extend(finals.iter().cloned());

    // Every member applies the same log, then holds the same data, which the final reads
    // returned.
    assert!(
        runtime.block_on(caught_up(&addrs)),
        "members did not catch up (seed {seed}):\n{}",
        cluster.logs()
    );
    for member in &mut cluster.members {
        member.terminate();
    }
    let data: Vec<_> = cluster
        .members
        .iter()
        .map(|m| contents(m.dir.path()))
        .collect();
    for (member, held) in cluster.members.iter().zip(&data).skip(1) {
        assert_eq!(
            held, &data[0],
            "members 1 and {} hold different data (seed {seed})",
            member.id
        );
    }
    for op in &finals {
        let held = data[0]
            .iter()
            .find(|(key, _)| *key == op.key)
            .map(|(_, v)| v.clone());
        assert_eq!(
            op.action,
            Action::Get(held),
            "final read of {} (seed {seed})",
            String::from_utf8_lossy(&op.key)
        );
    }

    let failures = checker::check(&history);
    for failure in &failures {
        if let Failure::NotLinearizable { key, ops } = failure {
            eprintln!("key {} is not linearizable:", String::from_utf8_lossy(key));
            for op in ops {
                eprintln!("  {op}");
            }
        }
    }
    assert!(
        failures.is_empty(),
        "not linearizable (seed {seed}): {failures:?}"
    );

    let answered = history.iter().filter(|op| op.end.is_some()).count();
    eprintln!(
        "chaos: {answered} operations answered, {} unknown; {} kills ({} of a majority or \
         more), {} pauses",
        history.len() - answered,
        faults.kills,
        faults.majority_kills,
        faults.pauses
    );
    assert!(faults.kills > 0, "the nemesis killed nothing");
    assert!(answered > 100, "only {answered} operations were answered");
    assert!(
        wrote_after_faults,
        "no write succeeded once the faults stopped"
    );
}
