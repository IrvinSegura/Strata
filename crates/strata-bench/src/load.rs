//! The clients: each connection runs requests one after another, closed loop or at a
//! fixed rate, and records how long each took.

use std::time::Duration;

use strata_protocol::{Client, Request, Response};
use tokio::time::{Instant, sleep, sleep_until, timeout};

use crate::histogram::Histogram;

/// How long a client looks for the leader before giving up.
const FIND_LEADER_TIMEOUT: Duration = Duration::from_secs(10);
/// How long one request may take before the connection is dropped and the request
/// counted as an error.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// The key with index `i`.
pub fn key(i: u64) -> Vec<u8> {
    format!("key:{i:012}").into_bytes()
}

/// A value of `size` bytes. Its content does not matter: nothing compresses it.
pub fn value(size: usize) -> Vec<u8> {
    b"abcdefghijklmnopqrstuvwxyz"
        .iter()
        .copied()
        .cycle()
        .take(size)
        .collect()
}

/// What every connection does.
#[derive(Debug, Clone)]
pub struct Workload {
    /// Servers to try; a cluster's followers redirect to the leader.
    pub addrs: Vec<String>,
    pub keys: u64,
    pub value_size: usize,
    /// Percentage of requests that are reads.
    pub reads: u8,
    /// Requests per second for this connection, or as fast as it gets answers.
    pub rate: Option<f64>,
    /// Requests sent before this instant are not recorded.
    pub measure_from: Instant,
    pub until: Instant,
}

/// What one connection measured.
#[derive(Debug, Default)]
pub struct Results {
    pub gets: Histogram,
    pub puts: Histogram,
    /// Requests that failed or timed out, among those measured.
    pub errors: u64,
    /// Times the connection was sent to another member, because the leader changed.
    pub redirects: u64,
    /// The first error seen, to show what went wrong.
    pub first_error: Option<String>,
    /// When the last measured request was answered: past the end of the run if the
    /// servers fell behind a fixed rate.
    pub finished: Option<Instant>,
}

impl Results {
    pub fn merge(&mut self, other: &Results) {
        self.gets.merge(&other.gets);
        self.puts.merge(&other.puts);
        self.errors += other.errors;
        self.redirects += other.redirects;
        if self.first_error.is_none() {
            self.first_error.clone_from(&other.first_error);
        }
        self.finished = self.finished.max(other.finished);
    }

    fn error(&mut self, measured: bool, error: String) {
        if measured {
            self.errors += 1;
            self.first_error.get_or_insert(error);
        }
    }
}

/// A small, fast generator; each connection seeds its own.
struct XorShift(u64);

impl XorShift {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

/// Connects to the leader: tries each address, and follows redirects.
///
/// # Errors
///
/// A description of the last failure, if no leader answered in time.
pub async fn connect(addrs: &[String]) -> Result<Client, String> {
    let deadline = Instant::now() + FIND_LEADER_TIMEOUT;
    let mut last_error = String::from("no address to try");
    let mut candidates: Vec<String> = addrs.to_vec();
    while Instant::now() < deadline {
        let Some(addr) = candidates.pop() else {
            sleep(Duration::from_millis(50)).await;
            candidates = addrs.to_vec();
            continue;
        };
        let mut client = match timeout(REQUEST_TIMEOUT, Client::connect(addr.as_str())).await {
            Ok(Ok(client)) => client,
            Ok(Err(err)) => {
                last_error = format!("{addr}: {err}");
                continue;
            }
            Err(_) => {
                last_error = format!("{addr}: connection timed out");
                continue;
            }
        };
        // A read only a leader answers.
        let probe = Request::Get { key: key(0) };
        match timeout(REQUEST_TIMEOUT, client.call(&probe)).await {
            Ok(Ok(Response::Value(_) | Response::NotFound)) => return Ok(client),
            Ok(Ok(Response::NotLeader {
                leader: Some(leader),
            })) => candidates.push(leader),
            Ok(Ok(Response::NotLeader { leader: None })) => {
                last_error = format!("{addr}: no leader elected");
            }
            Ok(Ok(other)) => last_error = format!("{addr}: {other:?}"),
            Ok(Err(err)) => last_error = format!("{addr}: {err}"),
            Err(_) => last_error = format!("{addr}: request timed out"),
        }
    }
    Err(last_error)
}

/// Writes keys `first..keys`, every `step`-th one, through the network.
///
/// # Errors
///
/// The first write that fails.
pub async fn preload(work: &Workload, first: u64, step: u64) -> Result<(), String> {
    let mut client = connect(&work.addrs).await?;
    let value = value(work.value_size);
    let mut i = first;
    while i < work.keys {
        let request = Request::Put {
            key: key(i),
            value: value.clone(),
        };
        match client.call(&request).await {
            Ok(Response::Ok) => i += step,
            Ok(Response::NotLeader { .. }) | Err(_) => client = connect(&work.addrs).await?,
            Ok(other) => return Err(format!("preloading key {i}: {other:?}")),
        }
    }
    Ok(())
}

/// Runs requests on one connection until `work.until`.
pub async fn run(work: Workload, seed: u64) -> Results {
    let mut results = Results::default();
    let mut rng = XorShift(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let value = value(work.value_size);
    let interval = work.rate.map(|rate| Duration::from_secs_f64(1.0 / rate));
    // Spread the connections' first requests over one interval, so a fixed rate does not
    // arrive in bursts.
    let mut next = Instant::now() + interval.map_or(Duration::ZERO, |i| i.mul_f64(unit(&mut rng)));
    let mut conn: Option<Client> = None;

    while next < work.until {
        // At a fixed rate, a request delayed by a slow answer to the one before counts
        // from when it was due: that wait is part of what a client would see, and
        // leaving it out would sample the slowest moments least (coordinated omission).
        // A request sent on time counts from when it is sent, so the timer waking up to
        // a millisecond late is not counted as the server's.
        let started = match interval {
            Some(_) if Instant::now() >= next => next,
            Some(_) => {
                sleep_until(next).await;
                Instant::now()
            }
            None => Instant::now(),
        };
        let measured = started >= work.measure_from;
        if let Some(interval) = interval {
            next += interval;
        } else {
            next = Instant::now();
        }

        let client = match &mut conn {
            Some(client) => client,
            None => match connect(&work.addrs).await {
                Ok(new) => conn.insert(new),
                Err(err) => {
                    results.error(measured, err);
                    continue;
                }
            },
        };
        let k = key(rng.next() % work.keys.max(1));
        let is_read = rng.next() % 100 < u64::from(work.reads);
        let request = if is_read {
            Request::Get { key: k }
        } else {
            Request::Put {
                key: k,
                value: value.clone(),
            }
        };
        let answer = timeout(REQUEST_TIMEOUT, client.call(&request)).await;
        let done = Instant::now();
        if measured {
            results.finished = Some(done);
        }
        let elapsed = done.duration_since(started);
        let nanos = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        match answer {
            Ok(Ok(Response::Ok | Response::Value(_) | Response::NotFound)) => {
                if measured {
                    let histogram = if is_read {
                        &mut results.gets
                    } else {
                        &mut results.puts
                    };
                    histogram.record(nanos);
                }
            }
            Ok(Ok(Response::NotLeader { .. })) => {
                results.redirects += 1;
                results.error(measured, "the leader changed".to_owned());
                conn = None;
            }
            Ok(Ok(Response::Error { code, message })) => {
                results.error(measured, format!("{code:?}: {message}"));
            }
            Ok(Ok(
                other
                @ (Response::Entries { .. } | Response::Status(_) | Response::Mismatch { .. }),
            )) => {
                results.error(measured, format!("unexpected answer {other:?}"));
            }
            Ok(Err(err)) => {
                results.error(measured, err.to_string());
                conn = None;
            }
            Err(_) => {
                results.error(measured, "request timed out".to_owned());
                conn = None;
            }
        }
    }
    results
}

fn unit(rng: &mut XorShift) -> f64 {
    #[allow(clippy::cast_precision_loss)]
    let unit = (rng.next() >> 11) as f64 / (1u64 << 53) as f64;
    unit
}
