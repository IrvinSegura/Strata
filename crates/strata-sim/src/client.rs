//! Simulated clients: each runs one operation at a time against the cluster, follows
//! redirects to the leader, and records what it did in the history.

use std::collections::{BTreeMap, VecDeque};

use strata_raft::NodeId;

use crate::history::{Action, CasResult, Op};
use crate::queue::{MS, Micros, SECOND};
use crate::rng::Rng;

/// How long a client waits for an answer before it gives up on an attempt.
pub(crate) const ATTEMPT_TIMEOUT: Micros = SECOND;
/// How long a client keeps retrying an operation the cluster refused.
const OP_DEADLINE: Micros = 5 * SECOND;

/// A request as a member receives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Request {
    Get(Vec<u8>),
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
    /// A compare-and-set: key, expected value, new value; `None` for absent.
    Cas(Vec<u8>, Option<Vec<u8>>, Option<Vec<u8>>),
}

impl Request {
    fn key(&self) -> &[u8] {
        match self {
            Request::Get(key)
            | Request::Put(key, _)
            | Request::Delete(key)
            | Request::Cas(key, ..) => key,
        }
    }
}

/// A member's answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Response {
    Ok,
    Value(Option<Vec<u8>>),
    /// A compare-and-set found this instead of the value it expected, and did nothing.
    Mismatch(Option<Vec<u8>>),
    /// Not the leader; the request had no effect.
    NotLeader(Option<NodeId>),
    /// The member is down; the request had no effect.
    Refused,
    /// A write may or may not take effect.
    Unknown(String),
}

/// What the world does next for a client.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Next {
    /// Send `request` to `node` after `delay`, as attempt `attempt`.
    Send {
        node: NodeId,
        delay: Micros,
        attempt: u64,
        request: Request,
    },
    /// Wake the client after `delay`.
    Wake(Micros),
}

/// How an operation ended, for the statistics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ending {
    Ok,
    /// Refused until the client gave up: no effect.
    Failed,
    /// A write whose outcome the client never learned.
    Unknown,
}

/// An operation that ended: what goes into the history, if anything, and how it ended.
#[derive(Debug)]
pub(crate) struct Done {
    /// `None` for an operation that had no effect.
    pub(crate) op: Option<Op>,
    pub(crate) ending: Ending,
}

#[derive(Debug)]
struct Pending {
    request: Request,
    invoke: Micros,
    attempt: u64,
}

#[derive(Debug)]
pub(crate) struct Client {
    pub(crate) id: usize,
    /// The member it sends to next: the leader, as far as it knows.
    target: NodeId,
    pending: Option<Pending>,
    attempts: u64,
    writes: u64,
    /// The latest value this client knows of on each key: what a compare-and-set expects.
    seen: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    /// Operations to run before any random one.
    pub(crate) script: VecDeque<Request>,
}

impl Client {
    pub(crate) fn new(id: usize, target: NodeId) -> Client {
        Client {
            id,
            target,
            pending: None,
            attempts: 0,
            writes: 0,
            seen: BTreeMap::new(),
            script: VecDeque::new(),
        }
    }

    /// Starts the next operation: the next scripted one, or a random one on one of
    /// `keys` keys: two fifths reads, three tenths puts, a tenth deletes and a fifth
    /// compare-and-sets. A compare-and-set mostly expects the latest value the client
    /// knows of, so that it often writes, and removes the key one time in five.
    pub(crate) fn start(&mut self, rng: &mut Rng, now: Micros, keys: usize) -> Next {
        let request = self.script.pop_front().unwrap_or_else(|| {
            let key = format!("k{}", rng.index(keys)).into_bytes();
            let mut value = || {
                self.writes += 1;
                format!("c{}-{}", self.id, self.writes).into_bytes()
            };
            match rng.between(0, 9) {
                0..=3 => Request::Get(key),
                4..=6 => Request::Put(key, value()),
                7 => Request::Delete(key),
                _ => {
                    let value = (!rng.chance(0.2)).then(value);
                    let expected = match self.seen.get(&key) {
                        Some(seen) if rng.chance(0.8) => seen.clone(),
                        _ if rng.chance(0.5) => None,
                        _ => Some(format!("c{}-{}", rng.index(5), rng.between(1, 20)).into_bytes()),
                    };
                    Request::Cas(key, expected, value)
                }
            }
        });
        self.attempts += 1;
        self.pending = Some(Pending {
            request: request.clone(),
            invoke: now,
            attempt: self.attempts,
        });
        Next::Send {
            node: self.target,
            delay: 0,
            attempt: self.attempts,
            request,
        }
    }

    /// Handles the answer to attempt `attempt`: returns what to do next, and the
    /// operation if it is over. Nothing for the answer to an attempt given up on.
    pub(crate) fn on_response(
        &mut self,
        rng: &mut Rng,
        now: Micros,
        nodes: &[NodeId],
        attempt: u64,
        response: Response,
    ) -> Option<(Next, Option<Done>)> {
        let pending = self.pending.as_ref().filter(|p| p.attempt == attempt)?;
        let is_read = matches!(pending.request, Request::Get(_));
        let is_cas = matches!(pending.request, Request::Cas(..));
        let key = pending.request.key().to_vec();
        let (action, end) = match response {
            Response::Value(value) if is_read => {
                self.seen.insert(key, value.clone());
                (Action::Get(value), Some(now))
            }
            Response::Ok if !is_read => {
                let action = self.write_action(CasResult::Swapped);
                let written = match &action {
                    Action::Put(value) => Some(value.clone()),
                    Action::Cas { value, .. } => value.clone(),
                    _ => None,
                };
                self.seen.insert(key, written);
                (action, Some(now))
            }
            Response::Mismatch(current) if is_cas => {
                self.seen.insert(key, current.clone());
                (self.write_action(CasResult::Mismatch(current)), Some(now))
            }
            Response::NotLeader(Some(leader)) => {
                self.target = leader;
                return Some(self.retry(rng, now, 0));
            }
            // A read has no effect, so one without an answer is simply tried again.
            Response::NotLeader(None) | Response::Refused => {
                return Some(self.retry_elsewhere(rng, now, nodes));
            }
            Response::Unknown(_) if is_read => return Some(self.retry_elsewhere(rng, now, nodes)),
            Response::Unknown(_) => {
                self.seen.remove(&key);
                (self.write_action(CasResult::Unknown), None)
            }
            response => unreachable!("{response:?} answers {:?}", pending.request),
        };
        let pending = self.pending.take().expect("checked above");
        let ending = if end.is_some() {
            Ending::Ok
        } else {
            Ending::Unknown
        };
        let op = Op {
            client: self.id,
            key: pending.request.key().to_vec(),
            action,
            invoke: pending.invoke,
            end,
        };
        let done = Done {
            op: Some(op),
            ending,
        };
        Some((Next::Wake(rng.between(0, 20 * MS)), Some(done)))
    }

    /// Gives up waiting on attempt `attempt`: a write's outcome becomes unknown, a read
    /// is tried again.
    pub(crate) fn on_timeout(
        &mut self,
        rng: &mut Rng,
        now: Micros,
        nodes: &[NodeId],
        attempt: u64,
    ) -> Option<(Next, Option<Done>)> {
        let reason = Response::Unknown("timed out".to_owned());
        self.on_response(rng, now, nodes, attempt, reason)
    }

    /// What the pending write did; `result` is how it ended, if a compare-and-set.
    fn write_action(&self, result: CasResult) -> Action {
        match &self
            .pending
            .as_ref()
            .expect("an operation is pending")
            .request
        {
            Request::Put(_, value) => Action::Put(value.clone()),
            Request::Delete(_) => Action::Delete,
            Request::Cas(_, expected, value) => Action::Cas {
                expected: expected.clone(),
                value: value.clone(),
                result,
            },
            Request::Get(_) => unreachable!("not a write"),
        }
    }

    fn retry_elsewhere(
        &mut self,
        rng: &mut Rng,
        now: Micros,
        nodes: &[NodeId],
    ) -> (Next, Option<Done>) {
        self.target = *rng.pick(nodes);
        let backoff = rng.between(10 * MS, 50 * MS);
        self.retry(rng, now, backoff)
    }

    /// Sends the pending operation again after `delay`, unless it has been refused for
    /// too long: then it ends without effect.
    fn retry(&mut self, rng: &mut Rng, now: Micros, delay: Micros) -> (Next, Option<Done>) {
        let pending = self.pending.as_mut().expect("an operation is pending");
        if now - pending.invoke > OP_DEADLINE {
            self.pending = None;
            let done = Done {
                op: None,
                ending: Ending::Failed,
            };
            return (Next::Wake(rng.between(0, 20 * MS)), Some(done));
        }
        self.attempts += 1;
        pending.attempt = self.attempts;
        let next = Next::Send {
            node: self.target,
            delay,
            attempt: self.attempts,
            request: pending.request.clone(),
        };
        (next, None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sent(next: &Next) -> (NodeId, u64) {
        match next {
            Next::Send { node, attempt, .. } => (*node, *attempt),
            Next::Wake(_) => panic!("expected a send, got {next:?}"),
        }
    }

    #[test]
    fn a_redirect_is_followed_within_the_same_operation() {
        let mut rng = Rng::new(1);
        let mut client = Client::new(0, 1);
        client
            .script
            .push_back(Request::Put(b"k".to_vec(), b"v".to_vec()));
        let (node, attempt) = sent(&client.start(&mut rng, 100, 1));
        assert_eq!((node, attempt), (1, 1));
        let (next, done) = client
            .on_response(&mut rng, 200, &[1, 2, 3], 1, Response::NotLeader(Some(3)))
            .unwrap();
        assert!(done.is_none());
        assert_eq!(sent(&next), (3, 2));
        // The answer to the first attempt is stale now.
        assert!(
            client
                .on_response(&mut rng, 250, &[1, 2, 3], 1, Response::Ok)
                .is_none()
        );
        let (_, done) = client
            .on_response(&mut rng, 300, &[1, 2, 3], 2, Response::Ok)
            .unwrap();
        let op = done.unwrap().op.unwrap();
        assert_eq!((op.invoke, op.end), (100, Some(300)));
        assert_eq!(op.action, Action::Put(b"v".to_vec()));
    }

    #[test]
    fn a_write_without_an_answer_has_an_unknown_outcome() {
        let mut rng = Rng::new(2);
        let mut client = Client::new(0, 1);
        client.script.push_back(Request::Delete(b"k".to_vec()));
        client.start(&mut rng, 0, 1);
        let (next, done) = client
            .on_timeout(&mut rng, ATTEMPT_TIMEOUT, &[1], 1)
            .unwrap();
        assert!(matches!(next, Next::Wake(_)));
        let done = done.unwrap();
        assert_eq!(done.ending, Ending::Unknown);
        assert_eq!(done.op.unwrap().end, None);
    }

    #[test]
    fn a_read_without_an_answer_is_retried_until_the_deadline() {
        let mut rng = Rng::new(3);
        let mut client = Client::new(0, 1);
        client.script.push_back(Request::Get(b"k".to_vec()));
        client.start(&mut rng, 0, 1);
        let (next, done) = client.on_timeout(&mut rng, SECOND, &[1, 2], 1).unwrap();
        assert!(done.is_none());
        let (_, attempt) = sent(&next);
        let (_, done) = client
            .on_response(
                &mut rng,
                OP_DEADLINE + 1,
                &[1, 2],
                attempt,
                Response::Refused,
            )
            .unwrap();
        let done = done.unwrap();
        assert_eq!(done.ending, Ending::Failed);
        assert!(done.op.is_none());
    }
}
