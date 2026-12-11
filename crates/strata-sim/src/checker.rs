//! Checks that a history of reads and writes is linearizable: that every operation can
//! be given a single instant between its invocation and its response at which it took
//! effect, such that every read returns the latest value written before it.
//!
//! Linearizability is compositional, so each key is checked on its own. The search is
//! the algorithm of Wing and Gong with Lowe's memoization: walk the history in time
//! order, tentatively linearize any operation that has been invoked, backtrack when an
//! operation's response is reached before it could be placed, and never explore the
//! same set of placed operations with the same value twice. Sets of placed operations
//! are remembered by a 128-bit Zobrist hash, updated in constant time as operations are
//! placed and removed.

use std::collections::{BTreeMap, HashMap, HashSet};

use crate::history::{Action, CasResult, Op};

/// Search steps per key before the checker gives up. Each step is constant work and at
/// most one cache entry. Histories the simulator produces need at most a few steps per
/// operation when they are linearizable; proving one is not can take far more.
const STEP_LIMIT: u64 = 2_000_000;

/// Why a history failed the check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Failure {
    /// No order of the key's operations explains what the reads returned.
    NotLinearizable {
        /// The key.
        key: Vec<u8>,
        /// Every operation on it, in invocation order.
        ops: Vec<Op>,
    },
    /// The search took too long to decide.
    GaveUp {
        /// The key.
        key: Vec<u8>,
    },
}

/// Checks every key of `ops`; returns the keys that fail.
pub fn check(ops: &[Op]) -> Vec<Failure> {
    let mut by_key: BTreeMap<&[u8], Vec<&Op>> = BTreeMap::new();
    for op in ops {
        by_key.entry(&op.key).or_default().push(op);
    }
    let mut failures = Vec::new();
    for (key, mut ops) in by_key {
        match check_key(&ops) {
            Some(true) => {}
            Some(false) => {
                ops.sort_by_key(|op| op.invoke);
                failures.push(Failure::NotLinearizable {
                    key: key.to_vec(),
                    ops: ops.into_iter().cloned().collect(),
                });
            }
            None => failures.push(Failure::GaveUp { key: key.to_vec() }),
        }
    }
    failures
}

/// What an operation does to the key's value, which is interned: 0 is absent.
#[derive(Clone, Copy)]
enum Step {
    Read(u32),
    Write(u32),
    /// A compare-and-set known to have written: the value was `expected`.
    Swap {
        expected: u32,
        value: u32,
    },
    /// A compare-and-set whose outcome is unknown: it wrote if the value was `expected`.
    MaybeSwap {
        expected: u32,
        value: u32,
    },
}

/// One end of an operation in the time-ordered list.
#[derive(Clone, Copy)]
struct Entry {
    op: usize,
    is_call: bool,
    /// For a call: the list position of its return.
    ret: usize,
}

/// Whether one key's operations are linearizable; `None` if the search gave up.
#[allow(
    clippy::too_many_lines,
    reason = "one search; its parts share every local"
)]
fn check_key<'a>(ops: &[&'a Op]) -> Option<bool> {
    // A write whose outcome is unknown and whose value nobody read can always be placed
    // last, where it changes nothing: leave it out to keep the search small. A
    // compare-and-set reads too: the value it expected, and the one it found instead.
    let read: HashSet<&'a [u8]> = ops
        .iter()
        .flat_map(|op| match &op.action {
            Action::Get(Some(value)) => vec![value.as_slice()],
            Action::Cas {
                expected, result, ..
            } => {
                let found = match result {
                    CasResult::Mismatch(Some(current)) => Some(current),
                    _ => None,
                };
                expected.iter().chain(found).map(Vec::as_slice).collect()
            }
            _ => Vec::new(),
        })
        .collect();
    let ops: Vec<&'a Op> = ops
        .iter()
        .copied()
        .filter(|op| {
            !matches!(&op.action, Action::Put(value)
                if op.end.is_none() && !read.contains(value.as_slice()))
        })
        .collect();

    let mut values: HashMap<&[u8], u32> = HashMap::new();
    let mut intern = |value: Option<&'a [u8]>| -> u32 {
        value.map_or(0, |value| {
            let next = u32::try_from(values.len() + 1).expect("fewer values than u32");
            *values.entry(value).or_insert(next)
        })
    };
    let steps: Vec<Step> = ops
        .iter()
        .map(|op| match &op.action {
            Action::Get(value) => Step::Read(intern(value.as_deref())),
            Action::Put(value) => Step::Write(intern(Some(value))),
            Action::Delete => Step::Write(0),
            Action::Cas {
                result: CasResult::Mismatch(current),
                ..
            } => Step::Read(intern(current.as_deref())),
            Action::Cas {
                expected,
                value,
                result,
            } => {
                let expected = intern(expected.as_deref());
                let value = intern(value.as_deref());
                if *result == CasResult::Unknown {
                    Step::MaybeSwap { expected, value }
                } else {
                    Step::Swap { expected, value }
                }
            }
        })
        .collect();

    // Calls and returns in time order; a call before a return at the same instant, so
    // operations that touch in time count as concurrent.
    let mut events: Vec<(u64, bool, usize)> = Vec::with_capacity(ops.len() * 2);
    for (i, op) in ops.iter().enumerate() {
        events.push((op.invoke, false, i));
        events.push((op.end.unwrap_or(u64::MAX), true, i));
    }
    events.sort_unstable();
    // List positions: 0 is the head, 1..=len the entries, len + 1 the tail.
    let len = events.len();
    let tail = len + 1;
    let mut ret_pos = vec![0; ops.len()];
    for (pos, &(_, is_return, op)) in events.iter().enumerate() {
        if is_return {
            ret_pos[op] = pos + 1;
        }
    }
    let entries: Vec<Entry> = std::iter::once(Entry {
        op: 0,
        is_call: false,
        ret: 0,
    })
    .chain(events.iter().map(|&(_, is_return, op)| Entry {
        op,
        is_call: !is_return,
        ret: ret_pos[op],
    }))
    .collect();
    let mut next: Vec<usize> = (1..=tail).collect();
    next.push(tail);
    let mut prev: Vec<usize> = std::iter::once(0).chain(0..=len).collect();

    // A random 128-bit key per operation; a set's hash is the XOR of its members' keys.
    let mut rng = crate::rng::Rng::new(0x5a0b_1157);
    let keys: Vec<u128> = (0..ops.len())
        .map(|_| (u128::from(rng.next_u64()) << 64) | u128::from(rng.next_u64()))
        .collect();
    let mut placed = 0u128;
    let mut seen: HashSet<(u128, u32)> = HashSet::new();
    let mut stack: Vec<(usize, u32)> = Vec::new();
    let mut value = 0u32;
    let mut pos = next[0];
    let mut budget = STEP_LIMIT;

    let unlink = |next: &mut Vec<usize>, prev: &mut Vec<usize>, at: usize| {
        next[prev[at]] = next[at];
        prev[next[at]] = prev[at];
    };
    let relink = |next: &mut Vec<usize>, prev: &mut Vec<usize>, at: usize| {
        next[prev[at]] = at;
        prev[next[at]] = at;
    };

    while pos != tail {
        budget = budget.checked_sub(1)?;
        let entry = entries[pos];
        if entry.is_call {
            let after = match steps[entry.op] {
                Step::Read(read) => (read == value).then_some(value),
                Step::Write(written) => Some(written),
                Step::Swap {
                    expected,
                    value: written,
                } => (expected == value).then_some(written),
                Step::MaybeSwap {
                    expected,
                    value: written,
                } => Some(if expected == value { written } else { value }),
            };
            if let Some(after) = after
                && seen.insert((placed ^ keys[entry.op], after))
            {
                placed ^= keys[entry.op];
                stack.push((pos, value));
                value = after;
                unlink(&mut next, &mut prev, pos);
                unlink(&mut next, &mut prev, entry.ret);
                pos = next[0];
                continue;
            }
            pos = next[pos];
        } else {
            // An operation returned before it could be placed: undo the last placement.
            let Some((call, before)) = stack.pop() else {
                return Some(false);
            };
            let op = entries[call].op;
            value = before;
            placed ^= keys[op];
            relink(&mut next, &mut prev, entries[call].ret);
            relink(&mut next, &mut prev, call);
            pos = next[call];
        }
    }
    Some(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn op(client: usize, action: Action, invoke: u64, end: Option<u64>) -> Op {
        Op {
            client,
            key: b"k".to_vec(),
            action,
            invoke,
            end,
        }
    }

    fn put(client: usize, value: &str, invoke: u64, end: Option<u64>) -> Op {
        op(client, Action::Put(value.as_bytes().to_vec()), invoke, end)
    }

    fn get(client: usize, value: Option<&str>, invoke: u64, end: u64) -> Op {
        let read = value.map(|v| v.as_bytes().to_vec());
        op(client, Action::Get(read), invoke, Some(end))
    }

    fn ok(ops: &[Op]) -> bool {
        check(ops).is_empty()
    }

    #[test]
    fn sequential_reads_see_the_last_write() {
        assert!(ok(&[
            get(0, None, 0, 1),
            put(0, "a", 2, Some(3)),
            get(1, Some("a"), 4, 5),
            op(0, Action::Delete, 6, Some(7)),
            get(1, None, 8, 9),
        ]));
    }

    #[test]
    fn a_stale_read_is_caught() {
        let failures = check(&[
            put(0, "a", 0, Some(1)),
            put(0, "b", 2, Some(3)),
            get(1, Some("a"), 4, 5),
        ]);
        assert!(matches!(&failures[..], [Failure::NotLinearizable { ops, .. }] if ops.len() == 3));
    }

    #[test]
    fn concurrent_operations_may_take_effect_in_either_order() {
        // The put overlaps both reads: one sees the old value, the next the new one.
        assert!(ok(&[
            put(0, "a", 0, Some(10)),
            get(1, None, 1, 2),
            get(2, Some("a"), 3, 4),
        ]));
        // But once a read saw the new value, a later read cannot see the old one.
        assert!(!ok(&[
            put(0, "a", 0, Some(10)),
            get(1, Some("a"), 1, 2),
            get(2, None, 3, 4),
        ]));
    }

    #[test]
    fn a_write_with_an_unknown_outcome_may_apply_late_or_never() {
        assert!(ok(&[put(0, "a", 0, None), get(1, None, 5, 6)]));
        assert!(ok(&[
            put(0, "a", 0, None),
            get(1, None, 5, 6),
            get(1, Some("a"), 100, 101),
        ]));
        // But not before it was sent.
        assert!(!ok(&[get(1, Some("a"), 0, 1), put(0, "a", 5, None)]));
    }

    #[test]
    fn a_value_read_before_any_write_is_caught() {
        assert!(!ok(&[get(0, Some("ghost"), 0, 1)]));
    }

    #[test]
    fn keys_are_checked_on_their_own() {
        let mut other = put(0, "x", 0, Some(1));
        other.key = b"other".to_vec();
        let failures = check(&[other, put(0, "a", 0, Some(1)), get(1, None, 2, 3)]);
        assert!(matches!(&failures[..], [Failure::NotLinearizable { key, .. }] if key == b"k"));
    }

    fn cas(
        client: usize,
        (expected, value): (Option<&str>, Option<&str>),
        result: CasResult,
        invoke: u64,
        end: Option<u64>,
    ) -> Op {
        let bytes = |value: Option<&str>| value.map(|v| v.as_bytes().to_vec());
        let action = Action::Cas {
            expected: bytes(expected),
            value: bytes(value),
            result,
        };
        op(client, action, invoke, end)
    }

    fn found(value: Option<&str>) -> CasResult {
        CasResult::Mismatch(value.map(|v| v.as_bytes().to_vec()))
    }

    #[test]
    fn a_compare_and_set_writes_only_over_its_expected_value() {
        assert!(ok(&[
            put(0, "a", 0, Some(1)),
            cas(0, (Some("a"), Some("b")), CasResult::Swapped, 2, Some(3)),
            get(1, Some("b"), 4, 5),
            cas(1, (Some("a"), Some("c")), found(Some("b")), 6, Some(7)),
            cas(1, (Some("b"), None), CasResult::Swapped, 8, Some(9)),
            get(0, None, 10, 11),
        ]));
        // A swap that cannot have seen its expected value.
        assert!(!ok(&[
            put(0, "a", 0, Some(1)),
            cas(1, (Some("z"), Some("b")), CasResult::Swapped, 2, Some(3)),
        ]));
        // A mismatch reports what the key held, like a read.
        assert!(!ok(&[
            put(0, "a", 0, Some(1)),
            cas(1, (None, Some("b")), found(Some("stale")), 2, Some(3)),
        ]));
    }

    #[test]
    fn two_compare_and_sets_from_the_same_value_cannot_both_win() {
        let racing = |second_wins: bool| {
            vec![
                put(0, "a", 0, Some(1)),
                cas(1, (Some("a"), Some("b")), CasResult::Swapped, 2, Some(10)),
                cas(
                    2,
                    (Some("a"), Some("c")),
                    if second_wins {
                        CasResult::Swapped
                    } else {
                        found(Some("b"))
                    },
                    3,
                    Some(11),
                ),
            ]
        };
        assert!(ok(&racing(false)));
        assert!(!ok(&racing(true)));
    }

    #[test]
    fn a_compare_and_set_with_an_unknown_outcome_may_or_may_not_apply() {
        let history = |read: &str| {
            vec![
                put(0, "a", 0, Some(1)),
                cas(1, (Some("a"), Some("b")), CasResult::Unknown, 2, None),
                get(0, Some(read), 5, 6),
            ]
        };
        assert!(ok(&history("a")));
        assert!(ok(&history("b")));
        // It writes only over its expected value, even late.
        assert!(!ok(&[
            put(0, "x", 0, Some(1)),
            cas(1, (Some("a"), Some("b")), CasResult::Unknown, 2, None),
            get(0, Some("b"), 5, 6),
        ]));
    }

    #[test]
    fn many_concurrent_clients_are_checked_quickly() {
        // 6 clients, each writing then reading its own value, all overlapping in pairs.
        let mut ops = Vec::new();
        for round in 0..40u64 {
            for client in 0..6usize {
                let t = round * 100 + client as u64;
                let value = format!("{client}:{round}");
                ops.push(put(client, &value, t, Some(t + 20)));
                ops.push(get(client, Some(&value), t + 21, t + 22));
            }
        }
        // Reads land right after their own write, but others' writes overlap them:
        // only some interleavings work, and the checker has to find one.
        assert!(ok(&ops));
    }
}
