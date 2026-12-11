//! The simulated clock: a queue of events, each due at a point in virtual time. Time
//! jumps from one event to the next, so a run of minutes takes as long as its events
//! take to handle.

use std::cmp::Ordering;
use std::collections::BinaryHeap;

/// Virtual time, in microseconds since the start of the run.
pub type Micros = u64;

/// Microseconds in a millisecond.
pub const MS: Micros = 1_000;
/// Microseconds in a second.
pub const SECOND: Micros = 1_000_000;

struct Scheduled<E> {
    at: Micros,
    /// Order of scheduling: events due at the same time run in the order they were
    /// scheduled, so ties never depend on the heap's layout.
    seq: u64,
    event: E,
}

impl<E> PartialEq for Scheduled<E> {
    fn eq(&self, other: &Self) -> bool {
        (self.at, self.seq) == (other.at, other.seq)
    }
}

impl<E> Eq for Scheduled<E> {}

impl<E> PartialOrd for Scheduled<E> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<E> Ord for Scheduled<E> {
    /// Reversed, so the max-heap pops the earliest event first.
    fn cmp(&self, other: &Self) -> Ordering {
        (other.at, other.seq).cmp(&(self.at, self.seq))
    }
}

/// Events ordered by due time, then by scheduling order.
pub(crate) struct Queue<E> {
    heap: BinaryHeap<Scheduled<E>>,
    next_seq: u64,
    now: Micros,
}

impl<E> Queue<E> {
    pub(crate) fn new() -> Queue<E> {
        Queue {
            heap: BinaryHeap::new(),
            next_seq: 0,
            now: 0,
        }
    }

    /// The time of the event last popped.
    pub(crate) fn now(&self) -> Micros {
        self.now
    }

    /// Schedules `event` `delay` from now.
    pub(crate) fn after(&mut self, delay: Micros, event: E) {
        self.at(self.now.saturating_add(delay), event);
    }

    /// Schedules `event` at `at`, or now if `at` has passed.
    pub(crate) fn at(&mut self, at: Micros, event: E) {
        let seq = self.next_seq;
        self.next_seq += 1;
        self.heap.push(Scheduled {
            at: at.max(self.now),
            seq,
            event,
        });
    }

    /// The next event, advancing the clock to it.
    pub(crate) fn pop(&mut self) -> Option<E> {
        let scheduled = self.heap.pop()?;
        self.now = scheduled.at;
        Some(scheduled.event)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn events_run_in_time_order_and_ties_in_scheduling_order() {
        let mut queue = Queue::new();
        queue.at(30, "c");
        queue.at(10, "a");
        queue.at(30, "d");
        queue.at(20, "b");
        let mut order = Vec::new();
        while let Some(event) = queue.pop() {
            order.push((queue.now(), event));
        }
        assert_eq!(order, [(10, "a"), (20, "b"), (30, "c"), (30, "d")]);
    }

    #[test]
    fn the_past_is_now() {
        let mut queue = Queue::new();
        queue.at(50, 1);
        queue.pop();
        queue.at(10, 2);
        queue.after(5, 3);
        assert_eq!(queue.pop(), Some(2));
        assert_eq!(queue.now(), 50);
        assert_eq!(queue.pop(), Some(3));
        assert_eq!(queue.now(), 55);
    }
}
