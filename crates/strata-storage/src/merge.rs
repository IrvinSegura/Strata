//! Merges sorted entry streams into one, keeping only the newest entry for each key.

use std::cmp::Ordering;
use std::collections::BinaryHeap;

use crate::error::Result;
use crate::sstable::Slot;

/// A sorted stream of entries, such as one table or a run of non-overlapping tables.
pub(crate) type Source = Box<dyn Iterator<Item = Result<(Vec<u8>, Slot)>> + Send>;

/// Merges sources ordered newest first: when several hold the same key, the entry from
/// the lowest-numbered source wins and the others are skipped.
pub(crate) struct Merge {
    sources: Vec<Source>,
    heap: BinaryHeap<Head>,
    failed: bool,
}

/// The next entry of one source.
struct Head {
    key: Vec<u8>,
    slot: Slot,
    source: usize,
}

impl Merge {
    pub(crate) fn new(sources: Vec<Source>) -> Result<Self> {
        let mut merge = Merge {
            heap: BinaryHeap::with_capacity(sources.len()),
            sources,
            failed: false,
        };
        for source in 0..merge.sources.len() {
            merge.pull(source)?;
        }
        Ok(merge)
    }

    /// Moves the next entry of `source` onto the heap.
    fn pull(&mut self, source: usize) -> Result<()> {
        if let Some(item) = self.sources[source].next() {
            let (key, slot) = item?;
            self.heap.push(Head { key, slot, source });
        }
        Ok(())
    }

    fn advance(&mut self) -> Result<Option<(Vec<u8>, Slot)>> {
        let Some(head) = self.heap.pop() else {
            return Ok(None);
        };
        self.pull(head.source)?;
        while self.heap.peek().is_some_and(|next| next.key == head.key) {
            let shadowed = self.heap.pop().expect("peeked");
            self.pull(shadowed.source)?;
        }
        Ok(Some((head.key, head.slot)))
    }
}

impl Iterator for Merge {
    type Item = Result<(Vec<u8>, Slot)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        let item = self.advance().transpose();
        self.failed = matches!(item, Some(Err(_)));
        item
    }
}

// `BinaryHeap` pops its greatest element, so the order is reversed: the smallest key is
// the greatest, and among equal keys the lowest (newest) source.
impl Ord for Head {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .key
            .cmp(&self.key)
            .then_with(|| other.source.cmp(&self.source))
    }
}

impl PartialOrd for Head {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Head {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Head {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Error;

    fn source(entries: &[(&str, Option<&str>)]) -> Source {
        let entries: Vec<_> = entries
            .iter()
            .map(|(key, value)| {
                Ok((
                    key.as_bytes().to_vec(),
                    value.map(|v| v.as_bytes().to_vec()),
                ))
            })
            .collect();
        Box::new(entries.into_iter())
    }

    fn merged(sources: Vec<Source>) -> Vec<(String, Option<String>)> {
        Merge::new(sources)
            .unwrap()
            .map(|item| {
                let (key, slot) = item.unwrap();
                (
                    String::from_utf8(key).unwrap(),
                    slot.map(|value| String::from_utf8(value).unwrap()),
                )
            })
            .collect()
    }

    #[test]
    fn newest_source_wins_and_order_is_kept() {
        let newest = source(&[("b", Some("new")), ("d", None)]);
        let middle = source(&[("a", Some("mid")), ("b", Some("mid")), ("e", Some("mid"))]);
        let oldest = source(&[("b", Some("old")), ("c", Some("old")), ("d", Some("old"))]);

        let expected = [
            ("a", Some("mid")),
            ("b", Some("new")),
            ("c", Some("old")),
            ("d", None),
            ("e", Some("mid")),
        ]
        .map(|(key, value)| (key.to_owned(), value.map(str::to_owned)));
        assert_eq!(merged(vec![newest, middle, oldest]), expected);
    }

    #[test]
    fn empty_sources_merge_to_nothing() {
        assert_eq!(merged(vec![source(&[]), source(&[])]), Vec::new());
        assert_eq!(merged(Vec::new()), Vec::new());
    }

    #[test]
    fn an_error_ends_the_merge() {
        let failing: Source = Box::new(
            vec![
                Ok((b"a".to_vec(), None)),
                Err(Error::Poisoned),
                Ok((b"z".to_vec(), None)),
            ]
            .into_iter(),
        );
        let mut merge = Merge::new(vec![failing, source(&[("b", None)])]).unwrap();
        assert!(matches!(merge.next(), Some(Err(Error::Poisoned))));
        assert!(merge.next().is_none());
    }
}
