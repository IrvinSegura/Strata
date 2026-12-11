//! The key-value commands stored in the Raft log.
//!
//! ```text
//! | kind u8 (1: put, 2: delete, 3: compare-and-set) | key length u32 LE | key | rest |
//! ```
//!
//! For a put, the rest is the value; for a delete, it is empty. For a compare-and-set:
//!
//! ```text
//! | flags u8 | expected length u32 LE | expected | value |
//! ```
//!
//! Flag bit 0 says the key is expected to hold a value (absent otherwise), and bit 1 that
//! the new state is a value (a removal otherwise). The expected length and value are
//! there only with bit 0, and the new value, the rest, only with bit 1.

use strata_storage::{MAX_KEY_LEN, MAX_VALUE_LEN};

const PUT: u8 = 1;
const DELETE: u8 = 2;
const COMPARE_AND_SET: u8 = 3;

const EXPECTS_VALUE: u8 = 1;
const SETS_VALUE: u8 = 2;

/// Longest encoded put or delete.
pub(crate) const MAX_COMMAND_LEN: usize = 5 + MAX_KEY_LEN + MAX_VALUE_LEN;
const _: () = assert!(MAX_COMMAND_LEN <= strata_raft::MAX_COMMAND_LEN);
/// Longest compare-and-set the log takes: the expected and new values together must fit
/// in about one value.
pub(crate) const MAX_COMPARE_AND_SET_LEN: usize = strata_raft::MAX_COMMAND_LEN;

/// A write as stored in the Raft log, and proposed with
/// [`Replica::propose`](crate::Replica::propose).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Command<'a> {
    /// Sets `key` to `value`.
    Put {
        /// At most [`MAX_KEY_LEN`] bytes.
        key: &'a [u8],
        /// At most [`MAX_VALUE_LEN`] bytes.
        value: &'a [u8],
    },
    /// Removes `key`.
    Delete {
        /// At most [`MAX_KEY_LEN`] bytes.
        key: &'a [u8],
    },
    /// Sets `key` to `value`, or removes it if `value` is `None`, but only if it holds
    /// `expected` when the command applies, or is absent if `expected` is `None`.
    CompareAndSet {
        /// At most [`MAX_KEY_LEN`] bytes.
        key: &'a [u8],
        /// The value the key must hold, or `None` for a key that must be absent.
        expected: Option<&'a [u8]>,
        /// The new value, or `None` to remove the key.
        value: Option<&'a [u8]>,
    },
}

impl<'a> Command<'a> {
    /// The command's bytes.
    ///
    /// # Panics
    ///
    /// If the key or the expected value is longer than `u32::MAX` bytes; callers check
    /// them against [`MAX_KEY_LEN`] and [`MAX_VALUE_LEN`] first.
    pub fn encode(self) -> Vec<u8> {
        let (kind, key) = match self {
            Command::Put { key, .. } => (PUT, key),
            Command::Delete { key } => (DELETE, key),
            Command::CompareAndSet { key, .. } => (COMPARE_AND_SET, key),
        };
        let mut buf = Vec::with_capacity(self.encoded_len());
        buf.push(kind);
        let len = u32::try_from(key.len()).expect("keys are checked before proposing");
        buf.extend_from_slice(&len.to_le_bytes());
        buf.extend_from_slice(key);
        match self {
            Command::Put { value, .. } => buf.extend_from_slice(value),
            Command::Delete { .. } => {}
            Command::CompareAndSet {
                expected, value, ..
            } => {
                let flags = if expected.is_some() { EXPECTS_VALUE } else { 0 }
                    | if value.is_some() { SETS_VALUE } else { 0 };
                buf.push(flags);
                if let Some(expected) = expected {
                    let len = u32::try_from(expected.len()).expect("values are checked first");
                    buf.extend_from_slice(&len.to_le_bytes());
                    buf.extend_from_slice(expected);
                }
                buf.extend_from_slice(value.unwrap_or_default());
            }
        }
        debug_assert_eq!(buf.len(), self.encoded_len());
        buf
    }

    /// Length of the encoded command.
    pub fn encoded_len(self) -> usize {
        5 + match self {
            Command::Put { key, value } => key.len() + value.len(),
            Command::Delete { key } => key.len(),
            Command::CompareAndSet {
                key,
                expected,
                value,
            } => {
                key.len()
                    + 1
                    + expected.map_or(0, |expected| 4 + expected.len())
                    + value.map_or(0, <[u8]>::len)
            }
        }
    }

    /// Decodes a command, or `None` if `bytes` is not one.
    pub fn decode(bytes: &'a [u8]) -> Option<Command<'a>> {
        let (&kind, rest) = bytes.split_first()?;
        let (len, rest) = rest.split_first_chunk::<4>()?;
        let len = u32::from_le_bytes(*len) as usize;
        if len > rest.len() {
            return None;
        }
        let (key, value) = rest.split_at(len);
        match kind {
            PUT => Some(Command::Put { key, value }),
            DELETE if value.is_empty() => Some(Command::Delete { key }),
            COMPARE_AND_SET => {
                let (&flags, mut rest) = value.split_first()?;
                if flags & !(EXPECTS_VALUE | SETS_VALUE) != 0 {
                    return None;
                }
                let expected = if flags & EXPECTS_VALUE == 0 {
                    None
                } else {
                    let (len, after) = rest.split_first_chunk::<4>()?;
                    let len = u32::from_le_bytes(*len) as usize;
                    if len > after.len() {
                        return None;
                    }
                    let (expected, after) = after.split_at(len);
                    rest = after;
                    Some(expected)
                };
                let value = if flags & SETS_VALUE == 0 {
                    if !rest.is_empty() {
                        return None;
                    }
                    None
                } else {
                    Some(rest)
                };
                Some(Command::CompareAndSet {
                    key,
                    expected,
                    value,
                })
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commands_round_trip() {
        for command in [
            Command::Put {
                key: b"k",
                value: b"value",
            },
            Command::Put {
                key: b"k",
                value: b"",
            },
            Command::Delete { key: b"key" },
            Command::CompareAndSet {
                key: b"k",
                expected: Some(b"old"),
                value: Some(b"new"),
            },
            Command::CompareAndSet {
                key: b"k",
                expected: None,
                value: Some(b""),
            },
            Command::CompareAndSet {
                key: b"k",
                expected: Some(b""),
                value: None,
            },
            Command::CompareAndSet {
                key: b"k",
                expected: None,
                value: None,
            },
        ] {
            assert_eq!(Command::decode(&command.encode()), Some(command));
        }
    }

    #[test]
    fn damaged_commands_do_not_decode() {
        assert_eq!(Command::decode(&[]), None);
        assert_eq!(Command::decode(&[PUT, 9, 0, 0, 0, b'k']), None);
        assert_eq!(Command::decode(&[DELETE, 1, 0, 0, 0, b'k', b'v']), None);
        assert_eq!(Command::decode(&[7, 1, 0, 0, 0, b'k']), None);
        // Unknown flags, an expected value cut short, and a removal followed by bytes.
        assert_eq!(Command::decode(&[3, 1, 0, 0, 0, b'k', 4]), None);
        assert_eq!(
            Command::decode(&[3, 1, 0, 0, 0, b'k', 1, 5, 0, 0, 0, b'v']),
            None
        );
        assert_eq!(Command::decode(&[3, 1, 0, 0, 0, b'k', 0, b'v']), None);
    }
}
