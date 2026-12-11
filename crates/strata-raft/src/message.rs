//! Messages between Raft nodes and their byte encoding.
//!
//! All integers are little-endian. A message is a header followed by its body:
//!
//! ```text
//! | from u64 | to u64 | term u64 | kind u8 | body |
//! ```
//!
//! | Body                | Kind | Fields                                              |
//! |---------------------|------|-----------------------------------------------------|
//! | `Vote`              | 1    | flags u8 (bit 0: pre-vote), last index, last term   |
//! | `VoteResponse`      | 2    | flags u8 (bit 0: pre-vote, bit 1: reject)           |
//! | `Append`            | 3    | prev index, prev term, commit, count u32, entries   |
//! | `AppendResponse`    | 4    | reject u8, index, hint                              |
//! | `Heartbeat`         | 5    | commit, round                                       |
//! | `HeartbeatResponse` | 6    | round                                               |
//! | `Snapshot`          | 7    | snapshot, offset, length u32, data                  |
//! | `SnapshotResponse`  | 8    | snapshot index, received                            |
//!
//! Indexes, terms, commits and rounds are `u64`. An entry is
//! `| term u64 | index u64 | kind u8 |`, followed for a command (kind 1) by a `u32` length
//! and the command bytes; kind 0 is the leader's no-op; kind 2 is a membership,
//! `| count u32 | (id u64 | label length u16 | label)* |` with ids in increasing order. A
//! snapshot is identified by `| index u64 | term u64 | length u64 | crc32 u32 |` followed
//! by its membership.

use crate::codec::{Cursor, put_entry, put_members, put_u32, put_u64};
use crate::{Entry, Index, NodeId, SnapshotMeta, Term};

mod kind {
    pub const VOTE: u8 = 1;
    pub const VOTE_RESPONSE: u8 = 2;
    pub const APPEND: u8 = 3;
    pub const APPEND_RESPONSE: u8 = 4;
    pub const HEARTBEAT: u8 = 5;
    pub const HEARTBEAT_RESPONSE: u8 = 6;
    pub const SNAPSHOT: u8 = 7;
    pub const SNAPSHOT_RESPONSE: u8 = 8;
}

const PRE: u8 = 1;
const REJECT: u8 = 2;

/// A message from one node to another.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    /// The sender.
    pub from: NodeId,
    /// The recipient.
    pub to: NodeId,
    /// The sender's term. A pre-vote request carries the term the sender would campaign in.
    pub term: Term,
    /// What the message says.
    pub body: Body,
}

/// The kinds of message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Body {
    /// A candidate asks for a vote. With `pre`, it only asks whether it would get one.
    Vote {
        /// Whether this is a pre-vote.
        pre: bool,
        /// The index of the candidate's last entry.
        last_index: Index,
        /// The term of the candidate's last entry.
        last_term: Term,
    },
    /// The answer to a [`Body::Vote`].
    VoteResponse {
        /// Whether this answers a pre-vote.
        pre: bool,
        /// Whether the vote was refused.
        reject: bool,
    },
    /// The leader sends entries that follow the entry at `prev_index`. Empty when it only
    /// carries the commit index or probes where the follower's log diverges.
    Append {
        /// The index of the entry just before `entries`.
        prev_index: Index,
        /// The term of that entry.
        prev_term: Term,
        /// The leader's commit index.
        commit: Index,
        /// The entries to append.
        entries: Vec<Entry>,
    },
    /// The answer to a [`Body::Append`].
    AppendResponse {
        /// Whether the follower's log did not hold the entry at `prev_index`.
        reject: bool,
        /// On success, the index of the last entry the follower now shares with the
        /// leader; on rejection, the `prev_index` that was rejected.
        index: Index,
        /// On rejection, the highest index at which the logs may still agree.
        hint: Index,
    },
    /// The leader asserts its leadership.
    Heartbeat {
        /// How far the follower may commit: the leader's commit index, capped at what the
        /// follower is known to share with the leader.
        commit: Index,
        /// Read round being confirmed, echoed in the response.
        round: u64,
    },
    /// The answer to a [`Body::Heartbeat`].
    HeartbeatResponse {
        /// The round of the heartbeat.
        round: u64,
    },
    /// The leader sends a chunk of a snapshot to a follower that needs entries the leader
    /// has compacted away.
    Snapshot {
        /// The snapshot.
        meta: SnapshotMeta,
        /// Where `data` starts in the snapshot.
        offset: u64,
        /// Part of the snapshot's data.
        data: Vec<u8>,
    },
    /// The answer to a [`Body::Snapshot`] chunk, unless it completed the snapshot: the
    /// follower then answers with a [`Body::AppendResponse`].
    SnapshotResponse {
        /// The index of the snapshot.
        index: Index,
        /// How many bytes of it the follower holds; the next chunk should start there.
        received: u64,
    },
}

/// Bytes that are not a valid message.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("malformed Raft message")]
pub struct DecodeError;

impl Message {
    /// Appends the encoded message to `buf`.
    ///
    /// # Panics
    ///
    /// If an append carries more than `u32::MAX` entries, or a command longer than
    /// [`MAX_COMMAND_LEN`](crate::MAX_COMMAND_LEN).
    pub fn encode(&self, buf: &mut Vec<u8>) {
        put_u64(buf, self.from);
        put_u64(buf, self.to);
        put_u64(buf, self.term);
        match &self.body {
            Body::Vote {
                pre,
                last_index,
                last_term,
            } => {
                buf.push(kind::VOTE);
                buf.push(flags(*pre, false));
                put_u64(buf, *last_index);
                put_u64(buf, *last_term);
            }
            Body::VoteResponse { pre, reject } => {
                buf.push(kind::VOTE_RESPONSE);
                buf.push(flags(*pre, *reject));
            }
            Body::Append {
                prev_index,
                prev_term,
                commit,
                entries,
            } => {
                buf.push(kind::APPEND);
                put_u64(buf, *prev_index);
                put_u64(buf, *prev_term);
                put_u64(buf, *commit);
                put_u32(
                    buf,
                    u32::try_from(entries.len()).expect("messages carry few entries"),
                );
                for entry in entries {
                    put_entry(buf, entry);
                }
            }
            Body::AppendResponse {
                reject,
                index,
                hint,
            } => {
                buf.push(kind::APPEND_RESPONSE);
                buf.push(u8::from(*reject));
                put_u64(buf, *index);
                put_u64(buf, *hint);
            }
            Body::Heartbeat { commit, round } => {
                buf.push(kind::HEARTBEAT);
                put_u64(buf, *commit);
                put_u64(buf, *round);
            }
            Body::HeartbeatResponse { round } => {
                buf.push(kind::HEARTBEAT_RESPONSE);
                put_u64(buf, *round);
            }
            Body::Snapshot { meta, offset, data } => {
                buf.push(kind::SNAPSHOT);
                put_u64(buf, meta.index);
                put_u64(buf, meta.term);
                put_u64(buf, meta.len);
                put_u32(buf, meta.crc);
                put_members(buf, &meta.members);
                put_u64(buf, *offset);
                put_u32(
                    buf,
                    u32::try_from(data.len()).expect("snapshot chunks are small"),
                );
                buf.extend_from_slice(data);
            }
            Body::SnapshotResponse { index, received } => {
                buf.push(kind::SNAPSHOT_RESPONSE);
                put_u64(buf, *index);
                put_u64(buf, *received);
            }
        }
    }

    /// Decodes a message encoded by [`Message::encode`].
    ///
    /// # Errors
    ///
    /// [`DecodeError`] if `bytes` is not exactly one valid message.
    pub fn decode(bytes: &[u8]) -> Result<Message, DecodeError> {
        decode(&mut Cursor(bytes)).ok_or(DecodeError)
    }
}

fn flags(pre: bool, reject: bool) -> u8 {
    (if pre { PRE } else { 0 }) | (if reject { REJECT } else { 0 })
}

fn decode(cursor: &mut Cursor<'_>) -> Option<Message> {
    let from = cursor.u64()?;
    let to = cursor.u64()?;
    let term = cursor.u64()?;
    let body = match cursor.u8()? {
        kind::VOTE => {
            let flags = cursor.u8()?;
            if flags & !PRE != 0 {
                return None;
            }
            Body::Vote {
                pre: flags & PRE != 0,
                last_index: cursor.u64()?,
                last_term: cursor.u64()?,
            }
        }
        kind::VOTE_RESPONSE => {
            let flags = cursor.u8()?;
            if flags & !(PRE | REJECT) != 0 {
                return None;
            }
            Body::VoteResponse {
                pre: flags & PRE != 0,
                reject: flags & REJECT != 0,
            }
        }
        kind::APPEND => {
            let prev_index = cursor.u64()?;
            let prev_term = cursor.u64()?;
            let commit = cursor.u64()?;
            let count = cursor.u32()? as usize;
            // Each entry takes at least 17 bytes, so a damaged count cannot over-allocate.
            if count > cursor.remaining() / 17 {
                return None;
            }
            let mut entries = Vec::with_capacity(count);
            for offset in 0..count {
                let entry = cursor.entry()?;
                if entry.index != prev_index + 1 + offset as u64 {
                    return None;
                }
                entries.push(entry);
            }
            Body::Append {
                prev_index,
                prev_term,
                commit,
                entries,
            }
        }
        kind::APPEND_RESPONSE => {
            let reject = match cursor.u8()? {
                0 => false,
                1 => true,
                _ => return None,
            };
            Body::AppendResponse {
                reject,
                index: cursor.u64()?,
                hint: cursor.u64()?,
            }
        }
        kind::HEARTBEAT => Body::Heartbeat {
            commit: cursor.u64()?,
            round: cursor.u64()?,
        },
        kind::HEARTBEAT_RESPONSE => Body::HeartbeatResponse {
            round: cursor.u64()?,
        },
        kind::SNAPSHOT => {
            let index = cursor.u64()?;
            let term = cursor.u64()?;
            let len = cursor.u64()?;
            let crc = cursor.u32()?;
            let meta = SnapshotMeta {
                index,
                term,
                members: cursor.members()?,
                len,
                crc,
            };
            let offset = cursor.u64()?;
            let len = cursor.u32()? as usize;
            let data = cursor.take(len)?.to_vec();
            Body::Snapshot { meta, offset, data }
        }
        kind::SNAPSHOT_RESPONSE => Body::SnapshotResponse {
            index: cursor.u64()?,
            received: cursor.u64()?,
        },
        _ => return None,
    };
    cursor.is_empty().then_some(Message {
        from,
        to,
        term,
        body,
    })
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::Payload;

    fn entries(prev_index: Index) -> impl Strategy<Value = Vec<Entry>> {
        prop::collection::vec(
            (
                any::<u64>(),
                prop::option::of(prop::collection::vec(any::<u8>(), 0..16)),
            ),
            0..4,
        )
        .prop_map(move |specs| {
            specs
                .into_iter()
                .zip(prev_index + 1..)
                .map(|((term, data), index)| Entry {
                    term,
                    index,
                    payload: match data {
                        None => Payload::Noop,
                        Some(data) if data.first() == Some(&0) => Payload::Config(
                            data.iter()
                                .map(|&b| (u64::from(b) + 1, format!("n{b}")))
                                .collect(),
                        ),
                        Some(data) => Payload::Command(data),
                    },
                })
                .collect()
        })
    }

    fn body() -> impl Strategy<Value = Body> {
        prop_oneof![
            (any::<bool>(), any::<u64>(), any::<u64>()).prop_map(|(pre, last_index, last_term)| {
                Body::Vote {
                    pre,
                    last_index,
                    last_term,
                }
            }),
            (any::<bool>(), any::<bool>())
                .prop_map(|(pre, reject)| Body::VoteResponse { pre, reject }),
            (0..1000u64, any::<u64>(), any::<u64>()).prop_flat_map(
                |(prev_index, prev_term, commit)| {
                    entries(prev_index).prop_map(move |entries| Body::Append {
                        prev_index,
                        prev_term,
                        commit,
                        entries,
                    })
                }
            ),
            (any::<bool>(), any::<u64>(), any::<u64>()).prop_map(|(reject, index, hint)| {
                Body::AppendResponse {
                    reject,
                    index,
                    hint,
                }
            }),
            (any::<u64>(), any::<u64>())
                .prop_map(|(commit, round)| Body::Heartbeat { commit, round }),
            any::<u64>().prop_map(|round| Body::HeartbeatResponse { round }),
            (
                any::<(u64, u64, u64, u32)>(),
                any::<u64>(),
                prop::collection::vec(any::<u8>(), 0..32)
            )
                .prop_map(|((index, term, len, crc), offset, data)| Body::Snapshot {
                    meta: SnapshotMeta {
                        index,
                        term,
                        members: data
                            .iter()
                            .map(|&b| (u64::from(b) + 1, "a".repeat(b.into())))
                            .collect(),
                        len,
                        crc
                    },
                    offset,
                    data,
                }),
            (any::<u64>(), any::<u64>())
                .prop_map(|(index, received)| Body::SnapshotResponse { index, received }),
        ]
    }

    proptest! {
        #[test]
        fn messages_round_trip(from: u64, to: u64, term: u64, body in body()) {
            let message = Message { from, to, term, body };
            let mut buf = Vec::new();
            message.encode(&mut buf);
            prop_assert_eq!(Message::decode(&buf), Ok(message));
        }

        #[test]
        fn truncated_or_extended_messages_are_rejected(body in body(), cut in 1usize..8) {
            let message = Message { from: 1, to: 2, term: 3, body };
            let mut buf = Vec::new();
            message.encode(&mut buf);
            let cut = cut.min(buf.len());
            prop_assert_eq!(Message::decode(&buf[..buf.len() - cut]), Err(DecodeError));
            buf.push(0);
            prop_assert_eq!(Message::decode(&buf), Err(DecodeError));
        }
    }
}
