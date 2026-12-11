//! Requests, responses and their byte encoding.
//!
//! Every message travels in a frame: a 4-byte big-endian body length, then the body. A body
//! starts with an 8-byte big-endian request id, chosen by the client and echoed by the
//! server, then a 1-byte kind and the fields of that kind. Byte strings are a 4-byte length
//! followed by the bytes; the error message is a 2-byte length followed by UTF-8.
//!
//! | Request        | Kind   | Fields                                   | Since |
//! |----------------|--------|------------------------------------------|-------|
//! | `Ping`         | `0x01` |                                          | 1     |
//! | `Get`          | `0x02` | key                                      | 1     |
//! | `Put`          | `0x03` | key, value                               | 1     |
//! | `Delete`       | `0x04` | key                                      | 1     |
//! | `Scan`         | `0x05` | start, end, limit (u32)                  | 3     |
//! | `Status`       | `0x06` |                                          | 3     |
//! | `AddMember`    | `0x07` | id (u64), address (short string)         | 3     |
//! | `RemoveMember` | `0x08` | id (u64)                                 | 3     |
//! | `Checkpoint`   | `0x09` | name (short string)                      | 3     |
//! | `Auth`         | `0x0a` | token                                    | 3     |
//! | `CompareAndSet`| `0x0b` | key, expected (opt.), value (opt.)       | 3\*   |
//!
//! | Response   | Kind   | Fields                                        | Since |
//! |------------|--------|-----------------------------------------------|-------|
//! | `Ok`       | `0x00` |                                               | 1     |
//! | `Value`    | `0x01` | value                                         | 1     |
//! | `NotFound` | `0x02` |                                               | 1     |
//! | `Error`    | `0x03` | code (1 byte), message                        | 1     |
//! | `NotLeader`| `0x04` | leader address                                | 2     |
//! | `Entries`  | `0x05` | count (u32), (key, value)*, next              | 3     |
//! | `Status`   | `0x06` | count (u16), (name, value)* as short strings  | 3     |
//! | `Mismatch` | `0x07` | current (opt.)                                | 3\*   |
//!
//! \* Added without a new protocol version, so that newer clients still talk to older
//! servers: a server that predates them answers `CompareAndSet` with
//! [`ErrorCode::UnknownRequest`], as it does any request kind it does not know, and only
//! answers `CompareAndSet` send `Mismatch`.
//!
//! An optional byte string (opt.) is a byte, 0 for none or 1 for some, followed by the
//! byte string when there is one.
//!
//! Short strings (the leader address, the error message, a member's address, a
//! checkpoint name, status fields) are a 2-byte length followed by UTF-8; the leader
//! address is empty when the server knows of no leader. A scan's `end` is empty for no
//! upper bound; the `next` key of `Entries` is empty when the range is exhausted, and
//! otherwise where the next page starts.

use std::fmt;

use crate::frame::MAX_FRAME_LEN;

/// Length of the request id that starts every body.
const ID_LEN: usize = 8;

mod op {
    pub const PING: u8 = 0x01;
    pub const GET: u8 = 0x02;
    pub const PUT: u8 = 0x03;
    pub const DELETE: u8 = 0x04;
    pub const SCAN: u8 = 0x05;
    pub const STATUS: u8 = 0x06;
    pub const ADD_MEMBER: u8 = 0x07;
    pub const REMOVE_MEMBER: u8 = 0x08;
    pub const CHECKPOINT: u8 = 0x09;
    pub const AUTH: u8 = 0x0a;
    pub const COMPARE_AND_SET: u8 = 0x0b;
}

mod tag {
    pub const OK: u8 = 0x00;
    pub const VALUE: u8 = 0x01;
    pub const NOT_FOUND: u8 = 0x02;
    pub const ERROR: u8 = 0x03;
    pub const NOT_LEADER: u8 = 0x04;
    pub const ENTRIES: u8 = 0x05;
    pub const STATUS: u8 = 0x06;
    pub const MISMATCH: u8 = 0x07;
}

/// Most pairs a [`Request::Scan`] returns at once.
pub const MAX_SCAN_LIMIT: u32 = 10_000;

/// A request from a client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    /// Checks that the server is up. Answered with [`Response::Ok`].
    Ping,
    /// Reads a key. Answered with [`Response::Value`] or [`Response::NotFound`].
    Get {
        /// The key to read.
        key: Vec<u8>,
    },
    /// Stores a value. Answered with [`Response::Ok`] once the write is durable.
    Put {
        /// The key to write.
        key: Vec<u8>,
        /// The value to store under it.
        value: Vec<u8>,
    },
    /// Removes a key. Answered with [`Response::Ok`], whether or not the key existed.
    Delete {
        /// The key to remove.
        key: Vec<u8>,
    },
    /// Lists keys in order, from `start` (included) to `end` (excluded). Answered with
    /// [`Response::Entries`]: at most `limit` pairs (capped at [`MAX_SCAN_LIMIT`]), fewer
    /// if they would make the response too large, and the key to continue from.
    Scan {
        /// The first key to return, or empty to start at the first key.
        start: Vec<u8>,
        /// Keys from this one on are not returned; empty for no upper bound.
        end: Vec<u8>,
        /// Most pairs to return.
        limit: u32,
    },
    /// Asks for the server's state. Answered with [`Response::Status`].
    Status,
    /// Adds a member to the cluster, at `address` (`host:port`). Sent to the leader;
    /// answered with [`Response::Ok`] once the change is committed. Start the new node
    /// first: a cluster of two cannot commit without it.
    AddMember {
        /// The new member's id.
        id: u64,
        /// Where the other members and clients reach it.
        address: String,
    },
    /// Removes a member from the cluster. Sent to the leader; answered with
    /// [`Response::Ok`] once the change is committed.
    RemoveMember {
        /// The member to remove.
        id: u64,
    },
    /// Writes a consistent copy of the server's database to a new directory `name` in
    /// its backup directory; answered with [`Response::Ok`] once it is complete. Any
    /// member of a cluster takes one of its own database.
    Checkpoint {
        /// Name of the directory to create: letters, digits, `.`, `_` and `-`.
        name: String,
    },
    /// Presents the server's access token. A server started with one answers every
    /// other request but `Ping` with [`ErrorCode::Unauthenticated`] until it gets it.
    Auth {
        /// The token.
        token: Vec<u8>,
    },
    /// Sets a key to `value`, or removes it if `value` is `None`, only if it holds
    /// `expected` right then, or is absent if `expected` is `None`; atomically, and in a
    /// cluster in the order of the log. Answered with [`Response::Ok`] once the write is
    /// durable, or with [`Response::Mismatch`] if the key held something else, which
    /// changed nothing.
    CompareAndSet {
        /// The key to write.
        key: Vec<u8>,
        /// The value it must hold, or `None` if it must be absent.
        expected: Option<Vec<u8>>,
        /// The value to store, or `None` to remove the key.
        value: Option<Vec<u8>>,
    },
}

/// The server's answer to one [`Request`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Response {
    /// The request succeeded and returns nothing.
    Ok,
    /// The value stored under the requested key.
    Value(Vec<u8>),
    /// The requested key holds no value.
    NotFound,
    /// The request failed.
    Error {
        /// What kind of failure.
        code: ErrorCode,
        /// A description for people; not meant to be parsed.
        message: String,
    },
    /// The server belongs to a cluster and is not its leader, so it cannot serve the
    /// request; nothing was done. Send the request to the leader instead.
    NotLeader {
        /// The leader's address, as `host:port`, or `None` while an election is in
        /// progress: retry shortly.
        leader: Option<String>,
    },
    /// A page of a [`Request::Scan`].
    Entries {
        /// Keys and values, in key order.
        pairs: Vec<(Vec<u8>, Vec<u8>)>,
        /// Where the next page starts, or `None` if the range is exhausted.
        next: Option<Vec<u8>>,
    },
    /// The answer to [`Request::Status`]: named fields, in a fixed order, meant for
    /// people and monitoring scripts.
    Status(Vec<(String, String)>),
    /// A [`Request::CompareAndSet`] did not write: the key did not hold the expected
    /// value.
    Mismatch {
        /// What the key holds, or `None` if it is absent.
        current: Option<Vec<u8>>,
    },
}

/// Why a request failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorCode {
    /// The request could not be decoded, or its frame was too large.
    BadRequest,
    /// The request kind is not one this server knows; it may be newer than the server.
    UnknownRequest,
    /// The request was well formed but its arguments are not accepted, such as an empty
    /// or oversized key.
    InvalidArgument,
    /// The server cannot take writes until it is restarted, after a failed log write or
    /// background flush. Reads keep working.
    Unavailable,
    /// The storage engine failed, for example with an I/O error or a corrupted file.
    Internal,
    /// The server lost its leadership while a write was being replicated, so the write
    /// may or may not have taken effect. Read the key to find out, or repeat the write.
    Indeterminate,
    /// The request needs the access token first: send [`Request::Auth`], or the token
    /// presented was wrong.
    Unauthenticated,
    /// A code this client does not know, sent by a newer server.
    Other(u8),
}

impl ErrorCode {
    /// The byte that represents this code on the wire.
    pub fn to_u8(self) -> u8 {
        match self {
            ErrorCode::BadRequest => 1,
            ErrorCode::UnknownRequest => 2,
            ErrorCode::InvalidArgument => 3,
            ErrorCode::Unavailable => 4,
            ErrorCode::Internal => 5,
            ErrorCode::Indeterminate => 6,
            ErrorCode::Unauthenticated => 7,
            ErrorCode::Other(code) => code,
        }
    }

    /// The code represented by `byte`; unknown bytes become [`ErrorCode::Other`].
    pub fn from_u8(byte: u8) -> Self {
        match byte {
            1 => ErrorCode::BadRequest,
            2 => ErrorCode::UnknownRequest,
            3 => ErrorCode::InvalidArgument,
            4 => ErrorCode::Unavailable,
            5 => ErrorCode::Internal,
            6 => ErrorCode::Indeterminate,
            7 => ErrorCode::Unauthenticated,
            other => ErrorCode::Other(other),
        }
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ErrorCode::BadRequest => f.write_str("bad request"),
            ErrorCode::UnknownRequest => f.write_str("unknown request"),
            ErrorCode::InvalidArgument => f.write_str("invalid argument"),
            ErrorCode::Unavailable => f.write_str("unavailable"),
            ErrorCode::Internal => f.write_str("internal error"),
            ErrorCode::Indeterminate => f.write_str("outcome unknown"),
            ErrorCode::Unauthenticated => f.write_str("unauthenticated"),
            ErrorCode::Other(code) => write!(f, "error code {code}"),
        }
    }
}

/// A message that cannot be encoded.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("message body is {len} bytes, the frame limit is {max}")]
pub struct EncodeError {
    /// Length the body would have.
    pub len: usize,
    /// Largest body a frame may carry.
    pub max: usize,
}

/// A frame body that does not hold a valid message.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum DecodeError {
    /// The body ends before the message does.
    #[error("message is truncated")]
    Truncated,
    /// Bytes are left over after the message.
    #[error("{0} unexpected bytes after the message")]
    TrailingBytes(usize),
    /// The request kind is not known.
    #[error("unknown request kind 0x{0:02x}")]
    UnknownRequest(u8),
    /// The response kind is not known.
    #[error("unknown response kind 0x{0:02x}")]
    UnknownResponse(u8),
    /// A short string is not valid UTF-8.
    #[error("a string field is not valid UTF-8")]
    InvalidUtf8,
}

/// Appends a frame holding `request` with the given `id` to `buf`.
///
/// # Errors
///
/// [`EncodeError`] if the body would exceed [`MAX_FRAME_LEN`]; `buf` is left unchanged.
pub fn encode_request(id: u64, request: &Request, buf: &mut Vec<u8>) -> Result<(), EncodeError> {
    let short = |s: &str| 2 + s.len().min(usize::from(u16::MAX));
    let body_len = ID_LEN
        + 1
        + match request {
            Request::Ping | Request::Status => 0,
            Request::Get { key } | Request::Delete { key } => 4 + key.len(),
            Request::Put { key, value } => 8 + key.len() + value.len(),
            Request::Scan { start, end, .. } => 12 + start.len() + end.len(),
            Request::AddMember { address, .. } => 8 + short(address),
            Request::RemoveMember { .. } => 8,
            Request::Checkpoint { name } => short(name),
            Request::Auth { token } => 4 + token.len(),
            Request::CompareAndSet {
                key,
                expected,
                value,
            } => 4 + key.len() + optional_len(expected.as_deref()) + optional_len(value.as_deref()),
        };
    let start = begin_frame(buf, body_len)?;
    buf.extend_from_slice(&id.to_be_bytes());
    match request {
        Request::Ping => buf.push(op::PING),
        Request::Get { key } => {
            buf.push(op::GET);
            put_bytes(buf, key);
        }
        Request::Put { key, value } => {
            buf.push(op::PUT);
            put_bytes(buf, key);
            put_bytes(buf, value);
        }
        Request::Delete { key } => {
            buf.push(op::DELETE);
            put_bytes(buf, key);
        }
        Request::Scan { start, end, limit } => {
            buf.push(op::SCAN);
            put_bytes(buf, start);
            put_bytes(buf, end);
            buf.extend_from_slice(&limit.to_be_bytes());
        }
        Request::Status => buf.push(op::STATUS),
        Request::AddMember { id, address } => {
            buf.push(op::ADD_MEMBER);
            buf.extend_from_slice(&id.to_be_bytes());
            put_short_str(buf, truncate_utf8(address, usize::from(u16::MAX)));
        }
        Request::RemoveMember { id } => {
            buf.push(op::REMOVE_MEMBER);
            buf.extend_from_slice(&id.to_be_bytes());
        }
        Request::Checkpoint { name } => {
            buf.push(op::CHECKPOINT);
            put_short_str(buf, truncate_utf8(name, usize::from(u16::MAX)));
        }
        Request::Auth { token } => {
            buf.push(op::AUTH);
            put_bytes(buf, token);
        }
        Request::CompareAndSet {
            key,
            expected,
            value,
        } => {
            buf.push(op::COMPARE_AND_SET);
            put_bytes(buf, key);
            put_optional(buf, expected.as_deref());
            put_optional(buf, value.as_deref());
        }
    }
    debug_assert_eq!(buf.len() - start, 4 + body_len);
    Ok(())
}

/// Appends a frame holding `response` to the request `id` to `buf`. An error message
/// longer than 65535 bytes is cut short at a character boundary.
///
/// # Errors
///
/// [`EncodeError`] if the body would exceed [`MAX_FRAME_LEN`]; `buf` is left unchanged.
///
/// # Panics
///
/// Never: the length checked first bounds every count encoded.
pub fn encode_response(id: u64, response: &Response, buf: &mut Vec<u8>) -> Result<(), EncodeError> {
    let message = match response {
        Response::Error { message, .. } => truncate_utf8(message, usize::from(u16::MAX)),
        Response::NotLeader {
            leader: Some(leader),
        } => truncate_utf8(leader, usize::from(u16::MAX)),
        _ => "",
    };
    let short = |s: &str| 2 + s.len().min(usize::from(u16::MAX));
    let body_len = ID_LEN
        + 1
        + match response {
            Response::Ok | Response::NotFound => 0,
            Response::Value(value) => 4 + value.len(),
            Response::Error { .. } => 1 + 2 + message.len(),
            Response::NotLeader { .. } => 2 + message.len(),
            Response::Entries { pairs, next } => {
                4 + pairs
                    .iter()
                    .map(|(key, value)| 8 + key.len() + value.len())
                    .sum::<usize>()
                    + 4
                    + next.as_ref().map_or(0, Vec::len)
            }
            Response::Status(fields) => {
                2 + fields
                    .iter()
                    .take(usize::from(u16::MAX))
                    .map(|(name, value)| short(name) + short(value))
                    .sum::<usize>()
            }
            Response::Mismatch { current } => optional_len(current.as_deref()),
        };
    let start = begin_frame(buf, body_len)?;
    buf.extend_from_slice(&id.to_be_bytes());
    match response {
        Response::Ok => buf.push(tag::OK),
        Response::Value(value) => {
            buf.push(tag::VALUE);
            put_bytes(buf, value);
        }
        Response::NotFound => buf.push(tag::NOT_FOUND),
        Response::Error { code, .. } => {
            buf.push(tag::ERROR);
            buf.push(code.to_u8());
            put_short_str(buf, message);
        }
        Response::NotLeader { .. } => {
            buf.push(tag::NOT_LEADER);
            put_short_str(buf, message);
        }
        Response::Entries { pairs, next } => {
            buf.push(tag::ENTRIES);
            let count = u32::try_from(pairs.len()).expect("the frame length was checked");
            buf.extend_from_slice(&count.to_be_bytes());
            for (key, value) in pairs {
                put_bytes(buf, key);
                put_bytes(buf, value);
            }
            put_bytes(buf, next.as_deref().unwrap_or_default());
        }
        Response::Status(fields) => {
            buf.push(tag::STATUS);
            let fields = &fields[..fields.len().min(usize::from(u16::MAX))];
            let count = u16::try_from(fields.len()).expect("capped above");
            buf.extend_from_slice(&count.to_be_bytes());
            for (name, value) in fields {
                put_short_str(buf, truncate_utf8(name, usize::from(u16::MAX)));
                put_short_str(buf, truncate_utf8(value, usize::from(u16::MAX)));
            }
        }
        Response::Mismatch { current } => {
            buf.push(tag::MISMATCH);
            put_optional(buf, current.as_deref());
        }
    }
    debug_assert_eq!(buf.len() - start, 4 + body_len);
    Ok(())
}

/// Decodes a request frame body into its id and request.
///
/// # Errors
///
/// [`DecodeError`] if the body is not a valid request.
pub fn decode_request(body: &[u8]) -> Result<(u64, Request), DecodeError> {
    let mut reader = Reader(body);
    let id = reader.u64()?;
    let request = match reader.u8()? {
        op::PING => Request::Ping,
        op::GET => Request::Get {
            key: reader.bytes()?,
        },
        op::PUT => Request::Put {
            key: reader.bytes()?,
            value: reader.bytes()?,
        },
        op::DELETE => Request::Delete {
            key: reader.bytes()?,
        },
        op::SCAN => Request::Scan {
            start: reader.bytes()?,
            end: reader.bytes()?,
            limit: reader.u32()?,
        },
        op::STATUS => Request::Status,
        op::ADD_MEMBER => Request::AddMember {
            id: reader.u64()?,
            address: reader.short_str()?,
        },
        op::REMOVE_MEMBER => Request::RemoveMember { id: reader.u64()? },
        op::CHECKPOINT => Request::Checkpoint {
            name: reader.short_str()?,
        },
        op::AUTH => Request::Auth {
            token: reader.bytes()?,
        },
        op::COMPARE_AND_SET => Request::CompareAndSet {
            key: reader.bytes()?,
            expected: reader.optional()?,
            value: reader.optional()?,
        },
        other => return Err(DecodeError::UnknownRequest(other)),
    };
    reader.finish()?;
    Ok((id, request))
}

/// Decodes a response frame body into the id of the request it answers and the response.
///
/// # Errors
///
/// [`DecodeError`] if the body is not a valid response.
pub fn decode_response(body: &[u8]) -> Result<(u64, Response), DecodeError> {
    let mut reader = Reader(body);
    let id = reader.u64()?;
    let response = match reader.u8()? {
        tag::OK => Response::Ok,
        tag::VALUE => Response::Value(reader.bytes()?),
        tag::NOT_FOUND => Response::NotFound,
        tag::ERROR => {
            let code = ErrorCode::from_u8(reader.u8()?);
            let message = reader.short_str()?;
            Response::Error { code, message }
        }
        tag::NOT_LEADER => {
            let leader = reader.short_str()?;
            Response::NotLeader {
                leader: (!leader.is_empty()).then_some(leader),
            }
        }
        tag::ENTRIES => {
            let count = reader.u32()? as usize;
            // Each pair takes at least 8 bytes, so a damaged count cannot over-allocate.
            if count > reader.0.len() / 8 {
                return Err(DecodeError::Truncated);
            }
            let mut pairs = Vec::with_capacity(count);
            for _ in 0..count {
                pairs.push((reader.bytes()?, reader.bytes()?));
            }
            let next = reader.bytes()?;
            Response::Entries {
                pairs,
                next: (!next.is_empty()).then_some(next),
            }
        }
        tag::STATUS => {
            let count = usize::from(reader.u16()?);
            let mut fields = Vec::with_capacity(count.min(reader.0.len() / 4));
            for _ in 0..count {
                fields.push((reader.short_str()?, reader.short_str()?));
            }
            Response::Status(fields)
        }
        tag::MISMATCH => Response::Mismatch {
            current: reader.optional()?,
        },
        other => return Err(DecodeError::UnknownResponse(other)),
    };
    reader.finish()?;
    Ok((id, response))
}

/// The request id at the start of `body`, if the body is long enough to hold one. Lets a
/// server answer a request it cannot decode.
pub fn peek_id(body: &[u8]) -> Option<u64> {
    Reader(body).u64().ok()
}

/// Checks the body length and appends the frame header.
fn begin_frame(buf: &mut Vec<u8>, body_len: usize) -> Result<usize, EncodeError> {
    let max = MAX_FRAME_LEN as usize;
    if body_len > max {
        return Err(EncodeError { len: body_len, max });
    }
    let start = buf.len();
    buf.reserve(4 + body_len);
    let len = u32::try_from(body_len).expect("MAX_FRAME_LEN fits in a u32");
    buf.extend_from_slice(&len.to_be_bytes());
    Ok(start)
}

fn optional_len(bytes: Option<&[u8]>) -> usize {
    1 + bytes.map_or(0, |bytes| 4 + bytes.len())
}

fn put_optional(buf: &mut Vec<u8>, bytes: Option<&[u8]>) {
    match bytes {
        Some(bytes) => {
            buf.push(1);
            put_bytes(buf, bytes);
        }
        None => buf.push(0),
    }
}

fn put_bytes(buf: &mut Vec<u8>, bytes: &[u8]) {
    let len = u32::try_from(bytes.len()).expect("frame length was checked");
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(bytes);
}

/// Appends a 2-byte length and `s`, which the caller has cut to at most 65535 bytes.
fn put_short_str(buf: &mut Vec<u8>, s: &str) {
    // Never saturates: callers truncate first.
    let len = u16::try_from(s.len()).unwrap_or(u16::MAX);
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(s.as_bytes());
}

fn truncate_utf8(s: &str, max: usize) -> &str {
    if s.len() <= max {
        return s;
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// A cursor over a frame body.
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], DecodeError> {
        if self.0.len() < len {
            return Err(DecodeError::Truncated);
        }
        let (head, rest) = self.0.split_at(len);
        self.0 = rest;
        Ok(head)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], DecodeError> {
        Ok(self.take(N)?.try_into().expect("took N bytes"))
    }

    fn u8(&mut self) -> Result<u8, DecodeError> {
        Ok(self.array::<1>()?[0])
    }

    fn u16(&mut self) -> Result<u16, DecodeError> {
        Ok(u16::from_be_bytes(self.array()?))
    }

    fn u32(&mut self) -> Result<u32, DecodeError> {
        Ok(u32::from_be_bytes(self.array()?))
    }

    fn u64(&mut self) -> Result<u64, DecodeError> {
        Ok(u64::from_be_bytes(self.array()?))
    }

    fn short_str(&mut self) -> Result<String, DecodeError> {
        let len = usize::from(self.u16()?);
        String::from_utf8(self.take(len)?.to_vec()).map_err(|_| DecodeError::InvalidUtf8)
    }

    fn optional(&mut self) -> Result<Option<Vec<u8>>, DecodeError> {
        match self.u8()? {
            0 => Ok(None),
            // Any other byte is read as "some": decoding stays lenient, as for lengths.
            _ => self.bytes().map(Some),
        }
    }

    fn bytes(&mut self) -> Result<Vec<u8>, DecodeError> {
        let len = u32::from_be_bytes(self.array()?);
        // A length past the end of the body fails here, before anything is allocated.
        let len = usize::try_from(len).map_err(|_| DecodeError::Truncated)?;
        Ok(self.take(len)?.to_vec())
    }

    fn finish(self) -> Result<(), DecodeError> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(DecodeError::TrailingBytes(self.0.len()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Encodes and strips the frame header, checking that it holds the body length.
    fn body(encode: impl FnOnce(&mut Vec<u8>) -> Result<(), EncodeError>) -> Vec<u8> {
        let mut buf = Vec::new();
        encode(&mut buf).unwrap();
        let len = u32::from_be_bytes(buf[..4].try_into().unwrap());
        assert_eq!(len as usize, buf.len() - 4);
        buf.split_off(4)
    }

    #[test]
    fn put_layout_matches_the_documented_format() {
        let request = Request::Put {
            key: b"k".to_vec(),
            value: b"vv".to_vec(),
        };
        let body = body(|buf| encode_request(7, &request, buf));
        assert_eq!(
            body,
            [
                &7u64.to_be_bytes()[..],
                &[op::PUT],
                &1u32.to_be_bytes(),
                b"k",
                &2u32.to_be_bytes(),
                b"vv",
            ]
            .concat()
        );
    }

    #[test]
    fn error_layout_matches_the_documented_format() {
        let response = Response::Error {
            code: ErrorCode::InvalidArgument,
            message: "no".to_owned(),
        };
        let body = body(|buf| encode_response(1, &response, buf));
        assert_eq!(
            body,
            [
                &1u64.to_be_bytes()[..],
                &[tag::ERROR, 3],
                &2u16.to_be_bytes(),
                b"no"
            ]
            .concat()
        );
    }

    #[test]
    fn long_error_messages_are_cut_at_a_char_boundary() {
        // 'é' is two bytes, so 65535 bytes would split the last one.
        let message = "é".repeat(40_000);
        let response = Response::Error {
            code: ErrorCode::Internal,
            message,
        };
        let body = body(|buf| encode_response(1, &response, buf));
        let (_, decoded) = decode_response(&body).unwrap();
        let Response::Error { message, .. } = decoded else {
            panic!("expected an error, got {decoded:?}");
        };
        assert_eq!(message.len(), 65_534);
    }

    #[test]
    fn oversized_messages_are_refused_without_touching_the_buffer() {
        let request = Request::Put {
            key: b"k".to_vec(),
            value: vec![0; MAX_FRAME_LEN as usize],
        };
        let mut buf = vec![1, 2, 3];
        let err = encode_request(1, &request, &mut buf).unwrap_err();
        assert!(err.len > err.max);
        assert_eq!(buf, [1, 2, 3]);
    }

    #[test]
    fn decoding_rejects_damaged_bodies() {
        let get = body(|buf| {
            encode_request(
                1,
                &Request::Get {
                    key: b"key".to_vec(),
                },
                buf,
            )
        });
        assert_eq!(
            decode_request(&get[..get.len() - 1]),
            Err(DecodeError::Truncated)
        );
        assert_eq!(decode_request(&get[..5]), Err(DecodeError::Truncated));

        let mut long = get.clone();
        long.push(0);
        assert_eq!(decode_request(&long), Err(DecodeError::TrailingBytes(1)));

        let mut unknown = get;
        unknown[8] = 0x7f;
        assert_eq!(
            decode_request(&unknown),
            Err(DecodeError::UnknownRequest(0x7f))
        );

        let mut huge_len = [&1u64.to_be_bytes()[..], &[op::GET]].concat();
        huge_len.extend_from_slice(&u32::MAX.to_be_bytes());
        assert_eq!(decode_request(&huge_len), Err(DecodeError::Truncated));
    }

    #[test]
    fn peek_id_reads_the_id_of_undecodable_bodies() {
        let body = [&42u64.to_be_bytes()[..], &[0xee]].concat();
        assert!(decode_request(&body).is_err());
        assert_eq!(peek_id(&body), Some(42));
        assert_eq!(peek_id(&body[..7]), None);
    }

    #[test]
    fn error_codes_round_trip_through_their_byte() {
        for byte in 0..=u8::MAX {
            assert_eq!(ErrorCode::from_u8(byte).to_u8(), byte);
        }
    }
}
