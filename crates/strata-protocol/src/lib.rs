//! Strata's binary network protocol.
//!
//! A client opens a TCP connection (with TLS, if the server uses it; see [`tls`]) and
//! sends a 5-byte handshake: the magic bytes `STRA` and its protocol version. The server
//! answers with the same magic and the client's version if it speaks it, or its own
//! version and closes the connection otherwise. After that, the client sends
//! requests and the server answers each one, in order, on the same connection. Clients may
//! send several requests before reading the answers.
//!
//! Each message is a frame: a 4-byte big-endian body length, at most [`MAX_FRAME_LEN`],
//! then the body. The [`message`] module documents the bodies.
//!
//! ```no_run
//! use strata_protocol::Client;
//!
//! # async fn demo() -> Result<(), strata_protocol::ClientError> {
//! let mut client = Client::connect("127.0.0.1:7379").await?;
//! client.put(b"user:1", b"Ada").await?;
//! assert_eq!(client.get(b"user:1").await?, Some(b"Ada".to_vec()));
//! # Ok(())
//! # }
//! ```

mod client;
mod frame;
pub mod message;
pub mod tls;

pub use client::{CasOutcome, Client, ClientError, ConnectOptions};
pub use frame::{
    FrameError, HANDSHAKE_LEN, MAGIC, MAX_FRAME_LEN, MIN_VERSION, VERSION, handshake,
    parse_handshake, read_frame,
};
pub use message::{
    DecodeError, EncodeError, ErrorCode, MAX_SCAN_LIMIT, Request, Response, decode_request,
    decode_response, encode_request, encode_response, peek_id,
};

/// The TCP port a server listens on unless told otherwise.
pub const DEFAULT_PORT: u16 = 7379;
