//! An async client for one connection to a Strata server.

use std::io;
use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt, BufStream};
use tokio::net::{TcpStream, ToSocketAddrs};
use tokio_rustls::rustls::ClientConfig;

use crate::frame::{self, FrameError, HANDSHAKE_LEN, VERSION};
use crate::message::{self, DecodeError, EncodeError, ErrorCode, Request, Response};
use crate::tls::{self, Stream};

/// How [`Client::connect_with`] connects: with TLS or not, and with an access token or
/// not.
#[derive(Debug, Clone, Default)]
pub struct ConnectOptions {
    tls: Option<Arc<ClientConfig>>,
    token: Option<Vec<u8>>,
}

impl ConnectOptions {
    /// Plain TCP and no token.
    pub fn new() -> Self {
        Self::default()
    }

    /// Connects with TLS, checking the server's certificate with `config` (see
    /// [`tls::client_config`]).
    #[must_use]
    pub fn tls(mut self, config: Arc<ClientConfig>) -> Self {
        self.tls = Some(config);
        self
    }

    /// Presents `token` right after the handshake.
    #[must_use]
    pub fn token(mut self, token: impl Into<Vec<u8>>) -> Self {
        self.token = Some(token.into());
        self
    }
}

/// Errors returned by [`Client`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ClientError {
    /// The connection failed.
    #[error("connection error: {0}")]
    Io(#[from] io::Error),
    /// The peer did not answer the handshake like a Strata server.
    #[error("the server is not a Strata server")]
    NotStrata,
    /// The server answered with TLS: connect with [`ConnectOptions::tls`].
    #[error("the server expects TLS: connect with its certificate authority")]
    TlsRequired,
    /// The server does not speak this client's protocol version.
    #[error("the server speaks protocol version {server}, this client speaks {client}")]
    VersionMismatch {
        /// This client's version.
        client: u8,
        /// The server's version.
        server: u8,
    },
    /// The server closed the connection.
    #[error("the server closed the connection")]
    Closed,
    /// The server sent bytes that are not a valid response.
    #[error("invalid response from the server: {0}")]
    Protocol(String),
    /// The request is too large to send.
    #[error("request too large: {0}")]
    TooLarge(#[from] EncodeError),
    /// The server answered with an error.
    #[error("server error ({code}): {message}")]
    Server {
        /// What kind of failure.
        code: ErrorCode,
        /// The server's description.
        message: String,
    },
    /// The server is not the leader of its cluster, so it did not serve the request.
    #[error("{}", match leader {
        Some(leader) => format!("the server is not the leader; the leader is {leader}"),
        None => "the server is not the leader, and no leader is known yet".to_owned(),
    })]
    NotLeader {
        /// The leader's address, if the server knows it.
        leader: Option<String>,
    },
    /// An earlier request failed or was cancelled partway, so the connection may be in the
    /// middle of a frame. Connect again.
    #[error("the connection was left unusable by an earlier error; reconnect")]
    Broken,
}

impl From<FrameError> for ClientError {
    fn from(err: FrameError) -> Self {
        match err {
            FrameError::Io(err) => ClientError::Io(err),
            FrameError::UnexpectedEof => ClientError::Closed,
            FrameError::TooLarge { .. } => ClientError::Protocol(err.to_string()),
        }
    }
}

impl From<DecodeError> for ClientError {
    fn from(err: DecodeError) -> Self {
        ClientError::Protocol(err.to_string())
    }
}

/// A connection to a Strata server. Requests are sent one at a time; each call waits for
/// its response.
///
/// If a call fails with anything other than [`ClientError::Server`],
/// [`ClientError::NotLeader`] or [`ClientError::TooLarge`], or its future is dropped before it finishes, later calls
/// return [`ClientError::Broken`]: the connection may be in the middle of a frame.
#[derive(Debug)]
pub struct Client {
    stream: BufStream<Stream>,
    next_id: u64,
    buf: Vec<u8>,
    broken: bool,
}

impl Client {
    /// Connects to a server and checks that it speaks this client's protocol version.
    /// There is no timeout; wrap the call in one if the server may not answer.
    ///
    /// # Errors
    ///
    /// [`ClientError::Io`] if the connection fails, [`ClientError::NotStrata`] or
    /// [`ClientError::VersionMismatch`] if the handshake does, and
    /// [`ClientError::Closed`] if the server closes the connection first.
    pub async fn connect(addr: impl ToSocketAddrs) -> Result<Client, ClientError> {
        let tcp = TcpStream::connect(addr).await?;
        Client::handshake(Stream::Plain(tcp)).await
    }

    /// Connects to the server at `addr` (`host:port`) as `options` say: with TLS, the
    /// server's certificate must be valid for the host; with a token, it is presented
    /// before the call returns.
    ///
    /// # Errors
    ///
    /// The errors of [`Client::connect`]; [`ClientError::Io`] if the TLS handshake fails,
    /// and [`ClientError::Server`] with [`ErrorCode::Unauthenticated`] if the server
    /// refuses the token.
    pub async fn connect_with(addr: &str, options: &ConnectOptions) -> Result<Client, ClientError> {
        let tcp = TcpStream::connect(addr).await?;
        let stream = match &options.tls {
            Some(config) => {
                tcp.set_nodelay(true)?;
                tls::connect(Arc::clone(config), addr, tcp).await?
            }
            None => Stream::Plain(tcp),
        };
        let mut client = Client::handshake(stream).await?;
        if let Some(token) = &options.token {
            client.auth(token).await?;
        }
        Ok(client)
    }

    async fn handshake(stream: Stream) -> Result<Client, ClientError> {
        // Requests are small and each waits for its answer: send them at once.
        stream.tcp().set_nodelay(true)?;
        let mut stream = BufStream::new(stream);
        stream.write_all(&frame::handshake(VERSION)).await?;
        stream.flush().await?;

        let mut reply = [0; HANDSHAKE_LEN];
        match stream.read_exact(&mut reply).await {
            Ok(_) => {}
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => {
                return Err(ClientError::Closed);
            }
            Err(err) => return Err(err.into()),
        }
        match frame::parse_handshake(&reply) {
            // A TLS record: an alert, or a handshake message.
            None if matches!(reply, [0x15 | 0x16, 0x03, ..]) => Err(ClientError::TlsRequired),
            None => Err(ClientError::NotStrata),
            Some(VERSION) => Ok(Client {
                stream,
                next_id: 1,
                buf: Vec::new(),
                broken: false,
            }),
            Some(server) => Err(ClientError::VersionMismatch {
                client: VERSION,
                server,
            }),
        }
    }

    /// Sends `request` and returns the server's response, including error responses.
    ///
    /// # Errors
    ///
    /// Any [`ClientError`] except [`ClientError::Server`] and [`ClientError::NotLeader`],
    /// which come back as responses; see [`Client`] for which errors leave the connection
    /// unusable.
    pub async fn call(&mut self, request: &Request) -> Result<Response, ClientError> {
        if self.broken {
            return Err(ClientError::Broken);
        }
        let id = self.next_id;
        self.buf.clear();
        message::encode_request(id, request, &mut self.buf)?;
        self.next_id = self.next_id.wrapping_add(1);

        // Cleared only if the whole exchange completes.
        self.broken = true;
        self.stream.write_all(&self.buf).await?;
        self.stream.flush().await?;
        if !frame::read_frame(&mut self.stream, &mut self.buf).await? {
            return Err(ClientError::Closed);
        }
        let (response_id, response) = message::decode_response(&self.buf)?;
        if response_id != id {
            return Err(ClientError::Protocol(format!(
                "response to request {response_id} arrived while waiting for {id}"
            )));
        }
        self.broken = false;
        Ok(response)
    }

    /// Checks that the server is answering.
    ///
    /// # Errors
    ///
    /// Any [`ClientError`].
    pub async fn ping(&mut self) -> Result<(), ClientError> {
        let response = self.call(&Request::Ping).await?;
        expect_ok(response)
    }

    /// Returns the value stored under `key`, if any.
    ///
    /// # Errors
    ///
    /// Any [`ClientError`]; [`ClientError::Server`] with [`ErrorCode::InvalidArgument`]
    /// for an empty or oversized key, and [`ClientError::NotLeader`] from a cluster member
    /// that is not the leader.
    pub async fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, ClientError> {
        let request = Request::Get { key: key.to_vec() };
        match self.call(&request).await? {
            Response::Value(value) => Ok(Some(value)),
            Response::NotFound => Ok(None),
            other => Err(unexpected(other)),
        }
    }

    /// Stores `value` under `key`. Returns once the server has made the write durable.
    ///
    /// # Errors
    ///
    /// Any [`ClientError`]; [`ClientError::Server`] with [`ErrorCode::InvalidArgument`]
    /// for an empty or oversized key or value, [`ErrorCode::Unavailable`] if the
    /// server cannot take writes, or [`ErrorCode::Indeterminate`] if a cluster lost its
    /// leader before the write committed; [`ClientError::NotLeader`] from a cluster
    /// member that is not the leader.
    pub async fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), ClientError> {
        let request = Request::Put {
            key: key.to_vec(),
            value: value.to_vec(),
        };
        let response = self.call(&request).await?;
        expect_ok(response)
    }

    /// Removes `key`. Removing a key that does not exist is not an error.
    ///
    /// # Errors
    ///
    /// The same as [`Client::put`].
    pub async fn delete(&mut self, key: &[u8]) -> Result<(), ClientError> {
        let request = Request::Delete { key: key.to_vec() };
        let response = self.call(&request).await?;
        expect_ok(response)
    }

    /// Sets `key` to `value`, or removes it if `value` is `None`, only if it holds
    /// `expected`, or is absent if `expected` is `None`. The comparison and the write are
    /// one atomic step: no other write to the key comes between them.
    ///
    /// A server that predates compare-and-set answers with [`ClientError::Server`] and
    /// [`ErrorCode::UnknownRequest`].
    ///
    /// # Errors
    ///
    /// The same as [`Client::put`]. With [`ErrorCode::Indeterminate`], the write may or
    /// may not have taken effect: read the key to find out.
    pub async fn compare_and_set(
        &mut self,
        key: &[u8],
        expected: Option<&[u8]>,
        value: Option<&[u8]>,
    ) -> Result<CasOutcome, ClientError> {
        let request = Request::CompareAndSet {
            key: key.to_vec(),
            expected: expected.map(<[u8]>::to_vec),
            value: value.map(<[u8]>::to_vec),
        };
        match self.call(&request).await? {
            Response::Ok => Ok(CasOutcome::Swapped),
            Response::Mismatch { current } => Ok(CasOutcome::Mismatch(current)),
            other => Err(unexpected(other)),
        }
    }

    /// One page of the keys from `start` (included) to `end` (excluded, or no bound),
    /// at most `limit` of them, with the key the next page starts at if there is more.
    ///
    /// # Errors
    ///
    /// Any [`ClientError`]; [`ClientError::NotLeader`] from a cluster member that is not
    /// the leader.
    pub async fn scan(
        &mut self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: u32,
    ) -> Result<(Vec<(Vec<u8>, Vec<u8>)>, Option<Vec<u8>>), ClientError> {
        let request = Request::Scan {
            start: start.to_vec(),
            end: end.unwrap_or_default().to_vec(),
            limit,
        };
        match self.call(&request).await? {
            Response::Entries { pairs, next } => Ok((pairs, next)),
            other => Err(unexpected(other)),
        }
    }

    /// The server's state, as named fields.
    ///
    /// # Errors
    ///
    /// Any [`ClientError`].
    pub async fn status(&mut self) -> Result<Vec<(String, String)>, ClientError> {
        match self.call(&Request::Status).await? {
            Response::Status(fields) => Ok(fields),
            other => Err(unexpected(other)),
        }
    }

    /// Adds member `id`, reachable at `address`, to the cluster. Returns once the change
    /// is committed.
    ///
    /// # Errors
    ///
    /// Any [`ClientError`]; [`ClientError::NotLeader`] from a member that is not the
    /// leader, [`ClientError::Server`] with [`ErrorCode::InvalidArgument`] if `id` is
    /// already a member, or [`ErrorCode::Unavailable`] while another change is in
    /// progress.
    pub async fn add_member(&mut self, id: u64, address: &str) -> Result<(), ClientError> {
        let request = Request::AddMember {
            id,
            address: address.to_owned(),
        };
        let response = self.call(&request).await?;
        expect_ok(response)
    }

    /// Removes member `id` from the cluster. Returns once the change is committed.
    ///
    /// # Errors
    ///
    /// The same as [`Client::add_member`].
    pub async fn remove_member(&mut self, id: u64) -> Result<(), ClientError> {
        let response = self.call(&Request::RemoveMember { id }).await?;
        expect_ok(response)
    }

    /// Makes the server write a consistent copy of its database to directory `name` in
    /// its backup directory.
    ///
    /// # Errors
    ///
    /// Any [`ClientError`]; [`ClientError::Server`] with [`ErrorCode::InvalidArgument`]
    /// if the server has no backup directory, the name is not valid or already taken.
    pub async fn checkpoint(&mut self, name: &str) -> Result<(), ClientError> {
        let request = Request::Checkpoint {
            name: name.to_owned(),
        };
        let response = self.call(&request).await?;
        expect_ok(response)
    }

    /// Presents the server's access token.
    ///
    /// # Errors
    ///
    /// Any [`ClientError`]; [`ClientError::Server`] with
    /// [`ErrorCode::Unauthenticated`] if the token is wrong.
    pub async fn auth(&mut self, token: &[u8]) -> Result<(), ClientError> {
        let response = self
            .call(&Request::Auth {
                token: token.to_vec(),
            })
            .await?;
        expect_ok(response)
    }
}

/// What a [`Client::compare_and_set`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CasOutcome {
    /// The key held the expected value, and now holds the new one.
    Swapped,
    /// The key held this value instead, or nothing; nothing was written.
    Mismatch(Option<Vec<u8>>),
}

fn expect_ok(response: Response) -> Result<(), ClientError> {
    match response {
        Response::Ok => Ok(()),
        other => Err(unexpected(other)),
    }
}

/// Turns an error response into [`ClientError::Server`] or [`ClientError::NotLeader`], and
/// any other response the caller did not expect into [`ClientError::Protocol`].
fn unexpected(response: Response) -> ClientError {
    match response {
        Response::Error { code, message } => ClientError::Server { code, message },
        Response::NotLeader { leader } => ClientError::NotLeader { leader },
        Response::Ok => ClientError::Protocol("unexpected response Ok".to_owned()),
        Response::Value(_) => ClientError::Protocol("unexpected response Value".to_owned()),
        Response::NotFound => ClientError::Protocol("unexpected response NotFound".to_owned()),
        Response::Entries { .. } => ClientError::Protocol("unexpected response Entries".to_owned()),
        Response::Status(_) => ClientError::Protocol("unexpected response Status".to_owned()),
        Response::Mismatch { .. } => {
            ClientError::Protocol("unexpected response Mismatch".to_owned())
        }
    }
}
