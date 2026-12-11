//! Connections between cluster members.
//!
//! Peers use the same port as clients, and TLS too when the server has it. A peer
//! connection opens with its own handshake, in three messages:
//!
//! ```text
//! dialer:    | "STRR" | version u8 | from u64 | to u64 | nonce [16] | addr len u16 | addr |
//! answerer:  | "STRR" | version u8 | from u64 | to u64 | nonce [16] | proof [32] |
//! dialer:    | proof [32] |
//! ```
//!
//! All integers are big-endian. `addr` is where the dialer itself can be reached, so a
//! node that just joined can answer a leader it has never heard of. Each proof is an
//! HMAC-SHA256, keyed with the cluster secret, over both nonces and both ids (and the
//! address, for the dialer's), with a different label for each side: each node proves
//! it holds the secret without revealing it, and a recorded handshake cannot be
//! replayed. Without `--cluster-secret` the key is empty, which only keeps apart
//! clusters that were started with different secrets.
//!
//! The answering node checks that it is the recipient and that the sender may talk to it
//! (see [`Node::is_peer`](crate::Node)), and answers even a refused dialer, so it can
//! tell what it reached. Then the dialing node sends Raft messages, each in a frame like
//! a client request: a 4-byte big-endian length followed by the message encoded by
//! [`strata_raft::message`].
//!
//! Each node dials the members it sends to and uses that connection only to send, so a
//! message and its answer travel on different connections. Messages that cannot be sent
//! at once are dropped: Raft retries what matters.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use ring::hmac;
use ring::rand::{SecureRandom, SystemRandom};
use strata_protocol::MAX_FRAME_LEN;
use strata_protocol::tls::{self, Stream};
use strata_raft::{Message, NodeId};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufWriter};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_rustls::rustls::ClientConfig;
use tracing::{debug, info, warn};

use crate::cluster::Node;

/// First four bytes of a peer handshake.
pub(crate) const PEER_MAGIC: [u8; 4] = *b"STRR";
/// The peer protocol version.
pub(crate) const PEER_VERSION: u8 = 2;

const NONCE_LEN: usize = 16;
const PROOF_LEN: usize = 32;
/// Magic, version and both ids.
const IDS_LEN: usize = 4 + 1 + 8 + 8;
/// The answer to a dialer.
const ANSWER_LEN: usize = IDS_LEN + NONCE_LEN + PROOF_LEN;

const ANSWER_LABEL: &[u8] = b"strata peer answer";
const DIAL_LABEL: &[u8] = b"strata peer dial";

// The largest append message, one maximal command plus headers, fits in a frame.
const _: () = assert!(strata_raft::MAX_COMMAND_LEN + 128 <= MAX_FRAME_LEN as usize);

const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);
const MIN_BACKOFF: Duration = Duration::from_millis(50);
const MAX_BACKOFF: Duration = Duration::from_secs(1);
/// Bytes of queued messages written together before a flush.
const BATCH_BYTES: usize = 1024 * 1024;

/// What a node needs to dial its peers.
#[derive(Debug)]
pub(crate) struct PeerSettings {
    /// This node's id.
    pub id: NodeId,
    /// Where this node can be reached; sent to the peers it dials.
    pub advertise: String,
    /// The cluster secret.
    pub key: hmac::Key,
    /// TLS settings, when the peers serve TLS.
    pub tls: Option<Arc<ClientConfig>>,
}

/// The HMAC key for a cluster secret.
pub(crate) fn key(secret: &[u8]) -> hmac::Key {
    hmac::Key::new(hmac::HMAC_SHA256, secret)
}

fn nonce() -> io::Result<[u8; NONCE_LEN]> {
    let mut nonce = [0; NONCE_LEN];
    SystemRandom::new()
        .fill(&mut nonce)
        .map_err(|_| io::Error::other("the system random number generator failed"))?;
    Ok(nonce)
}

/// What a proof covers: the label, both nonces, both ids and the dialer's address.
fn transcript(
    label: &[u8],
    dial_nonce: &[u8; NONCE_LEN],
    answer_nonce: &[u8; NONCE_LEN],
    dialer: NodeId,
    answerer: NodeId,
    addr: &str,
) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(label.len() + 2 * NONCE_LEN + 16 + addr.len() + 1);
    bytes.extend_from_slice(label);
    bytes.push(0);
    bytes.extend_from_slice(dial_nonce);
    bytes.extend_from_slice(answer_nonce);
    bytes.extend_from_slice(&dialer.to_be_bytes());
    bytes.extend_from_slice(&answerer.to_be_bytes());
    bytes.extend_from_slice(addr.as_bytes());
    bytes
}

fn ids(from: NodeId, to: NodeId) -> [u8; IDS_LEN] {
    let mut bytes = [0; IDS_LEN];
    bytes[..4].copy_from_slice(&PEER_MAGIC);
    bytes[4] = PEER_VERSION;
    bytes[5..13].copy_from_slice(&from.to_be_bytes());
    bytes[13..].copy_from_slice(&to.to_be_bytes());
    bytes
}

/// The version, sender and recipient at the start of a handshake message, if it is one.
fn parse_ids(bytes: &[u8]) -> Option<(u8, NodeId, NodeId)> {
    if bytes.len() < IDS_LEN || bytes[..4] != PEER_MAGIC {
        return None;
    }
    let from = u64::from_be_bytes(bytes[5..13].try_into().expect("8 bytes"));
    let to = u64::from_be_bytes(bytes[13..21].try_into().expect("8 bytes"));
    Some((bytes[4], from, to))
}

/// The dialer's first message.
fn dial_hello(from: NodeId, to: NodeId, nonce: &[u8; NONCE_LEN], addr: &str) -> Vec<u8> {
    let len = u16::try_from(addr.len()).expect("addresses are validated");
    let mut bytes = Vec::with_capacity(IDS_LEN + NONCE_LEN + 2 + addr.len());
    bytes.extend_from_slice(&ids(from, to));
    bytes.extend_from_slice(nonce);
    bytes.extend_from_slice(&len.to_be_bytes());
    bytes.extend_from_slice(addr.as_bytes());
    bytes
}

/// Why an inbound peer handshake failed.
#[derive(Debug)]
pub(crate) enum HandshakeError {
    Io(io::Error),
    Refused(String),
}

impl From<io::Error> for HandshakeError {
    fn from(err: io::Error) -> Self {
        HandshakeError::Io(err)
    }
}

async fn timed<T>(
    limit: Duration,
    what: &str,
    future: impl Future<Output = io::Result<T>>,
) -> io::Result<T> {
    timeout(limit, future)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, format!("{what} timed out")))?
}

/// Runs the answering side of a handshake whose magic and `version` were read already.
/// Returns the dialer's id and the address it can be reached at.
pub(crate) async fn answer<R, W>(
    reader: &mut R,
    writer: &mut W,
    version: u8,
    node: &Node,
    limit: Duration,
) -> Result<(NodeId, String), HandshakeError>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    if version != PEER_VERSION {
        return Err(HandshakeError::Refused(format!(
            "peer protocol version {version}, expected {PEER_VERSION}"
        )));
    }
    let mut head = [0; IDS_LEN - 5 + NONCE_LEN + 2];
    timed(limit, "peer handshake", reader.read_exact(&mut head)).await?;
    let from = u64::from_be_bytes(head[..8].try_into().expect("8 bytes"));
    let to = u64::from_be_bytes(head[8..16].try_into().expect("8 bytes"));
    let dial_nonce: [u8; NONCE_LEN] = head[16..32].try_into().expect("16 bytes");
    let addr_len = usize::from(u16::from_be_bytes([head[32], head[33]]));
    if addr_len > strata_raft::MAX_LABEL_LEN {
        return Err(HandshakeError::Refused(format!(
            "address of {addr_len} bytes"
        )));
    }
    let mut addr = vec![0; addr_len];
    timed(limit, "peer handshake", reader.read_exact(&mut addr)).await?;
    let addr = String::from_utf8(addr)
        .map_err(|_| HandshakeError::Refused("address is not UTF-8".to_owned()))?;

    let local = node.id();
    let answer_nonce = nonce()?;
    let proof = hmac::sign(
        node.peer_key(),
        &transcript(ANSWER_LABEL, &dial_nonce, &answer_nonce, from, local, &addr),
    );
    let mut reply = Vec::with_capacity(ANSWER_LEN);
    reply.extend_from_slice(&ids(local, from));
    reply.extend_from_slice(&answer_nonce);
    reply.extend_from_slice(proof.as_ref());
    timed(limit, "peer handshake", async {
        writer.write_all(&reply).await?;
        writer.flush().await
    })
    .await?;

    if to != local || !node.is_peer(from) {
        return Err(HandshakeError::Refused(format!(
            "node {from} dialed node {to}, but this is node {local} of another membership"
        )));
    }
    let mut proof = [0; PROOF_LEN];
    timed(limit, "peer handshake", reader.read_exact(&mut proof)).await?;
    let expected = transcript(DIAL_LABEL, &dial_nonce, &answer_nonce, from, local, &addr);
    if hmac::verify(node.peer_key(), &expected, &proof).is_err() {
        return Err(HandshakeError::Refused(format!(
            "node {from} does not know the cluster secret"
        )));
    }
    Ok((from, addr))
}

/// Appends a frame holding `message` to `buf`.
pub(crate) fn encode_frame(message: &Message, buf: &mut Vec<u8>) {
    let start = buf.len();
    buf.extend_from_slice(&[0; 4]);
    message.encode(buf);
    let len = u32::try_from(buf.len() - start - 4).expect("messages fit in a frame");
    buf[start..start + 4].copy_from_slice(&len.to_be_bytes());
}

/// Sends the messages queued for `peer` at `addr` until the queue's sender is dropped,
/// reconnecting with backoff whenever the connection fails.
pub(crate) async fn run_outbound(
    settings: Arc<PeerSettings>,
    peer: NodeId,
    addr: String,
    mut queue: mpsc::Receiver<Message>,
) {
    let mut backoff = MIN_BACKOFF;
    let mut connected_before = false;
    let mut warned = false;
    loop {
        match connect(&settings, peer, &addr).await {
            Ok(stream) => {
                if connected_before {
                    debug!(peer, %addr, "reconnected to peer");
                } else {
                    info!(peer, %addr, "connected to peer");
                    connected_before = true;
                }
                backoff = MIN_BACKOFF;
                warned = false;
                match send_all(stream, &mut queue).await {
                    Ok(()) => return,
                    Err(err) => debug!(peer, %addr, %err, "peer connection failed"),
                }
            }
            // Refusals are configuration mistakes: say so once, not on every retry.
            Err(err) if err.kind() == io::ErrorKind::PermissionDenied && !warned => {
                warn!(peer, %addr, %err, "peer refused the connection");
                warned = true;
            }
            Err(err) => debug!(peer, %addr, %err, "cannot connect to peer"),
        }
        // Messages queued meanwhile are stale by the time a connection is back.
        let sleep = tokio::time::sleep(backoff);
        tokio::pin!(sleep);
        loop {
            tokio::select! {
                () = &mut sleep => break,
                message = queue.recv() => if message.is_none() { return },
            }
        }
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

async fn connect(settings: &PeerSettings, peer: NodeId, addr: &str) -> io::Result<Stream> {
    let tcp = timed(CONNECT_TIMEOUT, "connect", TcpStream::connect(addr)).await?;
    tcp.set_nodelay(true)?;
    let mut stream = match &settings.tls {
        Some(config) => {
            timed(
                CONNECT_TIMEOUT,
                "TLS handshake",
                tls::connect(Arc::clone(config), addr, tcp),
            )
            .await?
        }
        None => Stream::Plain(tcp),
    };
    let local = settings.id;
    let dial_nonce = nonce()?;
    let advertise = &settings.advertise;
    stream
        .write_all(&dial_hello(local, peer, &dial_nonce, advertise))
        .await?;
    stream.flush().await?;
    let mut reply = [0; ANSWER_LEN];
    timed(CONNECT_TIMEOUT, "handshake", stream.read_exact(&mut reply)).await?;
    match parse_ids(&reply) {
        Some((PEER_VERSION, from, to)) if from == peer && to == local => {}
        Some((version, from, to)) => {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "peer answered as node {from} to node {to} with version {version}; \
                     expected node {peer} to node {local} with version {PEER_VERSION}"
                ),
            ));
        }
        None => return Err(io::Error::other("peer is not a Strata node")),
    }
    let answer_nonce: [u8; NONCE_LEN] = reply[IDS_LEN..IDS_LEN + NONCE_LEN]
        .try_into()
        .expect("16 bytes");
    let expected = transcript(
        ANSWER_LABEL,
        &dial_nonce,
        &answer_nonce,
        local,
        peer,
        advertise,
    );
    if hmac::verify(&settings.key, &expected, &reply[IDS_LEN + NONCE_LEN..]).is_err() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "peer does not know the cluster secret",
        ));
    }
    let proof = hmac::sign(
        &settings.key,
        &transcript(
            DIAL_LABEL,
            &dial_nonce,
            &answer_nonce,
            local,
            peer,
            advertise,
        ),
    );
    stream.write_all(proof.as_ref()).await?;
    stream.flush().await?;
    Ok(stream)
}

/// Writes queued messages until the queue closes (`Ok`) or the connection fails.
async fn send_all(stream: Stream, queue: &mut mpsc::Receiver<Message>) -> io::Result<()> {
    let mut writer = BufWriter::new(stream);
    let mut buf = Vec::new();
    while let Some(message) = queue.recv().await {
        buf.clear();
        encode_frame(&message, &mut buf);
        while buf.len() < BATCH_BYTES {
            let Ok(message) = queue.try_recv() else { break };
            encode_frame(&message, &mut buf);
        }
        let write = async {
            writer.write_all(&buf).await?;
            writer.flush().await
        };
        timed(WRITE_TIMEOUT, "writing to the peer", write).await?;
        if buf.capacity() > 4 * BATCH_BYTES {
            buf = Vec::new();
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handshakes_carry_both_ids() {
        let hello = dial_hello(3, 7, &[9; NONCE_LEN], "10.0.0.3:7379");
        assert_eq!(parse_ids(&hello), Some((PEER_VERSION, 3, 7)));
        assert_eq!(hello.len(), IDS_LEN + NONCE_LEN + 2 + 13);
        let mut client = [0; IDS_LEN];
        client[..4].copy_from_slice(b"STRA");
        assert_eq!(parse_ids(&client), None);
    }

    #[test]
    fn proofs_depend_on_the_secret_and_the_side() {
        let transcript = |label| transcript(label, &[1; 16], &[2; 16], 1, 2, "a:1");
        let dial = hmac::sign(&key(b"secret"), &transcript(DIAL_LABEL));
        assert!(hmac::verify(&key(b"secret"), &transcript(DIAL_LABEL), dial.as_ref()).is_ok());
        assert!(hmac::verify(&key(b"other"), &transcript(DIAL_LABEL), dial.as_ref()).is_err());
        assert!(hmac::verify(&key(b"secret"), &transcript(ANSWER_LABEL), dial.as_ref()).is_err());
    }
}
