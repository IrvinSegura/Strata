//! The connection handshake and length-prefixed frames.

use std::io;

use tokio::io::{AsyncRead, AsyncReadExt};

/// Largest frame body accepted, in bytes: room for the largest value the storage engine
/// takes (16 MiB) plus the largest key (64 KiB) and the message header.
pub const MAX_FRAME_LEN: u32 = 17 * 1024 * 1024;

/// Bytes that open every connection, in both directions.
pub const MAGIC: [u8; 4] = *b"STRA";

/// The protocol version this crate speaks. Version 2 added [`Response::NotLeader`] and
/// [`ErrorCode::Indeterminate`] for clusters; version 3 added scans, status, membership
/// changes, checkpoints and access tokens.
///
/// [`Response::NotLeader`]: crate::Response::NotLeader
/// [`ErrorCode::Indeterminate`]: crate::ErrorCode::Indeterminate
pub const VERSION: u8 = 3;

/// The oldest version a server still serves: a version-2 client sends only version-2
/// requests, which mean the same in version 3.
pub const MIN_VERSION: u8 = 2;

/// Length of the handshake: [`MAGIC`] followed by a version byte.
pub const HANDSHAKE_LEN: usize = MAGIC.len() + 1;

/// The handshake announcing `version`. The client sends it first; the server answers with
/// its own version and closes the connection if it does not speak the client's.
pub fn handshake(version: u8) -> [u8; HANDSHAKE_LEN] {
    let [a, b, c, d] = MAGIC;
    [a, b, c, d, version]
}

/// The version announced by a handshake, or `None` if it does not start with [`MAGIC`].
pub fn parse_handshake(bytes: &[u8; HANDSHAKE_LEN]) -> Option<u8> {
    (bytes[..MAGIC.len()] == MAGIC).then_some(bytes[MAGIC.len()])
}

/// A frame that could not be read.
#[derive(Debug, thiserror::Error)]
pub enum FrameError {
    /// The underlying stream failed.
    #[error(transparent)]
    Io(#[from] io::Error),
    /// The stream ended partway through a frame.
    #[error("connection closed in the middle of a frame")]
    UnexpectedEof,
    /// The header announces a body longer than [`MAX_FRAME_LEN`]. Nothing past the header
    /// was read, so the stream is no longer at a frame boundary.
    #[error("frame of {len} bytes exceeds the limit of {MAX_FRAME_LEN}")]
    TooLarge {
        /// The announced body length.
        len: u32,
    },
}

/// Reads one frame and leaves its body in `buf`, replacing what `buf` held. Returns
/// `false` if the stream ended cleanly before the frame began.
///
/// Memory grows with the bytes actually received, not with the length the header
/// announces, so a peer cannot make the reader allocate a full frame and then stall.
///
/// Not cancel-safe: if the future is dropped partway, the stream is left inside a frame.
///
/// # Errors
///
/// [`FrameError`] if the stream fails, ends inside a frame, or announces a frame longer
/// than [`MAX_FRAME_LEN`].
pub async fn read_frame<R>(reader: &mut R, buf: &mut Vec<u8>) -> Result<bool, FrameError>
where
    R: AsyncRead + Unpin + ?Sized,
{
    let mut header = [0; 4];
    let mut filled = 0;
    while filled < header.len() {
        match reader.read(&mut header[filled..]).await? {
            0 if filled == 0 => return Ok(false),
            0 => return Err(FrameError::UnexpectedEof),
            n => filled += n,
        }
    }
    let len = u32::from_be_bytes(header);
    if len > MAX_FRAME_LEN {
        return Err(FrameError::TooLarge { len });
    }
    buf.clear();
    let read = reader.take(u64::from(len)).read_to_end(buf).await?;
    if read != len as usize {
        return Err(FrameError::UnexpectedEof);
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn read(bytes: &[u8]) -> Result<Option<Vec<u8>>, FrameError> {
        let mut reader = bytes;
        let mut buf = vec![9; 3];
        Ok(read_frame(&mut reader, &mut buf).await?.then_some(buf))
    }

    #[tokio::test]
    async fn reads_frames_back_to_back() {
        let bytes = [&2u32.to_be_bytes()[..], b"ab", &0u32.to_be_bytes(), b"rest"].concat();
        let mut reader = &bytes[..];
        let mut buf = Vec::new();
        assert!(read_frame(&mut reader, &mut buf).await.unwrap());
        assert_eq!(buf, b"ab");
        assert!(read_frame(&mut reader, &mut buf).await.unwrap());
        assert_eq!(buf, b"");
        assert_eq!(reader, b"rest");
    }

    #[tokio::test]
    async fn a_clean_end_is_not_an_error() {
        assert!(read(b"").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn a_partial_frame_is_an_error() {
        assert!(matches!(
            read(&[0, 0]).await,
            Err(FrameError::UnexpectedEof)
        ));
        let short = [&5u32.to_be_bytes()[..], b"abc"].concat();
        assert!(matches!(read(&short).await, Err(FrameError::UnexpectedEof)));
    }

    #[tokio::test]
    async fn oversized_frames_are_refused_before_reading_the_body() {
        let header = (MAX_FRAME_LEN + 1).to_be_bytes();
        assert!(matches!(
            read(&header).await,
            Err(FrameError::TooLarge { len }) if len == MAX_FRAME_LEN + 1
        ));
    }

    #[test]
    fn handshakes_carry_their_version() {
        assert_eq!(parse_handshake(&handshake(VERSION)), Some(VERSION));
        assert_eq!(parse_handshake(b"HTTP/"), None);
    }
}
