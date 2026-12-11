//! Little-endian encoding helpers shared by the SSTable and manifest formats.

/// Appends `value` to `buf` as a little-endian `u32`.
pub(crate) fn put_u32(buf: &mut Vec<u8>, value: u32) {
    buf.extend_from_slice(&value.to_le_bytes());
}

/// Appends `value` to `buf` as a little-endian `u64`.
pub(crate) fn put_u64(buf: &mut Vec<u8>, value: u64) {
    buf.extend_from_slice(&value.to_le_bytes());
}

/// Appends a `u32` length followed by `bytes`.
pub(crate) fn put_bytes(buf: &mut Vec<u8>, bytes: &[u8]) {
    put_u32(buf, len_u32(bytes.len()));
    buf.extend_from_slice(bytes);
}

/// Converts a length that the size limits keep far below 4 GiB.
pub(crate) fn len_u32(len: usize) -> u32 {
    u32::try_from(len).expect("lengths are bounded by the key and value limits")
}

/// Appends the CRC32 of `buf[start..]` to `buf`.
pub(crate) fn seal_crc(buf: &mut Vec<u8>, start: usize) {
    let crc = crc32fast::hash(&buf[start..]);
    put_u32(buf, crc);
}

/// Splits a CRC32 trailer off `bytes` and returns the covered bytes if it matches.
pub(crate) fn check_crc(bytes: &[u8]) -> Option<&[u8]> {
    let (body, crc) = bytes.split_last_chunk::<4>()?;
    (crc32fast::hash(body) == u32::from_le_bytes(*crc)).then_some(body)
}

/// Reads values off the front of a byte slice. Every method returns `None` instead of
/// panicking when the slice is too short, so damaged input cannot crash the decoder.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Cursor<'a> {
    rest: &'a [u8],
}

impl<'a> Cursor<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Cursor { rest: bytes }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.rest.is_empty()
    }

    /// Bytes not read yet.
    pub(crate) fn remaining(&self) -> usize {
        self.rest.len()
    }

    pub(crate) fn u8(&mut self) -> Option<u8> {
        let (&byte, rest) = self.rest.split_first()?;
        self.rest = rest;
        Some(byte)
    }

    pub(crate) fn u32(&mut self) -> Option<u32> {
        let (bytes, rest) = self.rest.split_first_chunk::<4>()?;
        self.rest = rest;
        Some(u32::from_le_bytes(*bytes))
    }

    pub(crate) fn u64(&mut self) -> Option<u64> {
        let (bytes, rest) = self.rest.split_first_chunk::<8>()?;
        self.rest = rest;
        Some(u64::from_le_bytes(*bytes))
    }

    pub(crate) fn take(&mut self, len: usize) -> Option<&'a [u8]> {
        if len > self.rest.len() {
            return None;
        }
        let (taken, rest) = self.rest.split_at(len);
        self.rest = rest;
        Some(taken)
    }

    /// Reads a `u32` length followed by that many bytes.
    pub(crate) fn bytes(&mut self) -> Option<&'a [u8]> {
        let len = self.u32()? as usize;
        self.take(len)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_round_trip() {
        let mut buf = Vec::new();
        put_u32(&mut buf, 7);
        put_u64(&mut buf, u64::MAX);
        put_bytes(&mut buf, b"key");
        buf.push(3);

        let mut cursor = Cursor::new(&buf);
        assert_eq!(cursor.u32(), Some(7));
        assert_eq!(cursor.u64(), Some(u64::MAX));
        assert_eq!(cursor.bytes(), Some(&b"key"[..]));
        assert_eq!(cursor.u8(), Some(3));
        assert!(cursor.is_empty());
        assert_eq!(cursor.u8(), None);
    }

    #[test]
    fn short_input_returns_none() {
        assert_eq!(Cursor::new(&[1, 2, 3]).u32(), None);
        assert_eq!(Cursor::new(&[5, 0, 0, 0, b'a']).bytes(), None);
    }

    #[test]
    fn crc_trailer_detects_damage() {
        let mut buf = b"payload".to_vec();
        seal_crc(&mut buf, 0);
        assert_eq!(check_crc(&buf), Some(&b"payload"[..]));
        buf[0] ^= 1;
        assert_eq!(check_crc(&buf), None);
    }
}
