//! Little-endian encoding shared by messages and the log file.

use crate::{Entry, MAX_LABEL_LEN, Membership, Payload};

const NOOP: u8 = 0;
const COMMAND: u8 = 1;
const CONFIG: u8 = 2;

pub(crate) fn put_u64(buf: &mut Vec<u8>, value: u64) {
    buf.extend_from_slice(&value.to_le_bytes());
}

pub(crate) fn put_u32(buf: &mut Vec<u8>, value: u32) {
    buf.extend_from_slice(&value.to_le_bytes());
}

/// Appends `| count u32 | (id u64 | label length u16 | label)* |`, ids in increasing
/// order.
pub(crate) fn put_members(buf: &mut Vec<u8>, members: &Membership) {
    put_u32(
        buf,
        u32::try_from(members.len()).expect("memberships are small"),
    );
    for (&id, label) in members {
        put_u64(buf, id);
        let len = u16::try_from(label.len()).expect("labels are bounded by MAX_LABEL_LEN");
        buf.extend_from_slice(&len.to_le_bytes());
        buf.extend_from_slice(label.as_bytes());
    }
}

/// Appends `| term u64 | index u64 | kind u8 | [len u32 | command] |`; a membership
/// (kind 2) follows the kind as [`put_members`] writes it.
pub(crate) fn put_entry(buf: &mut Vec<u8>, entry: &Entry) {
    put_u64(buf, entry.term);
    put_u64(buf, entry.index);
    match &entry.payload {
        Payload::Noop => buf.push(NOOP),
        Payload::Command(data) => {
            buf.push(COMMAND);
            let len = u32::try_from(data.len()).expect("commands are bounded by MAX_COMMAND_LEN");
            put_u32(buf, len);
            buf.extend_from_slice(data);
        }
        Payload::Config(members) => {
            buf.push(CONFIG);
            put_members(buf, members);
        }
    }
}

/// Reads values off the front of a byte slice; every method returns `None` when the slice
/// is too short, so damaged input cannot crash the decoder.
pub(crate) struct Cursor<'a>(pub(crate) &'a [u8]);

impl<'a> Cursor<'a> {
    pub(crate) fn take(&mut self, len: usize) -> Option<&'a [u8]> {
        if len > self.0.len() {
            return None;
        }
        let (head, rest) = self.0.split_at(len);
        self.0 = rest;
        Some(head)
    }

    pub(crate) fn u8(&mut self) -> Option<u8> {
        Some(self.take(1)?[0])
    }

    pub(crate) fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }

    pub(crate) fn u64(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }

    pub(crate) fn u16(&mut self) -> Option<u16> {
        Some(u16::from_le_bytes(self.take(2)?.try_into().ok()?))
    }

    /// A membership written by [`put_members`]: ids non-zero and strictly increasing.
    pub(crate) fn members(&mut self) -> Option<Membership> {
        let count = self.u32()? as usize;
        // Each member takes at least 10 bytes, so a damaged count cannot over-allocate.
        if count > self.remaining() / 10 {
            return None;
        }
        let mut members = Membership::new();
        let mut last = 0;
        for _ in 0..count {
            let id = self.u64()?;
            let len = usize::from(self.u16()?);
            if id <= last || len > MAX_LABEL_LEN {
                return None;
            }
            last = id;
            let label = String::from_utf8(self.take(len)?.to_vec()).ok()?;
            members.insert(id, label);
        }
        Some(members)
    }

    pub(crate) fn entry(&mut self) -> Option<Entry> {
        let term = self.u64()?;
        let index = self.u64()?;
        let payload = match self.u8()? {
            NOOP => Payload::Noop,
            COMMAND => {
                let len = self.u32()? as usize;
                if len > crate::MAX_COMMAND_LEN {
                    return None;
                }
                Payload::Command(self.take(len)?.to_vec())
            }
            CONFIG => Payload::Config(self.members()?),
            _ => return None,
        };
        (index > 0).then_some(Entry {
            term,
            index,
            payload,
        })
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn remaining(&self) -> usize {
        self.0.len()
    }
}
