//! Bloom filter stored in each SSTable, so a lookup can skip tables that cannot hold a key.
//!
//! # Format
//!
//! ```text
//! | probes (u8) | bit array (rest of the block) |
//! ```
//!
//! Bit `i` lives in byte `i / 8` at position `i % 8`. A key sets the bits
//! `h1 + j * h2 (mod bits)` for `j` in `0..probes` (Kirsch–Mitzenmacher double hashing),
//! where `h1` and `h2` are the halves of a 64-bit hash of the key.

/// Bits per key: about a 1% false-positive rate.
const BITS_PER_KEY: usize = 10;
/// Filters are never smaller than this, so tiny tables still filter well.
const MIN_BITS: usize = 64;
const MAX_PROBES: u8 = 30;

/// Builds a filter from key hashes collected while an SSTable is written.
#[derive(Debug, Default)]
pub(crate) struct BloomBuilder {
    hashes: Vec<u64>,
}

impl BloomBuilder {
    pub(crate) fn add(&mut self, key: &[u8]) {
        self.hashes.push(hash(key));
    }

    /// Encodes the filter for every key added so far.
    pub(crate) fn finish(&self) -> Vec<u8> {
        let bits = (self.hashes.len() * BITS_PER_KEY).max(MIN_BITS);
        let bytes = bits.div_ceil(8);
        let bits = bytes * 8;
        let probes = optimal_probes();

        let mut out = vec![0u8; 1 + bytes];
        out[0] = probes;
        let array = &mut out[1..];
        for &hash in &self.hashes {
            for bit in bit_positions(hash, probes, bits) {
                array[bit / 8] |= 1 << (bit % 8);
            }
        }
        out
    }
}

/// A decoded filter.
#[derive(Debug, Clone)]
pub(crate) struct Bloom {
    probes: u8,
    array: Vec<u8>,
}

impl Bloom {
    /// Decodes a filter written by [`BloomBuilder::finish`].
    pub(crate) fn decode(bytes: &[u8]) -> Option<Self> {
        let (&probes, array) = bytes.split_first()?;
        if probes == 0 || probes > MAX_PROBES || array.is_empty() {
            return None;
        }
        Some(Bloom {
            probes,
            array: array.to_vec(),
        })
    }

    /// `false` means the key is certainly absent; `true` means it may be present.
    pub(crate) fn may_contain(&self, key: &[u8]) -> bool {
        let bits = self.array.len() * 8;
        bit_positions(hash(key), self.probes, bits)
            .all(|bit| self.array[bit / 8] & (1 << (bit % 8)) != 0)
    }
}

/// `bits_per_key * ln 2` probes minimize the false-positive rate.
fn optimal_probes() -> u8 {
    // 10 * 0.69 = 6.9, rounded.
    let probes = (BITS_PER_KEY * 69).div_ceil(100);
    u8::try_from(probes)
        .unwrap_or(MAX_PROBES)
        .clamp(1, MAX_PROBES)
}

fn bit_positions(hash: u64, probes: u8, bits: usize) -> impl Iterator<Item = usize> {
    let bits = bits as u64;
    let h1 = hash & 0xFFFF_FFFF;
    // Odd, so the probe sequence never collapses onto one bit.
    let h2 = (hash >> 32) | 1;
    (0..u64::from(probes)).map(move |j| {
        // The modulus keeps the value below `bits`, which came from a `usize`.
        #[allow(clippy::cast_possible_truncation)]
        let bit = (h1.wrapping_add(j.wrapping_mul(h2)) % bits) as usize;
        bit
    })
}

/// FNV-1a followed by the `MurmurHash3` finalizer. Part of the on-disk format: changing
/// it makes existing filters answer "absent" for keys they hold.
fn hash(key: &[u8]) -> u64 {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut h = key
        .iter()
        .fold(OFFSET, |h, &byte| (h ^ u64::from(byte)).wrapping_mul(PRIME));
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h ^ (h >> 33)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build(keys: impl IntoIterator<Item = Vec<u8>>) -> Bloom {
        let mut builder = BloomBuilder::default();
        for key in keys {
            builder.add(&key);
        }
        Bloom::decode(&builder.finish()).unwrap()
    }

    #[test]
    fn has_no_false_negatives() {
        let keys: Vec<Vec<u8>> = (0u32..5_000).map(|i| i.to_be_bytes().to_vec()).collect();
        let bloom = build(keys.clone());
        assert!(keys.iter().all(|key| bloom.may_contain(key)));
    }

    #[test]
    fn false_positive_rate_is_near_one_percent() {
        let bloom = build((0u32..10_000).map(|i| format!("present-{i}").into_bytes()));
        let false_positives = (0u32..10_000)
            .filter(|i| bloom.may_contain(format!("absent-{i}").as_bytes()))
            .count();
        assert!(false_positives < 200, "{false_positives} false positives");
    }

    #[test]
    fn empty_filter_rejects_everything() {
        let bloom = build([]);
        assert!(!bloom.may_contain(b"anything"));
    }

    #[test]
    fn decode_rejects_malformed_filters() {
        assert!(Bloom::decode(&[]).is_none());
        assert!(Bloom::decode(&[0, 0xFF]).is_none(), "zero probes");
        assert!(Bloom::decode(&[7]).is_none(), "no bit array");
        assert!(Bloom::decode(&[200, 0xFF]).is_none(), "too many probes");
    }
}
