//! A latency histogram with bounded relative error, in the manner of `HdrHistogram`.
//!
//! Values below 128 get a bucket each. Above, every power of two is split into 128
//! buckets of equal width, so a value is known to within 1/128 (0.8%) of itself, whatever
//! its magnitude. That takes 7424 buckets for the whole `u64` range: recording is an
//! increment, and merging two histograms is adding their buckets.

/// Buckets per power of two, and values below which each value has its own bucket.
/// [`BUCKETS`] repeats it.
const SUB_BUCKETS: u64 = 128;
const SUB_BITS: u32 = SUB_BUCKETS.trailing_zeros();
const BUCKETS: usize = 128 * (64 - SUB_BITS as usize + 1);

/// Counts of values, such as latencies in nanoseconds.
#[derive(Clone)]
pub struct Histogram {
    counts: Vec<u64>,
    count: u64,
    sum: u128,
    min: u64,
    max: u64,
}

impl Default for Histogram {
    fn default() -> Self {
        Histogram {
            counts: vec![0; BUCKETS],
            count: 0,
            sum: 0,
            min: u64::MAX,
            max: 0,
        }
    }
}

impl std::fmt::Debug for Histogram {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Histogram")
            .field("count", &self.count)
            .field("min", &self.min())
            .field("max", &self.max)
            .finish_non_exhaustive()
    }
}

fn bucket(value: u64) -> usize {
    if value < SUB_BUCKETS {
        return usize::try_from(value).expect("small");
    }
    // value = 1.m × 2^exp; the bucket is the exponent and the top bits of m.
    let exp = value.ilog2();
    let shift = exp - SUB_BITS;
    let sub = (value >> shift) - SUB_BUCKETS;
    usize::try_from(u64::from(shift + 1) * SUB_BUCKETS + sub).expect("fewer than 7424")
}

/// The lowest value of bucket `index`, and its width.
fn bounds(index: usize) -> (u64, u64) {
    let index = index as u64;
    if index < SUB_BUCKETS {
        return (index, 1);
    }
    let shift = index / SUB_BUCKETS - 1;
    let sub = index % SUB_BUCKETS;
    ((SUB_BUCKETS + sub) << shift, 1 << shift)
}

impl Histogram {
    /// Counts one value.
    pub fn record(&mut self, value: u64) {
        self.counts[bucket(value)] += 1;
        self.count += 1;
        self.sum += u128::from(value);
        self.min = self.min.min(value);
        self.max = self.max.max(value);
    }

    /// Adds every value counted in `other`.
    pub fn merge(&mut self, other: &Histogram) {
        for (mine, theirs) in self.counts.iter_mut().zip(&other.counts) {
            *mine += theirs;
        }
        self.count += other.count;
        self.sum += other.sum;
        self.min = self.min.min(other.min);
        self.max = self.max.max(other.max);
    }

    /// Values counted.
    pub fn count(&self) -> u64 {
        self.count
    }

    /// The smallest value counted, or 0 if none was.
    pub fn min(&self) -> u64 {
        if self.count == 0 { 0 } else { self.min }
    }

    /// The largest value counted, exactly.
    pub fn max(&self) -> u64 {
        self.max
    }

    /// The mean of the values counted, exactly; 0 if none was.
    pub fn mean(&self) -> u64 {
        if self.count == 0 {
            return 0;
        }
        u64::try_from(self.sum / u128::from(self.count)).expect("a mean of u64 fits")
    }

    /// The value below or at which a fraction `q` of the values fall, within 0.8%: the
    /// middle of its bucket, kept within the smallest and largest values counted. 0 if
    /// nothing was counted.
    pub fn quantile(&self, q: f64) -> u64 {
        if self.count == 0 {
            return 0;
        }
        #[allow(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            clippy::cast_precision_loss
        )]
        let rank = ((q.clamp(0.0, 1.0) * self.count as f64).ceil() as u64).max(1);
        let mut seen = 0;
        for (index, &count) in self.counts.iter().enumerate() {
            seen += count;
            if seen >= rank {
                let (low, width) = bounds(index);
                return (low + width / 2).clamp(self.min, self.max);
            }
        }
        self.max
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buckets_cover_every_value_in_order() {
        let mut previous = 0;
        for value in (0..100_000).chain([u64::MAX / 3, u64::MAX - 1, u64::MAX]) {
            let index = bucket(value);
            assert!(index >= previous && index < BUCKETS, "value {value}");
            let (low, width) = bounds(index);
            assert!(
                low <= value && value - low < width,
                "value {value} in {low}+{width}"
            );
            previous = index;
        }
        assert_eq!(bucket(u64::MAX), BUCKETS - 1);
    }

    #[test]
    fn small_values_are_exact_and_large_ones_within_one_percent() {
        let mut h = Histogram::default();
        h.record(42);
        assert_eq!(h.quantile(0.5), 42);
        for value in [1_000, 123_456, 9_876_543_210, u64::MAX / 7] {
            let mut h = Histogram::default();
            h.record(value);
            h.record(u64::MAX);
            #[allow(clippy::cast_precision_loss)]
            let error = (h.quantile(0.5) as f64 - value as f64).abs() / value as f64;
            assert!(error < 0.01, "value {value}: error {error}");
        }
    }

    #[test]
    fn quantiles_of_a_uniform_range() {
        let mut h = Histogram::default();
        for value in 1..=10_000 {
            h.record(value);
        }
        assert_eq!(h.count(), 10_000);
        assert_eq!(h.min(), 1);
        assert_eq!(h.max(), 10_000);
        assert_eq!(h.mean(), 5_000);
        for (q, expected) in [(0.5, 5_000.0), (0.9, 9_000.0), (0.99, 9_900.0)] {
            #[allow(clippy::cast_precision_loss)]
            let got = h.quantile(q) as f64;
            assert!((got - expected).abs() / expected < 0.01, "q {q}: {got}");
        }
        assert_eq!(h.quantile(1.0), 10_000);
        assert_eq!(h.quantile(0.0), 1);
    }

    #[test]
    fn merging_adds_the_counts() {
        let mut a = Histogram::default();
        let mut b = Histogram::default();
        for value in 0..1000 {
            a.record(value);
            b.record(value + 1_000_000);
        }
        a.merge(&b);
        assert_eq!(a.count(), 2000);
        assert_eq!(a.min(), 0);
        assert_eq!(a.max(), 1_000_999);
        // Half the values are small, half large: the median sits at the boundary.
        assert!(a.quantile(0.5) < 1000);
        assert!(a.quantile(0.51) >= 1_000_000 * 99 / 100);
    }

    #[test]
    fn an_empty_histogram_reports_zeros() {
        let h = Histogram::default();
        assert_eq!(
            (h.count(), h.min(), h.max(), h.mean(), h.quantile(0.99)),
            (0, 0, 0, 0, 0)
        );
    }
}
