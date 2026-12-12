//! Optional HeavyKeeper-style admission. Fingerprints only influence retention,
//! never lookup or version checks. There is no top-k heap.
use std::sync::{
    OnceLock,
    atomic::{AtomicU32, AtomicU64, Ordering::Relaxed},
};

const ROWS: usize = 2;
const BUCKET_BYTES: usize = size_of::<AtomicU32>();

pub(super) struct Sketch {
    buckets: Box<[AtomicU32]>,
    samples: AtomicU64,
}

fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}

// The low 16 bits count observations. The upper 16 identify the key.
fn half(word: u32) -> u32 {
    let count = (word & 0xffff) >> 1;
    if count == 0 {
        0
    } else {
        (word & 0xffff0000) | count
    }
}

impl Sketch {
    pub fn new(budget: u64) -> Option<Self> {
        let width = usize::try_from(budget / 128 / (ROWS * BUCKET_BYTES) as u64).ok()?;
        if width == 0 {
            return None;
        }
        let mut buckets = Vec::new();
        buckets.try_reserve_exact(width * ROWS).ok()?;
        buckets.resize_with(width * ROWS, AtomicU32::default);
        Some(Self {
            buckets: buckets.into_boxed_slice(),
            samples: AtomicU64::new(0),
        })
    }

    pub fn bytes(&self) -> u64 {
        (self.buckets.len() * BUCKET_BYTES) as u64
    }

    fn positions(&self, hash: u64) -> [usize; ROWS] {
        let width = self.buckets.len() / ROWS;
        // Low hash bits already determined the cache shard.
        [
            (hash >> 6) as usize % width,
            width + mix(hash) as usize % width,
        ]
    }

    pub fn observe(&self, hash: u64) {
        static THRESHOLDS: OnceLock<Vec<u64>> = OnceLock::new();
        let thresholds = THRESHOLDS.get_or_init(|| {
            (0..=255)
                .map(|i| (1.08_f64.powi(-i) * u64::MAX as f64) as u64)
                .collect()
        });
        let seq = self.samples.fetch_add(1, Relaxed);
        // Amortize aging over requests. Counts decay even without collisions.
        if seq % 8 == 0 {
            let slot = &self.buckets[(seq / 8) as usize % self.buckets.len()];
            let old = slot.load(Relaxed);
            let _ = slot.compare_exchange(old, half(old), Relaxed, Relaxed);
        }
        let fp = (hash >> 32) as u32 & 0xffff0000;
        for pos in self.positions(hash) {
            let slot = &self.buckets[pos];
            let old = slot.load(Relaxed);
            let count = old & 0xffff;
            let next = if count == 0 {
                fp | 1
            } else if old & 0xffff0000 == fp {
                fp | (count + 1).min(255)
            } else if mix(seq.wrapping_add(pos as u64)) < thresholds[count as usize] {
                old - 1
            } else {
                continue;
            };
            // A lost sample under contention is preferable to spinning on a hot key.
            let _ = slot.compare_exchange(old, next, Relaxed, Relaxed);
        }
    }

    pub fn estimate(&self, hash: u64) -> u32 {
        let fp = (hash >> 32) as u32 & 0xffff0000;
        self.positions(hash)
            .into_iter()
            .map(|pos| self.buckets[pos].load(Relaxed))
            .filter(|word| word & 0xffff0000 == fp)
            .map(|word| word & 0xffff)
            .max()
            .unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn counts_age_even_when_there_are_no_collisions() {
        let s = Sketch::new(8192).unwrap();
        assert_eq!(s.bytes(), 64);
        let key = 1 << 60;
        for _ in 0..1000 {
            s.observe(key);
        }
        assert!(s.estimate(key) > 100);
        for _ in 0..2048 {
            s.observe(2 << 60);
        }
        assert_eq!(s.estimate(key), 0);
        assert!(Sketch::new(0).is_none());
    }
}
