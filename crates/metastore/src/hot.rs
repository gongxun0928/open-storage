//! Positive, committed records only. CLOCK uses the dense index of the map
//! as its ring, so invalidations never leave stale keys in a separate queue.
use crate::{admission::Sketch, tree::Inode};
use indexmap::{IndexMap, map::RawEntryApiV1};
use parking_lot::RwLock;
use std::{
    collections::hash_map::RandomState,
    hash::BuildHasher,
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

const SHARDS: usize = 64;
// Provision for key pointer, hash, value, reference bit, hash index and
// spare table capacity. Charge the high-water slot count even after removal.
const SLOT_BYTES: u64 = 128;
const MAX_STEPS: usize = 64;

fn allocated(len: usize) -> u64 {
    (len as u64).next_multiple_of(16)
}

trait Payload: Clone {
    fn bytes(&self) -> u64;
}

impl Payload for u64 {
    fn bytes(&self) -> u64 {
        0
    } // Inline in the slot.
}

impl Payload for Arc<Inode> {
    fn bytes(&self) -> u64 {
        allocated(size_of::<Inode>() + 2 * size_of::<usize>())
            + allocated(self.name.capacity())
            + allocated(self.path.capacity())
            + allocated(self.etag.capacity())
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct CacheStats {
    pub budget_bytes: u64,
    /// Accounting estimate, including reserved slots. Not process RSS.
    pub charged_bytes: u64,
    pub sketch_bytes: u64,
    pub entries: u64,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub bypasses: u64,
}

struct Entry<T> {
    value: T,
    referenced: AtomicBool,
}

struct Clock<T> {
    entries: IndexMap<Box<[u8]>, Entry<T>>,
    hand: usize,
    peak_slots: usize,
    payload: u64,
    budget: u64,
    sketch: Option<Sketch>,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: u64,
    bypasses: u64,
}

impl<T: Payload> Clock<T> {
    fn new(budget: u64, heavykeeper: bool, hash: RandomState) -> Self {
        Self {
            entries: IndexMap::with_hasher(hash),
            hand: 0,
            peak_slots: 0,
            payload: 0,
            budget,
            sketch: if heavykeeper {
                Sketch::new(budget)
            } else {
                None
            },
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: 0,
            bypasses: 0,
        }
    }

    fn sketch_bytes(&self) -> u64 {
        self.sketch.as_ref().map_or(0, Sketch::bytes)
    }

    fn charged(&self) -> u64 {
        self.peak_slots as u64 * SLOT_BYTES + self.payload + self.sketch_bytes()
    }

    #[cfg(test)]
    fn get(&self, key: &[u8]) -> Option<T> {
        self.get_hashed(key, self.entries.hasher().hash_one(key))
    }

    fn get_hashed(&self, key: &[u8], hash: u64) -> Option<T> {
        if let Some((_, entry)) = self
            .entries
            .raw_entry_v1()
            .from_key_hashed_nocheck(hash, key)
        {
            self.hits.fetch_add(1, Ordering::Relaxed);
            // Only the exclusive CLOCK scan clears this bit.
            if !entry.referenced.load(Ordering::Relaxed) {
                entry.referenced.store(true, Ordering::Relaxed);
            }
            Some(entry.value.clone())
        } else {
            self.misses.fetch_add(1, Ordering::Relaxed);
            None
        }
    }

    fn remove_at(&mut self, index: usize) {
        let (key, entry) = self.entries.swap_remove_index(index).unwrap();
        self.payload -= allocated(key.len()) + entry.value.bytes();
        if self.hand >= self.entries.len() {
            self.hand = 0;
        }
    }

    fn invalidate(&mut self, key: &[u8]) {
        if let Some(index) = self.entries.get_index_of(key) {
            self.remove_at(index);
        }
    }

    fn admit(&mut self, key: &[u8], value: T, hash: &RandomState) {
        // Another reader may have filled the same miss outside the lock.
        if self.entries.contains_key(key) {
            return;
        }
        let bytes = allocated(key.len()) + value.bytes();
        if bytes + self.sketch_bytes() + self.peak_slots.max(1) as u64 * SLOT_BYTES > self.budget {
            self.bypasses += 1;
            return;
        }
        let len = self.entries.len();
        if self.charged() + bytes + u64::from(len == self.peak_slots) * SLOT_BYTES > self.budget {
            // Plan before removing anything. A rejected candidate must not
            // evict a prefix of its victims. Bound time under the write lock.
            let mut victims = [0usize; MAX_STEPS];
            let mut count = 0;
            let mut freed = 0;
            let needed = (self.charged() + bytes).saturating_sub(self.budget);
            let score = self.sketch.as_ref().map(|s| s.estimate(hash.hash_one(key)));
            for step in 0..MAX_STEPS.min(len * 2) {
                let victim = self.hand;
                self.hand = (victim + 1) % len;
                if step >= len && victims[..count].contains(&victim) {
                    continue;
                }
                let (old_key, entry) = self.entries.get_index_mut(victim).unwrap();
                if std::mem::take(entry.referenced.get_mut()) {
                    continue;
                }
                if let (Some(sketch), Some(score)) = (&self.sketch, score) {
                    if score <= sketch.estimate(hash.hash_one(&**old_key)) {
                        break;
                    }
                }
                victims[count] = victim;
                count += 1;
                freed += allocated(old_key.len()) + entry.value.bytes();
                if freed >= needed {
                    break;
                }
            }
            if count == 0 || freed < needed {
                self.bypasses += 1;
                return;
            }
            // Removing in descending order keeps pending indices valid.
            victims[..count].sort_unstable();
            for &victim in victims[..count].iter().rev() {
                self.remove_at(victim);
            }
            self.evictions += count as u64;
        }
        self.entries.insert(
            key.into(),
            Entry {
                value,
                referenced: AtomicBool::new(false),
            },
        );
        self.peak_slots = self.peak_slots.max(self.entries.len());
        self.payload += bytes;
        debug_assert!(self.charged() <= self.budget);
    }

    fn clear(&mut self) {
        self.entries = IndexMap::with_hasher(self.entries.hasher().clone());
        self.hand = 0;
        self.payload = 0;
        self.peak_slots = 0;
    }
}

// Separate adjacent shard locks and counters on cache-line boundaries.
#[repr(align(64))]
struct Shard<T>(RwLock<Clock<T>>);

// Reserve low bits for the table bucket and high bits for its fingerprint.
fn shard_index(hash: u64) -> usize {
    (hash >> 32) as usize % SHARDS
}

struct Shards<T> {
    hash: RandomState,
    maps: Box<[Shard<T>]>,
}

impl<T: Payload> Shards<T> {
    fn new(bytes: u64, heavykeeper: bool) -> Self {
        let hash = RandomState::new();
        let maps = (0..SHARDS as u64)
            .map(|i| {
                let clock = Clock::new(
                    bytes / SHARDS as u64 + u64::from(i < bytes % SHARDS as u64),
                    heavykeeper,
                    hash.clone(),
                );
                Shard(RwLock::new(clock))
            })
            .collect();
        Self { hash, maps }
    }
    fn shard(&self, key: &[u8]) -> &RwLock<Clock<T>> {
        &self.maps[shard_index(self.hash.hash_one(key))].0
    }
    fn stats(&self) -> CacheStats {
        let mut s = CacheStats::default();
        for shard in &self.maps {
            let c = shard.0.read();
            s.budget_bytes += c.budget;
            s.charged_bytes += c.charged();
            s.sketch_bytes += c.sketch_bytes();
            s.entries += c.entries.len() as u64;
            s.hits += c.hits.load(Ordering::Relaxed);
            s.misses += c.misses.load(Ordering::Relaxed);
            s.evictions += c.evictions;
            s.bypasses += c.bypasses;
        }
        s
    }
    fn read(
        &self,
        generation: &AtomicU64,
        key: &[u8],
        load: impl FnOnce() -> io::Result<Option<T>>,
    ) -> io::Result<Option<T>> {
        let before = generation.load(Ordering::Acquire);
        if before % 2 == 1 {
            return load();
        }
        let hash = self.hash.hash_one(key);
        let shard = &self.maps[shard_index(hash)];
        {
            let clock = shard.0.read();
            if let Some(sketch) = &clock.sketch {
                sketch.observe(hash);
            }
            if let Some(value) = clock.get_hashed(key, hash) {
                return Ok(Some(value));
            }
        }
        let value = load()?;
        if let Some(value) = &value {
            let mut clock = shard.0.write();
            // Pair publication with writer invalidation, including snapshot installs.
            if generation.load(Ordering::Acquire) == before {
                clock.admit(key, value.clone(), &self.hash);
            }
        }
        Ok(value)
    }
}

pub(crate) struct Hot {
    generation: AtomicU64,
    dentries: Shards<u64>,
    inodes: Shards<Arc<Inode>>,
}

impl Default for Hot {
    fn default() -> Self {
        let config = open_common::MetaStoreConfig::default();
        Self::new(
            config.inode_cache_bytes,
            config.dentry_cache_bytes,
            config.heavykeeper,
        )
    }
}
impl Hot {
    pub fn new(inode_bytes: u64, dentry_bytes: u64, heavykeeper: bool) -> Self {
        Self {
            generation: AtomicU64::new(0),
            dentries: Shards::new(dentry_bytes, heavykeeper),
            inodes: Shards::new(inode_bytes, heavykeeper),
        }
    }
    pub fn stats(&self) -> (CacheStats, CacheStats) {
        (self.inodes.stats(), self.dentries.stats())
    }
    pub fn inode(
        &self,
        key: &[u8],
        load: impl FnOnce() -> io::Result<Option<Arc<Inode>>>,
    ) -> io::Result<Option<Arc<Inode>>> {
        self.inodes.read(&self.generation, key, load)
    }
    pub fn child(
        &self,
        key: &[u8],
        load: impl FnOnce() -> io::Result<Option<u64>>,
    ) -> io::Result<Option<u64>> {
        self.dentries.read(&self.generation, key, load)
    }
    // Raft serializes apply and install_snapshot on its state machine.
    pub fn begin(&self, rows: &crate::backend::Records, replace: bool) {
        self.generation.fetch_add(1, Ordering::AcqRel);
        if replace {
            for shard in &self.dentries.maps {
                shard.0.write().clear();
            }
            for shard in &self.inodes.maps {
                shard.0.write().clear();
            }
        } else {
            for key in rows.keys() {
                match key.first() {
                    Some(b'i') => {
                        self.inodes.shard(key).write().invalidate(key);
                    }
                    Some(b'd') => {
                        self.dentries.shard(key).write().invalidate(key);
                    }
                    _ => {}
                }
            }
        }
    }
    pub fn end(&self) {
        self.generation.fetch_add(1, Ordering::Release);
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;

    #[test]
    fn commit_prevents_inflight_old_value_from_being_cached() {
        let hot = Hot::default();
        let rendezvous = Barrier::new(2);
        let key = b"dentry";
        std::thread::scope(|scope| {
            let read = scope.spawn(|| {
                hot.child(key, || {
                    rendezvous.wait();
                    rendezvous.wait();
                    Ok(Some(1))
                })
                .unwrap()
            });
            rendezvous.wait();
            hot.begin(&[(key.to_vec(), vec![])].into(), false);
            hot.end();
            rendezvous.wait();
            assert_eq!(read.join().unwrap(), Some(1));
        });
        assert_eq!(hot.child(key, || Ok(Some(2))).unwrap(), Some(2));
        assert_eq!(hot.child(key, || panic!("expected hit")).unwrap(), Some(2));
    }

    #[test]
    fn second_chance_and_slot_reuse() {
        let hash = RandomState::new();
        let mut c = Clock::<u64>::new(2 * (SLOT_BYTES + 16), false, hash.clone());
        c.admit(b"a", 1, &hash);
        c.admit(b"b", 2, &hash);
        assert_eq!(c.get(b"a"), Some(1));
        c.admit(b"c", 3, &hash);
        assert_eq!(c.get(b"a"), Some(1));
        assert_eq!(c.get(b"b"), None);
        assert_eq!(c.get(b"c"), Some(3));
        assert_eq!(c.evictions, 1);
        c.invalidate(b"a");
        c.admit(b"d", 4, &hash);
        assert_eq!(c.charged(), c.budget);
        assert_eq!(c.evictions, 1);
    }

    #[test]
    fn disabled_and_oversize_records_bypass() {
        let hot = Hot::new(512 * 64, 0, true);
        for n in 1..=2 {
            assert_eq!(hot.child(b"d", || Ok(Some(n))).unwrap(), Some(n));
        }
        let inode = Inode {
            path: String::with_capacity(1024),
            ..Default::default()
        };
        hot.inode(b"i", || Ok(Some(Arc::new(inode)))).unwrap();
        let (i, d) = hot.stats();
        assert_eq!(
            (
                i.entries,
                i.bypasses,
                d.entries,
                d.bypasses,
                d.charged_bytes
            ),
            (0, 1, 0, 2, 0)
        );
    }

    #[test]
    fn bounded_scan_does_not_partially_evict() {
        let hash = RandomState::new();
        let mut c = Clock::<u64>::new(100 * (SLOT_BYTES + 16), false, hash.clone());
        for n in 0..100u64 {
            c.admit(&n.to_le_bytes(), n, &hash);
        }
        c.admit(&[255; 65 * 16], 100, &hash);
        assert_eq!((c.entries.len(), c.evictions, c.bypasses), (100, 0, 1));
        c.admit(&[255; 3 * 16], 101, &hash);
        assert_eq!((c.entries.len(), c.evictions, c.bypasses), (98, 3, 1));
        assert_eq!(c.charged(), c.budget);
    }

    #[test]
    fn frequency_gate_protects_frequent_victim() {
        let hash = RandomState::new();
        let mut c = Clock::<u64>::new(1024, true, hash.clone());
        for n in 0..7u64 {
            c.admit(&n.to_le_bytes(), n, &hash);
        }
        for _ in 0..32 {
            c.sketch
                .as_ref()
                .unwrap()
                .observe(hash.hash_one(0u64.to_le_bytes().as_slice()));
        }
        c.admit(b"new", 8, &hash);
        assert_eq!((c.bypasses, c.evictions), (1, 0));
        assert_eq!(c.get(&0u64.to_le_bytes()), Some(0));
    }

    #[test]
    fn concurrent_churn_respects_shard_budgets_and_snapshot_reset() {
        for enabled in [false, true] {
            let budget = 8192 * 64 + 13;
            let hot = Hot::new(0, budget, enabled);
            std::thread::scope(|scope| {
                for id in 0..4u64 {
                    let hot = &hot;
                    scope.spawn(move || {
                        for n in 0..10000 {
                            let key = (n + id * 1000) % 6000;
                            assert_eq!(
                                hot.child(&key.to_le_bytes(), || Ok(Some(key))).unwrap(),
                                Some(key)
                            );
                        }
                    });
                }
            });
            let d = hot.stats().1;
            assert_eq!(d.budget_bytes, budget);
            assert!(d.charged_bytes <= budget);
            assert_eq!(d.sketch_bytes, if enabled { 4096 } else { 0 });
            assert_eq!(d.hits + d.misses, 40000);
            assert!(d.evictions + d.bypasses > 0);
            hot.begin(&Default::default(), true);
            hot.end();
            let d = hot.stats().1;
            assert_eq!((d.entries, d.charged_bytes), (0, d.sketch_bytes));
        }
    }

    #[test]
    fn prehashed_lookup_survives_snapshot_replacement() {
        let h = Hot::default();
        for round in 1..=2 {
            for k in 0..1000u64 {
                let key = k.to_be_bytes();
                assert_eq!(h.child(&key, || Ok(Some(round))).unwrap(), Some(round));
                assert_eq!(
                    h.child(&key, || panic!("expected hit")).unwrap(),
                    Some(round)
                );
            }
            h.begin(&Default::default(), true);
            h.end();
        }
    }
}
