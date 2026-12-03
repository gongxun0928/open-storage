//! Only positive, committed records are eligible for caching.
use crate::tree::Inode;
use parking_lot::RwLock;
use std::{
    collections::{HashMap, hash_map::RandomState},
    hash::BuildHasher,
    io,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

struct Shards<T> {
    hash: RandomState,
    maps: [RwLock<HashMap<Vec<u8>, T>>; 64],
}
impl<T> Default for Shards<T> {
    fn default() -> Self {
        Self {
            hash: RandomState::new(),
            maps: std::array::from_fn(|_| Default::default()),
        }
    }
}
impl<T: Clone> Shards<T> {
    fn shard(&self, key: &[u8]) -> &RwLock<HashMap<Vec<u8>, T>> {
        &self.maps[self.hash.hash_one(key) as usize % self.maps.len()]
    }
    fn read(
        &self,
        gen_id: &AtomicU64,
        key: &[u8],
        load: impl FnOnce() -> io::Result<Option<T>>,
    ) -> io::Result<Option<T>> {
        let generation = gen_id.load(Ordering::Acquire);
        if generation % 2 == 1 {
            return load();
        }
        let shard = self.shard(key);
        if let Some(v) = shard.read().get(key).cloned() {
            return Ok(Some(v));
        }
        let value = load()?;
        if let Some(v) = &value {
            let mut map = shard.write();
            // Holding the shard lock pairs publication with writer invalidation.
            if gen_id.load(Ordering::Acquire) == generation {
                if map.len() == 4096 {
                    map.clear();
                }
                map.insert(key.to_vec(), v.clone());
            }
        }
        Ok(value)
    }
}
#[derive(Default)]
pub(crate) struct Hot {
    generation: AtomicU64,
    dentries: Shards<u64>,
    inodes: Shards<Arc<Inode>>,
}
impl Hot {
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
                shard.write().clear();
            }
            for shard in &self.inodes.maps {
                shard.write().clear();
            }
        } else {
            for key in rows.keys() {
                match key.first() {
                    Some(b'i') => {
                        self.inodes.shard(key).write().remove(key);
                    }
                    Some(b'd') => {
                        self.dentries.shard(key).write().remove(key);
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
}
