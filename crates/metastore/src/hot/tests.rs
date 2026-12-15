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
fn commit_keeps_unrelated_hits_and_fences_misses_even_on_failure() {
    for committed in [false, true] {
        let hot = Hot::default();
        let key = b"d-changed";
        let stable = b"d-stable";
        for k in [key.as_slice(), stable] {
            hot.child(k, || Ok(Some(1))).unwrap();
        }
        hot.begin(&[(key.to_vec(), vec![])].into(), false);
        assert_eq!(
            hot.child(stable, || panic!("unrelated miss")).unwrap(),
            Some(1)
        );
        // The old backend value is still readable before the batch is written.
        assert_eq!(hot.child(key, || Ok(Some(1))).unwrap(), Some(1));
        hot.end();
        let current = if committed { 2 } else { 1 };
        let mut loaded = false;
        assert_eq!(
            hot.child(key, || {
                loaded = true;
                Ok(Some(current))
            })
            .unwrap(),
            Some(current)
        );
        assert!(loaded);
        assert_eq!(
            hot.child(key, || panic!("expected refill")).unwrap(),
            Some(current)
        );
    }
}

#[test]
fn snapshot_drops_hits_and_does_not_cache_partial_rows() {
    let hot = Hot::default();
    let key = b"d-entry";
    hot.child(key, || Ok(Some(1))).unwrap();
    hot.begin(&Default::default(), true);
    assert_eq!(hot.child(key, || Ok(Some(2))).unwrap(), Some(2));
    hot.end();
    assert_eq!(hot.child(key, || Ok(Some(3))).unwrap(), Some(3));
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
#[test]
#[ignore = "isolated synchronized RocksDB writer and unrelated dentry reader"]
fn unrelated_reads_during_commit() {
    use crate::backend::{Records, Store, child_key, encode, fetch};
    use open_common::MetaBackend;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};
    let dir = tempfile::tempdir().unwrap();
    let db = Store::open(MetaBackend::RocksDb, dir.path()).unwrap();
    let keys: Vec<_> = (0..10000).map(|i| child_key(1, &i.to_string())).collect();
    db.commit(
        keys.iter()
            .enumerate()
            .map(|(i, key)| (key.clone(), encode(&(i as u64)).unwrap()))
            .collect(),
        false,
    )
    .unwrap();
    let read = |key: &[u8], loads: &mut usize| {
        db.hot
            .child(key, || {
                *loads += 1;
                fetch(db.backend.as_ref(), key)
            })
            .unwrap()
            .unwrap()
    };
    for (i, key) in keys.iter().enumerate() {
        assert_eq!(read(key, &mut 0), i as u64);
    }
    let ready = Barrier::new(2);
    let stop = AtomicBool::new(false);
    std::thread::scope(|s| {
        let writer = s.spawn(|| {
            ready.wait();
            let mut commits = 0u64;
            let deadline = Instant::now() + Duration::from_secs(10);
            while !stop.load(Ordering::Relaxed) && Instant::now() < deadline {
                let batch: Records = (0..256)
                    .map(|i| (child_key(2, &i.to_string()), encode(&commits).unwrap()))
                    .collect();
                db.commit(batch, false).unwrap();
                commits += 1;
            }
            commits
        });
        ready.wait();
        let (mut loads, mut count) = (0, 0);
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(3) {
            for (i, key) in keys.iter().enumerate() {
                assert_eq!(read(key, &mut loads), i as u64);
            }
            count += keys.len();
        }
        stop.store(true, Ordering::Relaxed);
        let commits = writer.join().unwrap();
        println!(
            "ISOLATED reads={count} loads={loads} commits={commits} elapsed={:.4}",
            start.elapsed().as_secs_f64()
        );
        assert!(commits > 0);
        assert_eq!(loads, 0, "unrelated hot keys must not go back to RocksDB");
    });
}
