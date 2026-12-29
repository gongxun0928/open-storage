use std::path::Path;

use anyhow::{Result, ensure};
use sha2::{Digest, Sha256};

use crate::{Uuid, Volume, types::*};

pub(super) struct Stream(pub u64);
impl Stream {
    // SplitMix64, with independent streams for content and request order.
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut n = self.0;
        n = (n ^ (n >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        n = (n ^ (n >> 27)).wrapping_mul(0x94d049bb133111eb);
        n ^ (n >> 31)
    }
}

pub(super) struct Data {
    pub session: Session,
    pub items: Vec<(Content, Vec<u8>)>,
    pub base: usize,
    pub primed: usize,
    pub before: Manifest,
    pub after: Manifest,
    pub retired: Vec<Grant>,
    gc: bool,
    split: bool,
    log: bool,
    token: parking_lot::Mutex<ReclaimToken>,
}

impl Data {
    pub fn new(name: &str, seed: u64, writes: usize, log: bool) -> Result<Self> {
        let (primed, base) = match name {
            "W1024" => (1024, 1023),
            "W8192" => (8192, 8191),
            "W32768" => (32768, 32767),
            "R8192" => (8192, 8192),
            "Gcluster" | "Gscatter" => (1024, 1024),
            "Gplus1" | "Gplus64" => (5120, 5120),
            _ => anyhow::bail!("unknown fixture {name}"),
        };
        let gc = name.starts_with('G');
        let id = |n: usize| Uuid::from_u128(((seed as u128) << 64) | (n + 1) as u128);
        let volume = VolumeId {
            cluster: id(0),
            disk: id(1),
            generation: 1,
        };
        let session = Session {
            volume,
            incarnation: 1,
            mount: 2,
        };
        let mut rng = Stream(seed ^ 0xab2451);
        let mut before = Manifest::empty(volume);
        let mut retired = Vec::new();
        let mut items = Vec::with_capacity(primed + writes);
        for i in 0..primed + writes {
            let len = if gc && i < 1024 { 256 } else { 1024 };
            let mut bytes = vec![0; len];
            for chunk in bytes.as_chunks_mut::<8>().0 {
                chunk.copy_from_slice(&rng.next().to_le_bytes());
            }
            let allocation = Allocation {
                shard: 1,
                issue: 1,
                id: id(10 + i * 4),
            };
            let object = Object {
                allocation,
                upload: id(11 + i * 4),
                version: id(12 + i * 4),
                ordinal: 0,
                domain: id(2),
                len: len as u32,
                sha256: Sha256::digest(&bytes).into(),
            };
            // Independent single-block witness derived before any volume call.
            let block_root = Sha256::new()
                .chain_update(b"OVBLOCK1")
                .chain_update((len as u64).to_be_bytes())
                .chain_update((BLOCK as u32).to_be_bytes())
                .chain_update(1u32.to_be_bytes())
                .chain_update(0u32.to_be_bytes())
                .chain_update(object.len.to_be_bytes())
                .chain_update(object.sha256)
                .finalize()
                .into();
            let content = Content { object, block_root };
            if gc
                && i < 1024
                && (if name == "Gscatter" {
                    i % 8 < 4
                } else {
                    i < 512
                })
            {
                let intent = id(13 + i * 4);
                retired.push(Grant {
                    session: Session {
                        mount: 1,
                        ..session
                    },
                    allocation,
                    intent,
                    action: Action::Retire,
                });
                before.terminal.insert(
                    allocation,
                    Terminal {
                        intent,
                        action: Action::Retire,
                        result: Outcome::Retired,
                    },
                );
            } else if i < base {
                before.allocations.insert(allocation, content);
            }
            items.push((content, bytes));
        }
        let mut after = before.clone();
        for (c, _) in &items[base..] {
            after.allocations.insert(c.object.allocation, *c);
        }
        Ok(Self {
            session,
            items,
            base,
            primed,
            before,
            after,
            retired,
            gc,
            split: name == "Gplus64",
            log,
            token: Default::default(),
        })
    }

    pub fn batch(&self, session: Session, offset: usize, n: usize) -> Vec<(Ticket, &[u8])> {
        self.items[offset..offset + n]
            .iter()
            .map(|(c, data)| {
                (
                    Ticket {
                        session,
                        object: c.object,
                    },
                    data.as_slice(),
                )
            })
            .collect()
    }

    pub fn check_write(&self, offset: usize, receipts: &[Receipt], session: Session) -> Result<()> {
        for (i, r) in receipts.iter().enumerate() {
            ensure!(
                r.session == session && r.content == self.items[offset + i].0,
                "receipt mismatch"
            );
        }
        Ok(())
    }

    pub fn prepare(&self, path: &Path, split_reads: bool) -> Result<()> {
        let s = Session {
            mount: 1,
            ..self.session
        };
        let v = if self.log {
            Volume::format_log(path, s)?
        } else {
            Volume::format(path, s)?
        };
        let mut i = 0;
        while i < self.base {
            let n = (if self.gc && i < 1024 { 8 } else { 32 }).min(self.base - i);
            let result = v.seal_batch(&self.batch(s, i, n))?;
            ensure!(result.len() == n);
            self.check_write(i, &result, s)?;
            i += n;
            if split_reads || (self.gc && (i == 1024 || (self.split && i > 1024 && i % 64 == 0))) {
                ensure!(v.close_active()?.is_some());
            }
            if self.gc && i == 1024 {
                for grant in &self.retired {
                    ensure!(v.terminate(*grant)? == Outcome::Retired);
                }
            }
        }
        v.close_active()?;
        if split_reads {
            let segments = v.segments();
            ensure!(segments.len() == 256 && segments.iter().all(|s| s.live == 32));
        }
        v.scrub()?;
        ensure!(v.manifest()? == self.before);
        drop(v);
        let inspection = Volume::inspect(path, s.volume)?;
        ensure!(
            inspection.observed == self.before
                && inspection.queued.is_empty()
                && inspection.interrupted_gc.is_none()
                && inspection.reservations.is_empty()
        );
        Ok(())
    }

    // Independent benchmark controller. No network or remote durability
    // latency is simulated by this in-process compare-and-swap.
    pub fn reap(&self, v: &Volume) -> Result<Vec<u64>> {
        if !self.log {
            return v.reap();
        }
        v.reap_log(|old, new| {
            let mut token = self.token.lock();
            ensure!(*token == old || *token == new, "external reclaim mismatch");
            *token = new;
            Ok(new)
        })
    }
    fn resume(&self, path: &Path, permit: Permit) -> Result<Volume> {
        if self.log {
            Volume::open_log(path, permit, *self.token.lock(), None)
        } else {
            Volume::open(path, permit)
        }
    }
    pub fn open(&self, path: &Path) -> Result<Volume> {
        let v = self.resume(
            path,
            Permit {
                session: self.session,
                expected: self.before.clone(),
                cancel: Default::default(),
            },
        )?;
        if self.base != self.primed {
            let result = v.seal_batch(&self.batch(self.session, self.base, 1))?;
            ensure!(result.len() == 1);
            self.check_write(self.base, &result, self.session)?;
        }
        let c = v.catalog.read();
        ensure!(
            c.index.len() == self.primed - self.retired.len()
                && c.job.is_none()
                && c.queue.is_empty()
                && c.pending.is_empty()
        );
        drop(c);
        Ok(v)
    }

    pub fn verify(&self, v: Volume, path: &Path) -> Result<()> {
        ensure!(!v.is_fenced() && v.manifest()? == self.after && v.reap()?.is_empty());
        v.scrub()?;
        drop(v);
        let s = Session {
            mount: 3,
            ..self.session
        };
        let v = self.resume(
            path,
            Permit {
                session: s,
                expected: self.after.clone(),
                cancel: Default::default(),
            },
        )?;
        for (c, bytes) in &self.items {
            let a = c.object.allocation;
            if self.after.terminal.contains_key(&a) {
                ensure!(v.receipt(a).is_err());
            } else {
                let r = v.receipt(a)?;
                ensure!(r.session == s && r.content == *c && v.read(r)? == *bytes);
            }
        }
        ensure!(v.reap()?.is_empty() && v.manifest()? == self.after);
        Ok(())
    }
}
