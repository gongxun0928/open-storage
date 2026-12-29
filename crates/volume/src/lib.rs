//! Single-volume, single-owner Linux prototype. Session, permit, and grant
//! inputs must come from a trusted and independently durable controller.
//! Blocking calls. File and KV failures fence this instance until reconciliation.
#![forbid(unsafe_code)]
// Both the injector and its control surface are absent outside unit tests.
// Put probes inside the same error boundaries as the operations they model.
#[cfg(test)]
mod fault;
macro_rules! fault {
    ($point:ident) => {
        #[cfg(test)]
        $crate::fault::hit($crate::fault::Point::$point, None)?;
    };
}
macro_rules! write_segment {
    ($point:ident, $file:expr, $data:expr) => {{
        let data: &[u8] = $data;
        #[cfg(test)]
        $crate::fault::hit($crate::fault::Point::$point, Some(($file, data)))?;
        $file.write_all(data)?;
    }};
}

// Expressions and ? stay in their original error boundaries. No clocks,
// shared locks or benchmark state in the default build.
macro_rules! timed {
    ($name:literal, $expr:expr) => {{
        #[cfg(feature = "bench")]
        let _timer = $crate::benchmark::metrics::Timer::new($name);
        $expr
    }};
}
macro_rules! observe {
    ($key:literal, $amount:expr) => {
        #[cfg(feature = "bench")]
        $crate::benchmark::metrics::count($key, $amount as u64);
    };
}

mod catalog;
mod disk;
mod format;
mod gc;
mod manifest;
mod recovery;
mod types;
mod write;

pub use types::*;
pub use uuid::Uuid;
pub use write::PreparedWrite;

use anyhow::{Context, Result, ensure};
use parking_lot::{Mutex, RwLock};
use rocksdb::DB;
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use catalog::{Catalog, Location};
use disk::Disk;

pub struct Volume {
    // Drop the DB before releasing exclusive disk ownership.
    db: DB,
    disk: Disk,
    session: Session,
    // Lock order: maintenance -> retirement -> writer -> catalog -> pins.
    // Appends never need the first two. Maintenance is non-reentrant.
    maintenance: Mutex<()>,
    retirement: Mutex<()>,
    // Creation, rotation and maintenance take the exclusive gate. V3
    // appends to existing independent tails take it shared after their
    // own lane lock. Never acquire a lane while holding the gate.
    writer: RwLock<()>,
    lanes: [Mutex<()>; MAX_WRITERS],
    appending: Mutex<BTreeSet<Allocation>>,
    catalog: RwLock<Catalog>,
    pins: Mutex<BTreeMap<u64, usize>>,
    fenced: AtomicBool,
}

/// On an interrupted mutation, including a panicking input stream, never
/// continue using the old in-memory state as proof of what reached storage.
struct FenceOnFailure<'a>(&'a AtomicBool, bool);
impl Drop for FenceOnFailure<'_> {
    fn drop(&mut self) {
        if self.1 {
            self.0.store(true, Ordering::Release);
        }
    }
}

impl Volume {
    /// Create a new volume in a fresh or empty directory. Never reformats.
    pub fn format(path: impl AsRef<Path>, session: Session) -> Result<Self> {
        Self::create(path.as_ref(), session, false)
    }

    /// Fresh experimental v3 volume with self-committing segment frames.
    pub fn format_log(path: impl AsRef<Path>, session: Session) -> Result<Self> {
        Self::create(path.as_ref(), session, true)
    }

    fn create(path: &Path, session: Session, log: bool) -> Result<Self> {
        session.check()?;
        let mut disk = Disk::acquire(path, session.volume, true)?;
        disk.log = log;
        let db = catalog::database(&disk.root.join("meta"), catalog::Access::Create)?;
        let mut catalog = Catalog::new(session);
        if log {
            catalog.log = Some(Default::default());
        }
        catalog.commit(&db, None)?;
        disk.finish_format()?;
        Ok(Self::mount(disk, db, catalog))
    }

    fn mount(disk: Disk, db: DB, catalog: Catalog) -> Self {
        Self {
            db,
            disk,
            session: catalog.header.session,
            maintenance: Mutex::new(()),
            retirement: Mutex::new(()),
            writer: RwLock::new(()),
            lanes: std::array::from_fn(|_| Mutex::new(())),
            appending: Mutex::new(BTreeSet::new()),
            catalog: RwLock::new(catalog),
            pins: Mutex::new(BTreeMap::new()),
            fenced: AtomicBool::new(false),
        }
    }

    pub fn session(&self) -> Session {
        self.session
    }
    pub fn is_fenced(&self) -> bool {
        self.fenced.load(Ordering::Acquire)
    }

    fn check(&self, session: Session) -> Result<()> {
        ensure!(
            !self.is_fenced(),
            "volume fenced, offline reconciliation required"
        );
        ensure!(session == self.session, "stale session or foreign volume");
        Ok(())
    }

    fn guarded<T>(&self, work: impl FnOnce() -> Result<T>) -> Result<T> {
        self.check(self.session)?;
        let mut guard = FenceOnFailure(&self.fenced, true);
        let result = work()?;
        self.check(self.session)?;
        guard.1 = false;
        Ok(result)
    }

    // Soft admission only. Actual device errors after reservation still
    // fence the volume. Never count a pending unlink as free space.
    fn admit(&self, bytes: u64, gc: bool) -> Result<()> {
        let free = self.guarded(|| self.disk.available())?;
        let reserve = if gc { 0 } else { MAX_SEGMENT };
        ensure!(
            free >= bytes + reserve + KV_HEADROOM,
            "insufficient space for safe admission"
        );
        Ok(())
    }

    // All installations are serialized by writer. Readers see the previous
    // authoritative map until sync succeeds. Never hold the pin lock over I/O.
    fn install(&self, mut next: Catalog) -> Result<()> {
        next.checkpoint_active();
        self.guarded(|| {
            timed!("commit", next.commit(&self.db, Some(&self.catalog.read())))?;
            if self.disk.log {
                self.disk.retain_writers(&next.active);
            }
            timed!("install", *self.catalog.write() = next);
            Ok(())
        })
    }

    pub fn manifest(&self) -> Result<Manifest> {
        self.check(self.session)?;
        let c = self.catalog.read();
        self.check(self.session)?;
        Ok(c.manifest())
    }

    pub fn segments(&self) -> Vec<SegmentInfo> {
        let cat = self.catalog.read();
        let pins = self.pins.lock();
        cat.segments
            .values()
            .map(|s| SegmentInfo {
                id: s.id,
                state: s.state,
                dedicated: s.dedicated,
                slots: s.slots,
                live: s.live,
                live_bytes: s.live_bytes,
                committed_end: s.end,
                pins: pins.get(&s.id).copied().unwrap_or(0),
            })
            .collect()
    }

    pub fn receipt(&self, a: Allocation) -> Result<Receipt> {
        self.check(self.session)?;
        let loc = self
            .catalog
            .read()
            .index
            .get(&a)
            .copied()
            .context("no live allocation")?;
        self.check(self.session)?;
        Ok(Receipt {
            session: self.session,
            content: loc.content,
        })
    }

    pub fn read(&self, proof: Receipt) -> Result<Vec<u8>> {
        self.pin(proof)?.read()
    }

    /// Verify the entire immutable extent before returning a subrange.
    pub fn read_range(&self, proof: Receipt, range: Range<usize>) -> Result<Vec<u8>> {
        ensure!(
            range.start <= range.end && range.end <= proof.content.object.len as usize,
            "invalid range"
        );
        let data = self.read(proof)?;
        if range == (0..data.len()) {
            return Ok(data);
        }
        Ok(data[range].to_vec())
    }

    pub fn pin(&self, proof: Receipt) -> Result<Pinned<'_>> {
        self.check(proof.session)?;
        // A single read guard covers lookup, liveness and pin acquisition.
        // Publication takes the matching write guard, so a stale lookup
        // cannot re-create a pin after the segment becomes obsolete.
        let (loc, key) = {
            let c = timed!("read_guard", self.catalog.read());
            let a = proof.content.object.allocation;
            let loc = timed!("lookup", *c.index.get(&a).context("allocation not live")?);
            ensure!(loc.content == proof.content, "wrong content proof");
            let seg = c.segments.get(&loc.sid).context("missing segment")?;
            ensure!(
                matches!(seg.state, State::Active | State::Closed)
                    && loc.slot < seg.slots
                    && !seg.dead(loc.slot),
                "unreadable position"
            );
            timed!("pin", *self.pins.lock().entry(loc.sid).or_default() += 1);
            (loc, format::PageKey::from(seg))
        };
        let mut pin = Pinned {
            volume: self,
            loc,
            file: None,
        };
        pin.file = Some(self.guarded(|| self.disk.reader(key))?);
        Ok(pin)
    }
}

/// Holds the original file through retirement and compaction. The volume
/// itself cannot be closed while a reader still borrows it.
pub struct Pinned<'a> {
    volume: &'a Volume,
    loc: Location,
    file: Option<Arc<disk::ReadFile>>,
}
impl Pinned<'_> {
    pub fn read(&self) -> Result<Vec<u8>> {
        self.volume.guarded(|| {
            format::read(
                &self.file.as_ref().context("pin closed")?.file,
                self.loc,
                self.volume.disk.log,
            )
        })
    }
}
impl Drop for Pinned<'_> {
    fn drop(&mut self) {
        timed!("release_reader", drop(self.file.take()));
        let mut pins = self.volume.pins.lock();
        let count = pins.get_mut(&self.loc.sid).expect("registered pin");
        *count -= 1;
        if *count == 0 {
            pins.remove(&self.loc.sid);
        }
    }
}
#[cfg(test)]
mod tests;

#[cfg(feature = "bench")]
#[doc(hidden)]
pub mod benchmark;
