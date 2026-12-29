use anyhow::{Context, Result, bail, ensure};
use bincode::Options as _;
use rocksdb::{DB, DBRecoveryMode, IteratorMode, Options, WriteBatch, WriteOptions};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};
use uuid::Uuid;

use crate::types::*;

mod append;
mod gc;
pub(crate) mod log;
pub(crate) use append::AppendEdit;
pub(crate) use gc::GcEdit;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct Segment {
    pub id: u64,
    pub domain: Uuid,
    pub dedicated: bool,
    pub state: State,
    pub end: u64,
    pub slots: u32,
    pub live: u32,
    pub live_bytes: u64,
    pub chain: Hash,
    // Initial chain value, derived only from trusted immutable segment fields.
    // Rebuild on load, independent of both the moving chain and fd eviction.
    #[serde(skip)]
    pub page_hash: Hash,
    // The v3-specific descriptor is encoded alongside S, never inside v2 S.
    #[serde(skip)]
    pub log: Option<log::LogSegment>,
    #[serde(skip)]
    pub dead: Vec<u8>,
}
impl Segment {
    pub fn dead(&self, slot: u32) -> bool {
        self.dead[slot as usize / 8] & (1 << (slot % 8)) != 0
    }

    pub fn invalidate(&mut self, loc: &Location) -> Result<()> {
        ensure!(
            loc.sid == self.id && loc.slot < self.slots && !self.dead(loc.slot),
            "invalid retirement slot"
        );
        self.dead[loc.slot as usize / 8] |= 1 << (loc.slot % 8);
        self.live = self.live.checked_sub(1).context("live count underflow")?;
        self.live_bytes = self
            .live_bytes
            .checked_sub(loc.size as u64)
            .context("live bytes underflow")?;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct Location {
    pub sid: u64,
    pub slot: u32,
    pub offset: u64,
    pub size: u32,
    pub content: Content,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct Job {
    pub sources: Vec<u64>,
    pub target: u64,
    pub output_bytes: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct Header {
    pub session: Session,
    pub high: u64,
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Catalog {
    pub header: Header,
    pub segments: BTreeMap<u64, Segment>,
    // Derived from S on load. Only shared segments can be active.
    pub active: [Option<u64>; MAX_WRITERS],
    pub log: Option<log::Control>,
    // Durable v3 prefixes, keyed by segment ID independently of RAM progress.
    pub anchors: BTreeMap<u64, Segment>,
    pub index: BTreeMap<Allocation, Location>,
    pub pending: BTreeMap<Allocation, (u64, Object)>,
    pub floors: BTreeMap<u32, u64>,
    pub terminal: BTreeMap<Allocation, Terminal>,
    pub job: Option<Job>,
    // An entry is the persistent authorization to remove this exact file.
    pub queue: BTreeSet<u64>,
}

type Rows = BTreeMap<Vec<u8>, Vec<u8>>;

fn seg_key(tag: u8, id: u64) -> Vec<u8> {
    let mut k = vec![tag];
    k.extend(id.to_be_bytes());
    k
}
fn alloc_key(tag: u8, id: Allocation) -> Vec<u8> {
    let mut k = vec![tag];
    k.extend(id.shard.to_be_bytes());
    k.extend(id.issue.to_be_bytes());
    k.extend(id.id.as_bytes());
    k
}

fn codec() -> impl bincode::Options {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_little_endian()
        .with_limit(64 * 1024)
        .reject_trailing_bytes()
}

fn put<T: Serialize>(rows: &mut Rows, k: Vec<u8>, v: &T) -> Result<()> {
    let mut raw = vec![1u8];
    raw.extend(codec().serialize(v)?);
    let sum = Sha256::new().chain_update(&k).chain_update(&raw).finalize();
    raw.extend(sum);
    #[cfg(feature = "bench")]
    crate::benchmark::metrics::row(&k, raw.len(), false);
    ensure!(rows.insert(k, raw).is_none(), "duplicate index key");
    Ok(())
}
// A stable order (deletes, then puts, both in key order) also lets tests
// compare the incremental and full encoders byte for byte.
fn changes<'a>(
    deletes: impl IntoIterator<Item = &'a Vec<u8>>,
    puts: impl IntoIterator<Item = (&'a Vec<u8>, &'a Vec<u8>)>,
) -> WriteBatch {
    let mut batch = WriteBatch::default();
    for k in deletes {
        #[cfg(feature = "bench")]
        crate::benchmark::metrics::row(k, 0, true);
        batch.delete(k);
    }
    for (k, v) in puts {
        #[cfg(feature = "bench")]
        crate::benchmark::metrics::row(k, v.len(), true);
        batch.put(k, v);
    }
    batch
}

fn decode<T: DeserializeOwned>(k: &[u8], raw: &[u8]) -> Result<T> {
    ensure!(
        (33..=65569).contains(&raw.len()) && raw[0] == 1,
        "unknown or short KV value"
    );
    let (body, sum) = raw.split_at(raw.len() - 32);
    let actual: Hash = Sha256::new()
        .chain_update(k)
        .chain_update(body)
        .finalize()
        .into();
    ensure!(actual == sum, "KV checksum mismatch");
    Ok(codec().deserialize(&body[1..])?)
}

pub(crate) enum Access {
    Create,
    Inspect,
    Resume,
}

pub(crate) fn database(path: &Path, access: Access) -> Result<DB> {
    let create = matches!(access, Access::Create);
    let mut options = Options::default();
    options.create_if_missing(create);
    options.set_error_if_exists(create);
    options.set_paranoid_checks(true);
    options.set_wal_recovery_mode(DBRecoveryMode::AbsoluteConsistency);
    options.set_track_and_verify_wals_in_manifest(true);
    #[cfg(feature = "bench")]
    if matches!(access, Access::Resume) && crate::benchmark::metrics::stats_enabled() {
        crate::benchmark::metrics::enable(&mut options);
        let db = DB::open(&options, path)?;
        crate::benchmark::metrics::register(options);
        return Ok(db);
    }
    Ok(match access {
        Access::Inspect => DB::open_for_read_only(&options, path, false)?,
        Access::Create | Access::Resume => DB::open(&options, path)?,
    })
}

impl Catalog {
    pub fn new(session: Session) -> Self {
        Self {
            header: Header { session, high: 0 },
            segments: BTreeMap::new(),
            active: [None; MAX_WRITERS],
            log: None,
            anchors: BTreeMap::new(),
            index: BTreeMap::new(),
            floors: BTreeMap::new(),
            terminal: BTreeMap::new(),
            pending: BTreeMap::new(),
            job: None,
            queue: BTreeSet::new(),
        }
    }
    pub fn manifest(&self) -> Manifest {
        Manifest {
            volume: self.header.session.volume,
            allocations: self.index.iter().map(|(a, l)| (*a, l.content)).collect(),
            floors: self.floors.clone(),
            terminal: self.terminal.clone(),
        }
    }
    pub fn next_id(&self) -> Result<u64> {
        self.header
            .high
            .checked_add(1)
            .context("segment IDs exhausted")
    }
    pub fn obsolete(&mut self, sid: u64) -> Result<()> {
        ensure!(
            !self.index.values().any(|l| l.sid == sid),
            "segment still referenced"
        );
        self.segments
            .get_mut(&sid)
            .context("missing segment")?
            .state = State::Obsolete;
        if let Some(slot) = self.active.iter_mut().find(|s| **s == Some(sid)) {
            *slot = None;
        }
        self.queue.insert(sid);
        Ok(())
    }
    pub fn close(&mut self, sid: u64) -> Result<()> {
        let seg = self.segments.get_mut(&sid).context("unknown segment")?;
        ensure!(seg.state == State::Active, "segment not active");
        let slot = self
            .active
            .iter_mut()
            .find(|s| **s == Some(sid))
            .context("missing active segment")?;
        *slot = None;
        seg.state = State::Closed;
        if seg.live == 0 {
            self.obsolete(sid)?;
        }
        Ok(())
    }
    fn rows(&self) -> Result<Rows> {
        let mut r = Rows::new();
        put(&mut r, b"V".to_vec(), &self.header)?;
        if let Some(control) = &self.log {
            put(&mut r, b"L3".to_vec(), control)?;
        }
        for s in self.segments.values() {
            let stored = self.anchors.get(&s.id).unwrap_or(s);
            ensure!(
                stored.log.is_some() == self.log.is_some(),
                "mixed segment formats"
            );
            log::put_segment(&mut r, stored, true)?;
        }
        if self.log.is_none() {
            for (&a, l) in &self.index {
                put(&mut r, alloc_key(b'A', a), l)?;
            }
        }
        for (&a, t) in &self.terminal {
            put(&mut r, alloc_key(b'T', a), &(a, t))?;
        }
        for (&a, rsv) in &self.pending {
            put(&mut r, alloc_key(b'R', a), rsv)?;
        }
        for (&shard, floor) in &self.floors {
            let mut k = seg_key(b'F', self.header.session.incarnation);
            k.extend(shard.to_be_bytes());
            put(&mut r, k, &(shard, floor))?;
        }
        if let Some(g) = &self.job {
            put(&mut r, seg_key(b'G', g.target), g)?;
        }
        for &id in &self.queue {
            put(&mut r, seg_key(b'Q', id), &id)?;
        }
        Ok(r)
    }

    // Full comparison for non-append transitions and the test oracle.
    fn build_batch(&self, old: Option<&Self>) -> Result<(Rows, WriteBatch)> {
        let before = timed!(
            "old_rows",
            old.map(Self::rows).transpose()?.unwrap_or_default()
        );
        let after = timed!("new_rows", self.rows()?);
        #[cfg(feature = "bench")]
        let _diff = crate::benchmark::metrics::Timer::new("diff");
        let deletes = before.keys().filter(|k| !after.contains_key(*k));
        let puts = after.iter().filter(|(k, v)| before.get(*k) != Some(*v));
        let batch = changes(deletes, puts);
        Ok((before, batch))
    }

    pub fn commit(&self, db: &DB, old: Option<&Self>) -> Result<()> {
        // Keep the old rows alive through the sync, as in the original path.
        let (_before, batch) = self.build_batch(old)?;
        Self::sync_batch(db, batch)
    }

    pub(super) fn sync_batch(db: &DB, batch: WriteBatch) -> Result<()> {
        #[cfg(feature = "bench")]
        crate::benchmark::metrics::batch(&batch);
        let mut write = WriteOptions::default();
        write.disable_wal(false);
        write.set_sync(true);
        fault!(BeforeKv);
        timed!("db_write", db.write_opt(batch, &write))?;
        // A failure here leaves the batch durable but the caller uncertain.
        fault!(AfterKv);
        Ok(())
    }

    pub fn load(db: &DB) -> Result<Self> {
        Self::load_iter(db.iterator(IteratorMode::Start))
    }

    pub fn load_iter(iter: rocksdb::DBIterator<'_>) -> Result<Self> {
        let mut raw = Rows::new();
        for result in iter {
            let (k, v) = result?;
            raw.insert(k.into_vec(), v.into_vec());
        }
        let header: Header = decode(
            b"V",
            raw.get(b"V".as_slice()).context("missing volume header")?,
        )?;
        let mut c = Self::new(header.session);
        c.header = header;
        if let Some(value) = raw.get(b"L3".as_slice()) {
            c.log = Some(decode(b"L3", value)?);
        }
        for (k, v) in &raw {
            match k.first().context("empty key")? {
                b'V' | b'B' => continue,
                b'L' if k == b"L3" => continue,
                b'S' => {
                    let mut s = log::decode_segment(k, v, c.log.is_some())?;
                    s.page_hash = crate::format::page_hash(c.header.session.volume, &s);
                    let bk = seg_key(b'B', s.id);
                    let (slots, bits): (u32, Vec<u8>) =
                        decode(&bk, raw.get(&bk).context("missing bitmap")?)?;
                    ensure!(
                        slots == s.slots
                            && slots <= MAX_SLOTS as u32
                            && bits.len() == MAX_SLOTS / 8,
                        "invalid bitmap"
                    );
                    s.dead = bits;
                    if s.state == State::Active {
                        if c.log.is_some() {
                            c.anchors.insert(s.id, s.clone());
                        }
                        // Lanes are volatile. Recovery closes every discovered
                        // active prefix before the next mount becomes writable.
                        ensure!(!s.dedicated, "dedicated active segment");
                        let slots = if c.log.is_some() { MAX_WRITERS } else { 1 };
                        *c.active[..slots]
                            .iter_mut()
                            .find(|slot| slot.is_none())
                            .context("too many active segments")? = Some(s.id);
                    }
                    c.segments.insert(s.id, s);
                }
                b'A' => {
                    let l: Location = decode(k, v)?;
                    c.index.insert(l.content.object.allocation, l);
                }
                b'R' => {
                    let r: (u64, Object) = decode(k, v)?;
                    c.pending.insert(r.1.allocation, r);
                }
                b'F' => {
                    let (s, f) = decode(k, v)?;
                    c.floors.insert(s, f);
                }
                b'T' => {
                    let (a, t) = decode(k, v)?;
                    c.terminal.insert(a, t);
                }
                b'Q' => {
                    c.queue.insert(decode(k, v)?);
                }
                b'G' => c.job = Some(decode(k, v)?),
                _ => bail!("unknown index key"),
            }
        }
        ensure!(c.rows()? == raw, "invalid or aliased index keys");
        Ok(c)
    }
}
