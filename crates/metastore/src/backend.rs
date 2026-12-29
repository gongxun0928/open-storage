//! Ordered keys: i + inode id, d + parent id + UTF-8 name, and allocator /
//! Raft metadata. Snapshot records live outside the replicated keyspace.
use crate::tree::Inode;
use open_common::{Error, MetaBackend, ROOT_INODE_ID, Result};
use open_consensus::{Faults, Meta};
use parking_lot::RwLock;
use rocksdb::{DB, Direction, IteratorMode, WriteBatch, WriteOptions};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    collections::BTreeMap,
    io::{self, BufReader, Read},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

// All replicated tables use ASCII letter prefixes. Local installation and
// descriptor rows use '@' and never travel with the replicated state.
pub(crate) const REPLICATED_START: &[u8] = b"A";
pub const SNAPSHOT_BATCH_SIZE: usize = 1024;
pub const SNAPSHOT_MAGIC: &[u8; 8] = b"OSMSNP01";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotDescriptor {
    pub meta: Meta,
    pub file_name: String,
    pub file_len: u64,
    pub checksum: u32,
}

pub type Records = BTreeMap<Vec<u8>, Vec<u8>>;
pub fn encode<T: Serialize>(v: &T) -> io::Result<Vec<u8>> {
    bincode::serialize(v).map_err(io::Error::other)
}
pub fn decode<T: DeserializeOwned>(v: &[u8]) -> io::Result<T> {
    bincode::deserialize(v).map_err(io::Error::other)
}
pub trait ReadView {
    fn get(&self, k: &[u8]) -> io::Result<Option<Vec<u8>>>;
    // One positional result per key, including misses. Staged views must
    // continue to see their own writes, so default to their point lookup.
    fn multi_get(&self, keys: &[Vec<u8>]) -> io::Result<Vec<Option<Vec<u8>>>> {
        keys.iter().map(|key| self.get(key)).collect()
    }
    fn scan(&self, start: &[u8], prefix: &[u8], limit: usize) -> io::Result<Records>;
}
pub trait MetaBackendStore: ReadView + Send + Sync {
    fn view(&self) -> Box<dyn ReadView + '_>;
    fn commit(&self, puts: Records, replace: bool) -> io::Result<()>;
    fn apply_batch(&self, puts: Records, deletes: Vec<Vec<u8>>) -> io::Result<()>;
    #[cfg(test)]
    fn written_bytes(&self) -> u64 {
        0
    }
}
pub struct MemMetaStore(RwLock<Records>, PathBuf);
impl MemMetaStore {
    fn open(dir: &Path) -> io::Result<Self> {
        let path = dir.join("meta.snapshot");
        let rows = match std::fs::read(&path) {
            Ok(bytes) => Records::from([(b"@snapshot".to_vec(), bytes)]),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Records::new(),
            Err(e) => return Err(e),
        };
        Ok(Self(rows.into(), path))
    }
}
impl ReadView for parking_lot::RwLockReadGuard<'_, Records> {
    fn get(&self, k: &[u8]) -> io::Result<Option<Vec<u8>>> {
        Ok(Records::get(self, k).cloned())
    }
    fn scan(&self, start: &[u8], prefix: &[u8], limit: usize) -> io::Result<Records> {
        Ok(self
            .range(start.to_vec()..)
            .take_while(|(k, _)| k.starts_with(prefix))
            .take(limit)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }
}
impl ReadView for MemMetaStore {
    fn get(&self, k: &[u8]) -> io::Result<Option<Vec<u8>>> {
        self.0.read().get(k)
    }
    fn scan(&self, start: &[u8], prefix: &[u8], limit: usize) -> io::Result<Records> {
        self.0.read().scan(start, prefix, limit)
    }
}
impl MetaBackendStore for MemMetaStore {
    fn view(&self) -> Box<dyn ReadView + '_> {
        Box::new(self.0.read())
    }
    fn commit(&self, puts: Records, replace: bool) -> io::Result<()> {
        let mut rows = self.0.write();
        if let Some(snapshot) = puts.get(b"@snapshot".as_slice()) {
            use std::io::Write;
            let temp = self.1.with_extension("tmp");
            let mut file = std::fs::File::create(&temp)?;
            file.write_all(snapshot)?;
            file.sync_all()?;
            std::fs::rename(temp, &self.1)?;
            std::fs::File::open(self.1.parent().unwrap())?.sync_all()?;
        }
        if replace {
            *rows = puts
        } else {
            rows.extend(puts)
        }
        Ok(())
    }
    fn apply_batch(&self, puts: Records, deletes: Vec<Vec<u8>>) -> io::Result<()> {
        let mut rows = self.0.write();
        if let Some(snapshot) = puts.get(b"@snapshot".as_slice()) {
            use std::io::Write;
            let temp = self.1.with_extension("tmp");
            let mut file = std::fs::File::create(&temp)?;
            file.write_all(snapshot)?;
            file.sync_all()?;
            std::fs::rename(temp, &self.1)?;
            std::fs::File::open(self.1.parent().unwrap())?.sync_all()?;
        }
        for k in deletes {
            rows.remove(&k);
        }
        rows.extend(puts);
        Ok(())
    }
}
pub struct RocksDbMetaStore {
    db: DB,
    written: AtomicU64,
}
fn collect_rows(iter: rocksdb::DBIterator<'_>, prefix: &[u8], limit: usize) -> io::Result<Records> {
    let mut rows = Records::new();
    for entry in iter.take(limit) {
        let (k, v) = entry.map_err(io::Error::other)?;
        if !k.starts_with(prefix) {
            break;
        }
        rows.insert(k.into_vec(), v.into_vec());
    }
    Ok(rows)
}

impl ReadView for RocksDbMetaStore {
    fn get(&self, k: &[u8]) -> io::Result<Option<Vec<u8>>> {
        self.db.get(k).map_err(io::Error::other)
    }
    fn multi_get(&self, keys: &[Vec<u8>]) -> io::Result<Vec<Option<Vec<u8>>>> {
        self.db
            .multi_get(keys)
            .into_iter()
            .map(|r| r.map_err(io::Error::other))
            .collect()
    }
    fn scan(&self, start: &[u8], prefix: &[u8], limit: usize) -> io::Result<Records> {
        collect_rows(
            self.db
                .iterator(IteratorMode::From(start, Direction::Forward)),
            prefix,
            limit,
        )
    }
}
impl ReadView for rocksdb::Snapshot<'_> {
    fn get(&self, k: &[u8]) -> io::Result<Option<Vec<u8>>> {
        rocksdb::Snapshot::get(self, k).map_err(io::Error::other)
    }
    fn multi_get(&self, keys: &[Vec<u8>]) -> io::Result<Vec<Option<Vec<u8>>>> {
        rocksdb::Snapshot::multi_get(self, keys)
            .into_iter()
            .map(|r| r.map_err(io::Error::other))
            .collect()
    }
    fn scan(&self, start: &[u8], prefix: &[u8], limit: usize) -> io::Result<Records> {
        collect_rows(
            self.iterator(IteratorMode::From(start, Direction::Forward)),
            prefix,
            limit,
        )
    }
}
impl MetaBackendStore for RocksDbMetaStore {
    fn view(&self) -> Box<dyn ReadView + '_> {
        Box::new(self.db.snapshot())
    }
    fn commit(&self, puts: Records, replace: bool) -> io::Result<()> {
        let mut batch = WriteBatch::default();
        let mut bytes = 0u64;
        if replace {
            for entry in self.db.iterator(IteratorMode::Start) {
                let k = entry.map_err(io::Error::other)?.0;
                bytes += k.len() as u64;
                batch.delete(k);
            }
        }
        for (k, v) in puts {
            bytes += (k.len() + v.len()) as u64;
            batch.put(k, v)
        }
        let mut opt = WriteOptions::default();
        opt.set_sync(true);
        self.db.write_opt(batch, &opt).map_err(io::Error::other)?;
        self.written.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }
    fn apply_batch(&self, puts: Records, deletes: Vec<Vec<u8>>) -> io::Result<()> {
        let mut batch = WriteBatch::default();
        let mut bytes = 0u64;
        for k in deletes {
            bytes += k.len() as u64;
            batch.delete(k);
        }
        for (k, v) in puts {
            bytes += (k.len() + v.len()) as u64;
            batch.put(k, v);
        }
        let mut opt = WriteOptions::default();
        opt.set_sync(true);
        self.db.write_opt(batch, &opt).map_err(io::Error::other)?;
        self.written.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }
    #[cfg(test)]
    fn written_bytes(&self) -> u64 {
        self.written.load(Ordering::Relaxed)
    }
}
pub fn inode_key(id: u64) -> [u8; 9] {
    let mut key = [b'i'; 9];
    key[1..].copy_from_slice(&id.to_be_bytes());
    key
}
pub fn child_key(id: u64, name: &str) -> Vec<u8> {
    [b"d".as_slice(), &id.to_be_bytes(), name.as_bytes()].concat()
}
pub fn fetch<T: DeserializeOwned>(db: &dyn ReadView, key: &[u8]) -> io::Result<Option<T>> {
    db.get(key)?.as_deref().map(decode).transpose()
}

pub(crate) struct SnapshotSummary {
    pub last: Option<open_consensus::Id>,
    pub members: open_consensus::Membership,
    pub file_len: u64,
    pub checksum: u32,
}

pub(crate) fn stream_snapshot_batches(
    path: &Path,
    mut on_batch: impl FnMut(Records) -> io::Result<()>,
) -> io::Result<SnapshotSummary> {
    let file = std::fs::File::open(path)?;
    let file_len = file.metadata()?.len();
    let mut reader = BufReader::with_capacity(256 * 1024, file);
    let mut hasher = crc32fast::Hasher::new();
    let read_hashed = |r: &mut BufReader<std::fs::File>,
                       h: &mut crc32fast::Hasher,
                       buf: &mut [u8]|
     -> io::Result<()> {
        r.read_exact(buf)?;
        h.update(buf);
        Ok(())
    };
    let mut magic = [0u8; 8];
    read_hashed(&mut reader, &mut hasher, &mut magic)?;
    if &magic != SNAPSHOT_MAGIC {
        return Err(io::Error::other("invalid snapshot magic"));
    }
    let mut len_buf = [0u8; 4];
    let mut seen_last: Option<open_consensus::Id> = None;
    let mut seen_members: Option<open_consensus::Membership> = None;
    loop {
        read_hashed(&mut reader, &mut hasher, &mut len_buf)?;
        let count = u32::from_be_bytes(len_buf) as usize;
        if count == 0 {
            break;
        }
        if count > SNAPSHOT_BATCH_SIZE {
            return Err(io::Error::other("snapshot batch exceeds limit"));
        }
        let mut batch = Records::new();
        for _ in 0..count {
            read_hashed(&mut reader, &mut hasher, &mut len_buf)?;
            let k_len = u32::from_be_bytes(len_buf) as usize;
            let mut k = vec![0u8; k_len];
            read_hashed(&mut reader, &mut hasher, &mut k)?;
            if k.as_slice() < REPLICATED_START {
                return Err(io::Error::other("local key in replicated snapshot"));
            }
            read_hashed(&mut reader, &mut hasher, &mut len_buf)?;
            let v_len = u32::from_be_bytes(len_buf) as usize;
            let mut v = vec![0u8; v_len];
            read_hashed(&mut reader, &mut hasher, &mut v)?;
            if k.as_slice() == b"last" {
                seen_last = Some(decode(&v)?);
            } else if k.as_slice() == b"members" {
                seen_members = Some(decode(&v)?);
            }
            batch.insert(k, v);
        }
        on_batch(batch)?;
    }
    let computed_crc = hasher.finalize();
    let mut crc_buf = [0u8; 4];
    reader.read_exact(&mut crc_buf)?;
    let expected_crc = u32::from_be_bytes(crc_buf);
    if computed_crc != expected_crc {
        return Err(io::Error::other("snapshot checksum mismatch"));
    }
    let mut extra = [0u8; 1];
    if reader.read(&mut extra)? != 0 {
        return Err(io::Error::other("trailing bytes after snapshot footer"));
    }
    Ok(SnapshotSummary {
        last: seen_last,
        members: seen_members.unwrap_or_default(),
        file_len,
        checksum: computed_crc,
    })
}

pub(crate) fn write_snapshot_records(
    snapshot_dir: &Path,
    file_name: &str,
    mut next_batch: impl FnMut(&[u8]) -> io::Result<Records>,
) -> io::Result<(PathBuf, u64, u32)> {
    use std::io::{BufWriter, Write};
    let final_path = snapshot_dir.join(file_name);
    let tmp_path = final_path.with_extension("tmp");
    let file = std::fs::File::create(&tmp_path)?;
    let mut writer = BufWriter::with_capacity(256 * 1024, file);
    let mut hasher = crc32fast::Hasher::new();
    let mut total_len = 0u64;
    let mut write_hashed = |bytes: &[u8]| -> io::Result<()> {
        writer.write_all(bytes)?;
        hasher.update(bytes);
        total_len += bytes.len() as u64;
        Ok(())
    };
    write_hashed(SNAPSHOT_MAGIC)?;
    let mut start = REPLICATED_START.to_vec();
    loop {
        let batch = next_batch(&start)?;
        if batch.is_empty() {
            break;
        }
        let count = batch.len() as u32;
        write_hashed(&count.to_be_bytes())?;
        let mut last_key = Vec::new();
        for (k, v) in batch {
            write_hashed(&(k.len() as u32).to_be_bytes())?;
            write_hashed(&k)?;
            write_hashed(&(v.len() as u32).to_be_bytes())?;
            write_hashed(&v)?;
            last_key = k;
        }
        if (count as usize) < SNAPSHOT_BATCH_SIZE {
            break;
        }
        start = last_key;
        start.push(0);
    }
    write_hashed(&0u32.to_be_bytes())?;
    let checksum = hasher.finalize();
    writer.write_all(&checksum.to_be_bytes())?;
    total_len += 4;
    let file = writer.into_inner().map_err(|e| e.into_error())?;
    file.sync_all()?;
    Ok((tmp_path, total_len, checksum))
}

pub(crate) fn next_snapshot_file_name(
    snapshot_dir: &Path,
    last_log_id: Option<open_consensus::Id>,
) -> io::Result<String> {
    let index = last_log_id.map_or(0, |id| id.index);
    let mut max_seq = 0u64;
    if snapshot_dir.exists() {
        for entry in std::fs::read_dir(snapshot_dir)? {
            let entry = entry?;
            let name = entry.file_name();
            if let Some(stem) = name.to_str().and_then(|s| s.strip_suffix(".snap"))
                && let Some((_, seq_str)) = stem.rsplit_once('-')
                && let Ok(seq) = seq_str.parse::<u64>()
            {
                max_seq = max_seq.max(seq);
            }
        }
    }
    let next_seq = max_seq + 1;
    Ok(format!("snapshot-{index:020}-{next_seq:010}.snap"))
}

pub(crate) fn apply_snapshot_file_to_backend(
    db: &dyn MetaBackendStore,
    snapshot_dir: &Path,
    desc: &SnapshotDescriptor,
    #[cfg(test)] probe: Option<&crate::tests::snapshot::Probe>,
) -> io::Result<()> {
    let path = snapshot_dir.join(&desc.file_name);
    db.apply_batch(
        Records::from([(b"@installing".to_vec(), encode(desc)?)]),
        Vec::new(),
    )?;
    let mut start = REPLICATED_START.to_vec();
    loop {
        let existing = db.scan(&start, b"", SNAPSHOT_BATCH_SIZE)?;
        if existing.is_empty() {
            break;
        }
        let done = existing.len() < SNAPSHOT_BATCH_SIZE;
        let keys: Vec<Vec<u8>> = existing.into_keys().collect();
        if !done {
            start = keys.last().unwrap().clone();
            start.push(0);
        }
        db.apply_batch(Records::new(), keys)?;
        if done {
            break;
        }
    }
    #[cfg(test)]
    if let Some(p) = probe {
        p.between_batches(0);
    }
    stream_snapshot_batches(&path, |batch| {
        db.apply_batch(batch, Vec::new())?;
        #[cfg(test)]
        if let Some(p) = probe {
            p.between_batches(1);
        }
        Ok(())
    })?;
    db.apply_batch(
        Records::from([(b"@snapshot".to_vec(), encode(desc)?)]),
        vec![b"@installing".to_vec()],
    )?;
    Ok(())
}

pub(crate) fn cleanup_unreferenced_snapshots(
    snapshot_dir: &Path,
    keep_file: Option<&str>,
) -> io::Result<()> {
    if !snapshot_dir.exists() {
        return Ok(());
    }
    for entry in std::fs::read_dir(snapshot_dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if keep_file != Some(name_str) {
            let _ = std::fs::remove_file(entry.path());
        }
    }
    Ok(())
}

// Snapshot installation is separate from the hot cache generation, which
// also changes during unrelated commits. Raft serializes all installers.
#[repr(align(64))]
#[derive(Default)]
pub(crate) struct SnapshotEpoch(AtomicU64);

impl SnapshotEpoch {
    pub fn begin_read(&self) -> Option<u64> {
        let seq = self.0.load(Ordering::Acquire);
        (seq & 1 == 0).then_some(seq)
    }

    pub fn valid(&self, seq: u64) -> bool {
        // Keep all data reads before the trailing sequence check.
        std::sync::atomic::fence(Ordering::Acquire);
        self.0.load(Ordering::Relaxed) == seq
    }
}

// OpenRaft launches snapshot builders independently of its core task.
// Only stop local builds after that core has exited. Installations still
// finish under the same publication lock.
#[derive(Default)]
pub(crate) struct Snapshots {
    pub publish: tokio::sync::Mutex<()>,
    #[cfg(test)]
    pub between_pages: std::sync::OnceLock<Box<dyn Fn() + Send + Sync>>,
    stopping: AtomicBool,
}

impl Snapshots {
    pub async fn stop(&self) {
        self.stopping.store(true, Ordering::Release);
        // Wait for an active builder to drop its view and temporary file.
        drop(self.publish.lock().await);
    }

    pub fn check_running(&self) -> io::Result<()> {
        if self.stopping.load(Ordering::Acquire) {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "snapshot stopped",
            ));
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct Store {
    pub(crate) epoch: Arc<SnapshotEpoch>,
    pub(crate) adding: tokio::sync::watch::Sender<Option<crate::machine::Additions>>,
    pub(crate) build_hints: Arc<crate::native::BuildHints>,
    pub(crate) prepared: Arc<parking_lot::Mutex<Option<crate::machine::PreparedImport>>>,
    #[cfg(test)]
    pub probe: crate::tests::snapshot::Hook,
    #[cfg(test)]
    pub apply_gate: Arc<std::sync::OnceLock<crate::tests::durability::ApplyGate>>,
    pub backend: Arc<dyn MetaBackendStore>,
    pub(crate) hot: Arc<crate::hot::Hot>,
    pub snapshot: Arc<Snapshots>,
    pub(crate) snapshot_dir: PathBuf,
    pub faults: Faults,
    // Keep this after backend. Rust drops fields in declaration order, so the
    // last worker cannot signal completion while it still owns the DB lock.
    pub(crate) worker_guard: Option<tokio::sync::watch::Receiver<()>>,
}
impl Store {
    pub(crate) fn replace_from_snapshot(&self, desc: &SnapshotDescriptor) -> io::Result<()> {
        // Keep the epoch odd even across a failed install and a later retry.
        self.epoch.0.fetch_or(1, Ordering::AcqRel);
        self.hot.begin(&Records::new(), true);
        let result = apply_snapshot_file_to_backend(
            self.backend.as_ref(),
            &self.snapshot_dir,
            desc,
            #[cfg(test)]
            self.probe.get(),
        );
        self.hot.end();
        result?;
        self.epoch.0.fetch_add(1, Ordering::Release);
        Ok(())
    }
    pub(crate) fn commit(&self, rows: Records, replace: bool) -> io::Result<()> {
        self.hot.begin(&rows, replace);
        let result = self.backend.commit(rows, replace);
        self.hot.end();
        result
    }
    pub fn open(kind: MetaBackend, dir: &Path) -> Result<Self> {
        Self::open_with_faults(kind, dir, Faults::default())
    }
    pub fn open_with_faults(kind: MetaBackend, dir: &Path, faults: Faults) -> Result<Self> {
        std::fs::create_dir_all(dir)?;
        let snapshot_dir = dir.join("snapshots");
        std::fs::create_dir_all(&snapshot_dir)?;
        let db: Box<dyn MetaBackendStore> = match kind {
            MetaBackend::Memory => Box::new(MemMetaStore::open(dir)?),
            MetaBackend::RocksDb => Box::new(RocksDbMetaStore {
                db: DB::open_default(dir.join("metadata"))
                    .map_err(|e| Error::Io(io::Error::other(e)))?,
                written: AtomicU64::new(0),
            }),
        };
        if let Some(installing) = fetch::<SnapshotDescriptor>(db.as_ref(), b"@installing")? {
            apply_snapshot_file_to_backend(
                db.as_ref(),
                &snapshot_dir,
                &installing,
                #[cfg(test)]
                None,
            )?;
        } else if let Some(desc) = fetch::<SnapshotDescriptor>(db.as_ref(), b"@snapshot")? {
            let snap_path = snapshot_dir.join(&desc.file_name);
            let summary = stream_snapshot_batches(&snap_path, |batch| {
                if kind == MetaBackend::Memory {
                    db.apply_batch(batch, Vec::new())
                } else {
                    Ok(())
                }
            })?;
            if summary.file_len != desc.file_len
                || summary.checksum != desc.checksum
                || summary.last != desc.meta.last_log_id
                || summary.members != desc.meta.last_membership
            {
                return Err(Error::Io(io::Error::other("corrupted snapshot descriptor")));
            }
        }
        let active_snap = fetch::<SnapshotDescriptor>(db.as_ref(), b"@snapshot")?;
        cleanup_unreferenced_snapshots(
            &snapshot_dir,
            active_snap.as_ref().map(|d| d.file_name.as_str()),
        )?;
        if db.get(b"next")?.is_none() {
            db.commit(
                Records::from([
                    (inode_key(ROOT_INODE_ID).to_vec(), encode(&Inode::root())?),
                    (b"next".to_vec(), encode(&(ROOT_INODE_ID + 1))?),
                ]),
                false,
            )?;
        }
        Ok(Self {
            epoch: Default::default(),
            adding: tokio::sync::watch::Sender::new(None),
            prepared: Default::default(),
            build_hints: Default::default(),
            #[cfg(test)]
            probe: Default::default(),
            #[cfg(test)]
            apply_gate: Default::default(),
            backend: db.into(),
            hot: Default::default(),
            snapshot: Default::default(),
            snapshot_dir,
            faults,
            worker_guard: None,
        })
    }
}
