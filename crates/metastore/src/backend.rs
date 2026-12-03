//! Ordered keys: i + inode id, d + parent id + UTF-8 name, and allocator /
//! Raft metadata. Snapshot records live outside the replicated keyspace.
use crate::tree::Inode;
use open_common::{Error, MetaBackend, ROOT_INODE_ID, Result};
use parking_lot::RwLock;
use rocksdb::{DB, Direction, IteratorMode, WriteBatch, WriteOptions};
use serde::{Serialize, de::DeserializeOwned};
use std::{collections::BTreeMap, io, path::Path, sync::Arc};

pub type Records = BTreeMap<Vec<u8>, Vec<u8>>;
pub fn encode<T: Serialize>(v: &T) -> io::Result<Vec<u8>> {
    bincode::serialize(v).map_err(io::Error::other)
}
pub fn decode<T: DeserializeOwned>(v: &[u8]) -> io::Result<T> {
    bincode::deserialize(v).map_err(io::Error::other)
}
pub trait ReadView {
    fn get(&self, k: &[u8]) -> io::Result<Option<Vec<u8>>>;
    fn scan(&self, start: &[u8], prefix: &[u8], limit: usize) -> io::Result<Records>;
}
pub trait MetaBackendStore: ReadView + Send + Sync {
    fn view(&self) -> Box<dyn ReadView + '_>;
    fn commit(&self, puts: Records, replace: bool) -> io::Result<()>;
}
pub struct MemMetaStore(RwLock<Records>, std::path::PathBuf);
impl MemMetaStore {
    fn open(dir: &Path) -> io::Result<Self> {
        let path = dir.join("meta.snapshot");
        let rows = match std::fs::read(&path) {
            Ok(bytes) => {
                let (_, data): (
                    open_consensus::openraft::SnapshotMeta<
                        u64,
                        open_consensus::openraft::BasicNode,
                    >,
                    Vec<u8>,
                ) = decode(&bytes)?;
                let mut rows: Records = decode(&data)?;
                rows.insert(b"@snapshot".to_vec(), bytes);
                rows
            }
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
}
pub struct RocksDbMetaStore(DB);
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
        self.0.get(k).map_err(io::Error::other)
    }
    fn scan(&self, start: &[u8], prefix: &[u8], limit: usize) -> io::Result<Records> {
        collect_rows(
            self.0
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
        Box::new(self.0.snapshot())
    }
    fn commit(&self, puts: Records, replace: bool) -> io::Result<()> {
        let mut batch = WriteBatch::default();
        if replace {
            for entry in self.0.iterator(IteratorMode::Start) {
                batch.delete(entry.map_err(io::Error::other)?.0);
            }
        }
        for (k, v) in puts {
            batch.put(k, v)
        }
        let mut opt = WriteOptions::default();
        opt.set_sync(true);
        self.0.write_opt(batch, &opt).map_err(io::Error::other)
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
#[derive(Clone)]
pub struct Store {
    pub backend: Arc<dyn MetaBackendStore>,
    pub(crate) hot: Arc<crate::hot::Hot>,
    pub snapshot: Arc<parking_lot::Mutex<()>>,
}
impl Store {
    pub(crate) fn commit(&self, rows: Records, replace: bool) -> io::Result<()> {
        self.hot.begin(&rows, replace);
        let result = self.backend.commit(rows, replace);
        self.hot.end();
        result
    }
    pub fn open(kind: MetaBackend, dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(dir)?;
        let db: Box<dyn MetaBackendStore> = match kind {
            MetaBackend::Memory => Box::new(MemMetaStore::open(dir)?),
            MetaBackend::RocksDb => Box::new(RocksDbMetaStore(
                DB::open_default(dir.join("metadata"))
                    .map_err(|e| Error::Io(io::Error::other(e)))?,
            )),
        };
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
            backend: db.into(),
            hot: Default::default(),
            snapshot: Default::default(),
        })
    }
}
