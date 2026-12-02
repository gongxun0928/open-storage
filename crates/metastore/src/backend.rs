//! Ordered keys: i + inode id, d + parent id + UTF-8 name, and allocator /
//! Raft metadata. Snapshot records live outside the replicated keyspace.
use crate::tree::Inode;
use open_common::{Error, MetaBackend, ROOT_INODE_ID, Result};
use parking_lot::Mutex;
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
pub trait MetaBackendStore: Send + Sync {
    fn get(&self, k: &[u8]) -> io::Result<Option<Vec<u8>>>;
    fn scan(&self, start: &[u8], prefix: &[u8], limit: usize) -> io::Result<Records>;
    fn commit(&mut self, puts: Records, replace: bool) -> io::Result<()>;
}
pub struct MemMetaStore(Records, std::path::PathBuf);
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
        Ok(Self(rows, path))
    }
}
impl MetaBackendStore for MemMetaStore {
    fn get(&self, k: &[u8]) -> io::Result<Option<Vec<u8>>> {
        Ok(self.0.get(k).cloned())
    }
    fn scan(&self, start: &[u8], prefix: &[u8], limit: usize) -> io::Result<Records> {
        Ok(self
            .0
            .range(start.to_vec()..)
            .take_while(|(k, _)| k.starts_with(prefix))
            .take(limit)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }
    fn commit(&mut self, puts: Records, replace: bool) -> io::Result<()> {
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
            self.0 = puts
        } else {
            self.0.extend(puts)
        }
        Ok(())
    }
}
pub struct RocksDbMetaStore(DB);
impl MetaBackendStore for RocksDbMetaStore {
    fn get(&self, k: &[u8]) -> io::Result<Option<Vec<u8>>> {
        self.0.get(k).map_err(io::Error::other)
    }
    fn scan(&self, start: &[u8], prefix: &[u8], limit: usize) -> io::Result<Records> {
        let mut rows = Records::new();
        for entry in self
            .0
            .iterator(IteratorMode::From(start, Direction::Forward))
            .take(limit)
        {
            let (k, v) = entry.map_err(io::Error::other)?;
            if !k.starts_with(prefix) {
                break;
            }
            rows.insert(k.into_vec(), v.into_vec());
        }
        Ok(rows)
    }
    fn commit(&mut self, puts: Records, replace: bool) -> io::Result<()> {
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
pub fn inode_key(id: u64) -> Vec<u8> {
    [b"i".as_slice(), &id.to_be_bytes()].concat()
}
pub fn child_key(id: u64, name: &str) -> Vec<u8> {
    [b"d".as_slice(), &id.to_be_bytes(), name.as_bytes()].concat()
}
pub fn fetch<T: DeserializeOwned>(db: &dyn MetaBackendStore, key: &[u8]) -> io::Result<Option<T>> {
    db.get(key)?.as_deref().map(decode).transpose()
}
#[derive(Clone)]
pub struct Store(pub Arc<Mutex<Box<dyn MetaBackendStore>>>);
impl Store {
    pub fn open(kind: MetaBackend, dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(dir)?;
        let mut db: Box<dyn MetaBackendStore> = match kind {
            MetaBackend::Memory => Box::new(MemMetaStore::open(dir)?),
            MetaBackend::RocksDb => Box::new(RocksDbMetaStore(
                DB::open_default(dir.join("metadata"))
                    .map_err(|e| Error::Io(io::Error::other(e)))?,
            )),
        };
        if db.get(b"next")?.is_none() {
            db.commit(
                Records::from([
                    (inode_key(ROOT_INODE_ID), encode(&Inode::root())?),
                    (b"next".to_vec(), encode(&(ROOT_INODE_ID + 1))?),
                ]),
                false,
            )?;
        }
        Ok(Self(Arc::new(Mutex::new(db))))
    }
}
