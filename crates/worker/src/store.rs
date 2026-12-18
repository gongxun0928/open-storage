use async_trait::async_trait;
use bytes::Bytes;
use foyer::{
    BlockEngineConfig, Code, DeviceBuilder, FsDeviceBuilder, HybridCache, HybridCacheBuilder,
    HybridCachePolicy,
};
use open_common::{BlockKey, DiskConfig, DiskId, Error, Result, pick_disk as select_disk};
use open_fetch::{CacheKey, LocalBlockStore};
use open_proto::rpc::pb::master::v1::{DiskInfo, DiskStatus};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    hash::{BuildHasherDefault, Hash, Hasher},
    io::{Read, Write},
    path::Path,
};
use uuid::Uuid;
use xxhash_rust::xxh3::Xxh3;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
struct Key(CacheKey);
const LAYOUT_VERSION: u32 = 1;
const KEY_LEN: usize = BlockKey::ENCODED_LEN + 32;
impl Hash for Key {
    fn hash<H: Hasher>(&self, h: &mut H) {
        h.write(&self.0.block.to_be_bytes());
        h.write(&self.0.content_id);
    }
}
impl Code for Key {
    fn encode(&self, out: &mut impl Write) -> std::result::Result<(), foyer::Error> {
        out.write_all(&self.0.block.to_be_bytes())
            .and_then(|_| out.write_all(&self.0.content_id))
            .map_err(foyer::Error::io_error)
    }
    fn decode(input: &mut impl Read) -> std::result::Result<Self, foyer::Error> {
        let mut buf = [0; BlockKey::ENCODED_LEN];
        let mut content_id = [0; 32];
        input.read_exact(&mut buf).map_err(foyer::Error::io_error)?;
        input
            .read_exact(&mut content_id)
            .map_err(foyer::Error::io_error)?;
        Ok(Self(CacheKey {
            block: BlockKey::from_be_bytes(buf),
            content_id,
        }))
    }
    fn estimated_size(&self) -> usize {
        KEY_LEN
    }
}

// The length of the value is already stored by foyer's record envelope.
#[derive(Debug)]
struct Value(Bytes);
impl Code for Value {
    fn encode(&self, out: &mut impl Write) -> std::result::Result<(), foyer::Error> {
        out.write_all(&self.0).map_err(foyer::Error::io_error)
    }
    fn decode(input: &mut impl Read) -> std::result::Result<Self, foyer::Error> {
        let mut data = Vec::new();
        input
            .read_to_end(&mut data)
            .map_err(foyer::Error::io_error)?;
        Ok(Self(data.into()))
    }
    fn estimated_size(&self) -> usize {
        self.0.len()
    }
}

#[derive(Serialize, Deserialize)]
struct Meta {
    disk_id: Uuid,
    layout_version: u32,
    key_bytes: usize,
}

impl Meta {
    fn decode(bytes: &[u8]) -> Result<Self> {
        let meta: Self = serde_json::from_slice(bytes).map_err(|e| {
            if e.is_data() {
                Error::Unsupported(format!("invalid disk.meta: {e}"))
            } else {
                Error::InvalidArgument(e.to_string())
            }
        })?;
        if meta.layout_version != LAYOUT_VERSION || meta.key_bytes != KEY_LEN {
            return Err(Error::Unsupported("unexpected cache format".into()));
        }
        Ok(meta)
    }
}

fn identity(path: &Path) -> Result<(DiskId, File)> {
    fs::create_dir_all(path)?;
    let dir = File::open(path)?;
    dir.try_lock().map_err(|e| Error::Io(e.into()))?;
    let path_meta = path.join("disk.meta");
    let meta = match fs::read(&path_meta) {
        Ok(bytes) => Meta::decode(&bytes)?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let meta = Meta {
                disk_id: Uuid::new_v4(),
                layout_version: LAYOUT_VERSION,
                key_bytes: KEY_LEN,
            };
            let tmp = path.join("disk.meta.tmp");
            let mut file = File::create(&tmp)?;
            serde_json::to_writer(&mut file, &meta).map_err(std::io::Error::other)?;
            file.sync_all()?;
            fs::rename(tmp, path_meta)?;
            dir.sync_all()?;
            meta
        }
        Err(e) => return Err(e.into()),
    };
    Ok((*meta.disk_id.as_bytes(), dir))
}

type Cache = HybridCache<Key, Value, BuildHasherDefault<Xxh3>>;
struct Disk {
    id: DiskId,
    config: DiskConfig,
    cache: Cache,
    error: RwLock<String>,
    _lock: File,
}
pub struct ShardedFoyerStore {
    disks: Vec<Disk>,
    unavailable: Vec<DiskStatus>,
}

fn region_size(capacity: usize, required: u32) -> Result<usize> {
    open_common::validate_block_size(required)?;
    let supported = open_common::config::max_cache_block_size(capacity as u64);
    if supported < required {
        return Err(Error::InvalidArgument(format!(
            "cache capacity {capacity} cannot hold four regions for {required}-byte blocks"
        )));
    }
    Ok(supported as usize + 2 * open_common::config::CACHE_PAGE as usize)
}

// FsDevice numbers its partition files consecutively. After region growth,
// files above the new partition count would otherwise keep consuming disk
// space outside the capacity accounted by Foyer. The caller holds disk.meta's
// directory lock and has already opened and recovered the active partitions.
fn remove_unused_partitions(directory: &Path, count: usize) -> std::io::Result<()> {
    const PREFIX: &str = "foyer-storage-direct-fs-";
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(digits) = name.to_str().and_then(|name| name.strip_prefix(PREFIX)) else {
            continue;
        };
        if let Ok(id) = digits.parse::<usize>()
            && id >= count
            && digits == format!("{id:08}")
            && entry.file_type()?.is_file()
        {
            fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

impl Disk {
    async fn open(config: &DiskConfig, capacity: usize, block_size: usize) -> Result<Self> {
        let (id, lock) = identity(&config.path)?;
        let buffer_pool_size = (block_size * 2).min(capacity / 4).max(block_size);
        let directory = config.path.join("cache");
        let device = FsDeviceBuilder::new(&directory)
            .with_capacity(capacity)
            .build()
            .map_err(cache_error)?;
        let cache = HybridCacheBuilder::new()
            .with_policy(HybridCachePolicy::WriteOnInsertion)
            .memory((capacity / 8).clamp(65536, 256 << 20))
            .with_hash_builder(BuildHasherDefault::default())
            .with_weighter(|_: &Key, v: &Value| v.0.len() + KEY_LEN)
            .storage()
            .with_engine_config(
                BlockEngineConfig::new(device)
                    .with_blob_index_size(open_common::config::CACHE_PAGE as usize)
                    .with_block_size(block_size)
                    .with_buffer_pool_size(buffer_pool_size)
                    .with_submit_queue_size_threshold(256 << 20)
                    .with_tombstone_log(true),
            )
            .build()
            .await
            .map_err(cache_error)?;
        if let Err(error) =
            remove_unused_partitions(&directory, cache.storage().device().partitions())
        {
            cache.close().await.map_err(cache_error)?;
            return Err(error.into());
        }
        Ok(Self {
            id,
            config: config.clone(),
            cache,
            error: RwLock::default(),
            _lock: lock,
        })
    }
}

fn cache_error(e: foyer::Error) -> Error {
    Error::Io(std::io::Error::other(e))
}

impl ShardedFoyerStore {
    pub async fn open(configs: &[DiskConfig]) -> Result<Self> {
        Self::open_for_blocks(configs, open_common::DEFAULT_BLOCK_SIZE).await
    }

    pub(crate) async fn open_for_blocks(configs: &[DiskConfig], required: u32) -> Result<Self> {
        let mut disks = Vec::new();
        let mut unavailable = Vec::new();
        for config in configs {
            let capacity = usize::try_from(config.capacity_bytes)
                .map_err(|e| Error::InvalidArgument(e.to_string()))?;
            let region = region_size(capacity, required)?;
            match Disk::open(config, capacity, region).await {
                Ok(disk) if disks.iter().any(|d: &Disk| d.id == disk.id) => {
                    return Err(Error::InvalidArgument("duplicate disk identity".into()));
                }
                Ok(disk) => disks.push(disk),
                Err(e @ Error::Unsupported(_)) => return Err(e),
                Err(e) => {
                    tracing::warn!(path=?config.path,error=%e,"cache disk unavailable");
                    unavailable.push(DiskStatus {
                        error: format!("{}: {e}", config.path.display()),
                        ..Default::default()
                    });
                }
            }
        }
        Ok(Self { disks, unavailable })
    }

    fn route(&self, key: &CacheKey) -> Option<&Disk> {
        let healthy = self
            .disks
            .iter()
            .filter(|d| d.error.read().is_empty())
            .map(|d| d.id)
            .collect::<Vec<_>>();
        let id = select_disk(&healthy, &key.block)?;
        self.disks.iter().find(|d| d.id == id)
    }
    pub(crate) fn info(&self) -> Vec<DiskInfo> {
        self.disks
            .iter()
            .map(|d| DiskInfo {
                disk_id: d.id.to_vec(),
                path: d.config.path.display().to_string(),
                capacity_bytes: d.config.capacity_bytes,
            })
            .collect()
    }
    /// A disk can disappear while every hot key is still in memory. Probe its
    /// persistent identity on heartbeat so those hits cannot hide a lost mount.
    pub(crate) async fn check_health(&self) {
        for disk in &self.disks {
            if !disk.error.read().is_empty() {
                continue;
            }
            let probe = tokio::fs::read(disk.config.path.join("disk.meta"))
                .await
                .and_then(|data| Meta::decode(&data).map_err(std::io::Error::other));
            let reason = match probe {
                Ok(meta) if meta.disk_id.as_bytes() == &disk.id => continue,
                Ok(_) => "cache disk identity changed".to_owned(),
                Err(error) => error.to_string(),
            };
            tracing::warn!(path=?disk.config.path, %reason, "cache disk offline");
            *disk.error.write() = reason;
        }
    }

    pub fn status(&self) -> Vec<DiskStatus> {
        self.disks
            .iter()
            .map(|d| DiskStatus {
                disk_id: d.id.to_vec(),
                used_bytes: d.cache.storage().device().allocated() as u64,
                error: d.error.read().clone(),
            })
            .chain(self.unavailable.iter().cloned())
            .collect()
    }
    pub fn healthy_capacity_and_allocated(&self) -> (u64, u64) {
        let mut capacity = 0u64;
        let mut allocated = 0u64;
        for d in &self.disks {
            if d.error.read().is_empty() {
                capacity += d.config.capacity_bytes;
                allocated += d.cache.storage().device().allocated() as u64;
            }
        }
        (capacity, allocated)
    }
    pub async fn close(&self) -> Result<()> {
        let mut result = Ok(());
        for d in &self.disks {
            if let Err(e) = d.cache.close().await {
                result = Err(cache_error(e));
            }
        }
        result
    }
}
#[async_trait]
impl LocalBlockStore for ShardedFoyerStore {
    async fn get(&self, key: &CacheKey) -> Result<Option<Bytes>> {
        let Some(d) = self.route(key) else {
            return Ok(None);
        };
        match d.cache.get(&Key(*key)).await {
            Ok(entry) => Ok(entry.map(|e| e.value().0.clone())),
            Err(e) => {
                *d.error.write() = e.to_string();
                Ok(None)
            }
        }
    }
    async fn put(&self, key: CacheKey, data: Bytes) -> Result<()> {
        let d = self
            .route(&key)
            .ok_or_else(|| Error::Io(std::io::Error::other("no healthy cache disk")))?;
        let key = Key(key);
        d.cache.insert(key, Value(data));
        // Foyer enqueues writes, and may decline an entry under pressure.
        // Report that to the fetch engine after the write queue drains.
        let storage = d.cache.storage();
        storage.wait().await;
        if !storage.may_contains(&key) {
            d.cache.remove(&key);
            return Err(Error::Io(std::io::Error::other(
                "block was not admitted to disk cache",
            )));
        }
        Ok(())
    }
    async fn remove(&self, key: &CacheKey) -> Result<()> {
        if let Some(d) = self.route(key) {
            d.cache.remove(&Key(*key));
        }
        Ok(())
    }
    async fn contains(&self, key: &CacheKey) -> bool {
        self.route(key)
            .is_some_and(|d| d.cache.contains(&Key(*key)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_open_v1_disks_with_complete_cache_keys() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("disk.meta");
        let (_, lock) = identity(dir.path()).unwrap();
        drop(lock);
        let meta = Meta::decode(&fs::read(&path).unwrap()).unwrap();
        assert_eq!((meta.layout_version, meta.key_bytes), (1, 52));
        let config = DiskConfig {
            path: dir.path().into(),
            capacity_bytes: 32 << 20,
        };
        let mut incomplete = serde_json::to_value(&meta).unwrap();
        incomplete.as_object_mut().unwrap().remove("key_bytes");
        for invalid in [
            serde_json::to_vec(&incomplete).unwrap(),
            serde_json::to_vec(&Meta {
                key_bytes: BlockKey::ENCODED_LEN,
                ..meta
            })
            .unwrap(),
            serde_json::to_vec(&Meta {
                layout_version: 99,
                ..meta
            })
            .unwrap(),
        ] {
            fs::write(&path, &invalid).unwrap();
            assert!(matches!(
                ShardedFoyerStore::open(std::slice::from_ref(&config)).await,
                Err(Error::Unsupported(_))
            ));
            assert_eq!(fs::read(&path).unwrap(), invalid);
            assert!(!dir.path().join("cache").exists());
        }
    }

    #[tokio::test]
    async fn reused_address_survives_reopen_and_targeted_free() {
        let dir = tempfile::tempdir().unwrap();
        let configs = [DiskConfig {
            path: dir.path().into(),
            capacity_bytes: 32 << 20,
        }];
        let old = CacheKey {
            block: BlockKey::new(2, 2, 0),
            content_id: [1; 32],
        };
        let new = CacheKey {
            content_id: [2; 32],
            ..old
        };
        let store = ShardedFoyerStore::open(&configs).await.unwrap();
        store.put(old, Bytes::from_static(b"old")).await.unwrap();
        assert_eq!(store.get(&new).await.unwrap(), None);
        store.put(new, Bytes::from_static(b"new")).await.unwrap();
        store.close().await.unwrap();
        drop(store);
        let store = ShardedFoyerStore::open(&configs).await.unwrap();
        assert_eq!(store.get(&old).await.unwrap().unwrap(), "old");
        assert_eq!(store.get(&new).await.unwrap().unwrap(), "new");
        store.remove(&old).await.unwrap();
        assert_eq!(store.get(&old).await.unwrap(), None);
        assert_eq!(store.get(&new).await.unwrap().unwrap(), "new");
        store.close().await.unwrap();
    }

    #[tokio::test]
    async fn complete_block_survives_disk_reopen() {
        for (capacity_bytes, block_size) in [(32 << 20, 2 << 20), (512 << 20, 64 << 20)] {
            let root = tempfile::tempdir().unwrap();
            let configs = [DiskConfig {
                path: root.path().into(),
                capacity_bytes,
            }];
            let key = CacheKey {
                block: BlockKey::new(2, 1, 0),
                content_id: [5; 32],
            };
            let data = Bytes::from(vec![17; block_size as usize]);
            let store = ShardedFoyerStore::open_for_blocks(&configs, block_size)
                .await
                .unwrap();
            store.put(key, data.clone()).await.unwrap();
            store.close().await.unwrap();
            drop(store);
            let store = ShardedFoyerStore::open_for_blocks(&configs, block_size)
                .await
                .unwrap();
            assert_eq!(store.get(&key).await.unwrap().unwrap(), data);
            store.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn larger_regions_reclaim_obsolete_cache_partitions() {
        let root = tempfile::tempdir().unwrap();
        let config = DiskConfig {
            path: root.path().into(),
            capacity_bytes: 32 << 20,
        };
        let old = Disk::open(&config, 32 << 20, 2 << 20).await.unwrap();
        let old_count = old.cache.storage().device().partitions();
        old.cache.close().await.unwrap();
        drop(old);
        let extra = root.path().join("cache/keep");
        fs::write(&extra, b"keep").unwrap();
        let store = ShardedFoyerStore::open(&[config]).await.unwrap();
        let count = store.disks[0].cache.storage().device().partitions();
        assert!(count < old_count);
        assert_eq!(
            fs::read_dir(root.path().join("cache")).unwrap().count(),
            count + 1
        );
        assert_eq!(fs::read(extra).unwrap(), b"keep");
        store.close().await.unwrap();
    }

    #[tokio::test]
    async fn too_small_for_configured_block_fails_before_opening_disk() {
        let dir = tempfile::tempdir().unwrap();
        let config = DiskConfig {
            path: dir.path().join("cache"),
            capacity_bytes: 32 << 20,
        };
        assert!(matches!(
            ShardedFoyerStore::open_for_blocks(std::slice::from_ref(&config), 64 << 20).await,
            Err(Error::InvalidArgument(_))
        ));
        assert!(!config.path.exists());
    }

    #[tokio::test]
    async fn offline_disk_leaves_routing_set() {
        let root = tempfile::tempdir().unwrap();
        let configs: Vec<_> = (0..2)
            .map(|i| DiskConfig {
                path: root.path().join(i.to_string()),
                capacity_bytes: 32 << 20,
            })
            .collect();
        let store = ShardedFoyerStore::open(&configs).await.unwrap();
        let key = CacheKey {
            block: BlockKey::new(1, 1, 0),
            content_id: [5; 32],
        };
        let original = store.route(&key).unwrap();
        fs::rename(
            original.config.path.join("disk.meta"),
            original.config.path.join("detached.meta"),
        )
        .unwrap();
        store.check_health().await;
        assert_ne!(original.id, store.route(&key).unwrap().id);
        assert_eq!(
            store
                .status()
                .iter()
                .filter(|s| !s.error.is_empty())
                .count(),
            1
        );
        store.put(key, Bytes::from_static(b"abc")).await.unwrap();
        assert_eq!(store.get(&key).await.unwrap().unwrap(), &b"abc"[..]);
        store.close().await.unwrap();
    }

    #[tokio::test]
    async fn reordered_and_missing_disks_recover_exact_blocks() {
        let root = tempfile::tempdir().unwrap();
        let mut configs: Vec<_> = (0..3)
            .map(|i| DiskConfig {
                path: root.path().join(i.to_string()),
                capacity_bytes: 32 << 20,
            })
            .collect();
        let store = ShardedFoyerStore::open(&configs).await.unwrap();
        assert_eq!(store.disks.len(), 3, "{:?}", store.status());
        let mut blocks = Vec::new();
        for i in 0..96 {
            let key = CacheKey {
                block: BlockKey::new(i, 7, 1),
                content_id: [5; 32],
            };
            let bytes = Bytes::from(vec![i as u8; if i % 2 == 0 { 1 } else { 4133 }]);
            blocks.push((key, bytes.clone(), store.route(&key).unwrap().id));
            store.put(key, bytes).await.unwrap();
        }
        store.close().await.unwrap();
        drop(store);
        configs.reverse();
        let store = ShardedFoyerStore::open(&configs).await.unwrap();
        for (key, value, disk) in &blocks {
            assert_eq!(store.route(key).unwrap().id, *disk);
            assert_eq!(
                store.get(key).await.unwrap().as_ref(),
                Some(value),
                "key {key:?}"
            );
        }
        let removed = store.disks[0].id;
        store.close().await.unwrap();
        drop(store);
        configs.remove(0);
        let store = ShardedFoyerStore::open(&configs).await.unwrap();
        for (key, value, disk) in blocks.into_iter().filter(|(_, _, disk)| *disk != removed) {
            assert_eq!(store.route(&key).unwrap().id, disk);
            assert_eq!(store.get(&key).await.unwrap(), Some(value));
        }
        store.close().await.unwrap();
    }
}
