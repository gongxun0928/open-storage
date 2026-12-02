//! Contracts shared by foreground readers, the readahead queue and background jobs.
mod engine;
pub use engine::{FetchQos, FetchStats, P0FetchEngine, UfsSource};

use async_trait::async_trait;
use bytes::Bytes;
use open_common::{BlockKey, MountId, MountRev, Result};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FetchBlockMeta {
    pub key: BlockKey,
    pub mount_id: MountId,
    pub mount_rev: MountRev,
    pub ufs_rel_path: String,
    pub etag: String,
    pub file_size: u64,
    pub block_size: u32,
}

impl FetchBlockMeta {
    pub fn expected_block_len(&self) -> Result<u32> {
        self.logical_len()
    }

    pub fn logical_len(&self) -> Result<u32> {
        open_common::block_len(self.file_size, self.block_size, self.key.block_idx)
    }
}

#[async_trait]
pub trait LocalBlockStore: Send + Sync {
    async fn get(&self, key: &BlockKey) -> Result<Option<Bytes>>;
    async fn put(&self, key: BlockKey, data: Bytes) -> Result<()>;
    async fn remove(&self, key: &BlockKey) -> Result<()>;
    /// Advisory only. Call get to verify a hit.
    async fn contains(&self, key: &BlockKey) -> bool;
}
#[async_trait]
pub trait PeerBlockReader: Send + Sync {
    /// Read only committed local data on the peer using FLAG_LOCAL_ONLY.
    async fn read_from_peer(&self, peer_addr: &str, meta: &FetchBlockMeta)
    -> Result<Option<Bytes>>;
}
#[async_trait]
pub trait FetchSource: Send + Sync {
    /// Resolve the object size for version-1 wire requests, which omit it.
    async fn file_size(&self, _meta: &FetchBlockMeta) -> Result<u64> {
        Err(open_common::Error::Unsupported(
            "source lacks object metadata".into(),
        ))
    }
    async fn fetch(&self, meta: &FetchBlockMeta) -> Result<Bytes>;
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum FetchPriority {
    Foreground,
    Readahead,
    Background,
}
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub enum FetchPolicy {
    LocalOnly,
    UfsOnly,
    PeerThenUfs { peer_addr: String },
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FetchRequest {
    pub meta: FetchBlockMeta,
    pub priority: FetchPriority,
    pub policy: FetchPolicy,
}
#[async_trait]
pub trait FetchEngine: Send + Sync {
    /// LocalOnly returns Error::NotFound immediately on a local miss, including an in-flight fetch.
    async fn fetch(&self, request: FetchRequest) -> Result<Option<Bytes>>;
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn tail_and_empty_file() {
        let mut meta = FetchBlockMeta {
            key: BlockKey::new(1, 2, 1),
            mount_id: 3,
            mount_rev: 4,
            ufs_rel_path: "a".into(),
            etag: "v2".into(),
            file_size: 65537,
            block_size: 65536,
        };
        assert_eq!(meta.logical_len().unwrap(), 1);
        meta.file_size = 0;
        assert!(meta.logical_len().is_err());
    }
}
