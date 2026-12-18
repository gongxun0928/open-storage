//! Contracts shared by foreground readers, the readahead queue and background jobs.
mod engine;
mod identity;
pub use engine::{FetchQos, FetchStats, P0FetchEngine, UfsSource};
pub use identity::{CacheKey, FetchBlockMeta, SourceId};

use async_trait::async_trait;
use bytes::Bytes;
use open_common::Result;

#[async_trait]
pub trait LocalBlockStore: Send + Sync {
    async fn get(&self, key: &CacheKey) -> Result<Option<Bytes>>;
    async fn put(&self, key: CacheKey, data: Bytes) -> Result<()>;
    async fn remove(&self, key: &CacheKey) -> Result<()>;
    /// Advisory only. Call get to verify a hit.
    async fn contains(&self, key: &CacheKey) -> bool;
}
#[async_trait]
pub trait PeerBlockReader: Send + Sync {
    /// Read only committed local data on the peer using FLAG_LOCAL_ONLY.
    async fn read_from_peer(&self, peer_addr: &str, meta: &FetchBlockMeta)
    -> Result<Option<Bytes>>;
}
#[async_trait]
pub trait FetchSource: Send + Sync {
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
