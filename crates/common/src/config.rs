//! Base configuration of every role. Fields that have a sensible default can
//! be left out of a config file.

use std::{collections::BTreeMap, fmt, net::SocketAddr, path::PathBuf};

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::types::{DEFAULT_SLOT_COUNT, validate_block_size};

/// How a Worker or a MetaStore authenticates against a mounted bucket.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum UfsCredentials {
    /// Public bucket.
    Anonymous,
    AccessKey {
        access_key_id: String,
        secret_access_key: String,
    },
    /// Opaque reference resolved by the credential provider; the secret
    /// itself never enters the cluster.
    Reference(String),
}

impl fmt::Debug for UfsCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Anonymous => f.write_str("Anonymous"),
            Self::AccessKey { access_key_id, .. } => f
                .debug_struct("AccessKey")
                .field("access_key_id", access_key_id)
                .field("secret_access_key", &"***")
                .finish(),
            Self::Reference(reference) => f.debug_tuple("Reference").field(reference).finish(),
        }
    }
}

/// One mounted object-store location.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MountConfig {
    /// For example `https://s3.us-west-2.amazonaws.com`.
    pub endpoint: String,
    /// Signing region, for example `us-west-2`.
    pub region: String,
    pub bucket: String,
    /// Key prefix every `ufs_rel_path` is relative to; may be empty.
    pub prefix: String,
    pub credentials: UfsCredentials,
    /// Default block size of files imported under this mount.
    pub block_size: u32,
}

impl MountConfig {
    pub fn validate(&self) -> Result<()> {
        if self.endpoint.is_empty() || self.region.is_empty() || self.bucket.is_empty() {
            return Err(Error::InvalidArgument(
                "mount endpoint, region and bucket must not be empty".into(),
            ));
        }
        validate_block_size(self.block_size)
    }
}

/// Shared secret provisioned only to Master, Worker and MetaStore processes.
#[derive(Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct InternalToken(pub String);

impl fmt::Debug for InternalToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[redacted]")
    }
}

/// Raft group membership of a Master or a MetaStore node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftConfig {
    /// Id of this node; one of the keys of `peers`.
    pub node_id: u64,
    /// Every voter: node id → Raft address.
    pub peers: BTreeMap<u64, SocketAddr>,
}

/// Persistence of the directory tree and inode metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MetaBackend {
    /// Production default.
    #[default]
    RocksDb,
    /// In-memory reference implementation, lost on restart.
    Memory,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct MasterConfig {
    /// Optional HTTP job management listener, separate from gRPC and Raft.
    pub http_addr: Option<SocketAddr>,
    /// Dedicated bearer token, required outside loopback.
    pub http_token: InternalToken,
    /// Mount names exposed to the HTTP API. Empty permits all mounts.
    pub http_mounts: Vec<String>,
    pub internal_token: InternalToken,
    /// Control-plane gRPC address to listen on.
    pub listen_addr: SocketAddr,
    pub raft: RaftConfig,
    /// Directory for WAL segments and snapshots.
    pub data_dir: PathBuf,
    /// Number of virtual slots.
    pub slot_count: u32,
    /// Cache copies per slot, primary included.
    pub replication_factor: usize,
    /// A worker leaves the cluster view after missing heartbeats for this long.
    pub worker_timeout_ms: u64,
    /// One entry per MetaStore shard. Each entry lists comma-separated gRPC replica URLs.
    pub metastore_addrs: Vec<String>,
}

impl Default for MasterConfig {
    fn default() -> Self {
        Self {
            http_addr: None,
            http_token: Default::default(),
            http_mounts: Vec::new(),
            internal_token: Default::default(),
            listen_addr: SocketAddr::from(([0, 0, 0, 0], 9000)),
            raft: RaftConfig {
                node_id: 1,
                peers: BTreeMap::from([(1, SocketAddr::from(([127, 0, 0, 1], 9001)))]),
            },
            data_dir: PathBuf::from("data/master"),
            slot_count: DEFAULT_SLOT_COUNT,
            replication_factor: 1,
            worker_timeout_ms: 30_000,
            metastore_addrs: vec!["http://127.0.0.1:9100".into()],
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct MetaStoreConfig {
    pub internal_token: InternalToken,
    /// `MetaService` gRPC address to listen on.
    pub listen_addr: SocketAddr,
    pub raft: RaftConfig,
    /// Directory for WAL segments, snapshots and the metadata store.
    pub data_dir: PathBuf,
    pub backend: MetaBackend,
    /// Accounted bytes across all positive inode cache shards. Zero disables caching.
    pub inode_cache_bytes: u64,
    /// Accounted bytes across all positive directory-entry cache shards.
    pub dentry_cache_bytes: u64,
    /// Master gRPC address to sync the mount table from.
    pub master_addr: String,
}

impl Default for MetaStoreConfig {
    fn default() -> Self {
        Self {
            internal_token: Default::default(),
            listen_addr: SocketAddr::from(([0, 0, 0, 0], 9100)),
            raft: RaftConfig {
                node_id: 1,
                peers: BTreeMap::from([(1, SocketAddr::from(([127, 0, 0, 1], 9101)))]),
            },
            data_dir: PathBuf::from("data/metastore"),
            backend: MetaBackend::RocksDb,
            inode_cache_bytes: 128 << 20,
            dentry_cache_bytes: 48 << 20,
            master_addr: "http://127.0.0.1:9000".into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiskConfig {
    /// Mount point of the cache disk; holds its persistent `disk.meta`.
    pub path: PathBuf,
    /// Cache capacity on this disk, in bytes.
    pub capacity_bytes: u64,
}

/// Foyer needs four regions per disk. Each must fit a blob index page,
/// followed by the page-aligned payload and a page for its key and header.
pub const CACHE_PAGE: u64 = 4096;
pub fn max_cache_block_size(capacity: u64) -> u32 {
    let pages = capacity / CACHE_PAGE;
    // Foyer 0.22 reserves a 16-byte tombstone for each possible data page.
    let tombstone_pages = pages.div_ceil(CACHE_PAGE / 16);
    let region = (pages - tombstone_pages) / 4 * CACHE_PAGE;
    region
        .saturating_sub(2 * CACHE_PAGE)
        .min(u64::from(crate::MAX_BLOCK_SIZE)) as u32
}

/// A single budget for all background cache fills on this Worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BackgroundConfig {
    /// Sustained MiB/s with up to one second of credit. Zero disables pacing.
    pub mib_per_sec: u32,
    pub concurrency: std::num::NonZeroU16,
}

impl Default for BackgroundConfig {
    fn default() -> Self {
        Self {
            mib_per_sec: 64,
            concurrency: std::num::NonZeroU16::new(4).unwrap(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkerConfig {
    pub background: BackgroundConfig,
    pub internal_token: InternalToken,
    /// Foreground read deadline, including time waiting for a slot.
    pub read_timeout_ms: u64,
    /// Each cache disk must admit at least this logical block size.
    pub cache_block_size: u32,
    pub worker_key: String,
    /// Data-plane TCP address (`ReadBlock`, PeerSource). Must be routable
    /// from clients and peers, so not `0.0.0.0`.
    pub data_addr: SocketAddr,
    /// `WorkerControlService` gRPC address, routable from the Master.
    pub control_addr: SocketAddr,
    /// Master gRPC address to register with.
    pub master_addr: String,
    /// Cache disks; every directory holds its persistent `disk.meta`.
    pub disks: Vec<DiskConfig>,
    pub heartbeat_interval_ms: u64,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            internal_token: Default::default(),
            background: BackgroundConfig::default(),
            read_timeout_ms: 30_000,
            cache_block_size: crate::DEFAULT_BLOCK_SIZE,
            worker_key: String::new(),
            data_addr: SocketAddr::from(([127, 0, 0, 1], 9201)),
            control_addr: SocketAddr::from(([127, 0, 0, 1], 9200)),
            master_addr: "http://127.0.0.1:9000".into(),
            disks: Vec::new(),
            heartbeat_interval_ms: 5_000,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ClientConfig {
    /// Master gRPC address used for cluster discovery.
    pub master_addr: String,
    /// Timeout of a control-plane call (topology, metadata).
    pub rpc_timeout_ms: u64,
    /// Timeout of one data-plane block read.
    pub read_timeout_ms: u64,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            master_addr: "http://127.0.0.1:9000".into(),
            rpc_timeout_ms: 3_000,
            read_timeout_ms: 30_000,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::DEFAULT_BLOCK_SIZE;

    fn access_key() -> UfsCredentials {
        UfsCredentials::AccessKey {
            access_key_id: "AKIA_EXAMPLE".into(),
            secret_access_key: "s3cr3t".into(),
        }
    }

    fn mount() -> MountConfig {
        MountConfig {
            endpoint: "https://s3.example.com".into(),
            region: "us-east-1".into(),
            bucket: "bucket".into(),
            prefix: String::new(),
            credentials: UfsCredentials::Anonymous,
            block_size: DEFAULT_BLOCK_SIZE,
        }
    }

    #[test]
    fn credentials_debug_never_shows_the_secret() {
        let shown = format!("{:?}", access_key());
        assert!(shown.contains("AKIA_EXAMPLE"));
        assert!(!shown.contains("s3cr3t"));
    }

    #[test]
    fn mount_config_validate() {
        assert!(mount().validate().is_ok());

        let mut config = mount();
        config.block_size = 1000;
        assert!(matches!(config.validate(), Err(Error::InvalidArgument(_))));

        let mut config = mount();
        config.bucket.clear();
        assert!(matches!(config.validate(), Err(Error::InvalidArgument(_))));
    }
}
