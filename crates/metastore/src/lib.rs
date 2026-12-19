mod backend;
mod hot;
mod import;
mod lazy;
mod machine;
mod service;
mod tree;
pub use hot::CacheStats;
use open_consensus::raft;
pub use service::UfsFactory;
use std::collections::BTreeMap;
use std::future::Future;
use std::net::SocketAddr;
use std::time::Duration;

use open_common::{Error, MetaStoreConfig, Result};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

/// Local cache lifetimes and optional gRPC endpoints for Raft voters.
/// By default each peer serves gRPC on its advertised Raft IP and Raft port minus one.
pub struct ReadOptions {
    pub negative_ttl: Duration,
    pub listing_ttl: Duration,
    pub peer_addrs: BTreeMap<u64, SocketAddr>,
}
impl Default for ReadOptions {
    fn default() -> Self {
        Self {
            negative_ttl: Duration::from_secs(5),
            listing_ttl: Duration::from_secs(60),
            peer_addrs: BTreeMap::new(),
        }
    }
}

/// Handle to a running `open-metastore` server instance.
pub struct MetaStoreHandle {
    addr: SocketAddr,
    hot: std::sync::Arc<hot::Hot>,
    #[cfg(test)]
    node: open_consensus::RaftNode<backend::Store>,
    #[cfg(test)]
    transport: tokio::task::AbortHandle,
    #[cfg(test)]
    store: backend::Store,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: JoinHandle<Result<()>>,
}

impl MetaStoreHandle {
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Per-shard snapshots summed by cache, in (inode, dentry) order.
    pub fn cache_stats(&self) -> (CacheStats, CacheStats) {
        self.hot.stats()
    }

    pub async fn shutdown(mut self) -> Result<()> {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        self.task
            .await
            .map_err(|err| Error::Internal(format!("metastore task join failed: {err}")))?
    }
}

/// Start an `open-metastore` server in the background and return its bound address and handle.
pub async fn start(config: MetaStoreConfig) -> Result<MetaStoreHandle> {
    start_with_ufs_factory(config, std::sync::Arc::new(service::s3)).await
}
pub async fn start_with_ufs_factory(
    config: MetaStoreConfig,
    factory: UfsFactory,
) -> Result<MetaStoreHandle> {
    start_with_options(config, factory, ReadOptions::default()).await
}

pub async fn start_with_options(
    config: MetaStoreConfig,
    factory: UfsFactory,
    options: ReadOptions,
) -> Result<MetaStoreHandle> {
    start_configured(
        config,
        factory,
        options,
        std::env::var("OPEN_STORE_FOLLOWER_READ").as_deref() != Ok("0"),
    )
    .await
}
async fn start_configured(
    config: MetaStoreConfig,
    factory: UfsFactory,
    options: ReadOptions,
    allow_follower: bool,
) -> Result<MetaStoreHandle> {
    use open_proto::rpc::pb::metastore::v1::meta_service_server::MetaServiceServer;
    let listener = tokio::net::TcpListener::bind(config.listen_addr).await?;
    let addr = listener.local_addr()?;
    let masters: Vec<_> = config
        .master_addr
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|addr| {
            let ch = tonic::transport::Endpoint::from_shared(addr.to_owned())
                .map_err(|e| Error::InvalidArgument(e.to_string()))?
                .connect_timeout(std::time::Duration::from_secs(2))
                .timeout(std::time::Duration::from_secs(5))
                .connect_lazy();
            Ok(ch)
        })
        .collect::<Result<Vec<_>>>()?;
    if masters.is_empty() {
        return Err(Error::InvalidArgument("empty master_addr".into()));
    }
    let mut peers = BTreeMap::new();
    for (&id, raft_addr) in &config.raft.peers {
        if id == config.raft.node_id {
            continue;
        }
        let addr = options
            .peer_addrs
            .get(&id)
            .copied()
            .or_else(|| {
                raft_addr
                    .port()
                    .checked_sub(1)
                    .filter(|p| *p != 0)
                    .map(|p| SocketAddr::new(raft_addr.ip(), p))
            })
            .ok_or_else(|| {
                Error::InvalidArgument(format!("missing gRPC endpoint for voter {id}"))
            })?;
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
            .map_err(|e| Error::InvalidArgument(e.to_string()))?
            .connect_timeout(Duration::from_secs(2))
            .connect_lazy();
        peers.insert(id, channel);
    }
    let mut db = backend::Store::open(config.backend, &config.data_dir)?;
    let hot = std::sync::Arc::new(hot::Hot::new(
        config.inode_cache_bytes,
        config.dentry_cache_bytes,
    ));
    db.hot = hot.clone();
    let snapshots = db.snapshot.clone();
    let (node, transport) = raft::start(&config.raft, &config.data_dir, db.clone()).await?;
    #[cfg(test)]
    let controls = (node.clone(), transport.abort_handle(), db.clone());
    let svc = service::Service {
        node: node.clone(),
        db,
        masters,
        shards: open_proto::meta::MetaRouter::new(Duration::from_secs(5), 1, allow_follower),
        internal_token: config.internal_token,
        master_idx: std::sync::atomic::AtomicUsize::new(0),
        factory,
        peers: peers.into(),
        negative_ttl: options.negative_ttl,
        listing_ttl: options.listing_ttl,
        import_heads: tokio::sync::Semaphore::new(import::HEAD_CONCURRENCY),
        listings: std::array::from_fn(|_| Default::default()),
        allow_follower,
        follower_reads: Default::default(),
        reads: Default::default(),
        cache: Default::default(),
        mount_refresh: Default::default(),
        locks: std::array::from_fn(|_| Default::default()),
    };
    let (tx, rx) = oneshot::channel();
    let task = tokio::spawn(async move {
        let res = tonic::transport::Server::builder()
            .add_service(MetaServiceServer::new(svc))
            .serve_with_incoming_shutdown(
                tonic::transport::server::TcpIncoming::from_listener(listener, true, None)
                    .expect("pre-bound TCP listener"),
                async {
                    let _ = rx.await;
                },
            )
            .await;
        transport.abort();
        let _ = transport.await;
        let stopped = node.shutdown().await;
        snapshots.stop().await;
        stopped.map_err(|e| Error::Consensus(e.to_string()))?;
        res.map_err(|e| Error::Internal(e.to_string()))
    });
    Ok(MetaStoreHandle {
        addr,
        hot,
        #[cfg(test)]
        node: controls.0,
        #[cfg(test)]
        transport: controls.1,
        #[cfg(test)]
        store: controls.2,
        shutdown_tx: Some(tx),
        task,
    })
}

/// Run an `open-metastore` server until `shutdown` resolves.
pub async fn serve(
    config: MetaStoreConfig,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    let handle = start(config).await?;
    shutdown.await;
    handle.shutdown().await
}

#[cfg(test)]
mod tests;
