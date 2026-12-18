mod control;
mod data;
mod metrics;
mod mounts;
mod peer;
mod store;
pub use metrics::{MetricsServer, WorkerMetrics};
use mounts::Mounts;
pub use mounts::UfsFactory;
use open_fetch::P0FetchEngine;
use open_proto::rpc::pb::{
    master::v1::{
        HeartbeatRequest, RegisterWorkerRequest, cluster_service_client::ClusterServiceClient,
    },
    worker::v1::worker_control_service_server::WorkerControlServiceServer,
};
pub use peer::PeerClient;
use std::future::Future;
use std::net::SocketAddr;
use std::{sync::Arc, time::Duration};
pub use store::ShardedFoyerStore;
use tokio::net::TcpListener;

use open_common::{Error, Result, WorkerConfig, metrics::Metrics};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

/// Handle to a running `open-worker` server instance.
pub struct WorkerHandle {
    data_addr: SocketAddr,
    control_addr: SocketAddr,
    metrics: WorkerMetrics,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: JoinHandle<Result<()>>,
}

impl WorkerHandle {
    pub fn data_addr(&self) -> SocketAddr {
        self.data_addr
    }

    pub fn control_addr(&self) -> SocketAddr {
        self.control_addr
    }

    /// The worker's counters and gauges, to read or to serve while it runs.
    pub fn metrics(&self) -> WorkerMetrics {
        self.metrics.clone()
    }

    pub async fn shutdown(mut self) -> Result<()> {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        self.task
            .await
            .map_err(|err| Error::Internal(format!("worker task join failed: {err}")))?
    }
}

/// Start an `open-worker` server in the background and return its bound addresses and handle.
pub async fn start(config: WorkerConfig) -> Result<WorkerHandle> {
    start_with_ufs_factory(config, Arc::new(mounts::s3)).await
}

pub async fn start_with_ufs_factory(
    config: WorkerConfig,
    factory: UfsFactory,
) -> Result<WorkerHandle> {
    if config.heartbeat_interval_ms == 0 {
        return Err(Error::InvalidArgument("zero heartbeat interval".into()));
    }
    let data = TcpListener::bind(config.data_addr).await?;
    let control = TcpListener::bind(config.control_addr).await?;
    let data_addr = data.local_addr()?;
    let control_addr = control.local_addr()?;
    let master_addrs: Vec<String> = config
        .master_addr
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .collect();
    if master_addrs.is_empty() {
        return Err(Error::InvalidArgument("empty master_addr".into()));
    }
    let store =
        Arc::new(ShardedFoyerStore::open_for_blocks(&config.disks, config.cache_block_size).await?);
    let register = RegisterWorkerRequest {
        worker_key: config.worker_key.clone(),
        worker_id: 0,
        data_addr: data_addr.to_string(),
        control_addr: control_addr.to_string(),
        disks: store.info(),
    };
    let mut master_idx = 0usize;
    let mut master_opt = None;
    let mut reg_opt = None;
    let mut last_err = String::new();
    for (idx, addr) in master_addrs.iter().enumerate() {
        match ClusterServiceClient::connect(addr.clone()).await {
            Ok(mut client) => match client
                .register_worker(open_proto::rpc::internal_request(
                    register.clone(),
                    &config.internal_token,
                ))
                .await
            {
                Ok(resp) => {
                    master_idx = idx;
                    master_opt = Some(client);
                    reg_opt = Some(resp.into_inner());
                    break;
                }
                Err(e) if e.code() == tonic::Code::InvalidArgument => {
                    return Err(Error::InvalidArgument(e.message().into()));
                }
                Err(e) => last_err = e.to_string(),
            },
            Err(e) => last_err = e.to_string(),
        }
    }
    let mut master = master_opt.ok_or_else(|| Error::Internal(last_err.clone()))?;
    let registration = reg_opt.ok_or(Error::Internal(last_err))?;
    let counted = Arc::new(Metrics::default());
    let mounts = Arc::new(Mounts::new(factory, counted.clone()));
    let routes = Arc::new(parking_lot::RwLock::new(peer::Routes::default()));
    let mut revision = 0;
    if let Some(view) = registration.view {
        routes.write().update(registration.worker_id, &view);
        revision = view.mount_table_rev;
        mounts.replace(view);
    }
    let (rev_tx, rev_rx) = tokio::sync::watch::channel(revision);
    let engine = P0FetchEngine::with_peer_and_qos(
        store.clone(),
        mounts.clone(),
        256 << 20,
        Some(Arc::new(PeerClient::new(
            Duration::from_secs(2),
            counted.clone(),
        ))),
        Default::default(),
    );
    let metrics = WorkerMetrics::new(counted.clone(), engine.clone(), store.clone());
    let (tx, rx) = oneshot::channel();
    let sync_now = Arc::new(tokio::sync::Notify::new());
    let task = tokio::spawn(async move {
        let (stop_tasks, stopped_tasks) = tokio::sync::watch::channel(false);
        let control_service = WorkerControlServiceServer::new(control::Control::new(
            config.internal_token.clone(),
            store.clone(),
            mounts.clone(),
            engine.clone(),
            stopped_tasks,
            sync_now.clone(),
        ));
        let heartbeat = async {
            let mut id = registration.worker_id;
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(config.heartbeat_interval_ms)) => {}
                    _ = sync_now.notified() => {}
                }
                store.check_health().await;
                let request = HeartbeatRequest {
                    worker_id: id,
                    disks: store.status(),
                    known_mount_table_rev: revision,
                    known_slot_table_version: routes.read().version,
                };
                match master
                    .heartbeat(open_proto::rpc::internal_request(
                        request,
                        &config.internal_token,
                    ))
                    .await
                {
                    Ok(r) => {
                        let view = r.into_inner();
                        routes.write().update(id, &view);
                        if view.mount_table_rev != revision {
                            revision = view.mount_table_rev;
                            mounts.replace(view);
                            rev_tx.send_replace(revision);
                        }
                    }
                    Err(s) if s.code() == tonic::Code::NotFound => {
                        let mut request = register.clone();
                        request.worker_id = id;
                        match master
                            .register_worker(open_proto::rpc::internal_request(
                                request,
                                &config.internal_token,
                            ))
                            .await
                        {
                            Ok(r) => {
                                let r = r.into_inner();
                                id = r.worker_id;
                                if let Some(view) = r.view {
                                    routes.write().update(id, &view);
                                    revision = view.mount_table_rev;
                                    mounts.replace(view);
                                    rev_tx.send_replace(revision);
                                }
                            }
                            Err(error) => tracing::warn!(%error,"worker registration failed"),
                        }
                    }
                    Err(error) => {
                        tracing::warn!(%error, "worker heartbeat failed");
                        if master_addrs.len() > 1 {
                            master_idx = (master_idx + 1) % master_addrs.len();
                            if let Ok(client) =
                                ClusterServiceClient::connect(master_addrs[master_idx].clone())
                                    .await
                            {
                                master = client;
                            }
                        }
                    }
                }
            }
        };
        let (stop_control, stopped) = oneshot::channel();
        let grpc = tonic::transport::Server::builder()
            .add_service(control_service)
            .serve_with_incoming_shutdown(
                tonic::transport::server::TcpIncoming::from_listener(control, true, None)
                    .expect("pre-bound TCP listener"),
                async {
                    let _ = stopped.await;
                },
            );
        tokio::pin!(grpc);
        let mut connections = tokio::task::JoinSet::new();
        let result = tokio::select! {
            _ = rx => Ok(()),
            r = data::serve(
                data,
                data::Reader {
                    mounts: mounts.clone(),
                    routes: routes.clone(),
                    engine: engine.clone(),
                    sync_now: sync_now.clone(),
                    rev_rx,
                },
                counted.clone(),
                Duration::from_millis(config.read_timeout_ms),
                &mut connections,
            ) => r,
            r = &mut grpc => {
                connections.shutdown().await;
                engine.stop_readahead().await;
                store.close().await?;
                return r.map_err(|e| Error::Internal(e.to_string()));
            }
            _ = heartbeat => Ok(())
        };
        connections.shutdown().await;
        engine.stop_readahead().await;
        stop_tasks.send_replace(true);
        let _ = stop_control.send(());
        let grpc_result = grpc.await.map_err(|e| Error::Internal(e.to_string()));
        store.close().await?;
        result.and(grpc_result)
    });
    Ok(WorkerHandle {
        data_addr,
        control_addr,
        metrics,
        shutdown_tx: Some(tx),
        task,
    })
}

/// Run an `open-worker` server until `shutdown` resolves.
pub async fn serve(
    config: WorkerConfig,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    let handle = start(config).await?;
    shutdown.await;
    handle.shutdown().await
}
