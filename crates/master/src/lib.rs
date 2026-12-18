mod http;
mod jobs;
mod service;
mod state;
use open_consensus::openraft::async_runtime::watch::WatchReceiver;
use open_consensus::raft;
use std::future::Future;
use std::net::SocketAddr;

use open_common::{Error, MasterConfig, Result};
use tokio::sync::watch;
use tokio::task::JoinHandle;

/// Handle to a running `open-master` server instance.
pub struct MasterHandle {
    addr: SocketAddr,
    http_addr: Option<SocketAddr>,
    shutdown_tx: watch::Sender<()>,
    task: JoinHandle<Result<()>>,
}

impl MasterHandle {
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn http_addr(&self) -> Option<SocketAddr> {
        self.http_addr
    }

    pub async fn shutdown(self) -> Result<()> {
        drop(self.shutdown_tx);
        self.task
            .await
            .map_err(|err| Error::Internal(format!("master task join failed: {err}")))?
    }
}

/// Start an `open-master` server in the background and return its bound address and handle.
pub async fn start(config: MasterConfig) -> Result<MasterHandle> {
    start_inner(config, None).await
}

/// In a single-process cluster the launcher owns the full set of local workers.
/// Keys are scoped to this Master's data directory, independent of TCP ports.
pub async fn start_embedded(
    config: MasterConfig,
    workers: &mut [open_common::WorkerConfig],
) -> Result<MasterHandle> {
    if workers.is_empty() || config.raft.peers.len() != 1 {
        return Err(Error::InvalidArgument(
            "embedded cluster requires workers and one voter".into(),
        ));
    }
    for (index, w) in workers.iter_mut().enumerate() {
        w.worker_key = format!("{LOCAL_PREFIX}{index}");
    }
    start_inner(config, Some(workers.len())).await
}

const LOCAL_PREFIX: &str = "all-in-one/worker-";

async fn reconcile_workers(
    svc: &service::Service,
    count: usize,
) -> std::result::Result<(), tonic::Status> {
    // Wait for committed registrations to be applied before deciding which
    // ordinals the operator removed. An offline worker is still a member.
    svc.read().await?;
    let removed = svc.store.inspect(|_, state| {
        state
            .placement
            .keys
            .iter()
            .filter_map(|(key, &id)| {
                let index = key.strip_prefix(LOCAL_PREFIX)?.parse::<usize>().ok()?;
                (index >= count).then_some(id)
            })
            .collect::<Vec<_>>()
    });
    for id in removed {
        svc.write(state::Command::RemoveWorker(id)).await?;
    }
    Ok(())
}

async fn start_inner(config: MasterConfig, local_workers: Option<usize>) -> Result<MasterHandle> {
    use open_proto::rpc::pb::master::v1::{
        cluster_service_server::ClusterServiceServer, job_service_server::JobServiceServer,
        mount_service_server::MountServiceServer,
    };
    if config.slot_count == 0 || config.replication_factor == 0 || config.worker_timeout_ms == 0 {
        return Err(Error::InvalidArgument(
            "invalid placement or timeout".into(),
        ));
    }
    let listener = tokio::net::TcpListener::bind(config.listen_addr).await?;
    let addr = listener.local_addr()?;
    let http_listener = http::bind(&config).await?;
    let http_addr = http_listener.as_ref().map(|l| l.local_addr()).transpose()?;
    let store = open_consensus::StateStore::open(&config.data_dir, Default::default())?;
    let (node, transport) = raft::start(&config.raft, &config.data_dir, store.clone()).await?;
    let svc = service::Service {
        cfg: config.into(),
        job_wake: Default::default(),
        node: node.clone(),
        store,
    };
    if let Some(count) = local_workers
        && let Err(err) = reconcile_workers(&svc, count).await
    {
        transport.abort();
        let _ = node.shutdown().await;
        return Err(Error::Consensus(err.to_string()));
    }
    let scheduler = tokio::spawn(jobs::run(svc.clone()));
    let monitor = svc.clone();
    let expiry = tokio::spawn(async move {
        let mut tick = tokio::time::interval(std::time::Duration::from_millis(
            (monitor.cfg.worker_timeout_ms / 3).clamp(1, 1000),
        ));
        loop {
            tick.tick().await;
            let cutoff = service::now().saturating_sub(monitor.cfg.worker_timeout_ms);
            if monitor.node.metrics().borrow_watched().state.is_leader()
                && monitor.store.inspect(|_, s| {
                    s.workers
                        .iter()
                        .any(|(id, w)| !s.placement.offline.contains(id) && w.seen <= cutoff)
                })
            {
                let _ = monitor.write(state::Command::MarkOffline(cutoff)).await;
            }
        }
    });
    let (tx, mut rx) = watch::channel(());
    let task = tokio::spawn(async move {
        // Closing the handle stops both listeners before the scheduler and Raft.
        let mut http_rx = rx.clone();
        let http_svc = svc.clone();
        let http = async move {
            if let Some(listener) = http_listener {
                axum::serve(listener, http::router(http_svc))
                    .with_graceful_shutdown(async move {
                        let _ = http_rx.changed().await;
                    })
                    .await?;
            }
            Ok::<_, Error>(())
        };
        let grpc = async move {
            tonic::transport::Server::builder()
                .add_service(MountServiceServer::new(svc.clone()))
                .add_service(ClusterServiceServer::new(svc.clone()))
                .add_service(JobServiceServer::new(svc))
                .serve_with_incoming_shutdown(
                    tonic::transport::server::TcpIncoming::from_listener(listener, true, None)
                        .expect("pre-bound TCP listener"),
                    async move {
                        let _ = rx.changed().await;
                    },
                )
                .await
                .map_err(|e| Error::Internal(e.to_string()))
        };
        let res = tokio::try_join!(grpc, http);
        scheduler.abort();
        let _ = scheduler.await;
        expiry.abort();
        transport.abort();
        let _ = transport.await;
        node.shutdown()
            .await
            .map_err(|e| Error::Consensus(e.to_string()))?;
        res.map(|_| ())
    });
    Ok(MasterHandle {
        addr,
        http_addr,
        shutdown_tx: tx,
        task,
    })
}

/// Run an `open-master` server until `shutdown` resolves.
pub async fn serve(
    config: MasterConfig,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    let handle = start(config).await?;
    shutdown.await;
    handle.shutdown().await
}

#[cfg(test)]
mod tests;
