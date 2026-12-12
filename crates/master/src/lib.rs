mod jobs;
mod raft;
mod service;
mod state;
use std::future::Future;
use std::net::SocketAddr;

use open_common::{Error, MasterConfig, Result};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

/// Handle to a running `open-master` server instance.
pub struct MasterHandle {
    addr: SocketAddr,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: JoinHandle<Result<()>>,
}

impl MasterHandle {
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub async fn shutdown(mut self) -> Result<()> {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        self.task
            .await
            .map_err(|err| Error::Internal(format!("master task join failed: {err}")))?
    }
}

/// Start an `open-master` server in the background and return its bound address and handle.
pub async fn start(config: MasterConfig) -> Result<MasterHandle> {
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
    let store = open_consensus::StateStore::open(&config.data_dir, Default::default())?;
    let (node, transport) = raft::start(&config.raft, &config.data_dir, store.clone()).await?;
    let svc = service::Service {
        cfg: config.into(),
        job_wake: Default::default(),
        node: node.clone(),
        store,
    };
    let scheduler = tokio::spawn(jobs::run(svc.clone()));
    let monitor = svc.clone();
    let expiry = tokio::spawn(async move {
        let mut tick = tokio::time::interval(std::time::Duration::from_millis(
            (monitor.cfg.worker_timeout_ms / 3).clamp(1, 1000),
        ));
        loop {
            tick.tick().await;
            let cutoff = service::now().saturating_sub(monitor.cfg.worker_timeout_ms);
            if monitor.node.metrics().borrow().state.is_leader()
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
    let (tx, rx) = oneshot::channel();
    let task = tokio::spawn(async move {
        let res = tonic::transport::Server::builder()
            .add_service(MountServiceServer::new(svc.clone()))
            .add_service(ClusterServiceServer::new(svc.clone()))
            .add_service(JobServiceServer::new(svc))
            .serve_with_incoming_shutdown(
                tonic::transport::server::TcpIncoming::from_listener(listener, true, None)
                    .expect("pre-bound TCP listener"),
                async {
                    let _ = rx.await;
                },
            )
            .await;
        scheduler.abort();
        let _ = scheduler.await;
        expiry.abort();
        transport.abort();
        let _ = transport.await;
        node.shutdown()
            .await
            .map_err(|e| Error::Consensus(e.to_string()))?;
        res.map_err(|e| Error::Internal(e.to_string()))
    });
    Ok(MasterHandle {
        addr,
        shutdown_tx: Some(tx),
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
