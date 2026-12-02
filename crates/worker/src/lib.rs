use std::future::Future;
use std::net::SocketAddr;

use open_common::{Error, Result, WorkerConfig};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

/// Handle to a running `open-worker` server instance.
pub struct WorkerHandle {
    data_addr: SocketAddr,
    control_addr: SocketAddr,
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
pub async fn start(_config: WorkerConfig) -> Result<WorkerHandle> {
    Err(Error::Unsupported("open-worker not yet implemented".into()))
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
