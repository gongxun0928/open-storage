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
pub async fn start(_config: MasterConfig) -> Result<MasterHandle> {
    Err(Error::Unsupported("open-master not yet implemented".into()))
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
