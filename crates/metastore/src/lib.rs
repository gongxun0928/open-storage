use std::future::Future;
use std::net::SocketAddr;

use open_common::{Error, MetaStoreConfig, Result};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

/// Handle to a running `open-metastore` server instance.
pub struct MetaStoreHandle {
    addr: SocketAddr,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: JoinHandle<Result<()>>,
}

impl MetaStoreHandle {
    pub fn addr(&self) -> SocketAddr {
        self.addr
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
pub async fn start(_config: MetaStoreConfig) -> Result<MetaStoreHandle> {
    Err(Error::Unsupported(
        "open-metastore not yet implemented".into(),
    ))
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
