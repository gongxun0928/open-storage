use std::future::Future;
use std::net::SocketAddr;

use open_common::{ClientConfig, Error, Result};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

#[derive(Debug, Clone)]
pub struct S3GatewayConfig {
    pub listen_addr: SocketAddr,
    pub client: ClientConfig,
}

pub struct S3GatewayHandle {
    addr: SocketAddr,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: JoinHandle<Result<()>>,
}

impl S3GatewayHandle {
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub async fn shutdown(mut self) -> Result<()> {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        self.task
            .await
            .map_err(|err| Error::Internal(format!("s3-gateway task join failed: {err}")))?
    }
}

pub async fn start(_config: S3GatewayConfig) -> Result<S3GatewayHandle> {
    Err(Error::Unsupported(
        "open-s3-gateway not yet implemented".into(),
    ))
}

pub async fn serve(
    config: S3GatewayConfig,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    let handle = start(config).await?;
    shutdown.await;
    handle.shutdown().await
}
