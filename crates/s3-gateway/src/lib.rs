//! The S3 gateway: the namespace of a cluster as a read-only S3 endpoint.
//!
//! A mount is a bucket, and the keys below it are the paths below the mount's
//! directory. Requests are addressed path-style, `/<bucket>/<key>`.
//!
//! The gateway serves `ListBuckets`, `HeadBucket`, `ListObjectsV2`,
//! `HeadObject` and `GetObject`. Anything else is not implemented, and
//! whatever would write is refused: the cache holds what the object store
//! holds, and nothing of its own.
//!
//! # One version per answer
//!
//! An answer describes one version of an object. Its `ETag` and its length
//! are those of the version its bytes belong to, and should the object be
//! overwritten while it is being sent, the answer ends there, short of its
//! `Content-Length`. A client can tell that from the length; it never gets
//! bytes of two versions as one object.

use std::{
    future::Future,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use futures::future::BoxFuture;
use hyper::service::Service;
use hyper_util::rt::{TokioExecutor, TokioIo};
use open_client::CacheFileSystem;
use open_common::{ClientConfig, Error, Result};
use s3s::{
    HttpError, HttpResponse, s3_error,
    service::{S3Service, S3ServiceBuilder},
    validation::NameValidation,
};
use tokio::{
    net::TcpListener,
    sync::{Semaphore, oneshot},
    task::{JoinHandle, JoinSet},
};

/// Upper bound on concurrent client TCP connections accepted by one gateway.
const MAX_CONNECTIONS: usize = 4096;

mod listing;
mod service;
#[cfg(test)]
mod tests;

use service::Gateway;

/// What an S3 gateway runs on: where to listen, and which cluster to serve.
#[derive(Debug, Clone)]
pub struct S3GatewayConfig {
    /// The address to listen on. Port `0` picks a free one, which
    /// [`S3GatewayHandle::addr`] then reports.
    pub listen_addr: SocketAddr,
    /// The cluster to serve, found through its Master.
    pub client: ClientConfig,
}

/// A running S3 gateway.
pub struct S3GatewayHandle {
    addr: SocketAddr,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: JoinHandle<Result<()>>,
    #[cfg(test)]
    tracked_tasks: Arc<AtomicUsize>,
}

impl S3GatewayHandle {
    /// The address the gateway listens on.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    #[cfg(test)]
    pub(crate) fn tracked_tasks(&self) -> usize {
        self.tracked_tasks.load(Ordering::Acquire)
    }

    /// Stops the gateway. Connections open now are dropped, answers in them
    /// included: their clients see them cut short.
    pub async fn shutdown(mut self) -> Result<()> {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        self.task
            .await
            .map_err(|err| Error::Internal(format!("s3-gateway task join failed: {err}")))?
    }
}

/// Starts an S3 gateway in the background: connected to the cluster and
/// listening.
pub async fn start(config: S3GatewayConfig) -> Result<S3GatewayHandle> {
    let fs = CacheFileSystem::connect(config.client).await?;
    let listener = TcpListener::bind(config.listen_addr).await?;
    let addr = listener.local_addr()?;
    let mut builder = S3ServiceBuilder::new(Gateway { fs });
    builder.set_validation(MountNames);
    let s3 = ReadOnly(builder.build());
    let (shutdown_tx, mut shutdown) = oneshot::channel();
    let tracked = Arc::new(AtomicUsize::new(0));
    let tracked_task = tracked.clone();
    let task = tokio::spawn(async move {
        let mut connections = JoinSet::new();
        let permits = Arc::new(Semaphore::new(MAX_CONNECTIONS));
        let serving = async {
            loop {
                while connections.try_join_next().is_some() {}
                tracked_task.store(connections.len(), Ordering::Release);
                let permit = tokio::select! {
                    permit = permits.clone().acquire_owned() => {
                        permit.expect("connection semaphore closed")
                    }
                    Some(_) = connections.join_next(), if !connections.is_empty() => {
                        tracked_task.store(connections.len(), Ordering::Release);
                        continue;
                    }
                };
                let (stream, _) = tokio::select! {
                    accepted = listener.accept() => accepted?,
                    Some(_) = connections.join_next(), if !connections.is_empty() => {
                        drop(permit);
                        tracked_task.store(connections.len(), Ordering::Release);
                        continue;
                    }
                };
                let _ = stream.set_nodelay(true);
                let s3 = s3.clone();
                connections.spawn(async move {
                    let _permit = permit;
                    // How a connection ends is its client's business, or the
                    // network's: nothing to act on.
                    let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::default())
                        .serve_connection(TokioIo::new(stream), s3)
                        .await;
                });
                tracked_task.store(connections.len(), Ordering::Release);
            }
        };
        let result = tokio::select! {
            result = serving => result,
            _ = &mut shutdown => Ok(()),
        };
        connections.shutdown().await;
        tracked_task.store(0, Ordering::Release);
        result
    });
    Ok(S3GatewayHandle {
        addr,
        shutdown_tx: Some(shutdown_tx),
        task,
        #[cfg(test)]
        tracked_tasks: tracked,
    })
}

/// Runs an S3 gateway until `shutdown` resolves, then stops it.
pub async fn serve(
    config: S3GatewayConfig,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    let handle = start(config).await?;
    shutdown.await;
    handle.shutdown().await
}

/// The S3 service behind the read-only rule of the cache.
///
/// S3 has no write that is not a `PUT`, a `POST` or a `DELETE`, and no read
/// that is: whatever is not a `GET` or a `HEAD` is refused before it is
/// parsed, with the answer an S3 client expects.
#[derive(Clone)]
struct ReadOnly(S3Service);

impl Service<hyper::Request<hyper::body::Incoming>> for ReadOnly {
    type Response = HttpResponse;
    type Error = HttpError;
    type Future = BoxFuture<'static, std::result::Result<HttpResponse, HttpError>>;

    fn call(&self, req: hyper::Request<hyper::body::Incoming>) -> Self::Future {
        if matches!(*req.method(), hyper::Method::GET | hyper::Method::HEAD) {
            return Service::call(&self.0, req);
        }
        let method = req.method().clone();
        Box::pin(async move {
            s3_error!(
                AccessDenied,
                "open-storage is a read-only cache: {method} is not served, only GET and HEAD are"
            )
            .to_http_response()
            .map_err(|error| HttpError::from_std_error(Box::new(error)))
        })
    }
}

/// Bucket names are mount names here. The Master takes any name that is not
/// empty, `.` or `..` and holds no slash: `ds` and `My_Data` included, which
/// the rules AWS has for bucket names would turn away.
struct MountNames;

impl NameValidation for MountNames {
    fn validate_bucket_name(&self, name: &str) -> bool {
        !name.is_empty()
    }
}
