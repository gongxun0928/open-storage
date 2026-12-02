//! Talking to the control plane: channels, timeouts, and how a server saying
//! no becomes an `open_common::Error`.

use std::{future::Future, io, time::Duration};

use open_common::{Error, Result};
use open_proto::frame::FrameStatus;
use tokio::time::timeout;
use tonic::{Code, Response, Status, transport::Channel};

/// What a gRPC call resolves to.
pub(crate) type Answer<T> = std::result::Result<Response<T>, Status>;

/// A channel to the gRPC server at `addr`.
///
/// The first connection is made right here; it is re-made whenever it drops.
pub(crate) async fn connect(addr: &str, server: &str) -> Result<Channel> {
    Channel::from_shared(addr.to_owned())
        .map_err(|cause| {
            Error::InvalidArgument(format!("{server} address `{addr}` is not valid: {cause}"))
        })?
        .connect()
        .await
        .map_err(|cause| {
            Error::Io(io::Error::other(format!(
                "{server} at {addr} cannot be reached: {}",
                causes(&cause)
            )))
        })
}

/// `error` and every error behind it, on one line. A transport error on its
/// own says nothing about why the connection failed.
fn causes(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut cause = error.source();
    while let Some(next) = cause {
        text.push_str(": ");
        text.push_str(&next.to_string());
        cause = next.source();
    }
    text
}

/// Runs one control-plane call, failing it when `limit` passes without an answer.
pub(crate) async fn within<T>(
    limit: Duration,
    peer: &str,
    call: impl Future<Output = Answer<T>>,
) -> Result<T> {
    match timeout(limit, call).await {
        Ok(Ok(response)) => Ok(response.into_inner()),
        Ok(Err(status)) => Err(refused(status, peer)),
        Err(_) => Err(Error::Io(io::Error::new(
            io::ErrorKind::TimedOut,
            format!("{peer} did not answer within {} ms", limit.as_millis()),
        ))),
    }
}

/// One gRPC call as a value, ready to be made against whichever client is at
/// hand. A boxed call keeps the futures of this SDK `Send` where an async
/// closure handed on as `impl AsyncFn` would not let the compiler prove it.
pub(crate) fn boxed<T>(
    call: impl Future<Output = T> + Send + 'static,
) -> futures::future::BoxFuture<'static, T> {
    Box::pin(call)
}

/// Reports a call the server turned down.
///
/// `Unavailable` and `DeadlineExceeded` mean nobody behind the address
/// answered. Like every other connection failure they surface as I/O errors:
/// the cached topology may be out of date, and a fresh one may name a server
/// that does answer.
pub(crate) fn refused(status: Status, peer: &str) -> Error {
    let message = status.message();
    match status.code() {
        code @ (Code::Unavailable | Code::DeadlineExceeded) => Error::Io(io::Error::other(
            format!("{peer} does not answer ({code:?}): {message}"),
        )),
        Code::InvalidArgument | Code::AlreadyExists => Error::InvalidArgument(message.into()),
        Code::NotFound => Error::NotFound(message.into()),
        Code::OutOfRange => Error::OutOfRange(message.into()),
        Code::FailedPrecondition => Error::StaleVersion(message.into()),
        Code::Unimplemented => Error::Unsupported(message.into()),
        Code::Cancelled => Error::Cancelled(message.into()),
        code => Error::Internal(format!("{peer}: {code:?}: {message}")),
    }
}

/// Reports a block request the worker turned down.
pub(crate) fn block_refused(status: FrameStatus, worker: &str) -> Error {
    let detail = format!("{status:?} from worker {worker}");
    match status {
        FrameStatus::StaleVersion => Error::StaleVersion(detail),
        FrameStatus::InvalidMount => Error::InvalidMount(detail),
        FrameStatus::OutOfRange => Error::OutOfRange(detail),
        FrameStatus::Cancelled => Error::Cancelled(detail),
        // `Miss` and `IoError`: the worker failed to come up with the block.
        _ => Error::Internal(detail),
    }
}

/// Nobody the cached cluster view names could be reached: worth loading the
/// current view and trying once more.
pub(crate) fn unreachable(what: impl std::fmt::Display) -> Error {
    Error::Io(io::Error::other(what.to_string()))
}
