use thiserror::Error;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Error)]
pub enum Error {
    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("not found: {0}")]
    NotFound(String),

    #[error("out of range: {0}")]
    OutOfRange(String),

    #[error("stale version / precondition failed: {0}")]
    StaleVersion(String),

    #[error("invalid or revoked mount: {0}")]
    InvalidMount(String),

    #[error("unsupported backend capability: {0}")]
    Unsupported(String),

    #[error("cancelled: {0}")]
    Cancelled(String),

    #[error("protocol error: {0}")]
    Protocol(String),

    #[error("consensus error: {0}")]
    Consensus(String),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    /// The server may have applied some or all of the operation.
    #[error("outcome unknown: {0}")]
    OutcomeUnknown(String),

    #[error("internal error: {0}")]
    Internal(String),
}
