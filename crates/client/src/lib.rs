//! Rust SDK of the read-only cache layer: [`CacheFileSystem`].
//!
//! A `CacheFileSystem` is the one entry point the FUSE mount, the S3 gateway
//! and native programs read through. It keeps a cluster view from the Master,
//! takes metadata from the MetaStore and file contents from the workers.
//!
//! # One version per read
//!
//! Opening a file pins the version published in the MetaStore. A cache hit
//! need not discover a UFS overwrite. A detected mismatch fails the read
//! without publishing a version. Discard any streamed prefix on failure.
//! After [`CacheFileSystem::refresh`], reopen to read the published version.
//!
//! An empty file, or a range at or past the end of a file, is answered without
//! contacting any worker.
//!
//! # Jobs
//!
//! [`CacheFileSystem::submit_job`], [`CacheFileSystem::get_job_status`] and
//! [`CacheFileSystem::cancel_job`] hand background work to the Master: bring
//! the blocks of a dataset in, drop them, or spread them to replicas.

mod data;
mod fs;
mod job;
mod master;
mod meta;
mod reader;
mod rpc;
mod topology;
mod types;

#[cfg(any(test, feature = "mock"))]
pub mod mock;
#[cfg(test)]
mod tests;

use bytes::Bytes;
use open_proto::rpc::pb;

pub use fs::{CacheFileSystem, OpenFile};
// Polling that stream takes these two. Re-exported, so that a caller needs no
// dependency on `futures` of its own.
pub use futures::{Stream, StreamExt};
pub use reader::OpenFileReader;
pub use topology::{MetaRoute, SlotTable, Topology, WorkerInfo};
pub use types::{
    DirEntry, DirPage, DirPlusEntry, DirPlusPage, ImportStats, InodeAttr, InodeKind, JobInfo,
    JobKind, JobProgress, JobSpec, JobState, MountInfo,
};

/// What [`OpenFile::read_stream`] returns: one piece per block.
pub type BlockStream = futures::stream::BoxStream<'static, open_common::Result<Bytes>>;
