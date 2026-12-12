//! Values the SDK hands to its callers, and takes from them. They mirror the
//! wire messages of `open-proto`, so no caller needs that crate.

use std::fmt;

use open_common::{Error, FileVersion, InodeId, JobId, MountId, MountRev, ROOT_INODE_ID, Result};

use crate::pb::{master::v1 as master, metastore::v1 as metastore};

/// File or directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InodeKind {
    File,
    Directory,
}

impl InodeKind {
    fn from_wire(kind: i32) -> Result<Self> {
        match metastore::InodeType::try_from(kind) {
            Ok(metastore::InodeType::File) => Ok(Self::File),
            Ok(metastore::InodeType::Directory) => Ok(Self::Directory),
            Ok(metastore::InodeType::Unspecified) | Err(_) => {
                Err(Error::Protocol(format!("unknown inode type {kind}")))
            }
        }
    }
}

/// Attributes of one directory entry, as the MetaStore reports them.
///
/// The fields from `mount_id` on describe files only; they are zero for
/// directories.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InodeAttr {
    pub inode_id: InodeId,
    /// `0` for the root directory.
    pub parent_id: InodeId,
    pub name: String,
    pub kind: InodeKind,
    /// Modification time in milliseconds since the Unix epoch; `None` when unknown.
    pub mtime_ms: Option<i64>,
    pub mount_id: MountId,
    pub mount_rev: MountRev,
    pub ufs_rel_path: String,
    /// Starts at 1 and grows whenever the object's ETag changes.
    pub file_version: FileVersion,
    pub etag: String,
    pub size: u64,
    pub block_size: u32,
}

impl InodeAttr {
    /// The root directory every path hangs off. The MetaStore is only asked
    /// about it for `/` itself.
    pub(crate) fn root() -> Self {
        Self {
            inode_id: ROOT_INODE_ID,
            parent_id: 0,
            name: String::new(),
            kind: InodeKind::Directory,
            mtime_ms: None,
            mount_id: 0,
            mount_rev: 0,
            ufs_rel_path: String::new(),
            file_version: 0,
            etag: String::new(),
            size: 0,
            block_size: 0,
        }
    }

    pub(crate) fn from_wire(attr: metastore::InodeAttr) -> Result<Self> {
        let kind = InodeKind::from_wire(attr.kind)?;
        if kind == InodeKind::File && attr.block_size == 0 {
            return Err(Error::Protocol(format!(
                "file inode {} has block_size 0",
                attr.inode_id
            )));
        }
        Ok(Self {
            inode_id: attr.inode_id,
            parent_id: attr.parent_id,
            name: attr.name,
            kind,
            mtime_ms: (attr.mtime_ms != 0).then_some(attr.mtime_ms),
            mount_id: attr.mount_id,
            mount_rev: attr.mount_rev,
            ufs_rel_path: attr.ufs_rel_path,
            file_version: attr.file_version,
            etag: attr.etag,
            size: attr.size,
            block_size: attr.block_size,
        })
    }
}

/// One entry of a directory listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirEntry {
    pub inode_id: InodeId,
    pub name: String,
    pub kind: InodeKind,
}

impl DirEntry {
    pub(crate) fn from_wire(entry: metastore::DirEntry) -> Result<Self> {
        Ok(Self {
            inode_id: entry.inode_id,
            name: entry.name,
            kind: InodeKind::from_wire(entry.kind)?,
        })
    }
}

/// One page of a directory's entries, as
/// [`CacheFileSystem::read_dir_page`](crate::CacheFileSystem::read_dir_page)
/// hands it back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirPage {
    pub entries: Vec<DirEntry>,
    /// The `page_token` that gets the page after this one; empty on the last page.
    pub next_page_token: String,
}

/// One entry of a directory listing paired with its optional [`InodeAttr`], as
/// [`CacheFileSystem::read_dir_plus_page`](crate::CacheFileSystem::read_dir_plus_page)
/// hands it back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirPlusEntry {
    pub entry: DirEntry,
    pub attr: Option<InodeAttr>,
}

impl DirPlusEntry {
    pub(crate) fn from_wire(entry: metastore::DirEntry) -> Result<Self> {
        let attr = entry.attr.map(InodeAttr::from_wire).transpose()?;
        Ok(Self {
            entry: DirEntry {
                inode_id: entry.inode_id,
                name: entry.name,
                kind: InodeKind::from_wire(entry.kind)?,
            },
            attr,
        })
    }
}

/// One page of a directory's entries with their attributes, as
/// [`CacheFileSystem::read_dir_plus_page`](crate::CacheFileSystem::read_dir_plus_page)
/// hands it back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirPlusPage {
    pub entries: Vec<DirPlusEntry>,
    pub next_page_token: String,
}

/// What a job does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JobKind {
    /// Bring a path's metadata and blocks in from the object store: warm the
    /// cache up before readers come.
    Load,
    /// Drop the cached blocks of a path.
    Free,
    /// Copy a path's cached blocks to the other workers of their slots.
    Replicate,
    /// Import metadata only.
    Import,
}

impl JobKind {
    pub(crate) fn to_wire(self) -> master::JobKind {
        match self {
            Self::Load => master::JobKind::Load,
            Self::Free => master::JobKind::Free,
            Self::Replicate => master::JobKind::Replicate,
            Self::Import => master::JobKind::Import,
        }
    }

    fn from_wire(kind: i32) -> Result<Self> {
        match master::JobKind::try_from(kind) {
            Ok(master::JobKind::Load) => Ok(Self::Load),
            Ok(master::JobKind::Free) => Ok(Self::Free),
            Ok(master::JobKind::Replicate) => Ok(Self::Replicate),
            Ok(master::JobKind::Import) => Ok(Self::Import),
            Ok(master::JobKind::Unspecified) | Err(_) => {
                Err(Error::Protocol(format!("unknown job kind {kind}")))
            }
        }
    }
}

/// Job names accepted and printed by the CLI.
impl fmt::Display for JobKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Load => "load",
            Self::Free => "free",
            Self::Replicate => "replicate",
            Self::Import => "import",
        })
    }
}

/// Where a job is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JobState {
    /// Queued, waiting to be scheduled.
    Pending,
    /// Workers are running its tasks.
    Running,
    /// Done: everything it was asked to do went through.
    Succeeded,
    /// Stopped short: `JobInfo::error` says why.
    Failed,
    /// Stopped because it was cancelled.
    Cancelled,
}

impl JobState {
    fn from_wire(state: i32) -> Result<Self> {
        match master::JobState::try_from(state) {
            Ok(master::JobState::Pending) => Ok(Self::Pending),
            Ok(master::JobState::Running) => Ok(Self::Running),
            Ok(master::JobState::Succeeded) => Ok(Self::Succeeded),
            Ok(master::JobState::Failed) => Ok(Self::Failed),
            Ok(master::JobState::Cancelled) => Ok(Self::Cancelled),
            Ok(master::JobState::Unspecified) | Err(_) => {
                Err(Error::Protocol(format!("unknown job state {state}")))
            }
        }
    }
}

impl fmt::Display for JobState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        })
    }
}

/// How far a job got, counted in blocks or imported metadata.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct JobProgress {
    /// Blocks the job covers; counted while its paths are being listed.
    pub total_blocks: u64,
    pub done_blocks: u64,
    /// Blocks no worker could handle; the job fails on them.
    pub failed_blocks: u64,
    /// Files traversed by committed Import pages, including already known files.
    pub imported_files: u64,
    /// Fully enumerated directories, including the requested directory at EOF.
    pub completed_dirs: u64,
}

/// A job to run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobSpec {
    pub kind: JobKind,
    pub mount_id: MountId,
    /// Absolute namespace path for Import with mount_id zero, otherwise mount-relative.
    pub path: String,
    /// Also cover everything below a directory.
    pub recursive: bool,
    /// Copies per block to end up with, the primary worker's included
    /// (`Replicate` only). `0` leaves the count to the Master.
    pub replicas: u32,
    /// How many bytes per second each worker may fetch at most. `0` means no cap.
    pub bandwidth_limit: u64,
}

/// A job as the Master reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobInfo {
    pub job_id: JobId,
    pub kind: JobKind,
    pub mount_id: MountId,
    /// Path as submitted. Absolute imports include the mount name.
    pub path: String,
    pub recursive: bool,
    pub replicas: u32,
    pub bandwidth_limit: u64,
    pub state: JobState,
    /// Why the job stopped short; empty otherwise.
    pub error: String,
    pub progress: JobProgress,
}

impl JobInfo {
    pub(crate) fn from_wire(info: master::JobInfo) -> Result<Self> {
        Ok(Self {
            job_id: info.job_id,
            kind: JobKind::from_wire(info.kind)?,
            mount_id: info.mount_id,
            path: info.target_path,
            recursive: info.recursive,
            replicas: info.replicas,
            bandwidth_limit: info.bandwidth_limit,
            state: JobState::from_wire(info.state)?,
            error: info.error,
            progress: info
                .progress
                .map_or_else(JobProgress::default, |progress| JobProgress {
                    total_blocks: progress.total_blocks,
                    done_blocks: progress.done_blocks,
                    failed_blocks: progress.failed_blocks,
                    imported_files: progress.imported_files,
                    completed_dirs: progress.completed_dirs,
                }),
        })
    }
}

/// One registered mount.
///
/// Credentials are dropped on the way in: they belong to the Master and the
/// workers, never to a client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MountInfo {
    pub mount_id: MountId,
    /// Name of the directory the mount is exposed under.
    pub name: String,
    pub endpoint: String,
    pub region: String,
    pub bucket: String,
    /// Key prefix every `ufs_rel_path` is relative to.
    pub prefix: String,
    pub mount_rev: MountRev,
    /// Default block size of files imported under this mount.
    pub block_size: u32,
}

impl From<master::MountInfo> for MountInfo {
    fn from(mount: master::MountInfo) -> Self {
        Self {
            mount_id: mount.mount_id,
            name: mount.name,
            endpoint: mount.endpoint,
            region: mount.region,
            bucket: mount.bucket,
            prefix: mount.prefix,
            mount_rev: mount.mount_rev,
            block_size: mount.block_size,
        }
    }
}

/// Result of an import.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ImportStats {
    pub files: u64,
    pub dirs: u64,
}

impl From<metastore::ImportResponse> for ImportStats {
    fn from(response: metastore::ImportResponse) -> Self {
        Self {
            files: response.imported_files,
            dirs: response.imported_dirs,
        }
    }
}
