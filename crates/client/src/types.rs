//! Values the SDK hands to its callers. They mirror the wire messages of
//! `open-proto`, so no caller needs that crate.

use open_common::{Error, FileVersion, InodeId, MountId, MountRev, ROOT_INODE_ID, Result};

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
