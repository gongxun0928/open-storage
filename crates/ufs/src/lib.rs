//! Read-only access to the underlying object store (UFS), the only source of
//! data for the cache.
//!
//! Reads are version-bound: a block is fetched with `If-Match: <etag>`, so an
//! object overwritten meanwhile surfaces as [`open_common::Error::StaleVersion`]
//! (S3 `412 Precondition Failed`) instead of mixing two versions of an object.

use async_trait::async_trait;
use bytes::Bytes;
use open_common::Result;

mod mock;
mod opendal_ufs;

pub use mock::MockUfs;
pub use opendal_ufs::{OpenDalUfs, S3Config};

/// Default number of objects or direct children per page.
pub const LIST_PAGE_SIZE: usize = 1000;

/// Attributes of the current version of one object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMeta {
    pub size: u64,
    /// Identity of the object version; changes whenever the content changes.
    pub etag: String,
    /// Modification time in milliseconds since the Unix epoch, when known.
    pub mtime_ms: Option<i64>,
}

/// One object of a prefix listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListEntry {
    /// Key relative to the mount root.
    pub path: String,
    pub size: u64,
    /// `None` on backends that do not report ETags while listing.
    pub etag: Option<String>,
    pub mtime_ms: Option<i64>,
}

/// One page of a prefix listing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ListPage {
    pub entries: Vec<ListEntry>,
    /// Last relative UFS key in this page. Pass back to continue the listing;
    /// `None` marks the last page.
    pub next_token: Option<String>,
}

/// One mounted bucket.
///
/// Call [`ObjectStore::check_capabilities`] before serving reads: a backend
/// that cannot enforce `If-Match` must never be used for data reads.
#[async_trait]
pub trait ObjectStore: Send + Sync {
    /// Attributes of the current version of the object at `path`.
    async fn stat(&self, path: &str) -> Result<ObjectMeta>;

    /// Read exactly `len` bytes of the object version identified by `etag`,
    /// starting at `offset`. Fails with [`open_common::Error::StaleVersion`]
    /// when the object's ETag no longer matches; a range that is not fully
    /// inside the object is an error, never a short read.
    async fn range_read(&self, path: &str, offset: u64, len: u64, if_match: &str) -> Result<Bytes>;

    /// One page of the objects whose key starts with `prefix`, in key order.
    async fn list_prefix(&self, prefix: &str, page_token: Option<&str>) -> Result<ListPage>;

    /// Recursive listing including explicit empty directory markers.
    async fn list_import(&self, prefix: &str, page_token: Option<&str>) -> Result<ListPage> {
        self.list_prefix(prefix, page_token).await
    }

    /// Whether any object (including a marker) has this prefix.
    async fn has_prefix(&self, prefix: &str) -> Result<bool> {
        Ok(!self.list_import(prefix, None).await?.entries.is_empty())
    }

    /// Start strictly after the supplied key, including when seeking by name.
    /// One page of the direct children below `prefix`: files and immediate
    /// subdirectory prefixes (`<prefix><name>/`), in key order. Defaults to
    /// [`ObjectStore::list_prefix`] for stores that do not override it.
    async fn list_directory(&self, prefix: &str, page_token: Option<&str>) -> Result<ListPage> {
        self.list_prefix(prefix, page_token).await
    }

    /// Fail with [`open_common::Error::Unsupported`] unless the backend
    /// provides everything version-consistent reads need.
    async fn check_capabilities(&self) -> Result<()>;
}
