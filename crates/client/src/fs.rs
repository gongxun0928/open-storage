//! `CacheFileSystem`: the read-only view of a cluster, and the file handles
//! pinned to one version of their object.

use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};

use bytes::Bytes;
use futures::{StreamExt, future::BoxFuture, stream};
use open_common::{
    BlockIdx, ClientConfig, Error, FileVersion, InodeId, MountConfig, MountId, ROOT_INODE_ID,
    Result, UfsCredentials,
};
use open_proto::frame::ReadBlockReq;
use parking_lot::RwLock;
use tonic::transport::Channel;

use crate::{
    BlockStream, DirEntry, DirPage, DirPlusEntry, DirPlusPage, ImportStats, InodeAttr, InodeKind,
    MountInfo,
    data::DataPlane,
    master::MasterClient,
    meta::MetaRouter,
    pb::metastore::v1::{
        self as metastore, GetAttrRequest, ImportRequest, LookupRequest, ReadDirRequest,
        RefreshRequest, meta_service_client::MetaServiceClient,
    },
    reader::OpenFileReader,
    rpc::{self, Answer, boxed},
    topology::Topology,
};

/// Entries asked per `ReadDir` page.
const READ_DIR_PAGE: u32 = 1000;

struct Inner {
    master: MasterClient,
    meta: MetaRouter,
    data: DataPlane,
    failed_workers: parking_lot::Mutex<HashMap<String, Instant>>,
    /// The cluster view reads are routed by.
    topology: RwLock<Arc<Topology>>,
    /// One topology load at a time.
    loading: tokio::sync::Mutex<()>,
}

impl Inner {
    fn topology(&self) -> Arc<Topology> {
        self.topology.read().clone()
    }

    async fn load_topology(&self) -> Result<()> {
        let topology = Arc::new(self.master.topology().await?);
        self.data
            .retain(|data_addr| topology.names_worker(data_addr));
        self.meta
            .retain(|address| topology.names_meta_store(address));
        *self.topology.write() = topology;
        Ok(())
    }

    /// Loads the current topology unless another caller already replaced
    /// `stale`: when one worker dies, the reads failing on it share a single
    /// `GetTopology` call instead of each making their own.
    async fn recover_topology(&self, stale: &Arc<Topology>) {
        let _serial = self.loading.lock().await;
        if self.is_cached(stale)
            && let Err(error) = self.load_topology().await
        {
            tracing::debug!(%error, "topology refresh failed, keeping the cached one");
        }
    }

    /// Whether `topology` is still the cached one. Its lock ends with this
    /// call: `load_topology` takes it too, to replace the topology.
    fn is_cached(&self, topology: &Arc<Topology>) -> bool {
        Arc::ptr_eq(&*self.topology.read(), topology)
    }

    /// Calls the MetaStore shard serving `inode_id`.
    ///
    /// The shard is the one the cached topology names. When it does not answer
    /// (its leader moved, the shard was split) the topology is loaded afresh
    /// and the call is repeated against whichever shard is named then.
    async fn meta<M>(
        &self,
        inode_id: InodeId,
        read: bool,
        call: impl Fn(MetaServiceClient<Channel>) -> BoxFuture<'static, Answer<M>>,
    ) -> Result<M> {
        let topology = self.topology();
        let mut refreshed = false;
        for attempt in 0..2 {
            let view = if attempt == 0 {
                topology.clone()
            } else {
                self.topology()
            };
            if let Some(route) = view.meta_routes().iter().find(|r| r.serves(inode_id)) {
                let addresses =
                    if read && self.meta.follower_reads && route.replica_addresses.len() > 1 {
                        route.replica_addresses.as_slice()
                    } else {
                        std::slice::from_ref(&route.address)
                    };
                let start = if addresses.len() > 1 {
                    self.meta
                        .rotation
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                } else {
                    0
                };
                for offset in 0..addresses.len() {
                    let address = &addresses[start.wrapping_add(offset) % addresses.len()];
                    match self.meta_shard(address, &call).await {
                        Err(Error::Io(_)) if attempt == 0 || offset + 1 < addresses.len() => {
                            if !refreshed {
                                self.recover_topology(&view).await;
                                refreshed = true;
                            }
                        }
                        result => return result,
                    }
                }
            } else if !refreshed {
                self.recover_topology(&view).await;
                refreshed = true;
            }
        }
        Err(rpc::unreachable(format!(
            "no MetaStore serves inode {inode_id}"
        )))
    }

    async fn meta_shard<M>(
        &self,
        address: &str,
        call: &impl Fn(MetaServiceClient<Channel>) -> BoxFuture<'static, Answer<M>>,
    ) -> Result<M> {
        let client = self.meta.client(address).await?;
        let peer = format!("metastore at {address}");
        rpc::within(self.meta.limit, &peer, call(client)).await
    }

    /// One `MetaService` call whose answer describes an inode.
    async fn inode_attr(
        &self,
        inode_id: InodeId,
        read: bool,
        call: impl Fn(MetaServiceClient<Channel>) -> BoxFuture<'static, Answer<metastore::InodeAttr>>,
    ) -> Result<InodeAttr> {
        self.meta(inode_id, read, call)
            .await
            .and_then(InodeAttr::from_wire)
    }

    /// Re-stats the object of inode `inode_id` through the MetaStore's CAS
    /// refresh and hands back its attributes, at version `expected_version` or
    /// later.
    async fn refresh(&self, inode_id: InodeId, expected_version: FileVersion) -> Result<InodeAttr> {
        self.inode_attr(inode_id, false, move |mut client| {
            boxed(async move {
                client
                    .refresh(RefreshRequest {
                        inode_id,
                        expected_version,
                    })
                    .await
            })
        })
        .await
    }

    /// Reads one block span from the workers assigned to its slot.
    ///
    /// Like the MetaStore calls above, a worker that does not deliver the
    /// block (it was killed, the cluster was rescaled, the connection dropped)
    /// is looked up again in a freshly loaded topology and tried once more.
    async fn read_block(&self, file: &InodeAttr, span: BlockSpan) -> Result<Bytes> {
        let topology = self.topology();
        match self.fetch_block(&topology, file, span).await {
            Err(Error::Io(_)) => {
                self.recover_topology(&topology).await;
                self.fetch_block(&self.topology(), file, span).await
            }
            outcome => outcome,
        }
    }

    async fn fetch_block(
        &self,
        topology: &Topology,
        file: &InodeAttr,
        span: BlockSpan,
    ) -> Result<Bytes> {
        let mut addresses = topology.block_locations(file.inode_id, span.block_idx);
        if addresses.len() > 1 {
            let failed = self.failed_workers.lock();
            let now = Instant::now();
            addresses.sort_by_key(|addr| failed.get(*addr).is_some_and(|until| *until > now));
        }
        let request = ReadBlockReq {
            mount_id: file.mount_id,
            mount_rev: file.mount_rev,
            inode_id: file.inode_id,
            file_version: file.file_version,
            block_idx: span.block_idx,
            block_size: file.block_size,
            offset_in_block: span.offset_in_block,
            length: span.length,
            ufs_rel_path: file.ufs_rel_path.clone(),
            etag: file.etag.clone(),
            timeout_ms: self.data.read_timeout_ms(),
        };
        let mut last_error = None;
        for address in addresses {
            match self.data.read_block(address, &request).await {
                Err(error @ Error::Io(_)) => {
                    let now = Instant::now();
                    let mut failed = self.failed_workers.lock();
                    failed.retain(|_, until| *until > now);
                    failed.insert(address.to_owned(), now + Duration::from_secs(3));
                    last_error = Some(error);
                }
                outcome => return outcome,
            }
        }
        Err(last_error.unwrap_or_else(|| {
            rpc::unreachable(format!(
                "no worker is online for block {} of inode {}",
                span.block_idx, file.inode_id
            ))
        }))
    }
}

/// Read-only view of one cluster: metadata from the MetaStore, file contents from the workers.
#[derive(Clone)]
pub struct CacheFileSystem {
    inner: Arc<Inner>,
}

impl fmt::Debug for CacheFileSystem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CacheFileSystem")
            .field("master", &self.inner.master.addr)
            .field("topology", &self.inner.topology())
            .finish()
    }
}

impl CacheFileSystem {
    /// Discovers the cluster through the Master named in `config`.
    pub async fn connect(config: ClientConfig) -> Result<Self> {
        let master = MasterClient::connect(
            &config.master_addr,
            Duration::from_millis(config.rpc_timeout_ms),
        )
        .await?;
        let inner = Inner {
            master,
            meta: MetaRouter::new(Duration::from_millis(config.rpc_timeout_ms)),
            failed_workers: Default::default(),
            data: DataPlane::new(
                Duration::from_millis(config.rpc_timeout_ms),
                Duration::from_millis(config.read_timeout_ms),
            ),
            topology: RwLock::new(Arc::new(Topology::default())),
            loading: tokio::sync::Mutex::new(()),
        };
        inner.load_topology().await?;
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    /// The cluster view reads are routed by.
    pub fn topology(&self) -> Arc<Topology> {
        self.inner.topology()
    }

    /// Replaces the cached cluster view with the Master's current one.
    ///
    /// Reads do this on their own whenever the worker or MetaStore their view
    /// names cannot be reached. Calling it is only needed to pick up a change
    /// eagerly, for example after a worker was added.
    pub async fn refresh_topology(&self) -> Result<()> {
        let _serial = self.inner.loading.lock().await;
        self.inner.load_topology().await
    }

    /// Registers a bucket. It is exposed as the directory `/<name>` once its
    /// objects are imported.
    pub async fn create_mount(&self, name: &str, mount: &MountConfig) -> Result<MountInfo> {
        self.inner.master.create_mount(name, mount).await
    }

    pub async fn delete_mount(&self, mount_id: MountId) -> Result<()> {
        self.inner.master.delete_mount(mount_id).await
    }

    pub async fn list_workers(&self) -> Result<Vec<crate::pb::master::v1::WorkerMember>> {
        self.inner.master.list_workers().await
    }
    pub async fn remove_worker(&self, id: u64) -> Result<()> {
        self.inner.master.remove_worker(id).await
    }
    pub async fn list_mounts(&self) -> Result<Vec<MountInfo>> {
        self.inner.master.list_mounts().await
    }

    /// Rotates the credentials of a mount; the result carries the incremented `mount_rev`.
    pub async fn update_mount_credentials(
        &self,
        mount_id: MountId,
        credentials: &UfsCredentials,
    ) -> Result<MountInfo> {
        self.inner
            .master
            .update_mount_credentials(mount_id, credentials)
            .await
    }

    /// Imports objects of a mount into the namespace, where they appear at
    /// `/<mount.name>/<ufs_rel_path>`. A directory also imports its subtree
    /// when `recursive` is set.
    ///
    /// The mount's directory hangs off the root, so the request goes to the
    /// shard serving the root.
    pub async fn import(
        &self,
        mount_id: MountId,
        ufs_rel_path: &str,
        recursive: bool,
    ) -> Result<ImportStats> {
        let ufs_rel_path = ufs_rel_path.to_owned();
        self.inner
            .meta(ROOT_INODE_ID, false, move |mut client| {
                let ufs_rel_path = ufs_rel_path.clone();
                boxed(async move {
                    client
                        .import(ImportRequest {
                            mount_id,
                            ufs_rel_path,
                            recursive,
                        })
                        .await
                })
            })
            .await
            .map(ImportStats::from)
    }

    /// Re-stats the object behind a file and raises its `file_version` when
    /// its ETag changed.
    ///
    /// The object is only checked while the MetaStore still stores
    /// `expected_version`; otherwise its attributes come back as they are, so
    /// a version never moves backwards.
    pub async fn refresh(
        &self,
        inode_id: InodeId,
        expected_version: FileVersion,
    ) -> Result<InodeAttr> {
        self.inner.refresh(inode_id, expected_version).await
    }

    /// Attributes of the entry called `name` directly below the directory `parent_id`.
    pub async fn lookup(&self, parent_id: InodeId, name: &str) -> Result<InodeAttr> {
        let name = name.to_owned();
        self.inner
            .inode_attr(parent_id, true, move |mut client| {
                let name = name.clone();
                boxed(async move { client.lookup(LookupRequest { parent_id, name }).await })
            })
            .await
    }

    pub async fn getattr(&self, inode_id: InodeId) -> Result<InodeAttr> {
        self.inner
            .inode_attr(inode_id, true, move |mut client| {
                boxed(async move { client.get_attr(GetAttrRequest { inode_id }).await })
            })
            .await
    }

    /// The inode at `path`.
    ///
    /// Resolution starts at the root directory.
    /// Empty segments are ignored, so `/`, `//` and `///` all name the root,
    /// and `/ds/a` is the same entry as `ds//a/`.
    pub async fn resolve_path(&self, path: &str) -> Result<InodeId> {
        Ok(self.walk(path).await?.inode_id)
    }

    /// Attributes of the entry at `path`; `path` is read as in
    /// [`CacheFileSystem::resolve_path`].
    pub async fn stat(&self, path: &str) -> Result<InodeAttr> {
        self.walk(path).await
    }

    /// Route the whole path to the root shard. Legacy servers only implement Lookup.
    async fn walk(&self, path: &str) -> Result<InodeAttr> {
        let result = self
            .inner
            .inode_attr(ROOT_INODE_ID, true, |mut client| {
                let path = path.to_owned();
                let root_shard_end = self
                    .inner
                    .topology()
                    .meta_routes()
                    .iter()
                    .find(|route| route.serves(ROOT_INODE_ID))
                    .map_or(0, |route| route.inode_id_end);
                boxed(async move {
                    client
                        .stat_path(metastore::StatPathRequest {
                            path,
                            root_shard_end,
                        })
                        .await
                })
            })
            .await;
        if !matches!(result, Err(Error::Unsupported(_))) {
            return result;
        }
        let mut attr = InodeAttr::root();
        for name in path.split('/').filter(|name| !name.is_empty()) {
            if attr.kind != InodeKind::Directory {
                return Err(Error::InvalidArgument(format!(
                    "{} is not a directory",
                    attr.name
                )));
            }
            attr = self.lookup(attr.inode_id, name).await?;
        }
        // `/` names the root itself: report what the MetaStore stores for it.
        if attr.inode_id == ROOT_INODE_ID {
            return self.getattr(ROOT_INODE_ID).await;
        }
        Ok(attr)
    }

    /// Entries of the directory `dir_id`, every page joined: in name order.
    pub async fn read_dir(&self, dir_id: InodeId) -> Result<Vec<DirEntry>> {
        let mut entries = Vec::new();
        let mut page_token = String::new();
        loop {
            let page = self
                .read_dir_page(dir_id, &page_token, READ_DIR_PAGE)
                .await?;
            entries.extend(page.entries);
            if page.next_page_token.is_empty() {
                return Ok(entries);
            }
            page_token = page.next_page_token;
        }
    }

    /// One page of the entries of the directory `dir_id`.
    ///
    /// Entries come in ascending name order. A page starts with the first
    /// entry whose name is greater than `page_token` — the `next_page_token`
    /// of the page before, empty for the first — and holds at most `limit`
    /// entries. A short page can have a continuation. Zero selects the
    /// server default of 1000 for ordinary directory listings.
    ///
    /// Walking a large directory a page at a time, and starting from a name,
    /// is what keeps a listing of it cheap; see [`Self::read_dir`] for the
    /// whole of one.
    pub async fn read_dir_page(
        &self,
        dir_id: InodeId,
        page_token: &str,
        limit: u32,
    ) -> Result<DirPage> {
        let page_token = page_token.to_owned();
        self.inner
            .meta(dir_id, true, move |mut client| {
                let page_token = page_token.clone();
                boxed(async move {
                    client
                        .read_dir(ReadDirRequest {
                            dir_id,
                            limit,
                            page_token,
                            include_attrs: false,
                        })
                        .await
                })
            })
            .await
            .and_then(|response| {
                Ok(DirPage {
                    entries: response
                        .entries
                        .into_iter()
                        .map(DirEntry::from_wire)
                        .collect::<Result<Vec<_>>>()?,
                    next_page_token: response.next_page_token,
                })
            })
    }

    /// One page of the entries of the directory `dir_id` together with their
    /// [`InodeAttr`] when the MetaStore includes them in the response.
    pub async fn read_dir_plus_page(
        &self,
        dir_id: InodeId,
        page_token: &str,
        limit: u32,
    ) -> Result<DirPlusPage> {
        let page_token = page_token.to_owned();
        self.inner
            .meta(dir_id, true, move |mut client| {
                let page_token = page_token.clone();
                boxed(async move {
                    client
                        .read_dir(ReadDirRequest {
                            dir_id,
                            limit,
                            page_token,
                            include_attrs: true,
                        })
                        .await
                })
            })
            .await
            .and_then(|response| {
                Ok(DirPlusPage {
                    entries: response
                        .entries
                        .into_iter()
                        .map(DirPlusEntry::from_wire)
                        .collect::<Result<Vec<_>>>()?,
                    next_page_token: response.next_page_token,
                })
            })
    }

    /// Entries of the directory at `path`.
    pub async fn readdir(&self, path: &str) -> Result<Vec<DirEntry>> {
        let dir = self.walk(path).await?;
        if dir.kind != InodeKind::Directory {
            return Err(Error::InvalidArgument(format!("{path} is not a directory")));
        }
        self.read_dir(dir.inode_id).await
    }

    /// Opens the file at `path`, pinned to its current version.
    pub async fn open(&self, path: &str) -> Result<OpenFile> {
        let attr = self.walk(path).await?;
        self.opened(attr, path)
    }

    /// Opens a file that is found already: `attr`, as a `lookup`, a `stat` or
    /// a directory listing handed it back. That saves walking the path to it
    /// again, segment by segment.
    ///
    /// The handle is pinned to the version `attr` reports, as [`Self::open`]
    /// would pin the file it names.
    pub fn open_attr(&self, attr: InodeAttr) -> Result<OpenFile> {
        let name = attr.name.clone();
        self.opened(attr, &name)
    }

    /// The Master's clients, for the calls of the other modules.
    pub(crate) fn master(&self) -> &MasterClient {
        &self.inner.master
    }

    /// Opens the file at `path` for `tokio::io` style reading; see
    /// [`OpenFileReader`].
    pub async fn open_reader(&self, path: &str) -> Result<OpenFileReader> {
        Ok(self.open(path).await?.reader())
    }

    /// The handle for `attr`: `name` is what it goes by in the error when it
    /// is no file, or a file that cannot be read.
    fn opened(&self, attr: InodeAttr, name: &str) -> Result<OpenFile> {
        if attr.kind != InodeKind::File {
            return Err(Error::InvalidArgument(format!("{name} is not a file")));
        }
        if attr.block_size == 0 {
            return Err(Error::Protocol(format!(
                "{name} has no block size to read by"
            )));
        }
        Ok(OpenFile {
            fs: self.clone(),
            attr,
        })
    }

    /// Reads the whole file at `path` in one consistent version.
    pub async fn read_all(&self, path: &str) -> Result<Bytes> {
        let file = self.open(path).await?;
        file.read_all().await
    }

    /// Reads up to `len` bytes of the file at `path` starting at `offset`;
    /// see [`OpenFile::read_at`].
    pub async fn read_range(&self, path: &str, offset: u64, len: u64) -> Result<Bytes> {
        self.open(path).await?.read_at(offset, len).await
    }
}

/// A file pinned to the version it had when opened.
///
/// Every read through the handle names that version, so the bytes of one read
/// all belong to one version of the object. The handle keeps that version for
/// its whole life: open the path again to read a newer one.
#[derive(Debug, Clone)]
pub struct OpenFile {
    fs: CacheFileSystem,
    attr: InodeAttr,
}

impl OpenFile {
    /// The attributes the handle is pinned to: the inode, its version, ETag,
    /// size, block size, mount and object path.
    pub fn attr(&self) -> &InodeAttr {
        &self.attr
    }

    /// Reads up to `len` bytes starting at `offset`.
    ///
    /// The range ends at the end of the file: reading at or past it, and
    /// reading an empty file, returns nothing without contacting any worker.
    ///
    /// Nothing reaches the caller before the whole range is read. So when a
    /// worker reports the pinned version stale, meaning the object was
    /// overwritten meanwhile, the range is read once more, from its start, on
    /// the refreshed version, cut at that version's end. A second stale answer
    /// fails the read.
    pub async fn read_at(&self, offset: u64, len: u64) -> Result<Bytes> {
        let mut file = self.attr.clone();
        let mut refreshed = false;
        'attempt: loop {
            let mut data = Vec::with_capacity(len.min(file.size.saturating_sub(offset)) as usize);
            for span in BlockSpans::new(file.size, file.block_size, offset, len) {
                match self.fs.inner.read_block(&file, span).await {
                    Ok(piece) => data.extend_from_slice(&piece),
                    // The object was overwritten meanwhile. Nothing is out
                    // yet, so the range can be read again on its new version:
                    // once.
                    Err(Error::StaleVersion(_)) if !refreshed => {
                        file = self
                            .fs
                            .inner
                            .refresh(file.inode_id, file.file_version)
                            .await?;
                        refreshed = true;
                        continue 'attempt;
                    }
                    Err(error) => return Err(error),
                }
            }
            return Ok(data.into());
        }
    }

    /// Reads up to `len` bytes starting at `offset` strictly from the
    /// version this handle is pinned to.
    ///
    /// When a worker reports [`Error::StaleVersion`], the MetaStore is asked
    /// to refresh the inode for future opens, while this pinned read fails
    /// with [`Error::StaleVersion`] instead of switching versions mid-handle.
    pub async fn read_at_pinned(&self, offset: u64, len: u64) -> Result<Bytes> {
        let file = &self.attr;
        let mut data = Vec::with_capacity(len.min(file.size.saturating_sub(offset)) as usize);
        for span in BlockSpans::new(file.size, file.block_size, offset, len) {
            match self.fs.inner.read_block(file, span).await {
                Ok(piece) => data.extend_from_slice(&piece),
                Err(error @ Error::StaleVersion(_)) => {
                    let _ = self
                        .fs
                        .inner
                        .refresh(file.inode_id, file.file_version)
                        .await;
                    return Err(error);
                }
                Err(error) => return Err(error),
            }
        }
        Ok(data.into())
    }

    /// Reads the whole file; see [`OpenFile::read_at`]. Should the file have
    /// been overwritten, that is the whole new version.
    pub async fn read_all(&self) -> Result<Bytes> {
        self.read_at(0, u64::MAX).await
    }

    /// The file as a reader for `tokio::io`; see [`OpenFileReader`].
    pub fn reader(&self) -> OpenFileReader {
        OpenFileReader::new(self.clone())
    }

    /// Streams up to `len` bytes starting at `offset`, one piece per block.
    /// A block is only read once the consumer asks for its piece.
    ///
    /// The first piece follows the rule of [`OpenFile::read_at`]: until it is
    /// out, a stale answer starts the range over on the refreshed version.
    /// Once a piece did reach the consumer the version is settled. A later
    /// block answering stale then ends the stream with [`Error::StaleVersion`]
    /// right there, and nothing comes after that error, however often the
    /// consumer asks on: bytes of two versions are never handed out as one
    /// file.
    ///
    /// A start-over moves the stream to a newer version than
    /// [`OpenFile::attr`] reports, cut at that version's end. A caller that
    /// describes the bytes it hands out, by size or ETag, cannot take that
    /// description from the handle's attributes: [`OpenFile::stream`] gives it.
    pub fn read_stream(&self, offset: u64, len: u64) -> BlockStream {
        self.shared(Cursor::new(self, offset, len)).1
    }

    /// Streams up to `len` bytes starting at `offset`, one piece per block
    /// like [`OpenFile::read_stream`], and says which version it settled on.
    ///
    /// This returns once the first piece is in, as `None` when the range holds
    /// nothing; the stream yields the pieces after it. The one start-over a
    /// stream may make happened by then, if it made one: the attributes
    /// returned describe the version every piece belongs to. They may be a
    /// newer version's than [`OpenFile::attr`] reports, with another size.
    ///
    /// Nothing of the range is left on that version, an empty file, or a range
    /// past its end: the first piece is `None` then, and the stream is empty.
    /// No worker was asked then, so the attributes are still the pinned ones.
    pub async fn stream(
        &self,
        offset: u64,
        len: u64,
    ) -> Result<(InodeAttr, Option<Bytes>, BlockStream)> {
        let (settled, mut rest) = self.shared(Cursor::new(self, offset, len));
        // The first piece may still start the stream over, so it is read
        // here: whatever goes wrong with it fails this call.
        let first = rest.next().await.transpose()?;
        let version = settled.get().cloned().unwrap_or_else(|| self.attr.clone());
        Ok((version, first, rest))
    }

    /// A stream of a read whose version is settled already, on a later range
    /// of it: a stale answer fails it, as the stream of the first range would
    /// fail once a piece is out.
    pub fn settled_stream(&self, offset: u64, len: u64) -> BlockStream {
        let mut cursor = Cursor::new(self, offset, len);
        cursor.refreshed = true;
        self.shared(cursor).1
    }

    /// The stream of `cursor`, and the cell the version it settles on lands in.
    fn shared(&self, cursor: Cursor) -> (Arc<OnceLock<InodeAttr>>, BlockStream) {
        let settled = cursor.settled.clone();
        // Fused: asked on after its end, the stream keeps answering that.
        let pieces = Box::pin(
            stream::unfold(Some(cursor), |cursor| async move {
                let mut cursor = cursor?;
                match cursor.next_piece().await? {
                    Ok(piece) => Some((Ok(piece), Some(cursor))),
                    // Nothing follows a failed piece.
                    Err(error) => Some((Err(error), None)),
                }
            })
            .fuse(),
        );
        (settled, pieces)
    }

    /// This file's handle, pinned to `attr` instead: a handle of the same
    /// cluster, for another version of the file.
    pub(crate) fn on_version(&self, attr: InodeAttr) -> Self {
        Self {
            fs: self.fs.clone(),
            attr,
        }
    }
}

/// One streamed read: how far it is, and whether the version can still change.
struct Cursor {
    fs: CacheFileSystem,
    /// The version being read; replaced when the stream starts over.
    file: InodeAttr,
    offset: u64,
    len: u64,
    spans: BlockSpans,
    /// Whether a piece already reached the consumer.
    yielded: bool,
    /// Whether the stream already started over on a refreshed version.
    refreshed: bool,
    /// The version the stream settled on, once it cannot change any more:
    /// after a start-over, or with the first piece out.
    settled: Arc<OnceLock<InodeAttr>>,
}

impl Cursor {
    fn new(file: &OpenFile, offset: u64, len: u64) -> Self {
        Self {
            fs: file.fs.clone(),
            file: file.attr.clone(),
            offset,
            len,
            spans: BlockSpans::new(file.attr.size, file.attr.block_size, offset, len),
            yielded: false,
            refreshed: false,
            settled: Arc::new(OnceLock::new()),
        }
    }

    /// The next piece, `None` once the range is read.
    async fn next_piece(&mut self) -> Option<Result<Bytes>> {
        loop {
            let span = self.spans.next()?;
            match self.fs.inner.read_block(&self.file, span).await {
                Ok(piece) => {
                    if !self.yielded {
                        let _ = self.settled.set(self.file.clone());
                    }
                    self.yielded = true;
                    return Some(Ok(piece));
                }
                // Bytes of the pinned version are out, or the one start-over
                // is spent: splicing another version on would pass two
                // versions of the object off as one file.
                Err(error @ Error::StaleVersion(_)) if self.yielded || self.refreshed => {
                    return Some(Err(error));
                }
                // Not a byte is out yet: read the range again on the new version.
                Err(Error::StaleVersion(_)) => {
                    match self
                        .fs
                        .inner
                        .refresh(self.file.inode_id, self.file.file_version)
                        .await
                    {
                        Ok(file) => self.start_over(file),
                        Err(error) => return Some(Err(error)),
                    }
                }
                Err(error) => return Some(Err(error)),
            }
        }
    }

    fn start_over(&mut self, file: InodeAttr) {
        self.spans = BlockSpans::new(file.size, file.block_size, self.offset, self.len);
        self.file = file;
        self.refreshed = true;
        // No second start-over follows: this is the version, whatever comes out.
        let _ = self.settled.set(self.file.clone());
    }
}

/// One request to a worker: `length` bytes of block `block_idx`, starting
/// `offset_in_block` into the block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct BlockSpan {
    block_idx: BlockIdx,
    offset_in_block: u32,
    length: u32,
}

/// The block requests that read one byte range of a file, in order.
#[derive(Debug, Clone, Copy)]
struct BlockSpans {
    block_size: u64,
    /// Offset of the next request.
    next: u64,
    /// Where the range ends.
    end: u64,
}

impl BlockSpans {
    /// The requests reading `[offset, offset + len)` of a file of `size` bytes.
    /// The range stops at the end of the file, so an empty range is no request.
    fn new(size: u64, block_size: u32, offset: u64, len: u64) -> Self {
        Self {
            block_size: block_size as u64,
            next: offset.min(size),
            end: offset.saturating_add(len).min(size),
        }
    }
}

impl Iterator for BlockSpans {
    type Item = BlockSpan;

    fn next(&mut self) -> Option<BlockSpan> {
        (self.next < self.end).then(|| {
            let into_block = self.next % self.block_size;
            let span = BlockSpan {
                block_idx: (self.next / self.block_size) as BlockIdx,
                offset_in_block: into_block as u32,
                length: (self.end - self.next).min(self.block_size - into_block) as u32,
            };
            self.next += span.length as u64;
            span
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `(block_idx, offset_in_block, length)` of each request reading the range.
    fn spans(size: u64, block_size: u32, offset: u64, len: u64) -> Vec<(BlockIdx, u32, u32)> {
        BlockSpans::new(size, block_size, offset, len)
            .map(|span| (span.block_idx, span.offset_in_block, span.length))
            .collect()
    }

    #[test]
    fn whole_blocks_then_a_short_tail() {
        assert_eq!(
            spans(40, 8, 0, 40),
            [(0, 0, 8), (1, 0, 8), (2, 0, 8), (3, 0, 8), (4, 0, 8)]
        );
        assert_eq!(
            spans(39, 8, 0, u64::MAX),
            [(0, 0, 8), (1, 0, 8), (2, 0, 8), (3, 0, 8), (4, 0, 7)]
        );
    }

    #[test]
    fn ranges_start_and_end_inside_blocks() {
        // Starts inside block 0 and ends inside block 2: three requests.
        assert_eq!(spans(40, 8, 3, 16), [(0, 3, 5), (1, 0, 8), (2, 0, 3)]);
        // Starts and ends inside a block on each side of one boundary.
        assert_eq!(spans(40, 8, 3, 11), [(0, 3, 5), (1, 0, 6)]);
        // One byte on each side of a block boundary, and one byte anywhere else.
        assert_eq!(spans(40, 8, 7, 2), [(0, 7, 1), (1, 0, 1)]);
        assert_eq!(spans(40, 8, 39, 1), [(4, 7, 1)]);
        assert_eq!(spans(40, 8, 0, 1), [(0, 0, 1)]);
        assert_eq!(spans(40, 8, 8, 16), [(1, 0, 8), (2, 0, 8)]);
    }

    #[test]
    fn the_range_stops_at_the_end_of_the_file() {
        // More asked for than there is: the tail only.
        assert_eq!(spans(40, 8, 36, 100), [(4, 4, 4)]);
        // At or past the end: no request at all.
        assert_eq!(spans(40, 8, 40, 100), []);
        assert_eq!(spans(40, 8, 41, 1), []);
        assert_eq!(spans(40, 8, u64::MAX, u64::MAX), []);
        // Neither for an empty file.
        assert_eq!(spans(0, 8, 0, 100), []);
        assert_eq!(spans(0, 8, 0, u64::MAX), []);
        // A length that would overflow stays inside the file.
        assert_eq!(spans(40, 8, 39, u64::MAX), [(4, 7, 1)]);
    }
}
