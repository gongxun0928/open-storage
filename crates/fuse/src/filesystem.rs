use super::FuseMountConfig;
use fuser::*;
use open_client::{CacheFileSystem, DirEntry, InodeAttr, InodeKind, OpenFile};
use open_common::{Error, ROOT_INODE_ID};
use parking_lot::Mutex;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering as AtomicOrdering},
};
use std::{
    collections::{HashMap, VecDeque},
    ffi::OsStr,
    future::Future,
    time::{Duration, SystemTime},
};

type Posix<T> = Result<T, i32>;
fn errno(error: Error) -> i32 {
    match error {
        Error::NotFound(_) => libc::ENOENT,
        Error::InvalidArgument(_) | Error::OutOfRange(_) => libc::EINVAL,
        Error::Cancelled(_) => libc::EINTR,
        _ => libc::EIO,
    }
}
fn kind(kind: InodeKind) -> FileType {
    match kind {
        InodeKind::Directory => FileType::Directory,
        InodeKind::File => FileType::RegularFile,
    }
}
const SYNTHETIC_INO_BIT: u64 = 1 << 63;
const MAX_CACHED_INODES: usize = 4_096;

fn attr_with_ino(a: &InodeAttr, ino: u64) -> FileAttr {
    let dir = a.kind == InodeKind::Directory;
    let mtime =
        SystemTime::UNIX_EPOCH + Duration::from_millis(a.mtime_ms.unwrap_or(0).max(0) as u64);
    FileAttr {
        ino,
        size: a.size,
        blocks: a.size.div_ceil(512),
        atime: mtime,
        mtime,
        ctime: mtime,
        crtime: mtime,
        kind: kind(a.kind),
        perm: if dir { 0o555 } else { 0o444 },
        nlink: if dir { 2 } else { 1 },
        uid: 0,
        gid: 0,
        rdev: 0,
        blksize: a.block_size.max(4096),
        flags: 0,
    }
}

// The callback bridge uses the same inode and handle operations as the SDK.
trait Metadata: Clone + Send + Sync + 'static {
    type File: File;
    fn lookup(
        &self,
        parent: u64,
        name: &str,
    ) -> impl Future<Output = open_common::Result<InodeAttr>> + Send;
    fn getattr(&self, ino: u64) -> impl Future<Output = open_common::Result<InodeAttr>> + Send;
    fn read_dir(&self, ino: u64)
    -> impl Future<Output = open_common::Result<Vec<DirEntry>>> + Send;
    fn open_attr(&self, attr: InodeAttr) -> open_common::Result<Self::File>;
}
trait File: Clone + Send + Sync + 'static {
    fn attr(&self) -> &InodeAttr;
    fn read_at_pinned(
        &self,
        offset: u64,
        len: u64,
    ) -> impl Future<Output = open_common::Result<bytes::Bytes>> + Send;
}
impl Metadata for CacheFileSystem {
    type File = OpenFile;
    async fn lookup(&self, parent: u64, name: &str) -> open_common::Result<InodeAttr> {
        self.lookup(parent, name).await
    }
    async fn getattr(&self, ino: u64) -> open_common::Result<InodeAttr> {
        self.getattr(ino).await
    }
    async fn read_dir(&self, ino: u64) -> open_common::Result<Vec<DirEntry>> {
        self.read_dir(ino).await
    }
    fn open_attr(&self, attr: InodeAttr) -> open_common::Result<Self::File> {
        self.open_attr(attr)
    }
}
impl File for OpenFile {
    fn attr(&self) -> &InodeAttr {
        self.attr()
    }
    async fn read_at_pinned(&self, offset: u64, len: u64) -> open_common::Result<bytes::Bytes> {
        self.read_at_pinned(offset, len).await
    }
}
pub struct OpenFuseFs {
    bridge: Arc<Bridge<CacheFileSystem>>,
    runtime: tokio::runtime::Handle,
    attr_ttl: Duration,
    entry_ttl: Duration,
}
impl OpenFuseFs {
    pub fn new(client: CacheFileSystem, config: &FuseMountConfig) -> Self {
        Self {
            bridge: Arc::new(Bridge::with_cached_read(client, config.cached_read)),
            runtime: tokio::runtime::Handle::current(),
            attr_ttl: Duration::from_millis(config.attr_ttl_ms),
            entry_ttl: Duration::from_millis(config.entry_ttl_ms),
        }
    }
}
#[derive(Clone)]
struct HandleEntry<F> {
    file: F,
    fuse_ino: u64,
    cached_fuse_ino: Option<u64>,
}
#[derive(Clone)]
struct CachedInode {
    real_ino: u64,
    attr: InodeAttr,
    primed: bool,
    active_cached_handles: usize,
}
struct BridgeState<F> {
    handles: HashMap<u64, HandleEntry<F>>,
    fuse_inodes: HashMap<u64, CachedInode>,
    version_inos: HashMap<(u64, u64, String), u64>,
    fifo_inodes: VecDeque<u64>,
}
impl<F> Default for BridgeState<F> {
    fn default() -> Self {
        Self {
            handles: HashMap::new(),
            fuse_inodes: HashMap::new(),
            version_inos: HashMap::new(),
            fifo_inodes: VecDeque::new(),
        }
    }
}
impl<F> BridgeState<F> {
    fn evict_inactive_if_full(&mut self) {
        let len = self.fifo_inodes.len();
        for _ in 0..len {
            if self.fuse_inodes.len() < MAX_CACHED_INODES {
                break;
            }
            let Some(candidate) = self.fifo_inodes.pop_front() else {
                break;
            };
            if let Some(entry) = self.fuse_inodes.get(&candidate) {
                if entry.active_cached_handles == 0 {
                    let vkey = (
                        entry.real_ino,
                        entry.attr.file_version,
                        entry.attr.etag.clone(),
                    );
                    self.version_inos.remove(&vkey);
                    self.fuse_inodes.remove(&candidate);
                } else {
                    self.fifo_inodes.push_back(candidate);
                }
            }
        }
    }
}
struct Bridge<B: Metadata> {
    client: B,
    cached_read: bool,
    state: Mutex<BridgeState<B::File>>,
    next: AtomicU64,
    next_ino: AtomicU64,
}
impl<B: Metadata> Bridge<B> {
    #[cfg(test)]
    fn new(client: B) -> Self {
        Self::with_cached_read(client, false)
    }
    fn with_cached_read(client: B, cached_read: bool) -> Self {
        Self {
            client,
            cached_read,
            state: Default::default(),
            next: AtomicU64::new(1),
            next_ino: AtomicU64::new(1),
        }
    }
    fn bind_inode(&self, a: &InodeAttr) -> FileAttr {
        if !self.cached_read || a.kind == InodeKind::Directory {
            return attr_with_ino(a, a.inode_id);
        }
        let mut state = self.state.lock();
        let vkey = (a.inode_id, a.file_version, a.etag.clone());
        if let Some(&fuse_ino) = state.version_inos.get(&vkey) {
            if let Some(cached) = state.fuse_inodes.get_mut(&fuse_ino) {
                cached.attr = a.clone();
            }
            return attr_with_ino(a, fuse_ino);
        }
        let fuse_ino = match state.fuse_inodes.get(&a.inode_id) {
            None => a.inode_id,
            Some(existing) if existing.active_cached_handles == 0 && !existing.primed => {
                let old_key = (
                    existing.real_ino,
                    existing.attr.file_version,
                    existing.attr.etag.clone(),
                );
                state.version_inos.remove(&old_key);
                a.inode_id
            }
            Some(_) => SYNTHETIC_INO_BIT | self.next_ino.fetch_add(1, AtomicOrdering::Relaxed),
        };
        if !state.fuse_inodes.contains_key(&fuse_ino) {
            state.evict_inactive_if_full();
            state.fifo_inodes.push_back(fuse_ino);
        }
        state.version_inos.insert(vkey, fuse_ino);
        state.fuse_inodes.insert(
            fuse_ino,
            CachedInode {
                real_ino: a.inode_id,
                attr: a.clone(),
                primed: false,
                active_cached_handles: 0,
            },
        );
        attr_with_ino(a, fuse_ino)
    }
    async fn lookup(&self, parent: u64, name: &OsStr) -> Posix<FileAttr> {
        let name = name.to_str().ok_or(libc::ENOENT)?.to_string();
        let a = self.client.lookup(parent, &name).await.map_err(errno)?;
        Ok(self.bind_inode(&a))
    }
    async fn metadata(&self, ino: u64) -> Posix<FileAttr> {
        if self.cached_read {
            let cached = self.state.lock().fuse_inodes.get(&ino).cloned();
            if let Some(cached) = cached {
                if cached.active_cached_handles > 0 || ino >= SYNTHETIC_INO_BIT {
                    return Ok(attr_with_ino(&cached.attr, ino));
                }
                let current = self.client.getattr(cached.real_ino).await.map_err(errno)?;
                return Ok(attr_with_ino(&current, ino));
            }
            if ino >= SYNTHETIC_INO_BIT {
                return Err(libc::ENOENT);
            }
        }
        Ok(attr_with_ino(
            &self.client.getattr(ino).await.map_err(errno)?,
            ino,
        ))
    }
    async fn entries(&self, ino: u64) -> Posix<Vec<DirEntry>> {
        {
            let fs = &self.client;
            let dir = fs.getattr(ino).await.map_err(errno)?;
            if dir.kind != InodeKind::Directory {
                return Err(libc::ENOTDIR);
            }
            let mut result = vec![
                DirEntry {
                    inode_id: ino,
                    name: ".".into(),
                    kind: InodeKind::Directory,
                },
                DirEntry {
                    inode_id: dir.parent_id.max(ROOT_INODE_ID),
                    name: "..".into(),
                    kind: InodeKind::Directory,
                },
            ];
            result.extend(fs.read_dir(ino).await.map_err(errno)?);
            Ok(result)
        }
    }
    #[cfg(test)]
    async fn open_handle(&self, ino: u64, flags: i32) -> Posix<u64> {
        self.open_handle_with_flags(ino, flags)
            .await
            .map(|(fh, _)| fh)
    }
    async fn open_handle_with_flags(&self, ino: u64, flags: i32) -> Posix<(u64, u32)> {
        check_flags(flags)?;
        let real_ino = if self.cached_read {
            if let Some(cached) = self.state.lock().fuse_inodes.get(&ino) {
                cached.real_ino
            } else if ino < SYNTHETIC_INO_BIT {
                ino
            } else {
                return Err(libc::ESTALE);
            }
        } else {
            ino
        };
        let fs = &self.client;
        let a = fs.getattr(real_ino).await.map_err(errno)?;
        if a.kind == InodeKind::Directory {
            return Err(libc::EISDIR);
        }
        if a.inode_id != real_ino {
            return Err(libc::ESTALE);
        }
        let file = fs.open_attr(a.clone()).map_err(errno)?;
        let fh = self.next.fetch_add(1, AtomicOrdering::Relaxed);
        let mut state = self.state.lock();
        let (open_flags, cached_fuse_ino) = if !self.cached_read {
            (consts::FOPEN_DIRECT_IO, None)
        } else {
            match state.fuse_inodes.get_mut(&ino) {
                Some(cached)
                    if cached.attr.file_version == a.file_version && cached.attr.etag == a.etag =>
                {
                    let flags = if cached.primed {
                        consts::FOPEN_KEEP_CACHE
                    } else {
                        cached.primed = true;
                        0
                    };
                    cached.active_cached_handles += 1;
                    cached.attr = a;
                    (flags, Some(ino))
                }
                Some(cached)
                    if ino == real_ino
                        && cached.active_cached_handles == 0
                        && cached.attr.size == a.size =>
                {
                    let old_key = (
                        cached.real_ino,
                        cached.attr.file_version,
                        cached.attr.etag.clone(),
                    );
                    let new_key = (real_ino, a.file_version, a.etag.clone());
                    cached.attr = a;
                    cached.primed = true;
                    cached.active_cached_handles = 1;
                    state.version_inos.remove(&old_key);
                    state.version_inos.insert(new_key, ino);
                    (0, Some(ino))
                }
                Some(_) => (consts::FOPEN_DIRECT_IO, None),
                None => {
                    state.evict_inactive_if_full();
                    state.fifo_inodes.push_back(ino);
                    let vkey = (real_ino, a.file_version, a.etag.clone());
                    state.version_inos.insert(vkey, ino);
                    state.fuse_inodes.insert(
                        ino,
                        CachedInode {
                            real_ino,
                            attr: a,
                            primed: true,
                            active_cached_handles: 1,
                        },
                    );
                    (0, Some(ino))
                }
            }
        };
        state.handles.insert(
            fh,
            HandleEntry {
                file,
                fuse_ino: ino,
                cached_fuse_ino,
            },
        );
        Ok((fh, open_flags))
    }
    fn release_handle(&self, fh: u64) {
        let mut state = self.state.lock();
        if let Some(entry) = state.handles.remove(&fh)
            && let Some(fuse_ino) = entry.cached_fuse_ino
            && let Some(cached) = state.fuse_inodes.get_mut(&fuse_ino)
        {
            cached.active_cached_handles = cached.active_cached_handles.saturating_sub(1);
        }
    }
    async fn read_range(&self, ino: u64, fh: u64, offset: i64, size: u32) -> Posix<bytes::Bytes> {
        let file = self
            .state
            .lock()
            .handles
            .get(&fh)
            .filter(|h| h.fuse_ino == ino || h.file.attr().inode_id == ino)
            .ok_or(libc::EBADF)?
            .file
            .clone();
        let offset = u64::try_from(offset).map_err(|_| libc::EINVAL)?;
        let len = u64::from(size).min(file.attr().size.saturating_sub(offset));
        if len == 0 {
            return Ok(bytes::Bytes::new());
        }
        file.read_at_pinned(offset, len).await.map_err(errno)
    }
}
fn check_flags(flags: i32) -> Posix<()> {
    if flags & libc::O_ACCMODE != libc::O_RDONLY || flags & libc::O_TRUNC != 0 {
        Err(libc::EROFS)
    } else {
        Ok(())
    }
}

impl Filesystem for OpenFuseFs {
    fn init(&mut self, _: &Request<'_>, config: &mut KernelConfig) -> Result<(), libc::c_int> {
        let _ = config.add_capabilities(consts::FUSE_DO_READDIRPLUS);
        Ok(())
    }
    fn lookup(&mut self, _: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
        let bridge = self.bridge.clone();
        let name = name.to_owned();
        let dir_ttl = self.entry_ttl;
        let cached_read = bridge.cached_read;
        self.runtime.spawn(async move {
            match bridge.lookup(parent, &name).await {
                Ok(a) => {
                    let ttl = if cached_read && a.kind == FileType::RegularFile {
                        Duration::ZERO
                    } else {
                        dir_ttl
                    };
                    reply.entry(&ttl, &a, 0)
                }
                Err(e) => reply.error(e),
            }
        });
    }
    fn getattr(&mut self, _: &Request<'_>, ino: u64, fh: Option<u64>, reply: ReplyAttr) {
        let bridge = self.bridge.clone();
        let ttl = self.attr_ttl;
        self.runtime.spawn(async move {
            let a = match fh {
                Some(fh) => bridge
                    .state
                    .lock()
                    .handles
                    .get(&fh)
                    .filter(|h| h.fuse_ino == ino || h.file.attr().inode_id == ino)
                    .map(|h| attr_with_ino(h.file.attr(), ino))
                    .ok_or(libc::EBADF),
                None => bridge.metadata(ino).await,
            };
            match a {
                Ok(a) => reply.attr(&ttl, &a),
                Err(e) => reply.error(e),
            }
        });
    }
    fn readdir(
        &mut self,
        _: &Request<'_>,
        ino: u64,
        _: u64,
        offset: i64,
        mut reply: ReplyDirectory,
    ) {
        let bridge = self.bridge.clone();
        self.runtime.spawn(async move {
            let Ok(start) = usize::try_from(offset) else {
                return reply.error(libc::EINVAL);
            };
            match bridge.entries(ino).await {
                Ok(entries) => {
                    for (i, e) in entries.iter().enumerate().skip(start) {
                        if reply.add(e.inode_id, (i + 1) as i64, kind(e.kind), &e.name) {
                            break;
                        }
                    }
                    reply.ok()
                }
                Err(e) => reply.error(e),
            }
        });
    }
    fn readdirplus(
        &mut self,
        _: &Request<'_>,
        ino: u64,
        _: u64,
        offset: i64,
        mut reply: ReplyDirectoryPlus,
    ) {
        let bridge = self.bridge.clone();
        let dir_ttl = self.entry_ttl;
        let cached_read = bridge.cached_read;
        self.runtime.spawn(async move {
            let Ok(start) = usize::try_from(offset) else {
                return reply.error(libc::EINVAL);
            };
            match bridge.entries(ino).await {
                Ok(entries) => {
                    for (i, e) in entries.iter().enumerate().skip(start) {
                        let a = match bridge.client.getattr(e.inode_id).await.map_err(errno) {
                            Ok(raw) => bridge.bind_inode(&raw),
                            Err(code) => return reply.error(code),
                        };
                        let ttl = if cached_read && a.kind == FileType::RegularFile {
                            Duration::ZERO
                        } else {
                            dir_ttl
                        };
                        if reply.add(a.ino, (i + 1) as i64, &e.name, &ttl, &a, 0) {
                            break;
                        }
                    }
                    reply.ok()
                }
                Err(e) => reply.error(e),
            }
        });
    }
    fn open(&mut self, _: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
        let bridge = self.bridge.clone();
        self.runtime.spawn(async move {
            match bridge.open_handle_with_flags(ino, flags).await {
                Ok((fh, open_flags)) => reply.opened(fh, open_flags),
                Err(e) => reply.error(e),
            }
        });
    }
    fn read(
        &mut self,
        _: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        size: u32,
        _: i32,
        _: Option<u64>,
        reply: ReplyData,
    ) {
        let bridge = self.bridge.clone();
        self.runtime.spawn(async move {
            match bridge.read_range(ino, fh, offset, size).await {
                Ok(bytes) => reply.data(&bytes),
                Err(e) => reply.error(e),
            }
        });
    }
    fn release(
        &mut self,
        _: &Request<'_>,
        _: u64,
        fh: u64,
        _: i32,
        _: Option<u64>,
        _: bool,
        reply: ReplyEmpty,
    ) {
        self.bridge.release_handle(fh);
        reply.ok()
    }
    fn statfs(&mut self, _: &Request<'_>, _: u64, reply: ReplyStatfs) {
        reply.statfs(0, 0, 0, 0, 0, 4096, 255, 4096)
    }
}

/// Mount the read-only SDK filesystem until shutdown or external unmount.
pub async fn serve(
    config: FuseMountConfig,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> open_common::Result<()> {
    let client = CacheFileSystem::connect(config.client.clone()).await?;
    let fs = OpenFuseFs::new(client, &config);
    let mut opts = vec![MountOption::RO, MountOption::FSName("open-storage".into())];
    if config.allow_other {
        opts.push(MountOption::AllowOther);
    }
    let join_error = |e: tokio::task::JoinError| Error::Internal(e.to_string());
    let mut session =
        tokio::task::spawn_blocking(move || Session::new(fs, &config.mountpoint, &opts))
            .await
            .map_err(join_error)??;
    let mut unmount = session.unmount_callable();
    let mut run = tokio::task::spawn_blocking(move || session.run());
    tokio::select! {
        result=&mut run=>result.map_err(join_error)??,
        _=shutdown=>{
            tokio::task::spawn_blocking(move ||unmount.unmount()).await.map_err(join_error)??;
            run.await.map_err(join_error)??;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    };
    #[derive(Clone, Default)]
    struct Namespace(Arc<AtomicU64>, Option<Arc<tokio::sync::Barrier>>);
    #[derive(Clone)]
    struct Handle(InodeAttr, Arc<AtomicU64>);
    impl File for Handle {
        fn attr(&self) -> &InodeAttr {
            &self.0
        }
        async fn read_at_pinned(&self, off: u64, len: u64) -> open_common::Result<Bytes> {
            if self.1.load(Ordering::Relaxed) != self.0.file_version {
                return Err(Error::StaleVersion("file".into()));
            }
            Ok(Bytes::from_static(b"abcdef").slice(off as usize..(off + len) as usize))
        }
    }
    impl Metadata for Namespace {
        type File = Handle;
        async fn getattr(&self, ino: u64) -> open_common::Result<InodeAttr> {
            if let Some(barrier) = &self.1 {
                barrier.wait().await;
            }
            let (parent, name, kind) = match ino {
                1 => (0, "", InodeKind::Directory),
                2 => (1, "dir", InodeKind::Directory),
                3 => (2, "file", InodeKind::File),
                _ => return Err(Error::NotFound(ino.to_string())),
            };
            Ok(InodeAttr {
                inode_id: ino,
                parent_id: parent,
                name: name.into(),
                kind,
                size: 6,
                block_size: 2,
                etag: "a".into(),
                file_version: self.0.load(Ordering::Relaxed),
                mount_rev: 1,
                mount_id: 1,
                ufs_rel_path: "file".into(),
                mtime_ms: None,
            })
        }
        async fn lookup(&self, parent: u64, name: &str) -> open_common::Result<InodeAttr> {
            match (parent, name) {
                (1, "dir") => self.getattr(2).await,
                (2, "file") => self.getattr(3).await,
                _ => Err(Error::NotFound(name.into())),
            }
        }
        async fn read_dir(&self, ino: u64) -> open_common::Result<Vec<DirEntry>> {
            let child = self.getattr(ino + 1).await?;
            Ok(vec![DirEntry {
                inode_id: child.inode_id,
                name: child.name,
                kind: child.kind,
            }])
        }
        fn open_attr(&self, attr: InodeAttr) -> open_common::Result<Handle> {
            Ok(Handle(attr, self.0.clone()))
        }
    }

    #[tokio::test]
    async fn two_metadata_requests_can_be_in_flight_together() {
        let bridge = Bridge::new(Namespace(
            Default::default(),
            Some(Arc::new(tokio::sync::Barrier::new(2))),
        ));
        let (a, b) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(bridge.metadata(2), bridge.metadata(3))
        })
        .await
        .unwrap();
        assert_eq!((a.unwrap().ino, b.unwrap().ino), (2, 3));
    }

    #[tokio::test]
    async fn directory_traversal_and_pinned_random_reads() {
        let ns = Namespace::default();
        let bridge = Bridge::new(ns.clone());
        {
            let dir = bridge.lookup(1, OsStr::new("dir")).await.unwrap();
            let entries = bridge.entries(dir.ino).await.unwrap();
            assert_eq!(
                entries
                    .iter()
                    .map(|e| (e.inode_id, e.name.as_str()))
                    .collect::<Vec<_>>(),
                [(2, "."), (1, ".."), (3, "file")]
            );
            assert_eq!(
                bridge.lookup(2, OsStr::new("file")).await.unwrap(),
                bridge.metadata(3).await.unwrap()
            );
            assert_eq!(
                bridge.lookup(2, OsStr::new("absent")).await,
                Err(libc::ENOENT)
            );
            assert_eq!(bridge.entries(3).await, Err(libc::ENOTDIR));
            assert_eq!(
                bridge.open_handle(2, libc::O_RDONLY).await,
                Err(libc::EISDIR)
            );
            for flags in [libc::O_WRONLY, libc::O_RDWR, libc::O_TRUNC] {
                assert_eq!(bridge.open_handle(3, flags).await, Err(libc::EROFS));
            }
            let fh = bridge.open_handle(3, libc::O_RDONLY).await.unwrap();
            assert_eq!(bridge.read_range(3, fh, 3, 8).await.unwrap(), "def");
            assert_eq!(bridge.read_range(3, fh, 1, 4).await.unwrap(), "bcde");
            assert!(bridge.read_range(3, fh, 6, 100).await.unwrap().is_empty());
            assert_eq!(bridge.read_range(3, fh, -1, 1).await, Err(libc::EINVAL));
            ns.0.fetch_add(1, Ordering::Relaxed);
            assert_eq!(bridge.read_range(3, fh, 0, 6).await, Err(libc::EIO));
            assert_eq!(errno(Error::StaleVersion("file".into())), libc::EIO);
            let next = bridge.open_handle(3, libc::O_RDONLY).await.unwrap();
            assert_eq!(bridge.read_range(3, next, 0, 6).await.unwrap(), "abcdef");
            bridge.release_handle(fh);
            assert_eq!(bridge.read_range(3, fh, 0, 1).await, Err(libc::EBADF));
        }
    }

    #[tokio::test]
    async fn open_uses_fetched_attr_without_walking_ancestors() {
        use open_client::mock::{Cluster, MockWorker};
        let worker = MockWorker::new();
        let cluster = Cluster::start(1, vec![worker.clone()], 4).await;
        let mount_id = cluster.master.mount("ds");
        let meta = &cluster.meta[0];
        let mut targets = Vec::new();
        for depth in [1usize, 10, 100] {
            let mut parent = ROOT_INODE_ID;
            for step in 0..depth {
                parent = meta.dir(parent, &format!("d-{depth}-{step}"));
            }
            let file_ino = meta.file(parent, "leaf.bin", mount_id, "leaf.bin", 6, 2);
            worker.hold(file_ino, 1, b"abcdef");
            targets.push((depth, parent, file_ino));
        }
        let fs = cluster.connect().await;
        let bridge = Bridge::new(fs);
        for (depth, dir_ino, file_ino) in targets {
            let before = meta.calls().len();
            let fh = bridge.open_handle(file_ino, libc::O_RDONLY).await.unwrap();
            let calls = &meta.calls()[before..];
            assert_eq!(calls, &[format!("get_attr {file_ino}")], "depth={depth}");
            assert_eq!(
                bridge.read_range(file_ino, fh, 0, 6).await.unwrap(),
                "abcdef"
            );
            assert_eq!(
                bridge.open_handle(dir_ino, libc::O_RDONLY).await,
                Err(libc::EISDIR)
            );
        }
        assert_eq!(
            bridge.open_handle(999_999, libc::O_RDONLY).await,
            Err(libc::ENOENT)
        );
    }

    #[tokio::test]
    async fn pinned_reads_avoid_post_read_getattr_and_never_mix_versions() {
        use open_client::mock::{Cluster, FrameStatus, MockWorker};
        let worker = MockWorker::new();
        let cluster = Cluster::start(1, vec![worker.clone()], 4).await;
        let mount_id = cluster.master.mount("ds");
        let meta = &cluster.meta[0];
        let dir = meta.dir(ROOT_INODE_ID, "ds");
        let ino = meta.file(dir, "obj.bin", mount_id, "obj.bin", 6, 2);
        worker.hold(ino, 1, b"v11111");
        let fs = cluster.connect().await;
        let bridge = Bridge::new(fs.clone());

        let fh_v1 = bridge.open_handle(ino, libc::O_RDONLY).await.unwrap();
        let calls_after_open = meta.calls().len();
        for _ in 0..10 {
            assert_eq!(
                bridge.read_range(ino, fh_v1, 0, 6).await.unwrap(),
                Bytes::from_static(b"v11111")
            );
            assert_eq!(
                bridge.read_range(ino, fh_v1, 1, 4).await.unwrap(),
                Bytes::from_static(b"1111")
            );
        }
        assert_eq!(meta.calls().len(), calls_after_open);

        meta.overwrite(ino, 8);
        worker.hold(ino, 2, b"v2222222");
        let refreshed = fs.refresh(ino, 1).await.unwrap();
        assert_eq!(refreshed.file_version, 2);

        let fh_v2 = bridge.open_handle(ino, libc::O_RDONLY).await.unwrap();
        let calls_after_second_open = meta.calls().len();
        assert_eq!(
            bridge.read_range(ino, fh_v1, 0, 6).await.unwrap(),
            Bytes::from_static(b"v11111")
        );
        assert_eq!(
            bridge.read_range(ino, fh_v2, 0, 8).await.unwrap(),
            Bytes::from_static(b"v2222222")
        );
        assert_eq!(meta.calls().len(), calls_after_second_open);

        meta.overwrite(ino, 9);
        worker.hold(ino, 3, b"v33333333");
        worker.fail(ino, 1, 1, FrameStatus::StaleVersion);
        assert_eq!(bridge.read_range(ino, fh_v1, 0, 6).await, Err(libc::EIO));
        worker.fail(ino, 2, 0, FrameStatus::StaleVersion);
        assert_eq!(bridge.read_range(ino, fh_v2, 0, 8).await, Err(libc::EIO));

        let fh_v3 = bridge.open_handle(ino, libc::O_RDONLY).await.unwrap();
        assert_eq!(
            bridge.read_range(ino, fh_v3, 0, 9).await.unwrap(),
            Bytes::from_static(b"v33333333")
        );
    }

    #[tokio::test]
    async fn cached_read_mode_isolates_versions_and_preserves_cache_when_unchanged() {
        use open_client::mock::{Cluster, FrameStatus, MockWorker};
        let worker = MockWorker::new();
        let cluster = Cluster::start(1, vec![worker.clone()], 4).await;
        let mount_id = cluster.master.mount("ds");
        let meta = &cluster.meta[0];
        let dir = meta.dir(ROOT_INODE_ID, "ds");
        let ino = meta.file(dir, "obj.bin", mount_id, "obj.bin", 6, 2);
        worker.hold(ino, 1, b"v11111");
        let fs = cluster.connect().await;

        let direct_bridge = Bridge::with_cached_read(fs.clone(), false);
        let (_, d_flags1) = direct_bridge
            .open_handle_with_flags(ino, libc::O_RDONLY)
            .await
            .unwrap();
        let (_, d_flags2) = direct_bridge
            .open_handle_with_flags(ino, libc::O_RDONLY)
            .await
            .unwrap();
        assert_eq!(d_flags1, consts::FOPEN_DIRECT_IO);
        assert_eq!(d_flags2, consts::FOPEN_DIRECT_IO);

        let cached_bridge = Bridge::with_cached_read(fs.clone(), true);
        let entry_v1 = cached_bridge
            .lookup(dir, OsStr::new("obj.bin"))
            .await
            .unwrap();
        assert_eq!(entry_v1.ino, ino);

        let meta_before_open1 = meta.calls().len();
        let (fh1, flags1) = cached_bridge
            .open_handle_with_flags(entry_v1.ino, libc::O_RDONLY)
            .await
            .unwrap();
        assert_eq!(flags1, 0);
        assert_eq!(meta.calls().len(), meta_before_open1 + 1);
        assert_eq!(
            cached_bridge
                .read_range(entry_v1.ino, fh1, 0, 6)
                .await
                .unwrap(),
            Bytes::from_static(b"v11111")
        );

        let meta_before_open2 = meta.calls().len();
        let (fh2, flags2) = cached_bridge
            .open_handle_with_flags(entry_v1.ino, libc::O_RDONLY)
            .await
            .unwrap();
        assert_eq!(flags2, consts::FOPEN_KEEP_CACHE);
        assert_eq!(meta.calls().len(), meta_before_open2 + 1);
        cached_bridge.release_handle(fh2);

        meta.overwrite(ino, 8);
        worker.hold(ino, 2, b"v2222222");
        let refreshed = fs.refresh(ino, 1).await.unwrap();
        assert_eq!(refreshed.file_version, 2);

        let entry_v2 = cached_bridge
            .lookup(dir, OsStr::new("obj.bin"))
            .await
            .unwrap();
        assert_ne!(entry_v2.ino, entry_v1.ino);
        assert_eq!(entry_v2.size, 8);

        let (fh_v2_a, flags_v2_a) = cached_bridge
            .open_handle_with_flags(entry_v2.ino, libc::O_RDONLY)
            .await
            .unwrap();
        assert_eq!(flags_v2_a, 0);
        let (fh_v2_b, flags_v2_b) = cached_bridge
            .open_handle_with_flags(entry_v2.ino, libc::O_RDONLY)
            .await
            .unwrap();
        assert_eq!(flags_v2_b, consts::FOPEN_KEEP_CACHE);

        assert_eq!(
            cached_bridge
                .read_range(entry_v1.ino, fh1, 0, 6)
                .await
                .unwrap(),
            Bytes::from_static(b"v11111")
        );
        assert_eq!(
            cached_bridge
                .read_range(entry_v2.ino, fh_v2_a, 0, 8)
                .await
                .unwrap(),
            Bytes::from_static(b"v2222222")
        );

        worker.fail(ino, 1, 0, FrameStatus::StaleVersion);
        assert_eq!(
            cached_bridge.read_range(entry_v1.ino, fh1, 0, 6).await,
            Err(libc::EIO)
        );
        assert_eq!(
            cached_bridge
                .read_range(entry_v2.ino, fh_v2_b, 0, 8)
                .await
                .unwrap(),
            Bytes::from_static(b"v2222222")
        );

        cached_bridge.release_handle(fh1);
        cached_bridge.release_handle(fh_v2_a);
        cached_bridge.release_handle(fh_v2_b);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn linux_fuse_mount_cached_read_and_shared_mmap_isolation() {
        use open_client::mock::{Cluster, MockWorker};
        use std::io::Read;
        use std::os::fd::AsRawFd;

        if !std::path::Path::new("/dev/fuse").exists() {
            return;
        }
        let worker = MockWorker::new();
        let cluster = Cluster::start(1, vec![worker.clone()], 4).await;
        let mount_id = cluster.master.mount("ds");
        let meta = &cluster.meta[0];
        let dir = meta.dir(ROOT_INODE_ID, "ds");
        let ino = meta.file(dir, "data.bin", mount_id, "data.bin", 4096, 4096);
        let v1_bytes = vec![b'A'; 4096];
        let v2_bytes = vec![b'B'; 8192];
        worker.hold(ino, 1, &v1_bytes);

        let direct_dir = tempfile::tempdir().unwrap();
        let mut direct_cfg =
            FuseMountConfig::new(direct_dir.path().to_path_buf(), cluster.config.clone());
        direct_cfg.attr_ttl_ms = 0;
        direct_cfg.entry_ttl_ms = 0;
        direct_cfg.cached_read = false;
        let (direct_stop_tx, direct_stop_rx) = tokio::sync::oneshot::channel();
        let direct_path = direct_dir.path().join("ds/data.bin");
        let direct_task = tokio::spawn(async move {
            serve(direct_cfg, async move {
                let _ = direct_stop_rx.await;
            })
            .await
        });
        let mut mounted = false;
        for _ in 0..50 {
            if direct_path.exists() {
                mounted = true;
                break;
            }
            if direct_task.is_finished() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        if !mounted {
            let _ = direct_stop_tx.send(());
            let _ = direct_task.await;
            return;
        }
        let req_before_d1 = worker.requests().len();
        assert_eq!(std::fs::read(&direct_path).unwrap(), v1_bytes);
        let req_after_d1 = worker.requests().len();
        assert_eq!(std::fs::read(&direct_path).unwrap(), v1_bytes);
        let req_after_d2 = worker.requests().len();
        assert!(req_after_d1 > req_before_d1);
        assert!(req_after_d2 > req_after_d1);
        let _ = direct_stop_tx.send(());
        let _ = direct_task.await;

        let cached_dir = tempfile::tempdir().unwrap();
        let mut cached_cfg =
            FuseMountConfig::new(cached_dir.path().to_path_buf(), cluster.config.clone());
        cached_cfg.attr_ttl_ms = 0;
        cached_cfg.entry_ttl_ms = 1_000;
        cached_cfg.cached_read = true;
        let (cached_stop_tx, cached_stop_rx) = tokio::sync::oneshot::channel();
        let cached_path = cached_dir.path().join("ds/data.bin");
        let cached_task = tokio::spawn(async move {
            let _ = serve(cached_cfg, async move {
                let _ = cached_stop_rx.await;
            })
            .await;
        });
        let mut cached_mounted = false;
        for _ in 0..50 {
            if cached_path.exists() {
                cached_mounted = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(cached_mounted, "cached FUSE mount did not come up");

        let req_before_c1 = worker.requests().len();
        assert_eq!(std::fs::read(&cached_path).unwrap(), v1_bytes);
        let req_after_c1 = worker.requests().len();
        assert_eq!(std::fs::read(&cached_path).unwrap(), v1_bytes);
        let req_after_c2 = worker.requests().len();
        assert!(req_after_c1 > req_before_c1);
        assert_eq!(req_after_c2, req_after_c1);

        let f1 = std::fs::File::open(&cached_path).unwrap();
        let ptr1 = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                4096,
                libc::PROT_READ,
                libc::MAP_SHARED,
                f1.as_raw_fd(),
                0,
            )
        };
        assert_ne!(ptr1, libc::MAP_FAILED);
        let mapped1 = unsafe { std::slice::from_raw_parts(ptr1 as *const u8, 4096) };
        assert_eq!(mapped1, &v1_bytes[..]);

        let fs = cluster.connect().await;
        meta.overwrite(ino, 8192);
        worker.hold(ino, 2, &v2_bytes);
        fs.refresh(ino, 1).await.unwrap();

        let mut f2 = std::fs::File::open(&cached_path).unwrap();
        let mut buf2 = Vec::new();
        f2.read_to_end(&mut buf2).unwrap();
        assert_eq!(buf2, v2_bytes);
        assert_eq!(mapped1, &v1_bytes[..]);

        unsafe {
            libc::munmap(ptr1, 4096);
        }
        drop(f1);
        drop(f2);
        let _ = cached_stop_tx.send(());
        let _ = cached_task.await;
    }
}
