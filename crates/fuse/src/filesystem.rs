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
    collections::HashMap,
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
fn attr(a: &InodeAttr) -> FileAttr {
    let dir = a.kind == InodeKind::Directory;
    let mtime =
        SystemTime::UNIX_EPOCH + Duration::from_millis(a.mtime_ms.unwrap_or(0).max(0) as u64);
    FileAttr {
        ino: a.inode_id,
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
            bridge: Arc::new(Bridge::new(client)),
            runtime: tokio::runtime::Handle::current(),
            attr_ttl: Duration::from_millis(config.attr_ttl_ms),
            entry_ttl: Duration::from_millis(config.entry_ttl_ms),
        }
    }
}
struct Bridge<B: Metadata> {
    client: B,
    handles: Mutex<HashMap<u64, B::File>>,
    next: AtomicU64,
}
impl<B: Metadata> Bridge<B> {
    fn new(client: B) -> Self {
        Self {
            client,
            handles: Default::default(),
            next: AtomicU64::new(1),
        }
    }
    async fn lookup(&self, parent: u64, name: &OsStr) -> Posix<FileAttr> {
        let name = name.to_str().ok_or(libc::ENOENT)?.to_string();
        Ok(attr(
            &self.client.lookup(parent, &name).await.map_err(errno)?,
        ))
    }
    async fn metadata(&self, ino: u64) -> Posix<FileAttr> {
        Ok(attr(&self.client.getattr(ino).await.map_err(errno)?))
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
    async fn open_handle(&self, ino: u64, flags: i32) -> Posix<u64> {
        check_flags(flags)?;
        let file = {
            let fs = &self.client;
            let a = fs.getattr(ino).await.map_err(errno)?;
            if a.kind == InodeKind::Directory {
                return Err(libc::EISDIR);
            }
            if a.inode_id != ino {
                return Err(libc::ESTALE);
            }
            fs.open_attr(a).map_err(errno)?
        };
        let fh = self.next.fetch_add(1, AtomicOrdering::Relaxed);
        self.handles.lock().insert(fh, file);
        Ok(fh)
    }
    async fn read_range(&self, ino: u64, fh: u64, offset: i64, size: u32) -> Posix<bytes::Bytes> {
        let file = self
            .handles
            .lock()
            .get(&fh)
            .filter(|f| f.attr().inode_id == ino)
            .ok_or(libc::EBADF)?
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
        let ttl = self.entry_ttl;
        self.runtime.spawn(async move {
            match bridge.lookup(parent, &name).await {
                Ok(a) => reply.entry(&ttl, &a, 0),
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
                    .handles
                    .lock()
                    .get(&fh)
                    .filter(|f| f.attr().inode_id == ino)
                    .map(|f| attr(f.attr()))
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
        let ttl = self.entry_ttl;
        self.runtime.spawn(async move {
            let Ok(start) = usize::try_from(offset) else {
                return reply.error(libc::EINVAL);
            };
            match bridge.entries(ino).await {
                Ok(entries) => {
                    for (i, e) in entries.iter().enumerate().skip(start) {
                        let a = match bridge.metadata(e.inode_id).await {
                            Ok(a) => a,
                            Err(code) => return reply.error(code),
                        };
                        if reply.add(e.inode_id, (i + 1) as i64, &e.name, &ttl, &a, 0) {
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
            match bridge.open_handle(ino, flags).await {
                Ok(fh) => reply.opened(fh, consts::FOPEN_DIRECT_IO),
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
        self.bridge.handles.lock().remove(&fh);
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
            bridge.handles.lock().remove(&fh);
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
}
