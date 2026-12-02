//! Read-only probe exposing /probe. Synchronous FUSE callbacks hand reads to a bounded queue.
use fuser::{
    FileAttr, FileType, Filesystem, MountOption, ReplyAttr, ReplyData, ReplyDirectory, ReplyEntry,
    ReplyOpen, Request,
};
use std::{
    ffi::OsStr,
    io,
    path::Path,
    time::{Duration, SystemTime},
};
use tokio::sync::{mpsc, oneshot};
const CONTENT: &[u8] = b"open-storage probe\n";
const TTL: Duration = Duration::from_secs(1);
const ENTRIES: [(u64, FileType, &str); 3] = [
    (1, FileType::Directory, "."),
    (1, FileType::Directory, ".."),
    (2, FileType::RegularFile, "probe"),
];

struct Read {
    offset: usize,
    size: usize,
    reply: oneshot::Sender<&'static [u8]>,
}
pub struct ProbeFs {
    reads: mpsc::Sender<Read>,
}
impl ProbeFs {
    pub fn new() -> io::Result<Self> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let (reads, mut queue) = mpsc::channel::<Read>(8);
        std::thread::Builder::new()
            .name("fuse-probe".into())
            .spawn(move || {
                runtime.block_on(async move {
                    while let Some(read) = queue.recv().await {
                        let start = read.offset.min(CONTENT.len());
                        let end = start.saturating_add(read.size).min(CONTENT.len());
                        let _ = read.reply.send(&CONTENT[start..end]);
                    }
                })
            })?;
        Ok(Self { reads })
    }

    fn read_range(&self, ino: u64, offset: i64, size: u32) -> Result<&'static [u8], i32> {
        match ino {
            1 => return Err(libc::EISDIR),
            2 => {}
            _ => return Err(libc::ENOENT),
        }
        let offset = usize::try_from(offset).map_err(|_| libc::EINVAL)?;
        let (reply, rx) = oneshot::channel();
        self.reads
            .blocking_send(Read {
                offset,
                size: size as usize,
                reply,
            })
            .map_err(|_| libc::EIO)?;
        rx.blocking_recv().map_err(|_| libc::EIO)
    }
}
fn attr(ino: u64) -> Option<FileAttr> {
    let (kind, perm, size, nlink) = match ino {
        1 => (FileType::Directory, 0o555, 0, 2),
        2 => (FileType::RegularFile, 0o444, CONTENT.len() as u64, 1),
        _ => return None,
    };
    let time = SystemTime::UNIX_EPOCH;
    Some(FileAttr {
        ino,
        size,
        blocks: size.div_ceil(512),
        atime: time,
        mtime: time,
        ctime: time,
        crtime: time,
        kind,
        perm,
        nlink,
        uid: 0,
        gid: 0,
        rdev: 0,
        blksize: 4096,
        flags: 0,
    })
}

impl Filesystem for ProbeFs {
    fn lookup(&mut self, _: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
        if parent == 1 && name == "probe" {
            reply.entry(&TTL, &attr(2).unwrap(), 0)
        } else {
            reply.error(libc::ENOENT)
        }
    }
    fn getattr(&mut self, _: &Request<'_>, ino: u64, _: Option<u64>, reply: ReplyAttr) {
        if let Some(a) = attr(ino) {
            reply.attr(&TTL, &a)
        } else {
            reply.error(libc::ENOENT)
        }
    }
    fn readdir(
        &mut self,
        _: &Request<'_>,
        ino: u64,
        _: u64,
        offset: i64,
        mut reply: ReplyDirectory,
    ) {
        if ino != 1 {
            reply.error(if ino == 2 {
                libc::ENOTDIR
            } else {
                libc::ENOENT
            });
            return;
        }
        let Ok(start) = usize::try_from(offset) else {
            reply.error(libc::EINVAL);
            return;
        };
        for (idx, (ino, kind, name)) in ENTRIES.iter().enumerate().skip(start) {
            if reply.add(*ino, (idx + 1) as i64, *kind, name) {
                break;
            }
        }
        reply.ok()
    }
    fn open(&mut self, _: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
        match ino {
            1 => reply.error(libc::EISDIR),
            2 if flags & libc::O_ACCMODE == libc::O_RDONLY && flags & libc::O_TRUNC == 0 => {
                reply.opened(0, 0)
            }
            2 => reply.error(libc::EROFS),
            _ => reply.error(libc::ENOENT),
        }
    }
    fn read(
        &mut self,
        _: &Request<'_>,
        ino: u64,
        _: u64,
        offset: i64,
        size: u32,
        _: i32,
        _: Option<u64>,
        reply: ReplyData,
    ) {
        match self.read_range(ino, offset, size) {
            Ok(bytes) => reply.data(bytes),
            Err(e) => reply.error(e),
        }
    }
}

pub fn mount_probe(path: impl AsRef<Path>) -> io::Result<()> {
    fuser::mount2(
        ProbeFs::new()?,
        path,
        &[MountOption::RO, MountOption::FSName("open-probe".into())],
    )
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn probe_reads_and_eof() {
        let fs = ProbeFs::new().unwrap();
        assert_eq!(attr(2).unwrap().size, CONTENT.len() as u64);
        assert_eq!(fs.read_range(2, 5, 7).unwrap(), b"storage");
        assert!(fs.read_range(2, 100, 10).unwrap().is_empty());
        assert_eq!(fs.read_range(2, -1, 10), Err(libc::EINVAL));
        assert_eq!(fs.read_range(1, 0, 10), Err(libc::EISDIR));
    }
}

/// Configuration for mounting `CacheFileSystem` via read-only FUSE.
#[derive(Debug, Clone)]
pub struct FuseMountConfig {
    pub mountpoint: std::path::PathBuf,
    pub client: open_common::ClientConfig,
    pub attr_ttl_ms: u64,
    pub entry_ttl_ms: u64,
    pub allow_other: bool,
}

impl FuseMountConfig {
    pub fn new(mountpoint: std::path::PathBuf, client: open_common::ClientConfig) -> Self {
        Self {
            mountpoint,
            client,
            attr_ttl_ms: 1_000,
            entry_ttl_ms: 1_000,
            allow_other: false,
        }
    }
}

/// Mount `CacheFileSystem` at `config.mountpoint` until `shutdown` resolves.
pub async fn serve(
    _config: FuseMountConfig,
    _shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> open_common::Result<()> {
    Err(open_common::Error::Unsupported(
        "open-fuse CacheFileSystem mount not yet implemented".into(),
    ))
}
