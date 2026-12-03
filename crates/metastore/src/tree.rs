use crate::backend::*;
use open_common::ROOT_INODE_ID;
use open_proto::rpc::pb::metastore::v1::{InodeAttr, InodeType};
use serde::{Deserialize, Serialize};
use std::io;

#[derive(Default, Clone, Serialize, Deserialize)]
pub struct Inode {
    pub id: u64,
    pub parent: u64,
    pub name: String,
    pub mount: u32,
    pub rev: u64,
    pub path: String,
    pub version: u64,
    pub etag: String,
    pub size: u64,
    pub mtime: i64,
    pub block: u32,
}
impl Inode {
    pub fn root() -> Self {
        Self {
            id: ROOT_INODE_ID,
            ..Self::default()
        }
    }
    pub fn kind(&self) -> InodeType {
        if self.version == 0 {
            InodeType::Directory
        } else {
            InodeType::File
        }
    }
}
impl From<Inode> for InodeAttr {
    fn from(n: Inode) -> Self {
        Self {
            kind: n.kind() as i32,
            inode_id: n.id,
            parent_id: n.parent,
            name: n.name,
            mount_id: n.mount,
            mount_rev: n.rev,
            ufs_rel_path: n.path,
            file_version: n.version,
            etag: n.etag,
            size: n.size,
            mtime_ms: n.mtime,
            block_size: n.block,
        }
    }
}
#[derive(Clone, Serialize, Deserialize)]
pub struct Object {
    pub etag: String,
    pub size: u64,
    pub mtime: i64,
}
impl From<open_ufs::ObjectMeta> for Object {
    fn from(v: open_ufs::ObjectMeta) -> Self {
        Self {
            etag: v.etag,
            size: v.size,
            mtime: v.mtime_ms.unwrap_or_default(),
        }
    }
}
#[derive(Clone, Serialize, Deserialize)]
pub struct ImportEntry {
    pub mount: u32,
    pub rev: u64,
    pub name: String,
    pub block: u32,
    pub path: String,
    pub expected: u64,
    pub object: Option<Object>,
}
#[derive(Serialize, Deserialize)]
pub enum Command {
    Import(ImportEntry),
    Refresh {
        id: u64,
        expected: u64,
        rev: u64,
        object: Object,
    },
    ImportBatch(Vec<ImportEntry>),
    Listed {
        mount: u32,
        paths: Vec<String>,
    },
}
#[derive(Serialize, Deserialize)]
pub enum Reply {
    Imported(u64),
    Attr(Inode),
}
pub type Outcome = Result<Reply, String>;
fn update(n: &mut Inode, o: Object, rev: u64) {
    if n.version == 0 || n.etag != o.etag {
        n.version += 1;
    }
    n.etag = o.etag;
    n.mtime = o.mtime;
    n.size = o.size;
    n.rev = rev.max(n.rev)
}
pub fn listed_key(mount: u32, path: &str) -> Vec<u8> {
    [b"listed".as_slice(), &mount.to_be_bytes(), path.as_bytes()].concat()
}
fn staged<T: serde::de::DeserializeOwned>(
    db: &dyn MetaBackendStore,
    batch: &Records,
    key: &[u8],
) -> io::Result<Option<T>> {
    match batch.get(key) {
        Some(v) => decode(v).map(Some),
        None => fetch(db, key),
    }
}
pub fn apply(db: &dyn MetaBackendStore, batch: &mut Records, cmd: Command) -> io::Result<Outcome> {
    match cmd {
        Command::Listed { mount, paths } => {
            for path in paths {
                batch.insert(listed_key(mount, &path), Vec::new());
            }
            Ok(Ok(Reply::Imported(0)))
        }
        Command::ImportBatch(commands) => {
            let mut dirs = 0;
            for command in commands {
                match apply(db, batch, Command::Import(command))? {
                    Ok(Reply::Imported(n)) => dirs += n,
                    Ok(_) => return Ok(Err("invalid import batch".into())),
                    Err(e) => return Ok(Err(e)),
                }
            }
            Ok(Ok(Reply::Imported(dirs)))
        }
        Command::Refresh {
            id,
            expected,
            object,
            rev,
        } => {
            let Some(mut n) = fetch::<Inode>(db, &inode_key(id))? else {
                return Ok(Err("file missing".into()));
            };
            if n.version == expected && n.version != 0 {
                update(&mut n, object, rev);
                batch.insert(inode_key(id).to_vec(), encode(&n)?);
            }
            Ok(Ok(Reply::Attr(n)))
        }
        Command::Import(ImportEntry {
            mount,
            rev,
            name,
            block,
            path,
            expected,
            mut object,
        }) => {
            let mut parent = ROOT_INODE_ID;
            let mut next = staged::<u64>(db, batch, b"next")?
                .ok_or_else(|| io::Error::other("missing allocator"))?;
            let mut dirs = 0;
            let mut components = std::iter::once(name.as_str())
                .chain(path.split('/').filter(|v| !v.is_empty()))
                .peekable();
            while let Some(component) = components.next() {
                let file = components.peek().is_none() && object.is_some();
                let key = child_key(parent, component);
                let existing = if let Some(id) = staged::<u64>(db, batch, &key)? {
                    let n = staged::<Inode>(db, batch, &inode_key(id))?
                        .ok_or_else(|| io::Error::other("dangling directory entry"))?;
                    // A deleted mount name may be rebound to a newer id. A delayed
                    // command from the old mount must never reclaim it.
                    if parent == ROOT_INODE_ID && n.mount < mount {
                        None
                    } else {
                        Some(n)
                    }
                } else {
                    None
                };
                let mut inode = if let Some(n) = existing {
                    if n.mount != mount || (n.version != 0) != file {
                        return Ok(Err("namespace conflict".into()));
                    }
                    n
                } else {
                    let id = next;
                    next = next
                        .checked_add(1)
                        .ok_or_else(|| io::Error::other("inode IDs exhausted"))?;
                    batch.insert(key, encode(&id)?);
                    if !file {
                        dirs += 1;
                    }
                    Inode {
                        id,
                        parent,
                        name: component.into(),
                        mount,
                        rev,
                        ..Inode::default()
                    }
                };
                if file {
                    if inode.version != expected {
                        return Ok(Err("concurrent import".into()));
                    }
                    if inode.version == 0 {
                        inode.block = block;
                        inode.path = path.clone();
                    }
                    update(&mut inode, object.take().unwrap(), rev);
                }
                parent = inode.id;
                batch.insert(inode_key(parent).to_vec(), encode(&inode)?);
            }
            batch.insert(b"next".to_vec(), encode(&next)?);
            Ok(Ok(Reply::Imported(dirs)))
        }
    }
}
