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
    /// Last metadata publication, including a Refresh confirming the same ETag.
    pub published_at: u64,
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
    pub fn revision(&self) -> Revision {
        Revision {
            version: self.version,
            published_at: self.published_at,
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
// A same-ETag Refresh leaves the public version unchanged but still invalidates
// older observations. Both values are compared before publishing an import.
#[derive(Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Revision {
    pub version: u64,
    pub published_at: u64,
}
#[derive(Clone, Serialize, Deserialize)]
pub struct ImportEntry {
    pub mount: u32,
    pub rev: u64,
    pub name: String,
    pub block: u32,
    pub path: String,
    pub expected: Revision,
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
    // Append only. Earlier bincode discriminants are part of the Raft log.
    Volume(crate::volume::Mutation),
    Native(Box<crate::native::Mutation>),
    NativeBatch(Vec<crate::native::Mutation>),
}
#[derive(Serialize, Deserialize)]
pub enum Reply {
    Imported(u64),
    Attr(Inode),
    Volume(crate::volume::State),
    Native(Box<crate::native::Answer>),
    NativeBatch(Vec<Result<open_proto::rpc::pb::native::v1::Plan, String>>),
}
pub type Outcome = Result<Reply, String>;
fn update(n: &mut Inode, o: Object, rev: u64, index: u64) {
    if n.version == 0 || n.etag != o.etag {
        n.version += 1;
    }
    n.published_at = index;
    n.etag = o.etag;
    n.mtime = o.mtime;
    n.size = o.size;
    n.rev = rev.max(n.rev)
}
pub fn listed_key(mount: u32, path: &str) -> Vec<u8> {
    [b"listed".as_slice(), &mount.to_be_bytes(), path.as_bytes()].concat()
}
fn staged<T: serde::de::DeserializeOwned>(
    db: &dyn ReadView,
    batch: &Records,
    key: &[u8],
) -> io::Result<Option<T>> {
    match batch.get(key) {
        Some(v) => decode(v).map(Some),
        None => fetch(db, key),
    }
}
pub fn apply(
    db: &dyn ReadView,
    batch: &mut Records,
    index: u64,
    cmd: Command,
) -> io::Result<Outcome> {
    match cmd {
        Command::NativeBatch(ops) => crate::native::apply_batch(db, batch, ops),
        Command::Native(op) => crate::native::apply(db, batch, *op),
        Command::Volume(op) => {
            if db.get(crate::native::GATE)?.is_some() {
                return Ok(Err("use native mount controls".into()));
            }
            crate::volume::apply(db, batch, op)
        }
        Command::Listed { mount, paths } => {
            for path in paths {
                batch.insert(listed_key(mount, &path), Vec::new());
            }
            Ok(Ok(Reply::Imported(0)))
        }
        Command::ImportBatch(mut entries) => {
            Ok(import(db, batch, index, &mut entries)?.map(Imported::reply))
        }
        Command::Import(mut entry) => {
            Ok(import(db, batch, index, std::slice::from_mut(&mut entry))?.map(Imported::reply))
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
                update(&mut n, object, rev, index);
                batch.insert(inode_key(id).to_vec(), encode(&n)?);
            }
            Ok(Ok(Reply::Attr(n)))
        }
    }
}

pub(crate) struct Imported {
    dirs: u64,
    // If present, every pre-existing inode and dentry is unchanged.
    pub first_new: Option<u64>,
}

impl Imported {
    pub fn reply(self) -> Reply {
        Reply::Imported(self.dirs)
    }
}

// Only adjacent siblings in one atomic command share a resolved parent. A
// different mount (including a rebound name) always starts at the root.
pub(crate) fn import(
    db: &dyn ReadView,
    batch: &mut Records,
    index: u64,
    entries: &mut [ImportEntry],
) -> io::Result<Result<Imported, String>> {
    let mut next =
        staged::<u64>(db, batch, b"next")?.ok_or_else(|| io::Error::other("missing allocator"))?;
    let first = next;
    let mut first_new = Some(first);
    let mut dirs = 0;
    for siblings in entries.chunk_by_mut(|a, b| {
        !a.path.is_empty()
            && !b.path.is_empty()
            && a.mount == b.mount
            && a.name == b.name
            && a.path.rsplit_once('/').map(|(p, _)| p) == b.path.rsplit_once('/').map(|(p, _)| p)
    }) {
        let mut directory = ROOT_INODE_ID;
        for entry in siblings {
            let mount = entry.mount;
            let path = &entry.path;
            let mut parent = directory;
            let tail = if parent == ROOT_INODE_ID {
                path.as_str()
            } else {
                path.rsplit('/').next().unwrap()
            };
            let mut components = (parent == ROOT_INODE_ID)
                .then_some(entry.name.as_str())
                .into_iter()
                .chain(tail.split('/').filter(|v| !v.is_empty()))
                .peekable();
            while let Some(component) = components.next() {
                let object = if components.peek().is_none() {
                    directory = parent;
                    entry.object.take()
                } else {
                    None
                };
                let file = object.is_some();
                let key = child_key(parent, component);
                let existing = if let Some(id) = staged::<u64>(db, batch, &key)? {
                    let n = staged::<Inode>(db, batch, &inode_key(id))?
                        .ok_or_else(|| io::Error::other("dangling directory entry"))?;
                    // A deleted mount name may be rebound to a newer id. A delayed
                    // command from the old mount must never reclaim it.
                    if parent == ROOT_INODE_ID && n.mount < mount {
                        first_new = None;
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
                    // Existing directories carry no changes on import.
                    if !file {
                        parent = n.id;
                        continue;
                    }
                    // Updating an existing file can change any cached attribute.
                    first_new = None;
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
                        rev: entry.rev,
                        ..Inode::default()
                    }
                };
                if let Some(object) = object {
                    if inode.revision() != entry.expected {
                        return Ok(Err("concurrent import".into()));
                    }
                    if inode.version == 0 {
                        inode.block = entry.block;
                        inode.path = path.clone();
                    }
                    update(&mut inode, object, entry.rev, index);
                }
                parent = inode.id;
                batch.insert(inode_key(parent).to_vec(), encode(&inode)?);
            }
        }
    }
    if next != first {
        batch.insert(b"next".to_vec(), encode(&next)?);
    }
    Ok(Ok(Imported { dirs, first_new }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use open_common::MetaBackend;

    fn file(mount: u32, path: &str) -> ImportEntry {
        ImportEntry {
            mount,
            rev: 1,
            name: "ds".into(),
            block: 65536,
            path: path.into(),
            expected: Revision::default(),
            object: Some(Object {
                etag: path.into(),
                size: 42,
                mtime: 1,
            }),
        }
    }

    #[test]
    fn siblings_cannot_cross_parent_or_mount_boundaries() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(MetaBackend::Memory, dir.path()).unwrap();
        let db = store.backend.as_ref();
        let mut rows = Records::new();
        let mut entries = [
            file(1, "a/old"),
            file(2, "a/one"),
            file(2, "a/two"),
            file(2, "b/one"),
            file(2, "a/three"),
        ];
        assert!(matches!(
            import(db, &mut rows, 1, &mut entries).unwrap(),
            Ok(Imported {
                dirs: 5,
                first_new: None
            })
        ));
        let child = |id, name: &str| staged::<u64>(db, &rows, &child_key(id, name)).unwrap();
        let mount = child(ROOT_INODE_ID, "ds").unwrap();
        let a = child(mount, "a").unwrap();
        let b = child(mount, "b").unwrap();
        assert!(child(a, "old").is_none());
        for (parent, name) in [(a, "one"), (a, "two"), (a, "three"), (b, "one")] {
            let id = child(parent, name).unwrap();
            let inode = staged::<Inode>(db, &rows, &inode_key(id)).unwrap().unwrap();
            assert_eq!((inode.parent, inode.mount, inode.version), (parent, 2, 1));
        }
        assert!(child(b, "three").is_none());
        let stale = Command::Import(file(1, "a/stale"));
        assert!(matches!(apply(db,&mut rows,2,stale).unwrap(),Err(e) if e=="namespace conflict"));
    }
}
