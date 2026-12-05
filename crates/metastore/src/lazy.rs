use crate::{
    backend::fetch,
    service::{Service, status, valid},
    tree::{Inode, Object},
};
use open_common::{Error, ROOT_INODE_ID};
use open_proto::rpc::pb::master::v1::MountInfo;
use open_ufs::{ListEntry, ObjectStore};
use std::{sync::Arc, time::Instant};
use tonic::Status;

pub(crate) enum Listed<'a> {
    Directory,
    File(&'a ListEntry),
}

impl Service {
    pub(crate) fn child(&self, parent: u64, name: &str) -> open_common::Result<Option<Inode>> {
        Ok(self
            .child_buf(parent, name, &mut Vec::new())?
            .map(|n| (*n).clone()))
    }
    pub(crate) fn child_buf(
        &self,
        parent: u64,
        name: &str,
        key: &mut Vec<u8>,
    ) -> open_common::Result<Option<Arc<Inode>>> {
        key.clear();
        key.reserve(9 + name.len());
        key.push(b'd');
        key.extend_from_slice(&parent.to_be_bytes());
        key.extend_from_slice(name.as_bytes());
        let id = self
            .db
            .hot
            .child(key, || fetch(self.db.backend.as_ref(), key))?;
        id.map(|id| self.shared_inode(id)).transpose()
    }

    pub(crate) async fn mount_root(&self, m: &MountInfo) -> Result<Inode, Status> {
        Ok((*self.mount_root_buf(m, &mut Vec::new()).await?).clone())
    }
    pub(crate) async fn mount_root_buf(
        &self,
        m: &MountInfo,
        key: &mut Vec<u8>,
    ) -> Result<Arc<Inode>, Status> {
        if let Some(root) = self
            .child_buf(ROOT_INODE_ID, &m.name, key)
            .map_err(status)?
            && root.mount == m.mount_id
        {
            return Ok(root);
        }
        let _guard = self.lock(m.mount_id, "").lock().await;
        if let Some(root) = self
            .child_buf(ROOT_INODE_ID, &m.name, key)
            .map_err(status)?
            && root.mount == m.mount_id
        {
            return Ok(root);
        }
        self.persist(m, "", 0, None).await?;
        self.child_buf(ROOT_INODE_ID, &m.name, key)
            .map_err(status)?
            .ok_or_else(|| Status::internal("missing mount root"))
    }

    // Directory inodes in existing snapshots carry only their parent and name.
    pub(crate) fn child_prefix(&self, dir: &Inode) -> open_common::Result<String> {
        let mut names = Vec::new();
        let mut n = dir.clone();
        while n.parent != ROOT_INODE_ID {
            names.push(n.name);
            n = self.inode(n.parent)?;
        }
        names.reverse();
        names.push(String::new());
        Ok(names.join("/"))
    }

    pub(crate) async fn discover(
        &self,
        m: &MountInfo,
        u: &dyn ObjectStore,
        parent: u64,
        name: &str,
        path: &str,
        listed: Option<Listed<'_>>,
    ) -> Result<Inode, Status> {
        let _guard = self.lock(m.mount_id, path).lock().await;
        if let Some(n) = self.child(parent, name).map_err(status)? {
            return Ok(n);
        }
        let key = (m.mount_id, path.to_owned());
        let object = match listed {
            Some(Listed::Directory) => None,
            Some(Listed::File(entry)) => Some(match &entry.etag {
                Some(etag) => Object {
                    etag: etag.clone(),
                    size: entry.size,
                    mtime: entry.mtime_ms.unwrap_or_default(),
                },
                None => u.stat(path).await.map_err(status)?.into(),
            }),
            None => {
                if self
                    .cache
                    .read()
                    .missing
                    .get(&key)
                    .is_some_and(|t| t.elapsed() < self.negative_ttl)
                {
                    return Err(Status::not_found("entry missing"));
                }
                match u.stat(path).await {
                    Ok(meta) => Some(meta.into()),
                    Err(Error::NotFound(_)) => {
                        let page = u
                            .list_directory(&format!("{path}/"), None)
                            .await
                            .map_err(status)?;
                        if page.entries.is_empty() {
                            let mut cache = self.cache.write();
                            if cache.swept.is_none_or(|t| t.elapsed() >= self.negative_ttl) {
                                cache.missing.retain(|_, t| t.elapsed() < self.negative_ttl);
                                cache.swept = Some(Instant::now());
                            }
                            cache.missing.insert(key, Instant::now());
                            return Err(Status::not_found("entry missing"));
                        }
                        None
                    }
                    Err(err) => return Err(status(err)),
                }
            }
        };
        self.persist(m, path, 0, object).await?;
        self.cache.write().missing.remove(&key);
        self.child(parent, name)
            .map_err(status)?
            .ok_or_else(|| Status::internal("missing committed entry"))
    }

    pub(crate) async fn load_directory(
        &self,
        dir: &Inode,
        materialize: bool,
    ) -> Result<bool, Status> {
        let _guard = self.listings[dir.id as usize % self.listings.len()]
            .lock()
            .await;
        drop(self.registry(dir.mount).await?);
        if self
            .cache
            .read()
            .listed
            .get(&dir.id)
            .is_some_and(|t| t.elapsed() < self.listing_ttl)
        {
            return Ok(true);
        }
        let prefix = self.child_prefix(dir).map_err(status)?;
        let key = crate::tree::listed_key(dir.mount, prefix.trim_end_matches('/'));
        if self
            .db
            .backend
            .get(&key)
            .map_err(crate::service::internal)?
            .is_some()
        {
            return Ok(true);
        }
        if !materialize {
            return Ok(false);
        }
        let (m, u) = self.mount(dir.mount).await?;
        let mut token = None;
        let mut previous = String::new();
        loop {
            let page = u
                .list_directory(&prefix, token.as_deref())
                .await
                .map_err(status)?;
            for entry in page.entries {
                let rel = entry
                    .path
                    .strip_prefix(&prefix)
                    .ok_or_else(|| Status::internal("unexpected listing prefix"))?;
                let (name, kind) = match rel.split_once('/') {
                    Some((name, _)) => (name, Listed::Directory),
                    None => (rel, Listed::File(&entry)),
                };
                if rel.is_empty() {
                    continue;
                }
                if name.is_empty() || !valid(name) {
                    return Err(Status::failed_precondition("invalid object name"));
                }
                if previous == name {
                    continue;
                }
                self.discover(
                    &m,
                    u.as_ref(),
                    dir.id,
                    name,
                    &format!("{prefix}{name}"),
                    Some(kind),
                )
                .await?;
                previous.clear();
                previous.push_str(name);
            }
            token = page.next_token;
            if token.is_none() {
                break;
            }
        }
        self.cache.write().listed.insert(dir.id, Instant::now());
        Ok(true)
    }
}
