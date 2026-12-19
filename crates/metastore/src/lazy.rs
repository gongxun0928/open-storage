use crate::{
    backend::{child_key, fetch},
    service::{Local, internal, status, valid},
    tree::Inode,
};
use open_common::{Error, ROOT_INODE_ID};
use open_proto::rpc::pb::master::v1::MountInfo;
use open_ufs::{ListEntry, ObjectStore};
use std::{sync::Arc, time::Instant};
use tonic::Status;

// Only this contiguous range has been enumerated. A point lookup outside
// it may have persisted a child without discovering any of its neighbours.
#[derive(Clone)]
pub(crate) struct Coverage {
    at: Instant,
    after: String,
    // Relative UFS key, including the trailing slash on a directory. None = EOF.
    through: Option<String>,
}

pub(crate) enum Listing {
    Forward,
    Ready(Option<String>),
}

impl Local<'_> {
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
        self.persist(m, "", Default::default(), None).await?;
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
    ) -> Result<Inode, Status> {
        let _guard = self.lock(m.mount_id, path).lock().await;
        if let Some(n) = self.child(parent, name).map_err(status)? {
            return Ok(n);
        }
        let key = (m.mount_id, path.to_owned());
        if self
            .cache
            .read()
            .missing
            .get(&key)
            .is_some_and(|t| t.elapsed() < self.negative_ttl)
        {
            return Err(Status::not_found("entry missing"));
        }
        let object = match u.stat(path).await {
            Ok(meta) => Some(meta.into()),
            Err(Error::NotFound(_)) => {
                if !u.has_prefix(&format!("{path}/")).await.map_err(status)? {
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
        };
        if let Err(e) = self.persist(m, path, Default::default(), object).await {
            // A page may have populated this child while the point lookup
            // was waiting on UFS.
            if e.code() != tonic::Code::FailedPrecondition
                || self.child(parent, name).map_err(status)?.is_none()
            {
                return Err(e);
            }
        }
        self.cache.write().missing.remove(&key);
        self.child(parent, name)
            .map_err(status)?
            .ok_or_else(|| Status::internal("missing committed entry"))
    }

    pub(crate) async fn load_directory(
        &self,
        dir: &Inode,
        after: &str,
        materialize: bool,
    ) -> Result<Listing, Status> {
        let _guard = self.listings[dir.id as usize % self.listings.len()]
            .lock()
            .await;
        drop(self.registry(dir.mount).await?);
        let prefix = self.child_prefix(dir).map_err(status)?;
        let key = crate::tree::listed_key(dir.mount, prefix.trim_end_matches('/'));
        if self.db.backend.get(&key).map_err(internal)?.is_some() {
            return Ok(Listing::Ready(None));
        }
        let mut coverage = self
            .cache
            .read()
            .listed
            .get(&dir.id)
            .filter(|c| {
                c.at.elapsed() < self.listing_ttl
                    && c.after.as_str() <= after
                    && c.through.as_deref().is_none_or(|end| after <= end)
            })
            .cloned();
        let mut start = child_key(dir.id, after);
        if !after.is_empty() {
            start.push(0);
        }
        let base = child_key(dir.id, "");
        loop {
            let mut resume = after;
            if let Some(c) = &coverage {
                let Some(end) = &c.through else {
                    return Ok(Listing::Ready(None));
                };
                // A short page is valid. Never fill it with children discovered
                // by point lookup beyond the known UFS boundary.
                if self
                    .db
                    .backend
                    .scan(&start, &base, 1)
                    .map_err(internal)?
                    .first_key_value()
                    .is_some_and(|(k, _)| &k[base.len()..] <= end.as_bytes())
                {
                    return Ok(Listing::Ready(Some(end.clone())));
                }
                resume = end;
            }
            if !materialize {
                return Ok(Listing::Forward);
            }
            let (m, u) = self.mount(dir.mount).await?;
            let token = (!resume.is_empty()).then(|| format!("{prefix}{resume}"));
            let mut page = u
                .list_directory(&prefix, token.as_deref())
                .await
                .map_err(status)?;
            let through = match page.next_token.take() {
                None => None,
                Some(raw) => {
                    let end = raw
                        .strip_prefix(&prefix)
                        .filter(|end| *end > resume)
                        .ok_or_else(|| Status::internal("invalid UFS directory continuation"))?;
                    // Object keys sort "a-" before "a/", while ReadDir sorts
                    // "a" first. Only prefixes of the boundary key can straddle
                    // that ordering change. Probe those prefixes before publishing.
                    for (i, byte) in end.bytes().enumerate() {
                        if i == 0 || byte >= b'/' {
                            continue;
                        }
                        let name = &end[..i];
                        if name <= resume || !valid(name) {
                            continue;
                        }
                        let path = format!("{prefix}{name}/");
                        if u.has_prefix(&path).await.map_err(status)? {
                            page.entries.push(ListEntry {
                                path,
                                size: 0,
                                etag: None,
                                mtime_ms: None,
                            });
                        }
                    }
                    Some(end.to_owned())
                }
            };
            self.ingest(
                &m,
                u.as_ref(),
                &prefix,
                &mut page,
                crate::import::ImportMode::Lazy,
            )
            .await?;
            let next = Coverage {
                at: coverage.as_ref().map_or_else(Instant::now, |c| c.at),
                after: coverage.map_or_else(|| after.to_owned(), |c| c.after),
                through,
            };
            self.cache.write().listed.insert(dir.id, next.clone());
            coverage = Some(next);
        }
    }
}
