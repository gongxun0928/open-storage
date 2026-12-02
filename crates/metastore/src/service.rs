use crate::{backend::*, tree::*};
use open_common::{Error, ROOT_INODE_ID};
use open_consensus::RaftNode;
use open_proto::rpc::pb::{
    master::v1::{self as master, mount_service_client::MountServiceClient},
    metastore::v1::*,
};
use open_ufs::{ObjectStore, OpenDalUfs, S3Config};
use std::{
    collections::{HashMap, hash_map::DefaultHasher},
    hash::{Hash, Hasher},
    sync::Arc,
};
use tokio::sync::Mutex;
use tonic::{Request, Response, Status, transport::Channel};
pub type UfsFactory =
    Arc<dyn Fn(&master::MountInfo) -> open_common::Result<Arc<dyn ObjectStore>> + Send + Sync>;
pub fn s3(m: &master::MountInfo) -> open_common::Result<Arc<dyn ObjectStore>> {
    let (ak, sk) = match m.credentials.as_ref().and_then(|c| c.kind.as_ref()) {
        Some(master::ufs_credentials::Kind::AccessKey(k)) => {
            (k.access_key_id.clone(), k.secret_access_key.clone())
        }
        None => (String::new(), String::new()),
        Some(master::ufs_credentials::Kind::Reference(_)) => {
            return Err(Error::Unsupported(
                "no credential reference resolver configured".into(),
            ));
        }
    };
    Ok(Arc::new(OpenDalUfs::s3(&S3Config {
        endpoint: m.endpoint.clone(),
        region: m.region.clone(),
        bucket: m.bucket.clone(),
        prefix: m.prefix.clone(),
        access_key_id: ak,
        secret_access_key: sk,
    })?))
}
pub(crate) fn status(e: Error) -> Status {
    match e {
        Error::NotFound(_) => Status::not_found(e.to_string()),
        Error::InvalidArgument(_) => Status::invalid_argument(e.to_string()),
        _ => Status::unavailable(e.to_string()),
    }
}
pub(crate) fn internal(e: impl std::fmt::Display) -> Status {
    Status::internal(e.to_string())
}
type Rpc<T> = Result<Response<T>, Status>;
#[derive(Default)]
pub struct Cache {
    mounts: HashMap<u32, master::MountInfo>,
    pub(crate) missing: HashMap<(u32, String), std::time::Instant>,
    pub(crate) listed: HashMap<u64, std::time::Instant>,
    pub(crate) swept: Option<std::time::Instant>,
    stores: HashMap<u32, Arc<dyn ObjectStore>>,
}
pub struct Service {
    pub db: Store,
    pub node: RaftNode,
    pub masters: Vec<MountServiceClient<Channel>>,
    pub master_idx: std::sync::atomic::AtomicUsize,
    pub factory: UfsFactory,
    pub cache: Mutex<Cache>,
    pub peers: std::collections::BTreeMap<u64, Channel>,
    pub negative_ttl: std::time::Duration,
    pub listing_ttl: std::time::Duration,
    pub listings: [Mutex<()>; 128],
    pub locks: [Mutex<()>; 128],
}
impl Service {
    pub(crate) async fn sync_mounts(&self) -> Result<tokio::sync::MutexGuard<'_, Cache>, Status> {
        let start = self.master_idx.load(std::sync::atomic::Ordering::Relaxed) % self.masters.len();
        let mut last_err = Status::unavailable("no master endpoints");
        let mut fetched = None;
        for step in 0..self.masters.len() {
            let idx = (start + step) % self.masters.len();
            match self.masters[idx]
                .clone()
                .list_mounts(master::ListMountsRequest {})
                .await
            {
                Ok(resp) => {
                    self.master_idx
                        .store(idx, std::sync::atomic::Ordering::Relaxed);
                    fetched = Some(resp.into_inner().mounts);
                    break;
                }
                Err(err) => last_err = err,
            }
        }
        let mounts: HashMap<_, _> = fetched
            .ok_or(last_err)?
            .into_iter()
            .map(|m| (m.mount_id, m))
            .collect();
        let mut c = self.cache.lock().await;
        let old = std::mem::replace(&mut c.mounts, mounts.clone());
        c.stores
            .retain(|id, _| mounts.get(id).is_some_and(|m| old.get(id) == Some(m)));
        Ok(c)
    }
    async fn registry(&self, id: u32) -> Result<tokio::sync::MutexGuard<'_, Cache>, Status> {
        let c = self.sync_mounts().await?;
        if !c.mounts.contains_key(&id) {
            return Err(Status::not_found("mount missing"));
        }
        Ok(c)
    }
    pub(crate) async fn mount(
        &self,
        id: u32,
    ) -> Result<(master::MountInfo, Arc<dyn ObjectStore>), Status> {
        let mut c = self.registry(id).await?;
        let m = c.mounts[&id].clone();
        let u = match c.stores.get(&id) {
            Some(u) => u.clone(),
            None => {
                let u = (self.factory)(&m).map_err(status)?;
                c.stores.insert(id, u.clone());
                u
            }
        };
        Ok((m, u))
    }
    pub(crate) fn lock(&self, id: u32, path: &str) -> &Mutex<()> {
        let mut h = DefaultHasher::new();
        (id, path).hash(&mut h);
        &self.locks[h.finish() as usize % self.locks.len()]
    }
    async fn read(&self) -> Result<(), Status> {
        self.node
            .ensure_linearizable()
            .await
            .map(|_| ())
            .map_err(|e| Status::unavailable(e.to_string()))
    }
    async fn read_target<T>(
        &self,
        r: &mut Request<T>,
    ) -> Result<Option<meta_service_client::MetaServiceClient<Channel>>, Status> {
        if let Err(err) = self.read().await {
            let metrics = self.node.metrics();
            let leader = metrics.borrow().current_leader;
            if r.metadata().contains_key("x-meta-forwarded") {
                return Err(err);
            }
            let Some(channel) = leader.and_then(|id| self.peers.get(&id)) else {
                return Err(err);
            };
            r.metadata_mut().insert(
                "x-meta-forwarded",
                tonic::metadata::MetadataValue::from_static("1"),
            );
            return Ok(Some(meta_service_client::MetaServiceClient::new(
                channel.clone(),
            )));
        }
        Ok(None)
    }
    pub(crate) fn inode(&self, id: u64) -> open_common::Result<Inode> {
        fetch(self.db.0.lock().as_ref(), &inode_key(id))?
            .ok_or_else(|| Error::NotFound("inode missing".into()))
    }
    async fn attr(&self, n: Inode) -> Result<InodeAttr, Status> {
        let mut a: InodeAttr = n.into();
        if a.mount_id != 0 {
            a.mount_rev = self.registry(a.mount_id).await?.mounts[&a.mount_id].mount_rev;
        }
        Ok(a)
    }
    async fn write(&self, cmd: Command) -> Result<Reply, Status> {
        let result = self
            .node
            .client_write(encode(&cmd).map_err(internal)?)
            .await
            .map_err(|e| Status::unavailable(e.to_string()))?;
        decode::<Outcome>(&result.data)
            .map_err(internal)?
            .map_err(Status::failed_precondition)
    }
    async fn import_path(
        &self,
        m: &master::MountInfo,
        u: &dyn ObjectStore,
        path: &str,
        file: bool,
    ) -> Result<u64, Status> {
        let _guard = self.lock(m.mount_id, path).lock().await;
        self.read().await?;
        let expected = {
            let db = self.db.0.lock();
            let mut id = Some(ROOT_INODE_ID);
            for name in
                std::iter::once(m.name.as_str()).chain(path.split('/').filter(|s| !s.is_empty()))
            {
                let Some(parent) = id else { break };
                id = fetch(db.as_ref(), &child_key(parent, name)).map_err(internal)?;
            }
            id.map(|id| fetch::<Inode>(db.as_ref(), &inode_key(id)))
                .transpose()
                .map_err(internal)?
                .flatten()
                .filter(|n| n.mount == m.mount_id)
                .map_or(0, |n| n.version)
        };
        let object = if file {
            Some(u.stat(path).await.map_err(status)?.into())
        } else {
            None
        };
        self.persist(m, path, expected, object).await
    }

    pub(crate) async fn persist(
        &self,
        m: &master::MountInfo,
        path: &str,
        expected: u64,
        object: Option<Object>,
    ) -> Result<u64, Status> {
        let Reply::Imported(dirs) = self
            .write(Command::Import {
                mount: m.mount_id,
                rev: m.mount_rev,
                name: m.name.clone(),
                block: m.block_size,
                path: path.into(),
                expected,
                object,
            })
            .await?
        else {
            unreachable!()
        };
        Ok(dirs)
    }
}
pub(crate) fn valid(path: &str) -> bool {
    path.is_empty()
        || path
            .split('/')
            .all(|s| !matches!(s, "" | "." | "..") && !s.contains('\0'))
}
#[tonic::async_trait]
impl meta_service_server::MetaService for Service {
    async fn get_attr(&self, mut r: Request<GetAttrRequest>) -> Rpc<InodeAttr> {
        if let Some(mut client) = self.read_target(&mut r).await? {
            return client.get_attr(r).await;
        }
        Ok(Response::new(
            self.attr(self.inode(r.into_inner().inode_id).map_err(status)?)
                .await?,
        ))
    }
    async fn lookup(&self, mut r: Request<LookupRequest>) -> Rpc<InodeAttr> {
        if let Some(mut client) = self.read_target(&mut r).await? {
            return client.lookup(r).await;
        }
        let r = r.into_inner();
        if r.name.is_empty() || r.name.contains('/') || !valid(&r.name) {
            return Err(Status::invalid_argument("invalid entry name"));
        }
        let n = if r.parent_id == ROOT_INODE_ID {
            let m = self
                .sync_mounts()
                .await?
                .mounts
                .values()
                .find(|m| m.name == r.name)
                .cloned()
                .ok_or_else(|| Status::not_found("mount missing"))?;
            self.mount_root(&m).await?
        } else if let Some(n) = self.child(r.parent_id, &r.name).map_err(status)? {
            n
        } else {
            let dir = self.inode(r.parent_id).map_err(status)?;
            if dir.version != 0 {
                return Err(Status::failed_precondition("not a directory"));
            }
            let path = self.child_prefix(&dir).map_err(status)? + &r.name;
            let (m, u) = self.mount(dir.mount).await?;
            self.discover(&m, u.as_ref(), dir.id, &r.name, &path, None)
                .await?
        };
        Ok(Response::new(self.attr(n).await?))
    }
    async fn read_dir(&self, mut r: Request<ReadDirRequest>) -> Rpc<ReadDirResponse> {
        if let Some(mut client) = self.read_target(&mut r).await? {
            return client.read_dir(r).await;
        }
        let r = r.into_inner();
        let dir = self.inode(r.dir_id).map_err(status)?;
        if dir.version != 0 {
            return Err(Status::failed_precondition("not a directory"));
        }
        let limit = if r.limit == 0 {
            256
        } else {
            r.limit.min(4096) as usize
        };
        if dir.id == ROOT_INODE_ID {
            let mut mounts: Vec<_> = self
                .sync_mounts()
                .await?
                .mounts
                .values()
                .filter(|m| m.name > r.page_token)
                .cloned()
                .collect();
            mounts.sort_unstable_by(|a, b| a.name.cmp(&b.name));
            let more = mounts.len() > limit;
            let mut entries = Vec::new();
            for m in mounts.iter().take(limit) {
                let n = self.mount_root(m).await?;
                entries.push(DirEntry {
                    inode_id: n.id,
                    kind: n.kind() as i32,
                    name: n.name,
                });
            }
            let next_page_token = if more {
                entries.last().unwrap().name.clone()
            } else {
                String::new()
            };
            return Ok(Response::new(ReadDirResponse {
                entries,
                next_page_token,
            }));
        }
        self.load_directory(&dir).await?;
        let mut start = child_key(r.dir_id, &r.page_token);
        if !r.page_token.is_empty() {
            start.push(0)
        }
        let db = self.db.0.lock();
        let rows = db
            .scan(&start, &child_key(r.dir_id, ""), limit + 1)
            .map_err(internal)?;
        let more = rows.len() > limit;
        let mut entries = Vec::new();
        for v in rows.into_values().take(limit) {
            let id = decode(&v).map_err(internal)?;
            let n: Inode = fetch(db.as_ref(), &inode_key(id))
                .map_err(internal)?
                .ok_or_else(|| Status::internal("dangling dirent"))?;
            entries.push(DirEntry {
                inode_id: id,
                kind: n.kind() as i32,
                name: n.name,
            });
        }
        let next_page_token = if more {
            entries.last().map(|e| e.name.clone()).unwrap_or_default()
        } else {
            String::new()
        };
        Ok(Response::new(ReadDirResponse {
            entries,
            next_page_token,
        }))
    }
    async fn import(&self, r: Request<ImportRequest>) -> Rpc<ImportResponse> {
        let r = r.into_inner();
        let path = r.ufs_rel_path.strip_suffix('/').unwrap_or(&r.ufs_rel_path);
        if !valid(path) {
            return Err(Status::invalid_argument("invalid relative path"));
        }
        self.read().await?;
        let (m, u) = self.mount(r.mount_id).await?;
        if !path.is_empty() && !r.ufs_rel_path.ends_with('/') {
            match self.import_path(&m, u.as_ref(), path, true).await {
                Ok(dirs) => {
                    return Ok(Response::new(ImportResponse {
                        imported_files: 1,
                        imported_dirs: dirs,
                    }));
                }
                Err(e) if e.code() == tonic::Code::NotFound => {}
                Err(e) => return Err(e),
            }
        }
        let prefix = if path.is_empty() {
            String::new()
        } else {
            format!("{path}/")
        };
        let mut token = None;
        let mut files = 0;
        let mut dirs = 0;
        loop {
            let page = u
                .list_prefix(&prefix, token.as_deref())
                .await
                .map_err(status)?;
            if token.is_none() {
                if page.entries.is_empty() && !path.is_empty() && !r.ufs_rel_path.ends_with('/') {
                    return Err(Status::not_found("object or prefix missing"));
                }
                dirs += self.import_path(&m, u.as_ref(), path, false).await?;
            }
            for entry in page.entries {
                let rel = entry
                    .path
                    .strip_prefix(&prefix)
                    .ok_or_else(|| Status::internal("invalid listing prefix"))?;
                if rel.is_empty() {
                    continue;
                }
                let key = entry.path.trim_end_matches('/');
                if !valid(key) {
                    return Err(Status::failed_precondition("invalid object name"));
                }
                if !r.recursive
                    && let Some((first, _)) = rel.split_once('/')
                {
                    dirs += self
                        .import_path(&m, u.as_ref(), &format!("{prefix}{first}"), false)
                        .await?;
                    continue;
                }
                let file = !entry.path.ends_with('/');
                dirs += self.import_path(&m, u.as_ref(), key, file).await?;
                files += u64::from(file);
            }
            token = page.next_token;
            if token.is_none() {
                break;
            }
        }
        Ok(Response::new(ImportResponse {
            imported_files: files,
            imported_dirs: dirs,
        }))
    }
    async fn refresh(&self, r: Request<RefreshRequest>) -> Rpc<InodeAttr> {
        let r = r.into_inner();
        self.read().await?;
        let n = self.inode(r.inode_id).map_err(status)?;
        if n.version == 0 {
            return Err(Status::failed_precondition("not a file"));
        }
        let _guard = self.lock(n.mount, &n.path).lock().await;
        self.read().await?;
        let n = self.inode(n.id).map_err(status)?;
        if n.version != r.expected_version {
            return Ok(Response::new(n.into()));
        }
        let (m, u) = self.mount(n.mount).await?;
        let object = u.stat(&n.path).await.map_err(status)?.into();
        let Reply::Attr(n) = self
            .write(Command::Refresh {
                id: n.id,
                expected: r.expected_version,
                rev: m.mount_rev,
                object,
            })
            .await?
        else {
            unreachable!()
        };
        Ok(Response::new(n.into()))
    }
}
