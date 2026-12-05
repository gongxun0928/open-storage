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
    mount_expiry: Option<std::time::Instant>,
    mounts: HashMap<u32, Arc<master::MountInfo>>,
    mount_names: HashMap<String, u32>,
    pub(crate) missing: HashMap<(u32, String), std::time::Instant>,
    pub(crate) listed: HashMap<u64, std::time::Instant>,
    pub(crate) swept: Option<std::time::Instant>,
    stores: HashMap<u32, Arc<dyn ObjectStore>>,
}
type Waiters = Vec<tokio::sync::oneshot::Sender<Result<(u64, u64), Status>>>;
pub struct ReadBatch {
    running: bool,
    pending: Waiters,
    spare: Waiters,
}
impl Default for ReadBatch {
    fn default() -> Self {
        Self {
            running: false,
            pending: Vec::with_capacity(64),
            spare: Vec::with_capacity(64),
        }
    }
}
impl ReadBatch {
    fn enqueue(
        &mut self,
        waiter: tokio::sync::oneshot::Sender<Result<(u64, u64), Status>>,
    ) -> bool {
        self.pending.push(waiter);
        !std::mem::replace(&mut self.running, true)
    }
    fn seal(&mut self, batch: &mut Waiters) {
        self.running = !self.pending.is_empty();
        std::mem::swap(&mut self.pending, batch);
        if !self.running {
            std::mem::swap(&mut self.spare, batch);
        }
    }
}
pub struct Service {
    pub db: Store,
    pub node: RaftNode,
    pub internal_token: open_common::config::InternalToken,
    pub masters: Vec<Channel>,
    pub master_idx: std::sync::atomic::AtomicUsize,
    pub factory: UfsFactory,
    pub cache: parking_lot::RwLock<Cache>,
    pub reads: Arc<parking_lot::Mutex<ReadBatch>>,
    pub follower_reads: Arc<parking_lot::Mutex<ReadBatch>>,
    pub allow_follower: bool,
    pub mount_refresh: Mutex<()>,
    pub peers: Arc<std::collections::BTreeMap<u64, Channel>>,
    pub negative_ttl: std::time::Duration,
    pub listing_ttl: std::time::Duration,
    pub listings: [Mutex<()>; 128],
    pub locks: [Mutex<()>; 128],
}
type Peer = meta_service_client::MetaServiceClient<Channel>;
enum Target {
    Leader,
    Follower(Peer),
    Forward(Peer),
}
const READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);
async fn wait_applied(node: &RaftNode, index: u64) -> Result<(), Status> {
    node.wait(Some(READ_TIMEOUT))
        .applied_index_at_least(Some(index), "read barrier")
        .await
        .map(|_| ())
        .map_err(|e| Status::unavailable(e.to_string()))
}
async fn follower_barrier(node: &RaftNode, channel: Channel) -> Result<(u64, u64), Status> {
    let mut client = Peer::new(channel);
    let index = tokio::time::timeout(READ_TIMEOUT, client.get_read_index(GetReadIndexRequest {}))
        .await
        .map_err(|_| Status::unavailable("read index timed out"))??
        .into_inner()
        .read_index;
    if index > 0 {
        wait_applied(node, index).await?;
    }
    Ok((index, index))
}
impl Service {
    pub(crate) async fn sync_mounts(
        &self,
    ) -> Result<parking_lot::RwLockReadGuard<'_, Cache>, Status> {
        {
            let cache = self.cache.read();
            if cache
                .mount_expiry
                .is_some_and(|t| t > std::time::Instant::now())
            {
                return Ok(cache);
            }
        }
        let _refresh = self.mount_refresh.lock().await;
        {
            let cache = self.cache.read();
            if cache
                .mount_expiry
                .is_some_and(|t| t > std::time::Instant::now())
            {
                return Ok(cache);
            }
        }
        let mut expiry = None;
        let start = self.master_idx.load(std::sync::atomic::Ordering::Relaxed) % self.masters.len();
        let mut last_err = Status::unavailable("no master endpoints");
        let mut fetched = None;
        for step in 0..self.masters.len() {
            let idx = (start + step) % self.masters.len();
            let sent = std::time::Instant::now();
            match MountServiceClient::new(self.masters[idx].clone())
                .sync_mounts(open_proto::rpc::internal_request(
                    master::ListMountsRequest {},
                    &self.internal_token,
                ))
                .await
            {
                Ok(resp) => {
                    self.master_idx
                        .store(idx, std::sync::atomic::Ordering::Relaxed);
                    if resp
                        .metadata()
                        .contains_key(open_proto::rpc::MOUNT_LEASE_HEADER)
                    {
                        expiry = Some(sent + open_proto::rpc::MOUNT_LEASE);
                    }
                    fetched = Some(resp.into_inner().mounts);
                    break;
                }
                Err(err) => last_err = err,
            }
        }
        let mounts: HashMap<_, _> = fetched
            .ok_or(last_err)?
            .into_iter()
            .map(|m| (m.mount_id, Arc::new(m)))
            .collect();
        let mut c = self.cache.write();
        c.mount_expiry = expiry;
        let Cache {
            stores,
            mounts: old,
            mount_names,
            ..
        } = &mut *c;
        stores.retain(|id, _| mounts.get(id).is_some_and(|m| old.get(id) == Some(m)));
        *mount_names = mounts
            .values()
            .map(|m| (m.name.clone(), m.mount_id))
            .collect();
        *old = mounts;
        Ok(parking_lot::RwLockWriteGuard::downgrade(c))
    }
    async fn named_mount(&self, name: &str) -> Result<Arc<master::MountInfo>, Status> {
        let cache = self.sync_mounts().await?;
        cache
            .mount_names
            .get(name)
            .and_then(|id| cache.mounts.get(id))
            .cloned()
            .ok_or_else(|| Status::not_found("mount missing"))
    }
    pub(crate) async fn registry(
        &self,
        id: u32,
    ) -> Result<parking_lot::RwLockReadGuard<'_, Cache>, Status> {
        let c = self.sync_mounts().await?;
        if !c.mounts.contains_key(&id) {
            return Err(Status::not_found("mount missing"));
        }
        Ok(c)
    }
    pub(crate) async fn mount(
        &self,
        id: u32,
    ) -> Result<(Arc<master::MountInfo>, Arc<dyn ObjectStore>), Status> {
        {
            let c = self.registry(id).await?;
            if let Some(store) = c.stores.get(&id) {
                return Ok((c.mounts[&id].clone(), store.clone()));
            }
        }
        let mut c = self.cache.write();
        let m = c
            .mounts
            .get(&id)
            .ok_or_else(|| Status::not_found("mount missing"))?
            .clone();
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
    /// Once a path leaves the root shard, use the authoritative topology to
    /// route each remaining Lookup by its parent, just as legacy clients do.
    async fn walk_shards<'a>(
        &self,
        mut parent: InodeAttr,
        parts: impl Iterator<Item = &'a str> + Send,
    ) -> Rpc<InodeAttr> {
        let mut routes = None;
        let mut last = Status::unavailable("no master endpoints");
        let start = self.master_idx.load(std::sync::atomic::Ordering::Relaxed);
        for step in 0..self.masters.len() {
            let channel = self.masters[(start + step) % self.masters.len()].clone();
            let mut master = master::cluster_service_client::ClusterServiceClient::new(channel);
            match master.get_topology(master::GetTopologyRequest {}).await {
                Ok(response) => {
                    routes = Some(response.into_inner().meta_routes);
                    break;
                }
                Err(e) => last = e,
            }
        }
        let routes = routes.ok_or(last)?;
        let mut clients = HashMap::new();
        for name in parts {
            if parent.kind != InodeType::Directory as i32 {
                return Err(Status::invalid_argument(format!(
                    "{} is not a directory",
                    parent.name
                )));
            }
            let route = routes
                .iter()
                .find(|r| (r.inode_id_start..=r.inode_id_end).contains(&parent.inode_id))
                .ok_or_else(|| Status::unavailable("no shard for parent"))?;
            let client = match clients.entry(&route.address) {
                std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                std::collections::hash_map::Entry::Vacant(e) => {
                    let channel = tonic::transport::Endpoint::from_shared(route.address.clone())
                        .map_err(internal)?
                        .timeout(std::time::Duration::from_secs(5))
                        .connect_lazy();
                    e.insert(meta_service_client::MetaServiceClient::new(channel))
                }
            };
            parent = client
                .lookup(LookupRequest {
                    parent_id: parent.inode_id,
                    name: name.to_owned(),
                })
                .await?
                .into_inner();
        }
        Ok(Response::new(parent))
    }
    async fn barrier(&self, follower: bool) -> Result<(u64, u64), Status> {
        let reads = if follower {
            &self.follower_reads
        } else {
            &self.reads
        };
        let (tx, rx) = tokio::sync::oneshot::channel();
        {
            let mut state = reads.lock();
            if state.enqueue(tx) {
                let mut batch = std::mem::take(&mut state.spare);
                let reads = reads.clone();
                let node = self.node.clone();
                let peers = self.peers.clone();
                tokio::spawn(async move {
                    loop {
                        // Seal the batch before requesting its quorum confirmation.
                        reads.lock().seal(&mut batch);
                        if batch.is_empty() {
                            return;
                        }
                        let result = if follower {
                            let leader = node.metrics().borrow().current_leader;
                            match leader.and_then(|id| peers.get(&id)) {
                                Some(channel) => follower_barrier(&node, channel.clone()).await,
                                None => Err(Status::unavailable("leader changed")),
                            }
                        } else {
                            node.get_read_log_id()
                                .await
                                .map(|(read, applied)| {
                                    (
                                        read.map_or(0, |id| id.index),
                                        applied.map_or(0, |id| id.index),
                                    )
                                })
                                .map_err(|e| Status::unavailable(e.to_string()))
                        };
                        for waiter in batch.drain(..) {
                            let _ = waiter.send(result.clone());
                        }
                    }
                });
            }
        }
        rx.await
            .map_err(|_| Status::unavailable("read barrier stopped"))?
    }
    async fn read(&self) -> Result<(), Status> {
        let (index, applied) = self.barrier(false).await?;
        if applied < index {
            wait_applied(&self.node, index).await?;
        }
        Ok(())
    }

    async fn target<T>(&self, r: &mut Request<T>, read: bool) -> Result<Target, Status> {
        #[cfg(test)]
        if r.metadata().contains_key("test-local-only")
            && r.metadata().contains_key("x-meta-forwarded")
        {
            return Err(Status::internal("test request was forwarded"));
        }
        let mut leader = self.node.metrics().borrow().current_leader;
        if leader.is_none() {
            leader = self
                .node
                .wait(Some(READ_TIMEOUT))
                .metrics(|m| m.current_leader.is_some(), "locate leader")
                .await
                .map_err(|e| Status::unavailable(e.to_string()))?
                .current_leader;
        }
        if let Some(channel) = leader.and_then(|id| self.peers.get(&id)) {
            if r.metadata().contains_key("x-meta-forwarded") {
                return Err(Status::unavailable("leader changed"));
            }
            r.metadata_mut()
                .insert("x-meta-forwarded", "1".parse().unwrap());
            let client = meta_service_client::MetaServiceClient::new(channel.clone());
            if read && self.allow_follower && self.barrier(true).await.is_ok() {
                return Ok(Target::Follower(client));
            }
            return Ok(Target::Forward(client));
        }
        self.read().await?;
        Ok(Target::Leader)
    }
    pub(crate) fn inode(&self, id: u64) -> open_common::Result<Inode> {
        Ok((*self.shared_inode(id)?).clone())
    }
    pub(crate) fn shared_inode(&self, id: u64) -> open_common::Result<Arc<Inode>> {
        let key = inode_key(id);
        self.db
            .hot
            .inode(&key, || {
                Ok(fetch::<Inode>(self.db.backend.as_ref(), &key)?.map(Arc::new))
            })?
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
        let expected = self.expected(m, path).map_err(internal)?;
        let object = if file {
            Some(u.stat(path).await.map_err(status)?.into())
        } else {
            None
        };
        self.persist(m, path, expected, object).await
    }

    async fn flush_import(
        &self,
        mount: &master::MountInfo,
        store: &dyn ObjectStore,
        batch: &mut Vec<ImportEntry>,
    ) -> Result<u64, Status> {
        if batch.is_empty() {
            return Ok(0);
        }
        match self.write(Command::ImportBatch(batch.clone())).await {
            Ok(Reply::Imported(dirs)) => {
                batch.clear();
                Ok(dirs)
            }
            Ok(_) => unreachable!(),
            // The state machine rolls back the whole batch on a conflict. Replay
            // in listing order under the original per-path lock and CAS rules.
            Err(error) if error.code() == tonic::Code::FailedPrecondition => {
                let mut dirs = 0;
                for entry in batch.drain(..) {
                    dirs += self
                        .import_path(mount, store, &entry.path, entry.object.is_some())
                        .await?;
                }
                Ok(dirs)
            }
            Err(error) => {
                batch.clear();
                Err(error)
            }
        }
    }
    fn expected(&self, m: &master::MountInfo, path: &str) -> std::io::Result<u64> {
        Ok({
            let db = self.db.backend.view();
            let mut id = Some(ROOT_INODE_ID);
            for name in
                std::iter::once(m.name.as_str()).chain(path.split('/').filter(|s| !s.is_empty()))
            {
                let Some(parent) = id else { break };
                id = fetch(db.as_ref(), &child_key(parent, name))?;
            }
            id.map(|id| fetch::<Inode>(db.as_ref(), &inode_key(id)))
                .transpose()?
                .flatten()
                .filter(|n| n.mount == m.mount_id)
                .map_or(0, |n| n.version)
        })
    }

    pub(crate) async fn persist(
        &self,
        m: &master::MountInfo,
        path: &str,
        expected: u64,
        object: Option<Object>,
    ) -> Result<u64, Status> {
        let Reply::Imported(dirs) = self
            .write(Command::Import(ImportEntry {
                mount: m.mount_id,
                rev: m.mount_rev,
                name: m.name.clone(),
                block: m.block_size,
                path: path.into(),
                expected,
                object,
            }))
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
    async fn get_read_index(&self, _: Request<GetReadIndexRequest>) -> Rpc<GetReadIndexResponse> {
        Ok(Response::new(GetReadIndexResponse {
            read_index: self.barrier(false).await?.0,
        }))
    }
    async fn stat_path(&self, mut r: Request<StatPathRequest>) -> Rpc<InodeAttr> {
        let target = self.target(&mut r, true).await?;
        if let Target::Forward(mut client) = target {
            return client.stat_path(r).await;
        }
        let request = r.get_ref();
        let mut parts = request.path.split('/').filter(|s| !s.is_empty());
        let Some(name) = parts.next() else {
            return Ok(Response::new(
                self.inode(ROOT_INODE_ID).map_err(status)?.into(),
            ));
        };
        if !valid(name) {
            return Err(Status::invalid_argument("invalid entry name"));
        }
        let m = self.named_mount(name).await?;
        let mut key = Vec::new();
        let mut n = if let Target::Follower(ref client) = target {
            let Some(root) = self
                .child_buf(ROOT_INODE_ID, &m.name, &mut key)
                .map_err(status)?
                .filter(|root| root.mount == m.mount_id)
            else {
                return client.clone().stat_path(r).await;
            };
            root
        } else {
            self.mount_root_buf(&m, &mut key).await?
        };
        while let Some(name) = parts.next() {
            if request.root_shard_end != 0 && n.id > request.root_shard_end {
                return self
                    .walk_shards((*n).clone().into(), std::iter::once(name).chain(parts))
                    .await;
            }
            if n.version != 0 {
                return Err(Status::invalid_argument(format!(
                    "{} is not a directory",
                    n.name
                )));
            }
            if !valid(name) {
                return Err(Status::invalid_argument("invalid entry name"));
            }
            n = match self.child_buf(n.id, name, &mut key).map_err(status)? {
                Some(child) => child,
                None => {
                    if let Target::Follower(mut client) = target {
                        return client.stat_path(r).await;
                    }
                    let path = self.child_prefix(&n).map_err(status)? + name;
                    let (_, store) = self.mount(m.mount_id).await?;
                    Arc::new(
                        self.discover(&m, store.as_ref(), n.id, name, &path, None)
                            .await?,
                    )
                }
            };
        }
        let mut attr: InodeAttr = (*n).clone().into();
        attr.mount_rev = m.mount_rev;
        Ok(Response::new(attr))
    }
    async fn get_attr(&self, mut r: Request<GetAttrRequest>) -> Rpc<InodeAttr> {
        let target = self.target(&mut r, true).await?;
        if let Target::Forward(mut client) = target {
            return client.get_attr(r).await;
        }
        Ok(Response::new(
            self.attr(self.inode(r.into_inner().inode_id).map_err(status)?)
                .await?,
        ))
    }
    async fn lookup(&self, mut r: Request<LookupRequest>) -> Rpc<InodeAttr> {
        let target = self.target(&mut r, true).await?;
        if let Target::Forward(mut client) = target {
            return client.lookup(r).await;
        }
        let req = r.get_ref();
        if req.name.is_empty() || req.name.contains('/') || !valid(&req.name) {
            return Err(Status::invalid_argument("invalid entry name"));
        }
        let n = if req.parent_id == ROOT_INODE_ID {
            let m = self.named_mount(&req.name).await?;
            if let Target::Follower(ref client) = target {
                let Some(root) = self
                    .child_buf(ROOT_INODE_ID, &m.name, &mut Vec::new())
                    .map_err(status)?
                    .filter(|root| root.mount == m.mount_id)
                else {
                    return client.clone().lookup(r).await;
                };
                (*root).clone()
            } else {
                self.mount_root(&m).await?
            }
        } else if let Some(n) = self.child(req.parent_id, &req.name).map_err(status)? {
            n
        } else {
            if let Target::Follower(mut client) = target {
                return client.lookup(r).await;
            }
            let dir = self.inode(req.parent_id).map_err(status)?;
            if dir.version != 0 {
                return Err(Status::failed_precondition("not a directory"));
            }
            let path = self.child_prefix(&dir).map_err(status)? + &req.name;
            let (m, u) = self.mount(dir.mount).await?;
            self.discover(&m, u.as_ref(), dir.id, &req.name, &path, None)
                .await?
        };
        Ok(Response::new(self.attr(n).await?))
    }
    async fn read_dir(&self, mut r: Request<ReadDirRequest>) -> Rpc<ReadDirResponse> {
        let target = self.target(&mut r, true).await?;
        if let Target::Forward(mut client) = target {
            return client.read_dir(r).await;
        }
        let req = r.get_ref();
        let dir = self.inode(req.dir_id).map_err(status)?;
        if dir.version != 0 {
            return Err(Status::failed_precondition("not a directory"));
        }
        let max_limit = if req.include_attrs { 256 } else { 4096 };
        let limit = if req.limit == 0 {
            256
        } else {
            (req.limit as usize).min(max_limit)
        };
        if dir.id == ROOT_INODE_ID {
            let mut mounts: Vec<_> = self
                .sync_mounts()
                .await?
                .mounts
                .values()
                .filter(|m| m.name > req.page_token)
                .cloned()
                .collect();
            mounts.sort_unstable_by(|a, b| a.name.cmp(&b.name));
            let more = mounts.len() > limit;
            let mut entries = Vec::new();
            for m in mounts.iter().take(limit) {
                let n = if let Target::Follower(ref client) = target {
                    let Some(root) = self
                        .child_buf(ROOT_INODE_ID, &m.name, &mut Vec::new())
                        .map_err(status)?
                        .filter(|root| root.mount == m.mount_id)
                    else {
                        return client.clone().read_dir(r).await;
                    };
                    (*root).clone()
                } else {
                    self.mount_root(m).await?
                };
                let attr = req.include_attrs.then(|| {
                    let mut a: InodeAttr = n.clone().into();
                    a.mount_rev = m.mount_rev;
                    a
                });
                entries.push(DirEntry {
                    inode_id: n.id,
                    kind: n.kind() as i32,
                    name: n.name,
                    attr,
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
        if !self
            .load_directory(&dir, matches!(target, Target::Leader))
            .await?
            && let Target::Follower(mut client) = target
        {
            return client.read_dir(r).await;
        }
        let mount_rev = if req.include_attrs && dir.mount != 0 {
            self.registry(dir.mount).await?.mounts[&dir.mount].mount_rev
        } else {
            0
        };
        let mut start = child_key(req.dir_id, &req.page_token);
        if !req.page_token.is_empty() {
            start.push(0)
        }
        let db = self.db.backend.view();
        let rows = db
            .scan(&start, &child_key(req.dir_id, ""), limit + 1)
            .map_err(internal)?;
        let more = rows.len() > limit;
        let mut entries = Vec::new();
        for v in rows.into_values().take(limit) {
            let id = decode(&v).map_err(internal)?;
            let n: Inode = fetch(db.as_ref(), &inode_key(id))
                .map_err(internal)?
                .ok_or_else(|| Status::internal("dangling dirent"))?;
            let attr = req.include_attrs.then(|| {
                let mut a: InodeAttr = n.clone().into();
                if a.mount_id != 0 {
                    a.mount_rev = mount_rev;
                }
                a
            });
            entries.push(DirEntry {
                inode_id: id,
                kind: n.kind() as i32,
                name: n.name,
                attr,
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
    async fn import(&self, mut r: Request<ImportRequest>) -> Rpc<ImportResponse> {
        let target = self.target(&mut r, false).await?;
        if let Target::Forward(mut client) = target {
            return client.import(r).await;
        }
        let r = r.into_inner();
        let path = r.ufs_rel_path.strip_suffix('/').unwrap_or(&r.ufs_rel_path);
        if !valid(path) {
            return Err(Status::invalid_argument("invalid relative path"));
        }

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
        let mut listed_dirs = std::collections::BTreeSet::from([path.to_owned()]);
        let mut files = 0;
        let mut dirs = 0;
        loop {
            let page = if r.recursive {
                u.list_prefix(&prefix, token.as_deref()).await
            } else {
                u.list_directory(&prefix, token.as_deref()).await
            }
            .map_err(status)?;
            if token.is_none() {
                if page.entries.is_empty() && !path.is_empty() && !r.ufs_rel_path.ends_with('/') {
                    return Err(Status::not_found("object or prefix missing"));
                }
                dirs += self.import_path(&m, u.as_ref(), path, false).await?;
            }
            let mut batch = Vec::with_capacity(256);
            let prepared: Result<(), Status> = async {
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
                    let (path, file) = match (!r.recursive, rel.split_once('/')) {
                        (true, Some((first, _))) => (format!("{prefix}{first}"), false),
                        _ => (key.to_owned(), !entry.path.ends_with('/')),
                    };
                    if r.recursive {
                        let mut parent = if file {
                            path.rsplit_once('/').map(|(p, _)| p)
                        } else {
                            Some(path.as_str())
                        };
                        while let Some(dir) = parent {
                            if !listed_dirs.insert(dir.to_owned()) {
                                break;
                            }
                            parent = dir.rsplit_once('/').map(|(p, _)| p);
                        }
                    }
                    let expected = self.expected(&m, &path).map_err(internal)?;
                    let object = if !file {
                        None
                    } else if expected == 0 && entry.etag.is_some() {
                        Some(Object {
                            etag: entry.etag.unwrap(),
                            size: entry.size,
                            mtime: entry.mtime_ms.unwrap_or_default(),
                        })
                    } else {
                        Some(u.stat(&path).await.map_err(status)?.into())
                    };
                    batch.push(ImportEntry {
                        mount: m.mount_id,
                        rev: m.mount_rev,
                        name: m.name.clone(),
                        block: m.block_size,
                        path,
                        expected,
                        object,
                    });
                    files += u64::from(file);
                    if batch.len() == 256 {
                        dirs += self.flush_import(&m, u.as_ref(), &mut batch).await?;
                    }
                }
                Ok(())
            }
            .await;
            dirs += self.flush_import(&m, u.as_ref(), &mut batch).await?;
            prepared?;
            token = page.next_token;
            if token.is_none() {
                break;
            }
        }
        let mut dirs_iter = listed_dirs.into_iter();
        loop {
            let paths: Vec<_> = dirs_iter.by_ref().take(256).collect();
            if paths.is_empty() {
                break;
            }
            self.write(Command::Listed {
                mount: m.mount_id,
                paths,
            })
            .await?;
        }
        Ok(Response::new(ImportResponse {
            imported_files: files,
            imported_dirs: dirs,
        }))
    }
    async fn refresh(&self, mut r: Request<RefreshRequest>) -> Rpc<InodeAttr> {
        let target = self.target(&mut r, false).await?;
        if let Target::Forward(mut client) = target {
            return client.refresh(r).await;
        }
        let r = r.into_inner();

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

#[cfg(test)]
mod read_batch_tests {
    use super::*;
    #[test]
    fn late_reads_require_another_quorum_round() {
        let mut state = ReadBatch::default();
        let waiter = || tokio::sync::oneshot::channel().0;
        assert!(state.enqueue(waiter()));
        assert!(!state.enqueue(waiter()));
        let mut sealed = std::mem::take(&mut state.spare);
        state.seal(&mut sealed);
        assert!(!state.enqueue(waiter()));
        assert_eq!(sealed.len(), 2);
        sealed.clear();
        state.seal(&mut sealed);
        assert_eq!(sealed.len(), 1);
        sealed.clear();
        state.seal(&mut sealed);
        assert!(sealed.is_empty());
        assert!(state.enqueue(waiter()));
    }
}
