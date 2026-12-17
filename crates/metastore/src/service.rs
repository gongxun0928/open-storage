use crate::{backend::*, tree::*};
use open_common::{Error, ROOT_INODE_ID};
use open_consensus::RaftNode;
use open_consensus::openraft::{async_runtime::watch::WatchReceiver, raft::ReadPolicy};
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
    pub(crate) listed: HashMap<u64, crate::lazy::Coverage>,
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
    pub node: RaftNode<Store>,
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
async fn wait_applied(node: &RaftNode<Store>, index: u64) -> Result<(), Status> {
    let mut progress = node.watch_apply_progress();
    tokio::time::timeout(
        READ_TIMEOUT,
        progress.wait_until(|last| last.is_some_and(|id| id.index >= index)),
    )
    .await
    .map_err(|_| Status::unavailable("read barrier timed out"))?
    .map(|_| ())
    .map_err(|_| Status::unavailable("raft stopped"))
}
async fn follower_barrier(node: &RaftNode<Store>, channel: Channel) -> Result<(u64, u64), Status> {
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
    ) -> Result<InodeAttr, Status> {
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
        Ok(parent)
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
                            let leader = node.metrics().borrow_watched().current_leader;
                            match leader.and_then(|id| peers.get(&id)) {
                                Some(channel) => follower_barrier(&node, channel.clone()).await,
                                None => Err(Status::unavailable("leader changed")),
                            }
                        } else {
                            node.get_read_log_id(ReadPolicy::ReadIndex)
                                .await
                                .map(|(read, applied)| {
                                    (read.index(), applied.map_or(0, |id| id.index))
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
    async fn stat_barrier(&self) -> Result<(u64, u64), Status> {
        // This service has static membership. Check the recovered membership
        // too: the local node must be a quorum by itself. Multi-voter reads
        // always use a fresh ReadIndex, never a clock-based leader lease.
        if self.peers.is_empty() && {
            let metrics = self.node.metrics();
            let m = metrics.borrow_watched();
            m.current_leader == Some(m.id) && m.membership_config.voter_ids().eq([m.id])
        } {
            let state = self
                .node
                .get_local_read_linearizer(ReadPolicy::LeaseRead)
                .await
                .map_err(|e| Status::unavailable(e.to_string()))?;
            return Ok((
                state.read_log_id().index(),
                state.applied().map_or(0, |id| id.index),
            ));
        }
        self.barrier(false).await
    }

    pub(crate) async fn read(&self) -> Result<(), Status> {
        let (index, applied) = self.barrier(false).await?;
        if applied < index {
            wait_applied(&self.node, index).await?;
        }
        Ok(())
    }

    // No lock spans the walk. Discard misses and errors, then fall back to
    // waiting for Apply if the batch or snapshot changed during the read.
    async fn during_apply(&self, request: &StatPathRequest, index: u64) -> Option<InodeAttr> {
        // Most reads see the active batch. Subscribe only if the
        // applier hasn't published it yet. wait_for checks again on entry.
        let current = *self.db.adding.borrow();
        let batch = if let Some(batch) = current {
            (batch.index == index).then_some(batch)?
        } else {
            let mut adding = self.db.adding.subscribe();
            (*adding
                .wait_for(|a| a.is_some_and(|b| b.index == index))
                .await
                .ok()?)?
        };
        let local = self.local().ok()?;
        let attr = local.walk_path(request, PathRead::Existing).await.ok()??;
        // A pre-existing file has the same path and attributes on both
        // sides of an insert-only batch. Directories can gain children.
        (attr.file_version != 0
            && attr.inode_id < batch.first_new
            && *self.db.adding.borrow() == Some(batch)
            && self.db.epoch.valid(local.seq))
        .then_some(attr)
    }

    async fn target<T>(&self, r: &mut Request<T>, read: bool) -> Result<Target, Status> {
        let target = self.route(r, read).await?;
        if matches!(target, Target::Leader) {
            self.read().await?;
        }
        Ok(target)
    }

    async fn route<T>(&self, r: &mut Request<T>, read: bool) -> Result<Target, Status> {
        #[cfg(test)]
        if r.metadata().contains_key("test-local-only")
            && r.metadata().contains_key("x-meta-forwarded")
        {
            return Err(Status::internal("test request was forwarded"));
        }
        let mut leader = self.node.metrics().borrow_watched().current_leader;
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
        Ok(Target::Leader)
    }
    fn local(&self) -> Result<Local<'_>, Status> {
        let seq = self.db.epoch.begin_read().ok_or_else(installing)?;
        Ok(Local { service: self, seq })
    }
}

fn installing() -> Status {
    Status::unavailable("metadata snapshot changed, retry request")
}

pub(crate) struct Local<'a> {
    service: &'a Service,
    seq: u64,
}
impl std::ops::Deref for Local<'_> {
    type Target = Service;
    fn deref(&self) -> &Service {
        self.service
    }
}
impl Local<'_> {
    // Always check errors too. A missing inode during replacement must not
    // escape as NotFound, nor a partial scan as a successful ReadDir.
    fn finish<T>(&self, result: Rpc<T>) -> Rpc<T> {
        if self.db.epoch.valid(self.seq) {
            result
        } else {
            Err(installing())
        }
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
    pub(crate) async fn write(&self, cmd: Command) -> Result<Reply, Status> {
        let request = self.db.proposal(cmd).map_err(internal)?;
        if !self.db.epoch.valid(self.seq) {
            return Err(installing());
        }
        let result = self
            .node
            .client_write(request.into())
            .await
            .map_err(|e| Status::unavailable(e.to_string()))?;
        decode::<Outcome>(&result.data)
            .map_err(internal)?
            .map_err(Status::failed_precondition)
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
        let target = self.route(&mut r, true).await?;
        if let Target::Forward(mut client) = target {
            return client.stat_path(r).await;
        }
        if matches!(target, Target::Leader) {
            let (index, applied) = self.stat_barrier().await?;
            if applied < index {
                // The commit may be visible before Apply starts. Wait for
                // either a proven stable result or the full read barrier.
                tokio::select! {
                    biased;
                    Some(attr) = self.during_apply(r.get_ref(), index), if applied + 1 == index => {
                        return Ok(Response::new(attr));
                    }
                    result = wait_applied(&self.node, index) => result?,
                }
            }
        }
        let local = self.local()?;
        let mode = if matches!(target, Target::Follower(_)) {
            PathRead::Follower
        } else {
            PathRead::Leader
        };
        let result = match local.walk_path(r.get_ref(), mode).await {
            Ok(Some(attr)) => Ok(Response::new(attr)),
            Ok(None) => {
                let Target::Follower(mut client) = target else {
                    unreachable!()
                };
                client.stat_path(r).await
            }
            Err(e) => Err(e),
        };
        local.finish(result)
    }
    async fn get_attr(&self, mut r: Request<GetAttrRequest>) -> Rpc<InodeAttr> {
        let target = self.target(&mut r, true).await?;
        if let Target::Forward(mut client) = target {
            return client.get_attr(r).await;
        }
        let local = self.local()?;
        local.finish(local.get_attr(r).await)
    }
    async fn lookup(&self, mut r: Request<LookupRequest>) -> Rpc<InodeAttr> {
        let target = self.target(&mut r, true).await?;
        if let Target::Forward(mut client) = target {
            return client.lookup(r).await;
        }
        let local = self.local()?;
        local.finish(local.lookup(r, target).await)
    }
    async fn read_dir(&self, mut r: Request<ReadDirRequest>) -> Rpc<ReadDirResponse> {
        let target = self.target(&mut r, true).await?;
        if let Target::Forward(mut client) = target {
            return client.read_dir(r).await;
        }
        let local = self.local()?;
        local.finish(local.read_dir(r, target).await)
    }
    async fn import(&self, mut r: Request<ImportRequest>) -> Rpc<ImportResponse> {
        let target = self.target(&mut r, false).await?;
        if let Target::Forward(mut client) = target {
            return client.import(r).await;
        }
        let local = self.local()?;
        local.finish(local.import(r).await)
    }
    async fn import_page(&self, mut r: Request<ImportPageRequest>) -> Rpc<ImportPageResponse> {
        open_proto::rpc::authorize_internal(&r, &self.internal_token)?;
        if let Target::Forward(mut client) = self.target(&mut r, false).await? {
            return client.import_page(r).await;
        }
        let local = self.local()?;
        local.finish(local.import_page(r).await)
    }
    async fn refresh(&self, mut r: Request<RefreshRequest>) -> Rpc<InodeAttr> {
        let target = self.target(&mut r, false).await?;
        if let Target::Forward(mut client) = target {
            return client.refresh(r).await;
        }
        let local = self.local()?;
        local.finish(local.refresh(r).await)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PathRead {
    Leader,
    Follower,
    // Never discover, forward, walk shards or expose a miss before Apply.
    Existing,
}

impl Local<'_> {
    async fn walk_path(
        &self,
        request: &StatPathRequest,
        mode: PathRead,
    ) -> Result<Option<InodeAttr>, Status> {
        #[cfg(test)]
        if let Some(p) = self.db.probe.get() {
            p.hold(1).await;
        }
        let mut parts = request.path.split('/').filter(|s| !s.is_empty());
        let Some(name) = parts.next() else {
            return Ok(Some(self.inode(ROOT_INODE_ID).map_err(status)?.into()));
        };
        if !valid(name) {
            return Err(Status::invalid_argument("invalid entry name"));
        }
        let m = self.named_mount(name).await?;
        let mut key = Vec::new();
        let mut n = if mode != PathRead::Leader {
            let Some(root) = self
                .child_buf(ROOT_INODE_ID, &m.name, &mut key)
                .map_err(status)?
                .filter(|root| root.mount == m.mount_id)
            else {
                return Ok(None);
            };
            root
        } else {
            self.mount_root_buf(&m, &mut key).await?
        };
        while let Some(name) = parts.next() {
            if request.root_shard_end != 0 && n.id > request.root_shard_end {
                if mode == PathRead::Existing {
                    return Ok(None);
                }
                return self
                    .walk_shards((*n).clone().into(), std::iter::once(name).chain(parts))
                    .await
                    .map(Some);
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
                Some(child) if mode == PathRead::Existing && child.mount != m.mount_id => {
                    return Ok(None);
                }
                Some(child) => child,
                None => {
                    if mode != PathRead::Leader {
                        return Ok(None);
                    }
                    let path = self.child_prefix(&n).map_err(status)? + name;
                    let (_, store) = self.mount(m.mount_id).await?;
                    Arc::new(self.discover(&m, store.as_ref(), n.id, name, &path).await?)
                }
            };
        }
        let mut attr: InodeAttr = (*n).clone().into();
        attr.mount_rev = m.mount_rev;
        Ok(Some(attr))
    }
    async fn get_attr(&self, r: Request<GetAttrRequest>) -> Rpc<InodeAttr> {
        #[cfg(test)]
        if let Some(p) = self.db.probe.get() {
            p.hold(0).await;
        }
        Ok(Response::new(
            self.attr(self.inode(r.into_inner().inode_id).map_err(status)?)
                .await?,
        ))
    }
    async fn lookup(&self, r: Request<LookupRequest>, target: Target) -> Rpc<InodeAttr> {
        #[cfg(test)]
        if let Some(p) = self.db.probe.get() {
            p.hold(1).await;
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
            self.discover(&m, u.as_ref(), dir.id, &req.name, &path)
                .await?
        };
        Ok(Response::new(self.attr(n).await?))
    }
    async fn read_dir(&self, r: Request<ReadDirRequest>, target: Target) -> Rpc<ReadDirResponse> {
        let req = r.get_ref();
        let dir = self.inode(req.dir_id).map_err(status)?;
        if dir.version != 0 {
            return Err(Status::failed_precondition("not a directory"));
        }
        let max_limit = if req.include_attrs { 256 } else { 4096 };
        let limit = if req.limit == 0 {
            open_ufs::LIST_PAGE_SIZE.min(max_limit)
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
        let through = match self
            .load_directory(&dir, &req.page_token, matches!(target, Target::Leader))
            .await?
        {
            crate::lazy::Listing::Forward => {
                let Target::Follower(mut client) = target else {
                    unreachable!()
                };
                return client.read_dir(r).await;
            }
            crate::lazy::Listing::Ready(bound) => bound,
        };
        let mount_rev = if req.include_attrs && dir.mount != 0 {
            self.registry(dir.mount).await?.mounts[&dir.mount].mount_rev
        } else {
            0
        };
        let mut start = child_key(req.dir_id, &req.page_token);
        if !req.page_token.is_empty() {
            start.push(0)
        }
        #[cfg(test)]
        if let Some(p) = self.db.probe.get() {
            p.hold(0).await;
        }
        let db = self.db.backend.view();
        let rows = db
            .scan(&start, &child_key(req.dir_id, ""), limit + 1)
            .map_err(internal)?;
        let more = through.is_some() || rows.len() > limit;
        let mut entries = Vec::new();
        let base_len = child_key(req.dir_id, "").len();
        for (key, v) in rows.into_iter().take(limit) {
            if through
                .as_ref()
                .is_some_and(|end| &key[base_len..] > end.as_bytes())
            {
                break;
            }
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
    async fn import(&self, r: Request<ImportRequest>) -> Rpc<ImportResponse> {
        let target = r.into_inner();
        let mut stats = ImportResponse::default();
        let mut token = String::new();
        loop {
            let (page, created) = self.import_step(&target, &token).await?;
            stats.imported_files += page.imported_files;
            stats.imported_dirs += created;
            token = page.next_page_token;
            if token.is_empty() {
                return Ok(Response::new(stats));
            }
        }
    }

    async fn import_page(&self, r: Request<ImportPageRequest>) -> Rpc<ImportPageResponse> {
        let page = r.into_inner();
        let request = page
            .target
            .ok_or_else(|| Status::invalid_argument("missing import target"))?;
        Ok(Response::new(
            self.import_step(&request, &page.page_token).await?.0,
        ))
    }
    async fn refresh(&self, r: Request<RefreshRequest>) -> Rpc<InodeAttr> {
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
