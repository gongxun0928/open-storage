//! In-memory stand-ins for a whole cluster: the Master, MetaStore shards and
//! the data plane of workers, wired together by [`Cluster`].
//!
//! Compiled for the tests of this crate, and for those of the crates built on
//! it with its `mock` feature. Nothing of it is meant for a production build.
//!
//! Each stand-in is a cheap handle on shared state; the state itself serves
//! the protocol, the way the real server does: pages of a directory come in
//! name order, a job starts out pending.
//!
//! `new()` is how a test names what it stands up; a `Default` would not say.
#![allow(clippy::new_without_default)]

use std::{
    collections::{BTreeMap, HashMap},
    io,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use open_common::{
    BlockIdx, ClientConfig, DEFAULT_BLOCK_SIZE, FileVersion, InodeId, JobId, MountId,
    ROOT_INODE_ID, WorkerId,
};
use open_proto::frame::{Frame, Payload, ReadBlockReq};
use parking_lot::Mutex;
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinHandle,
    time::sleep,
};
use tonic::{Request, Response, Status};

use crate::{
    CacheFileSystem,
    pb::{
        master::v1::{
            self as master, cluster_service_server::ClusterService, job_service_server::JobService,
            mount_service_server::MountService,
        },
        metastore::v1::{self as metastore, meta_service_server::MetaService},
    },
};

/// How a worker answers a block request badly; see [`MockWorker::fail`].
pub use open_proto::frame::FrameStatus;

/// A mock cluster: a Master, MetaStore shards and workers, wired together.
pub struct Cluster {
    /// The Master: the mounts and the cluster view.
    pub master: MockMaster,
    /// The MetaStore shards. With several, the first serves the inodes up to
    /// 100 and the last one the rest.
    pub meta: Vec<MockMetaStore>,
    pub workers: Vec<MockWorker>,
    /// Data plane address of each worker.
    pub addresses: Vec<String>,
    /// What a client needs to connect: where the Master is.
    pub config: ClientConfig,
}

impl Cluster {
    /// A cluster of `shards` MetaStore shards and `workers`, every worker on
    /// this machine, spread over `slot_count` virtual slots.
    pub async fn start(shards: usize, workers: Vec<MockWorker>, slot_count: u32) -> Self {
        let master = MockMaster::new();
        let mut meta = Vec::new();
        let mut routes = Vec::new();
        for shard in 0..shards {
            let store = MockMetaStore::new();
            let (address, _server) = store.serve().await;
            let (start, end) = match shard {
                0 if shards > 1 => (0, 100),
                _ => (if shards > 1 { 101 } else { 0 }, u64::MAX),
            };
            meta.push(store);
            routes.push((start, end, address));
        }
        if let [root, high] = meta.as_slice() {
            root.0.lock().high_shard = Some(high.clone());
        }
        let mut addresses = Vec::new();
        for worker in &workers {
            addresses.push(worker.serve().await);
        }
        let placed: Vec<(WorkerId, &str)> = addresses
            .iter()
            .enumerate()
            .map(|(i, address)| (i as WorkerId + 1, address.as_str()))
            .collect();
        master.route(1, &routes);
        master.place(1, slot_count, &placed);
        let (master_addr, _server) = master.serve().await;
        Self {
            master,
            meta,
            workers,
            addresses,
            config: ClientConfig {
                master_addr,
                rpc_timeout_ms: 1_000,
                read_timeout_ms: 1_000,
            },
        }
    }

    /// A client connected to the cluster's Master.
    pub async fn connect(&self) -> CacheFileSystem {
        CacheFileSystem::connect(self.config.clone()).await.unwrap()
    }
}

/// Bytes per `DataChunk` frame. Tiny, so that every block takes several frames.
const CHUNK_LEN: usize = 3;

/// The connections `listener` accepts, one by one, the way tonic serves them.
fn incoming(listener: TcpListener) -> impl futures::Stream<Item = io::Result<TcpStream>> {
    futures::stream::unfold(listener, |listener| async move {
        listener
            .accept()
            .await
            .ok()
            .map(|(stream, _)| (Ok(stream), listener))
    })
}

/// A local address nothing listens on: for whatever should fail to connect.
pub async fn dead_address() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    format!("http://{}", listener.local_addr().unwrap())
}

// ---------------------------------------------------------------------------
// Master
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct View {
    version: u64,
    slot_count: u32,
    entries: Vec<master::SlotEntry>,
    workers: Vec<master::WorkerInfo>,
    meta_routes: Vec<master::MetaRoute>,
}

/// What the Master knows: the mount registry and the cluster view.
#[derive(Default)]
struct Registry {
    mounts: BTreeMap<MountId, master::MountInfo>,
    next_mount_id: MountId,
    view: View,
    /// `GetTopology` calls so far.
    topology_calls: usize,
    /// `MountService` calls so far, one line each.
    calls: Vec<String>,
    /// The jobs the Master knows, by id.
    jobs: BTreeMap<JobId, master::JobInfo>,
    next_job_id: JobId,
    /// `JobService` calls so far, one line each.
    job_calls: Vec<String>,
}

/// The Master. A cheap handle: clone it freely.
#[derive(Clone)]
pub struct MockMaster(Arc<Mutex<Registry>>);

/// How a mount's credentials were handed over, without the secret.
fn describe(credentials: &Option<master::UfsCredentials>) -> String {
    use master::ufs_credentials::Kind;
    match credentials
        .as_ref()
        .and_then(|credentials| credentials.kind.as_ref())
    {
        None => "anonymous".into(),
        Some(Kind::AccessKey(key)) => format!("access-key({})", key.access_key_id),
        Some(Kind::Reference(reference)) => format!("reference({reference})"),
    }
}

impl MockMaster {
    pub fn new() -> Self {
        Self(Arc::new(Mutex::new(Registry::default())))
    }

    /// Spreads every slot over `workers` (`worker_id`, data plane address),
    /// one copy each: the slot's primary is one of them.
    pub fn place(&self, version: u64, slot_count: u32, workers: &[(WorkerId, &str)]) {
        self.place_replicated(version, slot_count, workers, 1);
    }

    pub fn hide_worker(&self, id: u64) {
        self.0.lock().view.workers.retain(|w| w.worker_id != id);
    }
    pub fn place_replicated(
        &self,
        version: u64,
        slot_count: u32,
        workers: &[(WorkerId, &str)],
        factor: usize,
    ) {
        let ids: Vec<WorkerId> = workers.iter().map(|&(id, _)| id).collect();
        let entries: Vec<master::SlotEntry> =
            open_common::SlotTable::build(slot_count, &ids, factor)
                .unwrap()
                .entries()
                .iter()
                .cloned()
                .map(master::SlotEntry::from)
                .collect();
        let mut registry = self.0.lock();
        registry.view.version = version;
        registry.view.slot_count = slot_count;
        registry.view.entries = entries;
        registry.view.workers = workers
            .iter()
            .map(|&(worker_id, data_addr)| master::WorkerInfo {
                worker_id,
                control_addr: format!("control-{worker_id}"),
                data_addr: data_addr.to_owned(),
            })
            .collect();
    }

    /// Which shard serves which inode range: `(start, end, address)`, both ends inclusive.
    pub fn route(&self, version: u64, routes: &[(InodeId, InodeId, String)]) {
        let mut registry = self.0.lock();
        registry.view.version = version;
        registry.view.meta_routes = routes
            .iter()
            .map(|&(start, end, ref address)| master::MetaRoute {
                replica_addresses: Vec::new(),
                inode_id_start: start,
                inode_id_end: end,
                address: address.clone(),
            })
            .collect();
    }

    pub fn add_replica(&self, address: String) {
        let mut r = self.0.lock();
        let route = &mut r.view.meta_routes[0];
        route.replica_addresses = vec![route.address.clone(), address];
    }

    /// How often `GetTopology` was called.
    pub fn topology_calls(&self) -> usize {
        self.0.lock().topology_calls
    }

    /// Registers a mount below the root, the way `create_mount` does; it does
    /// not count as a call. Returns the mount's id.
    pub fn mount(&self, name: &str) -> MountId {
        let mut registry = self.0.lock();
        registry.next_mount_id += 1;
        let mount_id = registry.next_mount_id;
        registry.mounts.insert(
            mount_id,
            master::MountInfo {
                mount_id,
                name: name.to_owned(),
                mount_rev: 1,
                block_size: DEFAULT_BLOCK_SIZE,
                ..Default::default()
            },
        );
        mount_id
    }

    /// `MountService` calls so far, one line each.
    pub fn calls(&self) -> Vec<String> {
        self.0.lock().calls.clone()
    }

    /// `JobService` calls so far, one line each.
    pub fn job_calls(&self) -> Vec<String> {
        self.0.lock().job_calls.clone()
    }

    /// Makes the Master report job `job_id` as in `state`, with `error` and
    /// `progress`: what its workers got through, say.
    pub fn set_job(
        &self,
        job_id: JobId,
        state: master::JobState,
        error: &str,
        progress: master::JobProgress,
    ) {
        let mut registry = self.0.lock();
        let info = registry
            .jobs
            .get_mut(&job_id)
            .expect("a job the Master knows");
        info.state = state as i32;
        info.error = error.to_owned();
        info.progress = Some(progress);
    }

    /// Serves the Master on a fresh local port. Returns its gRPC address and
    /// the task it runs in, to abort for a Master that goes away.
    pub async fn serve(&self) -> (String, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let registry = RegistryServer(self.0.clone());
        let task = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(master::mount_service_server::MountServiceServer::new(
                    registry.clone(),
                ))
                .add_service(master::cluster_service_server::ClusterServiceServer::new(
                    registry.clone(),
                ))
                .add_service(master::job_service_server::JobServiceServer::new(registry))
                .serve_with_incoming(incoming(listener))
                .await
                .unwrap();
        });
        (addr, task)
    }
}

/// What the gRPC servers of the Master hold.
#[derive(Clone)]
struct RegistryServer(Arc<Mutex<Registry>>);

#[async_trait]
impl MountService for RegistryServer {
    async fn create_mount(
        &self,
        request: Request<master::CreateMountRequest>,
    ) -> Result<Response<master::MountInfo>, Status> {
        let request = request.into_inner();
        let mut registry = self.0.lock();
        registry.calls.push(format!(
            "create {} {} {}/{} region={} block_size={} {}",
            request.name,
            request.endpoint,
            request.bucket,
            request.prefix,
            request.region,
            request.block_size,
            describe(&request.credentials)
        ));
        if registry
            .mounts
            .values()
            .any(|mount| mount.name == request.name)
        {
            return Err(Status::already_exists(format!(
                "mount `{}` already exists",
                request.name
            )));
        }
        registry.next_mount_id += 1;
        let mount = master::MountInfo {
            mount_id: registry.next_mount_id,
            name: request.name,
            endpoint: request.endpoint,
            region: request.region,
            bucket: request.bucket,
            prefix: request.prefix,
            // The Master keeps credentials to itself and the workers.
            credentials: None,
            mount_rev: 1,
            block_size: if request.block_size == 0 {
                DEFAULT_BLOCK_SIZE
            } else {
                request.block_size
            },
        };
        registry.mounts.insert(mount.mount_id, mount.clone());
        Ok(Response::new(mount))
    }

    async fn delete_mount(
        &self,
        request: Request<master::DeleteMountRequest>,
    ) -> Result<Response<master::DeleteMountResponse>, Status> {
        let request = request.into_inner();
        let mut registry = self.0.lock();
        registry.calls.push(format!("delete {}", request.mount_id));
        registry
            .mounts
            .remove(&request.mount_id)
            .map(|_| Response::new(master::DeleteMountResponse {}))
            .ok_or_else(|| Status::not_found(format!("no mount {}", request.mount_id)))
    }

    async fn sync_mounts(
        &self,
        r: Request<master::ListMountsRequest>,
    ) -> std::result::Result<Response<master::ListMountsResponse>, Status> {
        self.list_mounts(r).await
    }
    async fn list_mounts(
        &self,
        _: Request<master::ListMountsRequest>,
    ) -> Result<Response<master::ListMountsResponse>, Status> {
        self.0.lock().calls.push("list".into());
        let mounts: Vec<_> = self.0.lock().mounts.values().cloned().collect();
        Ok(Response::new(master::ListMountsResponse { mounts }))
    }

    async fn update_mount_credentials(
        &self,
        request: Request<master::UpdateMountCredentialsRequest>,
    ) -> Result<Response<master::MountInfo>, Status> {
        let request = request.into_inner();
        let mut registry = self.0.lock();
        registry.calls.push(format!(
            "update {} {}",
            request.mount_id,
            describe(&request.credentials)
        ));
        let Some(mount) = registry.mounts.get_mut(&request.mount_id) else {
            return Err(Status::not_found(format!("no mount {}", request.mount_id)));
        };
        mount.credentials = request.credentials;
        mount.mount_rev += 1;
        Ok(Response::new(mount.clone()))
    }
}

#[async_trait]
impl ClusterService for RegistryServer {
    async fn register_worker(
        &self,
        _: Request<master::RegisterWorkerRequest>,
    ) -> Result<Response<master::RegisterWorkerResponse>, Status> {
        Err(Status::unimplemented("workers register elsewhere"))
    }

    async fn heartbeat(
        &self,
        _: Request<master::HeartbeatRequest>,
    ) -> Result<Response<master::ClusterView>, Status> {
        Err(Status::unimplemented("workers heartbeat elsewhere"))
    }

    async fn list_workers(
        &self,
        _: Request<master::ListWorkersRequest>,
    ) -> Result<Response<master::ListWorkersResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn remove_worker(
        &self,
        _: Request<master::RemoveWorkerRequest>,
    ) -> Result<Response<master::RemoveWorkerResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn get_topology(
        &self,
        _: Request<master::GetTopologyRequest>,
    ) -> Result<Response<master::GetTopologyResponse>, Status> {
        let mut registry = self.0.lock();
        registry.topology_calls += 1;
        let view = registry.view.clone();
        Ok(Response::new(master::GetTopologyResponse {
            slot_table: Some(master::SlotTable {
                slot_count: view.slot_count,
                version: view.version,
                full: true,
                entries: view.entries,
            }),
            workers: view.workers,
            meta_routes: view.meta_routes,
        }))
    }
}

#[async_trait]
impl JobService for RegistryServer {
    async fn submit_job(
        &self,
        request: Request<master::SubmitJobRequest>,
    ) -> Result<Response<master::JobInfo>, Status> {
        let request = request.into_inner();
        let kind = master::JobKind::try_from(request.kind)
            .map_err(|_| Status::invalid_argument("unknown job kind"))?;
        let mut registry = self.0.lock();
        registry.job_calls.push(format!(
            "submit {} {} {} recursive={} replicas={} bandwidth_limit={}",
            kind.as_str_name(),
            request.mount_id,
            request.target_path,
            request.recursive,
            request.replicas,
            request.bandwidth_limit
        ));
        registry.next_job_id += 1;
        // A job starts out queued: nothing ran yet, so nothing is counted.
        let info = master::JobInfo {
            job_id: registry.next_job_id,
            kind: request.kind,
            mount_id: request.mount_id,
            target_path: request.target_path,
            recursive: request.recursive,
            replicas: request.replicas,
            bandwidth_limit: request.bandwidth_limit,
            state: master::JobState::Pending as i32,
            error: String::new(),
            progress: Some(master::JobProgress::default()),
        };
        registry.jobs.insert(info.job_id, info.clone());
        Ok(Response::new(info))
    }

    async fn get_job_status(
        &self,
        request: Request<master::GetJobStatusRequest>,
    ) -> Result<Response<master::JobInfo>, Status> {
        let request = request.into_inner();
        let mut registry = self.0.lock();
        registry
            .job_calls
            .push(format!("status {}", request.job_id));
        let info = registry
            .jobs
            .get(&request.job_id)
            .ok_or_else(|| Status::not_found(format!("no job {}", request.job_id)))?;
        Ok(Response::new(info.clone()))
    }

    async fn cancel_job(
        &self,
        request: Request<master::CancelJobRequest>,
    ) -> Result<Response<master::CancelJobResponse>, Status> {
        let request = request.into_inner();
        let mut registry = self.0.lock();
        registry
            .job_calls
            .push(format!("cancel {}", request.job_id));
        let info = registry
            .jobs
            .get_mut(&request.job_id)
            .ok_or_else(|| Status::not_found(format!("no job {}", request.job_id)))?;
        let running = matches!(
            master::JobState::try_from(info.state),
            Ok(master::JobState::Pending | master::JobState::Running)
        );
        if running {
            info.state = master::JobState::Cancelled as i32;
        }
        Ok(Response::new(master::CancelJobResponse {}))
    }
}

// ---------------------------------------------------------------------------
// MetaStore shard
// ---------------------------------------------------------------------------

#[derive(Default)]
struct Tree {
    high_shard: Option<MockMetaStore>,
    inodes: BTreeMap<InodeId, metastore::InodeAttr>,
    /// Children of every directory, in name order.
    children: BTreeMap<InodeId, Vec<InodeId>>,
    next_id: InodeId,
    /// Entries per `ReadDir` page.
    page_size: u32,
    /// What the next `Refresh` expecting the stored version finds in the
    /// object store: the new size of an overwritten object.
    overwrites: BTreeMap<InodeId, u64>,
    import: metastore::ImportResponse,
    /// How long every call waits before answering.
    delay: Option<Duration>,
    /// Answers nothing from now on, like a leader that just moved away.
    down: bool,
    /// `MetaService` calls so far, one line each.
    calls: Vec<String>,
}

/// One MetaStore shard. A cheap handle: clone it freely.
#[derive(Clone)]
pub struct MockMetaStore(Arc<Mutex<Tree>>);

fn attrs(
    inode_id: InodeId,
    parent_id: InodeId,
    name: &str,
    kind: metastore::InodeType,
) -> metastore::InodeAttr {
    metastore::InodeAttr {
        inode_id,
        parent_id,
        name: name.to_owned(),
        kind: kind as i32,
        mtime_ms: 1_700_000_000_000,
        ..Default::default()
    }
}

impl MockMetaStore {
    pub fn new() -> Self {
        let mut inodes = BTreeMap::new();
        inodes.insert(
            ROOT_INODE_ID,
            attrs(ROOT_INODE_ID, 0, "", metastore::InodeType::Directory),
        );
        let tree = Tree {
            inodes,
            children: BTreeMap::from([(ROOT_INODE_ID, Vec::new())]),
            next_id: 2,
            // Small, so that every listing pages.
            page_size: 3,
            ..Tree::default()
        };
        Self(Arc::new(Mutex::new(tree)))
    }

    /// Makes every call wait this long before answering: a slow shard.
    pub fn set_delay(&self, delay: Duration) {
        self.0.lock().delay = Some(delay);
    }

    pub fn set_page_size(&self, page_size: u32) {
        self.0.lock().page_size = page_size.max(1);
    }

    /// Makes every call go unanswered from now on.
    pub fn set_down(&self) {
        self.0.lock().down = true;
    }

    /// What `Import` reports to have created.
    pub fn set_import_result(&self, files: u64, dirs: u64) {
        self.0.lock().import = metastore::ImportResponse {
            imported_files: files,
            imported_dirs: dirs,
        };
    }

    /// Makes the next inode allocated get `id` or a higher one.
    pub fn reserve_inodes_up_to(&self, id: InodeId) {
        let mut tree = self.0.lock();
        tree.next_id = tree.next_id.max(id);
    }

    /// A directory below `parent`. Returns its inode id.
    pub fn dir(&self, parent: InodeId, name: &str) -> InodeId {
        self.insert(parent, name, metastore::InodeType::Directory)
    }

    /// A file below `parent` of `size` bytes in blocks of `block_size`, at
    /// version 1. Returns its inode id.
    pub fn file(
        &self,
        parent: InodeId,
        name: &str,
        mount_id: MountId,
        ufs_rel_path: &str,
        size: u64,
        block_size: u32,
    ) -> InodeId {
        let inode_id = self.insert(parent, name, metastore::InodeType::File);
        let mut tree = self.0.lock();
        let attr = tree.inodes.get_mut(&inode_id).unwrap();
        attr.mount_id = mount_id;
        attr.mount_rev = 1;
        attr.ufs_rel_path = ufs_rel_path.to_owned();
        attr.file_version = 1;
        attr.etag = format!("etag-{inode_id}-1");
        attr.size = size;
        attr.block_size = block_size;
        inode_id
    }

    /// A directory of a chosen inode id below `parent`.
    pub fn dir_as(&self, inode_id: InodeId, parent: InodeId, name: &str) {
        let mut tree = self.0.lock();
        let kind = metastore::InodeType::Directory;
        tree.inodes
            .insert(inode_id, attrs(inode_id, parent, name, kind));
        tree.children.entry(inode_id).or_default();
        link(&mut tree, parent, inode_id, name);
    }

    /// The object behind `inode` is overwritten by one of `new_size` bytes.
    /// The next `Refresh` expecting the stored version moves the inode on to
    /// it.
    pub fn overwrite(&self, inode_id: InodeId, new_size: u64) {
        self.0.lock().overwrites.insert(inode_id, new_size);
    }

    /// `MetaService` calls so far, one line each.
    pub fn calls(&self) -> Vec<String> {
        self.0.lock().calls.clone()
    }

    fn insert(&self, parent: InodeId, name: &str, kind: metastore::InodeType) -> InodeId {
        let mut tree = self.0.lock();
        let inode_id = tree.next_id;
        tree.next_id += 1;
        let attr = attrs(inode_id, parent, name, kind);
        tree.inodes.insert(inode_id, attr);
        tree.children.entry(inode_id).or_default();
        link(&mut tree, parent, inode_id, name);
        inode_id
    }

    /// Serves the shard on a fresh local port. Returns its gRPC address and
    /// the task it runs in, to abort for a shard that goes away.
    pub async fn serve(&self) -> (String, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let shard = ShardServer(self.0.clone());
        let task = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(metastore::meta_service_server::MetaServiceServer::new(
                    shard,
                ))
                .serve_with_incoming(incoming(listener))
                .await
                .unwrap();
        });
        (addr, task)
    }
}

/// Lists `inode_id` below `parent`, in name order among its children: the
/// order a directory is read in.
fn link(tree: &mut Tree, parent: InodeId, inode_id: InodeId, name: &str) {
    let children = tree.children.entry(parent).or_default();
    let at = children.partition_point(|child| tree.inodes[child].name.as_str() < name);
    children.insert(at, inode_id);
}

impl Tree {
    fn child(&self, parent: InodeId, name: &str) -> Result<metastore::InodeAttr, Status> {
        self.children
            .get(&parent)
            .into_iter()
            .flatten()
            .map(|id| &self.inodes[id])
            .find(|attr| attr.name == name)
            .cloned()
            .ok_or_else(|| Status::not_found(format!("no `{name}` below inode {parent}")))
    }
}

/// What the gRPC server of a shard holds.
#[derive(Clone)]
struct ShardServer(Arc<Mutex<Tree>>);

impl ShardServer {
    /// Notes a call and makes it as slow as the shard is set to be. While
    /// the shard is down it hands back the status to fail the call with.
    async fn gate(&self, call: String) -> Option<Status> {
        let delay = {
            let mut tree = self.0.lock();
            tree.calls.push(call);
            if tree.down {
                return Some(Status::unavailable("shard is down"));
            }
            tree.delay.unwrap_or_default()
        };
        if !delay.is_zero() {
            sleep(delay).await;
        }
        None
    }
}

#[async_trait]
impl MetaService for ShardServer {
    async fn get_read_index(
        &self,
        _: Request<metastore::GetReadIndexRequest>,
    ) -> std::result::Result<Response<metastore::GetReadIndexResponse>, Status> {
        Err(Status::unimplemented("test peer"))
    }
    async fn stat_path(
        &self,
        request: Request<metastore::StatPathRequest>,
    ) -> std::result::Result<Response<metastore::InodeAttr>, Status> {
        let metastore::StatPathRequest {
            path,
            root_shard_end,
        } = request.into_inner();
        if let Some(status) = self.gate(format!("stat_path {path}")).await {
            return Err(status);
        }
        let mut attr = self.0.lock().inodes[&ROOT_INODE_ID].clone();
        for name in path.split('/').filter(|name| !name.is_empty()) {
            if attr.kind != metastore::InodeType::Directory as i32 {
                return Err(Status::invalid_argument(format!(
                    "{} is not a directory",
                    attr.name
                )));
            }
            let parent_id = attr.inode_id;
            attr = if root_shard_end != 0 && parent_id > root_shard_end {
                let high = self
                    .0
                    .lock()
                    .high_shard
                    .clone()
                    .ok_or_else(|| Status::unavailable("no shard for parent"))?;
                ShardServer(high.0)
                    .lookup(Request::new(metastore::LookupRequest {
                        parent_id,
                        name: name.to_string(),
                    }))
                    .await?
                    .into_inner()
            } else {
                self.0.lock().child(parent_id, name)?
            };
        }
        Ok(Response::new(attr))
    }

    async fn lookup(
        &self,
        request: Request<metastore::LookupRequest>,
    ) -> Result<Response<metastore::InodeAttr>, Status> {
        let request = request.into_inner();
        if let Some(status) = self
            .gate(format!("lookup {} {}", request.parent_id, request.name))
            .await
        {
            return Err(status);
        }
        self.0
            .lock()
            .child(request.parent_id, &request.name)
            .map(Response::new)
    }

    async fn get_attr(
        &self,
        request: Request<metastore::GetAttrRequest>,
    ) -> Result<Response<metastore::InodeAttr>, Status> {
        let request = request.into_inner();
        if let Some(status) = self.gate(format!("get_attr {}", request.inode_id)).await {
            return Err(status);
        }
        let tree = self.0.lock();
        let attr = tree
            .inodes
            .get(&request.inode_id)
            .ok_or_else(|| Status::not_found(format!("no inode {}", request.inode_id)))?;
        Ok(Response::new(attr.clone()))
    }

    async fn read_dir(
        &self,
        request: Request<metastore::ReadDirRequest>,
    ) -> Result<Response<metastore::ReadDirResponse>, Status> {
        let request = request.into_inner();
        if let Some(status) = self
            .gate(format!(
                "read_dir {} limit={} token={}",
                request.dir_id, request.limit, request.page_token
            ))
            .await
        {
            return Err(status);
        }
        let tree = self.0.lock();
        let children = tree.children.get(&request.dir_id).ok_or_else(|| {
            Status::not_found(format!("inode {} is no directory", request.dir_id))
        })?;
        // Children come in name order; a page starts past the name the token names.
        let start = children.partition_point(|child| {
            tree.inodes[child].name.as_str() <= request.page_token.as_str()
        });
        let page = if request.limit == 0 {
            tree.page_size
        } else {
            request.limit.min(tree.page_size)
        } as usize;
        let entries: Vec<metastore::DirEntry> = children[start..(start + page).min(children.len())]
            .iter()
            .map(|child| {
                let attr = &tree.inodes[child];
                metastore::DirEntry {
                    inode_id: *child,
                    name: attr.name.clone(),
                    kind: attr.kind,
                    attr: request.include_attrs.then(|| attr.clone()),
                }
            })
            .collect();
        let next = start + entries.len();
        Ok(Response::new(metastore::ReadDirResponse {
            entries,
            // The token is the last name of the page: the next page starts after it.
            next_page_token: if next < children.len() {
                tree.inodes[&children[next - 1]].name.clone()
            } else {
                String::new()
            },
        }))
    }

    async fn import_page(
        &self,
        _: Request<metastore::ImportPageRequest>,
    ) -> Result<Response<metastore::ImportPageResponse>, Status> {
        Err(Status::unimplemented("master-only RPC"))
    }
    async fn import(
        &self,
        request: Request<metastore::ImportRequest>,
    ) -> Result<Response<metastore::ImportResponse>, Status> {
        let request = request.into_inner();
        if let Some(status) = self
            .gate(format!(
                "import {} {} recursive={}",
                request.mount_id, request.ufs_rel_path, request.recursive
            ))
            .await
        {
            return Err(status);
        }
        Ok(Response::new(self.0.lock().import))
    }

    async fn refresh(
        &self,
        request: Request<metastore::RefreshRequest>,
    ) -> Result<Response<metastore::InodeAttr>, Status> {
        let request = request.into_inner();
        if let Some(status) = self
            .gate(format!(
                "refresh {} expected={}",
                request.inode_id, request.expected_version
            ))
            .await
        {
            return Err(status);
        }
        let mut tree = self.0.lock();
        let current = tree
            .inodes
            .get(&request.inode_id)
            .ok_or_else(|| Status::not_found(format!("no inode {}", request.inode_id)))?
            .file_version;
        // The object is only looked at for a caller holding the stored version.
        let overwrite = (current == request.expected_version)
            .then(|| tree.overwrites.remove(&request.inode_id))
            .flatten();
        let attr = tree.inodes.get_mut(&request.inode_id).unwrap();
        if let Some(size) = overwrite {
            attr.file_version += 1;
            attr.etag = format!("etag-{}-{}", attr.inode_id, attr.file_version);
            attr.size = size;
        }
        Ok(Response::new(attr.clone()))
    }
}

// ---------------------------------------------------------------------------
// Worker data plane
// ---------------------------------------------------------------------------

/// How a block is answered badly on purpose.
#[derive(Clone, Copy, PartialEq)]
enum Stumble {
    /// With this status right away.
    Status(FrameStatus),
    /// With a fine header and one byte, then `StaleVersion`.
    Cut,
}

/// Content per `(inode_id, file_version)`.
type Blocks = HashMap<(InodeId, FileVersion), Arc<[u8]>>;

struct Worker {
    /// What the worker holds, served the way a worker with every block of
    /// that version cached would serve it.
    objects: Mutex<Blocks>,
    /// Blocks answered badly on purpose: `(inode_id, file_version, block_idx)`.
    stumbles: Mutex<HashMap<(InodeId, FileVersion, BlockIdx), Stumble>>,
    requests: Mutex<Vec<ReadBlockReq>>,
    /// TCP connections accepted so far.
    connections: AtomicUsize,
    /// The accept loop and every open connection.
    tasks: Mutex<Vec<JoinHandle<()>>>,
    /// Accepts connections and never answers them: a hung worker.
    silent: bool,
}

/// The data plane of one worker. A cheap handle: clone it freely.
#[derive(Clone)]
pub struct MockWorker(Arc<Worker>);

impl MockWorker {
    pub fn new() -> Self {
        Self::build(false)
    }

    /// A worker that accepts connections and never answers: a hung one.
    pub fn silent() -> Self {
        Self::build(true)
    }

    fn build(silent: bool) -> Self {
        Self(Arc::new(Worker {
            objects: Mutex::new(HashMap::new()),
            stumbles: Mutex::new(HashMap::new()),
            requests: Mutex::new(Vec::new()),
            connections: AtomicUsize::new(0),
            tasks: Mutex::new(Vec::new()),
            silent,
        }))
    }

    /// What the worker serves for `version` of `inode`.
    pub fn hold(&self, inode_id: InodeId, version: FileVersion, content: &[u8]) {
        self.0
            .objects
            .lock()
            .insert((inode_id, version), Arc::from(content));
    }

    /// Makes block `block_idx` of that version answer `status`.
    pub fn fail(
        &self,
        inode_id: InodeId,
        version: FileVersion,
        block_idx: BlockIdx,
        status: FrameStatus,
    ) {
        self.0
            .stumbles
            .lock()
            .insert((inode_id, version, block_idx), Stumble::Status(status));
    }

    /// Makes block `block_idx` of that version start like a good answer and
    /// end `StaleVersion` after one byte.
    pub fn cut(&self, inode_id: InodeId, version: FileVersion, block_idx: BlockIdx) {
        self.0
            .stumbles
            .lock()
            .insert((inode_id, version, block_idx), Stumble::Cut);
    }

    /// Blocks asked for so far, in order.
    pub fn requests(&self) -> Vec<ReadBlockReq> {
        self.0.requests.lock().clone()
    }

    /// TCP connections accepted so far.
    pub fn connections(&self) -> usize {
        self.0.connections.load(Ordering::SeqCst)
    }

    /// Drop established sockets while keeping the same listening address.
    #[cfg(test)]
    pub(crate) async fn disconnect(&self) {
        // The first task accepts connections. Each later task owns one socket.
        let connections = self.0.tasks.lock().split_off(1);
        for task in connections {
            task.abort();
            let _ = task.await;
        }
    }

    /// Stops listening and drops every open connection, as a killed worker does.
    pub fn stop(&self) {
        for task in self.0.tasks.lock().drain(..) {
            task.abort();
        }
    }

    /// Serves the worker on a fresh local port. Returns its data plane address.
    pub async fn serve(&self) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let acceptor = self.clone();
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                acceptor.0.connections.fetch_add(1, Ordering::SeqCst);
                let worker = acceptor.clone();
                let connection = tokio::spawn(async move {
                    let _ = worker.serve_connection(stream).await;
                });
                acceptor.0.tasks.lock().push(connection);
            }
        });
        self.0.tasks.lock().push(task);
        addr
    }

    async fn serve_connection(&self, mut stream: TcpStream) -> io::Result<()> {
        if self.0.silent {
            return std::future::pending().await;
        }
        while let Ok(frame) = Frame::read_from(&mut stream).await {
            let Payload::ReadBlockReq(request) = frame.payload else {
                continue;
            };
            self.0.requests.lock().push(request.clone());
            self.answer(frame.request_id, &request, &mut stream).await?;
        }
        Ok(())
    }

    async fn answer(
        &self,
        request_id: u64,
        request: &ReadBlockReq,
        stream: &mut TcpStream,
    ) -> io::Result<()> {
        let key = (request.block.inode_id, request.block.file_version);
        let stumble = self
            .0
            .stumbles
            .lock()
            .get(&(key.0, key.1, request.block.block_idx))
            .copied();
        if let Some(Stumble::Status(status)) = stumble {
            return refuse(stream, request_id, status).await;
        }
        let Some(content) = self.0.objects.lock().get(&key).cloned() else {
            // The object moved on: what a UFS read with `If-Match` answers with a 412.
            return refuse(stream, request_id, FrameStatus::StaleVersion).await;
        };
        // The slice of the block the request names, out of the whole object.
        let block_start = request.block.block_idx as u64 * request.block.block_size as u64;
        let start = block_start + request.offset_in_block as u64;
        let end = start + request.length as u64;
        let block_len = (content.len() as u64)
            .saturating_sub(block_start)
            .min(request.block.block_size as u64);
        if end > block_start + block_len {
            return refuse(stream, request_id, FrameStatus::OutOfRange).await;
        }
        Frame {
            request_id,
            flags: 0,
            payload: Payload::ReadBlockRespHeader {
                status: FrameStatus::Ok,
                expected_len: request.length,
            },
        }
        .write_to(stream)
        .await?;
        if stumble == Some(Stumble::Cut) {
            send_chunk(
                stream,
                request_id,
                &content[start as usize..start as usize + 1],
            )
            .await?;
            // Only the terminal frame carries the verdict: a good header went
            // out already, so no second one follows.
            return Frame {
                request_id,
                flags: 0,
                payload: Payload::ReadBlockEnd {
                    final_status: FrameStatus::StaleVersion,
                    total_bytes_sent: 1,
                },
            }
            .write_to(stream)
            .await;
        }
        let data = &content[start as usize..end as usize];
        for chunk in data.chunks(CHUNK_LEN) {
            send_chunk(stream, request_id, chunk).await?;
        }
        Frame {
            request_id,
            flags: 0,
            payload: Payload::ReadBlockEnd {
                final_status: FrameStatus::Ok,
                total_bytes_sent: request.length,
            },
        }
        .write_to(stream)
        .await
    }
}

async fn send_chunk(stream: &mut TcpStream, request_id: u64, chunk: &[u8]) -> io::Result<()> {
    Frame {
        request_id,
        flags: 0,
        payload: Payload::DataChunk(Bytes::copy_from_slice(chunk)),
    }
    .write_to(stream)
    .await
}

/// Answers with a status the way a worker may: as the header, and again as
/// the terminal frame, which a client may not expect.
async fn refuse(stream: &mut TcpStream, request_id: u64, status: FrameStatus) -> io::Result<()> {
    Frame {
        request_id,
        flags: 0,
        payload: Payload::ReadBlockRespHeader {
            status,
            expected_len: 0,
        },
    }
    .write_to(stream)
    .await?;
    Frame {
        request_id,
        flags: 0,
        payload: Payload::ReadBlockEnd {
            final_status: status,
            total_bytes_sent: 0,
        },
    }
    .write_to(stream)
    .await
}
