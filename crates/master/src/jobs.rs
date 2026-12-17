use crate::{
    service::Service,
    state::{Command, Reply, StoredJob},
};
use open_consensus::openraft::async_runtime::watch::WatchReceiver;
use open_job::*;
use open_proto::rpc::pb::{master::v1 as m, metastore::v1 as meta, worker::v1 as w};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tonic::{
    Request, Response, Status,
    transport::{Channel, Endpoint},
};

impl Service {
    pub(crate) async fn enqueue(
        &self,
        job: JobRecord,
        key: Option<String>,
    ) -> Result<StoredJob, Status> {
        let Reply::Job(saved) = self.write(Command::CreateCheckedJob(job, key)).await? else {
            unreachable!()
        };
        self.job_wake.notify_one();
        Ok(saved)
    }

    pub(crate) async fn resolve_mount(&self, name: &str) -> Result<u32, Status> {
        self.read().await?;
        self.store
            .inspect(|_, s| s.mounts.values().find(|m| m.name == name).map(|m| m.id))
            .ok_or_else(|| Status::not_found(format!("no mount registered at /{name}")))
    }

    fn scheduler(&self) -> JobScheduler {
        let master = Arc::new(self.clone());
        let rpc = Arc::new(RpcClients {
            token: self.cfg.internal_token.clone(),
            workers: Default::default(),
        });
        JobScheduler::new(master.clone(), master, rpc.clone(), rpc)
    }
}
const FALLBACK: Duration = Duration::from_millis(20);

// One consumer. A notification is a hint to harvest all committed jobs, never
// a unit of work. Notify stores at most one permit while a pass is running.
async fn wait_for_jobs(wake: &tokio::sync::Notify) {
    tokio::select! {
        _ = wake.notified() => {
            // Fixed window from the first event. A sustained burst cannot
            // postpone the pass by repeatedly extending the deadline.
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        _ = tokio::time::sleep(FALLBACK) => {}
    }
}

pub async fn run(svc: Service) {
    let scheduler = svc.scheduler();
    let mut metrics = svc.node.metrics();
    loop {
        let Some(term) = svc.leader_term() else {
            if metrics.wait_until(|m| m.state.is_leader()).await.is_err() {
                return;
            }
            continue;
        };
        // Drop the watch read guard before yielding or waiting for more jobs.
        let result = tokio::select! {
            changed = metrics.wait_until(|m| !m.state.is_leader() || m.current_term != term) => {
                if changed.is_err() { return; }
                continue;
            }
            result = scheduler.tick_with_hint() => result,
        };
        match result {
            Ok(true) => tokio::task::yield_now().await,
            Ok(false) => wait_for_jobs(&svc.job_wake).await,
            Err(e) => {
                tracing::debug!(%e, "job scheduler pass interrupted");
                // Store/leadership failures affect the whole pass.
                tokio::time::sleep(FALLBACK).await;
            }
        }
    }
}
#[async_trait::async_trait]
impl JobStore for Service {
    async fn create(&self, job: JobRecord) -> Result<JobRecord, Status> {
        Ok(self.enqueue(job, None).await?.record)
    }
    async fn get(&self, id: u64) -> Result<JobRecord, Status> {
        self.store
            .inspect(|_, s| s.placement.jobs.get(&id).map(|j| j.record.clone()))
            .ok_or_else(|| Status::not_found("unknown job"))
    }
    async fn active_jobs(&self) -> Result<Vec<JobRecord>, Status> {
        let jobs: Vec<_> = self.store.inspect(|_, s| {
            s.placement
                .active_ids
                .iter()
                .map(|id| s.placement.jobs[id].record.clone())
                .collect()
        });
        if !jobs.is_empty() {
            self.read().await?;
        }
        Ok(jobs)
    }
    async fn checkpoint(
        &self,
        prev: &JobRecord,
        next: JobRecord,
        result: PageResult,
    ) -> Result<(), Status> {
        self.write(Command::AdvanceJob(prev.clone(), next, result))
            .await
            .map(|_| ())
    }
    async fn mark_cancelled(&self, id: u64) -> Result<(), Status> {
        self.write(Command::CancelJob(id)).await.map(|_| ())
    }
}
impl ClusterSnapshot for Service {
    fn leader_term(&self) -> Option<u64> {
        let metrics = self.node.metrics();
        let m = metrics.borrow_watched();
        m.state.is_leader().then_some(m.current_term)
    }
    fn slot_version(&self) -> u64 {
        self.store.inspect(|_, s| s.slot_version)
    }
    fn snapshot(&self) -> View {
        self.store.inspect(|_, s| View {
            slot_version: s.slot_version,
            slots: s.placement.slots.clone(),
            mounts: s
                .mounts
                .iter()
                .map(|(&id, m)| (id, m.name.clone()))
                .collect(),
            workers: s
                .workers
                .iter()
                .filter(|(id, _)| !s.placement.offline.contains(id))
                .map(|(&id, w)| {
                    (
                        id,
                        m::WorkerInfo {
                            worker_id: id,
                            data_addr: w.data.clone(),
                            control_addr: w.control.clone(),
                        },
                    )
                })
                .collect(),
            meta_routes: self.meta_routes(),
        })
    }
}

// Keep counters with the continuation without changing the serialized
// JobRecord layout for existing block jobs.
#[derive(Default, serde::Serialize, serde::Deserialize)]
struct ImportCursor {
    token: String,
    files: u64,
    dirs: u64,
}
impl ImportCursor {
    fn read(job: &JobRecord) -> Result<Self, Status> {
        if job.kind != JobKind::Import || job.list_cursor.is_empty() {
            return Ok(Self::default());
        }
        bincode::deserialize(&job.list_cursor).map_err(|e| Status::internal(e.to_string()))
    }
}
fn info(j: JobRecord) -> Result<m::JobInfo, Status> {
    let import = ImportCursor::read(&j)?;
    let state = match j.state {
        JobState::Pending => m::JobState::Pending,
        JobState::Running => m::JobState::Running,
        JobState::Succeeded => m::JobState::Succeeded,
        JobState::Failed => m::JobState::Failed,
        JobState::Cancelled => m::JobState::Cancelled,
    };
    Ok(m::JobInfo {
        job_id: j.job_id,
        kind: m::JobKind::from(j.kind).into(),
        mount_id: j.mount_id,
        target_path: j.target_path,
        recursive: j.recursive,
        replicas: j.replicas,
        bandwidth_limit: j.bandwidth_limit,
        state: state.into(),
        error: j.error,
        progress: Some(m::JobProgress {
            total_blocks: j.progress.total_blocks,
            done_blocks: j.progress.done_blocks,
            failed_blocks: j.progress.failed_blocks,
            imported_files: import.files,
            completed_dirs: import.dirs,
        }),
    })
}
// Keep the full namespace path for status, and pass just its suffix to UFS.
// A mount root maps to the empty prefix. Preserve a trailing directory slash.
fn import_target(path: &str) -> Result<(&str, &str), Status> {
    let path = path
        .strip_prefix('/')
        .filter(|p| !p.is_empty())
        .ok_or_else(|| {
            Status::invalid_argument("expected an absolute import path such as /ds or /ds/train")
        })?;
    Ok(path.split_once('/').unwrap_or((path, "")))
}

#[tonic::async_trait]
impl m::job_service_server::JobService for Service {
    async fn submit_job(
        &self,
        r: Request<m::SubmitJobRequest>,
    ) -> Result<Response<m::JobInfo>, Status> {
        let mut r = r.into_inner();
        if r.target_path.contains('\0') || r.target_path.split('/').any(|p| p == "." || p == "..") {
            return Err(Status::invalid_argument("invalid target path"));
        }
        let kind = match r.kind() {
            m::JobKind::Load => JobKind::Load,
            m::JobKind::Free => JobKind::Free,
            m::JobKind::Replicate => JobKind::Replicate,
            m::JobKind::Import => {
                if r.replicas != 0 || r.bandwidth_limit != 0 {
                    return Err(Status::invalid_argument(
                        "import does not transfer data blocks",
                    ));
                }
                if r.target_path.contains("//") {
                    return Err(Status::invalid_argument("empty import path component"));
                }
                if r.mount_id == 0 {
                    let (name, _) = import_target(&r.target_path)?;
                    // Resolve only the mount. The subtree may be entirely unknown
                    // to MetaStore. CreateJob rechecks the immutable ID at commit
                    // so a concurrent remount cannot redirect this import.
                    r.mount_id = self.resolve_mount(name).await?;
                } else if r.target_path.starts_with('/') {
                    return Err(Status::invalid_argument(
                        "omit mount ID for an absolute import path",
                    ));
                }
                JobKind::Import
            }
            _ => return Err(Status::invalid_argument("invalid job kind")),
        };
        let j = self
            .create(JobRecord::pending(
                kind,
                r.mount_id,
                r.target_path,
                r.recursive,
                r.replicas,
                r.bandwidth_limit,
            ))
            .await?;
        Ok(Response::new(info(j)?))
    }
    async fn get_job_status(
        &self,
        r: Request<m::GetJobStatusRequest>,
    ) -> Result<Response<m::JobInfo>, Status> {
        self.read().await?;
        Ok(Response::new(info(self.get(r.into_inner().job_id).await?)?))
    }
    async fn cancel_job(
        &self,
        r: Request<m::CancelJobRequest>,
    ) -> Result<Response<m::CancelJobResponse>, Status> {
        self.scheduler().cancel(r.into_inner().job_id).await?;
        Ok(Response::new(m::CancelJobResponse {}))
    }
}
struct RpcClients {
    token: open_common::config::InternalToken,
    workers: parking_lot::Mutex<BTreeMap<String, (Duration, Channel)>>,
}

impl RpcClients {
    fn worker_channel(&self, addr: &str, timeout: Duration) -> Result<Channel, Status> {
        // Endpoint timeouts apply to every RPC on the channel. A throttled
        // transfer can need a different deadline even for the same worker.
        let mut workers = self.workers.lock();
        if let Some((deadline, channel)) = workers.get(addr)
            && *deadline == timeout
        {
            return Ok(channel.clone());
        }
        // Install a single lazy channel before concurrent submissions poll it.
        let channel = endpoint(addr, timeout)?.connect_lazy();
        workers.insert(addr.to_owned(), (timeout, channel.clone()));
        Ok(channel)
    }
}

fn endpoint(addr: &str, timeout: Duration) -> Result<Endpoint, Status> {
    let url = if addr.contains("://") {
        addr.to_owned()
    } else {
        format!("http://{addr}")
    };
    Ok(Endpoint::from_shared(url)
        .map_err(|e| Status::invalid_argument(e.to_string()))?
        .timeout(timeout)
        .connect_timeout(Duration::from_secs(3)))
}

async fn channel(addr: &str, timeout: Duration) -> Result<Channel, Status> {
    endpoint(addr, timeout)?
        .connect()
        .await
        .map_err(|e| Status::unavailable(e.to_string()))
}
#[async_trait::async_trait]
impl WorkerDispatcher for RpcClients {
    async fn submit(
        &self,
        addr: &str,
        task: w::SubmitTaskRequest,
        limit: u64,
    ) -> Result<(), Status> {
        let batch_bytes: u64 = task
            .blocks
            .iter()
            .map(|b| {
                let block = u64::from(b.block_size);
                b.file_size
                    .saturating_sub(u64::from(b.block_idx) * block)
                    .min(block)
            })
            .sum();
        let transfer_secs = if limit == 0 {
            0
        } else {
            batch_bytes.div_ceil(limit)
        };
        let timeout = Duration::from_secs(60 + transfer_secs);
        let mut req = open_proto::rpc::internal_request(task, &self.token);
        req.set_timeout(timeout);
        req.metadata_mut()
            .insert("x-open-bandwidth-limit", limit.into());
        w::worker_control_service_client::WorkerControlServiceClient::new(
            self.worker_channel(addr, timeout)?,
        )
        .submit_task(req)
        .await?;
        Ok(())
    }
    async fn cancel(&self, addr: &str, id: u64) -> Result<(), Status> {
        let mut req =
            open_proto::rpc::internal_request(w::CancelJobRequest { job_id: id }, &self.token);
        req.set_timeout(Duration::from_secs(5));
        w::worker_control_service_client::WorkerControlServiceClient::new(
            channel(addr, Duration::from_secs(5)).await?,
        )
        .cancel_job(req)
        .await?;
        Ok(())
    }
}

struct Listing<'a> {
    view: &'a View,
    channels: BTreeMap<String, Channel>,
}
impl Listing<'_> {
    async fn client(
        &mut self,
        id: u64,
    ) -> Result<meta::meta_service_client::MetaServiceClient<Channel>, Status> {
        let addr = &self
            .view
            .meta_routes
            .iter()
            .find(|r| (r.inode_id_start..=r.inode_id_end).contains(&id))
            .ok_or_else(|| Status::unavailable("missing MetaRoute"))?
            .address;
        if !self.channels.contains_key(addr) {
            self.channels
                .insert(addr.clone(), channel(addr, Duration::from_secs(5)).await?);
        }
        Ok(meta::meta_service_client::MetaServiceClient::new(
            self.channels[addr].clone(),
        ))
    }
}
#[async_trait::async_trait]
impl MetaLister for RpcClients {
    async fn import_page(&self, job: &JobRecord, view: &View) -> Result<(Vec<u8>, bool), Status> {
        let mount = view
            .mounts
            .get(&job.mount_id)
            .ok_or_else(|| Status::not_found("mount removed"))?;
        let relative = if job.target_path.starts_with('/') {
            let (name, relative) = import_target(&job.target_path)?;
            if name != mount {
                return Err(Status::failed_precondition("import mount changed"));
            }
            relative
        } else {
            // Existing jobs submitted with an explicit mount ID store a relative key.
            job.target_path.as_str()
        };
        let mut cursor = ImportCursor::read(job)?;
        let mut listing = Listing {
            view,
            channels: Default::default(),
        };
        let mut client = listing.client(open_common::ROOT_INODE_ID).await?;
        let page = client
            .import_page(open_proto::rpc::internal_request(
                meta::ImportPageRequest {
                    target: Some(meta::ImportRequest {
                        mount_id: job.mount_id,
                        ufs_rel_path: relative.to_owned(),
                        recursive: job.recursive,
                    }),
                    page_token: cursor.token,
                },
                &self.token,
            ))
            .await?
            .into_inner();
        cursor.files += page.imported_files;
        cursor.dirs += page.completed_dirs;
        cursor.token = page.next_page_token;
        let done = cursor.token.is_empty();
        Ok((
            bincode::serialize(&cursor).map_err(|e| Status::internal(e.to_string()))?,
            done,
        ))
    }

    async fn page(&self, job: &JobRecord, view: &View) -> Result<Page, Status> {
        // All tasks on this page use a single placement snapshot. Limit
        // the connections to one page so stale workers cannot accumulate.
        self.workers.lock().clear();
        let mut listing = Listing {
            view,
            channels: Default::default(),
        };
        let name = view
            .mounts
            .get(&job.mount_id)
            .ok_or_else(|| Status::not_found("mount removed"))?;
        // DFS stack of directory inode and exclusive ReadDir continuation.
        let mut stack: Vec<(u64, String)> = if job.list_cursor.is_empty() {
            let mut parent = open_common::ROOT_INODE_ID;
            let mut attr = meta::InodeAttr::default();
            for component in std::iter::once(name.as_str())
                .chain(job.target_path.split('/').filter(|p| !p.is_empty()))
            {
                attr = listing
                    .client(parent)
                    .await?
                    .lookup(meta::LookupRequest {
                        parent_id: parent,
                        name: component.into(),
                    })
                    .await?
                    .into_inner();
                if attr.mount_id != job.mount_id {
                    return Err(Status::failed_precondition("mount rebound"));
                }
                parent = attr.inode_id;
            }
            if attr.kind() == meta::InodeType::File {
                return Ok(Page {
                    files: vec![attr],
                    next_cursor: None,
                });
            }
            vec![(parent, String::new())]
        } else {
            bincode::deserialize(&job.list_cursor).map_err(|e| Status::internal(e.to_string()))?
        };
        let (dir, token) = stack
            .pop()
            .ok_or_else(|| Status::internal("empty listing cursor"))?;
        let page = listing
            .client(dir)
            .await?
            .read_dir(meta::ReadDirRequest {
                dir_id: dir,
                page_token: token,
                limit: 32,
                include_attrs: true,
            })
            .await?
            .into_inner();
        if !page.next_page_token.is_empty() {
            stack.push((dir, page.next_page_token));
        }
        let mut files = vec![];
        for e in page.entries {
            if e.kind() == meta::InodeType::File {
                // ReadDir already resolves the inode in the directory's read
                // view. Keep the version, length and ETag from that same view.
                let attr = e
                    .attr
                    .filter(|a| a.inode_id == e.inode_id && a.kind == e.kind)
                    .ok_or_else(|| Status::data_loss("missing or inconsistent file attributes"))?;
                files.push(attr);
            } else if job.recursive {
                stack.push((e.inode_id, String::new()));
            }
        }
        let next_cursor = if stack.is_empty() {
            None
        } else {
            Some(bincode::serialize(&stack).map_err(|e| Status::internal(e.to_string()))?)
        };
        Ok(Page { files, next_cursor })
    }
}

#[cfg(test)]
mod wake_tests {
    use super::*;
    use tokio::{sync::Notify, time::Instant};

    #[tokio::test(start_paused = true)]
    async fn bursts_before_wait_cost_one_wake_then_fall_back() {
        let wake = Notify::new();
        for _ in 0..10_000 {
            wake.notify_one();
        }
        let start = Instant::now();
        wait_for_jobs(&wake).await;
        assert!(start.elapsed() < FALLBACK);
        let start = Instant::now();
        wait_for_jobs(&wake).await;
        assert_eq!(start.elapsed(), FALLBACK);
    }
}
