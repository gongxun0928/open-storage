use crate::{
    service::Service,
    state::{Command, Reply},
};
use open_job::*;
use open_proto::rpc::pb::{master::v1 as m, metastore::v1 as meta, worker::v1 as w};
use std::{sync::Arc, time::Duration};
use tonic::{
    Request, Response, Status,
    transport::{Channel, Endpoint},
};

impl Service {
    fn scheduler(&self) -> JobScheduler {
        let master = Arc::new(self.clone());
        JobScheduler::new(
            master.clone(),
            master,
            Arc::new(RpcClients),
            Arc::new(RpcClients),
        )
    }
}
pub async fn run(svc: Service) {
    let scheduler = svc.scheduler();
    let mut metrics = svc.node.metrics();
    loop {
        if let Some(term) = svc.leader_term() {
            tokio::select! {
                _ = metrics.wait_for(|m| !m.state.is_leader() || m.current_term != term) => (),
                result = scheduler.tick() => {
                    if let Err(e) = result {
                        tracing::debug!(%e, "job scheduler pass interrupted");
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
#[async_trait::async_trait]
impl JobStore for Service {
    async fn create(&self, job: JobRecord) -> Result<JobRecord, Status> {
        let Reply::Job(job) = self.write(Command::CreateJob(job)).await? else {
            unreachable!()
        };
        Ok(job)
    }
    async fn get(&self, id: u64) -> Result<JobRecord, Status> {
        self.store
            .inspect(|_, s| s.placement.jobs.get(&id).cloned())
            .ok_or_else(|| Status::not_found("unknown job"))
    }
    async fn active_jobs(&self) -> Result<Vec<JobRecord>, Status> {
        let jobs: Vec<_> = self.store.inspect(|_, s| {
            s.placement
                .jobs
                .values()
                .filter(|j| j.state.active())
                .cloned()
                .collect()
        });
        if !jobs.is_empty() {
            self.read().await?;
        }
        Ok(jobs)
    }
    async fn checkpoint(&self, prev: &JobRecord, next: JobRecord) -> Result<(), Status> {
        self.write(Command::CheckpointJob(prev.clone(), next))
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
        let m = metrics.borrow();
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

fn info(j: JobRecord) -> m::JobInfo {
    let state = match j.state {
        JobState::Pending => m::JobState::Pending,
        JobState::Running => m::JobState::Running,
        JobState::Succeeded => m::JobState::Succeeded,
        JobState::Failed => m::JobState::Failed,
        JobState::Cancelled => m::JobState::Cancelled,
    };
    m::JobInfo {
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
        }),
    }
}
#[tonic::async_trait]
impl m::job_service_server::JobService for Service {
    async fn submit_job(
        &self,
        r: Request<m::SubmitJobRequest>,
    ) -> Result<Response<m::JobInfo>, Status> {
        let r = r.into_inner();
        let kind = match r.kind() {
            m::JobKind::Load => JobKind::Load,
            m::JobKind::Free => JobKind::Free,
            m::JobKind::Replicate => JobKind::Replicate,
            _ => return Err(Status::invalid_argument("invalid job kind")),
        };
        if r.target_path.contains('\0') || r.target_path.split('/').any(|p| p == "." || p == "..") {
            return Err(Status::invalid_argument("invalid target path"));
        }
        let j = self
            .create(JobRecord {
                job_id: 0,
                kind,
                mount_id: r.mount_id,
                target_path: r.target_path,
                recursive: r.recursive,
                replicas: r.replicas,
                bandwidth_limit: r.bandwidth_limit,
                state: JobState::Pending,
                list_cursor: vec![],
                progress: Progress::default(),
                error: String::new(),
            })
            .await?;
        Ok(Response::new(info(j)))
    }
    async fn get_job_status(
        &self,
        r: Request<m::GetJobStatusRequest>,
    ) -> Result<Response<m::JobInfo>, Status> {
        self.read().await?;
        Ok(Response::new(info(self.get(r.into_inner().job_id).await?)))
    }
    async fn cancel_job(
        &self,
        r: Request<m::CancelJobRequest>,
    ) -> Result<Response<m::CancelJobResponse>, Status> {
        self.scheduler().cancel(r.into_inner().job_id).await?;
        Ok(Response::new(m::CancelJobResponse {}))
    }
}
struct RpcClients;
async fn channel(addr: &str, timeout: Duration) -> Result<Channel, Status> {
    let url = if addr.contains("://") {
        addr.to_owned()
    } else {
        format!("http://{addr}")
    };
    Endpoint::from_shared(url)
        .map_err(|e| Status::invalid_argument(e.to_string()))?
        .timeout(timeout)
        .connect_timeout(Duration::from_secs(3))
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
        size: u64,
    ) -> Result<(), Status> {
        let batch_bytes: u64 = task
            .blocks
            .iter()
            .map(|b| {
                let block = u64::from(b.block_size);
                size.saturating_sub(u64::from(b.block_idx) * block)
                    .min(block)
            })
            .sum();
        let transfer_secs = if limit == 0 {
            0
        } else {
            batch_bytes.div_ceil(limit)
        };
        let timeout = Duration::from_secs(60 + transfer_secs);
        let mut req = Request::new(task);
        req.set_timeout(timeout);
        req.metadata_mut()
            .insert("x-open-bandwidth-limit", limit.into());
        req.metadata_mut().insert("x-open-file-size", size.into());
        w::worker_control_service_client::WorkerControlServiceClient::new(
            channel(addr, timeout).await?,
        )
        .submit_task(req)
        .await?;
        Ok(())
    }
    async fn cancel(&self, addr: &str, id: u64) -> Result<(), Status> {
        let mut req = Request::new(w::CancelJobRequest { job_id: id });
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
    channels: std::collections::BTreeMap<String, Channel>,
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
    async fn page(&self, job: &JobRecord, view: &View) -> Result<Page, Status> {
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
                include_attrs: false,
            })
            .await?
            .into_inner();
        if !page.next_page_token.is_empty() {
            stack.push((dir, page.next_page_token));
        }
        let mut files = vec![];
        for e in page.entries {
            if e.kind() == meta::InodeType::File {
                files.push(
                    listing
                        .client(e.inode_id)
                        .await?
                        .get_attr(meta::GetAttrRequest {
                            inode_id: e.inode_id,
                        })
                        .await?
                        .into_inner(),
                );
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
