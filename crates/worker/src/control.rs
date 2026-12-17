use super::{ShardedFoyerStore, mounts::Mounts};
use open_common::{BlockKey, config::InternalToken};
use open_fetch::{
    FetchBlockMeta, FetchEngine, FetchPolicy, FetchPriority, FetchRequest, LocalBlockStore,
    P0FetchEngine,
};
use open_proto::rpc::pb::{
    master::v1::JobKind,
    worker::v1::{worker_control_service_server::WorkerControlService, *},
};
use parking_lot::Mutex;
use std::{collections::HashMap, sync::Arc};
use tokio::sync::{Notify, watch};
use tonic::{Request, Response, Status};

type Tasks = Mutex<HashMap<(u64, u64), watch::Sender<bool>>>;
struct Running<'a>(&'a Tasks, (u64, u64));
impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.0.lock().remove(&self.1);
    }
}

pub(crate) struct Control {
    token: InternalToken,
    store: Arc<ShardedFoyerStore>,
    mounts: Arc<Mounts>,
    engine: P0FetchEngine,
    tasks: Tasks,
    shutdown: watch::Receiver<bool>,
    sync_now: Arc<Notify>,
}
impl Control {
    pub fn new(
        token: InternalToken,
        store: Arc<ShardedFoyerStore>,
        mounts: Arc<Mounts>,
        engine: P0FetchEngine,
        shutdown: watch::Receiver<bool>,
        sync_now: Arc<Notify>,
    ) -> Self {
        Self {
            token,
            store,
            mounts,
            engine,
            tasks: Default::default(),
            shutdown,
            sync_now,
        }
    }
    async fn execute(&self, req: SubmitTaskRequest, kind: JobKind) -> open_common::Result<()> {
        let policy = if kind == JobKind::Replicate && !req.source_peer_hint.is_empty() {
            FetchPolicy::PeerThenUfs {
                peer_addr: req.source_peer_hint,
            }
        } else {
            FetchPolicy::UfsOnly
        };
        for b in req.blocks {
            self.mounts.validate(b.mount_id, b.mount_rev)?;
            let key = BlockKey::new(b.inode_id, b.file_version, b.block_idx);
            if kind == JobKind::Free {
                self.store.remove(&key).await?;
                continue;
            }
            // The authenticated Master read size and ETag from the same
            // inode version. Validate the range even on a cache hit. A miss
            // still requires an exact-length If-Match read or a verified peer.
            open_common::block_len(b.file_size, b.block_size, b.block_idx)?;
            self.mounts
                .remember_size(b.inode_id, b.file_version, b.file_size);
            self.engine
                .fetch(FetchRequest {
                    meta: FetchBlockMeta {
                        key,
                        mount_id: b.mount_id,
                        mount_rev: b.mount_rev,
                        block_size: b.block_size,
                        file_size: b.file_size,
                        etag: b.etag,
                        ufs_rel_path: b.ufs_rel_path,
                    },
                    policy: policy.clone(),
                    priority: FetchPriority::Background,
                })
                .await?;
        }
        Ok(())
    }
}
#[tonic::async_trait]
impl WorkerControlService for Control {
    async fn get_worker_stats(
        &self,
        _: Request<GetWorkerStatsRequest>,
    ) -> Result<Response<WorkerStats>, Status> {
        let disks = self.store.status();
        Ok(Response::new(WorkerStats {
            running_tasks: self.tasks.lock().len() as u64,
            cache_used_bytes: disks.iter().map(|d| d.used_bytes).sum(),
            disks,
        }))
    }
    async fn submit_task(
        &self,
        request: Request<SubmitTaskRequest>,
    ) -> Result<Response<SubmitTaskResponse>, Status> {
        open_proto::rpc::authorize_internal(&request, &self.token)?;
        let req = request.into_inner();
        let kind = req.kind();
        if matches!(kind, JobKind::Unspecified | JobKind::Import) {
            return Err(Status::invalid_argument("unsupported job kind"));
        }
        let key = (req.job_id, req.task_id);
        let (tx, mut cancelled) = watch::channel(false);
        {
            use std::collections::hash_map::Entry;
            match self.tasks.lock().entry(key) {
                Entry::Vacant(e) => {
                    e.insert(tx);
                }
                Entry::Occupied(_) => return Err(Status::already_exists("task is running")),
            }
        }
        let mut shutdown = self.shutdown.clone();
        let _running = Running(&self.tasks, key);
        tokio::select! {
            biased;
            _ = shutdown.wait_for(|stop| *stop) => return Err(Status::unavailable("worker stopping")),
            _ = cancelled.changed() => return Err(Status::cancelled("job cancelled")),
            result = self.execute(req, kind) => result.map_err(|e| match e {
                open_common::Error::InvalidMount(_) => {
                    self.sync_now.notify_one();
                    Status::unavailable(e.to_string())
                }
                open_common::Error::Cancelled(_) => Status::cancelled(e.to_string()),
                open_common::Error::StaleVersion(_) => Status::failed_precondition("source version changed"),
                open_common::Error::InvalidArgument(_) | open_common::Error::OutOfRange(_) => Status::invalid_argument(e.to_string()),
                _ => Status::internal(e.to_string()),
            })?,
        }
        Ok(Response::new(SubmitTaskResponse {}))
    }
    async fn cancel_job(
        &self,
        request: Request<CancelJobRequest>,
    ) -> Result<Response<CancelJobResponse>, Status> {
        open_proto::rpc::authorize_internal(&request, &self.token)?;
        for ((job, _), tx) in self.tasks.lock().iter() {
            if *job == request.get_ref().job_id {
                tx.send_replace(true);
            }
        }
        Ok(Response::new(CancelJobResponse {}))
    }
}
