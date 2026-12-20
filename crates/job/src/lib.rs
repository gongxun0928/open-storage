//! Leader-driven, page-checkpointed background cache jobs.
use async_trait::async_trait;
use futures::future::join_all;
use open_common::SlotTable;
use open_proto::rpc::pb::{master::v1 as m, metastore::v1::InodeAttr, worker::v1 as w};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};
use tokio::time::{Duration, Instant};
use tonic::{Code, Status};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum JobKind {
    Load,
    Free,
    Replicate,
    Import,
}
impl From<JobKind> for m::JobKind {
    fn from(k: JobKind) -> Self {
        match k {
            JobKind::Load => Self::Load,
            JobKind::Free => Self::Free,
            JobKind::Replicate => Self::Replicate,
            JobKind::Import => Self::Import,
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum JobState {
    Pending,
    Running,
    Succeeded,
    Failed,
    Cancelled,
}
impl JobState {
    pub fn active(self) -> bool {
        matches!(self, Self::Pending | Self::Running)
    }
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Progress {
    pub total_blocks: u64,
    pub done_blocks: u64,
    pub failed_blocks: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobRecord {
    pub job_id: u64,
    pub kind: JobKind,
    pub mount_id: u32,
    pub target_path: String,
    pub recursive: bool,
    pub replicas: u32,
    pub state: JobState,
    pub list_cursor: Vec<u8>,
    pub progress: Progress,
    pub error: String,
}

impl JobRecord {
    pub fn pending(
        kind: JobKind,
        mount_id: u32,
        target_path: String,
        recursive: bool,
        replicas: u32,
    ) -> Self {
        Self {
            job_id: 0,
            kind,
            mount_id,
            target_path,
            recursive,
            replicas,
            state: JobState::Pending,
            list_cursor: vec![],
            progress: Progress::default(),
            error: String::new(),
        }
    }
}

/// Committed with the page cursor. Discard this delta when a page is retried.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct PageResult {
    pub loaded_bytes: u64,
    pub failure: Option<JobFailure>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum JobFailure {
    PathNotFound,
    PermissionDenied,
    InvalidMetadata,
    PreconditionFailed,
    LoadFailed,
    FreeFailed,
    MetadataFailed,
}

#[async_trait]
pub trait JobStore: Send + Sync {
    async fn create(&self, job: JobRecord) -> Result<JobRecord, Status>;
    async fn get(&self, id: u64) -> Result<JobRecord, Status>;
    async fn active_jobs(&self) -> Result<Vec<JobRecord>, Status>;
    /// Atomically replace only if the previous record still matches.
    async fn checkpoint(
        &self,
        previous: &JobRecord,
        next: JobRecord,
        result: PageResult,
    ) -> Result<(), Status>;
    async fn mark_cancelled(&self, id: u64) -> Result<(), Status>;
}
pub struct View {
    pub slot_version: u64,
    pub slots: Option<SlotTable>,
    pub workers: BTreeMap<u64, m::WorkerInfo>,
    pub mounts: BTreeMap<u32, String>,
    pub meta_routes: Vec<m::MetaRoute>,
}
pub trait ClusterSnapshot: Send + Sync {
    /// A term is present only while this node is the leader.
    fn leader_term(&self) -> Option<u64>;
    fn snapshot(&self) -> View;
    fn slot_version(&self) -> u64;
}
pub struct Page {
    pub files: Vec<InodeAttr>,
    pub next_cursor: Option<Vec<u8>>,
}
#[async_trait]
pub trait MetaLister: Send + Sync {
    async fn page(&self, job: &JobRecord, view: &View) -> Result<Page, Status>;
    /// Return the checkpoint (including progress) and whether the import reached EOF.
    async fn import_page(&self, job: &JobRecord, view: &View) -> Result<(Vec<u8>, bool), Status>;
}
#[async_trait]
pub trait WorkerDispatcher: Send + Sync {
    /// Return success after every block is committed, including on replay.
    async fn submit(&self, addr: &str, task: w::SubmitTaskRequest) -> Result<(), Status>;
    async fn cancel(&self, addr: &str, id: u64) -> Result<(), Status>;
}

#[derive(Default)]
struct Retries {
    term: Option<u64>,
    jobs: BTreeMap<u64, (Instant, Duration)>,
}

impl Retries {
    fn defer(&mut self, id: u64) {
        let delay = self
            .jobs
            .get(&id)
            .map_or(Duration::from_millis(20), |(_, d)| {
                (*d * 2).min(Duration::from_secs(1))
            });
        self.jobs.insert(id, (Instant::now() + delay, delay));
    }
}

pub struct JobScheduler {
    retries: parking_lot::Mutex<Retries>,
    store: Arc<dyn JobStore>,
    cluster: Arc<dyn ClusterSnapshot>,
    meta: Arc<dyn MetaLister>,
    workers: Arc<dyn WorkerDispatcher>,
}
impl JobScheduler {
    pub fn new(
        store: Arc<dyn JobStore>,
        cluster: Arc<dyn ClusterSnapshot>,
        meta: Arc<dyn MetaLister>,
        workers: Arc<dyn WorkerDispatcher>,
    ) -> Self {
        Self {
            retries: Default::default(),
            store,
            cluster,
            meta,
            workers,
        }
    }

    pub async fn cancel(&self, id: u64) -> Result<(), Status> {
        self.store.mark_cancelled(id).await?;
        if self.store.get(id).await?.kind == JobKind::Import {
            return Ok(());
        }
        // All live workers, including owners of earlier slot placements.
        let mut calls = tokio::task::JoinSet::new();
        for w in self.cluster.snapshot().workers.into_values() {
            let client = self.workers.clone();
            calls.spawn(async move { client.cancel(&w.control_addr, id).await });
        }
        let mut failure = None;
        while let Some(result) = calls.join_next().await {
            match result {
                Ok(Ok(())) => (),
                Ok(Err(e)) => failure = Some(e),
                Err(e) => failure = Some(Status::internal(e.to_string())),
            }
        }
        failure.map_or(Ok(()), Err)
    }

    /// A pass retries each active job from the last committed page, taking a fresh placement.
    pub async fn tick(&self) -> Result<(), Status> {
        self.tick_with_hint().await.map(|_| ())
    }

    /// Harvest one page per eligible job. Only cursor progress committed by
    /// this leader warrants another pass without waiting for a notification.
    pub async fn tick_with_hint(&self) -> Result<bool, Status> {
        let Some(term) = self.cluster.leader_term() else {
            return Ok(false);
        };
        let jobs = self.store.active_jobs().await?;
        {
            let mut retries = self.retries.lock();
            if retries.term != Some(term) {
                retries.jobs.clear();
                retries.term = Some(term);
            } else if !retries.jobs.is_empty() {
                // Discard deadlines of cancelled jobs, even when no work remains.
                let active: std::collections::BTreeSet<_> = jobs.iter().map(|j| j.job_id).collect();
                retries.jobs.retain(|id, _| active.contains(id));
            }
        }
        let mut more = false;
        for mut job in jobs {
            let id = job.job_id;
            if self
                .retries
                .lock()
                .jobs
                .get(&id)
                .is_some_and(|(at, _)| Instant::now() < *at)
            {
                continue;
            }
            self.guard(term, &job).await?;
            if job.state == JobState::Pending {
                let before = job.clone();
                job.state = JobState::Running;
                self.store
                    .checkpoint(&before, job.clone(), PageResult::default())
                    .await?;
            }
            let mut next = job.clone();
            let mut result = PageResult::default();
            match self.page(term, &job, &mut next, &mut result).await {
                Ok(()) => (),
                Err(e)
                    if matches!(
                        e.code(),
                        Code::Unavailable
                            | Code::DeadlineExceeded
                            | Code::Cancelled
                            | Code::Aborted
                            | Code::ResourceExhausted
                    ) =>
                {
                    self.retries.lock().defer(id);
                    continue;
                }
                Err(e) => {
                    result.failure = Some(match e.code() {
                        Code::PermissionDenied | Code::Unauthenticated => {
                            JobFailure::PermissionDenied
                        }
                        Code::NotFound => JobFailure::PathNotFound,
                        Code::FailedPrecondition => JobFailure::PreconditionFailed,
                        Code::InvalidArgument | Code::OutOfRange | Code::DataLoss => {
                            JobFailure::InvalidMetadata
                        }
                        _ if next.progress.failed_blocks == job.progress.failed_blocks => {
                            JobFailure::MetadataFailed
                        }
                        _ if job.kind == JobKind::Free => JobFailure::FreeFailed,
                        _ => JobFailure::LoadFailed,
                    });
                    next.state = JobState::Failed;
                    next.error = e.to_string();
                }
            }
            self.guard(term, &job).await?;
            let active = next.state == JobState::Running;
            let advanced = next.list_cursor != job.list_cursor;
            self.store.checkpoint(&job, next, result).await?;
            if active && !advanced {
                self.retries.lock().defer(id);
            } else {
                self.retries.lock().jobs.remove(&id);
                more |= active;
            }
        }
        Ok(more)
    }
    async fn guard(&self, term: u64, job: &JobRecord) -> Result<(), Status> {
        if self.cluster.leader_term() != Some(term) {
            return Err(Status::aborted("leadership changed"));
        }
        if self.store.get(job.job_id).await? != *job {
            return Err(Status::aborted("job changed"));
        }
        Ok(())
    }
    async fn page(
        &self,
        term: u64,
        job: &JobRecord,
        next: &mut JobRecord,
        result: &mut PageResult,
    ) -> Result<(), Status> {
        let view = self.cluster.snapshot();
        if job.kind == JobKind::Import {
            let (cursor, done) = self.meta.import_page(job, &view).await?;
            next.list_cursor = cursor;
            if done {
                next.state = JobState::Succeeded;
            }
            return Ok(());
        }
        let page = self.meta.page(job, &view).await?;
        // Overlap single-block files. Large files already batch their blocks.
        let width = if job.kind == JobKind::Load
            && page.files.iter().all(|f| f.size <= u64::from(f.block_size))
        {
            4
        } else {
            1
        };
        for group in page.files.chunks(width) {
            let run = async |file: &InodeAttr| {
                let mut progress = Progress::default();
                let status = self
                    .dispatch_file(term, job, &view, file, &mut progress)
                    .await;
                (progress, status)
            };
            // Drain the group before retrying. Unacknowledged work must not
            // race a replay of the same task IDs on the next scheduler pass.
            let mut group_result = Ok(());
            for (file, (delta, status)) in group.iter().zip(join_all(group.iter().map(run)).await) {
                next.progress.total_blocks += delta.total_blocks;
                next.progress.done_blocks += delta.done_blocks;
                next.progress.failed_blocks += delta.failed_blocks;
                if job.kind == JobKind::Load {
                    // A logical block counts once after all replicas succeeded.
                    let bytes = delta.done_blocks * u64::from(file.block_size);
                    result.loaded_bytes = result.loaded_bytes.saturating_add(bytes.min(file.size));
                }
                group_result = group_result.and(status);
            }
            group_result?;
        }
        if self.cluster.slot_version() != view.slot_version {
            return Err(Status::aborted("slot owners changed"));
        }
        match page.next_cursor {
            Some(cursor) => next.list_cursor = cursor,
            None => next.state = JobState::Succeeded,
        }
        Ok(())
    }
    async fn dispatch_file(
        &self,
        term: u64,
        job: &JobRecord,
        view: &View,
        file: &InodeAttr,
        progress: &mut Progress,
    ) -> Result<(), Status> {
        if file.mount_id != job.mount_id || file.block_size == 0 {
            return Err(Status::failed_precondition("invalid file metadata"));
        }
        let count = file.size.div_ceil(file.block_size.into());
        if count > u64::from(u32::MAX) + 1 {
            return Err(Status::out_of_range("block index exceeds u32"));
        }
        progress.total_blocks = count;
        // Pace at most one maximum-sized block's worth of data per RPC.
        // Free does no data transfer, so only the block count matters.
        let batch = if job.kind == JobKind::Free {
            64
        } else {
            (open_common::MAX_BLOCK_SIZE / file.block_size).clamp(1, 64)
        };
        for start in (0..count).step_by(batch as usize) {
            let end = count.min(start + u64::from(batch));
            if let Err(e) = self.batch(term, job, view, file, start..end).await {
                progress.failed_blocks = end - start;
                return Err(e);
            }
            progress.done_blocks = end;
        }
        Ok(())
    }

    async fn batch(
        &self,
        term: u64,
        job: &JobRecord,
        view: &View,
        file: &InodeAttr,
        range: std::ops::Range<u64>,
    ) -> Result<(), Status> {
        let slots = view
            .slots
            .as_ref()
            .ok_or_else(|| Status::unavailable("no slot owners"))?;
        let mut primary = BTreeMap::<u64, Vec<w::BlockMeta>>::new();
        let mut copies = BTreeMap::<(u64, u64), Vec<w::BlockMeta>>::new();
        for idx in range {
            let block_idx = idx as u32;
            let slot = slots.get(file.inode_id, block_idx);
            if job.kind != JobKind::Free && job.replicas as usize > slot.replicas.len() + 1 {
                return Err(if job.replicas as usize > slots.replication_factor() {
                    Status::failed_precondition("requested copies exceed slot replication factor")
                } else {
                    Status::unavailable("waiting for replica owners")
                });
            }
            let block = w::BlockMeta {
                mount_id: file.mount_id,
                mount_rev: file.mount_rev,
                inode_id: file.inode_id,
                file_version: file.file_version,
                file_size: file.size,
                block_idx,
                block_size: file.block_size,
                ufs_rel_path: file.ufs_rel_path.clone(),
                etag: file.etag.clone(),
            };
            let mut live = std::iter::once(&slot.primary)
                .chain(&slot.replicas)
                .copied()
                .filter(|id| view.workers.contains_key(id));
            let source = live
                .next()
                .ok_or_else(|| Status::unavailable("no online slot owner"))?;
            let required = if job.kind == JobKind::Free {
                slot.replicas.len() + 1
            } else {
                job.replicas as usize
            };
            if required > live.clone().count() + 1 {
                return Err(Status::unavailable("waiting for online replica owners"));
            }
            primary.entry(source).or_default().push(block.clone());
            let copies_wanted = if job.kind != JobKind::Free && job.replicas > 0 {
                job.replicas as usize - 1
            } else {
                slot.replicas.len()
            };
            for owner in live.take(copies_wanted) {
                if job.kind == JobKind::Free {
                    primary.entry(owner).or_default().push(block.clone());
                } else {
                    copies
                        .entry((owner, source))
                        .or_default()
                        .push(block.clone());
                }
            }
        }
        let kind = if job.kind == JobKind::Free {
            m::JobKind::Free
        } else {
            m::JobKind::Load
        };
        let tasks = primary
            .into_iter()
            .map(|(owner, blocks)| (owner, None, kind, blocks))
            .chain(copies.into_iter().map(|((owner, source), blocks)| {
                (owner, Some(source), m::JobKind::Replicate, blocks)
            }));
        for (owner, source, kind, blocks) in tasks {
            self.guard(term, job).await?;
            if self.cluster.slot_version() != view.slot_version {
                return Err(Status::aborted("slot owners changed"));
            }
            let missing = || Status::unavailable("owner left cluster");
            let target = view.workers.get(&owner).ok_or_else(missing)?;
            let hint = match source {
                Some(id) => view.workers.get(&id).ok_or_else(missing)?.data_addr.clone(),
                None => String::new(),
            };
            // Stable across restart; a changed placement or block set denotes a different task.
            let mut id = open_common::slot_hash(file.inode_id ^ job.job_id, kind as u32);
            for value in [
                file.file_version,
                file.mount_rev,
                owner,
                source.unwrap_or(0),
            ]
            .into_iter()
            .chain(blocks.iter().map(|b| u64::from(b.block_idx)))
            {
                id = open_common::slot_hash(id ^ value, 0);
            }
            self.workers
                .submit(
                    &target.control_addr,
                    w::SubmitTaskRequest {
                        job_id: job.job_id,
                        task_id: id,
                        kind: kind.into(),
                        blocks,
                        source_peer_hint: hint,
                    },
                )
                .await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
