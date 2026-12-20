use super::*;
use parking_lot::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use tokio::sync::Notify;

struct Lab {
    job: Mutex<JobRecord>,
    loaded: AtomicU64,
    term: AtomicU64,
    owners: Mutex<Vec<u64>>,
    pages: Mutex<Vec<Vec<u8>>>,
    files: Mutex<Option<Vec<InodeAttr>>>,
    sent: Mutex<Vec<(String, w::SubmitTaskRequest)>>,
    cancelled: Mutex<Vec<String>>,
    block: AtomicBool,
    entered: Notify,
    release: Notify,
    fail: AtomicBool,
}
impl Lab {
    fn new(kind: JobKind) -> Arc<Self> {
        Arc::new(Self {
            job: Mutex::new(JobRecord {
                job_id: 1,
                kind,
                mount_id: 1,
                target_path: "dir".into(),
                recursive: true,
                replicas: 0,
                state: JobState::Pending,
                list_cursor: vec![],
                progress: Progress::default(),
                error: String::new(),
            }),
            loaded: 0.into(),
            term: 1.into(),
            owners: Mutex::new(vec![1, 2, 3]),
            pages: Default::default(),
            files: Default::default(),
            sent: Default::default(),
            cancelled: Default::default(),
            block: false.into(),
            entered: Notify::new(),
            release: Notify::new(),
            fail: false.into(),
        })
    }
    fn scheduler(self: &Arc<Self>) -> JobScheduler {
        JobScheduler::new(self.clone(), self.clone(), self.clone(), self.clone())
    }
}
#[async_trait]
impl JobStore for Lab {
    async fn create(&self, job: JobRecord) -> Result<JobRecord, Status> {
        *self.job.lock() = job.clone();
        Ok(job)
    }
    async fn get(&self, _: u64) -> Result<JobRecord, Status> {
        Ok(self.job.lock().clone())
    }
    async fn active_jobs(&self) -> Result<Vec<JobRecord>, Status> {
        let job = self.job.lock();
        Ok(job
            .state
            .active()
            .then(|| job.clone())
            .into_iter()
            .collect())
    }
    async fn checkpoint(
        &self,
        before: &JobRecord,
        after: JobRecord,
        result: PageResult,
    ) -> Result<(), Status> {
        let mut job = self.job.lock();
        if *job != *before {
            return Err(Status::aborted("changed"));
        }
        self.loaded.fetch_add(result.loaded_bytes, SeqCst);
        *job = after;
        Ok(())
    }
    async fn mark_cancelled(&self, _: u64) -> Result<(), Status> {
        self.job.lock().state = JobState::Cancelled;
        Ok(())
    }
}
impl ClusterSnapshot for Lab {
    fn leader_term(&self) -> Option<u64> {
        Some(self.term.load(SeqCst)).filter(|&t| t != 0)
    }
    fn slot_version(&self) -> u64 {
        self.owners.lock().len() as u64
    }
    fn snapshot(&self) -> View {
        let owners = self.owners.lock();
        View {
            slot_version: owners.len() as u64,
            slots: Some(SlotTable::build(1, &owners, 3).unwrap()),
            workers: owners
                .iter()
                .map(|&id| {
                    (
                        id,
                        m::WorkerInfo {
                            worker_id: id,
                            control_addr: id.to_string(),
                            data_addr: format!("peer-{id}"),
                        },
                    )
                })
                .collect(),
            mounts: Default::default(),
            meta_routes: vec![],
        }
    }
}
#[async_trait]
impl MetaLister for Lab {
    async fn import_page(&self, job: &JobRecord, _: &View) -> Result<(Vec<u8>, bool), Status> {
        self.pages.lock().push(job.list_cursor.clone());
        if self.fail.load(SeqCst) {
            return Err(Status::unavailable("retry import"));
        }
        Ok((vec![1], !job.list_cursor.is_empty()))
    }
    async fn page(&self, job: &JobRecord, _: &View) -> Result<Page, Status> {
        self.pages.lock().push(job.list_cursor.clone());
        if let Some(files) = self.files.lock().clone() {
            return Ok(Page {
                files,
                next_cursor: None,
            });
        }
        let first = job.list_cursor.is_empty();
        Ok(Page {
            files: vec![InodeAttr {
                inode_id: if first { 5 } else { 6 },
                mount_id: 1,
                file_version: 1,
                block_size: 10,
                size: 19,
                ..Default::default()
            }],
            next_cursor: first.then(|| vec![1]),
        })
    }
}
#[async_trait]
impl WorkerDispatcher for Lab {
    async fn submit(&self, addr: &str, task: w::SubmitTaskRequest) -> Result<(), Status> {
        self.sent.lock().push((addr.into(), task));
        if self.block.swap(false, SeqCst) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        if self.fail.swap(false, SeqCst) {
            self.owners.lock().retain(|id| id.to_string() != addr);
            return Err(Status::unavailable("worker offline"));
        }
        Ok(())
    }
    async fn cancel(&self, addr: &str, _: u64) -> Result<(), Status> {
        self.cancelled.lock().push(addr.into());
        Ok(())
    }
}
fn small_load() -> Arc<Lab> {
    let lab = Lab::new(JobKind::Load);
    lab.job.lock().replicas = 1;
    *lab.files.lock() = Some(
        (1..=9)
            .map(|i| InodeAttr {
                inode_id: i + 10,
                mount_id: 1,
                file_version: i,
                block_size: 10,
                size: i,
                ..Default::default()
            })
            .collect(),
    );
    lab.block.store(true, SeqCst);
    lab
}

fn large_file() -> InodeAttr {
    InodeAttr {
        inode_id: 5,
        mount_id: 1,
        file_version: 1,
        block_size: 4 << 20,
        size: (128 << 20) + 123,
        ..Default::default()
    }
}

#[tokio::test]
async fn large_blocks_bound_the_rpc_without_splitting_job_progress() {
    let lab = Lab::new(JobKind::Load);
    lab.job.lock().replicas = 1;
    *lab.files.lock() = Some(vec![large_file()]);
    lab.scheduler().tick().await.unwrap();
    let calls = lab.sent.lock();
    assert_eq!(
        calls
            .iter()
            .map(|(_, t)| t.blocks.len())
            .collect::<Vec<_>>(),
        [16, 16, 1]
    );
    assert!(
        calls
            .iter()
            .flat_map(|(_, t)| &t.blocks)
            .map(|b| b.block_idx)
            .eq(0..33)
    );
    assert_eq!(lab.job.lock().progress.done_blocks, 33);
    assert_eq!(lab.loaded.load(SeqCst), large_file().size);
}

#[tokio::test]
async fn load_overlaps_only_one_group_and_commits_at_page_end() {
    let lab = small_load();
    let scheduler = lab.scheduler();
    let tick = tokio::spawn(async move { scheduler.tick().await });
    lab.entered.notified().await;
    // The first primary is parked. No later group may start yet.
    assert_eq!(lab.sent.lock().len(), 4);
    assert_eq!(lab.loaded.load(SeqCst), 0);
    assert_eq!(lab.job.lock().progress.done_blocks, 0);
    lab.release.notify_one();
    tick.await.unwrap().unwrap();
    assert_eq!(lab.sent.lock().len(), 9);
    assert_eq!(lab.loaded.load(SeqCst), 45);
    let job = lab.job.lock();
    assert_eq!(job.state, JobState::Succeeded);
    assert_eq!(
        (job.progress.done_blocks, job.progress.total_blocks),
        (9, 9)
    );
}

#[tokio::test(start_paused = true)]
async fn partial_group_retries_without_counting_the_first_attempt() {
    let lab = small_load();
    let scheduler = Arc::new(lab.scheduler());
    let pass = scheduler.clone();
    let tick = tokio::spawn(async move { pass.tick().await });
    lab.entered.notified().await;
    lab.fail.store(true, SeqCst);
    lab.release.notify_one();
    tick.await.unwrap().unwrap();
    assert_eq!(lab.sent.lock().len(), 4);
    assert_eq!(lab.loaded.load(SeqCst), 0);
    assert_eq!(lab.job.lock().progress.total_blocks, 0);
    tokio::time::advance(Duration::from_millis(20)).await;
    scheduler.tick().await.unwrap();
    assert_eq!(lab.job.lock().state, JobState::Succeeded);
    assert_eq!(lab.job.lock().progress.done_blocks, 9);
    assert_eq!(lab.loaded.load(SeqCst), 45);
}

#[tokio::test]
async fn cancellation_prevents_the_next_load_group() {
    let lab = small_load();
    let scheduler = lab.scheduler();
    let tick = tokio::spawn(async move { scheduler.tick().await });
    lab.entered.notified().await;
    lab.scheduler().cancel(1).await.unwrap();
    lab.release.notify_one();
    tick.await.unwrap().unwrap();
    assert_eq!(lab.job.lock().state, JobState::Cancelled);
    assert_eq!(lab.loaded.load(SeqCst), 0);
    assert_eq!(lab.sent.lock().len(), 4);
}

#[tokio::test]
async fn primary_completion_precedes_replica_fanout() {
    for kind in [JobKind::Load, JobKind::Replicate] {
        let lab = Lab::new(kind);
        lab.block.store(true, SeqCst);
        let scheduler = lab.scheduler();
        let tick = tokio::spawn(async move { scheduler.tick().await });
        lab.entered.notified().await;
        assert_eq!(lab.sent.lock().len(), 1);
        lab.release.notify_one();
        tick.await.unwrap().unwrap();
        let calls = lab.sent.lock();
        assert_eq!(calls.len(), 3);
        let slot = lab.snapshot().slots.unwrap().slot(0).clone();
        assert_eq!(calls[0].0, slot.primary.to_string());
        assert_eq!(calls[0].1.kind(), m::JobKind::Load);
        for (addr, req) in &calls[1..] {
            assert!(slot.replicas.contains(&addr.parse().unwrap()));
            assert_eq!(req.kind(), m::JobKind::Replicate);
            assert_eq!(req.source_peer_hint, format!("peer-{}", slot.primary));
            assert_eq!(req.blocks, calls[0].1.blocks);
        }
        assert_ne!(calls[1].0, calls[2].0);
    }
}
#[tokio::test]
async fn free_reaches_all_owners() {
    let lab = Lab::new(JobKind::Free);
    *lab.files.lock() = Some(vec![large_file()]);
    lab.scheduler().tick().await.unwrap();
    let sent = lab.sent.lock();
    assert_eq!(
        sent.iter()
            .map(|(addr, _)| addr.as_str())
            .collect::<Vec<_>>(),
        ["1", "2", "3"]
    );
    assert!(
        sent.iter()
            .all(|(_, req)| req.kind() == m::JobKind::Free && req.blocks.len() == 33)
    );
}
#[tokio::test]
async fn takeover_starts_at_checkpoint() {
    let lab = Lab::new(JobKind::Load);
    lab.scheduler().tick().await.unwrap();
    lab.term.store(0, SeqCst);
    lab.scheduler().tick().await.unwrap();
    lab.term.store(2, SeqCst);
    lab.scheduler().tick().await.unwrap();
    assert_eq!(*lab.pages.lock(), [vec![], vec![1]]);
    let j = lab.job.lock();
    assert_eq!(j.state, JobState::Succeeded);
    assert_eq!(lab.loaded.load(SeqCst), 38);
    assert_eq!((j.progress.done_blocks, j.progress.total_blocks), (4, 4));
}
#[tokio::test]
async fn cancel_during_primary_stops_fanout() {
    let lab = Lab::new(JobKind::Load);
    lab.block.store(true, SeqCst);
    let scheduler = lab.scheduler();
    let tick = tokio::spawn(async move { scheduler.tick().await });
    lab.entered.notified().await;
    lab.scheduler().cancel(1).await.unwrap();
    lab.release.notify_one();
    tick.await.unwrap().unwrap();
    assert_eq!(lab.cancelled.lock().len(), 3);
    assert_eq!(lab.sent.lock().len(), 1);
    assert_eq!(lab.job.lock().state, JobState::Cancelled);
}
#[tokio::test(start_paused = true)]
async fn worker_loss_retries_page_at_new_primary() {
    let lab = Lab::new(JobKind::Load);
    lab.fail.store(true, SeqCst);
    let s = lab.scheduler();
    s.tick().await.unwrap();
    assert_eq!(lab.job.lock().progress.done_blocks, 0);
    tokio::time::advance(Duration::from_millis(20)).await;
    s.tick().await.unwrap();
    let calls = lab.sent.lock();
    assert_ne!(calls[0].0, calls[1].0);
    assert_eq!(calls[1].1.kind(), m::JobKind::Load);
    assert_eq!(calls[2].1.source_peer_hint, format!("peer-{}", calls[1].0));
    assert_eq!(lab.job.lock().progress.done_blocks, 2);
    assert_eq!(lab.loaded.load(SeqCst), 19);
}

#[tokio::test]
async fn uncheckpointed_replay_uses_same_task_id_and_counts_page_once() {
    let lab = Lab::new(JobKind::Load);
    lab.block.store(true, SeqCst);
    let s = lab.scheduler();
    let first = tokio::spawn(async move { s.tick().await });
    lab.entered.notified().await;
    // Worker received the task, but the leader never observed its response.
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    lab.term.store(2, SeqCst);
    let s = lab.scheduler();
    s.tick().await.unwrap();
    let calls = lab.sent.lock();
    assert_eq!(calls[0], calls[1]);
    assert_eq!(lab.job.lock().progress.done_blocks, 2);
    assert_eq!(lab.loaded.load(SeqCst), 19);
}

#[tokio::test]
async fn explicit_replication_count_includes_primary() {
    let lab = Lab::new(JobKind::Replicate);
    lab.job.lock().replicas = 2;
    lab.scheduler().tick().await.unwrap();
    let calls = lab.sent.lock();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].1.kind(), m::JobKind::Load);
    assert_eq!(calls[1].1.kind(), m::JobKind::Replicate);
}

#[tokio::test]
async fn import_resumes_from_checkpoint_and_skips_workers() {
    let lab = Lab::new(JobKind::Import);
    lab.scheduler().tick().await.unwrap();
    assert_eq!(lab.job.lock().state, JobState::Running);
    lab.term.store(2, SeqCst);
    lab.scheduler().tick().await.unwrap();
    assert_eq!(*lab.pages.lock(), [vec![], vec![1]]);
    assert_eq!(lab.job.lock().state, JobState::Succeeded);
    assert!(lab.sent.lock().is_empty());

    let lab = Lab::new(JobKind::Import);
    lab.scheduler().tick().await.unwrap();
    lab.scheduler().cancel(1).await.unwrap();
    lab.scheduler().tick().await.unwrap();
    assert_eq!(lab.job.lock().state, JobState::Cancelled);
    assert_eq!(lab.pages.lock().len(), 1);
    assert!(lab.cancelled.lock().is_empty());
}

#[tokio::test(start_paused = true)]
async fn only_checkpointed_progress_skips_poll_delay() {
    let lab = Lab::new(JobKind::Import);
    let scheduler = lab.scheduler();
    lab.term.store(0, SeqCst);
    assert!(!scheduler.tick_with_hint().await.unwrap());
    lab.term.store(1, SeqCst);
    lab.fail.store(true, SeqCst);
    assert!(!scheduler.tick_with_hint().await.unwrap());
    assert!(lab.job.lock().list_cursor.is_empty());
    lab.fail.store(false, SeqCst);
    for _ in 0..100 {
        assert!(!scheduler.tick_with_hint().await.unwrap());
    }
    assert_eq!(lab.pages.lock().len(), 1);
    tokio::time::advance(Duration::from_millis(20)).await;
    assert!(scheduler.tick_with_hint().await.unwrap());
    assert_eq!(lab.job.lock().list_cursor, [1]);
    assert!(!scheduler.tick_with_hint().await.unwrap());
    assert_eq!(lab.job.lock().state, JobState::Succeeded);
    assert!(!scheduler.tick_with_hint().await.unwrap());

    let load = Lab::new(JobKind::Load);
    assert!(load.scheduler().tick_with_hint().await.unwrap());
}

#[tokio::test(start_paused = true)]
async fn retry_deadline_is_per_job_and_resets_on_takeover() {
    let lab = Lab::new(JobKind::Import);
    let scheduler = lab.scheduler();
    lab.fail.store(true, SeqCst);
    scheduler.tick().await.unwrap();
    tokio::time::advance(Duration::from_millis(20)).await;
    scheduler.tick().await.unwrap();
    tokio::time::advance(Duration::from_millis(39)).await;
    scheduler.tick().await.unwrap();
    assert_eq!(lab.pages.lock().len(), 2);
    // A new leader must resume immediately from the persisted cursor.
    lab.term.store(2, SeqCst);
    lab.fail.store(false, SeqCst);
    assert!(scheduler.tick_with_hint().await.unwrap());
    assert_eq!(lab.pages.lock().len(), 3);
    assert!(scheduler.retries.lock().jobs.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_failed_job_does_not_delay_another_job_in_the_batch() {
    struct Pair([Arc<Lab>; 2]);
    #[async_trait]
    impl JobStore for Pair {
        async fn active_jobs(&self) -> Result<Vec<JobRecord>, Status> {
            let mut jobs = self.0[0].active_jobs().await?;
            jobs.extend(self.0[1].active_jobs().await?);
            Ok(jobs)
        }
        async fn get(&self, id: u64) -> Result<JobRecord, Status> {
            self.0[id as usize - 1].get(id).await
        }
        async fn checkpoint(
            &self,
            before: &JobRecord,
            after: JobRecord,
            result: PageResult,
        ) -> Result<(), Status> {
            self.0[before.job_id as usize - 1]
                .checkpoint(before, after, result)
                .await
        }
        async fn create(&self, _: JobRecord) -> Result<JobRecord, Status> {
            unreachable!()
        }
        async fn mark_cancelled(&self, _: u64) -> Result<(), Status> {
            unreachable!()
        }
    }
    let import = Lab::new(JobKind::Import);
    let load = Lab::new(JobKind::Load);
    load.job.lock().job_id = 2;
    let mut scheduler = import.scheduler();
    scheduler.workers = load.clone();
    scheduler.store = Arc::new(Pair([import.clone(), load.clone()]));
    import.fail.store(true, SeqCst);
    assert!(scheduler.tick_with_hint().await.unwrap());
    assert_eq!(import.job.lock().state, JobState::Running);
    assert_eq!(load.job.lock().list_cursor, [1]);
    assert!(!scheduler.tick_with_hint().await.unwrap());
    assert_eq!(load.job.lock().state, JobState::Succeeded);
    assert_eq!(import.pages.lock().len(), 3);
    import.job.lock().state = JobState::Cancelled;
    scheduler.tick().await.unwrap();
    assert!(scheduler.retries.lock().jobs.is_empty());
}
