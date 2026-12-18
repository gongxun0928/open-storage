use open_common::{MountConfig, SlotTable, UfsCredentials};
use open_consensus::Application;
use open_job::{JobFailure, JobKind, JobRecord, JobState, PageResult};
use open_proto::rpc::pb::master::v1 as p;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Serialize, Deserialize)]
pub struct Mount {
    pub id: u32,
    pub rev: u64,
    pub name: String,
    pub config: MountConfig,
}
impl From<Mount> for p::MountInfo {
    fn from(m: Mount) -> Self {
        use p::ufs_credentials::{AccessKey, Kind};
        let c = m.config;
        let kind = match c.credentials {
            UfsCredentials::Anonymous => None,
            UfsCredentials::Reference(r) => Some(Kind::Reference(r)),
            UfsCredentials::AccessKey {
                access_key_id,
                secret_access_key,
            } => Some(Kind::AccessKey(AccessKey {
                access_key_id,
                secret_access_key,
            })),
        };
        Self {
            mount_id: m.id,
            mount_rev: m.rev,
            name: m.name,
            endpoint: c.endpoint,
            region: c.region,
            bucket: c.bucket,
            prefix: c.prefix,
            block_size: c.block_size,
            credentials: kind.map(|k| p::UfsCredentials { kind: Some(k) }),
        }
    }
}
#[derive(Serialize, Deserialize)]
pub struct Worker {
    pub control: String,
    pub data: String,
    pub disks: Vec<(Vec<u8>, String, u64)>,
    pub status: Vec<(Vec<u8>, u64, String)>,
    pub seen: u64,
}
impl Worker {
    fn insufficient_disk(&self, block_size: u32) -> Option<u64> {
        self.disks
            .iter()
            .map(|(_, _, capacity)| *capacity)
            .find(|&capacity| open_common::config::max_cache_block_size(capacity) < block_size)
    }
}
#[derive(Serialize, Deserialize)]
pub enum Command {
    Create(String, MountConfig),
    Remove(u32),
    Rotate(u32, UfsCredentials),
    Register(String, Worker, u32, usize),
    Heartbeat(u64, u64, Vec<(Vec<u8>, u64, String)>),
    MarkOffline(u64),
    RemoveWorker(u64),
    CreateJob(JobRecord, Option<String>),
    CancelJob(u64),
    AdvanceJob(JobRecord, JobRecord, PageResult),
}
#[derive(Serialize, Deserialize)]
pub enum Reply {
    Mount(Mount),
    Id(u64),
    Ok,
    Missing,
    Duplicate,
    Exhausted,
    Job(StoredJob),
    Conflict,
    DiskTooSmall(u64, u32),
    KeyConflict,
}
#[derive(Default, Serialize, Deserialize)]
pub struct MasterApp {
    last_mount: u32,
    last_worker: u64,
    pub mounts: BTreeMap<u32, Mount>,
    pub workers: BTreeMap<u64, Worker>,
    #[serde(deserialize_with = "Placement::restore")]
    pub placement: Placement,
    pub slot_version: u64,
    pub mount_rev: u64,
}
/// Keep the mount name with the job so its path survives unmount.
#[derive(Clone, Serialize, Deserialize)]
pub struct StoredJob {
    pub record: JobRecord,
    pub mount_name: String,
    pub completed_bytes: Option<u64>,
    pub failure: Option<JobFailure>,
    request_key: Option<String>,
}

impl StoredJob {
    pub(crate) fn new(record: JobRecord, mount_name: String, request_key: Option<String>) -> Self {
        Self {
            mount_name,
            completed_bytes: (record.kind == JobKind::Load).then_some(0),
            failure: None,
            record,
            request_key,
        }
    }
}

fn overlaps(a: &JobRecord, b: &JobRecord) -> bool {
    fn covers(parent: &JobRecord, child: &JobRecord) -> bool {
        let mut suffix = child.target_path.split('/').filter(|s| !s.is_empty());
        for segment in parent.target_path.split('/').filter(|s| !s.is_empty()) {
            if suffix.next() != Some(segment) {
                return false;
            }
        }
        parent.recursive || suffix.nth(1).is_none()
    }
    a.mount_id == b.mount_id
        && matches!(
            (a.kind, b.kind),
            (JobKind::Load, JobKind::Free) | (JobKind::Free, JobKind::Load)
        )
        && (covers(a, b) || covers(b, a))
}

#[derive(Default, Serialize, Deserialize)]
pub struct Placement {
    pub keys: BTreeMap<String, u64>,
    pub offline: BTreeSet<u64>,
    pub slots: Option<SlotTable>,
    pub jobs: BTreeMap<u64, StoredJob>,
    #[serde(skip)]
    pub active_ids: BTreeSet<u64>,
}

impl Placement {
    fn restore<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let mut placement = Self::deserialize(d)?;
        placement.active_ids = placement
            .jobs
            .iter()
            .filter_map(|(&id, job)| job.record.state.active().then_some(id))
            .collect();
        Ok(placement)
    }
}

pub fn address_key(addr: &str) -> String {
    let addr = addr.trim();
    addr.parse::<std::net::SocketAddr>()
        .map(|a| a.to_string())
        .unwrap_or_else(|_| addr.to_ascii_lowercase())
}
impl MasterApp {
    fn rebalance_after_removal(&mut self) {
        if self.workers.is_empty() {
            self.placement.slots = None
        } else if let Some(s) = &mut self.placement.slots {
            s.rebalance(&self.workers.keys().copied().collect::<Vec<_>>())
                .expect("nonempty membership")
        }
        self.slot_version += 1
    }
    fn create_job(&mut self, mut job: JobRecord, request_key: Option<String>) -> Reply {
        let Some(mount) = self.mounts.get(&job.mount_id) else {
            return Reply::Missing;
        };
        let jobs = &mut self.placement.jobs;
        if let Some(key) = &request_key
            && let Some(existing) = jobs.values().find(|j| j.request_key.as_ref() == Some(key))
        {
            let old = &existing.record;
            return if old.mount_id == job.mount_id
                && old.kind == job.kind
                && old.target_path == job.target_path
                && old.recursive == job.recursive
                && old.replicas == job.replicas
                && old.bandwidth_limit == job.bandwidth_limit
            {
                Reply::Job(existing.clone())
            } else {
                Reply::KeyConflict
            };
        }
        // Check in the state machine so racing requests cannot both win.
        if matches!(job.kind, JobKind::Load | JobKind::Free)
            && jobs
                .values()
                .any(|j| j.record.state.active() && overlaps(&j.record, &job))
        {
            return Reply::Conflict;
        }
        let Some(id) = jobs
            .last_key_value()
            .map_or(0, |(&id, _)| id)
            .checked_add(1)
        else {
            return Reply::Exhausted;
        };
        job.job_id = id;
        let saved = StoredJob::new(job, mount.name.clone(), request_key);
        if saved.record.state.active() {
            self.placement.active_ids.insert(id);
        }
        jobs.insert(id, saved.clone());
        Reply::Job(saved)
    }

    fn advance_job(&mut self, before: JobRecord, after: JobRecord, result: PageResult) -> Reply {
        let Some(job) = self.placement.jobs.get_mut(&before.job_id) else {
            return Reply::Missing;
        };
        if job.record != before || !job.record.state.active() {
            return Reply::Conflict;
        }
        job.completed_bytes = job
            .completed_bytes
            .map(|n| n.saturating_add(result.loaded_bytes));
        job.failure = result.failure;
        if !after.state.active() {
            self.placement.active_ids.remove(&before.job_id);
        }
        job.record = after;
        Reply::Ok
    }

    fn apply_command(&mut self, c: Command) -> Reply {
        match c {
            Command::CreateJob(job, key) => self.create_job(job, key),
            Command::AdvanceJob(before, after, result) => self.advance_job(before, after, result),
            Command::CancelJob(id) => {
                let Some(job) = self.placement.jobs.get_mut(&id) else {
                    return Reply::Missing;
                };
                let job = &mut job.record;
                if job.state.active() {
                    job.state = JobState::Cancelled;
                    self.placement.active_ids.remove(&id);
                }
                if job.state == JobState::Cancelled {
                    Reply::Ok
                } else {
                    Reply::Conflict
                }
            }
            Command::Create(name, config) => {
                if let Some(capacity) = self
                    .workers
                    .values()
                    .find_map(|w| w.insufficient_disk(config.block_size))
                {
                    return Reply::DiskTooSmall(capacity, config.block_size);
                }
                if self.mounts.values().any(|m| m.name == name) {
                    return Reply::Duplicate;
                }
                let Some(id) = self.last_mount.checked_add(1) else {
                    return Reply::Exhausted;
                };
                self.last_mount = id;
                let m = Mount {
                    id,
                    rev: 1,
                    name,
                    config,
                };
                self.mounts.insert(id, m.clone());
                self.mount_rev += 1;
                Reply::Mount(m)
            }
            Command::Remove(id) => {
                if self.mounts.remove(&id).is_none() {
                    return Reply::Missing;
                }
                self.mount_rev += 1;
                Reply::Ok
            }
            Command::Rotate(id, credentials) => {
                let Some(m) = self.mounts.get_mut(&id) else {
                    return Reply::Missing;
                };
                m.rev += 1;
                m.config.credentials = credentials;
                self.mount_rev += 1;
                Reply::Mount(m.clone())
            }
            Command::Register(key, w, count, rf) => {
                if let Some(block_size) = self.mounts.values().map(|m| m.config.block_size).max()
                    && let Some(capacity) = w.insufficient_disk(block_size)
                {
                    return Reply::DiskTooSmall(capacity, block_size);
                }
                let id = if let Some(&id) = self.placement.keys.get(&key) {
                    id
                } else {
                    let Some(id) = self.last_worker.checked_add(1) else {
                        return Reply::Exhausted;
                    };
                    self.last_worker = id;
                    self.placement.keys.insert(key, id);
                    id
                };
                self.placement.offline.remove(&id);
                if self.workers.insert(id, w).is_none() {
                    let ids = self.workers.keys().copied().collect::<Vec<_>>();
                    if let Some(s) = &mut self.placement.slots {
                        s.rebalance(&ids).expect("nonempty membership")
                    } else {
                        self.placement.slots =
                            Some(SlotTable::build(count, &ids, rf).expect("validated placement"))
                    }
                    self.slot_version += 1;
                }
                Reply::Id(id)
            }
            Command::Heartbeat(id, now, disks) => {
                let Some(w) = self.workers.get_mut(&id) else {
                    return Reply::Missing;
                };
                self.placement.offline.remove(&id);
                w.seen = w.seen.max(now);
                w.status = disks;
                Reply::Ok
            }
            Command::MarkOffline(cutoff) => {
                self.placement.offline.extend(
                    self.workers
                        .iter()
                        .filter(|(_, w)| w.seen <= cutoff)
                        .map(|(&id, _)| id),
                );
                Reply::Ok
            }
            Command::RemoveWorker(id) => {
                if self.workers.remove(&id).is_none() {
                    return Reply::Missing;
                }
                self.placement.keys.retain(|_, v| *v != id);
                self.placement.offline.remove(&id);
                self.rebalance_after_removal();
                Reply::Ok
            }
        }
    }
}
impl Application for MasterApp {
    fn apply(&mut self, bytes: &[u8]) -> Vec<u8> {
        let command = bincode::deserialize(bytes).expect("invalid master command");
        bincode::serialize(&self.apply_command(command)).expect("encode response")
    }
}
