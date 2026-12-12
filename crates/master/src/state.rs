use open_common::{MountConfig, SlotTable, UfsCredentials};
use open_consensus::Application;
use open_job::{JobFailure, JobKind, JobRecord, JobState, PageResult};
use open_proto::rpc::pb::master::v1 as p;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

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
    Register(u64, Worker, u32, usize),
    Heartbeat(u64, u64, Vec<(Vec<u8>, u64, String)>),
    Expire(u64),
    CreateJob(JobRecord),
    CheckpointJob(JobRecord, JobRecord),
    CancelJob(u64),
    RegisterKey(String, Worker, u32, usize),
    RemoveWorker(u64),
    MarkOffline(u64),
    // Keep legacy commands replayable with their original admission rules.
    CreateChecked(String, MountConfig),
    RegisterChecked(String, Worker, u32, usize),
    CreateCheckedJob(JobRecord, Option<String>),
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
    pub placement: Placement,
    pub slot_version: u64,
    pub mount_rev: u64,
}
/// Keep the original JobRecord wire layout for old Raft commands. The mount
/// name survives unmount. Unknown historical byte counts must not appear as zero.
#[derive(Clone, Serialize, Deserialize)]
pub struct StoredJob {
    pub record: JobRecord,
    pub mount_name: Option<String>,
    pub completed_bytes: Option<u64>,
    pub failure: Option<JobFailure>,
    request_key: Option<String>,
}

impl StoredJob {
    pub(crate) fn legacy(record: JobRecord) -> Self {
        Self {
            record,
            mount_name: None,
            completed_bytes: None,
            failure: None,
            request_key: None,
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

// M1 encoded Option<SlotTable> here. Its one-byte tags 0/1 remain readable.
// Tag 2 adds jobs, tag 3 worker keys and offline IDs, tag 4 job details.
// Existing command indices and their JobRecord payloads remain unchanged.
#[derive(Default)]
pub struct Placement {
    pub keys: BTreeMap<String, u64>,
    pub offline: std::collections::BTreeSet<u64>,
    pub slots: Option<SlotTable>,
    pub jobs: BTreeMap<u64, StoredJob>,
    // Derived locally. Preserve the snapshot wire format and rebuild on restore.
    pub active_ids: std::collections::BTreeSet<u64>,
}
impl Serialize for Placement {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        (4u8, &self.slots, &self.jobs, &self.keys, &self.offline).serialize(s)
    }
}
impl<'de> Deserialize<'de> for Placement {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = Placement;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("master placement snapshot")
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Placement, A::Error> {
                use serde::de::Error;
                let missing = || A::Error::custom("truncated placement");
                let mut placement = match seq.next_element::<u8>()?.ok_or_else(missing)? {
                    0 => Placement::default(),
                    1 => Placement {
                        slots: Some(seq.next_element()?.ok_or_else(missing)?),
                        ..Default::default()
                    },
                    version @ (2 | 3) => {
                        let slots = seq.next_element()?.ok_or_else(missing)?;
                        let old: BTreeMap<u64, JobRecord> =
                            seq.next_element()?.ok_or_else(missing)?;
                        let mut placement = Placement {
                            slots,
                            jobs: old
                                .into_iter()
                                .map(|(id, job)| (id, StoredJob::legacy(job)))
                                .collect(),
                            ..Default::default()
                        };
                        if version == 3 {
                            placement.keys = seq.next_element()?.ok_or_else(missing)?;
                            placement.offline = seq.next_element()?.ok_or_else(missing)?;
                        }
                        placement
                    }
                    4 => Placement {
                        slots: seq.next_element()?.ok_or_else(missing)?,
                        jobs: seq.next_element()?.ok_or_else(missing)?,
                        keys: seq.next_element()?.ok_or_else(missing)?,
                        offline: seq.next_element()?.ok_or_else(missing)?,
                        active_ids: Default::default(),
                    },
                    _ => return Err(A::Error::custom("unknown placement snapshot version")),
                };
                placement.active_ids = placement
                    .jobs
                    .iter()
                    .filter_map(|(&id, job)| job.record.state.active().then_some(id))
                    .collect();
                Ok(placement)
            }
        }
        d.deserialize_tuple(5, Visitor)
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
    fn create_job(
        &mut self,
        mut job: JobRecord,
        checked: bool,
        request_key: Option<String>,
    ) -> Reply {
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
        if checked
            && matches!(job.kind, JobKind::Load | JobKind::Free)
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
        let saved = StoredJob {
            request_key,
            mount_name: Some(mount.name.clone()),
            completed_bytes: (checked && job.kind == JobKind::Load).then_some(0),
            failure: None,
            record: job,
        };
        if saved.record.state.active() {
            self.placement.active_ids.insert(id);
        }
        jobs.insert(id, saved.clone());
        Reply::Job(saved)
    }

    fn advance_job(
        &mut self,
        before: JobRecord,
        after: JobRecord,
        result: Option<PageResult>,
    ) -> Reply {
        let Some(job) = self.placement.jobs.get_mut(&before.job_id) else {
            return Reply::Missing;
        };
        if job.record != before || !job.record.state.active() {
            return Reply::Conflict;
        }
        if let Some(result) = result {
            job.completed_bytes = job
                .completed_bytes
                .map(|n| n.saturating_add(result.loaded_bytes));
            job.failure = result.failure;
        }
        if !after.state.active() {
            self.placement.active_ids.remove(&before.job_id);
        }
        job.record = after;
        Reply::Ok
    }

    fn apply_command(&mut self, c: Command) -> Reply {
        match c {
            Command::CreateJob(job) => self.create_job(job, false, None),
            Command::CreateCheckedJob(job, key) => self.create_job(job, true, key),
            Command::CheckpointJob(before, after) => self.advance_job(before, after, None),
            Command::AdvanceJob(before, after, result) => {
                self.advance_job(before, after, Some(result))
            }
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
            Command::CreateChecked(name, config) => {
                if let Some(capacity) = self
                    .workers
                    .values()
                    .find_map(|w| w.insufficient_disk(config.block_size))
                {
                    return Reply::DiskTooSmall(capacity, config.block_size);
                }
                self.apply_command(Command::Create(name, config))
            }
            Command::RegisterChecked(key, worker, slots, replicas) => {
                if let Some(block_size) = self.mounts.values().map(|m| m.config.block_size).max()
                    && let Some(capacity) = worker.insufficient_disk(block_size)
                {
                    return Reply::DiskTooSmall(capacity, block_size);
                }
                self.apply_command(Command::RegisterKey(key, worker, slots, replicas))
            }
            Command::Create(name, config) => {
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
            Command::RegisterKey(key, w, count, rf) => {
                if self.placement.keys.len() < self.workers.len() {
                    let indexed: std::collections::BTreeSet<_> =
                        self.placement.keys.values().copied().collect();
                    for (&id, old) in &self.workers {
                        if !indexed.contains(&id) {
                            self.placement
                                .keys
                                .entry(address_key(&old.data))
                                .or_insert(id);
                        }
                    }
                }
                let id = self.placement.keys.get(&key).copied().unwrap_or(0);
                let reply = self.apply_command(Command::Register(id, w, count, rf));
                if let Reply::Id(id) = reply {
                    self.placement.keys.insert(key, id);
                }
                reply
            }
            Command::Register(id, w, count, rf) => {
                let id = if id == 0 {
                    let Some(next) = self.last_worker.checked_add(1) else {
                        return Reply::Exhausted;
                    };
                    next
                } else {
                    id
                };
                self.placement.offline.remove(&id);
                self.last_worker = self.last_worker.max(id);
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
            // Preserve the meaning of expiry entries already committed by older leaders.
            Command::Expire(cutoff) => {
                let before = self.workers.len();
                self.workers.retain(|_, w| w.seen > cutoff);
                if before != self.workers.len() {
                    self.placement
                        .keys
                        .retain(|_, id| self.workers.contains_key(id));
                    self.placement
                        .offline
                        .retain(|id| self.workers.contains_key(id));
                    self.rebalance_after_removal();
                }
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
