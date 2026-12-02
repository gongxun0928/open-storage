use open_common::{MountConfig, SlotTable, UfsCredentials};
use open_consensus::Application;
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
#[derive(Serialize, Deserialize)]
pub enum Command {
    Create(String, MountConfig),
    Remove(u32),
    Rotate(u32, UfsCredentials),
    Register(u64, Worker, u32, usize),
    Heartbeat(u64, u64, Vec<(Vec<u8>, u64, String)>),
    Expire(u64),
}
#[derive(Serialize, Deserialize)]
pub enum Reply {
    Mount(Mount),
    Id(u64),
    Ok,
    Missing,
    Duplicate,
    Exhausted,
}
#[derive(Default, Serialize, Deserialize)]
pub struct MasterApp {
    last_mount: u32,
    last_worker: u64,
    pub mounts: BTreeMap<u32, Mount>,
    pub workers: BTreeMap<u64, Worker>,
    pub slots: Option<SlotTable>,
    pub slot_version: u64,
    pub mount_rev: u64,
}
impl MasterApp {
    fn apply_command(&mut self, c: Command) -> Reply {
        match c {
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
            Command::Register(id, w, count, rf) => {
                let id = if id == 0 {
                    let Some(next) = self.last_worker.checked_add(1) else {
                        return Reply::Exhausted;
                    };
                    next
                } else {
                    id
                };
                self.last_worker = self.last_worker.max(id);
                if self.workers.insert(id, w).is_none() {
                    let ids = self.workers.keys().copied().collect::<Vec<_>>();
                    if let Some(s) = &mut self.slots {
                        s.rebalance(&ids).expect("nonempty membership")
                    } else {
                        self.slots =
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
                w.seen = w.seen.max(now);
                w.status = disks;
                Reply::Ok
            }
            Command::Expire(cutoff) => {
                let before = self.workers.len();
                self.workers.retain(|_, w| w.seen > cutoff);
                if before != self.workers.len() {
                    if self.workers.is_empty() {
                        self.slots = None
                    } else if let Some(s) = &mut self.slots {
                        s.rebalance(&self.workers.keys().copied().collect::<Vec<_>>())
                            .expect("nonempty membership")
                    }
                    self.slot_version += 1
                }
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
