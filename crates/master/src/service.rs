use crate::state::*;
use open_common::{DEFAULT_BLOCK_SIZE, MasterConfig, MountConfig, UfsCredentials as Credentials};
use open_consensus::{RaftNode, StateStore};
use open_proto::rpc::pb::master::v1::*;
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tonic::{Request, Response, Status};
type Rpc<T> = Result<Response<T>, Status>;
pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
fn summary(mount: Mount) -> MountInfo {
    MountInfo {
        credentials: None,
        ..mount.into()
    }
}
fn credentials(c: Option<UfsCredentials>) -> Credentials {
    match c.and_then(|c| c.kind) {
        None => Credentials::Anonymous,
        Some(ufs_credentials::Kind::Reference(r)) => Credentials::Reference(r),
        Some(ufs_credentials::Kind::AccessKey(k)) => Credentials::AccessKey {
            access_key_id: k.access_key_id,
            secret_access_key: k.secret_access_key,
        },
    }
}
#[derive(Clone)]
pub struct Service {
    pub node: RaftNode<StateStore<MasterApp>>,
    pub store: StateStore<MasterApp>,
    pub cfg: Arc<MasterConfig>,
    pub job_wake: Arc<tokio::sync::Notify>,
}
impl Service {
    pub async fn write(&self, c: Command) -> Result<Reply, Status> {
        let worker_command = matches!(c, Command::Heartbeat(..) | Command::RemoveWorker(_));
        let bytes = bincode::serialize(&c).map_err(|e| Status::internal(e.to_string()))?;
        let res = self
            .node
            .client_write(bytes.into())
            .await
            .map_err(|e| Status::unavailable(e.to_string()))?;
        match bincode::deserialize(&res.data).map_err(|e| Status::internal(e.to_string()))? {
            Reply::Missing if worker_command => Err(Status::not_found("worker not registered")),
            Reply::Missing => Err(Status::not_found("unknown mount, worker or job")),
            Reply::DiskTooSmall(capacity, block_size) => Err(Status::invalid_argument(format!(
                "cache capacity {capacity} cannot accommodate {block_size}-byte mount blocks"
            ))),
            Reply::KeyConflict => Err(Status::already_exists("idempotency key reused")),
            Reply::Conflict => Err(Status::aborted("job state changed")),
            Reply::Duplicate => Err(Status::already_exists("mount name in use")),
            Reply::Exhausted => Err(Status::resource_exhausted("id space exhausted")),
            r => Ok(r),
        }
    }
    pub(crate) async fn read(&self) -> Result<(), Status> {
        self.node
            .ensure_linearizable(open_consensus::openraft::raft::ReadPolicy::ReadIndex)
            .await
            .map(|_| ())
            .map_err(|e| Status::unavailable(e.to_string()))
    }
    pub(crate) fn meta_routes(&self) -> Vec<MetaRoute> {
        let count = self.cfg.metastore_addrs.len() as u128;
        let boundary = |i: usize| (u128::from(u64::MAX) * i as u128 / count) as u64;
        self.cfg
            .metastore_addrs
            .iter()
            .enumerate()
            .map(|(i, address)| MetaRoute {
                inode_id_start: boundary(i) + 1,
                inode_id_end: boundary(i + 1),
                address: address
                    .split(',')
                    .next()
                    .unwrap_or_default()
                    .trim()
                    .to_owned(),
                replica_addresses: address.split(',').map(|s| s.trim().to_owned()).collect(),
            })
            .collect()
    }
    fn view(&self, slot: Option<u64>, mount: u64) -> ClusterView {
        self.store.inspect(|_, s| ClusterView {
            slot_table: slot.is_none_or(|v| v < s.slot_version).then(|| SlotTable {
                slot_count: s
                    .placement
                    .slots
                    .as_ref()
                    .map_or(self.cfg.slot_count, |s| s.slot_count()),
                version: s.slot_version,
                full: true,
                entries: s
                    .placement
                    .slots
                    .iter()
                    .flat_map(|t| t.entries().iter().cloned().map(Into::into))
                    .collect(),
            }),
            mounts: if mount < s.mount_rev {
                s.mounts.values().cloned().map(Into::into).collect()
            } else {
                vec![]
            },
            mount_table_rev: s.mount_rev,
            workers: s
                .workers
                .iter()
                .filter(|(id, _)| !s.placement.offline.contains(id))
                .map(|(&worker_id, w)| WorkerInfo {
                    worker_id,
                    control_addr: w.control.clone(),
                    data_addr: w.data.clone(),
                })
                .collect(),
            meta_routes: self.meta_routes(),
        })
    }
}
#[tonic::async_trait]
impl mount_service_server::MountService for Service {
    async fn create_mount(&self, r: Request<CreateMountRequest>) -> Rpc<MountInfo> {
        let r = r.into_inner();
        if matches!(r.name.as_str(), "" | "." | "..") || r.name.contains(['/', '\0']) {
            return Err(Status::invalid_argument("invalid mount name"));
        }
        let c = MountConfig {
            endpoint: r.endpoint,
            region: r.region,
            bucket: r.bucket,
            prefix: r.prefix,
            credentials: credentials(r.credentials),
            block_size: if r.block_size == 0 {
                DEFAULT_BLOCK_SIZE
            } else {
                r.block_size
            },
        };
        c.validate()
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let Reply::Mount(m) = self.write(Command::CreateChecked(r.name, c)).await? else {
            unreachable!()
        };
        tokio::time::sleep(open_proto::rpc::MOUNT_LEASE).await;
        Ok(Response::new(summary(m)))
    }
    async fn delete_mount(&self, r: Request<DeleteMountRequest>) -> Rpc<DeleteMountResponse> {
        self.write(Command::Remove(r.into_inner().mount_id)).await?;
        tokio::time::sleep(open_proto::rpc::MOUNT_LEASE).await;
        Ok(Response::new(DeleteMountResponse {}))
    }
    async fn list_mounts(&self, _: Request<ListMountsRequest>) -> Rpc<ListMountsResponse> {
        self.read().await?;
        Ok(Response::new(ListMountsResponse {
            mounts: self
                .store
                .inspect(|_, s| s.mounts.values().cloned().map(summary).collect()),
        }))
    }
    async fn sync_mounts(&self, r: Request<ListMountsRequest>) -> Rpc<ListMountsResponse> {
        open_proto::rpc::authorize_internal(&r, &self.cfg.internal_token)?;
        self.read().await?;
        let mut response = Response::new(ListMountsResponse {
            mounts: self
                .store
                .inspect(|_, s| s.mounts.values().cloned().map(Into::into).collect()),
        });
        response.metadata_mut().insert(
            open_proto::rpc::MOUNT_LEASE_HEADER,
            tonic::metadata::MetadataValue::from_static("1"),
        );
        Ok(response)
    }
    async fn update_mount_credentials(
        &self,
        r: Request<UpdateMountCredentialsRequest>,
    ) -> Rpc<MountInfo> {
        let r = r.into_inner();
        let Reply::Mount(m) = self
            .write(Command::Rotate(r.mount_id, credentials(r.credentials)))
            .await?
        else {
            unreachable!()
        };
        tokio::time::sleep(open_proto::rpc::MOUNT_LEASE).await;
        Ok(Response::new(summary(m)))
    }
}
#[tonic::async_trait]
impl cluster_service_server::ClusterService for Service {
    async fn register_worker(
        &self,
        r: Request<RegisterWorkerRequest>,
    ) -> Rpc<RegisterWorkerResponse> {
        open_proto::rpc::authorize_internal(&r, &self.cfg.internal_token)?;
        let r = r.into_inner();
        let key = if r.worker_key.trim().is_empty() {
            crate::state::address_key(&r.data_addr)
        } else {
            r.worker_key.trim().to_owned()
        };
        let w = Worker {
            control: r.control_addr,
            data: r.data_addr,
            disks: r
                .disks
                .into_iter()
                .map(|d| (d.disk_id, d.path, d.capacity_bytes))
                .collect(),
            seen: now(),
            status: vec![],
        };
        let Reply::Id(id) = self
            .write(Command::RegisterChecked(
                key,
                w,
                self.cfg.slot_count,
                self.cfg.replication_factor,
            ))
            .await?
        else {
            unreachable!()
        };
        Ok(Response::new(RegisterWorkerResponse {
            worker_id: id,
            view: Some(self.view(None, 0)),
        }))
    }
    async fn heartbeat(&self, r: Request<HeartbeatRequest>) -> Rpc<ClusterView> {
        open_proto::rpc::authorize_internal(&r, &self.cfg.internal_token)?;
        let r = r.into_inner();
        self.write(Command::Heartbeat(
            r.worker_id,
            now(),
            r.disks
                .into_iter()
                .map(|d| (d.disk_id, d.used_bytes, d.error))
                .collect(),
        ))
        .await?;
        Ok(Response::new(self.view(
            Some(r.known_slot_table_version),
            r.known_mount_table_rev,
        )))
    }
    async fn remove_worker(&self, r: Request<RemoveWorkerRequest>) -> Rpc<RemoveWorkerResponse> {
        self.write(Command::RemoveWorker(r.into_inner().worker_id))
            .await?;
        Ok(Response::new(RemoveWorkerResponse {}))
    }
    async fn list_workers(&self, _: Request<ListWorkersRequest>) -> Rpc<ListWorkersResponse> {
        self.read().await?;
        let workers = self.store.inspect(|_, s| {
            let keys: std::collections::BTreeMap<_, _> = s
                .placement
                .keys
                .iter()
                .map(|(key, &id)| (id, key))
                .collect();
            s.workers
                .iter()
                .map(|(&id, w)| WorkerMember {
                    worker_id: id,
                    worker_key: keys
                        .get(&id)
                        .copied()
                        .cloned()
                        .unwrap_or_else(|| crate::state::address_key(&w.data)),
                    data_addr: w.data.clone(),
                    online: !s.placement.offline.contains(&id),
                    disk_count: w.disks.len() as u64,
                })
                .collect()
        });
        Ok(Response::new(ListWorkersResponse { workers }))
    }
    async fn get_topology(&self, _: Request<GetTopologyRequest>) -> Rpc<GetTopologyResponse> {
        self.read().await?;
        let v = self.view(None, u64::MAX);
        Ok(Response::new(GetTopologyResponse {
            slot_table: v.slot_table,
            workers: v.workers,
            meta_routes: v.meta_routes,
        }))
    }
}
