//! The Master: the mount registry and the cluster topology.

use std::{
    future::Future,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use open_common::{Error, JobId, MountConfig, MountId, Result, UfsCredentials};
use tonic::transport::Channel;

use crate::{
    JobInfo, JobSpec, MountInfo,
    pb::master::v1::{
        self as master, CancelJobRequest, CreateMountRequest, DeleteMountRequest,
        GetJobStatusRequest, GetTopologyRequest, ListMountsRequest, SubmitJobRequest,
        UpdateMountCredentialsRequest, cluster_service_client::ClusterServiceClient,
        job_service_client::JobServiceClient, mount_service_client::MountServiceClient,
    },
    rpc,
    topology::Topology,
};

struct MasterEndpoint {
    addr: String,
    mounts: MountServiceClient<Channel>,
    cluster: ClusterServiceClient<Channel>,
    jobs: JobServiceClient<Channel>,
}

/// gRPC clients of the Master (supports comma-separated multi-Master endpoints for failover).
pub(crate) struct MasterClient {
    /// How long one call may take.
    limit: Duration,
    /// Configured Master address string.
    pub(crate) addr: String,
    endpoints: Vec<MasterEndpoint>,
    current: AtomicUsize,
}

impl MasterClient {
    pub async fn connect(addr: &str, limit: Duration) -> Result<Self> {
        let addrs: Vec<&str> = addr
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        if addrs.is_empty() {
            rpc::connect(addr, "master").await?;
        }
        let mut endpoints = Vec::with_capacity(addrs.len());
        if addrs.len() == 1 {
            let channel = rpc::connect(addrs[0], "master").await?;
            endpoints.push(MasterEndpoint {
                addr: addrs[0].to_owned(),
                mounts: MountServiceClient::new(channel.clone()),
                cluster: ClusterServiceClient::new(channel.clone()),
                jobs: JobServiceClient::new(channel),
            });
        } else {
            for one in addrs {
                let channel = tonic::transport::Endpoint::from_shared(one.to_owned())
                    .map_err(|e| Error::InvalidArgument(format!("bad master address {one}: {e}")))?
                    .connect_timeout(Duration::from_secs(2))
                    .connect_lazy();
                endpoints.push(MasterEndpoint {
                    addr: one.to_owned(),
                    mounts: MountServiceClient::new(channel.clone()),
                    cluster: ClusterServiceClient::new(channel.clone()),
                    jobs: JobServiceClient::new(channel),
                });
            }
        }
        Ok(Self {
            limit,
            addr: addr.to_owned(),
            endpoints,
            current: AtomicUsize::new(0),
        })
    }

    /// Runs one call under the configured timeout, rotating across endpoints on failover.
    async fn call<T, F, Fut>(&self, mut make_call: F) -> Result<T>
    where
        F: FnMut(&MasterEndpoint) -> Fut,
        Fut: Future<Output = rpc::Answer<T>>,
    {
        let start = self.current.load(Ordering::Relaxed) % self.endpoints.len();
        let mut last_err = None;
        for step in 0..self.endpoints.len() {
            let idx = (start + step) % self.endpoints.len();
            let ep = &self.endpoints[idx];
            match rpc::within(self.limit, &format!("master at {}", ep.addr), make_call(ep)).await {
                Ok(val) => {
                    self.current.store(idx, Ordering::Relaxed);
                    return Ok(val);
                }
                Err(err @ Error::Io(_)) if step + 1 < self.endpoints.len() => {
                    last_err = Some(err);
                }
                Err(err) => return Err(err),
            }
        }
        Err(last_err.unwrap_or_else(|| Error::Internal("no master endpoints".into())))
    }

    pub async fn list_workers(&self) -> Result<Vec<master::WorkerMember>> {
        Ok(self
            .call(|ep| {
                let mut c = ep.cluster.clone();
                async move { c.list_workers(master::ListWorkersRequest {}).await }
            })
            .await?
            .workers)
    }
    pub async fn remove_worker(&self, worker_id: u64) -> Result<()> {
        self.call(|ep| {
            let mut c = ep.cluster.clone();
            async move {
                c.remove_worker(master::RemoveWorkerRequest { worker_id })
                    .await
            }
        })
        .await?;
        Ok(())
    }
    pub async fn topology(&self) -> Result<Topology> {
        let response = self
            .call(|ep| {
                let mut c = ep.cluster.clone();
                async move { c.get_topology(GetTopologyRequest {}).await }
            })
            .await?;
        Ok(response.into())
    }

    /// Registers a bucket. `name` is the directory the mount is exposed under.
    ///
    /// A `block_size` of 0 lets the Master pick its default.
    pub async fn create_mount(&self, name: &str, mount: &MountConfig) -> Result<MountInfo> {
        let request = CreateMountRequest {
            name: name.to_owned(),
            endpoint: mount.endpoint.clone(),
            bucket: mount.bucket.clone(),
            prefix: mount.prefix.clone(),
            credentials: Some(wire_credentials(&mount.credentials)),
            block_size: mount.block_size,
            region: mount.region.clone(),
        };
        let response = self
            .call(|ep| {
                let mut m = ep.mounts.clone();
                let req = request.clone();
                async move { m.create_mount(req).await }
            })
            .await?;
        Ok(response.into())
    }

    pub async fn delete_mount(&self, mount_id: MountId) -> Result<()> {
        self.call(|ep| {
            let mut m = ep.mounts.clone();
            async move { m.delete_mount(DeleteMountRequest { mount_id }).await }
        })
        .await?;
        Ok(())
    }

    pub async fn list_mounts(&self) -> Result<Vec<MountInfo>> {
        let response = self
            .call(|ep| {
                let mut m = ep.mounts.clone();
                async move { m.list_mounts(ListMountsRequest {}).await }
            })
            .await?;
        Ok(response.mounts.into_iter().map(MountInfo::from).collect())
    }

    /// Rotates the credentials of a mount; the result carries the incremented `mount_rev`.
    pub async fn update_mount_credentials(
        &self,
        mount_id: MountId,
        credentials: &UfsCredentials,
    ) -> Result<MountInfo> {
        let request = UpdateMountCredentialsRequest {
            mount_id,
            credentials: Some(wire_credentials(credentials)),
        };
        let response = self
            .call(|ep| {
                let mut m = ep.mounts.clone();
                let req = request.clone();
                async move { m.update_mount_credentials(req).await }
            })
            .await?;
        Ok(response.into())
    }

    /// Queues a job; the result describes it as the Master took it.
    pub async fn submit_job(&self, spec: JobSpec) -> Result<JobInfo> {
        let request = SubmitJobRequest {
            kind: spec.kind.to_wire() as i32,
            mount_id: spec.mount_id,
            target_path: spec.path,
            recursive: spec.recursive,
            replicas: spec.replicas,
            bandwidth_limit: spec.bandwidth_limit,
        };
        let info = self
            .call(|ep| {
                let mut j = ep.jobs.clone();
                let req = request.clone();
                async move { j.submit_job(req).await }
            })
            .await?;
        JobInfo::from_wire(info)
    }

    /// A job as the Master sees it now.
    pub async fn get_job_status(&self, job_id: JobId) -> Result<JobInfo> {
        let info = self
            .call(|ep| {
                let mut j = ep.jobs.clone();
                async move { j.get_job_status(GetJobStatusRequest { job_id }).await }
            })
            .await?;
        JobInfo::from_wire(info)
    }

    /// Asks for a job to stop.
    pub async fn cancel_job(&self, job_id: JobId) -> Result<()> {
        self.call(|ep| {
            let mut j = ep.jobs.clone();
            async move { j.cancel_job(CancelJobRequest { job_id }).await }
        })
        .await?;
        Ok(())
    }
}

/// The wire form of a mount's credentials.
fn wire_credentials(credentials: &UfsCredentials) -> master::UfsCredentials {
    use master::ufs_credentials::{AccessKey, Kind};
    let kind = match credentials {
        UfsCredentials::Anonymous => None,
        UfsCredentials::AccessKey {
            access_key_id,
            secret_access_key,
        } => Some(Kind::AccessKey(AccessKey {
            access_key_id: access_key_id.clone(),
            secret_access_key: secret_access_key.clone(),
        })),
        UfsCredentials::Reference(reference) => Some(Kind::Reference(reference.clone())),
    };
    master::UfsCredentials { kind }
}
