//! The Master: the mount registry and the cluster topology.

use std::{future::Future, time::Duration};

use open_common::{JobId, MountConfig, MountId, Result, UfsCredentials};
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

/// gRPC clients of the Master.
pub(crate) struct MasterClient {
    /// How long one call may take.
    limit: Duration,
    /// The Master's gRPC address.
    pub(crate) addr: String,
    mounts: MountServiceClient<Channel>,
    cluster: ClusterServiceClient<Channel>,
    jobs: JobServiceClient<Channel>,
}

impl MasterClient {
    pub async fn connect(addr: &str, limit: Duration) -> Result<Self> {
        let channel = rpc::connect(addr, "master").await?;
        Ok(Self {
            limit,
            addr: addr.to_owned(),
            mounts: MountServiceClient::new(channel.clone()),
            cluster: ClusterServiceClient::new(channel.clone()),
            jobs: JobServiceClient::new(channel),
        })
    }

    /// Runs one call under the configured timeout.
    async fn call<T>(&self, call: impl Future<Output = rpc::Answer<T>>) -> Result<T> {
        rpc::within(self.limit, &format!("master at {}", self.addr), call).await
    }

    /// The Master's current cluster view: slot table, live workers, MetaStore routes.
    pub async fn topology(&self) -> Result<Topology> {
        let response = self
            .call(self.cluster.clone().get_topology(GetTopologyRequest {}))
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
        let response = self.call(self.mounts.clone().create_mount(request)).await?;
        Ok(response.into())
    }

    pub async fn delete_mount(&self, mount_id: MountId) -> Result<()> {
        self.call(
            self.mounts
                .clone()
                .delete_mount(DeleteMountRequest { mount_id }),
        )
        .await?;
        Ok(())
    }

    pub async fn list_mounts(&self) -> Result<Vec<MountInfo>> {
        let response = self
            .call(self.mounts.clone().list_mounts(ListMountsRequest {}))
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
            .call(self.mounts.clone().update_mount_credentials(request))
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
        let info = self.call(self.jobs.clone().submit_job(request)).await?;
        JobInfo::from_wire(info)
    }

    /// A job as the Master sees it now.
    pub async fn get_job_status(&self, job_id: JobId) -> Result<JobInfo> {
        let request = GetJobStatusRequest { job_id };
        let info = self.call(self.jobs.clone().get_job_status(request)).await?;
        JobInfo::from_wire(info)
    }

    /// Asks for a job to stop.
    pub async fn cancel_job(&self, job_id: JobId) -> Result<()> {
        self.call(self.jobs.clone().cancel_job(CancelJobRequest { job_id }))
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
