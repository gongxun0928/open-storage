use super::ShardedFoyerStore;
use open_proto::rpc::pb::worker::v1::{worker_control_service_server::WorkerControlService, *};
use std::sync::Arc;
use tonic::{Request, Response, Status};

pub(crate) struct Control(pub Arc<ShardedFoyerStore>);
#[tonic::async_trait]
impl WorkerControlService for Control {
    async fn get_worker_stats(
        &self,
        _: Request<GetWorkerStatsRequest>,
    ) -> Result<Response<WorkerStats>, Status> {
        let disks = self.0.status();
        Ok(Response::new(WorkerStats {
            running_tasks: 0,
            cache_used_bytes: disks.iter().map(|d| d.used_bytes).sum(),
            disks,
        }))
    }
    async fn submit_task(
        &self,
        _: Request<SubmitTaskRequest>,
    ) -> Result<Response<SubmitTaskResponse>, Status> {
        Err(Status::unimplemented("background tasks"))
    }
    async fn cancel_job(
        &self,
        _: Request<CancelJobRequest>,
    ) -> Result<Response<CancelJobResponse>, Status> {
        Err(Status::unimplemented("background tasks"))
    }
}
