//! Background metadata imports and block jobs managed by the Master.

use open_common::{JobId, Result};

use crate::{CacheFileSystem, JobInfo, JobSpec};

impl CacheFileSystem {
    /// Queue a recursive metadata-only import. The caller can disconnect after submission.
    /// The Master resolves the absolute path (e.g. /ds/train) at submission.
    pub async fn import_async(&self, path: &str) -> Result<JobInfo> {
        self.submit_job(JobSpec {
            kind: crate::JobKind::Import,
            mount_id: 0,
            path: path.into(),
            recursive: true,
            replicas: 0,
            bandwidth_limit: 0,
        })
        .await
    }

    /// Hands the Master a job. The result describes the job as it was queued;
    /// [`CacheFileSystem::get_job_status`] says how it goes from there.
    pub async fn submit_job(&self, spec: JobSpec) -> Result<JobInfo> {
        self.master().submit_job(spec).await
    }

    /// The state and the progress of a job.
    pub async fn get_job_status(&self, job_id: JobId) -> Result<JobInfo> {
        self.master().get_job_status(job_id).await
    }

    /// Stop scheduling further pages. Already committed work is retained.
    pub async fn cancel_job(&self, job_id: JobId) -> Result<()> {
        self.master().cancel_job(job_id).await
    }
}
