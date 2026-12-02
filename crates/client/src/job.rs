//! Jobs: work the Master hands to the workers in the background, over the
//! blocks of a mount.

use open_common::{JobId, Result};

use crate::{CacheFileSystem, JobInfo, JobSpec};

impl CacheFileSystem {
    /// Hands the Master a job. The result describes the job as it was queued;
    /// [`CacheFileSystem::get_job_status`] says how it goes from there.
    pub async fn submit_job(&self, spec: JobSpec) -> Result<JobInfo> {
        self.master().submit_job(spec).await
    }

    /// The state and the progress of a job.
    pub async fn get_job_status(&self, job_id: JobId) -> Result<JobInfo> {
        self.master().get_job_status(job_id).await
    }

    /// Asks for a job to stop. What its workers got through stays done; the
    /// job ends as cancelled once they took note.
    pub async fn cancel_job(&self, job_id: JobId) -> Result<()> {
        self.master().cancel_job(job_id).await
    }
}
