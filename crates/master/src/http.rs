//! HTTP views of the Master's durable job table. The scheduler remains the
//! only component that traverses the namespace or talks to cache workers.
use crate::{
    service::Service,
    state::{MasterApp, StoredJob},
};
use axum::{
    Json, Router,
    extract::{
        DefaultBodyLimit, Path, Query, Request, State,
        rejection::{JsonRejection, PathRejection, QueryRejection},
    },
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use open_common::MasterConfig;
use open_job::{JobFailure, JobKind, JobRecord, JobState};
use open_proto::rpc::pb::master::v1::{CancelJobRequest, job_service_server::JobService};
use serde::{Deserialize, Serialize};
use serde_json::json;
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tonic::Code;

pub async fn bind(cfg: &MasterConfig) -> open_common::Result<Option<TcpListener>> {
    let Some(addr) = cfg.http_addr else {
        return Ok(None);
    };
    let token = &cfg.http_token.0;
    if (token.is_empty() && !addr.ip().is_loopback())
        || !token.bytes().all(|b| b.is_ascii_graphic())
    {
        return Err(open_common::Error::InvalidArgument(
            "HTTP jobs require a visible ASCII bearer token outside loopback".into(),
        ));
    }
    let listener = TcpListener::bind(addr).await?;
    tracing::info!("job API listening on http://{}", listener.local_addr()?);
    Ok(Some(listener))
}

pub fn router(svc: Service) -> Router {
    Router::new()
        .route("/api/v1/load", post(load))
        .route("/api/v1/free", post(free))
        .route("/api/v1/jobs", get(list))
        .route("/api/v1/jobs/:id", get(status))
        .route("/api/v1/jobs/:id/cancel", post(cancel))
        .fallback(|| async {
            ApiError(
                StatusCode::NOT_FOUND,
                "ROUTE_NOT_FOUND",
                "Unknown API route",
            )
        })
        .method_not_allowed_fallback(|| async {
            ApiError(
                StatusCode::METHOD_NOT_ALLOWED,
                "METHOD_NOT_ALLOWED",
                "Unsupported HTTP method",
            )
        })
        .layer(DefaultBodyLimit::max(64 * 1024))
        .layer(middleware::from_fn_with_state(svc.clone(), authorize))
        .with_state(svc)
}

async fn authorize(State(svc): State<Service>, req: Request, next: Next) -> Response {
    let expected = &svc.cfg.http_token.0;
    if !expected.is_empty() {
        let token = req
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split_once(' '))
            .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("Bearer"));
        if !token.is_some_and(|(_, v)| bool::from(expected.as_bytes().ct_eq(v.as_bytes()))) {
            return (
                [(header::WWW_AUTHENTICATE, "Bearer")],
                ApiError(
                    StatusCode::UNAUTHORIZED,
                    "UNAUTHENTICATED",
                    "A valid bearer token is required",
                ),
            )
                .into_response();
        }
    }
    let mut response = next.run(req).await;
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, "no-store".parse().unwrap());
    response
}

#[derive(Serialize)]
struct ErrorBody {
    code: &'static str,
    message: &'static str,
}
struct ApiError(StatusCode, &'static str, &'static str);
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.0,
            Json(json!({"error": ErrorBody {code: self.1, message: self.2}})),
        )
            .into_response()
    }
}
fn invalid(reason: &'static str) -> ApiError {
    ApiError(StatusCode::BAD_REQUEST, "INVALID_ARGUMENT", reason)
}
const DENIED: ApiError = ApiError(
    StatusCode::FORBIDDEN,
    "PERMISSION_DENIED",
    "Mount is outside the allowed scope",
);
const UNKNOWN: ApiError = ApiError(StatusCode::NOT_FOUND, "JOB_NOT_FOUND", "Unknown job ID");
const CONFLICT: ApiError = ApiError(
    StatusCode::CONFLICT,
    "JOB_CONFLICT",
    "Conflicting active job or terminal job state",
);

impl From<tonic::Status> for ApiError {
    fn from(e: tonic::Status) -> Self {
        match e.code() {
            Code::NotFound => ApiError(StatusCode::NOT_FOUND, "MOUNT_NOT_FOUND", "Unknown mount"),
            Code::InvalidArgument => invalid("Invalid job parameters"),
            Code::PermissionDenied => DENIED,
            Code::Aborted | Code::FailedPrecondition => CONFLICT,
            Code::AlreadyExists => ApiError(
                StatusCode::CONFLICT,
                "IDEMPOTENCY_KEY_CONFLICT",
                "Key already used with different parameters",
            ),
            Code::ResourceExhausted => ApiError(
                StatusCode::TOO_MANY_REQUESTS,
                "TOO_MANY_JOBS",
                "Job capacity exhausted",
            ),
            Code::Unavailable | Code::DeadlineExceeded => ApiError(
                StatusCode::SERVICE_UNAVAILABLE,
                "SERVICE_UNAVAILABLE",
                "Master leader unavailable",
            ),
            _ => ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                "INTERNAL_ERROR",
                "Master operation failed",
            ),
        }
    }
}

// Never expose raw worker, UFS or Raft error strings in a public response.
fn failure(cause: Option<JobFailure>) -> ErrorBody {
    use JobFailure::*;
    let (code, message) = match cause {
        Some(PathNotFound) => ("PATH_NOT_FOUND", "Target path or mount no longer exists"),
        Some(PermissionDenied) => ("PERMISSION_DENIED", "Access denied during execution"),
        Some(InvalidMetadata) => ("INVALID_METADATA", "Invalid file metadata or block range"),
        Some(PreconditionFailed) => (
            "PRECONDITION_FAILED",
            "Metadata or placement requirements not met",
        ),
        Some(LoadFailed) => ("CACHE_LOAD_FAILED", "Could not fetch or cache a block"),
        Some(FreeFailed) => ("CACHE_FREE_FAILED", "Could not evict a cached block"),
        Some(MetadataFailed) => ("METADATA_FAILED", "Could not traverse the target path"),
        None => ("JOB_FAILED", "Job execution failed"),
    };
    ErrorBody { code, message }
}

#[derive(Serialize)]
struct Job {
    job_id: String,
    kind: JobKind,
    state: JobState,
    path: Option<String>,
    recursive: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    replicas: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stats: Option<Stats>,
    error: Option<ErrorBody>,
    status_url: String,
}
#[derive(Serialize)]
struct Stats {
    completed_bytes: u64,
}

fn allowed(cfg: &MasterConfig, name: Option<&str>) -> bool {
    cfg.http_mounts.is_empty() || name.is_some_and(|n| cfg.http_mounts.iter().any(|m| m == n))
}

fn view(job: &StoredJob, mount: Option<&str>) -> Job {
    let j = &job.record;
    let path = if j.kind == JobKind::Import && j.target_path.starts_with('/') {
        Some(j.target_path.clone())
    } else {
        mount.map(|name| {
            let relative = j.target_path.trim_matches('/');
            if relative.is_empty() {
                format!("/{name}")
            } else {
                format!("/{name}/{relative}")
            }
        })
    };
    Job {
        job_id: j.job_id.to_string(),
        kind: j.kind,
        state: j.state,
        path,
        recursive: j.recursive,
        replicas: matches!(j.kind, JobKind::Load | JobKind::Replicate).then_some(j.replicas),
        stats: job
            .completed_bytes
            .map(|completed_bytes| Stats { completed_bytes }),
        error: (j.state == JobState::Failed).then(|| failure(job.failure)),
        status_url: format!("/api/v1/jobs/{}", j.job_id),
    }
}

fn visible(cfg: &MasterConfig, app: &MasterApp, job: &StoredJob) -> Option<Job> {
    let name = job.mount_name.as_deref().or_else(|| {
        app.mounts
            .get(&job.record.mount_id)
            .map(|m| m.name.as_str())
    });
    allowed(cfg, name).then(|| view(job, name))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Submit {
    path: String,
    #[serde(default = "recursive_by_default")]
    recursive: bool,
    replicas: Option<u32>,
}

fn recursive_by_default() -> bool {
    true
}

type Body = Result<Json<Submit>, JsonRejection>;
async fn load(
    State(svc): State<Service>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    submit(svc, JobKind::Load, headers, body).await
}
async fn free(
    State(svc): State<Service>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    submit(svc, JobKind::Free, headers, body).await
}

async fn submit(
    svc: Service,
    kind: JobKind,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    let Json(req) = body.map_err(|e| match e.status() {
        StatusCode::PAYLOAD_TOO_LARGE => ApiError(
            e.status(),
            "PAYLOAD_TOO_LARGE",
            "Request body exceeds 64 KiB",
        ),
        StatusCode::UNSUPPORTED_MEDIA_TYPE => ApiError(
            e.status(),
            "UNSUPPORTED_MEDIA_TYPE",
            "Expected application/json",
        ),
        _ => invalid("Expected JSON with path, optional recursive and load-only replicas"),
    })?;
    let path = req
        .path
        .strip_prefix('/')
        .filter(|p| {
            !p.is_empty()
                && !p.starts_with('/')
                && !p.contains("//")
                && !p.contains('\0')
                && !p.split('/').any(|c| matches!(c, "." | ".."))
        })
        .ok_or_else(|| invalid("Expected an absolute path under a mount, e.g. /ds/train"))?
        .trim_end_matches('/');
    let (name, relative) = path.split_once('/').unwrap_or((path, ""));
    if !allowed(&svc.cfg, Some(name)) {
        return Err(DENIED);
    }
    let replicas = match (kind, req.replicas) {
        (JobKind::Free, Some(_)) => return Err(invalid("Free always targets all replicas")),
        (JobKind::Free, None) => 0,
        (_, value) => value.unwrap_or(1),
    };
    if kind == JobKind::Load && !(1..=svc.cfg.replication_factor).contains(&(replicas as usize)) {
        return Err(invalid(
            "replicas must be between 1 and the cluster replication factor",
        ));
    }
    let key = headers
        .get("idempotency-key")
        .map(|v| {
            v.to_str()
                .ok()
                .filter(|s| (1..=128).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_graphic()))
                .map(str::to_owned)
                .ok_or_else(|| invalid("Invalid Idempotency-Key"))
        })
        .transpose()?;
    let mount_id = svc.resolve_mount(name).await?;
    let record = JobRecord::pending(kind, mount_id, relative.into(), req.recursive, replicas, 0);
    let saved = svc.enqueue(record, key).await?;
    let job = view(&saved, Some(name));
    Ok((
        StatusCode::ACCEPTED,
        [(header::LOCATION, job.status_url.clone())],
        Json(job),
    )
        .into_response())
}

type Id = Result<Path<u64>, PathRejection>;
fn job_id(id: Id) -> Result<u64, ApiError> {
    id.ok()
        .map(|Path(id)| id)
        .filter(|id| *id != 0)
        .ok_or_else(|| invalid("Expected a positive job ID"))
}
async fn lookup(svc: &Service, id: u64) -> Result<Job, ApiError> {
    svc.read().await?;
    svc.store.inspect(|_, app| {
        let job = app.placement.jobs.get(&id).ok_or(UNKNOWN)?;
        visible(&svc.cfg, app, job).ok_or(DENIED)
    })
}
async fn status(State(svc): State<Service>, id: Id) -> Result<Json<Job>, ApiError> {
    Ok(Json(lookup(&svc, job_id(id)?).await?))
}

async fn cancel(State(svc): State<Service>, id: Id) -> Result<Json<Job>, ApiError> {
    let job_id = job_id(id)?;
    let current = lookup(&svc, job_id).await?;
    if current.state == JobState::Cancelled {
        return Ok(Json(current));
    }
    if !current.state.active() {
        return Err(CONFLICT);
    }
    // The durable state may already be CANCELLED even if a worker was unreachable.
    let result = svc
        .cancel_job(tonic::Request::new(CancelJobRequest { job_id }))
        .await;
    let saved = lookup(&svc, job_id).await?;
    if saved.state != JobState::Cancelled {
        result?;
        return Err(CONFLICT);
    }
    Ok(Json(saved))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Filters {
    kind: Option<JobKind>,
    state: Option<JobState>,
    limit: Option<usize>,
    before: Option<u64>,
}
async fn list(
    State(svc): State<Service>,
    filters: Result<Query<Filters>, QueryRejection>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let Query(f) = filters.map_err(|_| invalid("Invalid kind, state, limit or before filter"))?;
    let limit = f.limit.unwrap_or(50);
    if !(1..=200).contains(&limit) || f.before == Some(0) {
        return Err(invalid(
            "Expected limit 1..200 and a positive before cursor",
        ));
    }
    svc.read().await?;
    let mut jobs: Vec<_> = svc.store.inspect(|_, app| {
        let end = f
            .before
            .map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded);
        app.placement
            .jobs
            .range((std::ops::Bound::Unbounded, end))
            .rev()
            .map(|(_, j)| j)
            .filter(|j| {
                f.kind.is_none_or(|k| j.record.kind == k)
                    && f.state.is_none_or(|s| j.record.state == s)
            })
            .filter_map(|j| visible(&svc.cfg, app, j))
            .take(limit + 1)
            .collect()
    });
    let next = if jobs.len() > limit {
        jobs.pop();
        jobs.last().map(|j| &j.job_id)
    } else {
        None
    };
    Ok(Json(json!({"jobs":jobs, "next_before":next})))
}
