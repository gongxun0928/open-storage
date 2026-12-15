//! A single-key S3 source. Replacing a version is an atomic pointer swap so
//! the update rate isn't limited by repeatedly uploading / hashing a 4 MiB PUT.
use anyhow::Result;
use axum::{
    Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, Method, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use open_client::CacheFileSystem;
use open_common::{
    ClientConfig, DiskConfig, MasterConfig, MetaStoreConfig, MountConfig, UfsCredentials,
    WorkerConfig, config::InternalToken,
};
use std::sync::{Arc, Mutex};

pub const BLOCK: usize = 1 << 20;
pub const PATH: &str = "/dataset/file";

#[derive(Clone)]
pub struct Version {
    pub etag: String,
    pub bytes: Bytes,
}

impl Version {
    pub fn new(id: u8, size: usize) -> Self {
        let mut bytes = vec![id; size];
        for (i, block) in bytes.chunks_mut(BLOCK).enumerate() {
            block.fill(id.wrapping_add(i as u8));
        }
        Self {
            etag: format!("{id}-{size}"),
            bytes: bytes.into(),
        }
    }
}

#[derive(Default)]
pub struct Counters {
    pub heads: u64,
    pub gets: u64,
    pub rejected: u64,
    pub bytes: u64,
}

#[derive(Clone)]
pub struct Source(Arc<Mutex<(Version, Counters)>>);

impl Source {
    pub fn put(&self, version: &Version) {
        self.0.lock().unwrap().0 = version.clone();
    }
    pub fn take_counts(&self) -> Counters {
        std::mem::take(&mut self.0.lock().unwrap().1)
    }
}

async fn object(State(source): State<Source>, method: Method, headers: HeaderMap) -> Response {
    let mut guard = source.0.lock().unwrap();
    let (v, counts) = &mut *guard;
    let etag = format!("\"{}\"", v.etag);
    let len = v.bytes.len();
    if method == Method::HEAD {
        counts.heads += 1;
        return (
            [
                (header::ETAG, etag),
                (header::CONTENT_LENGTH, len.to_string()),
            ],
            (),
        )
            .into_response();
    }
    counts.gets += 1;
    if headers
        .get(header::IF_MATCH)
        .is_none_or(|h| h != etag.as_str())
    {
        counts.rejected += 1;
        return (
            StatusCode::PRECONDITION_FAILED,
            "<Error><Code>PreconditionFailed</Code></Error>",
        )
            .into_response();
    }
    let (first, last) = headers[header::RANGE]
        .to_str()
        .unwrap()
        .strip_prefix("bytes=")
        .unwrap()
        .split_once('-')
        .unwrap();
    let (start, end) = (
        first.parse::<usize>().unwrap(),
        last.parse::<usize>().unwrap(),
    );
    if end >= len || start > end {
        return StatusCode::RANGE_NOT_SATISFIABLE.into_response();
    }
    counts.bytes += (end + 1 - start) as u64;
    (
        StatusCode::PARTIAL_CONTENT,
        [
            (header::ETAG, etag),
            (header::CONTENT_RANGE, format!("bytes {start}-{end}/{len}")),
        ],
        v.bytes.slice(start..=end),
    )
        .into_response()
}

pub struct Cluster {
    pub fs: CacheFileSystem,
    pub source: Source,
    pub config: ClientConfig,
    pub worker: open_worker::WorkerHandle,
    meta: open_metastore::MetaStoreHandle,
    master: open_master::MasterHandle,
    server: tokio::task::JoinHandle<()>,
    _dir: tempfile::TempDir,
}

impl Cluster {
    pub async fn start(initial: &Version) -> Result<Self> {
        let addr = "127.0.0.1:0".parse()?;
        let source = Source(Arc::new(Mutex::new((initial.clone(), Counters::default()))));
        let router = Router::new()
            .route("/bucket/file", get(object))
            .with_state(source.clone());
        let listener = tokio::net::TcpListener::bind(addr).await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let dir = tempfile::tempdir()?;
        let reserved = std::net::TcpListener::bind(addr)?;
        let token = InternalToken("local-test".into());
        let mut master = MasterConfig {
            listen_addr: addr,
            data_dir: dir.path().join("master"),
            internal_token: token.clone(),
            metastore_addrs: vec![format!("http://{}", reserved.local_addr()?)],
            ..Default::default()
        };
        master.raft.peers.insert(1, addr);
        let master = open_master::start(master).await?;
        let config = ClientConfig {
            master_addr: format!("http://{}", master.addr()),
            ..Default::default()
        };
        let mut meta = MetaStoreConfig {
            listen_addr: reserved.local_addr()?,
            internal_token: token.clone(),
            data_dir: dir.path().join("meta"),
            master_addr: config.master_addr.clone(),
            ..Default::default()
        };
        meta.raft.peers.insert(1, addr);
        drop(reserved);
        let meta = open_metastore::start(meta).await?;
        let fs = CacheFileSystem::connect(config.clone()).await?;
        fs.create_mount(
            "dataset",
            &MountConfig {
                endpoint,
                bucket: "bucket".into(),
                region: "us-east-1".into(),
                prefix: String::new(),
                credentials: UfsCredentials::Anonymous,
                block_size: BLOCK as u32,
            },
        )
        .await?;
        let worker = open_worker::start(WorkerConfig {
            internal_token: token,
            data_addr: addr,
            control_addr: addr,
            heartbeat_interval_ms: 50,
            master_addr: config.master_addr.clone(),
            disks: vec![DiskConfig {
                path: dir.path().join("worker"),
                capacity_bytes: 256 << 20,
            }],
            ..Default::default()
        })
        .await?;
        fs.refresh_topology().await?;
        fs.stat(PATH).await?;
        Ok(Self {
            fs,
            source,
            config,
            worker,
            meta,
            master,
            server,
            _dir: dir,
        })
    }

    pub async fn shutdown(self) -> Result<()> {
        drop(self.fs);
        self.worker.shutdown().await?;
        self.meta.shutdown().await?;
        self.master.shutdown().await?;
        self.server.abort();
        Ok(())
    }
}
