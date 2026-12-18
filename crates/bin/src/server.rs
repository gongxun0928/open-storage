//! Running the roles: one per process, or a whole cluster in one process.

#[cfg(feature = "role-worker")]
use std::net::SocketAddr;

#[cfg(any(
    feature = "role-master",
    feature = "role-metastore",
    feature = "role-worker"
))]
use crate::config;

#[cfg(all(
    feature = "role-master",
    feature = "role-metastore",
    feature = "role-worker"
))]
use crate::cli::AllInOneArgs;
#[cfg(feature = "role-fuse")]
use crate::cli::FuseArgs;
#[cfg(feature = "role-master")]
use crate::cli::MasterArgs;
#[cfg(feature = "role-metastore")]
use crate::cli::MetastoreArgs;
#[cfg(feature = "role-s3-gateway")]
use crate::cli::S3GatewayArgs;
#[cfg(feature = "role-worker")]
use crate::cli::WorkerArgs;

/// Waits for SIGINT (Ctrl-C) or SIGTERM so daemons flush state cleanly on `kill`.
/// A second Ctrl-C ends the process at once if graceful shutdown hangs.
async fn first_ctrl_c() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).expect("listening for SIGTERM");
        tokio::select! {
            res = tokio::signal::ctrl_c() => { res.expect("listening for Ctrl-C"); }
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await.expect("listening for Ctrl-C");
    }
    tokio::spawn(async {
        tokio::signal::ctrl_c().await.expect("listening for Ctrl-C");
        std::process::exit(130);
    });
}

#[cfg(feature = "role-master")]
fn http_config(mut cfg: open_common::MasterConfig) -> anyhow::Result<open_common::MasterConfig> {
    if cfg.http_addr.is_some()
        && let Some(token) = std::env::var_os("OPEN_STORE_HTTP_TOKEN")
    {
        let token = token
            .into_string()
            .map_err(|_| anyhow::anyhow!("invalid OPEN_STORE_HTTP_TOKEN"))?;
        anyhow::ensure!(!token.is_empty(), "empty OPEN_STORE_HTTP_TOKEN");
        cfg.http_token = open_common::config::InternalToken(token);
    }
    Ok(cfg)
}

/// Run the Master until Ctrl-C.
#[cfg(feature = "role-master")]
pub async fn master(args: MasterArgs) -> anyhow::Result<()> {
    open_master::serve(http_config(config::master_config(args)?)?, first_ctrl_c()).await?;
    Ok(())
}

/// Run a MetaStore until Ctrl-C.
#[cfg(feature = "role-metastore")]
pub async fn metastore(args: MetastoreArgs) -> anyhow::Result<()> {
    open_metastore::serve(config::metastore_config(args)?, first_ctrl_c()).await?;
    Ok(())
}

/// Run a Worker until Ctrl-C.
#[cfg(feature = "role-worker")]
pub async fn worker(args: WorkerArgs) -> anyhow::Result<()> {
    let metrics_addr = args.metrics_addr;
    let worker = open_worker::start(config::worker_config(args)?).await?;
    let metrics = serve_metrics(metrics_addr, std::slice::from_ref(&worker)).await?;
    first_ctrl_c().await;
    drop(metrics);
    worker.shutdown().await?;
    Ok(())
}

/// Serves the metrics of `workers` on `addr`, and nothing when there is no
/// address: the endpoint is opt-in.
#[cfg(feature = "role-worker")]
async fn serve_metrics(
    addr: Option<SocketAddr>,
    workers: &[open_worker::WorkerHandle],
) -> anyhow::Result<Option<open_worker::MetricsServer>> {
    let Some(addr) = addr else {
        return Ok(None);
    };
    let sources = workers
        .iter()
        .map(open_worker::WorkerHandle::metrics)
        .collect();
    let server = open_worker::MetricsServer::start(addr, sources).await?;
    tracing::info!("worker metrics served on http://{}/metrics", server.addr());
    Ok(Some(server))
}

/// Mount the cluster read-only at a directory until Ctrl-C.
#[cfg(feature = "role-fuse")]
pub async fn fuse(args: FuseArgs) -> anyhow::Result<()> {
    let FuseArgs {
        cluster,
        mountpoint,
        attr_ttl_ms,
        entry_ttl_ms,
        allow_other,
        cached_read,
    } = args;
    // What is left out is what the mount makes of it.
    let mut config = open_fuse::FuseMountConfig::new(mountpoint, client_config(&cluster.master));
    if let Some(ms) = attr_ttl_ms {
        config.attr_ttl_ms = ms;
    }
    if let Some(ms) = entry_ttl_ms {
        config.entry_ttl_ms = ms;
    }
    config.allow_other = allow_other;
    config.cached_read = cached_read;
    open_fuse::serve(config, first_ctrl_c()).await?;
    Ok(())
}

/// Serve the cluster as a read-only S3 endpoint until Ctrl-C.
#[cfg(feature = "role-s3-gateway")]
pub async fn s3_gateway(args: S3GatewayArgs) -> anyhow::Result<()> {
    open_s3_gateway::serve(
        open_s3_gateway::S3GatewayConfig {
            listen_addr: args.listen,
            client: client_config(&args.cluster.master),
        },
        first_ctrl_c(),
    )
    .await?;
    Ok(())
}

/// How the roles that serve readers find the cluster: through its Master,
/// with the timeouts as they come.
#[cfg(any(feature = "role-fuse", feature = "role-s3-gateway"))]
fn client_config(master: &str) -> open_common::ClientConfig {
    open_common::ClientConfig {
        master_addr: master.to_owned(),
        ..open_common::ClientConfig::default()
    }
}

/// Run a whole cluster in this process until Ctrl-C, then stop it.
///
/// Should a role fail to start, the process exits and takes the rest with it.
#[cfg(all(
    feature = "role-master",
    feature = "role-metastore",
    feature = "role-worker"
))]
pub async fn all_in_one(args: AllInOneArgs) -> anyhow::Result<()> {
    let metrics_addr = args.metrics_addr;
    let mut layout = config::Layout::new(&args)?;
    let token = open_common::config::InternalToken(uuid::Uuid::new_v4().to_string());
    layout.master.internal_token = token.clone();
    layout.metastore.internal_token = token.clone();
    for worker in &mut layout.workers {
        worker.internal_token = token.clone();
    }
    // The Master goes first: the MetaStore syncs the mount table from it, and
    // the workers register with it.
    let master =
        open_master::start_embedded(http_config(layout.master)?, &mut layout.workers).await?;
    let metastore = open_metastore::start(layout.metastore).await?;
    let mut workers = Vec::new();
    for config in layout.workers {
        workers.push(open_worker::start(config).await?);
    }
    let metrics = serve_metrics(metrics_addr, &workers).await?;

    tracing::info!("master listening on {}", master.addr());
    tracing::info!("metastore listening on {}", metastore.addr());
    for (i, worker) in workers.iter().enumerate() {
        tracing::info!(
            "worker {i} listening on data {} and control {}",
            worker.data_addr(),
            worker.control_addr()
        );
    }
    tracing::info!("cluster is up; Ctrl-C stops it");

    first_ctrl_c().await;
    drop(metrics);
    Running {
        master,
        metastore,
        workers,
    }
    .shutdown()
    .await
}

/// What `all-in-one` has running.
#[cfg(all(
    feature = "role-master",
    feature = "role-metastore",
    feature = "role-worker"
))]
struct Running {
    master: open_master::MasterHandle,
    metastore: open_metastore::MetaStoreHandle,
    workers: Vec<open_worker::WorkerHandle>,
}

#[cfg(all(
    feature = "role-master",
    feature = "role-metastore",
    feature = "role-worker"
))]
impl Running {
    /// Stops the cluster: the workers first, then the MetaStore, the Master
    /// last. Every role is asked however the others fared; the first failure
    /// is the one reported.
    async fn shutdown(mut self) -> anyhow::Result<()> {
        let mut outcome = Ok(());
        let mut note = |result: open_common::Result<()>| {
            if outcome.is_ok() {
                outcome = result.map_err(anyhow::Error::from);
            }
        };
        for worker in self.workers.drain(..) {
            note(worker.shutdown().await);
        }
        note(self.metastore.shutdown().await);
        note(self.master.shutdown().await);
        outcome
    }
}

#[cfg(all(
    test,
    feature = "role-master",
    feature = "role-metastore",
    feature = "role-client"
))]
#[tokio::test]
async fn mount_deletion_revokes_cached_paths_and_inode_reads() -> anyhow::Result<()> {
    use open_common::{
        ClientConfig, DEFAULT_BLOCK_SIZE, Error, MasterConfig, MetaBackend, MetaStoreConfig,
        MountConfig,
    };
    let dir = tempfile::tempdir()?;
    let ephemeral = "127.0.0.1:0".parse()?;
    let reserved = std::net::TcpListener::bind(ephemeral)?;
    let mut master_cfg = MasterConfig {
        internal_token: open_common::config::InternalToken("test".into()),
        listen_addr: ephemeral,
        data_dir: dir.path().join("master"),
        metastore_addrs: vec![format!("http://{}", reserved.local_addr()?)],
        ..Default::default()
    };
    master_cfg.raft.peers.insert(1, ephemeral);
    let master = open_master::start(master_cfg).await?;
    let endpoint = format!("http://{}", master.addr());
    let mut meta_cfg = MetaStoreConfig {
        internal_token: open_common::config::InternalToken("test".into()),
        listen_addr: reserved.local_addr()?,
        master_addr: endpoint.clone(),
        backend: MetaBackend::Memory,
        data_dir: dir.path().join("meta"),
        ..Default::default()
    };
    drop(reserved);
    meta_cfg.raft.peers.insert(1, ephemeral);
    let meta = open_metastore::start(meta_cfg).await?;
    let fs = open_client::CacheFileSystem::connect(ClientConfig {
        master_addr: endpoint,
        ..Default::default()
    })
    .await?;
    let mount = fs
        .create_mount(
            "ds",
            &MountConfig {
                endpoint: "http://localhost".into(),
                region: "r".into(),
                bucket: "bucket".into(),
                prefix: String::new(),
                credentials: open_common::UfsCredentials::Reference("test".into()),
                block_size: DEFAULT_BLOCK_SIZE,
            },
        )
        .await?;
    let root = fs.stat("/ds").await?;
    fs.delete_mount(mount.mount_id).await?;
    assert!(matches!(fs.stat("/ds").await, Err(Error::NotFound(_))));
    assert!(matches!(
        fs.read_dir(root.inode_id).await,
        Err(Error::NotFound(_))
    ));
    assert!(matches!(fs.open("/ds/file").await, Err(Error::NotFound(_))));
    meta.shutdown().await?;
    master.shutdown().await?;
    Ok(())
}

#[cfg(all(
    test,
    feature = "role-master",
    feature = "role-metastore",
    feature = "role-worker",
    feature = "role-client"
))]
#[tokio::test]
async fn authenticated_roles_read_with_rotated_mount_credentials() -> anyhow::Result<()> {
    use open_common::{
        ClientConfig, DiskConfig, MasterConfig, MetaBackend, MetaStoreConfig, MountConfig,
        UfsCredentials, WorkerConfig, config::InternalToken,
    };
    use open_proto::rpc::pb::master::v1::ufs_credentials::Kind;
    use std::sync::Arc;
    let dir = tempfile::tempdir()?;
    let ephemeral = "127.0.0.1:0".parse()?;
    let reserved = std::net::TcpListener::bind(ephemeral)?;
    let token = InternalToken("cluster-test".into());
    let mut master_cfg = MasterConfig {
        listen_addr: ephemeral,
        data_dir: dir.path().join("master"),
        internal_token: token.clone(),
        metastore_addrs: vec![format!("http://{}", reserved.local_addr()?)],
        ..Default::default()
    };
    master_cfg.raft.peers.insert(1, ephemeral);
    let master = open_master::start(master_cfg).await?;
    let endpoint = format!("http://{}", master.addr());
    let mut meta_cfg = MetaStoreConfig {
        listen_addr: reserved.local_addr()?,
        internal_token: token.clone(),
        data_dir: dir.path().join("meta"),
        backend: MetaBackend::Memory,
        master_addr: endpoint.clone(),
        ..Default::default()
    };
    meta_cfg.raft.peers.insert(1, ephemeral);
    drop(reserved);
    let old = Arc::new(open_ufs::MockUfs::new());
    old.put("before", b"first");
    let new = Arc::new(open_ufs::MockUfs::new());
    new.put("after", b"second");
    let factory: open_worker::UfsFactory =
        Arc::new(
            move |mount| match mount.credentials.as_ref().and_then(|c| c.kind.as_ref()) {
                Some(Kind::AccessKey(key))
                    if key.access_key_id == "one" && key.secret_access_key == "first-key" =>
                {
                    Ok(old.clone())
                }
                Some(Kind::AccessKey(key))
                    if key.access_key_id == "two" && key.secret_access_key == "second-key" =>
                {
                    Ok(new.clone())
                }
                _ => Err(open_common::Error::InvalidMount(
                    "unexpected credentials".into(),
                )),
            },
        );
    let meta = open_metastore::start_with_ufs_factory(meta_cfg, factory.clone()).await?;
    let worker = open_worker::start_with_ufs_factory(
        WorkerConfig {
            internal_token: token,
            data_addr: ephemeral,
            control_addr: ephemeral,
            heartbeat_interval_ms: 20,
            master_addr: endpoint.clone(),
            disks: vec![DiskConfig {
                path: dir.path().join("worker"),
                capacity_bytes: 32 << 20,
            }],
            ..Default::default()
        },
        factory,
    )
    .await?;
    let fs = open_client::CacheFileSystem::connect(ClientConfig {
        master_addr: endpoint,
        ..Default::default()
    })
    .await?;
    let keys = |id: &str, secret: &str| UfsCredentials::AccessKey {
        access_key_id: id.into(),
        secret_access_key: secret.into(),
    };
    let mount = fs
        .create_mount(
            "ds",
            &MountConfig {
                endpoint: "http://test".into(),
                bucket: "bucket".into(),
                region: "r".into(),
                prefix: String::new(),
                credentials: keys("one", "first-key"),
                block_size: open_common::DEFAULT_BLOCK_SIZE,
            },
        )
        .await?;
    fs.import(mount.mount_id, "before", false).await?;
    assert_eq!(fs.read_all("/ds/before").await?, "first");
    fs.update_mount_credentials(mount.mount_id, &keys("two", "second-key"))
        .await?;
    fs.import(mount.mount_id, "after", false).await?;
    assert_eq!(fs.read_all("/ds/after").await?, "second");
    worker.shutdown().await?;
    meta.shutdown().await?;
    master.shutdown().await?;
    Ok(())
}

#[cfg(all(
    test,
    feature = "role-master",
    feature = "role-metastore",
    feature = "role-client"
))]
#[tokio::test]
async fn async_import_checkpoints_nested_metadata_without_workers() -> anyhow::Result<()> {
    use open_common::{
        ClientConfig, DEFAULT_BLOCK_SIZE, MasterConfig, MetaBackend, MetaStoreConfig, MountConfig,
    };
    let dir = tempfile::tempdir()?;
    let ephemeral = "127.0.0.1:0".parse()?;
    let reserved = std::net::TcpListener::bind(ephemeral)?;
    let mut master_cfg = MasterConfig {
        internal_token: open_common::config::InternalToken("test".into()),
        listen_addr: ephemeral,
        data_dir: dir.path().join("master"),
        metastore_addrs: vec![format!("http://{}", reserved.local_addr()?)],
        ..Default::default()
    };
    master_cfg.raft.peers.insert(1, ephemeral);
    let master = open_master::start(master_cfg).await?;
    let endpoint = format!("http://{}", master.addr());
    let mut meta_cfg = MetaStoreConfig {
        internal_token: open_common::config::InternalToken("test".into()),
        listen_addr: reserved.local_addr()?,
        master_addr: endpoint.clone(),
        backend: MetaBackend::Memory,
        data_dir: dir.path().join("meta"),
        ..Default::default()
    };
    drop(reserved);
    meta_cfg.raft.peers.insert(1, ephemeral);
    let store = std::sync::Arc::new(open_ufs::MockUfs::new());
    for i in 0..2100 {
        store.put(&format!("train/a/b/{i:04}"), b"x");
    }
    store.put("train/empty/", b"");
    store.put("train/z", b"last");
    let meta = open_metastore::start_with_ufs_factory(
        meta_cfg,
        std::sync::Arc::new(move |_| Ok(store.clone())),
    )
    .await?;
    let fs = open_client::CacheFileSystem::connect(ClientConfig {
        master_addr: endpoint,
        ..Default::default()
    })
    .await?;
    let mount = fs
        .create_mount(
            "ds",
            &MountConfig {
                endpoint: "http://localhost".into(),
                region: "r".into(),
                bucket: "bucket".into(),
                prefix: String::new(),
                credentials: open_common::UfsCredentials::Reference("test".into()),
                block_size: DEFAULT_BLOCK_SIZE,
            },
        )
        .await?;
    use open_client::JobState;
    let first = fs.stat("/ds/train/a/b/0000").await?;
    assert!(matches!(
        fs.import_async("/ds-other/train").await,
        Err(open_common::Error::NotFound(_))
    ));
    let job = fs.import_async("/ds/train").await?;
    assert_eq!(job.mount_id, mount.mount_id);
    assert_eq!(job.path, "/ds/train");
    assert_eq!(job.job_id, 1);
    assert_eq!(job.state, JobState::Pending);
    assert!(job.recursive);
    let done = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let j = fs.get_job_status(job.job_id).await.unwrap();
            if !matches!(j.state, JobState::Pending | JobState::Running) {
                break j;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await?;
    assert_eq!(done.state, JobState::Succeeded, "{}", done.error);
    assert_eq!(done.progress.imported_files, 2101);
    assert_eq!(done.progress.completed_dirs, 4);
    assert_eq!(done.progress.done_blocks, 0);
    assert_eq!(fs.stat("/ds/train/a/b/0000").await?, first);
    assert_eq!(fs.readdir("/ds/train/a/b").await?.len(), 2100);
    assert!(fs.readdir("/ds/train/empty").await?.is_empty());
    assert_eq!(fs.stat("/ds/train/z").await?.size, 4);
    meta.shutdown().await?;
    master.shutdown().await?;
    Ok(())
}

#[cfg(all(
    test,
    feature = "role-master",
    feature = "role-metastore",
    feature = "role-worker",
    feature = "role-client"
))]
#[tokio::test]
async fn http_load_and_free_nested_cache() -> anyhow::Result<()> {
    use open_common::{
        ClientConfig, DiskConfig, MasterConfig, MetaBackend, MetaStoreConfig, MountConfig,
        WorkerConfig, config::InternalToken,
    };
    use serde_json::{Value, json};
    use std::{
        sync::{Arc, atomic::Ordering},
        time::Duration,
    };

    let dir = tempfile::tempdir()?;
    let ephemeral = "127.0.0.1:0".parse()?;
    let reserved = std::net::TcpListener::bind(ephemeral)?;
    let token = InternalToken("test".into());
    let mut cfg = MasterConfig {
        listen_addr: ephemeral,
        http_addr: Some(ephemeral),
        data_dir: dir.path().join("master"),
        internal_token: token.clone(),
        metastore_addrs: vec![format!("http://{}", reserved.local_addr()?)],
        ..Default::default()
    };
    cfg.raft.peers.insert(1, ephemeral);
    let master = open_master::start(cfg).await?;
    let endpoint = format!("http://{}", master.addr());
    let mut cfg = MetaStoreConfig {
        listen_addr: reserved.local_addr()?,
        internal_token: token.clone(),
        data_dir: dir.path().join("meta"),
        backend: MetaBackend::Memory,
        master_addr: endpoint.clone(),
        ..Default::default()
    };
    cfg.raft.peers.insert(1, ephemeral);
    drop(reserved);
    let ufs = Arc::new(open_ufs::MockUfs::new());
    ufs.put("train/a", b"first");
    ufs.put("train/sub/b", b"second");
    let store = ufs.clone();
    let factory: open_worker::UfsFactory = Arc::new(move |_| Ok(store.clone()));
    let meta = open_metastore::start_with_ufs_factory(cfg, factory.clone()).await?;
    let worker = open_worker::start_with_ufs_factory(
        WorkerConfig {
            internal_token: token,
            data_addr: ephemeral,
            control_addr: ephemeral,
            heartbeat_interval_ms: 20,
            master_addr: endpoint.clone(),
            disks: vec![DiskConfig {
                path: dir.path().join("worker"),
                capacity_bytes: 32 << 20,
            }],
            ..Default::default()
        },
        factory,
    )
    .await?;
    let fs = open_client::CacheFileSystem::connect(ClientConfig {
        master_addr: endpoint,
        ..Default::default()
    })
    .await?;
    fs.create_mount(
        "ds",
        &MountConfig {
            endpoint: "http://test".into(),
            bucket: "bucket".into(),
            region: "r".into(),
            prefix: String::new(),
            credentials: open_common::UfsCredentials::Anonymous,
            block_size: open_common::DEFAULT_BLOCK_SIZE,
        },
    )
    .await?;

    let root = format!("http://{}", master.http_addr().unwrap());
    let client = reqwest::Client::builder().no_proxy().build()?;
    let run = async |kind: &str, path: &str| -> anyhow::Result<Value> {
        let resp = client
            .post(format!("{root}/api/v1/{kind}"))
            .json(&json!({"path":path}))
            .send()
            .await?;
        assert_eq!(resp.status(), 202);
        let url = format!("{root}{}", resp.headers()["location"].to_str()?);
        let queued: Value = resp.json().await?;
        assert_eq!(queued["state"], "PENDING");
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let job = client
                    .get(&url)
                    .send()
                    .await?
                    .error_for_status()?
                    .json::<Value>()
                    .await?;
                assert_eq!(job["job_id"], queued["job_id"]);
                if job["state"] != "PENDING" && job["state"] != "RUNNING" {
                    return Ok(job);
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await?
    };
    let misses = || {
        worker
            .metrics()
            .snapshot()
            .cache_misses
            .load(Ordering::Relaxed)
    };
    let load = run("load", "/ds/train").await?;
    assert_eq!(load["state"], "SUCCEEDED", "{load}");
    assert_eq!(load["stats"], json!({"completed_bytes":11}));
    assert!(load.get("progress").is_none());
    assert_eq!(misses(), 2);
    assert_eq!(fs.read_all("/ds/train/sub/b").await?, "second");
    assert_eq!(misses(), 2);
    let hit = run("load", "/ds/train/a").await?;
    assert_eq!(hit["stats"]["completed_bytes"], 5);
    assert_eq!(misses(), 2);
    let cancel = client
        .post(format!(
            "{root}{}/cancel",
            hit["status_url"].as_str().unwrap()
        ))
        .send()
        .await?;
    assert_eq!(cancel.status(), 409);
    let free = run("free", "/ds/train").await?;
    assert_eq!(free["state"], "SUCCEEDED", "{free}");
    assert!(free.get("stats").is_none());
    assert_eq!(fs.read_all("/ds/train/sub/b").await?, "second");
    assert_eq!(misses(), 3);
    ufs.inject_read_failures(1);
    let failed = run("load", "/ds/train/a").await?;
    assert_eq!(failed["state"], "FAILED", "{failed}");
    assert_eq!(failed["stats"]["completed_bytes"], 0);
    assert_eq!(failed["error"]["code"], "CACHE_LOAD_FAILED");
    let missing = run("load", "/ds/absent").await?;
    assert_eq!(missing["state"], "FAILED", "{missing}");
    assert_eq!(missing["error"]["code"], "PATH_NOT_FOUND", "{missing}");
    worker.shutdown().await?;
    meta.shutdown().await?;
    master.shutdown().await?;
    Ok(())
}
