mod http;
use super::*;
use open_consensus::openraft::async_runtime::watch::WatchReceiver;
use open_proto::rpc::pb::master::v1::{
    cluster_service_client::ClusterServiceClient, mount_service_client::MountServiceClient, *,
};
use std::time::Duration;
fn config(dir: &std::path::Path) -> MasterConfig {
    let mut c = MasterConfig {
        internal_token: open_common::config::InternalToken("test".into()),
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        data_dir: dir.into(),
        slot_count: 16,
        worker_timeout_ms: 500,
        ..Default::default()
    };
    c.raft.peers.insert(1, c.listen_addr);
    c
}
fn create(name: &str) -> CreateMountRequest {
    CreateMountRequest {
        name: name.into(),
        endpoint: "http://s3".into(),
        region: "r".into(),
        bucket: "b".into(),
        ..Default::default()
    }
}
#[tokio::test]
async fn mount_revisions_and_cluster_views() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path());
    let h = start(cfg.clone()).await.unwrap();
    let url = format!("http://{}", h.addr());
    let mut m = MountServiceClient::connect(url.clone()).await.unwrap();
    let channel = tonic::transport::Endpoint::from_shared(url)
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut anonymous = ClusterServiceClient::new(channel.clone());
    assert_eq!(
        anonymous
            .register_worker(RegisterWorkerRequest::default())
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
    let wrong_token = open_common::config::InternalToken("wrong".into());
    assert_eq!(
        anonymous
            .heartbeat(open_proto::rpc::internal_request(
                HeartbeatRequest::default(),
                &wrong_token
            ))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
    let token = cfg.internal_token.clone();
    let mut c = ClusterServiceClient::with_interceptor(channel, move |_: tonic::Request<()>| {
        Ok(open_proto::rpc::internal_request((), &token))
    });
    let credentials = UfsCredentials {
        kind: Some(ufs_credentials::Kind::AccessKey(
            ufs_credentials::AccessKey {
                access_key_id: "test-id".into(),
                secret_access_key: "test-secret".into(),
            },
        )),
    };
    let first = m
        .create_mount(CreateMountRequest {
            credentials: Some(credentials.clone()),
            ..create("one")
        })
        .await
        .unwrap()
        .into_inner();
    assert!(first.credentials.is_none());
    assert!(
        m.list_mounts(ListMountsRequest {})
            .await
            .unwrap()
            .into_inner()
            .mounts[0]
            .credentials
            .is_none()
    );
    assert_eq!(
        m.sync_mounts(ListMountsRequest {})
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
    assert_eq!(
        m.sync_mounts(open_proto::rpc::internal_request(
            ListMountsRequest {},
            &cfg.internal_token
        ))
        .await
        .unwrap()
        .into_inner()
        .mounts[0]
            .credentials
            .as_ref(),
        Some(&credentials)
    );
    assert_eq!((first.mount_id, first.mount_rev), (1, 1));
    assert_eq!(
        m.create_mount(create("one")).await.unwrap_err().code(),
        tonic::Code::AlreadyExists
    );
    let worker = RegisterWorkerRequest {
        control_addr: "control".into(),
        data_addr: "data".into(),
        ..Default::default()
    };
    let too_small = DiskInfo {
        capacity_bytes: 4 << 20,
        ..Default::default()
    };
    assert_eq!(
        c.register_worker(RegisterWorkerRequest {
            disks: vec![too_small],
            ..worker.clone()
        })
        .await
        .unwrap_err()
        .code(),
        tonic::Code::InvalidArgument
    );
    let worker = RegisterWorkerRequest {
        disks: vec![DiskInfo {
            capacity_bytes: 32 << 20,
            ..Default::default()
        }],
        ..worker
    };
    let id = c
        .register_worker(worker.clone())
        .await
        .unwrap()
        .into_inner()
        .worker_id;
    assert_eq!(
        m.create_mount(CreateMountRequest {
            block_size: 64 << 20,
            ..create("too-large")
        })
        .await
        .unwrap_err()
        .code(),
        tonic::Code::InvalidArgument
    );
    let restart = c
        .register_worker(worker.clone())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(restart.worker_id, id);
    let second = c
        .register_worker(RegisterWorkerRequest {
            worker_key: "rack-b".into(),
            ..worker
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(second.view.as_ref().unwrap().mounts.len(), 1);
    let moved = c
        .register_worker(RegisterWorkerRequest {
            worker_key: "rack-b".into(),
            data_addr: "moved".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(second.worker_id, moved.worker_id);
    assert_eq!(
        moved.view.unwrap().slot_table,
        second.view.unwrap().slot_table
    );
    let rotated = m
        .update_mount_credentials(UpdateMountCredentialsRequest {
            mount_id: 1,
            credentials: Some(UfsCredentials {
                kind: Some(ufs_credentials::Kind::Reference("vault-secret".into())),
            }),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(rotated.mount_rev, 2);
    let beat = HeartbeatRequest {
        worker_id: id,
        ..Default::default()
    };
    let v = c.heartbeat(beat.clone()).await.unwrap().into_inner();
    assert_eq!(v.mounts[0].mount_rev, rotated.mount_rev);
    assert!(v.mounts[0].credentials.is_some());
    let table = v.slot_table.unwrap();
    assert!(table.entries.iter().any(|e| e.primary == second.worker_id));
    let v = c
        .heartbeat(HeartbeatRequest {
            known_slot_table_version: table.version,
            known_mount_table_rev: 2,
            ..beat.clone()
        })
        .await
        .unwrap()
        .into_inner();
    assert!(v.slot_table.is_none() && v.mounts.is_empty());
    let topology = c
        .get_topology(GetTopologyRequest {})
        .await
        .unwrap()
        .into_inner();
    assert!(!format!("{topology:?}").contains("vault-secret"));
    assert_eq!(topology.meta_routes[0].inode_id_end, u64::MAX);
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let v = c.heartbeat(beat.clone()).await.unwrap().into_inner();
            if v.workers.len() == 1 {
                assert_eq!(v.slot_table.unwrap(), table);
                break;
            }
        }
    })
    .await
    .unwrap();
    let members = c
        .list_workers(ListWorkersRequest {})
        .await
        .unwrap()
        .into_inner()
        .workers;
    assert!(
        members
            .iter()
            .any(|w| w.worker_key == "rack-b" && !w.online)
    );
    let recovered = c
        .heartbeat(HeartbeatRequest {
            worker_id: second.worker_id,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(recovered.slot_table.unwrap(), table);
    assert!(
        recovered
            .workers
            .iter()
            .any(|w| w.worker_id == second.worker_id)
    );
    c.remove_worker(RemoveWorkerRequest {
        worker_id: second.worker_id,
    })
    .await
    .unwrap();
    assert_eq!(
        c.heartbeat(HeartbeatRequest {
            worker_id: second.worker_id,
            ..Default::default()
        })
        .await
        .unwrap_err()
        .code(),
        tonic::Code::NotFound
    );
    assert_eq!(
        c.get_topology(GetTopologyRequest {})
            .await
            .unwrap()
            .into_inner()
            .slot_table
            .unwrap()
            .version,
        table.version + 1
    );
    m.delete_mount(DeleteMountRequest { mount_id: 1 })
        .await
        .unwrap();
    assert_eq!(
        m.create_mount(create("two"))
            .await
            .unwrap()
            .into_inner()
            .mount_id,
        2
    );
    h.shutdown().await.unwrap();
    let h = start(cfg).await.unwrap();
    let mut m = MountServiceClient::connect(format!("http://{}", h.addr()))
        .await
        .unwrap();
    assert_eq!(
        m.list_mounts(ListMountsRequest {})
            .await
            .unwrap()
            .into_inner()
            .mounts[0]
            .name,
        "two"
    );
    h.shutdown().await.unwrap();
}
#[tokio::test]
async fn embedded_workers_follow_their_directory_across_restarts_and_resize() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(dir.path());
    cfg.worker_timeout_ms = 60_000;
    let mut previous = Vec::new();
    let mut table = None;
    for (round, count) in [1, 1, 3, 3, 1, 2].into_iter().enumerate() {
        let mut workers = vec![open_common::WorkerConfig::default(); count];
        let h = start_embedded(cfg.clone(), &mut workers).await.unwrap();
        let mut client = ClusterServiceClient::connect(format!("http://{}", h.addr()))
            .await
            .unwrap();
        let mut ids = Vec::new();
        for (i, worker) in workers.into_iter().enumerate() {
            let addr = format!("127.0.0.1:{}", 10000 + 10 * round + i);
            let response = client
                .register_worker(open_proto::rpc::internal_request(
                    RegisterWorkerRequest {
                        data_addr: addr.clone(),
                        worker_key: worker.worker_key,
                        ..Default::default()
                    },
                    &cfg.internal_token,
                ))
                .await
                .unwrap()
                .into_inner();
            let id = response.worker_id;
            let view = response.view.unwrap();
            assert!(
                view.workers
                    .iter()
                    .any(|w| w.worker_id == id && w.data_addr == addr)
            );
            ids.push(id);
        }
        let members = client
            .list_workers(ListWorkersRequest {})
            .await
            .unwrap()
            .into_inner()
            .workers;
        assert_eq!(members.len(), count);
        let kept = count.min(previous.len());
        assert_eq!(ids[..kept], previous[..kept]);
        let current = client
            .get_topology(GetTopologyRequest {})
            .await
            .unwrap()
            .into_inner()
            .slot_table
            .unwrap();
        assert!(
            current
                .entries
                .iter()
                .all(|slot| ids.contains(&slot.primary))
        );
        if count == previous.len() {
            assert_eq!(Some(&current), table.as_ref());
        }
        previous = ids;
        table = Some(current);
        h.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn snapshot_followed_by_wal_recovery() {
    use open_consensus::{StateStore, openraft::RaftSnapshotBuilder};
    let dir = tempfile::tempdir().unwrap();
    let cfg = config(dir.path());
    let sm = StateStore::<state::MasterApp>::open(dir.path(), Default::default()).unwrap();
    let (node, task) = raft::start(&cfg.raft, dir.path(), sm.clone())
        .await
        .unwrap();
    let cmd = |id| {
        bincode::serialize(&state::Command::Register(
            format!("worker-{id}"),
            state::Worker {
                control: String::new(),
                data: String::new(),
                disks: vec![],
                status: vec![],
                seen: 0,
            },
            16,
            1,
        ))
        .unwrap()
    };
    node.client_write(cmd(1).into()).await.unwrap();
    sm.clone().build_snapshot().await.unwrap();
    node.client_write(cmd(2).into()).await.unwrap();
    task.abort();
    node.shutdown().await.unwrap();
    let sm = StateStore::<state::MasterApp>::open(dir.path(), Default::default()).unwrap();
    assert_eq!(sm.inspect(|_, s| s.workers.len()), 1);
    let (node, task) = raft::start(&cfg.raft, dir.path(), sm.clone())
        .await
        .unwrap();
    node.ensure_linearizable(open_consensus::openraft::raft::ReadPolicy::ReadIndex)
        .await
        .unwrap();
    assert_eq!(sm.inspect(|_, s| s.workers.len()), 2);
    task.abort();
    node.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn three_tcp_voters_replicate_membership_changes() {
    use open_consensus::StateStore;
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(dir.path()).raft;
    let mut listeners = Vec::new();
    for id in 1..=3 {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        cfg.peers.insert(id, listener.local_addr().unwrap());
        listeners.push(listener);
    }
    drop(listeners);
    let mut nodes = Vec::new();
    for id in 1..=3 {
        cfg.node_id = id;
        let path = dir.path().join(id.to_string());
        let sm = StateStore::<state::MasterApp>::open(&path, Default::default()).unwrap();
        let (n, t) = raft::start(&cfg, &path, sm.clone()).await.unwrap();
        nodes.push((n, t, sm));
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some((leader, _, _)) = nodes
                .iter()
                .find(|(n, _, _)| n.metrics().borrow_watched().state.is_leader())
            {
                let cmd = state::Command::Register(
                    "worker-a".into(),
                    state::Worker {
                        data: "data".into(),
                        control: "control".into(),
                        disks: vec![],
                        status: vec![],
                        seen: 0,
                    },
                    16,
                    1,
                );
                if leader
                    .client_write(bincode::serialize(&cmd).unwrap().into())
                    .await
                    .is_ok()
                {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        while !nodes.iter().all(|(_, _, sm)| {
            sm.inspect(|_, s| {
                s.placement.keys.get("worker-a") == Some(&1) && s.workers.contains_key(&1)
            })
        }) {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    for (n, t, _) in nodes {
        t.abort();
        n.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn import_paths_are_checked_before_a_job_id_is_allocated() {
    use job_service_client::JobServiceClient;
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(dir.path());
    cfg.metastore_addrs.clear(); // Submission must not call MetaStore or UFS.
    let h = start(cfg).await.unwrap();
    let url = format!("http://{}", h.addr());
    let mut jobs = JobServiceClient::connect(url.clone()).await.unwrap();
    let mut mounts = MountServiceClient::connect(url).await.unwrap();
    mounts.create_mount(create("ds2")).await.unwrap();
    let ds = mounts
        .create_mount(create("ds"))
        .await
        .unwrap()
        .into_inner();
    let import = |path: &str| SubmitJobRequest {
        kind: JobKind::Import.into(),
        target_path: path.into(),
        recursive: true,
        ..Default::default()
    };
    for path in [
        "",
        "/",
        "ds/train",
        "s3://ds/train",
        "/ds//train",
        "/ds/../ds2",
        "/./ds",
        "/ds/a\0b",
    ] {
        assert_eq!(
            jobs.submit_job(import(path)).await.unwrap_err().code(),
            tonic::Code::InvalidArgument,
            "{path}"
        );
    }
    for path in ["/unknown", "/ds-other/train", "/d", "/DS/train"] {
        let error = jobs.submit_job(import(path)).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::NotFound);
        assert!(error.message().contains("no mount registered"));
    }
    let mut ambiguous = import("/ds/train");
    ambiguous.mount_id = ds.mount_id;
    assert_eq!(
        jobs.submit_job(ambiguous).await.unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    for (index, path) in ["/ds", "/ds/", "/ds/not-yet-listed/"].iter().enumerate() {
        let job = jobs.submit_job(import(path)).await.unwrap().into_inner();
        assert_eq!(job.job_id, index as u64 + 1);
        assert_eq!(job.mount_id, ds.mount_id);
        assert_eq!(job.target_path, *path);
        jobs.cancel_job(CancelJobRequest { job_id: job.job_id })
            .await
            .unwrap();
    }
    mounts
        .delete_mount(DeleteMountRequest {
            mount_id: ds.mount_id,
        })
        .await
        .unwrap();
    assert_eq!(
        jobs.submit_job(import("/ds/train"))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::NotFound
    );
    h.shutdown().await.unwrap();
}

#[tokio::test]
async fn job_rpc_and_wal_recovery() {
    use job_service_client::JobServiceClient;
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(dir.path());
    cfg.metastore_addrs.clear();
    let h = start(cfg.clone()).await.unwrap();
    let url = format!("http://{}", h.addr());
    let mut jobs = JobServiceClient::connect(url.clone()).await.unwrap();
    MountServiceClient::connect(url)
        .await
        .unwrap()
        .create_mount(create("ds"))
        .await
        .unwrap();
    let j = jobs
        .submit_job(SubmitJobRequest {
            mount_id: 1,
            kind: JobKind::Free.into(),
            target_path: "images".into(),
            recursive: true,
            bandwidth_limit: 4096,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(j.state(), JobState::Pending);
    let status = GetJobStatusRequest { job_id: j.job_id };
    jobs.cancel_job(CancelJobRequest { job_id: j.job_id })
        .await
        .unwrap();
    let saved = jobs.get_job_status(status).await.unwrap().into_inner();
    assert_eq!(saved.state(), JobState::Cancelled);
    h.shutdown().await.unwrap();
    let h = start(cfg).await.unwrap();
    let mut jobs = JobServiceClient::connect(format!("http://{}", h.addr()))
        .await
        .unwrap();
    assert_eq!(
        jobs.get_job_status(status).await.unwrap().into_inner(),
        saved
    );
    h.shutdown().await.unwrap();
}

// The second listing page stays unavailable until the elected leader is shut down.
#[derive(Clone, Default)]
struct JobPeers {
    imports: std::sync::Arc<parking_lot::Mutex<Vec<String>>>,
    release: std::sync::Arc<std::sync::atomic::AtomicBool>,
    loaded: std::sync::Arc<parking_lot::Mutex<Vec<(u64, std::net::SocketAddr)>>>,
}
use open_proto::rpc::pb::{metastore::v1 as meta, worker::v1 as worker};
use tonic::{Request, Response, Status};
type TestRpc<T> = std::result::Result<Response<T>, Status>;
#[tonic::async_trait]
impl meta::meta_service_server::MetaService for JobPeers {
    async fn get_read_index(
        &self,
        _: Request<meta::GetReadIndexRequest>,
    ) -> std::result::Result<Response<meta::GetReadIndexResponse>, Status> {
        Err(Status::unimplemented("test peer"))
    }
    async fn stat_path(
        &self,
        _: Request<meta::StatPathRequest>,
    ) -> std::result::Result<Response<meta::InodeAttr>, Status> {
        Err(Status::unimplemented("unused by this job test"))
    }

    async fn lookup(&self, r: Request<meta::LookupRequest>) -> TestRpc<meta::InodeAttr> {
        assert_eq!(r.get_ref().name, "ds");
        Ok(Response::new(meta::InodeAttr {
            inode_id: 2,
            mount_id: 1,
            kind: meta::InodeType::Directory.into(),
            ..Default::default()
        }))
    }
    async fn read_dir(&self, r: Request<meta::ReadDirRequest>) -> TestRpc<meta::ReadDirResponse> {
        let first = r.get_ref().page_token.is_empty();
        if !first && !self.release.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(Status::unavailable("paused"));
        }
        assert!(r.get_ref().include_attrs);
        let entries = if first { 3..=3 } else { 4..=5 };
        Ok(Response::new(meta::ReadDirResponse {
            entries: entries
                .map(|inode_id| meta::DirEntry {
                    inode_id,
                    kind: meta::InodeType::File.into(),
                    attr: Some(meta::InodeAttr {
                        inode_id,
                        mount_id: 1,
                        mount_rev: 1,
                        kind: meta::InodeType::File.into(),
                        size: 1,
                        block_size: 1,
                        file_version: inode_id,
                        etag: format!("etag-{inode_id}"),
                        ..Default::default()
                    }),
                    ..Default::default()
                })
                .collect(),
            next_page_token: if first { "first".into() } else { String::new() },
        }))
    }
    async fn get_attr(&self, _: Request<meta::GetAttrRequest>) -> TestRpc<meta::InodeAttr> {
        unreachable!("job must use the attributes supplied with the directory page")
    }
    async fn import_page(
        &self,
        r: Request<meta::ImportPageRequest>,
    ) -> TestRpc<meta::ImportPageResponse> {
        open_proto::rpc::authorize_internal(
            &r,
            &open_common::config::InternalToken("test".into()),
        )?;
        let token = r.into_inner().page_token;
        self.imports.lock().push(token.clone());
        if token.is_empty() {
            Ok(Response::new(meta::ImportPageResponse {
                imported_files: 2,
                next_page_token: "next".into(),
                ..Default::default()
            }))
        } else if !self.release.load(std::sync::atomic::Ordering::SeqCst) {
            Err(Status::unavailable("lost page response"))
        } else {
            Ok(Response::new(meta::ImportPageResponse {
                imported_files: 1,
                completed_dirs: 1,
                ..Default::default()
            }))
        }
    }
    async fn import(&self, _: Request<meta::ImportRequest>) -> TestRpc<meta::ImportResponse> {
        unreachable!()
    }
    async fn refresh(&self, _: Request<meta::RefreshRequest>) -> TestRpc<meta::InodeAttr> {
        unreachable!()
    }
}
#[tonic::async_trait]
impl worker::worker_control_service_server::WorkerControlService for JobPeers {
    async fn submit_task(
        &self,
        r: Request<worker::SubmitTaskRequest>,
    ) -> TestRpc<worker::SubmitTaskResponse> {
        open_proto::rpc::authorize_internal(
            &r,
            &open_common::config::InternalToken("test".into()),
        )?;
        let block = &r.get_ref().blocks[0];
        assert_eq!(block.file_size, 1);
        assert_eq!(block.file_version, block.inode_id);
        assert_eq!(block.etag, format!("etag-{}", block.inode_id));
        self.loaded
            .lock()
            .push((block.inode_id, r.remote_addr().unwrap()));
        Ok(Response::new(worker::SubmitTaskResponse {}))
    }
    async fn cancel_job(
        &self,
        _: Request<worker::CancelJobRequest>,
    ) -> TestRpc<worker::CancelJobResponse> {
        unreachable!()
    }
    async fn get_worker_stats(
        &self,
        _: Request<worker::GetWorkerStatsRequest>,
    ) -> TestRpc<worker::WorkerStats> {
        unreachable!()
    }
}
#[tokio::test]
async fn import_retries_only_the_unacknowledged_page_on_a_replica() {
    use job_service_client::JobServiceClient;
    let first = JobPeers::default();
    let second = JobPeers::default();
    second
        .release
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let mut addresses = Vec::new();
    let mut servers = Vec::new();
    for peer in [&first, &second] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        addresses.push(listener.local_addr().unwrap().to_string());
        servers.push(tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(meta::meta_service_server::MetaServiceServer::new(
                    peer.clone(),
                ))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        ));
    }
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(dir.path());
    cfg.metastore_addrs = vec![addresses.join(",")];
    let h = start(cfg).await.unwrap();
    let url = format!("http://{}", h.addr());
    MountServiceClient::connect(url.clone())
        .await
        .unwrap()
        .create_mount(create("ds"))
        .await
        .unwrap();
    let mut jobs = JobServiceClient::connect(url).await.unwrap();
    let job = jobs
        .submit_job(SubmitJobRequest {
            kind: JobKind::Import.into(),
            target_path: "/ds/train".into(),
            recursive: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    let query = GetJobStatusRequest { job_id: job.job_id };
    let progress = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let info = jobs.get_job_status(query).await.unwrap().into_inner();
            assert_ne!(info.state(), JobState::Failed, "{}", info.error);
            if info.state() == JobState::Succeeded {
                break info.progress.unwrap();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!((progress.imported_files, progress.completed_dirs), (3, 1));
    assert_eq!(*first.imports.lock(), ["", "next"]);
    assert_eq!(*second.imports.lock(), ["next"]);
    h.shutdown().await.unwrap();
    for server in servers {
        server.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn elected_successor_finishes_checkpointed_job() {
    tokio::time::timeout(Duration::from_secs(20), async {
        use job_service_client::JobServiceClient;
        let peers = JobPeers::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let server = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(meta::meta_service_server::MetaServiceServer::new(
                    peers.clone(),
                ))
                .add_service(
                    worker::worker_control_service_server::WorkerControlServiceServer::new(
                        peers.clone(),
                    ),
                )
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config(dir.path());
        cfg.http_addr = Some("127.0.0.1:0".parse().unwrap());
        cfg.worker_timeout_ms = 60_000;
        // The first address in the root shard is unreachable throughout.
        let unused = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        cfg.metastore_addrs = vec![
            format!("{unused}, {addr}"),
            "meta-2, meta-2b,meta-2c".into(),
            "meta-3".into(),
            "meta-4".into(),
        ];
        let sockets: Vec<_> = (0..3)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        for (idx, s) in sockets.iter().enumerate() {
            cfg.raft
                .peers
                .insert(idx as u64 + 1, s.local_addr().unwrap());
        }
        drop(sockets);
        let mut masters = vec![];
        for id in 1..=3 {
            cfg.raft.node_id = id;
            cfg.data_dir = dir.path().join(id.to_string());
            masters.push(start(cfg.clone()).await.unwrap());
        }
        let leader = loop {
            let mut found = None;
            for (idx, h) in masters.iter().enumerate() {
                let mut mounts = MountServiceClient::connect(format!("http://{}", h.addr()))
                    .await
                    .unwrap();
                if mounts.list_mounts(ListMountsRequest {}).await.is_ok() {
                    mounts.create_mount(create("ds")).await.unwrap();
                    found = Some(idx);
                    break;
                }
            }
            if let Some(idx) = found {
                break idx;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        };
        let url = format!("http://{}", masters[leader].addr());
        ClusterServiceClient::connect(url.clone())
            .await
            .unwrap()
            .register_worker(open_proto::rpc::internal_request(
                RegisterWorkerRequest {
                    control_addr: addr,
                    data_addr: "peer".into(),
                    ..Default::default()
                },
                &cfg.internal_token,
            ))
            .await
            .unwrap();
        let mut cluster = ClusterServiceClient::connect(url.clone()).await.unwrap();
        let topology = cluster
            .get_topology(GetTopologyRequest {})
            .await
            .unwrap()
            .into_inner();
        let routes = &topology.meta_routes;
        assert_eq!(routes.len(), cfg.metastore_addrs.len());
        let mut covered = 0u128;
        for (route, address) in routes.iter().zip(&cfg.metastore_addrs) {
            let replicas: Vec<_> = address.split(',').map(str::trim).collect();
            assert_eq!(route.replicas, replicas);
            assert_eq!(u128::from(route.inode_id_start), covered + 1);
            let width = u128::from(route.inode_id_end) - covered;
            assert!(width.abs_diff(u128::from(u64::MAX) / routes.len() as u128) <= 1);
            covered += width;
        }
        assert_eq!(covered, u128::from(u64::MAX));
        let mounts = MountServiceClient::connect(url.clone())
            .await
            .unwrap()
            .list_mounts(ListMountsRequest {})
            .await
            .unwrap()
            .into_inner();
        let mut jobs = JobServiceClient::connect(url).await.unwrap();
        let j = jobs
            .submit_job(SubmitJobRequest {
                kind: JobKind::Load.into(),
                mount_id: 1,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        let query = GetJobStatusRequest { job_id: j.job_id };
        while jobs
            .get_job_status(query)
            .await
            .unwrap()
            .into_inner()
            .progress
            .unwrap()
            .done_blocks
            != 1
        {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let http_job = async |h: &MasterHandle| {
            reqwest::Client::builder()
                .no_proxy()
                .build()
                .unwrap()
                .get(format!(
                    "http://{}/api/v1/jobs/{}",
                    h.http_addr().unwrap(),
                    j.job_id
                ))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json::<serde_json::Value>()
                .await
                .unwrap()
        };
        let running = http_job(&masters[leader]).await;
        assert_eq!(running["state"], "RUNNING");
        assert_eq!(running["stats"]["completed_bytes"], 1);
        masters.swap_remove(leader).shutdown().await.unwrap();
        peers
            .release
            .store(true, std::sync::atomic::Ordering::SeqCst);
        'wait: loop {
            for h in &masters {
                let mut jobs = JobServiceClient::connect(format!("http://{}", h.addr()))
                    .await
                    .unwrap();
                if let Ok(status) = jobs.get_job_status(query).await {
                    let info = status.into_inner();
                    assert_ne!(info.state(), JobState::Failed, "{}", info.error);
                    if info.state() == JobState::Succeeded {
                        let done = http_job(h).await;
                        assert_eq!(done["state"], "SUCCEEDED");
                        assert_eq!(done["stats"]["completed_bytes"], 3);
                        let p = info.progress.unwrap();
                        assert_eq!((p.total_blocks, p.done_blocks, p.failed_blocks), (3, 3, 0));
                        let url = format!("http://{}", h.addr());
                        let after = ClusterServiceClient::connect(url.clone())
                            .await
                            .unwrap()
                            .get_topology(GetTopologyRequest {})
                            .await
                            .unwrap()
                            .into_inner();
                        assert_eq!(after.meta_routes, topology.meta_routes);
                        assert_eq!(after.slot_table, topology.slot_table);
                        assert_eq!(
                            MountServiceClient::connect(url)
                                .await
                                .unwrap()
                                .list_mounts(ListMountsRequest {})
                                .await
                                .unwrap()
                                .into_inner(),
                            mounts
                        );
                        break 'wait;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let mut loaded = peers.loaded.lock().clone();
        // Within the second page files can complete in either order.
        loaded[1..].sort_unstable_by_key(|&(id, _)| id);
        assert_eq!(
            loaded.iter().map(|&(id, _)| id).collect::<Vec<_>>(),
            [3, 4, 5]
        );
        assert_eq!(
            loaded[1].1, loaded[2].1,
            "second page must reuse one connection"
        );
        for h in masters {
            h.shutdown().await.unwrap();
        }
        server.abort();
    })
    .await
    .unwrap();
}

#[test]
fn restored_placement_indexes_only_active_jobs() {
    let mut app = state::MasterApp::default();
    app.placement.slots = Some(open_common::SlotTable::build(8, &[1, 2], 2).unwrap());
    for (id, state) in [
        (1, open_job::JobState::Running),
        (2, open_job::JobState::Cancelled),
        (3, open_job::JobState::Pending),
        (4, open_job::JobState::Succeeded),
    ] {
        app.placement.jobs.insert(
            id,
            state::StoredJob::new(
                open_job::JobRecord {
                    job_id: id,
                    kind: open_job::JobKind::Import,
                    mount_id: 1,
                    target_path: "/ds".into(),
                    recursive: true,
                    replicas: 0,
                    bandwidth_limit: 0,
                    state,
                    list_cursor: vec![],
                    progress: Default::default(),
                    error: String::new(),
                },
                "ds".into(),
                None,
            ),
        );
    }
    let snapshot = bincode::serialize(&app).unwrap();
    let restored: state::MasterApp = bincode::deserialize(&snapshot).unwrap();
    assert_eq!(restored.placement.slots, app.placement.slots);
    assert_eq!(restored.placement.active_ids, [1, 3].into());
    assert_eq!(bincode::serialize(&restored).unwrap(), snapshot);
}
