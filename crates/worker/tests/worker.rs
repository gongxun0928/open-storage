use open_common::{DiskConfig, WorkerConfig};
use open_proto::{
    frame::*,
    rpc::pb::{
        master::v1::{
            cluster_service_server::{ClusterService, ClusterServiceServer},
            *,
        },
        worker::v1::{
            BlockMeta, GetWorkerStatsRequest,
            worker_control_service_client::WorkerControlServiceClient,
        },
    },
};
use open_ufs::MockUfs;
use parking_lot::Mutex;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status};

#[derive(Default, Clone)]
struct Master(
    Arc<Mutex<ClusterView>>,
    Arc<Mutex<std::collections::HashMap<u64, u64>>>,
);
#[tonic::async_trait]
impl ClusterService for Master {
    async fn register_worker(
        &self,
        r: Request<RegisterWorkerRequest>,
    ) -> Result<Response<RegisterWorkerResponse>, Status> {
        assert!(!r.get_ref().data_addr.ends_with(":0"));
        assert_eq!(r.get_ref().disks.len(), 1);
        let mut view = self.0.lock();
        let id = 7 + view.workers.len() as u64;
        let request = r.into_inner();
        view.workers.push(WorkerInfo {
            worker_id: id,
            data_addr: request.data_addr,
            control_addr: request.control_addr,
        });
        Ok(Response::new(RegisterWorkerResponse {
            worker_id: id,
            view: Some(view.clone()),
        }))
    }
    async fn heartbeat(
        &self,
        r: Request<HeartbeatRequest>,
    ) -> Result<Response<ClusterView>, Status> {
        self.1
            .lock()
            .insert(r.get_ref().worker_id, r.get_ref().known_slot_table_version);
        let mut view = self.0.lock().clone();
        if r.get_ref().known_mount_table_rev == view.mount_table_rev {
            view.mounts.clear();
        }
        Ok(Response::new(view))
    }
    async fn list_workers(
        &self,
        _: Request<open_proto::rpc::pb::master::v1::ListWorkersRequest>,
    ) -> Result<Response<open_proto::rpc::pb::master::v1::ListWorkersResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn remove_worker(
        &self,
        _: Request<open_proto::rpc::pb::master::v1::RemoveWorkerRequest>,
    ) -> Result<Response<open_proto::rpc::pb::master::v1::RemoveWorkerResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
    async fn get_topology(
        &self,
        _: Request<GetTopologyRequest>,
    ) -> Result<Response<GetTopologyResponse>, Status> {
        Err(Status::unimplemented("unused"))
    }
}
async fn read(
    tcp: &mut TcpStream,
    req: &ReadBlockReq,
    flags: u8,
) -> Result<bytes::Bytes, FrameStatus> {
    Frame {
        request_id: 13,
        flags: flags | FLAG_CRC32,
        payload: Payload::ReadBlockReq(req.clone()),
    }
    .write_to(tcp)
    .await
    .unwrap();
    read_block(tcp, 13, req.length).await.unwrap()
}
#[tokio::test]
async fn tcp_reads_and_mount_rotation() {
    let dir = tempfile::tempdir().unwrap();
    let master = Master::default();
    let view = master.0.clone();
    *view.lock() = ClusterView {
        mount_table_rev: 1,
        mounts: vec![MountInfo {
            mount_id: 3,
            mount_rev: 1,
            ..Default::default()
        }],
        ..Default::default()
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(ClusterServiceServer::new(master))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let config = WorkerConfig {
        internal_token: Default::default(),
        read_timeout_ms: 30_000,
        cache_block_size: open_common::DEFAULT_BLOCK_SIZE,
        worker_key: String::new(),
        data_addr: "127.0.0.1:0".parse().unwrap(),
        control_addr: "127.0.0.1:0".parse().unwrap(),
        master_addr: format!("http://{addr}"),
        heartbeat_interval_ms: 10,
        disks: vec![DiskConfig {
            path: dir.path().into(),
            capacity_bytes: 32 << 20,
        }],
    };
    let store = Arc::new(MockUfs::new());
    let creates = Arc::new(AtomicUsize::new(0));
    let factory = {
        let store = store.clone();
        let creates = creates.clone();
        Arc::new(move |_: &MountInfo| {
            creates.fetch_add(1, Ordering::Relaxed);
            Ok(store.clone() as Arc<dyn open_ufs::ObjectStore>)
        })
    };
    let worker = open_worker::start_with_ufs_factory(config, factory)
        .await
        .unwrap();
    let mut tcp = TcpStream::connect(worker.data_addr()).await.unwrap();
    Frame {
        request_id: 5,
        flags: 0,
        payload: Payload::Ping,
    }
    .write_to(&mut tcp)
    .await
    .unwrap();
    assert_eq!(
        Frame::read_from(&mut tcp).await.unwrap().payload,
        Payload::Pong
    );
    let mut req = ReadBlockReq {
        block: BlockMeta {
            file_size: 65537,
            mount_id: 3,
            mount_rev: 1,
            inode_id: 42,
            file_version: 1,
            block_idx: 0,
            block_size: 65536,
            ufs_rel_path: "a".into(),
            etag: store.put("a", vec![8; 65537]),
        },
        timeout_ms: 0,
        offset_in_block: 1,
        length: 3,
        ..Default::default()
    };
    assert_eq!(
        read(&mut tcp, &req, FLAG_LOCAL_ONLY).await,
        Err(FrameStatus::Miss)
    );
    assert_eq!(creates.load(Ordering::Relaxed), 0);
    assert_eq!(read(&mut tcp, &req, 0).await.unwrap(), &[8; 3][..]);
    assert_eq!(
        read(&mut tcp, &req, FLAG_LOCAL_ONLY).await.unwrap(),
        &[8; 3][..]
    );

    // A peer with a different binding cannot borrow this Worker's local bytes.
    let mut other = req.clone();
    other.expected_content_id = bytes::Bytes::from_static(&[1; 32]);
    assert_eq!(
        read(&mut tcp, &other, FLAG_LOCAL_ONLY).await,
        Err(FrameStatus::Miss)
    );
    // Even a shortened request with a valid ETag cannot seed the real tail.
    other = req.clone();
    other.block.file_size = 4;
    assert_eq!(
        read(&mut tcp, &other, FLAG_LOCAL_ONLY).await,
        Err(FrameStatus::Miss)
    );
    assert_eq!(read(&mut tcp, &other, 0).await.unwrap(), &[8; 3][..]);
    other = req.clone();
    other.offset_in_block = 65535;
    other.length = 1;
    assert_eq!(
        read(&mut tcp, &other, FLAG_LOCAL_ONLY).await.unwrap(),
        &[8][..]
    );

    let mut large = req.clone();
    large.block.inode_id += 1;
    large.block.ufs_rel_path = "large".into();
    large.offset_in_block = 0;
    large.length = MAX_PAYLOAD as u32 + 1;
    large.block.block_size = 8 << 20;
    large.block.file_size = u64::from(large.length);
    let mut payload = vec![42; MAX_PAYLOAD];
    payload.push(99);
    large.block.etag = store.put("large", payload.clone());
    assert_eq!(read(&mut tcp, &large, 0).await.unwrap(), payload);

    let new_tag = store.put("a", vec![9; 65537]);
    req.block.block_idx = 1;
    req.offset_in_block = 0;
    req.length = 1;
    assert_eq!(
        read(&mut tcp, &req, 0).await,
        Err(FrameStatus::StaleVersion)
    );
    req.block.etag = new_tag;
    req.block.file_version = 2;
    assert_eq!(read(&mut tcp, &req, 0).await.unwrap(), &[9][..]);
    req.length = 2;
    assert_eq!(read(&mut tcp, &req, 0).await, Err(FrameStatus::OutOfRange));
    req.length = 1;
    {
        let mut view = view.lock();
        view.mount_table_rev = 2;
        view.mounts[0].mount_rev = 2;
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        while read(&mut tcp, &req, FLAG_LOCAL_ONLY).await.is_ok() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        read(&mut tcp, &req, 0).await,
        Err(FrameStatus::InvalidMount)
    );
    req.block.mount_rev = 2;
    req.block.file_version = 3;
    assert_eq!(read(&mut tcp, &req, 0).await.unwrap(), &[9][..]);
    assert_eq!(creates.load(Ordering::Relaxed), 2);
    {
        let mut view = view.lock();
        view.mount_table_rev = 3;
        view.mounts.clear();
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if read(&mut tcp, &req, 0).await == Err(FrameStatus::InvalidMount) {
                break;
            }
        }
    })
    .await
    .unwrap();
    let mut client =
        WorkerControlServiceClient::connect(format!("http://{}", worker.control_addr()))
            .await
            .unwrap();
    let stats = client
        .get_worker_stats(GetWorkerStatsRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(stats.disks.len(), 1);
    worker.shutdown().await.unwrap();
    server.abort();
}

/// `GET path` on `addr`: the status line with its headers, and the body.
async fn http(addr: std::net::SocketAddr, path: &str) -> (String, String) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut tcp = TcpStream::connect(addr).await.unwrap();
    tcp.write_all(format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut raw = Vec::new();
    tcp.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8(raw).unwrap();
    let (head, body) = text.split_once("\r\n\r\n").unwrap();
    (head.to_owned(), body.to_owned())
}

/// The body of a scrape of the worker's metrics.
async fn scrape(server: &open_worker::MetricsServer) -> String {
    let (head, body) = http(server.addr(), "/metrics").await;
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    assert!(
        head.contains("Content-Type: text/plain; version=0.0.4"),
        "{head}"
    );
    body
}

/// The value of the sample `series` of a scrape, as `series` spells its
/// labels: `name` or `name{source="ufs"}`.
fn sample(text: &str, series: &str) -> u64 {
    text.lines()
        .find_map(|line| line.strip_prefix(series)?.strip_prefix(' '))
        .unwrap_or_else(|| panic!("no sample {series} in:\n{text}"))
        .parse()
        .unwrap()
}

#[tokio::test]
async fn metrics_endpoint_reports_what_the_worker_did() {
    let dir = tempfile::tempdir().unwrap();
    let master = Master::default();
    *master.0.lock() = ClusterView {
        mount_table_rev: 1,
        mounts: vec![MountInfo {
            mount_id: 3,
            mount_rev: 1,
            ..Default::default()
        }],
        ..Default::default()
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(ClusterServiceServer::new(master))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let ufs = Arc::new(MockUfs::new());
    let worker = open_worker::start_with_ufs_factory(
        WorkerConfig {
            internal_token: Default::default(),
            read_timeout_ms: 30_000,
            cache_block_size: open_common::DEFAULT_BLOCK_SIZE,
            worker_key: String::new(),
            data_addr: "127.0.0.1:0".parse().unwrap(),
            control_addr: "127.0.0.1:0".parse().unwrap(),
            master_addr: format!("http://{addr}"),
            heartbeat_interval_ms: 10,
            disks: vec![DiskConfig {
                path: dir.path().into(),
                capacity_bytes: 32 << 20,
            }],
        },
        {
            let ufs = ufs.clone();
            Arc::new(move |_| Ok(ufs.clone()))
        },
    )
    .await
    .unwrap();
    let metrics =
        open_worker::MetricsServer::start("127.0.0.1:0".parse().unwrap(), vec![worker.metrics()])
            .await
            .unwrap();

    let (head, body) = http(metrics.addr(), "/healthz").await;
    assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
    assert_eq!(body, "ok\n");
    assert!(
        http(metrics.addr(), "/nope")
            .await
            .0
            .starts_with("HTTP/1.1 404 Not Found\r\n")
    );

    let mut tcp = TcpStream::connect(worker.data_addr()).await.unwrap();
    let mut req = ReadBlockReq {
        block: BlockMeta {
            file_size: 65537,
            mount_id: 3,
            mount_rev: 1,
            inode_id: 42,
            file_version: 1,
            block_idx: 0,
            block_size: 65536,
            ufs_rel_path: "a".into(),
            etag: ufs.put("a", vec![8; 65537]),
        },
        timeout_ms: 0,
        offset_in_block: 0,
        length: 3,
        ..Default::default()
    };
    // A cold read fetches the whole block from UFS and writes it to the disk.
    assert_eq!(read(&mut tcp, &req, 0).await.unwrap(), &[8; 3][..]);
    let text = scrape(&metrics).await;
    assert_eq!(sample(&text, "open_store_cache_hits_total"), 0);
    assert_eq!(sample(&text, "open_store_cache_misses_total"), 1);
    assert_eq!(
        sample(&text, "open_store_fetch_bytes_total{source=\"ufs\"}"),
        65536
    );
    assert_eq!(
        sample(
            &text,
            "open_store_fetch_priority_bytes_total{source=\"ufs\",priority=\"p0\"}"
        ),
        65536
    );
    assert_eq!(
        sample(&text, "open_store_fetch_bytes_total{source=\"peer\"}"),
        0
    );
    assert_eq!(sample(&text, "open_store_cache_write_failed_total"), 0);
    assert_eq!(sample(&text, "open_store_worker_healthy_disks"), 1);
    assert_eq!(sample(&text, "open_store_worker_unhealthy_disks"), 0);
    assert_eq!(
        sample(&text, "open_store_worker_cache_capacity_bytes"),
        32 << 20
    );
    assert!(sample(&text, "open_store_worker_cache_allocated_bytes") > 0);
    assert_eq!(
        sample(&text, "open_store_worker_read_block_seconds_count"),
        1
    );
    assert_eq!(
        sample(
            &text,
            "open_store_fetch_source_seconds_count{source=\"ufs\"}"
        ),
        1
    );
    assert_eq!(
        sample(
            &text,
            "open_store_fetch_source_seconds_count{source=\"peer\"}"
        ),
        0
    );

    // A hot read comes from the disk: UFS is not asked again.
    assert_eq!(
        read(&mut tcp, &req, FLAG_LOCAL_ONLY).await.unwrap(),
        &[8; 3][..]
    );
    let text = scrape(&metrics).await;
    assert_eq!(sample(&text, "open_store_cache_hits_total"), 1);
    assert_eq!(
        sample(&text, "open_store_fetch_bytes_total{source=\"ufs\"}"),
        65536
    );

    // The object overwritten in UFS: the stale block is refused and counted.
    ufs.put("a", vec![9; 65537]);
    req.block.block_idx = 1;
    req.length = 1;
    assert_eq!(
        read(&mut tcp, &req, 0).await,
        Err(FrameStatus::StaleVersion)
    );
    assert_eq!(
        sample(&scrape(&metrics).await, "open_store_stale_version_total"),
        1
    );

    // A disk that went away is one on the next heartbeat, so on the next
    // scrape: the gauges follow the worker, not its startup.
    std::fs::rename(dir.path().join("disk.meta"), dir.path().join("away.meta")).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while sample(&scrape(&metrics).await, "open_store_worker_unhealthy_disks") == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let text = scrape(&metrics).await;
    assert_eq!(sample(&text, "open_store_worker_healthy_disks"), 0);
    assert_eq!(sample(&text, "open_store_worker_unhealthy_disks"), 1);
    assert_eq!(sample(&text, "open_store_worker_cache_capacity_bytes"), 0);
    assert_eq!(sample(&text, "open_store_worker_cache_allocated_bytes"), 0);
    worker.shutdown().await.unwrap();
    server.abort();
}

struct CountStore {
    ufs: MockUfs,
    gets: AtomicUsize,
    heads: AtomicUsize,
    gate: tokio::sync::Semaphore,
    active: AtomicUsize,
}
#[async_trait::async_trait]
impl open_ufs::ObjectStore for CountStore {
    async fn check_capabilities(&self) -> open_common::Result<()> {
        Ok(())
    }
    async fn list_prefix(
        &self,
        p: &str,
        t: Option<&str>,
    ) -> open_common::Result<open_ufs::ListPage> {
        self.ufs.list_prefix(p, t).await
    }
    async fn stat(&self, p: &str) -> open_common::Result<open_ufs::ObjectMeta> {
        self.heads.fetch_add(1, Ordering::SeqCst);
        self.ufs.stat(p).await
    }
    async fn range_read(
        &self,
        p: &str,
        off: u64,
        len: u64,
        tag: &str,
    ) -> open_common::Result<bytes::Bytes> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        if p != "healthy" {
            struct Active<'a>(&'a AtomicUsize);
            impl Drop for Active<'_> {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, Ordering::SeqCst);
                }
            }
            self.active.fetch_add(1, Ordering::SeqCst);
            let _active = Active(&self.active);
            self.gate.acquire().await.unwrap().forget();
        }
        self.ufs.range_read(p, off, len, tag).await
    }
}
#[tokio::test]
async fn tasks_migration_and_cancellation() {
    tokio::time::timeout(Duration::from_secs(15), run_tasks())
        .await
        .unwrap()
}
async fn run_tasks() {
    use open_proto::rpc::pb::worker::v1::{CancelJobRequest, SubmitTaskRequest};
    let master = Master::default();
    let view = master.0.clone();
    let versions = master.1.clone();
    *view.lock() = ClusterView {
        mount_table_rev: 1,
        mounts: vec![MountInfo {
            mount_id: 1,
            mount_rev: 1,
            ..Default::default()
        }],
        ..Default::default()
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(ClusterServiceServer::new(master))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let disk = tempfile::tempdir().unwrap();
    let store = Arc::new(CountStore {
        ufs: MockUfs::new(),
        active: 0.into(),
        gets: 0.into(),
        heads: 0.into(),
        gate: tokio::sync::Semaphore::new(3),
    });
    use open_proto::rpc::internal_request;
    let token = open_common::config::InternalToken("test-control".into());
    let start = |name: &str| {
        let store = store.clone();
        open_worker::start_with_ufs_factory(
            WorkerConfig {
                internal_token: token.clone(),
                read_timeout_ms: 30_000,
                cache_block_size: open_common::DEFAULT_BLOCK_SIZE,
                worker_key: String::new(),
                master_addr: format!("http://{addr}"),
                data_addr: "127.0.0.1:0".parse().unwrap(),
                control_addr: "127.0.0.1:0".parse().unwrap(),
                heartbeat_interval_ms: 10,
                disks: vec![DiskConfig {
                    path: disk.path().join(name),
                    capacity_bytes: 32 << 20,
                }],
            },
            Arc::new(move |_| Ok(store.clone())),
        )
    };
    let old = start("primary").await.unwrap();
    let mut a = WorkerControlServiceClient::connect(format!("http://{}", old.control_addr()))
        .await
        .unwrap();
    let mut object = vec![0u8; 2 << 20];
    object[..4].copy_from_slice(b"test");
    let mut req = ReadBlockReq {
        block: BlockMeta {
            file_size: 2 << 20,
            inode_id: 33,
            file_version: 1,
            mount_id: 1,
            mount_rev: 1,
            block_size: 2 << 20,
            etag: store.ufs.put("p", object),
            ufs_rel_path: "p".into(),
            ..Default::default()
        },
        length: 4,
        ..Default::default()
    };
    let block = req.block.clone();
    let task = |kind: JobKind| SubmitTaskRequest {
        job_id: 1,
        task_id: 2,
        kind: kind.into(),
        blocks: vec![block.clone()],
        source_peer_hint: String::new(),
    };
    assert_eq!(
        a.submit_task(task(JobKind::Load)).await.unwrap_err().code(),
        tonic::Code::Unauthenticated
    );
    a.submit_task(internal_request(task(JobKind::Load), &token))
        .await
        .unwrap();
    assert_eq!(store.heads.load(Ordering::SeqCst), 0);
    let mut old_tcp = TcpStream::connect(old.data_addr()).await.unwrap();
    assert_eq!(read(&mut old_tcp, &req, 0).await.unwrap(), "test");
    let new = start("secondary").await.unwrap();
    let mut b = WorkerControlServiceClient::connect(format!("http://{}", new.control_addr()))
        .await
        .unwrap();
    let mut replicate = task(JobKind::Replicate);
    replicate.source_peer_hint = old.data_addr().to_string();
    b.submit_task(internal_request(replicate, &token))
        .await
        .unwrap();
    let mut tcp = TcpStream::connect(new.data_addr()).await.unwrap();
    assert_eq!(read(&mut tcp, &req, FLAG_LOCAL_ONLY).await.unwrap(), "test");
    assert_eq!(store.gets.load(Ordering::SeqCst), 1);
    b.submit_task(internal_request(task(JobKind::Free), &token))
        .await
        .unwrap();
    assert_eq!(
        read(&mut tcp, &req, FLAG_LOCAL_ONLY).await,
        Err(FrameStatus::Miss)
    );

    view.lock().slot_table = Some(SlotTable {
        slot_count: 1,
        version: 2,
        full: true,
        entries: vec![SlotEntry {
            slot_id: 0,
            primary: 8,
            prev_primary: Some(7),
            ..Default::default()
        }],
    });
    // Wait until the new owner acknowledges the heartbeat version.
    while versions.lock().get(&8) != Some(&2) {
        tokio::task::yield_now().await;
    }
    assert_eq!(read(&mut tcp, &req, 0).await.unwrap(), "test");
    assert_eq!(store.gets.load(Ordering::SeqCst), 1);
    // Both blocks this worker holds came from the previous primary over the
    // data plane, the one of the replicate task and this one: 2 MiB each,
    // and nothing from UFS.
    let stats = new.metrics().snapshot();
    assert_eq!(stats.peer_fetch_bytes.load(Ordering::SeqCst), 4 << 20);
    assert_eq!(stats.peer_priority_bytes[0].load(Ordering::SeqCst), 2 << 20);
    assert_eq!(stats.peer_priority_bytes[2].load(Ordering::SeqCst), 2 << 20);
    assert_eq!(stats.ufs_fetch_bytes.load(Ordering::SeqCst), 0);
    assert_eq!(stats.cache_misses.load(Ordering::SeqCst), 2);
    // A previous primary still has the same block address, but the new
    // publication must miss that peer and issue its own conditional GET.
    let mut changed = req.clone();
    changed.block.etag = store.ufs.put("p", vec![7; 2 << 20]);
    store.gate.add_permits(1);
    assert_eq!(read(&mut tcp, &changed, 0).await.unwrap(), &[7; 4][..]);
    assert_eq!(store.gets.load(Ordering::SeqCst), 2);
    assert_eq!(
        read(&mut old_tcp, &changed, FLAG_LOCAL_ONLY).await,
        Err(FrameStatus::Miss)
    );
    assert_eq!(
        read(&mut old_tcp, &req, FLAG_LOCAL_ONLY).await.unwrap(),
        "test"
    );
    let mut free = task(JobKind::Free);
    free.blocks[0] = changed.block;
    b.submit_task(internal_request(free, &token)).await.unwrap();
    assert_eq!(read(&mut tcp, &req, FLAG_LOCAL_ONLY).await.unwrap(), "test");
    let mut original = vec![0u8; 2 << 20];
    original[..4].copy_from_slice(b"test");
    assert_eq!(store.ufs.put("p", original), req.block.etag);
    old.shutdown().await.unwrap();
    b.submit_task(internal_request(task(JobKind::Free), &token))
        .await
        .unwrap();
    assert_eq!(read(&mut tcp, &req, 0).await.unwrap(), "test");
    assert_eq!(store.gets.load(Ordering::SeqCst), 3);
    // Two more cold blocks: one can finish, the next must wait in UFS.
    let mut load = task(JobKind::Load);
    load.blocks[0].inode_id = 34;
    load.blocks.push(BlockMeta {
        inode_id: 35,
        ..block.clone()
    });
    let load = internal_request(load, &token);
    let mut runner = b.clone();
    let pending = tokio::spawn(async move { runner.submit_task(load).await });
    while store.gets.load(Ordering::SeqCst) < 5 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        b.get_worker_stats(GetWorkerStatsRequest {})
            .await
            .unwrap()
            .into_inner()
            .running_tasks,
        1
    );
    let cancel = CancelJobRequest { job_id: 1 };
    assert_eq!(
        b.cancel_job(cancel).await.unwrap_err().code(),
        tonic::Code::Unauthenticated
    );
    b.cancel_job(internal_request(cancel, &token))
        .await
        .unwrap();
    assert_eq!(
        pending.await.unwrap().unwrap_err().code(),
        tonic::Code::Cancelled
    );
    req.block.inode_id = 35;
    assert_eq!(
        read(&mut tcp, &req, FLAG_LOCAL_ONLY).await,
        Err(FrameStatus::Miss)
    );
    assert_eq!(
        b.get_worker_stats(GetWorkerStatsRequest {})
            .await
            .unwrap()
            .into_inner()
            .running_tasks,
        0
    );
    // A short tail must use the version-pinned length, even without a HEAD.
    let before = store.heads.load(Ordering::SeqCst);
    let mut tail = task(JobKind::Load);
    let mut bytes = vec![0; 2 << 20];
    bytes.extend_from_slice(b"tail");
    let tag = store.ufs.put("healthy", bytes);
    tail.blocks[0] = BlockMeta {
        inode_id: 36,
        block_idx: 1,
        file_size: (2 << 20) + 4,
        ufs_rel_path: "healthy".into(),
        etag: tag.clone(),
        ..block.clone()
    };
    b.submit_task(internal_request(tail.clone(), &token))
        .await
        .unwrap();
    req.block.inode_id = 36;
    req.block.block_idx = 1;
    req.block.ufs_rel_path = "healthy".into();
    req.block.etag = tag;
    req.block.file_size = tail.blocks[0].file_size;
    assert_eq!(read(&mut tcp, &req, FLAG_LOCAL_ONLY).await.unwrap(), "tail");
    tail.blocks[0].file_size = 2 << 20;
    assert_eq!(
        b.submit_task(internal_request(tail.clone(), &token))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );

    // The source has changed since listing. Even a same-size replacement
    // must fail the conditional GET and leave the stale cache key absent.
    tail.blocks[0].file_size += 4;
    tail.blocks[0].inode_id = 37;
    req.block.inode_id = 37;
    store.ufs.put("healthy", vec![1; (2 << 20) + 4]);
    let gets = store.gets.load(Ordering::SeqCst);
    assert_eq!(
        b.submit_task(internal_request(tail, &token))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(store.gets.load(Ordering::SeqCst), gets + 1);
    assert_eq!(
        read(&mut tcp, &req, FLAG_LOCAL_ONLY).await,
        Err(FrameStatus::Miss)
    );
    assert_eq!(store.heads.load(Ordering::SeqCst), before);
    new.shutdown().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn closed_connections_release_foreground_slots_and_half_close_preserves_response() {
    use tokio::io::AsyncWriteExt;
    let master = Master::default();
    *master.0.lock() = ClusterView {
        mount_table_rev: 1,
        mounts: vec![MountInfo {
            mount_id: 1,
            mount_rev: 1,
            ..Default::default()
        }],
        ..Default::default()
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let master_addr = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(ClusterServiceServer::new(master))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let disk = tempfile::tempdir().unwrap();
    let store = Arc::new(CountStore {
        ufs: MockUfs::new(),
        gets: 0.into(),
        heads: 0.into(),
        active: 0.into(),
        gate: tokio::sync::Semaphore::new(0),
    });
    let config = WorkerConfig {
        master_addr,
        data_addr: "127.0.0.1:0".parse().unwrap(),
        control_addr: "127.0.0.1:0".parse().unwrap(),
        disks: vec![DiskConfig {
            path: disk.path().into(),
            capacity_bytes: 32 << 20,
        }],
        ..Default::default()
    };
    let worker = open_worker::start_with_ufs_factory(config, {
        let store = store.clone();
        Arc::new(move |_| Ok(store.clone()))
    })
    .await
    .unwrap();
    let addr = worker.data_addr();
    let start = |req, flags| async move {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        Frame {
            request_id: 1,
            flags,
            payload: Payload::ReadBlockReq(req),
        }
        .write_to(&mut stream)
        .await
        .unwrap();
        stream
    };
    let wait_active = |n| {
        let store = &store;
        async move {
            tokio::time::timeout(Duration::from_secs(3), async {
                while store.active.load(Ordering::SeqCst) != n {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }
    };
    let slow = ReadBlockReq {
        block: BlockMeta {
            file_size: 4,
            mount_id: 1,
            mount_rev: 1,
            file_version: 1,
            block_size: 65536,
            ufs_rel_path: "slow".into(),
            etag: store.ufs.put("slow", b"slow"),
            ..Default::default()
        },
        length: 4,
        ..Default::default()
    };
    let mut clients = vec![];
    for inode_id in 1..=64 {
        clients.push(
            start(
                ReadBlockReq {
                    block: BlockMeta {
                        inode_id,
                        ..slow.block.clone()
                    },
                    ..slow.clone()
                },
                FLAG_CANCEL_ON_EOF,
            )
            .await,
        );
    }
    wait_active(64).await;
    drop(clients);
    wait_active(0).await;
    let healthy = ReadBlockReq {
        block: BlockMeta {
            inode_id: 65,
            ufs_rel_path: "healthy".into(),
            etag: store.ufs.put("healthy", b"good"),
            ..slow.block.clone()
        },
        ..slow.clone()
    };
    let mut stream = start(healthy, FLAG_CANCEL_ON_EOF).await;
    assert_eq!(
        read_block(&mut stream, 1, 4).await.unwrap().unwrap(),
        "good"
    );

    let mut timed = start(
        ReadBlockReq {
            block: BlockMeta {
                inode_id: 66,
                ..slow.block.clone()
            },
            timeout_ms: 100,
            ..slow.clone()
        },
        0,
    )
    .await;
    wait_active(1).await;
    assert_eq!(
        read_block(&mut timed, 1, 4).await.unwrap(),
        Err(FrameStatus::Cancelled)
    );
    wait_active(0).await;

    // Legacy clients may pipeline and half-close while the first read is suspended.
    let mut half = start(
        ReadBlockReq {
            block: BlockMeta {
                inode_id: 67,
                ..slow.block.clone()
            },
            ..slow.clone()
        },
        0,
    )
    .await;
    Frame {
        request_id: 2,
        flags: 0,
        payload: Payload::Ping,
    }
    .write_to(&mut half)
    .await
    .unwrap();
    half.shutdown().await.unwrap();
    wait_active(1).await;
    let calls = store.gets.load(Ordering::SeqCst);
    let mut second = start(
        ReadBlockReq {
            block: BlockMeta {
                inode_id: 67,
                ..slow.block.clone()
            },
            timeout_ms: 100,
            ..slow
        },
        FLAG_CANCEL_ON_EOF,
    )
    .await;
    assert_eq!(
        read_block(&mut second, 1, 4).await.unwrap(),
        Err(FrameStatus::Cancelled)
    );
    assert_eq!(store.active.load(Ordering::SeqCst), 1);
    assert_eq!(store.gets.load(Ordering::SeqCst), calls);
    store.gate.add_permits(1);
    assert_eq!(read_block(&mut half, 1, 4).await.unwrap().unwrap(), "slow");
    assert_eq!(
        Frame::read_from(&mut half).await.unwrap().payload,
        Payload::Pong
    );
    worker.shutdown().await.unwrap();
    server.abort();
}
