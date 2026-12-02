use open_common::{DiskConfig, WorkerConfig};
use open_proto::{
    frame::*,
    rpc::pb::{
        master::v1::{
            cluster_service_server::{ClusterService, ClusterServiceServer},
            *,
        },
        worker::v1::{
            GetWorkerStatsRequest, worker_control_service_client::WorkerControlServiceClient,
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
        mount_id: 3,
        mount_rev: 1,
        inode_id: 42,
        file_version: 1,
        block_idx: 0,
        block_size: 65536,
        offset_in_block: 1,
        length: 3,
        ufs_rel_path: "a".into(),
        etag: store.put("a", vec![8; 65537]),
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
    let mut large = req.clone();
    large.inode_id += 1;
    large.ufs_rel_path = "large".into();
    large.offset_in_block = 0;
    large.length = MAX_PAYLOAD as u32 + 1;
    large.block_size = 8 << 20;
    let mut payload = vec![42; MAX_PAYLOAD];
    payload.push(99);
    large.etag = store.put("large", payload.clone());
    assert_eq!(read(&mut tcp, &large, 0).await.unwrap(), payload);

    let new_tag = store.put("a", vec![9; 65537]);
    req.block_idx = 1;
    req.offset_in_block = 0;
    req.length = 1;
    assert_eq!(
        read(&mut tcp, &req, 0).await,
        Err(FrameStatus::StaleVersion)
    );
    req.etag = new_tag;
    req.file_version = 2;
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
    req.mount_rev = 2;
    req.file_version = 3;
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

struct CountStore {
    ufs: MockUfs,
    gets: AtomicUsize,
    gate: tokio::sync::Semaphore,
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
        self.gate.acquire().await.unwrap().forget();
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
    use open_proto::rpc::pb::worker::v1::{BlockMeta, CancelJobRequest, SubmitTaskRequest};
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
        gets: 0.into(),
        gate: tokio::sync::Semaphore::new(3),
    });
    let start = |name: &str| {
        let store = store.clone();
        open_worker::start_with_ufs_factory(
            WorkerConfig {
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
    let mut req = ReadBlockReq {
        inode_id: 33,
        file_version: 1,
        mount_id: 1,
        mount_rev: 1,
        block_size: 65536,
        length: 4,
        etag: store.ufs.put("p", b"test".to_vec()),
        ufs_rel_path: "p".into(),
        ..Default::default()
    };
    let block = BlockMeta {
        mount_id: 1,
        mount_rev: 1,
        inode_id: 33,
        file_version: 1,
        block_size: 65536,
        etag: req.etag.clone(),
        ufs_rel_path: "p".into(),
        ..Default::default()
    };
    let task = |kind: JobKind| SubmitTaskRequest {
        job_id: 1,
        task_id: 2,
        kind: kind.into(),
        blocks: vec![block.clone()],
        source_peer_hint: String::new(),
    };
    a.submit_task(task(JobKind::Load)).await.unwrap();
    let mut old_tcp = TcpStream::connect(old.data_addr()).await.unwrap();
    assert_eq!(read(&mut old_tcp, &req, 0).await.unwrap(), "test");
    let new = start("secondary").await.unwrap();
    let mut b = WorkerControlServiceClient::connect(format!("http://{}", new.control_addr()))
        .await
        .unwrap();
    let mut replicate = task(JobKind::Replicate);
    replicate.source_peer_hint = old.data_addr().to_string();
    b.submit_task(replicate).await.unwrap();
    let mut tcp = TcpStream::connect(new.data_addr()).await.unwrap();
    assert_eq!(read(&mut tcp, &req, FLAG_LOCAL_ONLY).await.unwrap(), "test");
    assert_eq!(store.gets.load(Ordering::SeqCst), 1);
    b.submit_task(task(JobKind::Free)).await.unwrap();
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
    old.shutdown().await.unwrap();
    b.submit_task(task(JobKind::Free)).await.unwrap();
    assert_eq!(read(&mut tcp, &req, 0).await.unwrap(), "test");
    assert_eq!(store.gets.load(Ordering::SeqCst), 2);
    // Two more cold blocks: one can finish, the next must wait in UFS.
    let mut load = task(JobKind::Load);
    load.blocks[0].inode_id = 34;
    load.blocks.push(BlockMeta {
        inode_id: 35,
        ..block
    });
    let mut runner = b.clone();
    let pending = tokio::spawn(async move { runner.submit_task(load).await });
    while store.gets.load(Ordering::SeqCst) < 4 {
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
    b.cancel_job(CancelJobRequest { job_id: 1 }).await.unwrap();
    assert_eq!(
        pending.await.unwrap().unwrap_err().code(),
        tonic::Code::Cancelled
    );
    req.inode_id = 35;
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
    new.shutdown().await.unwrap();
    server.abort();
}
