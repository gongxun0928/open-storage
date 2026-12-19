//! Three live Raft voters. Stop just the lagging voter's Raft listener,
//! leaving gRPC and the read-index path intact. Supply the leader's finished
//! snapshot through OpenRaft to control the installation point.
use super::*;
use open_consensus::RaftNode;
use open_consensus::openraft::{async_runtime::watch::WatchReceiver, raft::ReadPolicy};
use std::sync::{
    OnceLock,
    atomic::{AtomicUsize, Ordering::SeqCst},
};
use std::time::Instant;
use tokio::sync::Semaphore;

pub(crate) type Hook = Arc<OnceLock<Probe>>;
pub(crate) struct Probe {
    parked: Semaphore,
    gates: [Semaphore; 2],
    next: AtomicUsize,
    released: AtomicUsize,
}
impl Probe {
    fn new() -> Self {
        Self {
            parked: Semaphore::new(0),
            gates: [Semaphore::new(0), Semaphore::new(0)],
            next: 0.into(),
            released: 0.into(),
        }
    }
    pub async fn hold(&self, stage: usize) {
        if self.released.load(SeqCst) == 2 {
            return;
        }
        self.parked.add_permits(1);
        self.gates[stage].acquire().await.unwrap().forget();
    }
    pub fn between_batches(&self, stage: usize) {
        if self
            .next
            .compare_exchange(stage, stage + 1, SeqCst, SeqCst)
            .is_err()
        {
            return;
        }
        tokio::task::block_in_place(|| {
            self.gates[stage].add_permits(2);
            let start = Instant::now();
            while self.released.load(SeqCst) <= stage {
                assert!(
                    start.elapsed() < Duration::from_secs(10),
                    "read did not finish"
                );
                std::thread::sleep(Duration::from_millis(1));
            }
        });
    }
}
type Client = MetaServiceClient<tonic::transport::Channel>;
struct Cluster {
    nodes: Vec<MetaStoreHandle>,
    follower: Client,
    master: JoinHandle<std::result::Result<(), tonic::transport::Error>>,
    raft: open_common::RaftConfig,
    dir: tempfile::TempDir,
}
fn path(i: usize) -> StatPathRequest {
    StatPathRequest {
        path: format!("/models/dir/f{i:06}"),
        root_shard_end: 0,
    }
}
impl Cluster {
    async fn start(files: usize, allow: bool) -> Self {
        let (master_addr, master) = registry().await;
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = MetaStoreConfig {
            master_addr,
            backend: MetaBackend::RocksDb,
            ..Default::default()
        };
        let sockets: Vec<_> = (0..6)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let mut addrs = BTreeMap::new();
        for id in 1..=3 {
            cfg.raft
                .peers
                .insert(id, sockets[id as usize - 1].local_addr().unwrap());
            addrs.insert(id, sockets[id as usize + 2].local_addr().unwrap());
        }
        drop(sockets);
        let u = Arc::new(open_ufs::MockUfs::new());
        for i in 0..files {
            u.put(&format!("dir/f{i:06}"), b"always");
        }
        let mut nodes = vec![];
        for id in 1..=3 {
            cfg.listen_addr = addrs[&id];
            cfg.raft.node_id = id;
            cfg.data_dir = dir.path().join(id.to_string());
            let store = u.clone();
            nodes.push(
                start_configured(
                    cfg.clone(),
                    Arc::new(move |_| Ok(store.clone())),
                    ReadOptions {
                        peer_addrs: addrs.clone(),
                        ..Default::default()
                    },
                    allow,
                )
                .await
                .unwrap(),
            );
        }
        // Wait for a common, quorum-confirmed leader before loading fixtures.
        let id = tokio::time::timeout(Duration::from_secs(12), async {
            loop {
                let candidate = nodes[0].node.metrics().borrow_watched().current_leader;
                if let Some(id) = candidate
                    && nodes
                        .iter()
                        .all(|h| h.node.metrics().borrow_watched().current_leader == candidate)
                    && nodes[id as usize - 1]
                        .node
                        .get_read_log_id(ReadPolicy::ReadIndex)
                        .await
                        .is_ok()
                {
                    break id;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();

        nodes.rotate_left(id as usize - 1);
        let mut leader = Client::connect(format!("http://{}", nodes[0].addr()))
            .await
            .unwrap();
        let mut follower = Client::connect(format!("http://{}", nodes[1].addr()))
            .await
            .unwrap();
        let imported = leader
            .import(ImportRequest {
                mount_id: 7,
                ufs_rel_path: "dir/".into(),
                recursive: true,
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(imported.imported_files, files as u64);
        let idx = nodes[0]
            .node
            .metrics()
            .borrow_watched()
            .last_applied
            .unwrap()
            .index;
        nodes[1]
            .node
            .wait(Some(Duration::from_secs(15)))
            .applied_index_at_least(Some(idx), "ready")
            .await
            .unwrap();
        assert_eq!(
            follower.stat_path(path(0)).await.unwrap().into_inner().size,
            6
        );
        Self {
            nodes,
            follower,
            master,
            raft: cfg.raft,
            dir,
        }
    }
    fn isolate(&self) {
        self.nodes[1].node.runtime_config().elect(false);
        self.nodes[1].transport.abort();
    }
    async fn snapshot(&mut self) -> open_consensus::Snapshot {
        // Commit one deterministic, unrelated change through the remaining
        // quorum. Avoid a separate read-index RPC for the fixture write.
        let leader = &self.nodes[0].node;
        let marker = tree::Command::Import(tree::ImportEntry {
            mount: 7,
            rev: 3,
            name: "models".into(),
            block: 65536,
            path: "other".into(),
            expected: Default::default(),
            object: Some(tree::Object {
                etag: "marker".into(),
                size: 1,
                mtime: 1,
            }),
        });
        let committed = leader
            .client_write(backend::encode(&marker).unwrap().into())
            .await
            .unwrap();
        assert!(
            backend::decode::<tree::Outcome>(&committed.data)
                .unwrap()
                .is_ok()
        );
        let pos = committed.log_id;
        assert!(
            self.nodes[1]
                .node
                .metrics()
                .borrow_watched()
                .last_applied
                .unwrap()
                .index
                < pos.index
        );
        leader.trigger().snapshot().await.unwrap();
        leader
            .wait(Some(Duration::from_secs(30)))
            .snapshot(pos, "build")
            .await
            .unwrap();
        leader.get_snapshot().await.unwrap().unwrap()
    }
    async fn shutdown(self) {
        drop(self.follower);
        for h in self.nodes.into_iter().rev() {
            h.shutdown().await.unwrap();
        }
        self.master.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn purged_leader_recovers_a_voter_over_tcp() {
    let mut c = Cluster::start(1100, true).await;
    c.isolate();
    let pos = c.snapshot().await.meta.last_log_id.unwrap();
    let id = c.nodes[1].node.metrics().borrow_watched().id;
    drop(c.follower);
    c.nodes.remove(1).shutdown().await.unwrap();
    let leader = &c.nodes[0].node;
    leader.trigger().purge_log(pos.index).await.unwrap();
    leader
        .wait(Some(Duration::from_secs(15)))
        .purged(Some(pos), "force snapshot transfer")
        .await
        .unwrap();

    // Use the original voter's WAL and RocksDB. No source files or
    // snapshot handles are shared between the two state machines.
    let path = c.dir.path().join(id.to_string());
    let incoming = path.join("incoming");
    let db = backend::Store::open(MetaBackend::RocksDb, &path).unwrap();
    c.raft.node_id = id;
    let (node, server) = raft::start(&c.raft, &path, db.clone()).await.unwrap();
    node.wait(Some(Duration::from_secs(15)))
        .snapshot(pos, "install")
        .await
        .unwrap();
    let current: backend::SnapshotDescriptor = backend::fetch(db.backend.as_ref(), b"@snapshot")
        .unwrap()
        .unwrap();
    assert_eq!(current.meta.last_log_id, Some(pos));
    assert_eq!(std::fs::read_dir(&incoming).unwrap().count(), 0);
    let expected = c.nodes[0]
        .store
        .backend
        .view()
        .scan(b"d", b"", usize::MAX)
        .unwrap();
    assert_eq!(
        db.backend.view().scan(b"d", b"", usize::MAX).unwrap(),
        expected
    );
    server.abort();
    let _ = server.await;
    node.shutdown().await.unwrap();
    drop(node);
    drop(db);
    let reopened = backend::Store::open(MetaBackend::RocksDb, &path).unwrap();
    assert_eq!(
        reopened.backend.view().scan(b"d", b"", usize::MAX).unwrap(),
        expected
    );
    for h in c.nodes.into_iter().rev() {
        h.shutdown().await.unwrap();
    }
    c.master.abort();
}

async fn install(
    leader: RaftNode<backend::Store>,
    follower: RaftNode<backend::Store>,
    snap: open_consensus::Snapshot,
) {
    let vote = leader.metrics().borrow_watched().vote;
    let pos = snap.meta.last_log_id.unwrap();
    follower.install_full_snapshot(vote, snap).await.unwrap();
    follower
        .wait(Some(Duration::from_secs(30)))
        .applied_index_at_least(Some(pos.index), "publish")
        .await
        .unwrap();
    assert_eq!(follower.metrics().borrow_watched().snapshot, Some(pos));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn reads_during_snapshot_install() {
    exercise_inflight_reads(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn former_leader_reads_during_snapshot_install() {
    exercise_inflight_reads(true).await;
}

async fn exercise_inflight_reads(change_leader: bool) {
    tokio::time::timeout(Duration::from_secs(30), async {
        let mut c = Cluster::start(1100, true).await;
        if change_leader {
            // Park the four RPCs on the current leader before partitioning it.
            // Index 1 is always the snapshot recipient.
            c.nodes.swap(0, 1);
            c.follower = Client::connect(format!("http://{}", c.nodes[1].addr()))
                .await
                .unwrap();
        }
        let mut a = c.follower.clone();
        let mut b = a.clone();
        let mut d = a.clone();
        let mut e = a.clone();
        let parent = a
            .stat_path(local_only(StatPathRequest {
                path: "/models/dir".into(),
                root_shard_end: 0,
            }))
            .await
            .unwrap()
            .into_inner()
            .inode_id;
        let file = a.stat_path(local_only(path(0))).await.unwrap().into_inner();
        let get = GetAttrRequest {
            inode_id: file.inode_id,
        };
        let list = ReadDirRequest {
            dir_id: parent,
            limit: 4096,
            ..Default::default()
        };
        let baseline = a
            .read_dir(local_only(list.clone()))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(baseline.entries.len(), 1100);
        let hook = c.nodes[1].store.probe.clone();
        let p = hook.get_or_init(Probe::new);
        let list2 = list.clone();
        let attr = tokio::spawn(async move { a.get_attr(local_only(get)).await });
        let ls = tokio::spawn(async move { b.read_dir(local_only(list2)).await });
        let stat = tokio::spawn(async move { d.stat_path(local_only(path(0))).await });
        let look =
            tokio::spawn(async move { e.lookup(local_only(lookup(parent, "f000000"))).await });
        p.parked.acquire_many(4).await.unwrap().forget();
        c.isolate();
        if change_leader {
            // Leave only one candidate among the two connected voters.
            c.nodes[2].node.runtime_config().elect(false);
            c.nodes[1].node.runtime_config().heartbeat(false);
            let candidate = &c.nodes[0].node;
            let id = candidate.metrics().borrow_watched().id;
            candidate
                .wait(Some(Duration::from_secs(10)))
                .current_leader(id, "elect replacement leader")
                .await
                .unwrap();
            // Election is visible before the first quorum acknowledgement.
            // Confirm the new leader can serve writes before the marker.
            candidate
                .ensure_linearizable(ReadPolicy::ReadIndex)
                .await
                .unwrap();
        }
        let snap = c.snapshot().await;
        let install = tokio::spawn(install(
            c.nodes[0].node.clone(),
            c.nodes[1].node.clone(),
            snap,
        ));
        let attr = attr.await.unwrap();
        let ls = ls.await.unwrap();
        let blocked = c.nodes[1].store.epoch.begin_read().is_none();
        p.released.store(1, SeqCst);
        let stat = stat.await.unwrap();
        let look = look.await.unwrap();
        p.released.store(2, SeqCst);
        install.await.unwrap();
        assert!(blocked);
        for err in [
            attr.unwrap_err(),
            ls.unwrap_err(),
            stat.unwrap_err(),
            look.unwrap_err(),
        ] {
            assert_eq!(err.code(), tonic::Code::Unavailable);
        }
        assert_eq!(
            c.follower
                .get_attr(local_only(get))
                .await
                .unwrap()
                .into_inner(),
            file
        );
        assert_eq!(
            c.follower
                .stat_path(local_only(path(0)))
                .await
                .unwrap()
                .into_inner(),
            file
        );
        assert_eq!(
            c.follower
                .lookup(local_only(lookup(parent, "f000000")))
                .await
                .unwrap()
                .into_inner(),
            file
        );
        assert_eq!(
            c.follower
                .read_dir(local_only(list))
                .await
                .unwrap()
                .into_inner(),
            baseline
        );
        assert_eq!(
            c.follower
                .stat_path(local_only(StatPathRequest {
                    path: "/models/other".into(),
                    root_shard_end: 0
                }))
                .await
                .unwrap()
                .into_inner()
                .size,
            1
        );
        c.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn failed_install_keeps_reads_blocked_until_retry() {
    use open_consensus::openraft::{RaftSnapshotBuilder, storage::RaftStateMachine};
    let source = tempfile::tempdir().unwrap();
    let mut leader = backend::Store::open(MetaBackend::RocksDb, source.path()).unwrap();
    leader
        .commit(backend::Records::from([(b"new".to_vec(), vec![7])]), false)
        .unwrap();
    let snap = leader.build_snapshot().await.unwrap();
    let desc: backend::SnapshotDescriptor = backend::fetch(leader.backend.as_ref(), b"@snapshot")
        .unwrap()
        .unwrap();
    let dest = tempfile::tempdir().unwrap();
    let mut db = backend::Store::open(MetaBackend::RocksDb, dest.path()).unwrap();
    let before = db.epoch.begin_read().unwrap();
    db.commit(backend::Records::from([(b"old".to_vec(), vec![1])]), false)
        .unwrap();
    assert!(db.epoch.valid(before));
    // The descriptor references a missing file on this replica. Replacement
    // fails after deleting the old rows, leaving only the recovery marker.
    assert!(db.replace_from_snapshot(&desc).is_err());
    assert!(db.epoch.begin_read().is_none());
    assert!(!db.epoch.valid(before));
    db.install_snapshot(&snap.meta, snap.snapshot)
        .await
        .unwrap();
    assert!(db.epoch.begin_read().is_some());
    assert!(!db.epoch.valid(before));
    drop(db);
    let db = backend::Store::open(MetaBackend::RocksDb, dest.path()).unwrap();
    assert_eq!(db.backend.get(b"new").unwrap(), Some(vec![7]));
    assert_eq!(db.backend.get(b"old").unwrap(), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disabled_follower_reads_forward_while_lagging() {
    let mut c = Cluster::start(1100, false).await;
    c.isolate();
    let snap = c.snapshot().await;
    let req = StatPathRequest {
        path: "/models/other".into(),
        root_shard_end: 0,
    };
    // The new object exists only on the up-to-date quorum.
    assert_eq!(
        c.follower
            .stat_path(req.clone())
            .await
            .unwrap()
            .into_inner()
            .size,
        1
    );
    install(c.nodes[0].node.clone(), c.nodes[1].node.clone(), snap).await;
    assert_eq!(
        c.follower.stat_path(req).await.unwrap().into_inner().size,
        1
    );
    c.shutdown().await;
}

// A single runtime thread must be able to deliver shutdown while a snapshot
// is being scanned. Pause on the second page until the server signals stop.
#[tokio::test]
async fn shutdown_discards_only_the_unpublished_snapshot() {
    use open_consensus::openraft::{RaftSnapshotBuilder, storage::RaftStateMachine};
    let dir = tempfile::tempdir().unwrap();
    let (master_addr, master) = registry().await;
    let mut config = MetaStoreConfig {
        master_addr,
        backend: MetaBackend::RocksDb,
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        data_dir: dir.path().to_owned(),
        ..Default::default()
    };
    config.raft.peers.insert(1, config.listen_addr);
    let ufs = Arc::new(open_ufs::MockUfs::new());
    for i in 0..backend::SNAPSHOT_BATCH_SIZE {
        ufs.put(&format!("dir/f{i:06}"), b"data");
    }
    let server = start_with_ufs_factory(config, Arc::new(move |_| Ok(ufs.clone())))
        .await
        .unwrap();
    let mut store = server.store.clone();
    let prior = store.build_snapshot().await.unwrap().meta;
    let mut client = Client::connect(format!("http://{}", server.addr()))
        .await
        .unwrap();
    client
        .import(ImportRequest {
            mount_id: 7,
            ufs_rel_path: "dir/".into(),
            recursive: true,
        })
        .await
        .unwrap();
    let file = client.stat_path(path(0)).await.unwrap().into_inner();
    drop(client);
    let ack = store.applied_state().await.unwrap().0;
    assert!(ack > prior.last_log_id);

    let entered = Arc::new(tokio::sync::Notify::new());
    let signal = entered.clone();
    let snapshots = Arc::downgrade(&store.snapshot);
    let limit = Duration::from_secs(10);
    let pause = move || {
        let controller = snapshots.upgrade().unwrap();
        signal.notify_one();
        let start = Instant::now();
        while controller.check_running().is_ok() {
            assert!(start.elapsed() < limit, "shutdown did not stop the builder");
            std::thread::sleep(Duration::from_millis(1));
        }
    };
    assert!(store.snapshot.between_pages.set(Box::new(pause)).is_ok());
    server.node.trigger().snapshot().await.unwrap();
    tokio::time::timeout(limit, entered.notified())
        .await
        .unwrap();
    tokio::time::timeout(limit, server.shutdown())
        .await
        .unwrap()
        .unwrap();
    master.abort();

    let desc: backend::SnapshotDescriptor = backend::fetch(store.backend.as_ref(), b"@snapshot")
        .unwrap()
        .unwrap();
    assert_eq!(desc.meta, prior);
    let files: Vec<_> = std::fs::read_dir(&store.snapshot_dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert_eq!(files, [store.snapshot_dir.join(desc.file_name)]);
    drop(store);
    let mut reopened = backend::Store::open(MetaBackend::RocksDb, dir.path()).unwrap();
    assert_eq!(reopened.applied_state().await.unwrap().0, ack);
    let inode: tree::Inode = backend::fetch(
        reopened.backend.as_ref(),
        &backend::inode_key(file.inode_id),
    )
    .unwrap()
    .unwrap();
    assert_eq!(InodeAttr::from(inode), file);
    assert_eq!(
        reopened.build_snapshot().await.unwrap().meta.last_log_id,
        ack
    );
}
