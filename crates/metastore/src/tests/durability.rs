//! Check the boundary between the Raft WAL and the RocksDB state machine.
use super::*;
use crate::{
    backend::{
        MetaBackendStore, ReadView, Records, Store, child_key, decode, encode, fetch, inode_key,
    },
    tree::{Command, ImportEntry, Inode, Object, Outcome, Reply},
};
use open_consensus::{
    Faults, LogStore, MemoryNetwork, RaftNode,
    openraft::{
        self, BasicNode, EntryPayload, RaftLogReader,
        storage::{RaftLogStorage, RaftStateMachine},
        vote::RaftLeaderId,
    },
};
use std::{fs, io, path::Path, process, time::Instant};

fn object(n: u64) -> Object {
    Object {
        etag: format!("etag-{n}"),
        size: 100 * n,
        mtime: n as i64,
    }
}

fn import(path: &str, expected: u64) -> ImportEntry {
    ImportEntry {
        mount: 7,
        rev: 3,
        name: "models".into(),
        block: 65536,
        path: path.into(),
        expected: tree::Revision {
            version: expected,
            published_at: expected,
        },
        object: Some(object(expected + 1)),
    }
}

fn entry(index: u64, cmd: Command) -> open_consensus::Entry {
    open_consensus::Entry {
        log_id: open_consensus::Id::new(open_consensus::LeaderId::new(1, 1), index),
        payload: EntryPayload::Normal(encode(&cmd).unwrap().into()),
    }
}

fn file(store: &Store) -> Inode {
    let db = store.backend.view();
    let root = fetch(db.as_ref(), &child_key(ROOT_INODE_ID, "models"))
        .unwrap()
        .unwrap();
    let id = fetch(db.as_ref(), &child_key(root, "file"))
        .unwrap()
        .unwrap();
    fetch(db.as_ref(), &inode_key(id)).unwrap().unwrap()
}

fn rows(store: &Store) -> Records {
    store.backend.scan(b"", b"", usize::MAX).unwrap()
}

#[tokio::test]
async fn late_batch_conflict_advances_only_applied_position() {
    let dir = tempfile::tempdir().unwrap();
    let open = || Store::open(MetaBackend::RocksDb, dir.path()).unwrap();
    let mut db = open();
    db.apply_entries([entry(1, Command::Import(import("file", 0)))])
        .await
        .unwrap();
    let mut expected = rows(&db);
    // Stage both an overwrite and new ancestors before a stale CAS at the end.
    let batch = entry(
        2,
        Command::ImportBatch(vec![
            import("file", 1),
            import("new/sub/file", 0),
            import("file", 1),
        ]),
    );
    expected.insert(b"last".to_vec(), encode(&batch.log_id).unwrap());
    let replies = db.apply_entries([batch]).await.unwrap();
    let reply = decode::<Outcome>(&replies[0]).unwrap();
    assert!(matches!(reply, Err(ref e) if e == "concurrent import"));
    assert_eq!(rows(&db), expected);
    drop(db);
    let mut db = open();
    assert_eq!(rows(&db), expected);
    let next = entry(
        3,
        Command::ImportBatch(vec![import("file", 1), import("new/sub/file", 0)]),
    );
    let last = next.log_id;
    let replies = db.apply_entries([next]).await.unwrap();
    assert!(matches!(
        decode::<Outcome>(&replies[0]).unwrap(),
        Ok(Reply::Imported(2))
    ));
    drop(db);
    let mut db = open();
    assert_eq!(db.applied_state().await.unwrap().0, Some(last));
    assert_eq!(file(&db).version, 2);
}

#[tokio::test]
async fn prepared_batch_matches_replay_and_loses_to_an_intervening_writer() {
    for kind in [MetaBackend::Memory, MetaBackend::RocksDb] {
        let dir = tempfile::tempdir().unwrap();
        let mut leader = Store::open(kind, &dir.path().join("leader")).unwrap();
        let mut replay = Store::open(kind, &dir.path().join("replay")).unwrap();
        let seed = entry(1, Command::Import(import("file", 0)));
        for db in [&mut leader, &mut replay] {
            db.apply_entries([seed.clone()]).await.unwrap();
        }

        let batch = || Command::ImportBatch(vec![import("file", 1), import("a/one", 0)]);
        let request = leader.proposal(batch()).unwrap();
        assert_eq!(request, encode(&batch()).unwrap());
        assert!(leader.prepared.lock().is_some());
        assert_eq!(rows(&leader), rows(&replay));
        let next = entry(2, batch());
        assert_eq!(
            leader.apply_entries([next.clone()]).await.unwrap(),
            replay.apply_entries([next]).await.unwrap()
        );
        assert!(leader.prepared.lock().is_none());
        assert_eq!(rows(&leader), rows(&replay));
        assert_eq!(file(&leader).version, 2);
        assert_eq!(file(&leader).published_at, 2);

        // The second proposal takes the slot but the first wins the log
        // position. Neither the speculative allocator nor its CAS can leak.
        let winner = || Command::ImportBatch(vec![import("file", 2), import("b/two", 0)]);
        let loser = || Command::ImportBatch(vec![import("c/three", 0), import("file", 2)]);
        leader.proposal(winner()).unwrap();
        leader.proposal(loser()).unwrap();
        let entries = [entry(3, winner()), entry(4, loser())];
        let replies = leader.apply_entries(entries.clone()).await.unwrap();
        assert_eq!(replies, replay.apply_entries(entries).await.unwrap());
        assert!(
            matches!(decode::<Outcome>(&replies[1]).unwrap(),Err(e) if e == "concurrent import")
        );
        assert_eq!(rows(&leader), rows(&replay));
    }
}

#[tokio::test]
async fn snapshot_install_invalidates_preparation_even_at_same_position() {
    use open_consensus::openraft::RaftSnapshotBuilder;
    let dir = tempfile::tempdir().unwrap();
    let mut db = Store::open(MetaBackend::RocksDb, &dir.path().join("before")).unwrap();
    let mut source = Store::open(MetaBackend::RocksDb, &dir.path().join("after")).unwrap();
    // Use different trees at one synthetic LogId to isolate the epoch check.
    db.apply_entries([entry(1, Command::Import(import("file", 0)))])
        .await
        .unwrap();
    source
        .apply_entries([entry(1, Command::Import(import("other", 0)))])
        .await
        .unwrap();
    let batch = || Command::ImportBatch(vec![import("file", 1)]);
    db.proposal(batch()).unwrap();
    assert!(db.prepared.lock().is_some());
    let snap = source.build_snapshot().await.unwrap();
    db.install_snapshot(&snap.meta, snap.snapshot)
        .await
        .unwrap();
    let mut before = rows(&db);
    let next = entry(2, batch());
    before.insert(b"last".to_vec(), encode(&next.log_id).unwrap());
    let replies = db.apply_entries([next]).await.unwrap();
    assert!(matches!(decode::<Outcome>(&replies[0]).unwrap(),Err(e) if e == "concurrent import"));
    assert_eq!(rows(&db), before);
}

// Stop the serial applier after Raft has committed, before touching RocksDB.
#[derive(Default)]
pub(crate) struct ApplyGate {
    entered: tokio::sync::Notify,
    pub(super) release: tokio::sync::Notify,
}

impl ApplyGate {
    pub async fn pause(&self) {
        self.entered.notify_one();
        tokio::time::timeout(Duration::from_secs(5), self.release.notified())
            .await
            .unwrap();
    }

    pub(super) async fn entered(&self) {
        tokio::time::timeout(Duration::from_secs(2), self.entered.notified())
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn visibility_during_committed_import() {
    use tokio::time::timeout;

    let (master_addr, server) = registry().await;
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = MetaStoreConfig {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        backend: MetaBackend::RocksDb,
        master_addr,
        data_dir: dir.path().into(),
        ..Default::default()
    };
    cfg.raft.peers.insert(1, cfg.listen_addr);
    let u = Arc::new(open_ufs::MockUfs::new());
    u.put("hot/f", b"original");
    let h = start_with_ufs_factory(cfg, Arc::new(move |_| Ok(u.clone())))
        .await
        .unwrap();
    let mut c = MetaServiceClient::connect(format!("http://{}", h.addr()))
        .await
        .unwrap();
    c.import(ImportRequest {
        mount_id: 7,
        ufs_rel_path: "hot/f".into(),
        recursive: false,
    })
    .await
    .unwrap();
    let path = |name: &str| StatPathRequest {
        path: format!("/models/hot/{name}"),
        root_shard_end: 0,
    };
    let old = c.stat_path(path("f")).await.unwrap().into_inner();
    let overwrite_file = |version| {
        let mut entry = import("hot/f", version);
        let current = fetch::<Inode>(h.store.backend.as_ref(), &inode_key(old.inode_id))
            .unwrap()
            .unwrap();
        assert_eq!(current.version, version);
        entry.expected = current.revision();
        entry
    };
    let gate = h.store.apply_gate.get_or_init(Default::default);
    let write = |request: Vec<u8>| {
        let node = h.node.clone();
        tokio::spawn(async move {
            let reply = node.client_write(request.into()).await.unwrap();
            assert!(decode::<Outcome>(&reply.data).unwrap().is_ok());
        })
    };
    let blocked = Duration::from_millis(50);

    let add = Command::ImportBatch(vec![import("hot/g", 0)]);
    let writer = write(h.store.proposal(add).unwrap());
    gate.entered().await;
    let (read, applied) = h
        .node
        .get_read_log_id(open_consensus::openraft::raft::ReadPolicy::ReadIndex)
        .await
        .unwrap();
    let index = read.index();
    assert_eq!(applied.unwrap().index + 1, index);
    // The commit is visible but the state machine has not published the
    // proof yet. This read should become eligible before RocksDB commits.
    assert!(h.store.adding.borrow().is_none());
    let mut client = c.clone();
    let request = path("f");
    let early = tokio::spawn(async move { client.stat_path(request).await });
    timeout(Duration::from_secs(1), async {
        while h.store.adding.receiver_count() == 0 {
            assert!(!early.is_finished());
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    gate.release.notify_one();
    gate.entered().await;
    assert_eq!(h.store.adding.borrow().unwrap().index, index);
    assert_eq!(
        timeout(Duration::from_secs(1), early)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_inner(),
        old
    );
    assert!(!writer.is_finished());
    assert_eq!(
        timeout(Duration::from_secs(1), c.stat_path(path("f")))
            .await
            .unwrap()
            .unwrap()
            .into_inner(),
        old
    );
    let mut c2 = c.clone();
    let mut new = Box::pin(c2.stat_path(path("g")));
    assert!(timeout(blocked, &mut new).await.is_err());
    let mut c3 = c.clone();
    let mut directory = Box::pin(c3.stat_path(path("")));
    assert!(timeout(blocked, &mut directory).await.is_err());
    let mut c4 = c.clone();
    let mut other_rpc = Box::pin(c4.get_attr(GetAttrRequest {
        inode_id: old.inode_id,
    }));
    assert!(timeout(blocked, &mut other_rpc).await.is_err());

    // A second committed log index is outside the first batch's proof.
    // Its preparation is stale by the time the first commit finishes.
    let change = Command::ImportBatch(vec![import("hot/x", 0), overwrite_file(1)]);
    let overwrite = write(h.store.proposal(change).unwrap());
    timeout(Duration::from_secs(1), async {
        while h
            .node
            .get_read_log_id(open_consensus::openraft::raft::ReadPolicy::ReadIndex)
            .await
            .unwrap()
            .0
            .index()
            == index
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let mut pending = Box::pin(c.stat_path(path("f")));
    assert!(timeout(blocked, &mut pending).await.is_err());
    gate.release.notify_one();
    writer.await.unwrap();
    gate.entered().await;
    assert!(h.store.adding.borrow().is_none());
    assert!(timeout(blocked, &mut pending).await.is_err());
    gate.release.notify_one();
    overwrite.await.unwrap();
    let changed = pending.await.unwrap().into_inner();
    assert_eq!(changed.inode_id, old.inode_id);
    assert_eq!(
        (changed.file_version, changed.size, changed.etag.as_str()),
        (2, 200, "etag-2")
    );
    assert_eq!(new.await.unwrap().into_inner().etag, "etag-1");
    assert_eq!(directory.await.unwrap().into_inner().file_version, 0);
    let attr = other_rpc.await.unwrap().into_inner();
    assert_eq!(attr.inode_id, old.inode_id);

    // Replay without a prepared batch must wait even for pure additions.
    let replay = write(encode(&Command::ImportBatch(vec![import("hot/h", 0)])).unwrap());
    gate.entered().await;
    assert!(h.store.adding.borrow().is_none());
    let mut read = Box::pin(c.stat_path(path("f")));
    assert!(timeout(blocked, &mut read).await.is_err());
    gate.release.notify_one();
    replay.await.unwrap();
    assert_eq!(read.await.unwrap().into_inner(), changed);

    // Even a valid preparation cannot authorize a mixed batch or Refresh.
    for (version, command) in [
        (
            3,
            Command::ImportBatch(vec![import("hot/y", 0), overwrite_file(2)]),
        ),
        (
            4,
            Command::Refresh {
                id: old.inode_id,
                expected: 3,
                rev: 3,
                object: object(4),
            },
        ),
    ] {
        let request = h.store.proposal(command).unwrap();
        if version == 3 {
            assert!(h.store.prepared.lock().is_some());
        }
        let writer = write(request);
        gate.entered().await;
        assert!(h.store.adding.borrow().is_none());
        let mut read = Box::pin(c.stat_path(path("f")));
        assert!(timeout(blocked, &mut read).await.is_err());
        gate.release.notify_one();
        writer.await.unwrap();
        let a = read.await.unwrap().into_inner();
        assert_eq!(a.file_version, version);
        assert_eq!(a.etag, format!("etag-{version}"));
    }
    h.shutdown().await.unwrap();
    server.abort();
}

// Fail just before handing the complete write batch to RocksDB.
struct FailCommit(Arc<dyn MetaBackendStore>);
impl ReadView for FailCommit {
    fn get(&self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        // The proposal used a view. A hit in Apply must not re-read tree keys.
        assert!(key == b"last" || key == b"@snapshot");
        self.0.get(key)
    }
    fn scan(&self, start: &[u8], prefix: &[u8], limit: usize) -> io::Result<Records> {
        self.0.scan(start, prefix, limit)
    }
}
impl MetaBackendStore for FailCommit {
    fn view(&self) -> Box<dyn ReadView + '_> {
        self.0.view()
    }
    fn commit(&self, batch: Records, replace: bool) -> io::Result<()> {
        assert!(batch.contains_key(b"last".as_slice()));
        if !batch.contains_key(b"next".as_slice()) {
            return self.0.commit(batch, replace);
        }
        Err(io::Error::other("injected commit failure"))
    }
    fn apply_batch(&self, _: Records, _: Vec<Vec<u8>>) -> io::Result<()> {
        unreachable!()
    }
}

#[tokio::test]
async fn backend_failure_does_not_advance_applied_position() {
    let dir = tempfile::tempdir().unwrap();
    let open = || Store::open(MetaBackend::RocksDb, dir.path()).unwrap();
    let mut db = open();
    db.apply_entries([entry(1, Command::Import(import("file", 0)))])
        .await
        .unwrap();
    let before = rows(&db);
    db.backend = Arc::new(FailCommit(db.backend.clone()));
    let add = || Command::ImportBatch(vec![import("new/file", 0)]);
    db.proposal(add()).unwrap();
    assert!(db.apply_entries([entry(2, add())]).await.is_err());
    assert!(db.adding.borrow().is_none());
    assert_eq!(rows(&db), before);
    let batch = || Command::ImportBatch(vec![import("file", 1), import("new/file", 0)]);
    db.proposal(batch()).unwrap();
    assert!(db.prepared.lock().is_some());
    let failed = entry(2, batch());
    let err = db
        .apply_entries([
            failed.clone(),
            entry(3, Command::Import(import("later", 0))),
        ])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("injected commit failure"));
    assert_eq!(rows(&db), before);
    drop(db);
    let mut db = open();
    assert_eq!(rows(&db), before);
    let pos = failed.log_id;
    let replies = db.apply_entries([failed]).await.unwrap();
    assert!(decode::<Outcome>(&replies[0]).unwrap().is_ok());
    assert_eq!(db.applied_state().await.unwrap().0, Some(pos));
    assert_eq!(file(&db).version, 2);
}

const CHILD_DIR: &str = "OPEN_METASTORE_DURABILITY_CHILD_DIR";
const WAIT: Duration = Duration::from_secs(15);

async fn single_voter(dir: &Path, store: &Store) -> RaftNode<Store> {
    let config = openraft::Config {
        max_in_snapshot_log_to_keep: 0,
        purge_batch_size: 1,
        ..Default::default()
    };
    let node = RaftNode::new(
        1,
        Arc::new(config),
        MemoryNetwork::<Store>::default(),
        LogStore::open(dir, 1024, Faults::default()).unwrap(),
        store.clone(),
    )
    .await
    .unwrap();
    node.initialize(BTreeMap::from([(1, BasicNode::new("local"))]))
        .await
        .unwrap();
    node.wait(Some(WAIT))
        .current_leader(1, "ready")
        .await
        .unwrap();

    node
}

#[tokio::test]
async fn failed_backend_commit_cannot_acknowledge_a_raft_write() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = Store::open(MetaBackend::RocksDb, dir.path()).unwrap();
    store.backend = Arc::new(FailCommit(store.backend.clone()));
    let node = single_voter(dir.path(), &store).await;
    node.ensure_linearizable(openraft::raft::ReadPolicy::ReadIndex)
        .await
        .unwrap();
    let before = rows(&store);
    let request = store
        .proposal(Command::ImportBatch(vec![import("new/file", 0)]))
        .unwrap();
    assert!(store.prepared.lock().is_some());
    let result = tokio::time::timeout(WAIT, node.client_write(request.into()))
        .await
        .unwrap();
    assert!(result.is_err());
    assert_eq!(rows(&store), before);
    assert!(store.adding.borrow().is_none());
    node.shutdown().await.unwrap();
}

async fn write_until_killed(dir: &Path) {
    let store = Store::open(MetaBackend::RocksDb, dir).unwrap();
    let node = single_voter(dir, &store).await;
    let seed = Command::Import(import("file", 0));
    let v1 = node
        .client_write(encode(&seed).unwrap().into())
        .await
        .unwrap();
    assert!(decode::<Outcome>(&v1.data).unwrap().is_ok());
    node.trigger().snapshot().await.unwrap();
    node.wait(Some(WAIT))
        .metrics(|m| m.purged == Some(v1.log_id), "purged through v1")
        .await
        .unwrap();

    // The local proposal can use its prepared rows. A fresh process must
    // reproduce them from only the snapshot and the original WAL command.
    let batch = Command::ImportBatch(vec![import("more/a", 0), import("more/b", 0)]);
    let request = store.proposal(batch).unwrap();
    assert!(store.prepared.lock().is_some());
    let result = node.client_write(request.into()).await.unwrap();
    assert!(matches!(
        decode::<Outcome>(&result.data).unwrap(),
        Ok(Reply::Imported(1))
    ));
    let refresh = Command::Refresh {
        id: file(&store).id,
        expected: 1,
        rev: 3,
        object: object(2),
    };
    let v2 = node
        .client_write(encode(&refresh).unwrap().into())
        .await
        .unwrap();
    let Ok(Reply::Attr(attr)) = decode::<Outcome>(&v2.data).unwrap() else {
        panic!("refresh not acknowledged");
    };
    assert_eq!(
        (attr.version, attr.etag.as_str(), attr.size),
        (2, "etag-2", 200)
    );
    // Signal only after the successful client response. Keep both stores open.
    fs::write(
        dir.join("pending"),
        encode(&(v1.log_id, v2.log_id)).unwrap(),
    )
    .unwrap();
    fs::rename(dir.join("pending"), dir.join("ack")).unwrap();
    std::thread::sleep(WAIT);
    panic!("parent did not kill the writer");
}

#[tokio::test]
async fn acknowledged_refresh_survives_kill_and_snapshot_replay() {
    if let Some(dir) = std::env::var_os(CHILD_DIR) {
        return write_until_killed(Path::new(&dir)).await;
    }
    let dir = tempfile::tempdir().unwrap();
    let ack = dir.path().join("ack");
    let mut child = process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "tests::durability::acknowledged_refresh_survives_kill_and_snapshot_replay",
        ])
        .env(CHILD_DIR, dir.path())
        .spawn()
        .unwrap();
    let start = Instant::now();
    while !ack.exists() {
        if let Some(status) = child.try_wait().unwrap() {
            panic!("writer exited before acknowledgement: {status}");
        }
        if start.elapsed() > WAIT {
            let _ = child.kill();
            let _ = child.wait();
            panic!("timed out waiting for writer");
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    child.kill().unwrap();
    let status = child.wait().unwrap();
    #[cfg(unix)]
    assert_eq!(
        std::os::unix::process::ExitStatusExt::signal(&status),
        Some(9)
    );
    assert!(!status.success());

    // Check the two durable stores independently before any new election or replay.
    let (v1, v2): (open_consensus::Id, open_consensus::Id) =
        decode(&fs::read(ack).unwrap()).unwrap();
    let mut db = Store::open(MetaBackend::RocksDb, dir.path()).unwrap();
    assert_eq!(db.applied_state().await.unwrap().0, Some(v2));
    let attr = file(&db);
    assert_eq!(
        (attr.version, attr.etag.as_str(), attr.size),
        (2, "etag-2", 200)
    );
    let mut logs = LogStore::open(dir.path(), 1024, Faults::default()).unwrap();
    let state = logs.get_log_state().await.unwrap();
    assert_eq!(state.last_purged_log_id, Some(v1));
    assert_eq!(state.last_log_id, Some(v2));
    assert_eq!(logs.read_committed().await.unwrap(), Some(v2));
    let tail = logs.try_get_log_entries(..).await.unwrap();
    assert_eq!(tail.len(), 2);
    assert_eq!(tail[0].log_id.index, v1.index + 1);
    assert_eq!(tail[1].log_id, v2);

    // Independently recover v2 from just the v1 snapshot and the committed WAL suffix.
    let snap = db.get_current_snapshot().await.unwrap().unwrap();
    assert_eq!(snap.meta.last_log_id, Some(v1));
    let dest = tempfile::tempdir().unwrap();
    let mut rebuilt = Store::open(MetaBackend::RocksDb, dest.path()).unwrap();
    rebuilt
        .install_snapshot(&snap.meta, snap.snapshot)
        .await
        .unwrap();
    assert_eq!(file(&rebuilt).version, 1);
    let cfg = openraft::Config {
        enable_elect: false,
        ..Default::default()
    };
    let node = RaftNode::new(
        1,
        Arc::new(cfg),
        MemoryNetwork::<Store>::default(),
        logs,
        rebuilt.clone(),
    )
    .await
    .unwrap();
    assert_eq!(rebuilt.applied_state().await.unwrap().0, Some(v2));
    // Snapshot descriptors have local file names. Compare the entire replicated keyspace.
    let replicated = |s: &Store| {
        let mut data = rows(s);
        data.remove(b"@snapshot".as_slice()).unwrap();
        data
    };
    assert_eq!(replicated(&rebuilt), replicated(&db));
    node.shutdown().await.unwrap();
}
