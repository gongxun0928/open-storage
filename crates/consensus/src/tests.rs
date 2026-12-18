use super::*;
use openraft::async_runtime::watch::WatchReceiver;
use openraft::{
    RaftLogReader, RaftSnapshotBuilder,
    storage::{RaftLogStorage, RaftStateMachine},
};
use serde::{Deserialize, Serialize};
use std::{fs, io, time::Duration};
use tempfile::tempdir;

#[derive(Default, Serialize, Deserialize)]
pub(crate) struct History(pub Vec<u8>);
impl Application for History {
    fn apply(&mut self, command: &[u8]) -> Vec<u8> {
        self.0.extend(command);
        self.0.clone()
    }
}
#[tokio::test]
async fn invalid_snapshot_format_cannot_be_opened_or_installed() {
    let dir = tempdir().unwrap();
    let open = || StateStore::<History>::open(dir.path(), Faults::default());
    let mut store = open().unwrap();
    let snapshot = store.build_snapshot().await.unwrap();
    let path = &disk::numbered(dir.path(), "snapshot-").unwrap()[0].1;
    let bytes = fs::read(path).unwrap();
    assert_eq!(&bytes[..4], b"OSS\x01");
    let mut invalid = bytes.clone();
    invalid[3] = 0xff;
    let err = store
        .install_snapshot(&snapshot.meta, SnapshotFile::from_bytes(invalid.clone()))
        .await
        .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert_eq!(fs::read(path).unwrap(), bytes);
    drop(store);
    fs::write(path, &invalid).unwrap();
    assert!(matches!(open(), Err(e) if e.kind() == io::ErrorKind::InvalidData));
    assert_eq!(fs::read(path).unwrap(), invalid);
}

fn config() -> openraft::Config {
    openraft::Config {
        heartbeat_interval: 50,
        election_timeout_min: 180,
        election_timeout_max: 360,
        max_in_snapshot_log_to_keep: 0,
        purge_batch_size: 1,
        ..Default::default()
    }
}
async fn wait(mut ready: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(12), async {
        while !ready() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("raft condition timed out");
}
async fn leader(cluster: &LocalCluster<History>) -> u64 {
    let elected = || {
        cluster
            .nodes
            .iter()
            .find(|(id, (r, _))| {
                r.metrics().borrow_watched().current_leader == Some(**id)
                    && r.metrics().borrow_watched().state.is_leader()
            })
            .map(|(k, _)| *k)
    };
    wait(|| elected().is_some()).await;
    let id = elected().unwrap();
    cluster.nodes[&id]
        .0
        .ensure_linearizable(openraft::raft::ReadPolicy::ReadIndex)
        .await
        .unwrap();
    id
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replication_failover_and_snapshot_install() {
    let dir = tempdir().unwrap();
    let mut cluster = LocalCluster::new(dir.path(), config()).unwrap();
    for id in 1..=3 {
        cluster.start(id).await.unwrap();
    }
    cluster.initialize().await.unwrap();
    let first = leader(&cluster).await;
    cluster.nodes[&first]
        .0
        .client_write(vec![1].into())
        .await
        .unwrap();
    wait(|| {
        cluster
            .nodes
            .values()
            .all(|(_, s)| s.inspect(|_, h| h.0 == [1]))
    })
    .await;
    cluster.stop(first).await.unwrap();
    let next = leader(&cluster).await;
    let node = cluster.nodes[&next].0.clone();
    let id = node.client_write(vec![2].into()).await.unwrap().log_id;
    node.trigger().snapshot().await.unwrap();
    wait(|| node.metrics().borrow_watched().purged >= Some(id)).await;
    cluster.start(first).await.unwrap();
    let (rejoined, sm) = &cluster.nodes[&first];
    wait(|| {
        rejoined.metrics().borrow_watched().snapshot >= Some(id)
            && sm.inspect(|last, h| last == Some(id) && h.0 == [1, 2])
    })
    .await;
    for id in 1..=3 {
        cluster.stop(id).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn committed_recovery_at_crash_points() {
    use CrashPoint::*;
    for point in [
        WalTail,
        BeforeRename,
        AfterRename,
        BeforeDirSync,
        AfterDirSync,
        BeforePurge,
        AfterPurge,
    ] {
        let dir = tempdir().unwrap();
        let mut cluster = LocalCluster::<History>::new(dir.path(), config()).unwrap();
        cluster.start(1).await.unwrap();
        cluster.initialize().await.unwrap();
        leader(&cluster).await;
        let (node, state) = &cluster.nodes[&1];
        node.client_write(vec![1].into()).await.unwrap();
        state.clone().build_snapshot().await.unwrap();
        let last = node.client_write(vec![2].into()).await.unwrap().log_id;
        cluster.stop(1).await.unwrap();
        let path = dir.path().join("1");
        let mut logs = LogStore::open(&path, 64, Faults::at(point)).unwrap();
        let mut machine = StateStore::<History>::open(&path, Faults::at(point)).unwrap();
        let start = machine.inspect(|id, _| id.unwrap().index + 1);
        machine
            .apply(futures::stream::iter(
                logs.try_get_log_entries(start..=last.index)
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|e| Ok((e, None))),
            ))
            .await
            .unwrap();
        match point {
            WalTail => {
                assert!(logs.save_vote(&Vote::new(99, 1)).await.is_err());
            }
            BeforePurge | AfterPurge => {
                machine.build_snapshot().await.unwrap();
                assert!(logs.purge(last).await.is_err());
            }
            _ => {
                assert!(machine.build_snapshot().await.is_err());
            }
        }
        drop(machine);
        drop(logs);
        let mut recovered = LogStore::open(&path, 64, Faults::default()).unwrap();
        assert!(recovered.read_vote().await.unwrap().unwrap().leader_id.term < 99);
        let purged = recovered.get_log_state().await.unwrap().last_purged_log_id;
        assert_eq!(purged == Some(last), point == AfterPurge);
        let snapshot_state = StateStore::<History>::open(&path, Faults::default()).unwrap();
        let old_snapshot = matches!(point, WalTail | BeforeRename);
        assert_eq!(
            snapshot_state.inspect(|id, h| (id == Some(last), h.0.clone())),
            (
                !old_snapshot,
                if old_snapshot { vec![1] } else { vec![1, 2] }
            )
        );
        drop(recovered);
        // Disable election so that a new leader's blank entry cannot mask a wrong last_applied.
        let mut cfg = config();
        cfg.enable_elect = false;
        let mut reopened = LocalCluster::<History>::new(dir.path(), cfg).unwrap();
        reopened.start(1).await.unwrap();
        assert_eq!(
            reopened.nodes[&1].1.inspect(|id, h| (id, h.0.clone())),
            (Some(last), vec![1, 2]),
            "{point:?}"
        );
        reopened.stop(1).await.unwrap();
    }
}

#[test]
fn wal_rotation_crc_and_repaired_tail() {
    let dir = tempdir().unwrap();
    let mut wal = disk::Wal::open(dir.path(), 9, Faults::default(), |_| Ok(())).unwrap();
    for value in [1, 2, 3] {
        wal.append(&[value], false).unwrap();
    }
    drop(wal);
    let files = disk::numbered(dir.path(), "wal-").unwrap();
    assert_eq!(files.len(), 3);
    let path = &files.last().unwrap().1;
    let mut bytes = fs::read(path).unwrap();
    bytes[8] ^= 1;
    fs::write(path, bytes).unwrap();
    let mut read = vec![];
    let mut wal = disk::Wal::open(dir.path(), 9, Faults::default(), |b| {
        read.extend_from_slice(b);
        Ok(())
    })
    .unwrap();
    assert_eq!(read, [1, 2]);
    assert_eq!(fs::metadata(path).unwrap().len(), 0);
    wal.append(&[4], false).unwrap();
    drop(wal);
    read.clear();
    disk::Wal::open(dir.path(), 9, Faults::default(), |b| {
        read.extend_from_slice(b);
        Ok::<_, io::Error>(())
    })
    .unwrap();
    assert_eq!(read, [1, 2, 4]);
}
