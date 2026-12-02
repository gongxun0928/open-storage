use super::*;
use open_proto::rpc::pb::master::v1::{
    cluster_service_client::ClusterServiceClient, mount_service_client::MountServiceClient, *,
};
use std::time::Duration;
fn config(dir: &std::path::Path) -> MasterConfig {
    let mut c = MasterConfig {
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
    let mut c = ClusterServiceClient::connect(url).await.unwrap();
    let first = m.create_mount(create("one")).await.unwrap().into_inner();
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
    let id = c
        .register_worker(worker.clone())
        .await
        .unwrap()
        .into_inner()
        .worker_id;
    let second = c.register_worker(worker).await.unwrap().into_inner();
    assert_eq!(second.view.unwrap().mounts.len(), 1);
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
    assert_eq!(v.mounts, [rotated]);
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
                assert!(
                    v.slot_table
                        .unwrap()
                        .entries
                        .iter()
                        .all(|e| e.primary == id)
                );
                break;
            }
        }
    })
    .await
    .unwrap();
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
            id,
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
    node.client_write(cmd(1)).await.unwrap();
    sm.clone().build_snapshot().await.unwrap();
    node.client_write(cmd(2)).await.unwrap();
    task.abort();
    node.shutdown().await.unwrap();
    let sm = StateStore::<state::MasterApp>::open(dir.path(), Default::default()).unwrap();
    assert_eq!(sm.inspect(|_, s| s.workers.len()), 1);
    let (node, task) = raft::start(&cfg.raft, dir.path(), sm.clone())
        .await
        .unwrap();
    node.ensure_linearizable().await.unwrap();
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
                .find(|(n, _, _)| n.metrics().borrow().state.is_leader())
            {
                let cmd = state::Command::Register(
                    9,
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
                    .client_write(bincode::serialize(&cmd).unwrap())
                    .await
                    .is_ok()
                {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        while !nodes
            .iter()
            .all(|(_, _, sm)| sm.inspect(|_, s| s.workers.contains_key(&9)))
        {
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
