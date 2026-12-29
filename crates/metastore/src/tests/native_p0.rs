use super::{
    reclaim::{config, leader},
    *,
};
use open_common::config::InternalToken;
use open_consensus::openraft::{RaftSnapshotBuilder, storage::RaftStateMachine};
use open_proto::rpc::{
    internal_request as auth,
    pb::native::v1::{
        native_data_client::NativeDataClient, native_meta_client::NativeMetaClient, *,
    },
};
use open_volume::{Uuid, Volume};
use std::path::Path;
use tonic::{Code, transport::Channel};
type Meta = NativeMetaClient<Channel>;
type Data = NativeDataClient<Channel>;

fn roles() -> NativeAuth {
    let token = || InternalToken(Uuid::new_v4().to_string());
    NativeAuth {
        admin: token(),
        client: token(),
        node: token(),
        signing: token(),
    }
}
fn disk() -> VolumeIdentity {
    VolumeIdentity {
        cluster: vec![1; 16],
        disk: vec![2; 16],
        generation: 1,
    }
}
fn put(id: u128, key: &str) -> Put {
    Put {
        request_id: id.to_be_bytes().to_vec(),
        key: key.into(),
        expected_revision: 0,
        length: 3,
        sha256: vec![
            0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea, 0x41, 0x41, 0x40, 0xde, 0x5d, 0xae,
            0x22, 0x23, 0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c, 0xb4, 0x10, 0xff, 0x61,
            0xf2, 0x00, 0x15, 0xad,
        ],
    }
}
fn node(root: &Path, h: &MetaStoreHandle, k: &NativeAuth) -> open_datanode::Config {
    open_datanode::Config {
        root: root.into(),
        listen: "127.0.0.1:0".parse().unwrap(),
        metastore: h.addr(),
        node: k.node.clone(),
        signing: k.signing.clone(),
        max_batch: 8,
    }
}
async fn connect(h: &MetaStoreHandle) -> Meta {
    Meta::connect(format!("http://{}", h.addr())).await.unwrap()
}
async fn data(h: &open_datanode::Handle) -> Data {
    Data::connect(format!("http://{}", h.addr())).await.unwrap()
}
async fn prepare(c: &mut Meta, k: &NativeAuth, previous: Option<Mount>) -> Mount {
    c.prepare_mount(auth(
        Prepare {
            volume: Some(disk()),
            previous,
        },
        &k.admin,
    ))
    .await
    .unwrap()
    .into_inner()
}
async fn current(c: &mut Meta, k: &NativeAuth) -> Mount {
    c.get_mount(auth(Empty {}, &k.admin))
        .await
        .unwrap()
        .into_inner()
}
async fn begin(c: &mut Meta, k: &NativeAuth, p: Put) -> Proof {
    c.begin_put(auth(p, &k.client))
        .await
        .unwrap()
        .into_inner()
        .write
        .unwrap()
}
async fn seal(d: &mut Data, grant: Proof) -> Proof {
    d.seal(Write {
        grant: Some(grant),
        data: b"abc".to_vec(),
    })
    .await
    .unwrap()
    .into_inner()
}
async fn status(c: &mut Meta, k: &NativeAuth, id: u128) -> Record {
    c.get_operation(auth(
        OperationId {
            request_id: id.to_be_bytes().to_vec(),
        },
        &k.client,
    ))
    .await
    .unwrap()
    .into_inner()
    .record
    .unwrap()
}
async fn open(c: &mut Meta, k: &NativeAuth, key: &str) -> Proof {
    c.open(auth(Key { key: key.into() }, &k.client))
        .await
        .unwrap()
        .into_inner()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lifecycle_authority_and_restarts() {
    let root = tempfile::tempdir().unwrap();
    let k = roles();
    let dir = root.path().join("v");
    let mut cfg = config(&root.path().join("m"));
    cfg.master_addr.clear();
    let mut bad = k.clone();
    bad.node = k.admin.clone();
    assert!(start_native(cfg.clone(), bad).await.is_err());
    let h = start_native(cfg.clone(), k.clone()).await.unwrap();
    let mut c = connect(&h).await;
    let mut external = MetaServiceClient::connect(format!("http://{}", h.addr()))
        .await
        .unwrap();
    assert_eq!(
        external
            .get_attr(GetAttrRequest { inode_id: 1 })
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );
    drop(external);
    assert_eq!(
        c.prepare_mount(auth(
            Prepare {
                volume: Some(disk()),
                previous: None
            },
            &k.node
        ))
        .await
        .unwrap_err()
        .code(),
        Code::Unauthenticated
    );
    let frozen = prepare(&mut c, &k, None).await;
    assert!(!frozen.online);
    assert_eq!(
        c.begin_put(auth(put(1, "a"), &k.client))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    let mut bad = frozen.clone();
    bad.inventory_hash[0] ^= 1;
    assert_eq!(
        c.confirm_mount(auth(bad, &k.node))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    let n = open_datanode::start(node(&dir, &h, &k), frozen)
        .await
        .unwrap();
    let mut d = data(&n).await;
    let grant = begin(&mut c, &k, put(1, "a")).await;
    assert_eq!(grant, begin(&mut c, &k, put(1, "a")).await);
    assert!(c.begin_put(auth(put(1, "b"), &k.client)).await.is_err());
    assert_eq!(
        c.complete_put(auth(grant.clone(), &k.client))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert!(
        d.seal(Write {
            grant: Some(grant.clone()),
            data: b"bad".to_vec()
        })
        .await
        .is_err()
    );
    let receipt = seal(&mut d, grant.clone()).await;
    assert_eq!(receipt, seal(&mut d, grant).await);
    assert_eq!(
        c.open(auth(Key { key: "a".into() }, &k.client))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    assert_eq!(
        d.read(receipt.clone()).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    let mut altered = receipt.clone();
    altered
        .plan
        .as_mut()
        .unwrap()
        .record
        .as_mut()
        .unwrap()
        .put
        .as_mut()
        .unwrap()
        .key = "b".into();
    assert!(c.complete_put(auth(altered, &k.client)).await.is_err());
    let op = c
        .complete_put(auth(receipt.clone(), &k.client))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        op,
        c.complete_put(auth(receipt, &k.client))
            .await
            .unwrap()
            .into_inner()
    );
    assert_eq!(op.record.unwrap(), status(&mut c, &k, 1).await);
    let first = open(&mut c, &k, "a").await;
    assert_eq!(
        d.read(first.clone()).await.unwrap().into_inner().data,
        b"abc"
    );
    assert!(c.begin_put(auth(put(2, "a"), &k.client)).await.is_err());
    let old = seal(&mut d, begin(&mut c, &k, put(2, "unpublished")).await).await;
    c.register_receipt(auth(old.clone(), &k.client))
        .await
        .unwrap();
    let cancel = seal(&mut d, begin(&mut c, &k, put(3, "lost")).await).await;
    begin(&mut c, &k, put(4, "absent")).await;
    drop(d);
    n.shutdown().await.unwrap();
    let prior = current(&mut c, &k).await;
    let frozen = prepare(&mut c, &k, Some(prior.clone())).await;
    assert!(
        c.prepare_mount(auth(
            Prepare {
                volume: Some(disk()),
                previous: Some(prior)
            },
            &k.admin
        ))
        .await
        .is_err()
    );
    assert!(c.complete_put(auth(old.clone(), &k.client)).await.is_err());
    assert!(
        c.open(auth(Key { key: "a".into() }, &k.client))
            .await
            .is_err()
    );
    drop(c);
    h.shutdown().await.unwrap();

    let h = start_native(cfg, k.clone()).await.unwrap();
    let mut c = connect(&h).await;
    assert_eq!(current(&mut c, &k).await, frozen);
    let n = open_datanode::start(node(&dir, &h, &k), frozen)
        .await
        .unwrap();
    let mut d = data(&n).await;
    assert!(d.read(first).await.is_err());
    assert_eq!(
        d.read(open(&mut c, &k, "a").await)
            .await
            .unwrap()
            .into_inner()
            .data,
        b"abc"
    );
    assert!(c.complete_put(auth(old, &k.client)).await.is_err());
    assert!(c.complete_put(auth(cancel, &k.client)).await.is_err());
    for id in [3, 4] {
        assert_eq!(status(&mut c, &k, id).await.phase(), Phase::Cancelled);
    }
    assert_eq!(status(&mut c, &k, 2).await.phase(), Phase::Registered);
    let fresh = seal(&mut d, begin(&mut c, &k, put(2, "unpublished")).await).await;
    c.complete_put(auth(fresh, &k.client)).await.unwrap();
    let one = seal(
        &mut d,
        begin(
            &mut c,
            &k,
            Put {
                expected_revision: 1,
                ..put(5, "a")
            },
        )
        .await,
    )
    .await;
    let two = seal(
        &mut d,
        begin(
            &mut c,
            &k,
            Put {
                expected_revision: 1,
                ..put(6, "a")
            },
        )
        .await,
    )
    .await;
    c.complete_put(auth(one, &k.client)).await.unwrap();
    assert!(c.complete_put(auth(two, &k.client)).await.is_err());
    assert_eq!(
        open(&mut c, &k, "a")
            .await
            .plan
            .unwrap()
            .record
            .unwrap()
            .put
            .unwrap()
            .request_id,
        5u128.to_be_bytes()
    );
    drop(d);
    n.shutdown().await.unwrap();
    let prior = current(&mut c, &k).await;
    let frozen = prepare(&mut c, &k, Some(prior)).await;
    let n = open_datanode::start(node(&dir, &h, &k), frozen)
        .await
        .unwrap();
    assert_eq!(status(&mut c, &k, 6).await.phase(), Phase::Cancelled);
    let mut d = data(&n).await;
    assert_eq!(
        d.read(open(&mut c, &k, "unpublished").await)
            .await
            .unwrap()
            .into_inner()
            .data,
        b"abc"
    );
    drop((c, d));
    n.shutdown().await.unwrap();
    h.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn frozen_after_election_missing_registered_data_rejected() {
    let root = tempfile::tempdir().unwrap();
    let k = roles();
    let listeners: Vec<_> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let mut cfg = config(root.path());
    cfg.master_addr.clear();
    for (i, l) in listeners.iter().enumerate() {
        cfg.raft.peers.insert(i as u64 + 1, l.local_addr().unwrap());
    }
    drop(listeners);
    let mut voters = BTreeMap::new();
    for id in 1..=3 {
        cfg.raft.node_id = id;
        cfg.data_dir = root.path().join(format!("voter{id}"));
        voters.insert(id, start_native(cfg.clone(), k.clone()).await.unwrap());
    }
    let id = leader(&voters).await;
    let mut c = connect(&voters[&id]).await;
    let dir = root.path().join("disk");
    let n = open_datanode::start(
        node(&dir, &voters[&id], &k),
        prepare(&mut c, &k, None).await,
    )
    .await
    .unwrap();
    let mut d = data(&n).await;
    let stale = c
        .reserve_puts(auth(slots(&[2]), &k.client))
        .await
        .unwrap()
        .into_inner()
        .grants
        .remove(0);
    let proof = seal(&mut d, begin(&mut c, &k, put(1, "pending")).await).await;
    c.register_receipt(auth(proof.clone(), &k.client))
        .await
        .unwrap();
    drop(d);
    n.shutdown().await.unwrap();
    let old = current(&mut c, &k).await;
    let frozen = prepare(&mut c, &k, Some(old.clone())).await;
    drop(c);
    voters.remove(&id).unwrap().shutdown().await.unwrap();
    let id = leader(&voters).await;
    let h = &voters[&id];
    let mut c = connect(h).await;
    assert_eq!(current(&mut c, &k).await, frozen);
    assert_eq!(
        c.begin_put(auth(put(2, "b"), &k.client))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    assert!(
        c.record_reclaim(auth(
            RecordReclaimRequest {
                expected: old.state,
                next: Some(ReclaimPoint {
                    sequence: 1,
                    digest: vec![1; 32]
                })
            },
            &k.node
        ))
        .await
        .is_err()
    );
    let missing = root.path().join("missing");
    let s = open_volume::Session {
        volume: open_volume::VolumeId {
            cluster: Uuid::from_bytes([1; 16]),
            disk: Uuid::from_bytes([2; 16]),
            generation: 1,
        },
        mount: 1,
        incarnation: 1,
    };
    drop(Volume::format_log(&missing, s).unwrap());
    let err = open_datanode::start(node(&missing, h, &k), frozen.clone())
        .await
        .err()
        .unwrap();
    assert!(err.to_string().contains("inventory mismatch"), "{err:?}");
    assert_eq!(current(&mut c, &k).await, frozen);
    let n = open_datanode::start(node(&dir, h, &k), frozen)
        .await
        .unwrap();
    assert!(c.complete_put(auth(proof, &k.client)).await.is_err());
    let mut d = data(&n).await;
    assert_eq!(status(&mut c, &k, 2).await.phase(), Phase::Cancelled);
    assert!(
        d.put_object(reserved_write(&stale, put(2, "stale")))
            .await
            .is_err()
    );
    let fresh = c
        .reserve_puts(auth(slots(&[3]), &k.client))
        .await
        .unwrap()
        .into_inner()
        .grants
        .remove(0);
    d.put_object(reserved_write(&fresh, put(3, "after-election")))
        .await
        .unwrap();
    assert_eq!(status(&mut c, &k, 3).await.phase(), Phase::Published);
    let receipt = seal(&mut d, begin(&mut c, &k, put(1, "pending")).await).await;
    c.complete_put(auth(receipt, &k.client)).await.unwrap();
    assert_eq!(
        d.read(open(&mut c, &k, "pending").await)
            .await
            .unwrap()
            .into_inner()
            .data,
        b"abc"
    );
    drop((c, d));
    n.shutdown().await.unwrap();
    for (_, node) in voters {
        node.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_replaces_all_native_rows_and_paginated_recovery() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("disk");
    let k = roles();
    let h = start_native(config(&root.path().join("m")), k.clone())
        .await
        .unwrap();
    let mut c = connect(&h).await;
    let n = open_datanode::start(node(&dir, &h, &k), prepare(&mut c, &k, None).await)
        .await
        .unwrap();
    let mut d = data(&n).await;
    let proof = seal(&mut d, begin(&mut c, &k, put(1, "kept")).await).await;
    c.complete_put(auth(proof, &k.client)).await.unwrap();
    let count = open_proto::native::PAGE as u128 + 3;
    for i in 2..=count {
        begin(&mut c, &k, put(i, "pending")).await;
    }
    drop(d);
    n.shutdown().await.unwrap();
    let prior = current(&mut c, &k).await;
    let m = prepare(&mut c, &k, Some(prior)).await;
    let first = c
        .inventory(auth(
            PageRequest {
                mount: Some(m.clone()),
                after: vec![],
            },
            &k.node,
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(first.records.len(), open_proto::native::PAGE);
    assert!(!first.next.is_empty());
    let snap = h.store.clone().build_snapshot().await.unwrap();
    let mut copy = backend::Store::open(MetaBackend::RocksDb, &root.path().join("copy")).unwrap();
    copy.commit(
        BTreeMap::from([
            (b"native/v1/stale".to_vec(), vec![0]),
            (b"below-d".to_vec(), vec![0]),
        ]),
        false,
    )
    .unwrap();
    copy.install_snapshot(&snap.meta, snap.snapshot)
        .await
        .unwrap();
    let rows = |store: &backend::Store| {
        store
            .backend
            .scan(backend::REPLICATED_START, b"", usize::MAX)
            .unwrap()
    };
    assert_eq!(rows(&copy), rows(&h.store));
    assert!(rows(&copy).contains_key(crate::native::GATE));
    // An unconfirmed local mount must be recoverable with a fresh epoch.
    let mut altered = m.clone();
    altered.inventory_hash[3] ^= 1;
    assert!(
        open_datanode::start(node(&dir, &h, &k), altered)
            .await
            .is_err()
    );
    let n = open_datanode::start(node(&dir, &h, &k), m).await.unwrap();
    assert_eq!(status(&mut c, &k, count).await.phase(), Phase::Cancelled);
    let mut d = data(&n).await;
    assert_eq!(
        d.read(open(&mut c, &k, "kept").await)
            .await
            .unwrap()
            .into_inner()
            .data,
        b"abc"
    );
    drop((c, d));
    n.shutdown().await.unwrap();
    h.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn grouped_conditional_publications_have_distinct_results() {
    use crate::{
        native::Mutation,
        tree::{Command, Reply},
    };
    let root = tempfile::tempdir().unwrap();
    let k = roles();
    let h = start_native(config(&root.path().join("m")), k.clone())
        .await
        .unwrap();
    let mut c = connect(&h).await;
    let frozen = prepare(&mut c, &k, None).await;
    let n = open_datanode::start(node(&root.path().join("data"), &h, &k), frozen.clone())
        .await
        .unwrap();
    assert!(c.confirm_mount(auth(frozen, &k.node)).await.is_err());
    let mut d = data(&n).await;
    let a = seal(&mut d, begin(&mut c, &k, put(1, "winner")).await)
        .await
        .plan
        .unwrap();
    let b = seal(&mut d, begin(&mut c, &k, put(2, "winner")).await)
        .await
        .plan
        .unwrap();
    let ops = vec![
        Mutation::Receipt {
            plan: a.clone(),
            publish: true,
        },
        Mutation::Receipt {
            plan: b,
            publish: true,
        },
        Mutation::Receipt {
            plan: a,
            publish: true,
        },
        Mutation::Begin(put(3, "winner")),
        Mutation::Begin(Put {
            expected_revision: 1,
            ..put(3, "winner")
        }),
        Mutation::Begin(put(3, "other")),
    ];
    // Force the collision into a single real log entry independent of scheduling.
    let bytes = h.store.proposal(Command::NativeBatch(ops)).unwrap();
    let response = h.node.client_write(bytes.into()).await.unwrap();
    let outcome = backend::decode::<tree::Outcome>(&response.data)
        .unwrap()
        .unwrap();
    let Reply::NativeBatch(rows) = outcome else {
        panic!("expected batch")
    };
    assert_eq!(
        rows.iter().map(|row| row.is_ok()).collect::<Vec<_>>(),
        [true, false, true, false, true, false]
    );
    assert_eq!(rows[0], rows[2]);
    assert_eq!(status(&mut c, &k, 1).await.phase(), Phase::Published);
    assert_eq!(status(&mut c, &k, 2).await.phase(), Phase::Pending);
    assert_eq!(
        status(&mut c, &k, 3).await.put.unwrap().expected_revision,
        1
    );
    assert_eq!(
        open(&mut c, &k, "winner")
            .await
            .plan
            .unwrap()
            .record
            .unwrap()
            .put
            .unwrap()
            .request_id,
        1_u128.to_be_bytes()
    );
    drop((c, d));
    n.shutdown().await.unwrap();
    h.shutdown().await.unwrap();
}

fn slots(ids: &[u128]) -> Reservation {
    Reservation {
        request_ids: ids.iter().map(|id| id.to_be_bytes().to_vec()).collect(),
    }
}

fn reserved_write(grant: &Proof, p: Put) -> ReservedWrite {
    ReservedWrite {
        grant: Some(grant.clone()),
        put: Some(p),
        data: b"abc".to_vec(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reserved_put_and_split_publish_recover_unbound_and_rejected_slots() {
    let root = tempfile::tempdir().unwrap();
    let cfg = config(&root.path().join("meta"));
    let k = roles();
    let dir = root.path().join("volume");
    let h = start_native(cfg.clone(), k.clone()).await.unwrap();
    let mut c = connect(&h).await;
    let n = open_datanode::start(node(&dir, &h, &k), prepare(&mut c, &k, None).await)
        .await
        .unwrap();
    let mut d = data(&n).await;
    assert_eq!(
        c.reserve_puts(auth(slots(&[1]), &k.node))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    for invalid in [
        slots(&[]),
        slots(&[0]),
        slots(&[9, 9]),
        slots(&(1..=129).collect::<Vec<_>>()),
    ] {
        assert!(c.reserve_puts(auth(invalid, &k.client)).await.is_err());
    }
    let ids = slots(&[1, 2, 3, 4, 5, 6]);
    let grants = c
        .reserve_puts(auth(ids.clone(), &k.client))
        .await
        .unwrap()
        .into_inner()
        .grants;
    assert_eq!(grants.len(), 6);
    assert_eq!(h.native_proposals(), 1);
    assert_eq!(
        grants,
        c.reserve_puts(auth(ids, &k.client))
            .await
            .unwrap()
            .into_inner()
            .grants
    );
    assert!(
        c.begin_put(auth(put(1, "object"), &k.client))
            .await
            .is_err()
    );
    let a = reserved_write(&grants[0], put(1, "object"));
    let mut forged = a.clone();
    forged.grant.as_mut().unwrap().tag[0] ^= 1;
    assert!(d.put_object(forged).await.is_err());
    assert!(
        d.put_object(reserved_write(&grants[0], put(2, "object")))
            .await
            .is_err()
    );
    assert!(
        c.complete_put(auth(grants[0].clone(), &k.client))
            .await
            .is_err()
    );
    assert_eq!(n.stats().successful_requests, 0);
    let before = h.native_proposals();
    let reply = d.put_object(a.clone()).await.unwrap().into_inner();
    assert_eq!(h.native_proposals(), before + 1);
    assert_eq!(reply.record.as_ref().unwrap().phase(), Phase::Published);
    assert_eq!(reply, d.put_object(a.clone()).await.unwrap().into_inner());
    assert!(
        d.put_object(reserved_write(&grants[0], put(1, "altered")))
            .await
            .is_err()
    );
    assert!(
        c.reserve_puts(auth(slots(&[7, 1]), &k.client))
            .await
            .is_err()
    );
    assert_eq!(
        c.get_operation(auth(
            OperationId {
                request_id: 7_u128.to_be_bytes().to_vec()
            },
            &k.client
        ))
        .await
        .unwrap_err()
        .code(),
        Code::NotFound
    );
    // A future precondition fails now. The same request must not start
    // succeeding once a different writer advances the head to revision 2.
    let conflict = reserved_write(
        &grants[1],
        Put {
            expected_revision: 2,
            ..put(2, "object")
        },
    );
    assert_eq!(
        d.put_object(conflict.clone()).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    assert_eq!(status(&mut c, &k, 2).await.phase(), Phase::Rejected);
    let update = reserved_write(
        &grants[2],
        Put {
            expected_revision: 1,
            ..put(3, "object")
        },
    );
    let receipt = d.seal_reserved(update).await.unwrap().into_inner();
    assert!(
        c.register_receipt(auth(receipt.clone(), &k.client))
            .await
            .is_err()
    );
    assert!(
        c.publish_reserved(auth(receipt.clone(), &k.client))
            .await
            .is_err()
    );
    assert_eq!(status(&mut c, &k, 3).await.phase(), Phase::Reserved);
    c.complete_put(auth(receipt, &k.client)).await.unwrap();
    assert_eq!(
        d.put_object(conflict).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    assert_eq!(reply, d.put_object(a.clone()).await.unwrap().into_inner());
    assert_eq!(
        open(&mut c, &k, "object")
            .await
            .plan
            .unwrap()
            .record
            .unwrap()
            .put
            .unwrap()
            .request_id,
        3_u128.to_be_bytes()
    );

    // Abandon a sealed payload, an unused slot and a normal staged request.
    let stray = d
        .seal_reserved(reserved_write(&grants[3], put(4, "stray")))
        .await
        .unwrap()
        .into_inner();
    let normal = begin(&mut c, &k, put(7, "staged")).await;
    assert!(
        d.put_object(reserved_write(&normal, put(7, "staged")))
            .await
            .is_err()
    );
    assert!(
        c.open(auth(
            Key {
                key: "stray".into()
            },
            &k.client
        ))
        .await
        .is_err()
    );
    drop((c, d));
    n.shutdown().await.unwrap();
    h.shutdown().await.unwrap();

    let h = start_native(cfg, k.clone()).await.unwrap();
    let mut c = connect(&h).await;
    let prev = current(&mut c, &k).await;
    let frozen = prepare(&mut c, &k, Some(prev)).await;
    assert!(c.reserve_puts(auth(slots(&[8]), &k.client)).await.is_err());
    let n = open_datanode::start(node(&dir, &h, &k), frozen)
        .await
        .unwrap();
    let mut d = data(&n).await;
    assert!(d.put_object(a).await.is_err());
    assert!(c.complete_put(auth(stray, &k.client)).await.is_err());
    assert!(c.reserve_puts(auth(slots(&[4]), &k.client)).await.is_err());
    for i in [4, 5, 6, 7] {
        assert_eq!(status(&mut c, &k, i).await.phase(), Phase::Cancelled);
    }
    assert_eq!(status(&mut c, &k, 2).await.phase(), Phase::Rejected);
    assert_eq!(
        d.read(open(&mut c, &k, "object").await)
            .await
            .unwrap()
            .into_inner()
            .data,
        b"abc"
    );
    drop(d);
    n.shutdown().await.unwrap();
    let prior = current(&mut c, &k).await;
    let frozen = prepare(&mut c, &k, Some(prior)).await;
    let n = open_datanode::start(node(&dir, &h, &k), frozen)
        .await
        .unwrap();
    drop(c);
    n.shutdown().await.unwrap();
    h.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reserved_put_does_not_ack_local_seal_if_metastore_is_down() {
    let root = tempfile::tempdir().unwrap();
    let cfg = config(&root.path().join("meta"));
    let k = roles();
    let dir = root.path().join("volume");
    let h = start_native(cfg.clone(), k.clone()).await.unwrap();
    let mut c = connect(&h).await;
    let n = open_datanode::start(node(&dir, &h, &k), prepare(&mut c, &k, None).await)
        .await
        .unwrap();
    let mut d = data(&n).await;
    let req = slots(&(1..=128).collect::<Vec<_>>());
    let grants = c
        .reserve_puts(auth(req, &k.client))
        .await
        .unwrap()
        .into_inner()
        .grants;
    let ok = reserved_write(&grants[0], put(1, "visible"));
    d.put_object(ok).await.unwrap();
    let committed = n.stats().successful_requests;
    drop(c);
    h.shutdown().await.unwrap();

    let pending = reserved_write(&grants[127], put(128, "offline"));
    let result = tokio::time::timeout(std::time::Duration::from_secs(5), d.put_object(pending))
        .await
        .expect("publish should report lost MetaStore");
    assert!(result.is_err());
    assert_eq!(n.stats().successful_requests, committed + 1);
    drop(d);
    n.shutdown().await.unwrap();
    let h = start_native(cfg, k.clone()).await.unwrap();
    let mut c = connect(&h).await;
    assert_eq!(status(&mut c, &k, 128).await.phase(), Phase::Reserved);
    let prior = current(&mut c, &k).await;
    let freeze = prepare(&mut c, &k, Some(prior)).await;
    let n = open_datanode::start(node(&dir, &h, &k), freeze)
        .await
        .unwrap();
    assert_eq!(status(&mut c, &k, 128).await.phase(), Phase::Cancelled);
    assert_eq!(
        c.open(auth(
            Key {
                key: "offline".into()
            },
            &k.client
        ))
        .await
        .unwrap_err()
        .code(),
        Code::NotFound
    );
    let mut d = data(&n).await;
    assert_eq!(
        d.read(open(&mut c, &k, "visible").await)
            .await
            .unwrap()
            .into_inner()
            .data,
        b"abc"
    );
    drop((c, d));
    n.shutdown().await.unwrap();
    h.shutdown().await.unwrap();
}
mod build;
mod pipeline;
