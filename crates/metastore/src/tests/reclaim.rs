//! Real gRPC, OpenRaft, RocksDB and open-volume. The test acts as the
//! trusted controller for the one live object and the exclusive disk owner.
use super::*;
use open_common::config::InternalToken;
use open_consensus::openraft::{
    RaftSnapshotBuilder, async_runtime::watch::WatchReceiver, raft::ReadPolicy,
    storage::RaftStateMachine,
};
use open_proto::rpc::{
    internal_request, pb::metastore::v1::volume_control_client::VolumeControlClient,
};
use open_volume as ov;
use std::path::Path;
use tonic::{Code, transport::Channel};

type Client = VolumeControlClient<Channel>;
pub(super) fn config(dir: &Path) -> MetaStoreConfig {
    let mut cfg = MetaStoreConfig {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        backend: MetaBackend::RocksDb,
        data_dir: dir.to_owned(),
        internal_token: InternalToken(ov::Uuid::new_v4().to_string()),
        ..Default::default()
    };
    cfg.raft.peers.insert(1, cfg.listen_addr);
    cfg
}
fn session() -> VolumeSession {
    VolumeSession {
        volume: Some(VolumeIdentity {
            cluster: vec![1; 16],
            disk: vec![2; 16],
            generation: 1,
        }),
        incarnation: 1,
        mount: 1,
    }
}

async fn client(h: &MetaStoreHandle) -> Client {
    let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{}", h.addr()))
        .unwrap()
        .connect_timeout(Duration::from_secs(2))
        .timeout(Duration::from_secs(5));
    Client::new(endpoint.connect().await.unwrap())
}
fn point(p: ov::ReclaimToken) -> ReclaimPoint {
    ReclaimPoint {
        sequence: p.sequence,
        digest: p.digest.to_vec(),
    }
}

fn cas(expected: &VolumeState, seq: u64, byte: u8) -> RecordReclaimRequest {
    RecordReclaimRequest {
        expected: Some(expected.clone()),
        next: Some(ReclaimPoint {
            sequence: seq,
            digest: vec![byte; 32],
        }),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn opt_in_and_authentication() {
    let root = tempfile::tempdir().unwrap();
    let cfg = config(root.path());
    let token = &InternalToken(ov::Uuid::new_v4().to_string());
    let normal = start(cfg.clone()).await.unwrap();
    let mut c = client(&normal).await;
    assert_eq!(
        c.register_volume(internal_request(session(), token))
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented
    );
    drop(c);
    normal.shutdown().await.unwrap();
    let mut bad = cfg.clone();
    bad.backend = MetaBackend::Memory;
    assert!(start_with_volume_control(bad, token.clone()).await.is_err());
    assert!(
        start_with_volume_control(cfg.clone(), Default::default())
            .await
            .is_err()
    );
    assert!(
        start_with_volume_control(cfg.clone(), cfg.internal_token.clone())
            .await
            .is_err()
    );
    let h = start_with_volume_control(cfg.clone(), token.clone())
        .await
        .unwrap();
    let mut c = client(&h).await;
    assert_eq!(
        c.register_volume(session()).await.unwrap_err().code(),
        Code::Unauthenticated
    );
    assert_eq!(
        c.register_volume(internal_request(session(), &cfg.internal_token))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    let id = session().volume.unwrap();
    assert_eq!(
        c.get_volume(internal_request(id.clone(), token))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    let mut bad_id = id.clone();
    bad_id.disk.pop();
    assert_eq!(
        c.get_volume(internal_request(bad_id, token))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    let first = c
        .register_volume(internal_request(session(), token))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(first.reclaim, Some(point(Default::default())));
    assert_eq!(
        c.register_volume(internal_request(session(), token))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    let mut malformed = cas(&first, 1, 3);
    malformed.next.as_mut().unwrap().digest.pop();
    assert_eq!(
        c.record_reclaim(internal_request(malformed, token))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        c.record_reclaim(internal_request(cas(&first, 2, 9), token))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    let mut other = c.clone();
    let (a, b) = tokio::join!(
        c.record_reclaim(internal_request(cas(&first, 1, 2), token)),
        other.record_reclaim(internal_request(cas(&first, 1, 3), token)),
    );
    let (winner, loser) = match (a, b) {
        (Ok(a), Err(b)) | (Err(b), Ok(a)) => (a.into_inner(), b),
        _ => panic!("exactly one CAS must win"),
    };
    assert_eq!(loser.code(), Code::FailedPrecondition);
    assert_eq!(
        c.advance_mount(internal_request(first, token))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    let next = c
        .record_reclaim(internal_request(cas(&winner, 2, 4), token))
        .await
        .unwrap()
        .into_inner();
    let mut false_previous = winner.clone();
    false_previous.reclaim.as_mut().unwrap().digest.fill(6);
    assert_eq!(
        c.record_reclaim(internal_request(cas(&false_previous, 2, 4), token))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    let mut wrong_generation = id.clone();
    wrong_generation.generation += 1;
    assert_eq!(
        c.get_volume(internal_request(wrong_generation, token))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    // Capture a real replicated row, then install into a separate state machine.
    let snap = h.store.clone().build_snapshot().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut restored = backend::Store::open(MetaBackend::RocksDb, dir.path()).unwrap();
    restored
        .commit(
            BTreeMap::from([(b"volume/v1/stale".to_vec(), vec![0])]),
            false,
        )
        .unwrap();
    restored
        .install_snapshot(&snap.meta, snap.snapshot)
        .await
        .unwrap();
    let rows = |s: &backend::Store| s.backend.scan(b"volume/", b"volume/", 10).unwrap();
    assert_eq!(rows(&h.store).len(), 1);
    assert_eq!(rows(&restored), rows(&h.store));
    drop((c, other));
    h.shutdown().await.unwrap();
    let h = start_with_volume_control(cfg.clone(), token.clone())
        .await
        .unwrap();
    let mut c = client(&h).await;
    assert_eq!(
        c.get_volume(internal_request(id, token))
            .await
            .unwrap()
            .into_inner(),
        next
    );
    drop(c);
    h.shutdown().await.unwrap();
}

pub(super) async fn leader(nodes: &BTreeMap<u64, MetaStoreHandle>) -> u64 {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let candidate = nodes
                .values()
                .next()
                .unwrap()
                .node
                .metrics()
                .borrow_watched()
                .current_leader;
            if let Some(id) = candidate
                && nodes.contains_key(&id)
                && nodes
                    .values()
                    .all(|h| h.node.metrics().borrow_watched().current_leader == candidate)
                && nodes[&id]
                    .node
                    .get_read_log_id(ReadPolicy::ReadIndex)
                    .await
                    .is_ok()
            {
                return id;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("voters failed to elect a common leader")
}

fn ticket(s: ov::Session) -> ov::Ticket {
    ov::Ticket {
        session: s,
        object: ov::Object {
            allocation: ov::Allocation {
                shard: 1,
                issue: 1,
                id: ov::Uuid::from_u128(11),
            },
            version: ov::Uuid::from_u128(12),
            upload: ov::Uuid::from_u128(13),
            domain: ov::Uuid::from_u128(14),
            ordinal: 0,
            len: 3,
            // SHA-256 of the independent input b"abc".
            sha256: [
                0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea, 0x41, 0x41, 0x40, 0xde, 0x5d, 0xae,
                0x22, 0x23, 0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c, 0xb4, 0x10, 0xff, 0x61,
                0xf2, 0x00, 0x15, 0xad,
            ],
        },
    }
}

fn mount(s: &VolumeSession) -> ov::Session {
    let v = s.volume.as_ref().unwrap();
    ov::Session {
        volume: ov::VolumeId {
            cluster: ov::Uuid::from_slice(&v.cluster).unwrap(),
            disk: ov::Uuid::from_slice(&v.disk).unwrap(),
            generation: v.generation,
        },
        incarnation: s.incarnation,
        mount: s.mount,
    }
}

fn record(
    c: &mut Client,
    token: &InternalToken,
    s: &VolumeSession,
    old: ov::ReclaimToken,
    new: ov::ReclaimToken,
) -> std::result::Result<(), Status> {
    let req = RecordReclaimRequest {
        expected: Some(VolumeState {
            session: Some(s.clone()),
            reclaim: Some(point(old)),
        }),
        next: Some(point(new)),
    };
    let answer = tokio::runtime::Handle::current()
        .block_on(c.record_reclaim(internal_request(req, token)))?
        .into_inner();
    if answer.session.as_ref() != Some(s) || answer.reclaim != Some(point(new)) {
        return Err(Status::failed_precondition(
            "wrong volume or reclaim evidence",
        ));
    }
    Ok(())
}

// The sync callback runs on a blocking thread, never on the async reactor.
// Discard a real committed reply before it reaches the volume on the first call.
async fn reap(
    v: ov::Volume,
    mut c: Client,
    token: InternalToken,
    s: VolumeSession,
    lose_reply: bool,
) {
    tokio::task::spawn_blocking(move || {
        assert_eq!(v.session(), mount(&s));
        let result = v.reap_log(|old, new| {
            record(&mut c, &token, &s, old, new)?;
            if lose_reply {
                return Err(std::io::Error::other("lost committed reply").into());
            }
            Ok(new)
        });
        if lose_reply {
            assert_eq!(result.unwrap_err().to_string(), "lost committed reply");
            assert!(v.is_fenced());
        } else {
            assert_eq!(result.unwrap(), [1]);
            let a = ticket(v.session()).object.allocation;
            assert_eq!(v.read(v.receipt(a).unwrap()).unwrap(), b"abc");
            v.scrub().unwrap();
        }
    })
    .await
    .unwrap();
}

async fn voters(root: &Path, token: &InternalToken) -> BTreeMap<u64, MetaStoreHandle> {
    let mut cfg = config(root);
    let listeners: Vec<_> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    for (i, l) in listeners.iter().enumerate() {
        cfg.raft.peers.insert(i as u64 + 1, l.local_addr().unwrap());
    }
    drop(listeners);
    let mut nodes = BTreeMap::new();
    for id in 1..=3 {
        cfg.raft.node_id = id;
        cfg.data_dir = root.join(id.to_string());
        nodes.insert(
            id,
            start_with_volume_control(cfg.clone(), token.clone())
                .await
                .unwrap(),
        );
    }
    nodes
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_gc_reply_across_real_leader_change() {
    let root = tempfile::tempdir().unwrap();
    let token = InternalToken(ov::Uuid::new_v4().to_string());
    let mut nodes = voters(root.path(), &token).await;
    let old_leader = leader(&nodes).await;
    let mut c = client(&nodes[&old_leader]).await;
    let s = c
        .register_volume(internal_request(session(), &token))
        .await
        .unwrap()
        .into_inner()
        .session
        .unwrap();
    let dir = root.path().join("data");
    let v = ov::Volume::format_log(&dir, mount(&s)).unwrap();
    let input = ticket(v.session());
    let mut expected = ov::Manifest::empty(v.session().volume);
    expected.allocations.insert(
        input.object.allocation,
        ov::Content::verify(input.object, b"abc").unwrap(),
    );
    v.seal(input, b"abc").unwrap();
    v.close_active().unwrap();
    v.compact(&[1]).unwrap();
    let source = dir.join("segments/01/0000000000000001.seg");
    reap(v, c.clone(), token.clone(), s.clone(), true).await;
    assert!(source.exists());
    drop(c);
    nodes.remove(&old_leader).unwrap().shutdown().await.unwrap();
    let mut c = client(&nodes[&leader(&nodes).await]).await;
    let id = s.volume.clone().unwrap();
    let prior = c
        .get_volume(internal_request(id.clone(), &token))
        .await
        .unwrap()
        .into_inner();
    let proof = prior.reclaim.clone().unwrap();
    assert_eq!(proof.sequence, 1);
    let fresh = c
        .advance_mount(internal_request(prior.clone(), &token))
        .await
        .unwrap()
        .into_inner();
    let s = fresh.session.clone().unwrap();
    assert_eq!(s.mount, 2);
    assert_eq!(fresh.reclaim, Some(proof.clone()));
    assert_eq!(
        c.record_reclaim(internal_request(cas(&prior, 2, 7), &token))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    let permit = ov::Permit {
        session: mount(&s),
        expected,
        cancel: Default::default(),
    };
    let witness = ov::ReclaimToken {
        sequence: proof.sequence,
        digest: proof.digest.try_into().unwrap(),
    };
    let v = ov::Volume::open_log(&dir, permit, witness, None).unwrap();
    reap(v, c.clone(), token.clone(), s, false).await;
    assert!(!source.exists());
    assert_eq!(
        c.get_volume(internal_request(id, &token))
            .await
            .unwrap()
            .into_inner(),
        fresh
    );
    drop(c);
    for (_, node) in nodes {
        node.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit same-host three-voter GC timing probe"]
async fn measure_reclaim() {
    let root = tempfile::tempdir().unwrap();
    let token = InternalToken(ov::Uuid::new_v4().to_string());
    let nodes = voters(root.path(), &token).await;
    let mut c = client(&nodes[&leader(&nodes).await]).await;
    let s = c
        .register_volume(internal_request(session(), &token))
        .await
        .unwrap()
        .into_inner()
        .session
        .unwrap();
    let path = root.path().join("data");
    let (mut c, token, s, last) = tokio::task::spawn_blocking(move || {
        let v = ov::Volume::format_log(path, mount(&s)).unwrap();
        let mut last = ov::ReclaimToken::default();
        let mut timings = Vec::new();
        for n in 1..=128 {
            let mut t = ticket(v.session());
            t.object.allocation.id = ov::Uuid::from_u128(100 + n);
            v.seal(t, b"abc").unwrap();
            v.terminate(ov::Grant {
                session: v.session(),
                allocation: t.object.allocation,
                intent: ov::Uuid::from_u128(500 + n),
                action: ov::Action::Retire,
            })
            .unwrap();
            let start = std::time::Instant::now();
            let mut rpc = 0;
            let ids = v
                .reap_log(|old, new| {
                    assert_eq!(old, last);
                    let begin = std::time::Instant::now();
                    record(&mut c, &token, &s, old, new)?;
                    rpc = begin.elapsed().as_nanos();
                    last = new;
                    Ok(new)
                })
                .unwrap();
            timings.push((n, rpc, start.elapsed().as_nanos()));
            assert_eq!(ids, [n as u64]);
            assert_eq!(last.sequence, n as u64);
        }
        v.scrub().unwrap();
        for (n, rpc, total) in timings {
            println!("GC_SAMPLE,{n},{rpc},{total}");
        }
        (c, token, s, last)
    })
    .await
    .unwrap();
    assert_eq!(
        c.get_volume(internal_request(s.volume.unwrap(), &token))
            .await
            .unwrap()
            .into_inner()
            .reclaim,
        Some(point(last))
    );
    drop(c);
    for (_, node) in nodes {
        node.shutdown().await.unwrap();
    }
}
