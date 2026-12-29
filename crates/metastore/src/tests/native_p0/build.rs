use super::*;
use open_proto::native::{MAX_BODY, MAX_BUILD_BATCH, MAX_BUILD_FILES, Purpose, build_digest};
use sha2::{Digest, Sha256};

fn manifest(id: u128, rev: u64, n: usize) -> BuildManifest {
    BuildManifest {
        spec: Some(BuildSpec {
            build_id: id.to_be_bytes().to_vec(),
            name: "cargo/debug".into(),
            expected_revision: rev,
        }),
        files: (0..n)
            .map(|i| put(id * 10000 + i as u128, &format!("deps/f-{i:04}")))
            .collect(),
    }
}

fn key() -> Key {
    Key {
        key: "cargo/debug".into(),
    }
}

async fn stage(c: &mut Meta, d: &mut Data, k: &NativeAuth, m: BuildManifest) -> BuildCommit {
    let view = c
        .begin_build(auth(m.clone(), &k.client))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(view.state.unwrap().digest, build_digest(&m).unwrap());
    assert_eq!(view.grants.len(), m.files.len());
    let mut receipts = Vec::new();
    for grant in view.grants {
        receipts.push(seal(d, grant).await);
    }
    BuildCommit {
        spec: m.spec,
        receipts,
    }
}

async fn commit(mut c: Meta, k: &NativeAuth, req: BuildCommit) -> BuildState {
    c.commit_build(auth(req, &k.client))
        .await
        .unwrap()
        .into_inner()
}

async fn decision(c: &mut Meta, k: &NativeAuth, id: u128) -> BuildState {
    c.get_build(auth(
        OperationId {
            request_id: id.to_be_bytes().to_vec(),
        },
        &k.client,
    ))
    .await
    .unwrap()
    .into_inner()
}

async fn view(c: &mut Meta, k: &NativeAuth) -> BuildView {
    c.open_build(auth(key(), &k.client))
        .await
        .unwrap()
        .into_inner()
}

#[test]
fn canonical_paths_and_identity() {
    let m = manifest(1, 0, 2);
    assert!(build_digest(&m).is_some());
    for path in [
        "",
        ".",
        "/x",
        "deps/../x",
        "r//s",
        "x/",
        "./x",
        "x\\y",
        "a\0b",
        "deps/f-0000",
        "deps/f-0000/child",
    ] {
        let mut bad = m.clone();
        bad.files[1].key = path.into();
        assert!(build_digest(&bad).is_none(), "{path:?}");
    }
    let mut bad = m.clone();
    bad.files[1].request_id = m.files[0].request_id.clone();
    assert!(build_digest(&bad).is_none());
    let mut bad = m;
    bad.files.swap(0, 1);
    assert!(build_digest(&bad).is_none());
    assert!(build_digest(&manifest(1, 0, 0)).is_none());
    assert!(build_digest(&manifest(1, 0, MAX_BUILD_FILES + 1)).is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn atomic_publication_receipt_checks_and_conditional_race() {
    let tmp = tempfile::tempdir().unwrap();
    let k = roles();
    let h = start_native(config(&tmp.path().join("m")), k.clone())
        .await
        .unwrap();
    let mut c = connect(&h).await;
    let n = open_datanode::start(
        node(&tmp.path().join("v"), &h, &k),
        prepare(&mut c, &k, None).await,
    )
    .await
    .unwrap();
    let mut d = data(&n).await;
    let m = manifest(1, 0, 3);
    assert!(c.begin_build(auth(m.clone(), &k.node)).await.is_err());
    let a = stage(&mut c, &mut d, &k, m.clone()).await;
    assert_eq!(h.native_proposals(), 1);
    assert_eq!(
        c.open_build(auth(key(), &k.client))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    assert!(
        c.complete_put(auth(a.receipts[0].clone(), &k.client))
            .await
            .is_err()
    );
    assert!(
        c.register_receipt(auth(a.receipts[0].clone(), &k.client))
            .await
            .is_err()
    );
    assert!(
        c.begin_put(auth(m.files[0].clone(), &k.client))
            .await
            .is_err()
    );
    assert!(
        c.reserve_puts(auth(slots(&[10000]), &k.client))
            .await
            .is_err()
    );
    assert!(
        c.begin_build(auth(manifest(1, 0, 2), &k.client))
            .await
            .is_err()
    );
    let mut collision = manifest(9, 0, 2);
    collision.files[1].request_id = m.files[1].request_id.clone();
    assert!(c.begin_build(auth(collision, &k.client)).await.is_err());
    assert!(
        c.get_build(auth(
            OperationId {
                request_id: 9u128.to_be_bytes().to_vec()
            },
            &k.client
        ))
        .await
        .is_err()
    );
    let mut partial = a.clone();
    partial.receipts.pop();
    let mut forged = a.clone();
    forged.receipts[0].tag[0] ^= 1;
    let mut duplicate = a.clone();
    duplicate.receipts[1] = duplicate.receipts[0].clone();
    let mut reordered = a.clone();
    reordered.receipts.swap(0, 2);
    let other = stage(&mut c, &mut d, &k, manifest(9, 0, 2)).await;
    let mut mix = a.clone();
    mix.receipts[1] = other.receipts[1].clone();
    for bad in [partial, forged, duplicate, reordered, mix] {
        assert!(c.commit_build(auth(bad, &k.client)).await.is_err());
        assert_eq!(decision(&mut c, &k, 1).await.phase(), Phase::Pending);
        assert_eq!(
            c.open_build(auth(key(), &k.client))
                .await
                .unwrap_err()
                .code(),
            Code::NotFound
        );
    }
    let published = commit(c.clone(), &k, a.clone()).await;
    assert_eq!(published.phase(), Phase::Published);
    let pinned = view(&mut c, &k).await;
    assert_eq!(pinned.grants.len(), 3);
    assert!(
        c.open(auth(
            Key {
                key: m.files[0].key.clone()
            },
            &k.client
        ))
        .await
        .is_err()
    );
    let x = stage(&mut c, &mut d, &k, manifest(2, 1, 2)).await;
    let y = stage(&mut c, &mut d, &k, manifest(3, 1, 4)).await;
    assert_eq!(pinned, view(&mut c, &k).await);
    let (rx, ry) = tokio::join!(
        commit(c.clone(), &k, x.clone()),
        commit(c.clone(), &k, y.clone())
    );
    let (winner, loser) = if rx.phase() == Phase::Published {
        (&rx, &ry)
    } else {
        (&ry, &rx)
    };
    assert_eq!(winner.phase(), Phase::Published);
    assert_eq!(loser.phase(), Phase::Rejected);
    assert_eq!(rx, commit(c.clone(), &k, x).await);
    assert_eq!(ry, commit(c.clone(), &k, y).await);
    assert_eq!(published, commit(c.clone(), &k, a).await);
    assert_eq!(decision(&mut c, &k, 1).await, published);
    let now = view(&mut c, &k).await;
    assert_eq!(now.state.as_ref(), Some(winner));
    assert_eq!(now.grants.len(), winner.count as usize);
    for g in pinned.grants {
        assert_eq!(d.read(g).await.unwrap().into_inner().data, b"abc");
    }
    let late = c
        .abort_build(auth(
            BuildAbort {
                build_id: 1u128.to_be_bytes().to_vec(),
                digest: published.digest,
            },
            &k.client,
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(late.phase(), Phase::Published);
    drop((c, d));
    n.shutdown().await.unwrap();
    h.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batch_read_checks_all_grants_and_limits_and_preserves_order() {
    let tmp = tempfile::tempdir().unwrap();
    let k = roles();
    let h = start_native(config(&tmp.path().join("m")), k.clone())
        .await
        .unwrap();
    let mut c = connect(&h).await;
    let n = open_datanode::start(
        node(&tmp.path().join("v"), &h, &k),
        prepare(&mut c, &k, None).await,
    )
    .await
    .unwrap();
    let mut d = data(&n).await;
    let bodies = [vec![1], vec![2; MAX_BODY - 1], vec![3; 5]];
    let mut m = manifest(7, 0, bodies.len());
    for (p, bytes) in m.files.iter_mut().zip(&bodies) {
        p.length = bytes.len() as u32;
        p.sha256 = Sha256::digest(bytes).to_vec();
    }
    let grants = c
        .begin_build(auth(m.clone(), &k.client))
        .await
        .unwrap()
        .into_inner()
        .grants;
    let mut receipts = Vec::new();
    for (grant, bytes) in grants.into_iter().zip(&bodies) {
        receipts.push(
            d.seal(Write {
                grant: Some(grant),
                data: bytes.clone(),
            })
            .await
            .unwrap()
            .into_inner(),
        );
    }
    let receipt = receipts[0].clone();
    let result = commit(
        c.clone(),
        &k,
        BuildCommit {
            spec: m.spec,
            receipts,
        },
    )
    .await;
    assert_eq!(result.phase(), Phase::Published);
    let g = view(&mut c, &k).await.grants;
    let mut forged = g[1].clone();
    forged.tag[0] ^= 1;
    for (grants, code) in [
        (vec![], Code::InvalidArgument),
        (
            vec![g[0].clone(); MAX_BUILD_BATCH + 1],
            Code::InvalidArgument,
        ),
        (g.clone(), Code::InvalidArgument),
        (vec![g[0].clone(), forged], Code::PermissionDenied),
        (vec![g[0].clone(), receipt], Code::PermissionDenied),
    ] {
        assert_eq!(
            d.read_batch(ReadGrants { grants })
                .await
                .unwrap_err()
                .code(),
            code
        );
    }
    let reply = d
        .read_batch(ReadGrants {
            grants: vec![g[1].clone(), g[0].clone()],
        })
        .await
        .unwrap()
        .into_inner()
        .bodies;
    assert_eq!(reply.len(), 2);
    assert_eq!(reply[0].data, bodies[1]);
    assert_eq!(reply[1].data, bodies[0]);
    drop((c, d));
    n.shutdown().await.unwrap();
    h.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recovery_preserves_published_build_and_cancels_unfinished_members() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = config(&tmp.path().join("meta"));
    let k = roles();
    let dir = tmp.path().join("volume");
    let h = start_native(cfg.clone(), k.clone()).await.unwrap();
    let mut c = connect(&h).await;
    let n = open_datanode::start(node(&dir, &h, &k), prepare(&mut c, &k, None).await)
        .await
        .unwrap();
    let mut d = data(&n).await;
    let a = stage(&mut c, &mut d, &k, manifest(1, 0, 130)).await;
    // A second verification chunk must not start a new session or reset
    // the ordering requirement. All failures precede Raft submission.
    let mut mixed = a.clone();
    for proof in &mut mixed.receipts[128..] {
        let mut plan = proof.plan.take().unwrap();
        plan.session.as_mut().unwrap().incarnation += 1;
        *proof = Purpose::Receipt.sign(&k.signing, plan);
    }
    let mut reordered = a.clone();
    reordered.receipts.swap(127, 128);
    let mut forged = a.clone();
    forged.receipts[129].tag[0] ^= 1;
    for (bad, code) in [
        (mixed, Code::FailedPrecondition),
        (reordered, Code::InvalidArgument),
        (forged, Code::PermissionDenied),
    ] {
        assert_eq!(
            c.commit_build(auth(bad, &k.client))
                .await
                .unwrap_err()
                .code(),
            code
        );
    }
    let committed = commit(c.clone(), &k, a).await;
    assert_eq!(committed.phase(), Phase::Published);
    assert_eq!(h.native_proposals(), 2);
    let old = view(&mut c, &k).await;
    let b = stage(&mut c, &mut d, &k, manifest(2, 1, 2)).await;
    let state = decision(&mut c, &k, 2).await;
    let abort = BuildAbort {
        build_id: 2u128.to_be_bytes().to_vec(),
        digest: state.digest,
    };
    let mut wrong = abort.clone();
    wrong.digest[0] ^= 1;
    assert!(c.abort_build(auth(wrong, &k.client)).await.is_err());
    let stopped = c
        .abort_build(auth(abort, &k.client))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(stopped.phase(), Phase::Cancelled);
    assert_eq!(commit(c.clone(), &k, b).await, stopped);
    let pending = stage(&mut c, &mut d, &k, manifest(3, 1, 3)).await;
    let partial = c
        .begin_build(auth(manifest(4, 1, 3), &k.client))
        .await
        .unwrap()
        .into_inner();
    seal(&mut d, partial.grants[0].clone()).await;
    drop((c, d));
    n.shutdown().await.unwrap();
    h.shutdown().await.unwrap();

    let h = start_native(cfg, k.clone()).await.unwrap();
    let mut c = connect(&h).await;
    assert_eq!(decision(&mut c, &k, 1).await, committed);
    let prior = current(&mut c, &k).await;
    let frozen = prepare(&mut c, &k, Some(prior)).await;
    assert!(c.open_build(auth(key(), &k.client)).await.is_err());
    for id in [2, 3, 4] {
        assert_eq!(decision(&mut c, &k, id).await.phase(), Phase::Cancelled);
    }
    let snap = h.store.clone().build_snapshot().await.unwrap();
    let mut copy = backend::Store::open(MetaBackend::RocksDb, &tmp.path().join("copy")).unwrap();
    copy.install_snapshot(&snap.meta, snap.snapshot)
        .await
        .unwrap();
    let rows = |s: &backend::Store| {
        s.backend
            .scan(backend::REPLICATED_START, b"", usize::MAX)
            .unwrap()
    };
    assert_eq!(rows(&copy), rows(&h.store));
    let n = open_datanode::start(node(&dir, &h, &k), frozen)
        .await
        .unwrap();
    assert!(c.commit_build(auth(pending, &k.client)).await.is_err());
    let mut d = data(&n).await;
    assert!(d.read(old.grants[0].clone()).await.is_err());
    let current_view = view(&mut c, &k).await;
    let mixed = ReadGrants {
        grants: vec![current_view.grants[0].clone(), old.grants[1].clone()],
    };
    assert_eq!(
        d.read_batch(mixed).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    assert_eq!(current_view.state, Some(committed));
    assert_eq!(current_view.grants.len(), 130);
    for g in current_view.grants {
        assert_eq!(d.read(g).await.unwrap().into_inner().data, b"abc");
    }
    drop(d);
    n.shutdown().await.unwrap();
    let prior = current(&mut c, &k).await;
    let m = prepare(&mut c, &k, Some(prior)).await;
    let n = open_datanode::start(node(&dir, &h, &k), m).await.unwrap();
    drop(c);
    n.shutdown().await.unwrap();
    h.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_batch_cannot_publish_and_leader_change_preserves_the_winner() {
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
    let first = leader(&voters).await;
    let mut c = connect(&voters[&first]).await;
    let dir = root.path().join("v");
    let n = open_datanode::start(
        node(&dir, &voters[&first], &k),
        prepare(&mut c, &k, None).await,
    )
    .await
    .unwrap();
    let mut d = data(&n).await;
    let m = manifest(1, 0, 32);
    let grants = c
        .begin_build(auth(m.clone(), &k.client))
        .await
        .unwrap()
        .into_inner()
        .grants;
    let writes: Vec<_> = grants
        .into_iter()
        .map(|g| Write {
            grant: Some(g),
            data: b"abc".to_vec(),
        })
        .collect();
    let mut invalid = writes.clone();
    invalid[31] = invalid[0].clone();
    assert!(
        d.seal_build_batch(BuildWrites { writes: invalid })
            .await
            .is_err()
    );
    let normal = begin(&mut c, &k, put(1, "regular")).await;
    assert!(
        d.seal_build_batch(BuildWrites {
            writes: vec![Write {
                grant: Some(normal),
                data: b"abc".to_vec()
            }]
        })
        .await
        .is_err()
    );
    assert_eq!(n.stats().successful_requests, 0);
    let mut bad = writes.clone();
    bad[31].data = b"xyz".to_vec();
    assert!(
        d.seal_build_batch(BuildWrites { writes: bad })
            .await
            .is_err()
    );
    assert_eq!(n.stats().successful_requests, 0);
    assert_eq!(decision(&mut c, &k, 1).await.phase(), Phase::Pending);
    assert_eq!(
        c.open_build(auth(key(), &k.client))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    let verified = d
        .seal_build_batch(BuildWrites { writes })
        .await
        .unwrap()
        .into_inner()
        .receipts;
    assert_eq!(verified.len(), 32);
    let a = BuildCommit {
        spec: m.spec,
        receipts: verified,
    };
    let result = commit(c.clone(), &k, a.clone()).await;
    assert_eq!(result.phase(), Phase::Published);
    let b = stage(&mut c, &mut d, &k, manifest(2, 1, 2)).await;
    drop(c);
    voters.remove(&first).unwrap().shutdown().await.unwrap();
    let next = leader(&voters).await;
    let mut c = connect(&voters[&next]).await;
    assert_eq!(decision(&mut c, &k, 1).await, result);
    assert_eq!(commit(c.clone(), &k, a).await, result);
    assert_eq!(view(&mut c, &k).await.grants.len(), 32);
    assert_eq!(commit(c.clone(), &k, b).await.phase(), Phase::Published);
    let latest = view(&mut c, &k).await;
    assert_eq!(latest.grants.len(), 2);
    for g in latest.grants {
        assert_eq!(d.read(g).await.unwrap().into_inner().data, b"abc");
    }
    drop((d, c));
    n.shutdown().await.unwrap();
    for (_, voter) in voters {
        voter.shutdown().await.unwrap();
    }
}
