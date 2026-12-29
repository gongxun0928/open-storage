use super::*;
use std::time::Duration;

async fn receipts(c: &mut Meta, d: &mut Data, k: &NativeAuth, n: u128) -> Vec<Proof> {
    let ids: Vec<_> = (1..=n).collect();
    let grants = c
        .reserve_puts(auth(slots(&ids), &k.client))
        .await
        .unwrap()
        .into_inner()
        .grants;
    let mut proofs = Vec::new();
    for (grant, id) in grants.iter().zip(ids) {
        let name = if id == 3 {
            "key-1".to_owned()
        } else {
            format!("key-{id}")
        };
        proofs.push(
            d.seal_reserved(reserved_write(grant, put(id, &name)))
                .await
                .unwrap()
                .into_inner(),
        );
    }
    proofs
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn ordered_admission_is_bounded_and_does_not_ack_before_apply() {
    let root = tempfile::tempdir().unwrap();
    let k = roles();
    let cfg = config(&root.path().join("meta"));
    for (limit, depth) in [(0, 1), (2, 0), (2, 9), (1, 2)] {
        assert!(
            start_native_pipelined(cfg.clone(), k.clone(), limit, depth)
                .await
                .is_err()
        );
    }
    let h = start_native_pipelined(cfg, k.clone(), 2, 2).await.unwrap();
    let mut c = connect(&h).await;
    let n = open_datanode::start_with_writers(
        node(&root.path().join("disk"), &h, &k),
        prepare(&mut c, &k, None).await,
        2,
    )
    .await
    .unwrap();
    let mut d = data(&n).await;
    let mut batch = receipts(&mut c, &mut d, &k, 6).await;
    batch[5] = batch[0].clone();
    let req = PublishReceipts { receipts: batch };
    assert_eq!(
        c.publish_reserved_batch(auth(req.clone(), &k.client))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    let before = h.native_proposals();
    let gate = h.store.apply_gate.get_or_init(Default::default);
    let mut client = c.clone();
    let request = auth(req, &k.node);
    let publish = tokio::spawn(async move {
        client
            .publish_reserved_batch(request)
            .await
            .unwrap()
            .into_inner()
    });
    gate.entered().await;
    tokio::time::timeout(Duration::from_secs(3), async {
        while h.native_proposals() < before + 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(h.native_proposals(), before + 2);
    assert!(!publish.is_finished());
    gate.release.notify_one();
    for _ in 0..2 {
        gate.entered().await;
        assert!(!publish.is_finished());
        gate.release.notify_one();
    }
    let rows = publish.await.unwrap().results;
    assert_eq!(h.native_proposals(), before + 3);
    assert_eq!(
        rows.iter()
            .map(|r| Code::from_i32(r.code))
            .collect::<Vec<_>>(),
        [
            Code::Ok,
            Code::Ok,
            Code::FailedPrecondition,
            Code::Ok,
            Code::Ok,
            Code::Ok
        ]
    );
    assert_eq!(rows[0], rows[5]);
    assert_eq!(status(&mut c, &k, 3).await.phase(), Phase::Rejected);
    assert_eq!(status(&mut c, &k, 6).await.phase(), Phase::Reserved);
    assert_eq!(
        open(&mut c, &k, "key-1").await.plan.unwrap().record,
        rows[0].record
    );
    drop((c, d));
    n.shutdown().await.unwrap();
    h.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn batch_conflicts_authentication_and_retries_survive_leader_change() {
    let root = tempfile::tempdir().unwrap();
    let k = roles();
    let listeners: Vec<_> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let mut cfg = config(root.path());
    for (i, l) in listeners.iter().enumerate() {
        cfg.raft.peers.insert(i as u64 + 1, l.local_addr().unwrap());
    }
    drop(listeners);
    let mut voters = BTreeMap::new();
    for id in 1..=3 {
        cfg.raft.node_id = id;
        cfg.data_dir = root.path().join(format!("voter{id}"));
        voters.insert(
            id,
            start_native_pipelined(cfg.clone(), k.clone(), 4, 4)
                .await
                .unwrap(),
        );
    }
    let id = leader(&voters).await;
    let mut c = connect(&voters[&id]).await;
    let n = open_datanode::start_with_writers(
        node(&root.path().join("disk"), &voters[&id], &k),
        prepare(&mut c, &k, None).await,
        4,
    )
    .await
    .unwrap();
    let mut d = data(&n).await;
    let mut proofs = receipts(&mut c, &mut d, &k, 16).await;
    for bad in [vec![], vec![proofs[0].clone(); 33]] {
        assert_eq!(
            c.publish_reserved_batch(auth(PublishReceipts { receipts: bad }, &k.node))
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
    }
    proofs[1].tag[0] ^= 1;
    let req = PublishReceipts { receipts: proofs };
    let rows = c
        .publish_reserved_batch(auth(req.clone(), &k.node))
        .await
        .unwrap()
        .into_inner()
        .results;
    for (i, row) in rows.iter().enumerate() {
        let expected = match i {
            1 => Code::PermissionDenied,
            2 => Code::FailedPrecondition,
            _ => Code::Ok,
        };
        assert_eq!(Code::from_i32(row.code), expected);
        assert_eq!(row.record.is_some(), expected == Code::Ok);
    }
    assert_eq!(status(&mut c, &k, 2).await.phase(), Phase::Reserved);
    drop((c, d));
    n.shutdown().await.unwrap();
    voters.remove(&id).unwrap().shutdown().await.unwrap();
    let new = leader(&voters).await;
    let mut c = connect(&voters[&new]).await;
    let retry = c
        .publish_reserved_batch(auth(req, &k.node))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(retry.results, rows);
    assert_eq!(status(&mut c, &k, 3).await.phase(), Phase::Rejected);
    assert_eq!(
        open(&mut c, &k, "key-1").await.plan.unwrap().record,
        rows[0].record
    );
    drop(c);
    for h in voters.into_values() {
        h.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn cancelled_unary_put_can_retry_after_commit_without_a_second_version() {
    let root = tempfile::tempdir().unwrap();
    let k = roles();
    let h = start_native_pipelined(config(&root.path().join("meta")), k.clone(), 8, 4)
        .await
        .unwrap();
    let mut c = connect(&h).await;
    let n = open_datanode::start_with_writers(
        node(&root.path().join("disk"), &h, &k),
        prepare(&mut c, &k, None).await,
        2,
    )
    .await
    .unwrap();
    let mut d = data(&n).await;
    let grant = c
        .reserve_puts(auth(slots(&[1]), &k.client))
        .await
        .unwrap()
        .into_inner()
        .grants
        .remove(0);
    let req = reserved_write(&grant, put(1, "retry"));
    let gate = h.store.apply_gate.get_or_init(Default::default);
    let submit =
        |mut d: Data, req: ReservedWrite| tokio::spawn(async move { d.put_object(req).await });
    let first = submit(d.clone(), req.clone());
    gate.entered().await;
    assert!(!first.is_finished());
    assert_eq!(n.stats().successful_requests, 1);
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    gate.release.notify_one();
    let retry = submit(d.clone(), req);
    gate.entered().await;
    assert!(!retry.is_finished());
    gate.release.notify_one();
    let record = retry.await.unwrap().unwrap().into_inner().record.unwrap();
    assert_eq!(record.phase(), Phase::Published);
    assert_eq!(record, status(&mut c, &k, 1).await);
    let proof = open(&mut c, &k, "retry").await;
    assert_eq!(proof.plan.as_ref().unwrap().record.as_ref(), Some(&record));
    assert_eq!(d.read(proof).await.unwrap().into_inner().data, b"abc");
    drop((c, d));
    n.shutdown().await.unwrap();
    h.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_independent_puts_have_one_winner_and_isolated_errors() {
    let root = tempfile::tempdir().unwrap();
    let k = roles();
    let h = start_native_pipelined(config(&root.path().join("meta")), k.clone(), 32, 4)
        .await
        .unwrap();
    let mut c = connect(&h).await;
    let n = open_datanode::start_with_writers(
        node(&root.path().join("disk"), &h, &k),
        prepare(&mut c, &k, None).await,
        4,
    )
    .await
    .unwrap();
    let d = data(&n).await;
    let ids: Vec<_> = (1..=128).collect();
    let grants = c
        .reserve_puts(auth(slots(&ids), &k.client))
        .await
        .unwrap()
        .into_inner()
        .grants;
    let mut tasks = tokio::task::JoinSet::new();
    for (id, grant) in ids.into_iter().zip(grants) {
        let mut client = d.clone();
        let key = if id <= 64 {
            "winner".into()
        } else {
            format!("unique-{id}")
        };
        let req = reserved_write(&grant, put(id, &key));
        tasks.spawn(async move { (id, client.put_object(req.clone()).await, req) });
    }
    let mut winners = Vec::new();
    let mut failures = 0;
    while let Some(result) = tasks.join_next().await {
        let (id, reply, req) = result.unwrap();
        let row = status(&mut c, &k, id).await;
        match reply {
            Ok(op) => {
                assert_eq!(op.into_inner().record.as_ref(), Some(&row));
                assert_eq!(row.phase(), Phase::Published);
                assert_eq!(row.put, req.put);
                if id <= 64 {
                    winners.push(row);
                }
            }
            Err(e) => {
                assert!(id <= 64);
                assert_eq!(e.code(), Code::FailedPrecondition);
                assert_eq!(row.phase(), Phase::Rejected);
                assert_eq!(
                    d.clone().put_object(req).await.unwrap_err().code(),
                    Code::FailedPrecondition
                );
                failures += 1;
            }
        }
    }
    assert_eq!(failures, 63);
    assert_eq!(winners.len(), 1);
    assert_eq!(
        open(&mut c, &k, "winner").await.plan.unwrap().record,
        winners.pop()
    );
    drop((c, d));
    n.shutdown().await.unwrap();
    h.shutdown().await.unwrap();
}
