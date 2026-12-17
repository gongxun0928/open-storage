use super::*;
use crate::{StateStore, tests::History};
use openraft::{RaftSnapshotBuilder, async_runtime::watch::WatchReceiver};

#[tokio::test]
async fn interrupted_stream_is_discarded_before_install() {
    let dir = tempfile::tempdir().unwrap();
    let incoming = dir.path().join("incoming");
    std::fs::create_dir(&incoming).unwrap();
    let stale = incoming.join("raft-install-aborted");
    std::fs::write(&stale, b"partial").unwrap();
    let cfg = RaftConfig {
        node_id: 1,
        peers: BTreeMap::from([(1, "127.0.0.1:0".parse().unwrap())]),
    };
    let mut store = StateStore::<History>::open(dir.path(), Faults::default()).unwrap();
    let (node, server) = start(&cfg, dir.path(), store.clone()).await.unwrap();
    assert!(!stale.exists());
    let id = node.client_write(vec![7].into()).await.unwrap().log_id;
    let snap = store.build_snapshot().await.unwrap();
    let vote = node.metrics().borrow_watched().vote;
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(socket.local_addr().unwrap())
        .await
        .unwrap();
    let (stream, _) = socket.accept().await.unwrap();
    write(&mut client, &Rpc::Install(vote, snap.meta, 1024))
        .await
        .unwrap();
    client.write_all(b"partial").await.unwrap();
    client.shutdown().await.unwrap();
    let err = dispatch(stream, node.clone(), &incoming).await.unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
    assert_eq!(std::fs::read_dir(&incoming).unwrap().count(), 0);
    assert!(store.inspect(|last, h| last == Some(id) && h.0 == [7]));
    node.client_write(vec![8].into()).await.unwrap();
    server.abort();
    node.shutdown().await.unwrap();
}
