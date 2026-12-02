use super::*;
use open_common::{MetaBackend, ROOT_INODE_ID};
use open_proto::rpc::pb::{
    master::v1::{
        mount_service_server::{MountService, MountServiceServer},
        *,
    },
    metastore::v1::{meta_service_client::MetaServiceClient, *},
};
use std::sync::Arc;
use tonic::{Request, Response, Status};
struct Registry;
#[tonic::async_trait]
impl MountService for Registry {
    async fn list_mounts(
        &self,
        _: Request<ListMountsRequest>,
    ) -> std::result::Result<Response<ListMountsResponse>, Status> {
        Ok(Response::new(ListMountsResponse {
            mounts: vec![MountInfo {
                mount_id: 7,
                mount_rev: 3,
                name: "models".into(),
                block_size: 65536,
                ..Default::default()
            }],
        }))
    }
    async fn create_mount(
        &self,
        _: Request<CreateMountRequest>,
    ) -> std::result::Result<Response<MountInfo>, Status> {
        unreachable!()
    }
    async fn delete_mount(
        &self,
        _: Request<DeleteMountRequest>,
    ) -> std::result::Result<Response<DeleteMountResponse>, Status> {
        unreachable!()
    }
    async fn update_mount_credentials(
        &self,
        _: Request<UpdateMountCredentialsRequest>,
    ) -> std::result::Result<Response<MountInfo>, Status> {
        unreachable!()
    }
}
async fn exercise(backend: MetaBackend) {
    let dir = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = MetaStoreConfig {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        backend,
        data_dir: dir.path().into(),
        master_addr: format!("http://{}", listener.local_addr().unwrap()),
        ..Default::default()
    };
    config.raft.peers.insert(1, config.listen_addr);
    let registry = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(MountServiceServer::new(Registry))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let u = Arc::new(open_ufs::MockUfs::new());
    u.put("dir/file", b"old");
    u.put("dir/z/second", b"other");
    let factory: UfsFactory = {
        let u = u.clone();
        Arc::new(move |_| Ok(u.clone()))
    };
    let h = start_with_ufs_factory(config.clone(), factory.clone())
        .await
        .unwrap();
    let mut c = MetaServiceClient::connect(format!("http://{}", h.addr()))
        .await
        .unwrap();
    let import = |path: &str, recursive| ImportRequest {
        mount_id: 7,
        ufs_rel_path: path.into(),
        recursive,
    };
    assert_eq!(
        c.import(import("dir/file", false))
            .await
            .unwrap()
            .into_inner()
            .imported_dirs,
        2
    );
    assert_eq!(
        c.import(import("dir", true))
            .await
            .unwrap()
            .into_inner()
            .imported_files,
        2
    );
    let mut parent = ROOT_INODE_ID;
    for name in ["models", "dir"] {
        parent = c
            .lookup(LookupRequest {
                parent_id: parent,
                name: name.into(),
            })
            .await
            .unwrap()
            .into_inner()
            .inode_id;
    }
    let mut page = ReadDirRequest {
        dir_id: parent,
        limit: 1,
        page_token: String::new(),
    };
    let first = c.read_dir(page.clone()).await.unwrap().into_inner();
    assert_eq!(first.entries[0].name, "file");
    let id = first.entries[0].inode_id;
    page.page_token = first.next_page_token;
    let second = c.read_dir(page).await.unwrap().into_inner();
    assert_eq!(second.entries[0].name, "z");
    assert!(second.next_page_token.is_empty());
    let get = GetAttrRequest { inode_id: id };
    assert_eq!(c.get_attr(get).await.unwrap().into_inner().file_version, 1);
    let new = u.put("dir/file", b"new contents");
    let refresh = RefreshRequest {
        inode_id: id,
        expected_version: 1,
    };
    let mut other = c.clone();
    let (a, b) = tokio::join!(c.refresh(refresh), other.refresh(refresh));
    for result in [a, b] {
        let n = result.unwrap().into_inner();
        assert_eq!((n.file_version, n.etag, n.size), (2, new.clone(), 12));
    }
    u.put("dir/file", b"third");
    assert_eq!(c.refresh(refresh).await.unwrap().into_inner().etag, new);
    c.import(import("dir/file", false)).await.unwrap();
    drop(c);
    drop(other);
    h.shutdown().await.unwrap();
    let h = start_with_ufs_factory(config, factory).await.unwrap();
    let mut c = MetaServiceClient::connect(format!("http://{}", h.addr()))
        .await
        .unwrap();
    let n = c.get_attr(get).await.unwrap().into_inner();
    assert_eq!((n.file_version, n.mount_rev, n.size), (3, 3, 5));
    h.shutdown().await.unwrap();
    registry.abort();
}
#[tokio::test]
async fn rocksdb_tree_cas_and_recovery() {
    exercise(MetaBackend::RocksDb).await
}
#[tokio::test]
async fn memory_tree_cas_and_recovery() {
    exercise(MetaBackend::Memory).await
}

#[tokio::test]
async fn snapshot_install_replaces_tree_allocator_and_applied_position() {
    use open_consensus::{
        Config,
        openraft::{
            CommittedLeaderId, Entry, EntryPayload, LogId, RaftSnapshotBuilder,
            storage::RaftStateMachine,
        },
    };
    for kind in [MetaBackend::Memory, MetaBackend::RocksDb] {
        let source = tempfile::tempdir().unwrap();
        let mut db = backend::Store::open(kind, source.path()).unwrap();
        let entry = |idx, path: &str| Entry::<Config> {
            log_id: LogId::new(CommittedLeaderId::new(1, 1), idx),
            payload: EntryPayload::Normal(
                backend::encode(&tree::Command::Import {
                    mount: 1,
                    rev: 1,
                    name: "ds".into(),
                    block: 65536,
                    path: path.into(),
                    expected: 0,
                    object: None,
                })
                .unwrap(),
            ),
        };
        db.apply([entry(1, "dir")]).await.unwrap();
        let snap = db.build_snapshot().await.unwrap();
        let destination = tempfile::tempdir().unwrap();
        let mut restored = backend::Store::open(kind, destination.path()).unwrap();
        restored
            .apply([entry(1, "extra"), entry(2, "extra/nested")])
            .await
            .unwrap();
        restored
            .install_snapshot(&snap.meta, snap.snapshot)
            .await
            .unwrap();
        drop(restored);
        let mut restored = backend::Store::open(kind, destination.path()).unwrap();
        assert_eq!(
            db.applied_state().await.unwrap(),
            restored.applied_state().await.unwrap()
        );
        assert_eq!(
            db.0.lock().scan(b"d", b"", usize::MAX).unwrap(),
            restored.0.lock().scan(b"d", b"", usize::MAX).unwrap()
        );
    }
}
