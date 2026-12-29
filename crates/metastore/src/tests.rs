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
#[derive(Default)]
struct Registry {
    secondary: bool,
    deleted: std::sync::atomic::AtomicBool,
}
#[tonic::async_trait]
impl MountService for Registry {
    async fn sync_mounts(
        &self,
        r: Request<ListMountsRequest>,
    ) -> std::result::Result<Response<ListMountsResponse>, Status> {
        self.list_mounts(r).await
    }
    async fn list_mounts(
        &self,
        _: Request<ListMountsRequest>,
    ) -> std::result::Result<Response<ListMountsResponse>, Status> {
        let mut response = Response::new(ListMountsResponse {
            mounts: vec![MountInfo {
                mount_id: 7,
                mount_rev: 3,
                name: "models".into(),
                block_size: 65536,
                ..Default::default()
            }],
        });
        if self.secondary {
            let main = response.get_ref().mounts[0].clone();
            response.get_mut().mounts.push(MountInfo {
                mount_id: 8,
                name: "peer".into(),
                ..main
            });
        }
        if self.deleted.load(std::sync::atomic::Ordering::SeqCst) {
            response.get_mut().mounts.clear();
        }
        response
            .metadata_mut()
            .insert(open_proto::rpc::MOUNT_LEASE_HEADER, "1".parse().unwrap());
        Ok(response)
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
        self.deleted
            .store(true, std::sync::atomic::Ordering::SeqCst);
        tokio::time::sleep(open_proto::rpc::MOUNT_LEASE).await;
        Ok(Response::new(DeleteMountResponse {}))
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
            .add_service(MountServiceServer::new(Registry::default()))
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
        include_attrs: false,
    };
    let first = c.read_dir(page.clone()).await.unwrap().into_inner();
    assert_eq!(first.entries[0].name, "file");
    assert!(first.entries[0].attr.is_none());
    let id = first.entries[0].inode_id;
    let root_with_attrs = c
        .read_dir(ReadDirRequest {
            dir_id: ROOT_INODE_ID,
            limit: 1000,
            page_token: String::new(),
            include_attrs: true,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(root_with_attrs.entries.len(), 1);
    assert_eq!(
        root_with_attrs.entries[0].attr.as_ref().map(|a| (
            a.name.as_str(),
            a.mount_id,
            a.mount_rev
        )),
        Some(("models", 7, 3))
    );
    let with_attrs = c
        .read_dir(ReadDirRequest {
            dir_id: parent,
            limit: 1000,
            page_token: String::new(),
            include_attrs: true,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(with_attrs.entries.len(), 2);
    assert_eq!(
        with_attrs.entries[0]
            .attr
            .as_ref()
            .map(|a| (a.inode_id, a.size, a.mount_rev)),
        Some((id, 3, 3))
    );
    assert!(with_attrs.entries[1].attr.is_some());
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
    let applied = || {
        let db = backend::Store::open(MetaBackend::RocksDb, dir.path()).unwrap();
        let id = backend::fetch::<open_consensus::Id>(db.backend.as_ref(), b"last")
            .unwrap()
            .unwrap();
        id.index
    };
    let before = (backend == MetaBackend::RocksDb).then(applied);
    let h = start_with_ufs_factory(config, factory).await.unwrap();
    let mut c = MetaServiceClient::connect(format!("http://{}", h.addr()))
        .await
        .unwrap();
    let n = c.get_attr(get).await.unwrap().into_inner();
    assert_eq!((n.file_version, n.mount_rev, n.size), (3, 3, 5));
    if before.is_some() {
        for i in 0..600 {
            u.put(&format!("batch/{i}"), b"x");
        }
        let result = c.import(import("batch/", true)).await.unwrap().into_inner();
        assert_eq!((result.imported_dirs, result.imported_files), (1, 600));
        let result = c.import(import("batch/", true)).await.unwrap().into_inner();
        assert_eq!((result.imported_dirs, result.imported_files), (0, 600));
    }
    h.shutdown().await.unwrap();
    if let Some(before) = before {
        // Includes leader election, both roots and both listing markers.
        assert!(applied() - before <= 16);
    }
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
    use open_consensus::openraft::{
        EntryPayload, RaftSnapshotBuilder, storage::RaftStateMachine, vote::RaftLeaderId,
    };
    for kind in [MetaBackend::Memory, MetaBackend::RocksDb] {
        let source = tempfile::tempdir().unwrap();
        let mut db = backend::Store::open(kind, source.path()).unwrap();
        let entry = |idx, mount, path: &str, revision: Option<(u64, u64)>| open_consensus::Entry {
            log_id: open_consensus::Id::new(open_consensus::LeaderId::new(1, 1), idx),
            payload: EntryPayload::Normal(
                backend::encode(&tree::Command::Import(tree::ImportEntry {
                    mount,
                    rev: 1,
                    name: "ds".into(),
                    block: 65536,
                    path: path.into(),
                    expected: revision
                        .map(|(version, published_at)| tree::Revision {
                            version,
                            published_at,
                        })
                        .unwrap_or_default(),
                    object: revision.map(|(v, _)| tree::Object {
                        etag: format!("v{}", v + 1),
                        size: v + 1,
                        mtime: 1,
                    }),
                }))
                .unwrap()
                .into(),
            ),
        };
        db.apply_entries([entry(1, 1, "dir", None)]).await.unwrap();
        let snap = db.build_snapshot().await.unwrap();
        let destination = tempfile::tempdir().unwrap();
        let mut restored = backend::Store::open(kind, destination.path()).unwrap();
        restored
            .apply_entries([
                entry(1, 1, "extra", None),
                entry(2, 1, "extra/nested", Some((0, 0))),
            ])
            .await
            .unwrap();
        let root = backend::child_key(open_common::ROOT_INODE_ID, "ds");
        let read_root = |store: &backend::Store| {
            store
                .hot
                .child(&root, || backend::fetch(store.backend.as_ref(), &root))
                .unwrap()
                .unwrap()
        };
        let old = read_root(&restored);
        let child = |id, name: &str| {
            backend::fetch::<u64>(restored.backend.as_ref(), &backend::child_key(id, name))
                .unwrap()
                .unwrap()
        };
        let file = backend::inode_key(child(child(old, "extra"), "nested"));
        let root_inode = backend::inode_key(old);
        let read_inode = |key: &[u8]| {
            restored
                .hot
                .inode(key, || {
                    Ok(
                        backend::fetch::<tree::Inode>(restored.backend.as_ref(), key)?
                            .map(Arc::new),
                    )
                })
                .unwrap()
                .unwrap()
        };
        let mount = read_inode(&root_inode);
        assert_eq!(read_inode(&file).version, 1);
        // Import invalidates the updated file while preserving unchanged ancestors.
        restored
            .apply_entries([entry(3, 1, "extra/nested", Some((1, 2)))])
            .await
            .unwrap();
        assert!(restored.hot.inode(&file, || Ok(None)).unwrap().is_none());
        let cached = restored
            .hot
            .inode(&root_inode, || panic!("lost unchanged mount inode"))
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&mount, &cached));
        let attr: tree::Inode = backend::fetch(restored.backend.as_ref(), &file)
            .unwrap()
            .unwrap();
        assert_eq!((attr.version, attr.etag.as_str()), (2, "v2"));
        assert_eq!(
            restored
                .hot
                .child(&root, || panic!("lost unaffected dentry"))
                .unwrap(),
            Some(old)
        );
        restored
            .apply_entries([entry(4, 2, "new", None)])
            .await
            .unwrap();
        assert_ne!(read_root(&restored), old);
        restored
            .install_snapshot(&snap.meta, snap.snapshot)
            .await
            .unwrap();
        assert!(restored.hot.child(&root, || Ok(None)).unwrap().is_none());
        assert_eq!(read_root(&restored), old);
        drop(restored);
        let mut restored = backend::Store::open(kind, destination.path()).unwrap();
        assert_eq!(
            db.applied_state().await.unwrap(),
            restored.applied_state().await.unwrap()
        );
        assert_eq!(
            db.backend.scan(b"d", b"", usize::MAX).unwrap(),
            restored.backend.scan(b"d", b"", usize::MAX).unwrap()
        );
    }
}

use open_ufs::{ListPage, ObjectMeta, ObjectStore};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

#[derive(Default)]
struct CountedUfs {
    inner: open_ufs::MockUfs,
    stats: AtomicUsize,
    lists: AtomicUsize,
    fail_next_page: std::sync::atomic::AtomicBool,
}
#[tonic::async_trait]
impl ObjectStore for CountedUfs {
    async fn stat(&self, path: &str) -> Result<ObjectMeta> {
        self.stats.fetch_add(1, Relaxed);
        self.inner.stat(path).await
    }
    async fn list_prefix(&self, path: &str, token: Option<&str>) -> Result<ListPage> {
        self.lists.fetch_add(1, Relaxed);
        self.inner.list_prefix(path, token).await
    }
    async fn list_directory(&self, path: &str, token: Option<&str>) -> Result<ListPage> {
        self.lists.fetch_add(1, Relaxed);
        if token.is_some() && self.fail_next_page.swap(false, Relaxed) {
            return Err(Error::Io(std::io::Error::other("failed continuation")));
        }
        self.inner.list_directory(path, token).await
    }
    async fn range_read(
        &self,
        path: &str,
        off: u64,
        len: u64,
        tag: &str,
    ) -> Result<tonic::codegen::Bytes> {
        self.inner.range_read(path, off, len, tag).await
    }
    async fn check_capabilities(&self) -> Result<()> {
        Ok(())
    }
}
async fn registry() -> (
    String,
    JoinHandle<std::result::Result<(), tonic::transport::Error>>,
) {
    registry_with(Registry::default()).await
}
async fn registry_with(
    registry: Registry,
) -> (
    String,
    JoinHandle<std::result::Result<(), tonic::transport::Error>>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    (
        url,
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(MountServiceServer::new(registry))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        ),
    )
}
fn lookup(parent_id: u64, name: &str) -> LookupRequest {
    LookupRequest {
        parent_id,
        name: name.into(),
    }
}
fn listing(dir_id: u64) -> ReadDirRequest {
    ReadDirRequest {
        dir_id,
        ..Default::default()
    }
}

#[tokio::test]
async fn lazy_tree_and_negative_cache() {
    let dir = tempfile::tempdir().unwrap();
    let (master_addr, server) = registry().await;
    let mut cfg = MetaStoreConfig {
        data_dir: dir.path().into(),
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        backend: MetaBackend::Memory,
        master_addr,
        ..Default::default()
    };
    cfg.raft.peers.insert(1, cfg.listen_addr);
    let u = Arc::new(CountedUfs::default());
    u.inner.put("a/b/f", b"data");
    u.inner.put("a/z", b"z");
    let factory: UfsFactory = {
        let u = u.clone();
        Arc::new(move |_| Ok(u.clone()))
    };
    let ttl = Duration::from_millis(300);
    let h = start_with_options(
        cfg.clone(),
        factory.clone(),
        ReadOptions {
            negative_ttl: ttl,
            listing_ttl: ttl,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut c = MetaServiceClient::connect(format!("http://{}", h.addr()))
        .await
        .unwrap();
    let roots = c
        .read_dir(listing(ROOT_INODE_ID))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(roots.entries[0].name, "models");
    let root = roots.entries[0].inode_id;
    let a = c
        .lookup(lookup(root, "a"))
        .await
        .unwrap()
        .into_inner()
        .inode_id;
    let children = c.read_dir(listing(a)).await.unwrap().into_inner();
    assert_eq!(
        children
            .entries
            .iter()
            .map(|n| n.name.as_str())
            .collect::<Vec<_>>(),
        ["b", "z"]
    );
    let b = children.entries[0].inode_id;
    let f = c.lookup(lookup(b, "f")).await.unwrap().into_inner();
    assert_eq!((f.ufs_rel_path.as_str(), f.size), ("a/b/f", 4));
    let counts = || (u.stats.load(Relaxed), u.lists.load(Relaxed));
    assert_eq!(counts(), (2, 2));
    assert_eq!(c.read_dir(listing(a)).await.unwrap().into_inner(), children);
    assert_eq!(c.lookup(lookup(b, "f")).await.unwrap().into_inner(), f);
    assert_eq!(counts(), (2, 2));
    for _ in 0..2 {
        assert_eq!(
            c.lookup(lookup(b, "new")).await.unwrap_err().code(),
            tonic::Code::NotFound
        );
    }
    assert_eq!(counts(), (3, 3));
    tokio::time::sleep(ttl).await;
    assert_eq!(
        c.lookup(lookup(b, "new")).await.unwrap_err().code(),
        tonic::Code::NotFound
    );
    assert_eq!(counts(), (4, 4));
    u.inner.put("a/b/new", b"!");
    c.read_dir(listing(b)).await.unwrap();
    c.lookup(lookup(b, "new")).await.unwrap();
    c.read_dir(listing(a)).await.unwrap();
    assert_eq!(counts(), (4, 6));
    c.import(ImportRequest {
        mount_id: 7,
        ufs_rel_path: "a/".into(),
        recursive: true,
    })
    .await
    .unwrap();
    let imported_counts = counts();
    tokio::time::sleep(ttl).await;
    c.read_dir(listing(b)).await.unwrap();
    let resolved = c
        .stat_path(StatPathRequest {
            path: "//models/a/b/f/".into(),
            root_shard_end: 0,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resolved, f);
    assert_eq!(counts(), imported_counts);
    h.shutdown().await.unwrap();
    let h = start_with_ufs_factory(cfg, factory).await.unwrap();
    let mut c = MetaServiceClient::connect(format!("http://{}", h.addr()))
        .await
        .unwrap();
    assert_eq!(c.lookup(lookup(b, "f")).await.unwrap().into_inner(), f);
    assert_eq!(
        c.get_attr(GetAttrRequest {
            inode_id: f.inode_id
        })
        .await
        .unwrap()
        .into_inner(),
        f
    );
    assert_eq!(counts(), imported_counts);
    h.shutdown().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn follower_reads_across_leader_crash() {
    exercise_followers(false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_mount_deletion() {
    exercise_followers(true).await;
}
fn local_only<T>(value: T) -> Request<T> {
    let mut req = Request::new(value);
    req.metadata_mut()
        .insert("test-local-only", "1".parse().unwrap());
    req
}
async fn exercise_followers(delete: bool) {
    // Each voter owns its runtime. Dropping it stops gRPC, Raft, and disk tasks
    // together without running the server's graceful shutdown sequence.
    let (master_addr, server) = registry().await;
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = MetaStoreConfig {
        master_addr: master_addr.clone(),
        backend: MetaBackend::Memory,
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
    u.put("f", b"old");
    let mut nodes = Vec::new();
    for id in 1..=3 {
        cfg.listen_addr = addrs[&id];
        cfg.raft.node_id = id;
        cfg.data_dir = dir.path().join(id.to_string());
        let config = cfg.clone();
        let addr = config.listen_addr;
        let options = ReadOptions {
            peer_addrs: addrs.clone(),
            ..Default::default()
        };
        let store = u.clone();
        let (kill, stop) = oneshot::channel();
        let (ready, started) = oneshot::channel();
        let thread = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let _handle = rt.block_on(async {
                let h = start_with_options(config, Arc::new(move |_| Ok(store.clone())), options)
                    .await
                    .unwrap();
                ready.send(()).unwrap();
                let _ = stop.await;
                h
            });
            drop(rt);
        });
        started.await.unwrap();
        let client = MetaServiceClient::connect(format!("http://{addr}"))
            .await
            .unwrap();
        nodes.push((client, kill, thread));
    }
    // Initial import, confirmed Refresh immediately before the crash, then a new import.
    for expected_version in [1, 3] {
        let write = ImportRequest {
            mount_id: 7,
            ufs_rel_path: "f".into(),
            recursive: false,
        };
        let leader = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                for (i, (client, _, _)) in nodes.iter_mut().enumerate() {
                    if client.get_read_index(GetReadIndexRequest {}).await.is_ok() {
                        return i;
                    }
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        nodes[leader].0.import(write).await.unwrap();
        let follower = (leader + 1) % nodes.len();
        let stat = || StatPathRequest {
            path: "/models/f".into(),
            root_shard_end: 0,
        };
        for (client, _, _) in &mut nodes {
            assert_eq!(
                client
                    .stat_path(local_only(stat()))
                    .await
                    .unwrap()
                    .into_inner()
                    .file_version,
                expected_version
            );
        }
        if delete {
            mount_service_client::MountServiceClient::connect(master_addr.clone())
                .await
                .unwrap()
                .delete_mount(DeleteMountRequest { mount_id: 7 })
                .await
                .unwrap();
            for (client, _, _) in &mut nodes {
                assert_eq!(
                    client
                        .stat_path(local_only(stat()))
                        .await
                        .unwrap_err()
                        .code(),
                    tonic::Code::NotFound
                );
            }
            break;
        }
        let c = &mut nodes[follower].0;
        if expected_version == 1 {
            u.put("zz-cold", b"cold");
            let req = StatPathRequest {
                path: "/models/zz-cold".into(),
                root_shard_end: 0,
            };
            assert_eq!(
                c.stat_path(local_only(req.clone()))
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::Internal
            );
            assert_eq!(c.stat_path(req).await.unwrap().into_inner().name, "zz-cold");
        }
        c.read_dir(local_only(listing(ROOT_INODE_ID)))
            .await
            .unwrap();
        let root = c
            .lookup(lookup(ROOT_INODE_ID, "models"))
            .await
            .unwrap()
            .into_inner()
            .inode_id;
        let file = c
            .lookup(local_only(lookup(root, "f")))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(file.file_version, expected_version);
        assert_eq!(
            c.get_attr(local_only(GetAttrRequest {
                inode_id: file.inode_id
            }))
            .await
            .unwrap()
            .into_inner(),
            file
        );
        assert_eq!(
            c.read_dir(listing(root))
                .await
                .unwrap()
                .into_inner()
                .entries[0]
                .inode_id,
            file.inode_id
        );
        if expected_version == 1 {
            // Several simultaneous proposals contend for the same allocator.
            // Retain the expected objects through the election below.
            let mut writers = tokio::task::JoinSet::new();
            let mut objects = Vec::new();
            for i in 0..8 {
                let prefix = format!("z-batches/{i}/");
                for j in 0..8 {
                    let path = format!("{prefix}f{j}");
                    objects.push((path.clone(), u.put(&path, [i as u8, j as u8])));
                }
                let mut writer = nodes[leader].0.clone();
                writers.spawn(async move {
                    writer
                        .import(ImportRequest {
                            mount_id: 7,
                            ufs_rel_path: prefix,
                            recursive: true,
                        })
                        .await
                        .unwrap()
                        .into_inner()
                        .imported_files
                });
            }
            while let Some(n) = writers.join_next().await {
                assert_eq!(n.unwrap(), 8);
            }
            let etag = u.put("f", b"before failover");
            let published = nodes[leader]
                .0
                .refresh(RefreshRequest {
                    inode_id: file.inode_id,
                    expected_version: file.file_version,
                })
                .await
                .unwrap()
                .into_inner();
            assert_eq!(published.file_version, 2);
            assert_eq!(published.etag, etag);
            let (_, kill, thread) = nodes.remove(leader);
            kill.send(()).unwrap();
            thread.join().unwrap();
            // Reuse a surviving channel across the election. Only temporary
            // unavailability is permissible until its linearizable read succeeds.
            let recovered = tokio::time::timeout(Duration::from_secs(15), async {
                loop {
                    match nodes[0]
                        .0
                        .get_attr(GetAttrRequest {
                            inode_id: file.inode_id,
                        })
                        .await
                    {
                        Ok(reply) => break reply.into_inner(),
                        Err(e) if e.code() == tonic::Code::Unavailable => {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                        Err(err) => panic!("committed inode unavailable: {err}"),
                    }
                }
            })
            .await
            .unwrap();
            assert_eq!(recovered, published);
            // Change the source so a lazy lookup cannot mask a lost row.
            let mut ids = std::collections::HashSet::new();
            for (path, etag) in objects {
                u.put(&path, b"changed");
                let mut previous = None;
                for (client, _, _) in &mut nodes {
                    let attr = client
                        .stat_path(local_only(StatPathRequest {
                            path: format!("/models/{path}"),
                            root_shard_end: 0,
                        }))
                        .await
                        .unwrap()
                        .into_inner();
                    assert_eq!(
                        (&attr.ufs_rel_path, &attr.etag, attr.file_version),
                        (&path, &etag, 1)
                    );
                    if let Some(id) = previous {
                        assert_eq!(id, attr.inode_id);
                    } else {
                        assert!(ids.insert(attr.inode_id));
                        previous = Some(attr.inode_id);
                    }
                }
            }
            u.put("f", b"next version");
        }
    }
    for (_, kill, thread) in nodes {
        kill.send(()).unwrap();
        thread.join().unwrap();
    }
    server.abort();
}

#[test]
fn rocks_read_view_survives_concurrent_commit() {
    let dir = tempfile::tempdir().unwrap();
    let store = backend::Store::open(MetaBackend::RocksDb, dir.path()).unwrap();
    let view = store.backend.view();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            assert!(store.backend.get(b"key").unwrap().is_none());
            store
                .backend
                .commit(backend::Records::from([(b"key".to_vec(), vec![1])]), false)
                .unwrap();
        });
    });
    assert!(view.get(b"key").unwrap().is_none());
    assert_eq!(store.backend.get(b"key").unwrap(), Some(vec![1]));
}

#[tokio::test]
async fn lazy_readdir_lists_direct_children_without_scanning_descendants() {
    let dir = tempfile::tempdir().unwrap();
    let (master_addr, server) = registry().await;
    let mut cfg = MetaStoreConfig {
        data_dir: dir.path().into(),
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        backend: MetaBackend::Memory,
        master_addr,
        ..Default::default()
    };
    cfg.raft.peers.insert(1, cfg.listen_addr);
    let u = Arc::new(CountedUfs::default());
    u.inner.put("p/", b"");
    u.inner.put("p/a/", b"");
    for sub in ["a", "b", "c"] {
        for i in 0..1_000 {
            u.inner.put(&format!("p/{sub}/{i:05}.bin"), b"x");
        }
    }
    u.inner.put("p/root.bin", b"root");
    let factory: UfsFactory = {
        let u = u.clone();
        Arc::new(move |_| Ok(u.clone()))
    };
    let ttl = Duration::from_millis(200);
    let h = start_with_options(
        cfg,
        factory,
        ReadOptions {
            negative_ttl: ttl,
            listing_ttl: ttl,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut c = MetaServiceClient::connect(format!("http://{}", h.addr()))
        .await
        .unwrap();
    let root = c
        .lookup(lookup(ROOT_INODE_ID, "models"))
        .await
        .unwrap()
        .into_inner()
        .inode_id;
    let p_ino = c
        .lookup(lookup(root, "p"))
        .await
        .unwrap()
        .into_inner()
        .inode_id;

    let lists_before = u.lists.load(Relaxed);
    let res = c.read_dir(listing(p_ino)).await.unwrap().into_inner();
    let lists_1k = u.lists.load(Relaxed) - lists_before;
    assert_eq!(lists_1k, 1);
    assert_eq!(
        res.entries
            .iter()
            .map(|e| e.name.as_str())
            .collect::<Vec<_>>(),
        ["a", "b", "c", "root.bin"]
    );

    let lists_cached = u.lists.load(Relaxed);
    let _ = c.read_dir(listing(p_ino)).await.unwrap();
    assert_eq!(u.lists.load(Relaxed), lists_cached);

    for sub in ["a", "b", "c"] {
        for i in 1_000..10_000 {
            u.inner.put(&format!("p/{sub}/{i:05}.bin"), b"x");
        }
    }
    tokio::time::sleep(ttl + Duration::from_millis(50)).await;
    let lists_before_10k = u.lists.load(Relaxed);
    let res2 = c.read_dir(listing(p_ino)).await.unwrap().into_inner();
    let lists_10k = u.lists.load(Relaxed) - lists_before_10k;
    assert_eq!(lists_10k, 1);
    assert_eq!(lists_10k, lists_1k);
    assert_eq!(
        res2.entries
            .iter()
            .map(|e| e.name.as_str())
            .collect::<Vec<_>>(),
        ["a", "b", "c", "root.bin"]
    );

    h.shutdown().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn streaming_snapshot_descriptor_size_and_crash_consistency() {
    use open_consensus::{
        CrashPoint, Faults,
        openraft::{
            BasicNode, EntryPayload, Membership, RaftSnapshotBuilder, storage::RaftStateMachine,
            vote::RaftLeaderId,
        },
    };
    use std::collections::BTreeSet;

    let entry = |idx, mount, path: &str| open_consensus::Entry {
        log_id: open_consensus::Id::new(open_consensus::LeaderId::new(1, 1), idx),
        payload: EntryPayload::Normal(
            backend::encode(&tree::Command::Import(tree::ImportEntry {
                mount,
                rev: 1,
                name: "ds".into(),
                block: 65536,
                path: path.into(),
                expected: Default::default(),
                object: Some(tree::Object {
                    etag: format!("e-{idx}"),
                    size: idx * 10,
                    mtime: 1000,
                }),
            }))
            .unwrap()
            .into(),
        ),
    };

    for kind in [MetaBackend::Memory, MetaBackend::RocksDb] {
        let dir = tempfile::tempdir().unwrap();
        let mut store = backend::Store::open(kind, dir.path()).unwrap();
        let mut nodes = std::collections::BTreeMap::new();
        nodes.insert(1, BasicNode::new("127.0.0.1:9101"));
        store
            .apply_entries([
                open_consensus::Entry {
                    log_id: open_consensus::Id::new(open_consensus::LeaderId::new(1, 1), 1),
                    payload: EntryPayload::Membership(
                        Membership::new(vec![BTreeSet::from([1u64])], nodes).unwrap(),
                    ),
                },
                entry(2, 1, "initial/file"),
            ])
            .await
            .unwrap();
        let snap1 = store.build_snapshot().await.unwrap();
        let raw_desc1 = store.backend.get(b"@snapshot").unwrap().unwrap();
        assert!(raw_desc1.len() < 512);

        let mut batch_entries = Vec::new();
        for i in 0..1200 {
            batch_entries.push(tree::ImportEntry {
                mount: 1,
                rev: 1,
                name: "ds".into(),
                block: 65536,
                path: format!("bulk/f-{i:04}"),
                expected: Default::default(),
                object: Some(tree::Object {
                    etag: format!("etag-{i}"),
                    size: i as u64,
                    mtime: 2000,
                }),
            });
        }
        store
            .apply_entries([open_consensus::Entry {
                log_id: open_consensus::Id::new(open_consensus::LeaderId::new(1, 1), 3),
                payload: EntryPayload::Normal(
                    backend::encode(&tree::Command::ImportBatch(batch_entries))
                        .unwrap()
                        .into(),
                ),
            }])
            .await
            .unwrap();

        let written_before_snap = store.backend.written_bytes();
        let snap2 = store.build_snapshot().await.unwrap();
        let written_for_snap = store.backend.written_bytes() - written_before_snap;
        let raw_desc2 = store.backend.get(b"@snapshot").unwrap().unwrap();
        assert_eq!(raw_desc1.len(), raw_desc2.len());
        if kind == MetaBackend::RocksDb {
            assert!(written_for_snap < 512);
        }

        for point in [
            CrashPoint::BeforeRename,
            CrashPoint::AfterRename,
            CrashPoint::BeforeDirSync,
            CrashPoint::AfterDirSync,
            CrashPoint::BeforePurge,
            CrashPoint::AfterPurge,
        ] {
            let crash_dir = tempfile::tempdir().unwrap();
            let mut s = backend::Store::open(kind, crash_dir.path()).unwrap();
            s.apply_entries([entry(1, 1, "v1/a")]).await.unwrap();
            let old_snap = s.build_snapshot().await.unwrap();
            s.apply_entries([entry(2, 1, "v2/b")]).await.unwrap();
            s.faults = Faults::at(point);
            assert!(s.build_snapshot().await.is_err());
            drop(s);

            let mut reopened = backend::Store::open(kind, crash_dir.path()).unwrap();
            let current = reopened.get_current_snapshot().await.unwrap().unwrap();
            let expected_idx = if point == CrashPoint::AfterPurge {
                2
            } else {
                1
            };
            assert_eq!(
                current.meta.last_log_id.map(|id| id.index),
                Some(expected_idx),
                "build_snapshot {kind:?} {point:?}"
            );
            drop(reopened);

            let mut faulty_install =
                backend::Store::open_with_faults(kind, crash_dir.path(), Faults::at(point))
                    .unwrap();
            let snap_to_install = if expected_idx == 1 {
                store.get_current_snapshot().await.unwrap().unwrap()
            } else {
                old_snap
            };
            let target_idx = snap_to_install.meta.last_log_id.unwrap().index;
            assert!(
                faulty_install
                    .install_snapshot(&snap_to_install.meta, snap_to_install.snapshot)
                    .await
                    .is_err()
            );
            drop(faulty_install);

            let mut reopened_after_install = backend::Store::open(kind, crash_dir.path()).unwrap();
            let recovered_snap = reopened_after_install
                .get_current_snapshot()
                .await
                .unwrap()
                .unwrap();
            let expected_after_install = if point == CrashPoint::AfterPurge {
                target_idx
            } else {
                expected_idx
            };
            assert_eq!(
                recovered_snap.meta.last_log_id.map(|id| id.index),
                Some(expected_after_install),
                "install_snapshot {kind:?} {point:?}"
            );
            let expected_applied = if point == CrashPoint::AfterPurge {
                target_idx
            } else if kind == MetaBackend::RocksDb {
                2
            } else {
                expected_idx
            };
            assert_eq!(
                reopened_after_install
                    .applied_state()
                    .await
                    .unwrap()
                    .0
                    .map(|id| id.index),
                Some(expected_applied),
                "applied_state {kind:?} {point:?}"
            );
        }

        let follower_dir = tempfile::tempdir().unwrap();
        let mut follower = backend::Store::open(kind, follower_dir.path()).unwrap();
        follower
            .install_snapshot(&snap2.meta, snap2.snapshot)
            .await
            .unwrap();
        drop(follower);
        let mut follower = backend::Store::open(kind, follower_dir.path()).unwrap();
        assert_eq!(
            store.applied_state().await.unwrap(),
            follower.applied_state().await.unwrap()
        );
        assert_eq!(
            store.backend.scan(b"d", b"", usize::MAX).unwrap(),
            follower.backend.scan(b"d", b"", usize::MAX).unwrap()
        );

        if kind == MetaBackend::RocksDb {
            let desc: backend::SnapshotDescriptor =
                backend::fetch(follower.backend.as_ref(), b"@snapshot")
                    .unwrap()
                    .unwrap();
            let first_batch: Vec<Vec<u8>> = follower
                .backend
                .scan(b"d", b"", backend::SNAPSHOT_BATCH_SIZE)
                .unwrap()
                .into_keys()
                .collect();
            follower
                .backend
                .apply_batch(
                    backend::Records::from([(
                        b"@installing".to_vec(),
                        backend::encode(&desc).unwrap(),
                    )]),
                    first_batch,
                )
                .unwrap();
            drop(follower);
            let mut repaired = backend::Store::open(kind, follower_dir.path()).unwrap();
            assert!(repaired.backend.get(b"@installing").unwrap().is_none());
            assert_eq!(
                store.applied_state().await.unwrap(),
                repaired.applied_state().await.unwrap()
            );
            assert_eq!(
                store.backend.scan(b"d", b"", usize::MAX).unwrap(),
                repaired.backend.scan(b"d", b"", usize::MAX).unwrap()
            );
        }
        drop(snap1);
    }
}

#[tokio::test]
async fn lazy_pages_stop_at_the_ufs_boundary_and_retry_without_skipping() {
    let dir = tempfile::tempdir().unwrap();
    let (master_addr, server) = registry().await;
    let mut cfg = MetaStoreConfig {
        data_dir: dir.path().into(),
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        backend: MetaBackend::Memory,
        master_addr,
        ..Default::default()
    };
    cfg.raft.peers.insert(1, cfg.listen_addr);
    let u = Arc::new(CountedUfs::default());
    for i in 0..2300 {
        u.inner.put(&format!("{i:04}"), b"x");
    }
    // A direct lookup has already populated a far-away entry.
    let factory: UfsFactory = {
        let u = u.clone();
        Arc::new(move |_| Ok(u.clone()))
    };
    let h = start_with_ufs_factory(cfg, factory).await.unwrap();
    let mut c = MetaServiceClient::connect(format!("http://{}", h.addr()))
        .await
        .unwrap();
    let root = c
        .lookup(lookup(ROOT_INODE_ID, "models"))
        .await
        .unwrap()
        .into_inner()
        .inode_id;
    let last = c.lookup(lookup(root, "2299")).await.unwrap().into_inner();
    u.fail_next_page.store(true, Relaxed);
    let mut req = listing(root);
    let mut other = c.clone();
    let (a, b) = tokio::join!(c.read_dir(req.clone()), other.read_dir(req.clone()));
    let first = a.unwrap().into_inner();
    assert_eq!(first, b.unwrap().into_inner());
    assert_eq!(first.entries.len(), 1000);
    assert_eq!(first.next_page_token, "0999");
    assert_eq!(u.lists.load(Relaxed), 1);
    req.limit = 7;
    req.include_attrs = true;
    req.page_token = "0996".into();
    let short = c.read_dir(req.clone()).await.unwrap().into_inner();
    assert_eq!(short.entries.len(), 3);
    assert_eq!(short.next_page_token, "0999");
    assert!(short.entries.iter().all(|e| e.attr.is_some()));
    assert_eq!(u.lists.load(Relaxed), 1);
    req.page_token = short.next_page_token;
    assert_eq!(
        c.read_dir(req.clone()).await.unwrap_err().code(),
        tonic::Code::Unavailable
    );
    let mut all = first.entries;
    req.limit = 193;
    loop {
        let page = c.read_dir(req.clone()).await.unwrap().into_inner();
        all.extend(page.entries);
        req.page_token = page.next_page_token;
        if req.page_token.is_empty() {
            break;
        }
    }
    assert_eq!(u.lists.load(Relaxed), 4);
    assert_eq!(all.len(), 2300);
    assert_eq!(all.last().unwrap().inode_id, last.inode_id);
    for (i, e) in all.iter().enumerate() {
        assert_eq!(e.name, format!("{i:04}"));
    }

    // S3 orders "a/" after "a-0999", while the directory name "a"
    // sorts ahead of all the files in the SDK.
    for i in 0..1001 {
        u.inner.put(&format!("mixed/a-{i:04}"), b"x");
    }
    u.inner.put("mixed/a/", b"");
    let mixed = c
        .lookup(lookup(root, "mixed"))
        .await
        .unwrap()
        .into_inner()
        .inode_id;
    let mut req = listing(mixed);
    let first = c.read_dir(req.clone()).await.unwrap().into_inner();
    assert_eq!(first.entries.len(), 1000);
    assert_eq!(first.entries[0].name, "a");
    assert_eq!(first.next_page_token, "a-0998");
    req.page_token = first.next_page_token;
    let mut rest = Vec::new();
    loop {
        let page = c.read_dir(req.clone()).await.unwrap().into_inner();
        rest.extend(page.entries.into_iter().map(|e| e.name));
        req.page_token = page.next_page_token;
        if req.page_token.is_empty() {
            break;
        }
    }
    assert_eq!(rest, ["a-0999", "a-1000"]);
    h.shutdown().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn replayed_import_page_does_not_hide_unfinished_children() {
    let dir = tempfile::tempdir().unwrap();
    let (master_addr, server) = registry().await;
    let mut cfg = MetaStoreConfig {
        data_dir: dir.path().into(),
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        backend: MetaBackend::Memory,
        master_addr,
        internal_token: open_common::config::InternalToken("test".into()),
        ..Default::default()
    };
    cfg.raft.peers.insert(1, cfg.listen_addr);
    let u = Arc::new(CountedUfs::default());
    for i in 0..1100 {
        u.inner.put(&format!("p/a/{i:04}"), b"x");
    }
    u.inner.put("p/z", b"last");
    let factory: UfsFactory = {
        let u = u.clone();
        Arc::new(move |_| Ok(u.clone()))
    };
    let h = start_with_ufs_factory(cfg, factory).await.unwrap();
    let mut c = MetaServiceClient::connect(format!("http://{}", h.addr()))
        .await
        .unwrap();
    let request = |token: &str| ImportPageRequest {
        target: Some(ImportRequest {
            mount_id: 7,
            ufs_rel_path: "p/".into(),
            recursive: true,
        }),
        page_token: token.to_owned(),
    };
    assert_eq!(
        c.import_page(request("")).await.unwrap_err().code(),
        tonic::Code::Unauthenticated
    );
    let internal = |token: &str| {
        open_proto::rpc::internal_request(
            request(token),
            &open_common::config::InternalToken("test".into()),
        )
    };
    let first = c.import_page(internal("")).await.unwrap().into_inner();
    assert_eq!((first.imported_files, first.completed_dirs), (1000, 0));
    assert_eq!(first.next_page_token, "p/a/0999");
    let root = c
        .lookup(lookup(ROOT_INODE_ID, "models"))
        .await
        .unwrap()
        .into_inner()
        .inode_id;
    let p = c
        .lookup(lookup(root, "p"))
        .await
        .unwrap()
        .into_inner()
        .inode_id;
    let a = c
        .lookup(lookup(p, "a"))
        .await
        .unwrap()
        .into_inner()
        .inode_id;
    let mut other = c.clone();
    let (replay, foreground) =
        tokio::join!(c.import_page(internal("")), other.read_dir(listing(p)));
    assert_eq!(replay.unwrap().into_inner(), first);
    let children = foreground.unwrap().into_inner().entries;
    assert_eq!(
        children.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(),
        ["a", "z"]
    );
    let mut req = listing(a);
    req.page_token = "0999".into();
    let (completed, tail) = tokio::join!(
        c.import_page(internal(&first.next_page_token)),
        other.read_dir(req)
    );
    let last = completed.unwrap().into_inner();
    assert_eq!((last.imported_files, last.completed_dirs), (101, 2));
    assert!(last.next_page_token.is_empty());
    assert_eq!(tail.unwrap().into_inner().entries.len(), 100);
    let before = u.lists.load(Relaxed);
    assert_eq!(
        c.read_dir(listing(a))
            .await
            .unwrap()
            .into_inner()
            .entries
            .len(),
        1000
    );
    assert_eq!(
        c.read_dir(listing(p)).await.unwrap().into_inner().entries,
        children
    );
    assert_eq!(u.lists.load(Relaxed), before);
    h.shutdown().await.unwrap();
    server.abort();
}

pub(crate) mod durability;
mod import_list;
mod mixed;
pub(crate) mod snapshot;

#[cfg(target_os = "linux")]
mod capacity;

#[tokio::test]
async fn stat_path_fails_over_inside_the_remote_parent_shard() {
    use cluster_service_server::{ClusterService, ClusterServiceServer};
    struct Routes(Vec<MetaRoute>);
    type Rpc<T> = std::result::Result<Response<T>, Status>;
    #[tonic::async_trait]
    impl ClusterService for Routes {
        async fn get_topology(&self, _: Request<GetTopologyRequest>) -> Rpc<GetTopologyResponse> {
            Ok(Response::new(GetTopologyResponse {
                meta_routes: self.0.clone(),
                ..Default::default()
            }))
        }
        async fn list_workers(&self, _: Request<ListWorkersRequest>) -> Rpc<ListWorkersResponse> {
            unreachable!()
        }
        async fn remove_worker(
            &self,
            _: Request<RemoveWorkerRequest>,
        ) -> Rpc<RemoveWorkerResponse> {
            unreachable!()
        }
        async fn register_worker(
            &self,
            _: Request<RegisterWorkerRequest>,
        ) -> Rpc<RegisterWorkerResponse> {
            unreachable!()
        }
        async fn heartbeat(&self, _: Request<HeartbeatRequest>) -> Rpc<ClusterView> {
            unreachable!()
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cfg = MetaStoreConfig {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        backend: MetaBackend::Memory,
        data_dir: dir.path().join("root"),
        master_addr: format!("http://{}", listener.local_addr().unwrap()),
        ..Default::default()
    };
    cfg.raft.peers.insert(1, cfg.listen_addr);
    let factory = |bytes: &'static [u8]| -> UfsFactory {
        let ufs = Arc::new(open_ufs::MockUfs::new());
        ufs.put("dir/file", bytes);
        Arc::new(move |_| Ok(ufs.clone()))
    };
    let root = start_with_ufs_factory(cfg.clone(), factory(b"root"))
        .await
        .unwrap();
    cfg.data_dir = dir.path().join("remote");
    let remote = start_with_ufs_factory(cfg, factory(b"remote"))
        .await
        .unwrap();
    let dead = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let routes = Routes(vec![
        MetaRoute {
            inode_id_start: 1,
            inode_id_end: 1,
            replicas: vec![root.addr().to_string()],
        },
        MetaRoute {
            inode_id_start: 2,
            inode_id_end: u64::MAX,
            replicas: vec![dead.to_string(), remote.addr().to_string()],
        },
    ]);
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(MountServiceServer::new(Registry::default()))
            .add_service(ClusterServiceServer::new(routes))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    // Both stores have a mount root at inode 2, with different file contents.
    let stat = |root_shard_end| StatPathRequest {
        path: "/models/dir/file".into(),
        root_shard_end,
    };
    let mut high = MetaServiceClient::connect(format!("http://{}", remote.addr()))
        .await
        .unwrap();
    assert_eq!(high.stat_path(stat(0)).await.unwrap().into_inner().size, 6);
    let mut low = MetaServiceClient::connect(format!("http://{}", root.addr()))
        .await
        .unwrap();
    assert_eq!(low.stat_path(stat(0)).await.unwrap().into_inner().size, 4);
    assert_eq!(low.stat_path(stat(1)).await.unwrap().into_inner().size, 6);
    remote.shutdown().await.unwrap();
    assert_eq!(
        low.stat_path(stat(1)).await.unwrap_err().code(),
        tonic::Code::Unavailable
    );
    root.shutdown().await.unwrap();
    server.abort();
}
mod reclaim;

mod native_p0;
