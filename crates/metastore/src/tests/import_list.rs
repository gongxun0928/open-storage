use super::*;
use std::sync::atomic::AtomicBool;
use tokio::sync::Notify;

#[derive(Default)]
struct Gate {
    armed: AtomicBool,
    seen: Notify,
    resume: Notify,
}

impl Gate {
    async fn pause(&self) {
        if self.armed.swap(false, Relaxed) {
            self.seen.notify_one();
            self.resume.notified().await;
        }
    }
}

#[derive(Default)]
struct Source {
    inner: open_ufs::MockUfs,
    list: Gate,
    head: Gate,
    lists: AtomicUsize,
    stats: AtomicUsize,
    active: AtomicUsize,
    peak: AtomicUsize,
    omit_tags: AtomicBool,
    bad_head: AtomicBool,
}

#[tonic::async_trait]
impl ObjectStore for Source {
    async fn stat(&self, path: &str) -> Result<ObjectMeta> {
        self.stats.fetch_add(1, Relaxed);
        let n = self.active.fetch_add(1, Relaxed) + 1;
        self.peak.fetch_max(n, Relaxed);
        self.head.pause().await;
        tokio::task::yield_now().await;
        self.active.fetch_sub(1, Relaxed);
        let mut meta = self.inner.stat(path).await?;
        if self.bad_head.load(Relaxed) && path == "p/0001" {
            meta.etag.clear();
        }
        Ok(meta)
    }
    async fn list_prefix(&self, path: &str, token: Option<&str>) -> Result<ListPage> {
        self.lists.fetch_add(1, Relaxed);
        let mut page = self.inner.list_prefix(path, token).await?;
        if self.omit_tags.load(Relaxed) {
            for (i, e) in page.entries.iter_mut().enumerate() {
                e.etag = (i % 2 == 0).then(String::new);
            }
        }
        if self.head.armed.load(Relaxed) {
            page.entries[0].etag = None;
        }
        self.list.pause().await;
        Ok(page)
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

type Client = MetaServiceClient<tonic::transport::Channel>;
async fn setup(
    dir: &tempfile::TempDir,
) -> (
    Arc<Source>,
    Client,
    MetaStoreHandle,
    JoinHandle<std::result::Result<(), tonic::transport::Error>>,
) {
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
    let u = Arc::new(Source::default());
    let factory: UfsFactory = {
        let u = u.clone();
        Arc::new(move |_| Ok(u.clone()))
    };
    let h = start_with_ufs_factory(cfg, factory).await.unwrap();
    let c = MetaServiceClient::connect(format!("http://{}", h.addr()))
        .await
        .unwrap();
    (u, c, h, server)
}
fn request() -> ImportRequest {
    ImportRequest {
        mount_id: 7,
        ufs_rel_path: "p/".into(),
        recursive: true,
    }
}
async fn stat(c: &mut Client, i: usize) -> InodeAttr {
    c.stat_path(StatPathRequest {
        path: format!("/models/p/{i:04}"),
        root_shard_end: 0,
    })
    .await
    .unwrap()
    .into_inner()
}

#[tokio::test]
async fn list_publishes_observed_versions_and_only_rechecks_a_concurrent_publication() {
    let dir = tempfile::tempdir().unwrap();
    let (u, mut c, h, server) = setup(&dir).await;
    for i in 0..1000 {
        u.inner.put(&format!("p/{i:04}"), b"A");
    }
    for _ in 0..2 {
        assert_eq!(
            c.import(request())
                .await
                .unwrap()
                .into_inner()
                .imported_files,
            1000
        );
    }
    let old = stat(&mut c, 999).await;
    assert_eq!(u.stats.load(Relaxed), 0);
    let mut listed = String::new();
    for i in 0..1000 {
        listed = u.inner.put(&format!("p/{i:04}"), b"BB");
    }
    u.list.armed.store(true, Relaxed);
    let mut other = c.clone();
    let task = tokio::spawn(async move { other.import(request()).await.unwrap() });
    tokio::time::timeout(Duration::from_secs(3), u.list.seen.notified())
        .await
        .unwrap();
    u.inner.put("p/0000", b"external");
    let newer = u.inner.put("p/0999", b"CCC");
    c.refresh(RefreshRequest {
        inode_id: old.inode_id,
        expected_version: 1,
    })
    .await
    .unwrap();
    u.list.resume.notify_one();
    assert_eq!(task.await.unwrap().into_inner().imported_files, 1000);
    for i in [0, 255, 256, 998, 999] {
        let n = stat(&mut c, i).await;
        assert_eq!(n.file_version, 2);
        assert_eq!(
            (&n.etag, n.size),
            if i == 999 { (&newer, 3) } else { (&listed, 2) }
        );
    }
    assert_eq!(u.stats.load(Relaxed), 2); // Refresh and the one conflicting file.
    assert_eq!(u.lists.load(Relaxed), 3);
    c.import(ImportRequest {
        recursive: false,
        ..request()
    })
    .await
    .unwrap();
    assert_eq!(stat(&mut c, 0).await.file_version, 3);
    assert_eq!(u.stats.load(Relaxed), 2);
    h.shutdown().await.unwrap();
    server.abort();
}

fn page(token: &str) -> Request<ImportPageRequest> {
    open_proto::rpc::internal_request(
        ImportPageRequest {
            target: Some(request()),
            page_token: token.into(),
        },
        &open_common::config::InternalToken("test".into()),
    )
}

#[tokio::test]
async fn missing_etags_checkpoint_a_prefix_and_replay_without_double_counting() {
    let dir = tempfile::tempdir().unwrap();
    let (u, mut c, h, server) = setup(&dir).await;
    for i in 0..65 {
        u.inner.put(&format!("p/dir/{i:04}"), b"A");
    }
    u.omit_tags.store(true, Relaxed);
    let first = c.import_page(page("")).await.unwrap().into_inner();
    assert_eq!((first.imported_files, first.completed_dirs), (32, 0));
    assert_eq!(first.next_page_token, "p/dir/0031");
    assert_eq!(c.import_page(page("")).await.unwrap().into_inner(), first);
    let next = c
        .import_page(page(&first.next_page_token))
        .await
        .unwrap()
        .into_inner();
    assert_eq!((next.imported_files, next.completed_dirs), (32, 0));
    assert_eq!(next.next_page_token, "p/dir/0063");
    let last = c
        .import_page(page(&next.next_page_token))
        .await
        .unwrap()
        .into_inner();
    assert_eq!((last.imported_files, last.completed_dirs), (1, 2));
    assert!(last.next_page_token.is_empty());
    assert_eq!(u.stats.load(Relaxed), 97);
    assert_eq!(u.peak.load(Relaxed), 4);
    for i in [0, 31, 32, 64] {
        let n = c
            .stat_path(StatPathRequest {
                path: format!("/models/p/dir/{i:04}"),
                root_shard_end: 0,
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(n.file_version, 1);
        assert!(!n.etag.is_empty());
    }
    h.shutdown().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn refresh_after_preparation_retries_the_batch_and_rechecks_only_the_loser() {
    let dir = tempfile::tempdir().unwrap();
    let (u, mut c, h, server) = setup(&dir).await;
    for i in 0..3 {
        u.inner.put(&format!("p/{i:04}"), b"A");
    }
    c.import(request()).await.unwrap();
    let old = stat(&mut c, 2).await;
    for i in 0..3 {
        u.inner.put(&format!("p/{i:04}"), b"B");
    }
    u.head.armed.store(true, Relaxed);
    let mut other = c.clone();
    let task = tokio::spawn(async move { other.import(request()).await.unwrap() });
    tokio::time::timeout(Duration::from_secs(3), u.head.seen.notified())
        .await
        .unwrap();
    let newer = u.inner.put("p/0002", b"C");
    c.refresh(RefreshRequest {
        inode_id: old.inode_id,
        expected_version: 1,
    })
    .await
    .unwrap();
    assert_eq!(stat(&mut c, 1).await.file_version, 1);
    u.head.resume.notify_one();
    assert_eq!(task.await.unwrap().into_inner().imported_files, 3);
    for i in 0..3 {
        let n = stat(&mut c, i).await;
        assert_eq!(n.file_version, 2);
        if i == 2 {
            assert_eq!(n.etag, newer);
        }
    }
    assert_eq!(u.stats.load(Relaxed), 3);
    h.shutdown().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn same_etag_refresh_still_supersedes_an_older_list() {
    let dir = tempfile::tempdir().unwrap();
    let (u, mut c, h, server) = setup(&dir).await;
    u.inner.put("p/0000", b"other");
    let a = u.inner.put("p/0001", b"A");
    c.import(request()).await.unwrap();
    let old = stat(&mut c, 1).await;
    for gate in [&u.list, &u.head] {
        u.inner.put("p/0001", b"B");
        gate.armed.store(true, Relaxed);
        let mut other = c.clone();
        let task = tokio::spawn(async move { other.import(request()).await.unwrap() });
        tokio::time::timeout(Duration::from_secs(3), gate.seen.notified())
            .await
            .unwrap();
        u.inner.put("p/0001", b"A");
        let confirmed = c
            .refresh(RefreshRequest {
                inode_id: old.inode_id,
                expected_version: 1,
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(confirmed.file_version, 1);
        assert_eq!(confirmed.etag, a);
        gate.resume.notify_one();
        task.await.unwrap();
        let current = stat(&mut c, 1).await;
        assert_eq!(current.etag, a);
        assert_eq!(current.file_version, 1);
    }
    h.shutdown().await.unwrap();
    server.abort();
}

#[tokio::test]
async fn failed_fallback_leaves_the_whole_batch_unpublished() {
    let dir = tempfile::tempdir().unwrap();
    let (u, mut c, h, server) = setup(&dir).await;
    for i in 0..3 {
        u.inner.put(&format!("p/{i:04}"), b"A");
    }
    c.import(request()).await.unwrap();
    for i in 0..3 {
        u.inner.put(&format!("p/{i:04}"), b"B");
    }
    u.omit_tags.store(true, Relaxed);
    u.bad_head.store(true, Relaxed);
    assert_eq!(
        c.import(request()).await.unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    for i in 0..3 {
        assert_eq!(stat(&mut c, i).await.file_version, 1);
    }
    u.bad_head.store(false, Relaxed);
    c.import(request()).await.unwrap();
    for i in 0..3 {
        assert_eq!(stat(&mut c, i).await.file_version, 2);
    }
    h.shutdown().await.unwrap();
    server.abort();
}
