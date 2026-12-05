use super::*;
use futures::{
    FutureExt,
    future::{BoxFuture, Shared},
};
use open_common::{Error, metrics::Histogram};
use open_ufs::ObjectStore;
use parking_lot::Mutex;
use std::{
    collections::HashMap,
    sync::{
        Arc, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub struct UfsSource(Arc<dyn ObjectStore>);
impl UfsSource {
    pub fn new(store: Arc<dyn ObjectStore>) -> Self {
        Self(store)
    }
}
#[async_trait]
impl FetchSource for UfsSource {
    async fn file_size(&self, meta: &FetchBlockMeta) -> Result<u64> {
        let obj = self.0.stat(&meta.ufs_rel_path).await?;
        if obj.etag != meta.etag {
            return Err(Error::StaleVersion(meta.ufs_rel_path.clone()));
        }
        Ok(obj.size)
    }

    async fn fetch(&self, meta: &FetchBlockMeta) -> Result<Bytes> {
        let len = meta.expected_block_len()?;
        if meta.etag.is_empty() {
            return Err(Error::InvalidArgument("missing If-Match ETag".into()));
        }
        let offset = u64::from(meta.block_size) * u64::from(meta.key.block_idx);
        let data = self
            .0
            .range_read(&meta.ufs_rel_path, offset, len.into(), &meta.etag)
            .await?;
        check_len(data, len)
    }
}

fn check_len(data: Bytes, len: u32) -> Result<Bytes> {
    if data.len() != len as usize {
        return Err(Error::Protocol(format!(
            "expected {len} bytes, received {}",
            data.len()
        )));
    }
    Ok(data)
}

#[derive(Clone)]
struct FilledBlock {
    bytes: Bytes,
    write_error: Option<Arc<Error>>,
}

const READAHEAD_CAPACITY: u32 = 8;

type Flights = Mutex<HashMap<BlockKey, Weak<Flight>>>;
struct Flight {
    key: BlockKey,
    promote: tokio::sync::watch::Sender<bool>,
    flights: Arc<Flights>,
    read: Shared<BoxFuture<'static, std::result::Result<FilledBlock, Arc<Error>>>>,
}
impl Flight {
    fn unregister(&self) {
        let mut flights = self.flights.lock();
        if flights
            .get(&self.key)
            .is_some_and(|f| std::ptr::eq(f.as_ptr(), self))
        {
            flights.remove(&self.key);
        }
    }
}

impl Drop for Flight {
    fn drop(&mut self) {
        self.unregister();
    }
}

// Cache residency is accounted by LocalBlockStore. Only the subscriber's
// reference keeps a flight permit, including while TCP sends a slow response.
struct BudgetedBlock {
    data: Bytes,
    _permit: OwnedSemaphorePermit,
}
impl AsRef<[u8]> for BudgetedBlock {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

/// Background traffic can burst for one second. A zero byte rate disables pacing.
#[derive(Clone, Copy, Debug)]
pub struct FetchQos {
    pub bytes_per_sec: u64,
    pub background_concurrency: usize,
}
impl Default for FetchQos {
    fn default() -> Self {
        Self {
            bytes_per_sec: 64 << 20,
            background_concurrency: 4,
        }
    }
}
#[derive(Default)]
pub struct FetchStats {
    pub verified_hit: AtomicU64,
    pub fetched_written: AtomicU64,
    pub peer_hit: AtomicU64,
    pub ufs_fetch: AtomicU64,
    pub singleflight_dedup: AtomicU64,
    pub cache_write_failed: AtomicU64,
    pub index_hint_skipped: AtomicU64,
    pub peer_bytes_by_priority: [AtomicU64; 3],
    pub ufs_bytes_by_priority: [AtomicU64; 3],
    pub foreground_waiters: AtomicU64,
    pub priority_promotions: AtomicU64,
    pub peer_fetch_latency: Histogram,
    pub ufs_fetch_latency: Histogram,
}

struct WaitGuard<'a>(&'a AtomicU64);
impl<'a> WaitGuard<'a> {
    fn enter(counter: &'a AtomicU64) -> Self {
        counter.fetch_add(1, Ordering::Relaxed);
        Self(counter)
    }
}
impl Drop for WaitGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

impl FetchPriority {
    const fn index(self) -> usize {
        match self {
            Self::Foreground => 0,
            Self::Readahead => 1,
            Self::Background => 2,
        }
    }
}

struct Bucket {
    tokens: f64,
    last: tokio::time::Instant,
}

#[derive(Clone)]
pub struct P0FetchEngine {
    local: Arc<dyn LocalBlockStore>,
    source: Arc<dyn FetchSource>,
    flights: Arc<Flights>,
    budget: Arc<Semaphore>,
    limit: usize,
    stats: Arc<FetchStats>,
    peer: Option<Arc<dyn PeerBlockReader>>,
    foreground: Arc<Semaphore>,
    background: Arc<Semaphore>,
    background_bytes: Arc<Semaphore>,
    readahead: Arc<Semaphore>,
    stop_readahead: tokio::sync::watch::Sender<bool>,
    readahead_bytes: Arc<Semaphore>,
    rate: u64,
    bucket: Arc<Mutex<Bucket>>,
}
impl P0FetchEngine {
    pub fn new(
        local: Arc<dyn LocalBlockStore>,
        source: Arc<dyn FetchSource>,
        max_inflight_bytes: usize,
    ) -> Self {
        Self::with_peer_and_qos(local, source, max_inflight_bytes, None, FetchQos::default())
    }

    pub fn with_peer_and_qos(
        local: Arc<dyn LocalBlockStore>,
        source: Arc<dyn FetchSource>,
        max_inflight_bytes: usize,
        peer: Option<Arc<dyn PeerBlockReader>>,
        qos: FetchQos,
    ) -> Self {
        let limit = max_inflight_bytes.min(Semaphore::MAX_PERMITS);
        Self {
            local,
            source,
            flights: Arc::default(),
            budget: Arc::new(Semaphore::new(limit)),
            limit,
            stats: Arc::default(),
            peer,
            foreground: Arc::new(Semaphore::new(64)),
            background: Arc::new(Semaphore::new(qos.background_concurrency.max(1))),
            background_bytes: Arc::new(Semaphore::new(limit)),
            readahead: Arc::new(Semaphore::new(READAHEAD_CAPACITY as usize)),
            stop_readahead: tokio::sync::watch::channel(false).0,
            readahead_bytes: Arc::new(Semaphore::new(limit)),
            rate: qos.bytes_per_sec,
            bucket: Arc::new(Mutex::new(Bucket {
                tokens: qos.bytes_per_sec as f64,
                last: tokio::time::Instant::now(),
            })),
        }
    }

    pub fn cache_write_failed(&self) -> u64 {
        self.stats.cache_write_failed.load(Ordering::Relaxed)
    }

    pub fn stats(&self) -> &FetchStats {
        &self.stats
    }

    pub fn submit_readahead(&self, meta: FetchBlockMeta, policy: FetchPolicy) -> bool {
        let Ok(slot) = self.readahead.clone().try_acquire_owned() else {
            return false;
        };
        let engine = self.clone();
        tokio::spawn(async move {
            let _slot = slot;
            let mut stop = engine.stop_readahead.subscribe();
            let prefetch = async {
                if engine.local.contains(&meta.key).await {
                    engine
                        .stats
                        .index_hint_skipped
                        .fetch_add(1, Ordering::Relaxed);
                    return;
                }
                let unknown_size = meta.file_size == 0;
                let request = FetchRequest {
                    meta,
                    policy,
                    priority: FetchPriority::Readahead,
                };
                let _ = engine.read(request, unknown_size).await;
            };
            tokio::select! {
                biased;
                _ = stop.wait_for(|stopped| *stopped) => {},
                _ = prefetch => {},
            }
        });
        true
    }

    pub async fn stop_readahead(&self) {
        self.stop_readahead.send_replace(true);
        let _slots = self
            .readahead
            .acquire_many(READAHEAD_CAPACITY)
            .await
            .unwrap();
    }

    async fn pace(&self, len: u32) {
        if self.rate == 0 {
            return;
        }
        let rate = self.rate as f64;
        let mut remaining = f64::from(len);
        loop {
            let wait = {
                let mut bucket = self.bucket.lock();
                let now = tokio::time::Instant::now();
                bucket.tokens =
                    (bucket.tokens + (now - bucket.last).as_secs_f64() * rate).min(rate);
                bucket.last = now;
                let taken = remaining.min(bucket.tokens);
                remaining -= taken;
                bucket.tokens -= taken;
                if remaining == 0.0 {
                    return;
                }
                std::time::Duration::from_secs_f64(remaining.min(rate) / rate)
            };
            tokio::time::sleep(wait).await;
        }
    }
    /// The wire protocol omits file size. Resolve it once, only on a shared miss.
    pub async fn fetch_without_file_size(&self, req: FetchRequest) -> Result<Bytes> {
        self.read(req, true).await
    }

    async fn read(&self, req: FetchRequest, resolve_size: bool) -> Result<Bytes> {
        if req.policy == FetchPolicy::LocalOnly
            && self
                .flights
                .lock()
                .get(&req.meta.key)
                .is_some_and(|flight| flight.strong_count() > 0)
        {
            return Err(Error::NotFound("block fetch in progress".into()));
        }
        if let Some(data) = self.local.get(&req.meta.key).await? {
            self.stats.verified_hit.fetch_add(1, Ordering::Relaxed);
            return Ok(data);
        }
        if req.policy == FetchPolicy::LocalOnly {
            return Err(Error::NotFound("uncached block".into()));
        }
        let key = req.meta.key;
        let priority = req.priority;
        let flight = {
            let mut flights = self.flights.lock();
            if let Some(existing) = flights.get(&key).and_then(Weak::upgrade) {
                self.stats
                    .singleflight_dedup
                    .fetch_add(1, Ordering::Relaxed);
                if req.priority == FetchPriority::Foreground {
                    existing.promote.send_replace(true);
                }
                existing
            } else {
                let engine = self.clone();
                let (promote, priority) = tokio::sync::watch::channel(false);
                let read = async move {
                    engine
                        .fill(req, resolve_size, priority)
                        .await
                        .map_err(Arc::new)
                };
                let flight = Arc::new(Flight {
                    key,
                    promote,
                    flights: self.flights.clone(),
                    read: read.boxed().shared(),
                });
                flights.insert(key, Arc::downgrade(&flight));
                flight
            }
        };
        let result = flight.read.clone().await;
        flight.unregister();
        let block = result.map_err(|e| copy_error(&e))?;
        if priority == FetchPriority::Background
            && let Some(e) = block.write_error
        {
            return Err(copy_error(&e));
        }
        Ok(block.bytes)
    }

    async fn fill(
        &self,
        req: FetchRequest,
        resolve_size: bool,
        mut promotion: tokio::sync::watch::Receiver<bool>,
    ) -> Result<FilledBlock> {
        let mut meta = req.meta;
        if let Some(data) = self.local.get(&meta.key).await? {
            self.stats.verified_hit.fetch_add(1, Ordering::Relaxed);
            return Ok(FilledBlock {
                bytes: data,
                write_error: None,
            });
        }
        let peer = match (&req.policy, &self.peer) {
            (FetchPolicy::PeerThenUfs { peer_addr }, Some(peer)) => Some((peer_addr, peer)),
            _ => None,
        };
        let mut promoted = false;
        let slot = if req.priority == FetchPriority::Background {
            tokio::select! {
                biased;
                _ = promotion.wait_for(|raised| *raised) => {
                    promoted = true;
                    None
                }
                slot = self.background.acquire() => Some(slot.unwrap()),
            }
        } else {
            None
        };
        let _foreground_slot = if slot.is_none() && req.priority != FetchPriority::Readahead {
            let _wait = WaitGuard::enter(&self.stats.foreground_waiters);
            Some(self.foreground.acquire().await.unwrap())
        } else {
            None
        };
        if resolve_size && peer.is_none() {
            meta.file_size = self.source.file_size(&meta).await?;
        }
        let len = if resolve_size && peer.is_some() {
            meta.block_size
        } else {
            meta.expected_block_len()?
        };
        if len as usize > self.limit {
            return Err(Error::InvalidArgument(
                "block exceeds in-flight byte budget".into(),
            ));
        }
        let background = async {
            self.pace(len).await;
            self.background_bytes
                .clone()
                .acquire_many_owned(len)
                .await
                .unwrap()
        };
        let admitted = if slot.is_some() {
            tokio::select! {
                biased;
                _ = promotion.wait_for(|raised| *raised) => {
                    promoted = true;
                    None
                }
                permit = background => Some(permit),
            }
        } else {
            None
        };
        if promoted {
            self.stats
                .priority_promotions
                .fetch_add(1, Ordering::Relaxed);
        }
        let permit = match admitted {
            Some(permit) => permit,
            None if req.priority == FetchPriority::Readahead => self
                .readahead_bytes
                .clone()
                .acquire_many_owned(len)
                .await
                .unwrap(),
            None => self.budget.clone().acquire_many_owned(len).await.unwrap(),
        };
        let p_idx = req.priority.index();
        let mut hit = None;
        if let Some((addr, peer)) = peer {
            let started = Instant::now();
            let peer_res = peer.read_from_peer(addr, &meta).await;
            self.stats.peer_fetch_latency.observe(started.elapsed());
            match peer_res {
                Ok(Some(bytes)) => {
                    let checked = if resolve_size && !bytes.is_empty() && bytes.len() <= len as usize
                    {
                        bytes
                    } else {
                        check_len(bytes, len)?
                    };
                    self.stats.peer_hit.fetch_add(1, Ordering::Relaxed);
                    self.stats.peer_bytes_by_priority[p_idx]
                        .fetch_add(checked.len() as u64, Ordering::Relaxed);
                    hit = Some(checked);
                }
                Ok(None) | Err(Error::Io(_)) | Err(Error::NotFound(_)) => {}
                Err(e) => return Err(e),
            }
        }
        let data = match hit {
            Some(bytes) => bytes,
            None => {
                if resolve_size && peer.is_some() {
                    meta.file_size = self.source.file_size(&meta).await?;
                }
                let len = meta.expected_block_len()?;
                self.stats.ufs_fetch.fetch_add(1, Ordering::Relaxed);
                let started = Instant::now();
                let ufs_res = self.source.fetch(&meta).await;
                self.stats.ufs_fetch_latency.observe(started.elapsed());
                let checked = check_len(ufs_res?, len)?;
                self.stats.ufs_bytes_by_priority[p_idx]
                    .fetch_add(checked.len() as u64, Ordering::Relaxed);
                checked
            }
        };
        let write_error = self.local.put(meta.key, data.clone()).await.err();
        if let Some(error) = &write_error {
            self.stats
                .cache_write_failed
                .fetch_add(1, Ordering::Relaxed);
            tracing::warn!(%error,key=?meta.key,"cache write failed");
        } else {
            self.stats.fetched_written.fetch_add(1, Ordering::Relaxed);
        }
        Ok(FilledBlock {
            bytes: Bytes::from_owner(BudgetedBlock {
                data,
                _permit: permit,
            }),
            write_error: write_error.map(Arc::new),
        })
    }
}

#[async_trait]
impl FetchEngine for P0FetchEngine {
    async fn fetch(&self, req: FetchRequest) -> Result<Option<Bytes>> {
        self.read(req, false).await.map(Some)
    }
}

fn copy_error(e: &Error) -> Error {
    use Error::*;
    match e {
        InvalidArgument(s) => InvalidArgument(s.clone()),
        NotFound(s) => NotFound(s.clone()),
        OutOfRange(s) => OutOfRange(s.clone()),
        StaleVersion(s) => StaleVersion(s.clone()),
        InvalidMount(s) => InvalidMount(s.clone()),
        Unsupported(s) => Unsupported(s.clone()),
        Cancelled(s) => Cancelled(s.clone()),
        Protocol(s) => Protocol(s.clone()),
        Consensus(s) => Consensus(s.clone()),
        Internal(s) => Internal(s.clone()),
        Io(e) => Io(std::io::Error::new(e.kind(), e.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::poll;
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    #[derive(Default)]
    struct Store {
        blocks: Mutex<HashMap<BlockKey, Bytes>>,
        full: AtomicBool,
    }
    #[async_trait]
    impl LocalBlockStore for Store {
        async fn get(&self, k: &BlockKey) -> Result<Option<Bytes>> {
            Ok(self.blocks.lock().get(k).cloned())
        }
        async fn put(&self, k: BlockKey, v: Bytes) -> Result<()> {
            if self.full.load(Ordering::Relaxed) {
                return Err(std::io::Error::other("disk full").into());
            }
            self.blocks.lock().insert(k, v);
            Ok(())
        }
        async fn remove(&self, k: &BlockKey) -> Result<()> {
            self.blocks.lock().remove(k);
            Ok(())
        }
        async fn contains(&self, k: &BlockKey) -> bool {
            self.blocks.lock().contains_key(k)
        }
    }
    struct Source {
        calls: AtomicUsize,
        gate: Semaphore,
        active: AtomicUsize,
    }
    struct Active<'a>(&'a AtomicUsize);
    impl Drop for Active<'_> {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::Relaxed);
        }
    }
    #[async_trait]
    impl FetchSource for Source {
        async fn fetch(&self, m: &FetchBlockMeta) -> Result<Bytes> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.active.fetch_add(1, Ordering::Relaxed);
            let _active = Active(&self.active);
            self.gate.acquire().await.unwrap().forget();
            match m.etag.as_str() {
                "old" => Err(Error::StaleVersion(m.etag.clone())),
                "short" => Ok(Bytes::from_static(b"x")),
                _ => Ok(Bytes::from_static(b"xyz")),
            }
        }
    }
    fn setup() -> (P0FetchEngine, Arc<Store>, Arc<Source>) {
        let store = Arc::new(Store::default());
        let src = Arc::new(Source {
            calls: 0.into(),
            gate: Semaphore::new(0),
            active: 0.into(),
        });
        (
            P0FetchEngine::new(store.clone(), src.clone(), 3),
            store,
            src,
        )
    }
    fn request(id: u64) -> FetchRequest {
        FetchRequest {
            meta: FetchBlockMeta {
                key: BlockKey::new(id, 1, 0),
                mount_id: 1,
                mount_rev: 1,
                block_size: 65536,
                file_size: 3,
                etag: "ok".into(),
                ufs_rel_path: "x".into(),
            },
            priority: FetchPriority::Foreground,
            policy: FetchPolicy::UfsOnly,
        }
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn late_subscribers_share_read_and_first_can_cancel() {
        let (engine, _, src) = setup();
        let mut waiters = Vec::new();
        let (ready, mut joined) = tokio::sync::mpsc::unbounded_channel();
        for i in 0..64 {
            let engine = engine.clone();
            let ready = ready.clone();
            waiters.push(tokio::spawn(async move {
                let mut f = engine.fetch(request(1));
                assert!(poll!(&mut f).is_pending());
                ready.send(()).unwrap();
                f.await.unwrap().unwrap()
            }));
            // Start the followers after the first reader is inside the source.
            if i == 0 {
                joined.recv().await.unwrap();
            }
        }
        for _ in 1..64 {
            joined.recv().await.unwrap();
        }
        let first = waiters.remove(0);
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        assert_eq!(src.calls.load(Ordering::Relaxed), 1);
        let mut local = request(1);
        local.policy = FetchPolicy::LocalOnly;
        assert!(matches!(engine.fetch(local).await, Err(Error::NotFound(_))));
        src.gate.add_permits(1);
        for task in waiters {
            assert_eq!(task.await.unwrap(), &b"xyz"[..]);
        }
        assert_eq!(
            engine.fetch(request(1)).await.unwrap().unwrap(),
            &b"xyz"[..]
        );
        assert_eq!(src.calls.load(Ordering::Relaxed), 1);
        assert_eq!(engine.stats.singleflight_dedup.load(Ordering::Relaxed), 63);
        assert_eq!(
            engine.stats.ufs_bytes_by_priority[0].load(Ordering::Relaxed),
            3
        );
    }

    #[tokio::test]
    async fn ufs_source_reads_conditional_tail() {
        let ufs = Arc::new(open_ufs::MockUfs::new());
        let mut meta = request(1).meta;
        let mut data = vec![0; 65536];
        data.extend_from_slice(b"tail");
        meta.key.block_idx = 1;
        meta.file_size = data.len() as u64;
        meta.etag = ufs.put(&meta.ufs_rel_path, data);
        let source = UfsSource::new(ufs.clone());
        assert_eq!(source.fetch(&meta).await.unwrap(), &b"tail"[..]);
        ufs.put(&meta.ufs_rel_path, vec![1; 65540]);
        assert!(matches!(
            source.fetch(&meta).await,
            Err(Error::StaleVersion(_))
        ));
    }
    #[tokio::test]
    async fn last_cancellation_releases_upstream_and_budget() {
        let (engine, store, src) = setup();
        let mut a = engine.fetch(request(2));
        let mut b = engine.fetch(request(2));
        assert!(poll!(&mut a).is_pending() && poll!(&mut b).is_pending());
        assert_eq!(src.active.load(Ordering::Relaxed), 1);
        drop(a);
        drop(b);
        assert_eq!(src.active.load(Ordering::Relaxed), 0);
        assert!(store.blocks.lock().is_empty());
        assert!(engine.flights.lock().is_empty());
        assert_eq!(engine.budget.available_permits(), 3);
    }
    #[tokio::test]
    async fn slow_reader_holds_budget_and_full_disk_is_nonfatal() {
        let (engine, store, src) = setup();
        store.full.store(true, Ordering::Relaxed);
        src.gate.add_permits(2);
        let first = engine.fetch(request(1)).await.unwrap().unwrap();
        let mut second = engine.fetch(request(2));
        assert!(poll!(&mut second).is_pending());
        assert_eq!(src.calls.load(Ordering::Relaxed), 1);
        drop(first);
        assert_eq!(second.await.unwrap().unwrap(), &b"xyz"[..]);
        assert_eq!(engine.cache_write_failed(), 2);
    }
    #[tokio::test]
    async fn shared_errors_never_commit() {
        for tag in ["old", "short"] {
            let (engine, store, src) = setup();
            let mut r = request(1);
            r.meta.etag = tag.into();
            let mut a = engine.fetch(r.clone());
            let mut b = engine.fetch(r);
            assert!(poll!(&mut a).is_pending() && poll!(&mut b).is_pending());
            src.gate.add_permits(1);
            for error in [a.await.unwrap_err(), b.await.unwrap_err()] {
                assert!(matches!(
                    (tag, error),
                    ("old", Error::StaleVersion(_)) | ("short", Error::Protocol(_))
                ));
            }
            assert!(store.blocks.lock().is_empty());
            assert_eq!(src.calls.load(Ordering::Relaxed), 1);
        }
    }
    enum Peer {
        Hit,
        Miss,
        Timeout,
        Short,
    }
    #[async_trait]
    impl PeerBlockReader for Peer {
        async fn read_from_peer(&self, _: &str, _: &FetchBlockMeta) -> Result<Option<Bytes>> {
            match self {
                Peer::Hit => Ok(Some(Bytes::from_static(b"xyz"))),
                Peer::Miss => Ok(None),
                Peer::Short => Ok(Some(Bytes::from_static(b"x"))),
                Peer::Timeout => Err(std::io::Error::from(std::io::ErrorKind::TimedOut).into()),
            }
        }
    }
    #[tokio::test]
    async fn peer_success_bad_length_and_conditional_fallback() {
        for peer in [Peer::Hit, Peer::Miss, Peer::Timeout, Peer::Short] {
            let (mut engine, store, source) = setup();
            let hit = matches!(peer, Peer::Hit);
            let short = matches!(peer, Peer::Short);
            engine.peer = Some(Arc::new(peer));
            source.gate.add_permits(1);
            let mut req = request(1);
            req.meta.etag = "old".into();
            req.policy = FetchPolicy::PeerThenUfs {
                peer_addr: "old-primary".into(),
            };
            let result = engine.fetch(req).await;
            if hit {
                assert_eq!(result.unwrap().unwrap(), "xyz");
                assert_eq!(engine.stats.verified_hit.load(Ordering::Relaxed), 0);
                assert_eq!(engine.stats.peer_hit.load(Ordering::Relaxed), 1);
                assert_eq!(store.blocks.lock().len(), 1);
            } else if short {
                assert!(matches!(result, Err(Error::Protocol(_))));
            } else {
                assert!(matches!(result, Err(Error::StaleVersion(_))));
            }
            assert_eq!(
                source.calls.load(Ordering::Relaxed),
                usize::from(!hit && !short)
            );
        }
    }
    #[tokio::test]
    async fn full_readahead_queue_drops_new_work() {
        let (engine, _, _) = setup();
        for id in 1..=8 {
            assert!(engine.submit_readahead(request(id).meta, FetchPolicy::UfsOnly));
        }
        assert!(!engine.submit_readahead(request(9).meta, FetchPolicy::UfsOnly));
        engine.stop_readahead().await;
        assert!(engine.flights.lock().is_empty());
    }
    #[tokio::test]
    async fn foreground_promotes_paced_and_queued_background_flights() {
        let (_, store, src) = setup();
        let engine = P0FetchEngine::with_peer_and_qos(
            store,
            src.clone(),
            6,
            None,
            FetchQos {
                bytes_per_sec: 1,
                background_concurrency: 1,
            },
        );
        let background = |id| FetchRequest {
            priority: FetchPriority::Background,
            ..request(id)
        };
        let mut paced = engine.fetch(background(1));
        let mut queued = engine.fetch(background(2));
        assert!(poll!(&mut paced).is_pending() && poll!(&mut queued).is_pending());
        assert_eq!(src.calls.load(Ordering::Relaxed), 0);
        src.gate.add_permits(2);
        for id in [2, 1] {
            let result = tokio::time::timeout(
                std::time::Duration::from_millis(500),
                engine.fetch(request(id)),
            )
            .await
            .unwrap();
            assert_eq!(result.unwrap().unwrap(), "xyz");
        }
        assert_eq!(paced.await.unwrap().unwrap(), "xyz");
        assert_eq!(queued.await.unwrap().unwrap(), "xyz");
        assert_eq!(src.calls.load(Ordering::Relaxed), 2);
        assert_eq!(engine.stats.priority_promotions.load(Ordering::Relaxed), 2);
        assert_eq!(engine.stats.ufs_fetch_latency.count(), 2);
    }
}
