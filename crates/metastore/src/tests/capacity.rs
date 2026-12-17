//! Opt-in Linux capacity benchmark. All data stays in an isolated fixture.
use super::*;
use crate::backend::{child_key, encode, inode_key};
use crate::tree::Inode;
use std::{env, fs, path::PathBuf, time::Instant};

const DIR: &str = "012345678901234567890123456789012345678901234567890123456789012";
const FIRST: u64 = ROOT_INODE_ID + 3;

fn fixture() -> (PathBuf, u64) {
    let path = PathBuf::from(env::var_os("CAP_DIR").expect("set CAP_DIR to a dedicated fixture"));
    let count = env::var("CAP_FILES").unwrap().parse().unwrap();
    assert!((1_000_000..=100_000_000).contains(&count));
    (path, count)
}

// Deterministic keys and ETags with less cross-record redundancy than padded decimals.
fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}

fn name(n: u64) -> String {
    format!("{n:08x}{:016x}{:08x}", mix(n), mix(!n) as u32)
}

fn file(n: u64) -> Inode {
    let name = name(n);
    Inode {
        id: FIRST + n,
        parent: FIRST - 1,
        path: format!("{DIR}/{name}"),
        name,
        mount: 7,
        rev: 3,
        version: 1,
        etag: format!("{:016x}{:016x}", mix(n + 500_000_000), mix(n + 700_000_000)),
        size: 4096 + n,
        mtime: 1,
        block: 65536,
    }
}

// Build sorted, non-overlapping files so fixture creation does not dominate
// time spent exercising the read path at 100M keys.
#[test]
#[ignore = "creates a large RocksDB fixture"]
fn seed() {
    let (dir, count) = fixture();
    fs::create_dir(&dir).unwrap();
    let start = Instant::now();
    let db = rocksdb::DB::open_default(dir.join("metadata")).unwrap();
    for dentry in [true, false] {
        let dir = &dir;
        let db = &db;
        std::thread::scope(|scope| {
            for lane in 0..8 {
                scope.spawn(move || {
                    let options = rocksdb::Options::default();
                    let mut ingest = rocksdb::IngestExternalFileOptions::default();
                    ingest.set_move_files(true);
                    for lo in (lane * 250_000..count).step_by(8 * 250_000) {
                        let path = dir.join(format!("batch-{lane}.sst"));
                        let mut writer = rocksdb::SstFileWriter::create(&options);
                        writer.open(&path).unwrap();
                        for n in lo..count.min(lo + 250_000) {
                            if dentry {
                                writer
                                    .put(
                                        child_key(FIRST - 1, &name(n)),
                                        encode(&(FIRST + n)).unwrap(),
                                    )
                                    .unwrap();
                            } else {
                                writer
                                    .put(inode_key(FIRST + n), encode(&file(n)).unwrap())
                                    .unwrap();
                            }
                        }
                        writer.finish().unwrap();
                        db.ingest_external_file_opts(&ingest, vec![path]).unwrap();
                        if lo % 5_000_000 == 0 {
                            println!("seed {:?} dentry={dentry} offset={lo}", start.elapsed());
                        }
                    }
                });
            }
        });
    }
    db.put(inode_key(ROOT_INODE_ID), encode(&Inode::root()).unwrap())
        .unwrap();
    for (id, name) in [(FIRST - 2, "models"), (FIRST - 1, DIR)] {
        let folder = Inode {
            id,
            parent: id - 1,
            name: name.into(),
            mount: 7,
            rev: 3,
            ..Inode::default()
        };
        db.put(inode_key(id), encode(&folder).unwrap()).unwrap();
        db.put(child_key(id - 1, name), encode(&id).unwrap())
            .unwrap();
    }
    db.put(b"next", encode(&(FIRST + count)).unwrap()).unwrap();
    db.flush().unwrap();
    fs::write(dir.join("files"), count.to_string()).unwrap();
    println!("seeded {count} files in {:?}", start.elapsed());
}

fn option(name: &str, default: u64) -> u64 {
    env::var(name).map_or(default, |s| s.parse().unwrap())
}

fn pattern(mode: &str, i: u64, count: u64) -> u64 {
    let h = mix(i);
    match mode {
        "scan" => i % count,
        "uniform" => h % count,
        "skew" if i % 10 > 0 => h % 10_000,
        "skew" => h % count,
        "scan-hot" if i % 5 == 0 => (i / 5 + 10_000) % count,
        "scan-hot" | "hot" => h % 10_000,
        "moved" => count - 1 - h % 10_000,
        _ => panic!("unknown distribution {mode}"),
    }
}

struct Counters {
    ticks: u64,
    bytes: u64,
    rchar: u64,
    reads: u64,
}

impl Counters {
    fn now() -> Self {
        let stat = fs::read_to_string("/proc/self/stat").unwrap();
        let mut times = stat
            .rsplit_once(") ")
            .unwrap()
            .1
            .split_whitespace()
            .skip(11);
        let mut tick = || times.next().unwrap().parse::<u64>().unwrap();
        let ticks = tick() + tick();
        let io = fs::read_to_string("/proc/self/io").unwrap();
        let counter = |name: &str| {
            io.lines()
                .find_map(|l| l.strip_prefix(name))
                .unwrap()
                .parse()
                .unwrap()
        };
        let reads = env::var("CAP_DEVICE").map_or(0, |d| {
            fs::read_to_string(format!("/sys/class/block/{d}/stat"))
                .unwrap()
                .split_whitespace()
                .next()
                .unwrap()
                .parse()
                .unwrap()
        });
        Self {
            ticks,
            bytes: counter("read_bytes: "),
            rchar: counter("rchar: "),
            reads,
        }
    }
}

fn memory() {
    for line in fs::read_to_string("/proc/self/status").unwrap().lines() {
        if line.starts_with("VmRSS:") || line.starts_with("RssAnon:") {
            print!(
                " {}_kb={}",
                line.split(':').next().unwrap(),
                line.split_whitespace().nth(1).unwrap()
            );
        }
    }
    if let Ok(path) = env::var("CAP_MEMORY_STAT") {
        for line in fs::read_to_string(path).unwrap().lines() {
            if let Some(value) = line.strip_prefix("cache ") {
                print!(" page_bytes={value}");
            }
        }
    }
    println!();
}

struct Window {
    before: (CacheStats, CacheStats),
    io: Counters,
    start: Instant,
}

impl Window {
    fn new(hot: &hot::Hot) -> Self {
        Self {
            before: hot.stats(),
            io: Counters::now(),
            start: Instant::now(),
        }
    }

    fn report(self, hot: &hot::Hot, mode: &str, hist: &[u64], unit: &str) {
        let elapsed = self.start.elapsed().as_secs_f64();
        let now = Counters::now();
        let n: u64 = hist.iter().sum();
        let q = |permille| {
            let mut cumulative = 0;
            hist.iter()
                .position(|&v| {
                    cumulative += v;
                    cumulative * 1000 >= n * permille
                })
                .unwrap()
        };
        print!(
            "window={mode} n={n} sec={elapsed:.6} qps={:.0} p99_{unit}={} p999_{unit}={} cpu_ticks={} read_bytes={} rchar={} device_reads={}",
            n as f64 / elapsed,
            q(990),
            q(999),
            now.ticks - self.io.ticks,
            now.bytes - self.io.bytes,
            now.rchar - self.io.rchar,
            now.reads - self.io.reads
        );
        let (inode, child) = hot.stats();
        for (k, a, b) in [("i", self.before.0, inode), ("d", self.before.1, child)] {
            print!(
                " {k}_hits={} {k}_miss={} {k}_evict={} {k}_bypass={} {k}_entries={} {k}_charged={} {k}_sketch={}",
                b.hits - a.hits,
                b.misses - a.misses,
                b.evictions - a.evictions,
                b.bypasses - a.bypasses,
                b.entries,
                b.charged_bytes,
                b.sketch_bytes
            );
        }
        memory();
    }
}

fn histogram() -> Vec<u64> {
    vec![0; 100_001]
}

fn record(hist: &mut [u64], start: Instant) {
    hist[start.elapsed().as_micros().min(100_000) as usize] += 1;
}

fn merge(hist: &mut [u64], sample: Vec<u64>) {
    for (h, v) in hist.iter_mut().zip(sample) {
        *h += v;
    }
}

fn read_fixture() -> (PathBuf, u64) {
    let (dir, count) = fixture();
    assert_eq!(
        fs::read_to_string(dir.join("files")).unwrap(),
        count.to_string()
    );
    (dir, count)
}

// Isolate leaf lookup from gRPC, parent traversal and the read barrier.
#[test]
#[ignore = "requires seeded capacity fixture"]
fn leaf() {
    use rocksdb::perf::{PerfContext, PerfMetric, PerfStatsLevel, set_perf_stats};
    let (dir, count) = read_fixture();
    let mut store = backend::Store::open(MetaBackend::RocksDb, &dir).unwrap();
    store.hot = Arc::new(hot::Hot::new(128 << 20, 48 << 20, option("CAP_HK", 0) == 1));
    let hot = &store.hot;
    let db = store.backend.as_ref();
    let lanes = option("CAP_THREADS", 12);
    let steps = option("CAP_STEPS", count);
    assert!((1..=64).contains(&lanes) && steps > 0);
    let mut offset = 0;
    print!("before inode_size={}", size_of::<Inode>());
    memory();
    for mode in env::var("CAP_MODE").unwrap_or("scan".into()).split(',') {
        let win = Window::new(hot);
        let mut hist = histogram();
        let (mut hit, mut read) = (0, 0);
        std::thread::scope(|scope| {
            let jobs = (0..lanes)
                .map(|lane| {
                    scope.spawn(move || {
                        set_perf_stats(PerfStatsLevel::EnableCount);
                        let mut perf = PerfContext::default();
                        perf.reset();
                        let mut hist = histogram();
                        for i in lane * steps / lanes..(lane + 1) * steps / lanes {
                            let n = pattern(mode, i + offset, count);
                            let key = child_key(FIRST - 1, &name(n));
                            let t = Instant::now();
                            let id = hot
                                .child(&key, || backend::fetch(db, &key))
                                .unwrap()
                                .unwrap();
                            let ik = inode_key(id);
                            let entry = hot
                                .inode(&ik, || Ok(backend::fetch(db, &ik)?.map(Arc::new)))
                                .unwrap()
                                .unwrap();
                            record(&mut hist, t);
                            assert_eq!(
                                (id, entry.id, entry.size, entry.version),
                                (FIRST + n, FIRST + n, 4096 + n, 1)
                            );
                            assert_eq!(entry.name.as_bytes(), &key[9..]);
                        }
                        (
                            hist,
                            perf.metric(PerfMetric::BlockCacheHitCount),
                            perf.metric(PerfMetric::BlockReadCount),
                        )
                    })
                })
                .collect::<Vec<_>>();
            for job in jobs {
                let (sample, h, r) = job.join().unwrap();
                merge(&mut hist, sample);
                hit += h;
                read += r;
            }
        });
        print!("block_hit={hit} block_read={read} ");
        win.report(hot, mode, &hist, "us");
        offset += steps;
    }
}

// Only live cache allocations, excluding the database, transport and page cache.
#[test]
#[ignore = "allocates hundreds of MiB"]
fn heap() {
    let mode = env::var("CAP_MODE").unwrap_or("both".into());
    assert!(matches!(
        mode.as_str(),
        "inode" | "dentry" | "both" | "derived"
    ));
    let hot = hot::Hot::new(512 << 20, 256 << 20, false);
    print!("before inode_size={}", size_of::<Inode>());
    memory();
    let n = option("CAP_STEPS", 500_000);
    assert!((1..=800_000).contains(&n));
    for i in 0..n {
        if mode != "dentry" {
            hot.inode(&inode_key(FIRST + i), || {
                let raw = encode(&file(i))?;
                let mut cached: Inode = backend::decode(&raw)?;
                // Test-only lower bound for dropping the duplicate filename allocation.
                if mode == "derived" {
                    cached.name = String::new();
                }
                Ok(Some(Arc::new(cached)))
            })
            .unwrap()
            .unwrap();
        }
        if mode != "inode" {
            hot.child(&child_key(FIRST - 1, &name(i)), || Ok(Some(FIRST + i)))
                .unwrap()
                .unwrap();
        }
    }
    let (is, ds) = hot.stats();
    assert_eq!(is.entries, if mode == "dentry" { 0 } else { n });
    assert_eq!(ds.entries, if mode == "inode" { 0 } else { n });
    print!(
        "filled entries={n} inode_charge={} dentry_charge={}",
        is.charged_bytes, ds.charged_bytes
    );
    memory();
    if mode == "both" || mode == "derived" {
        let win = Window::new(&hot);
        let mut hist = histogram();
        for i in 0..n {
            let want = file(mix(i) % n);
            let key = child_key(FIRST - 1, &want.name);
            let t = Instant::now();
            let id = hot
                .child(&key, || panic!("unexpected backend lookup"))
                .unwrap()
                .unwrap();
            let cached = hot
                .inode(&inode_key(id), || panic!("unexpected backend lookup"))
                .unwrap()
                .unwrap();
            let mut attr = InodeAttr::from(cached.as_ref().clone());
            if mode == "derived" {
                attr.name = attr.ufs_rel_path.rsplit('/').next().unwrap().to_owned();
            }
            hist[t.elapsed().as_nanos().min(100_000) as usize] += 1;
            assert_eq!(attr, want.into());
        }
        win.report(&hot, &mode, &hist, "ns");
    }
}

type Client = MetaServiceClient<tonic::transport::Channel>;

async fn request(client: &mut Client, mode: &str, n: u64, hist: &mut [u64]) {
    if mode == "readdir" {
        let n = n % 900_000;
        let req = ReadDirRequest {
            dir_id: FIRST - 1,
            limit: 100,
            page_token: name(n),
            include_attrs: true,
        };
        let then = Instant::now();
        let page = client.read_dir(req).await.unwrap().into_inner();
        record(hist, then);
        assert_eq!(page.entries.len(), 100);
        for (index, entry) in page.entries.into_iter().enumerate() {
            let want = n + 1 + index as u64;
            assert_eq!(entry.inode_id, FIRST + want);
            assert_eq!(entry.attr.unwrap(), file(want).into());
        }
    } else {
        let want = file(n);
        let req = StatPathRequest {
            path: format!("/models/{}", want.path),
            root_shard_end: 0,
        };
        let then = Instant::now();
        let attr = client.stat_path(req).await.unwrap().into_inner();
        record(hist, then);
        assert_eq!(attr, want.into());
    }
}

async fn local_server(
    dir: PathBuf,
    hk: bool,
) -> (
    MetaStoreHandle,
    Arc<open_ufs::MockUfs>,
    tokio::task::AbortHandle,
) {
    let (addr, registry) = registry().await;
    let mut config = MetaStoreConfig {
        backend: MetaBackend::RocksDb,
        data_dir: dir,
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        master_addr: addr,
        heavykeeper: hk,
        ..Default::default()
    };
    config.raft.peers.insert(1, config.listen_addr);
    let source = Arc::new(open_ufs::MockUfs::new());
    let shared = source.clone();
    let server = start_with_ufs_factory(config, Arc::new(move |_| Ok(shared.clone())))
        .await
        .unwrap();
    (server, source, registry.abort_handle())
}

// Existing files use their own block size even when the mount default changes.
#[tokio::test]
async fn historical_file_block_size() {
    let tmp = tempfile::tempdir().unwrap();
    let (server, source, registry) = local_server(tmp.path().to_owned(), false).await;
    let legacy = tree::Command::Import(tree::ImportEntry {
        mount: 7,
        rev: 2,
        name: "models".into(),
        block: 131072,
        path: "old".into(),
        expected: 0,
        object: Some(tree::Object {
            etag: "v1".into(),
            size: 1,
            mtime: 1,
        }),
    });
    let reply = server
        .node
        .client_write(encode(&legacy).unwrap().into())
        .await
        .unwrap();
    assert!(
        backend::decode::<tree::Outcome>(&reply.data)
            .unwrap()
            .is_ok()
    );
    let mut client = Client::connect(format!("http://{}", server.addr()))
        .await
        .unwrap();
    for (name, block, version) in [("old", 131072, 2), ("new", 65536, 1)] {
        let etag = source.put(name, vec![3; 150_000]);
        client
            .import(ImportRequest {
                mount_id: 7,
                ufs_rel_path: name.into(),
                recursive: false,
            })
            .await
            .unwrap();
        let attr = client
            .stat_path(StatPathRequest {
                path: format!("/models/{name}"),
                root_shard_end: 0,
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            (attr.block_size, attr.file_version, attr.etag, attr.size),
            (block, version, etag, 150_000)
        );
    }
    drop(client);
    server.shutdown().await.unwrap();
    registry.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 16)]
#[ignore = "starts a local MetaStore on a capacity fixture"]
async fn rpc() {
    let (dir, count) = read_fixture();
    let (server, source, registry) = local_server(dir, option("CAP_HK", 0) == 1).await;
    let mut channels = Vec::new();
    for _ in 0..8 {
        channels.push(
            Client::connect(format!("http://{}", server.addr()))
                .await
                .unwrap(),
        );
    }
    let lanes = option("CAP_THREADS", 64);
    let steps = option("CAP_STEPS", 250_000);
    let seconds = option("CAP_SECONDS", 0);
    assert!(seconds <= 120);
    assert!((1..=256).contains(&lanes) && steps > 0);
    let mut offset = 0;
    for mode in env::var("CAP_MODE").unwrap_or("uniform".into()).split(',') {
        let prefix = format!("import-{}-{offset}", std::process::id());
        if mode == "mixed" {
            for n in 0..100_000 {
                source.put(&format!("{prefix}/{}", name(n)), b"x");
            }
        }
        let win = Window::new(&server.store.hot);
        let stop = win.start + Duration::from_secs(seconds);
        let writer = if mode == "mixed" {
            let mut client = channels[0].clone();
            Some(tokio::spawn(async move {
                let start = Instant::now();
                let result = client
                    .import(ImportRequest {
                        mount_id: 7,
                        ufs_rel_path: prefix,
                        recursive: true,
                    })
                    .await
                    .unwrap()
                    .into_inner();
                assert_eq!(result.imported_files, 100_000);
                start.elapsed()
            }))
        } else {
            None
        };
        let mut jobs = tokio::task::JoinSet::new();
        for lane in 0..lanes {
            let mut client = channels[lane as usize % channels.len()].clone();
            let pattern_name = match mode {
                "mixed" | "readdir" => "uniform",
                _ => mode,
            }
            .to_string();
            let mode = mode.to_string();
            jobs.spawn(async move {
                let mut hist = histogram();
                for i in lane * steps / lanes..(lane + 1) * steps / lanes {
                    if seconds > 0 && Instant::now() >= stop {
                        break;
                    }
                    let n = pattern(&pattern_name, i + offset, count);
                    request(&mut client, &mode, n, &mut hist).await;
                }
                hist
            });
        }
        let mut hist = histogram();
        while let Some(result) = jobs.join_next().await {
            merge(&mut hist, result.unwrap());
        }
        assert!(hist.iter().sum::<u64>() > 0);
        win.report(&server.store.hot, mode, &hist, "us");
        if let Some(j) = writer {
            println!(
                "imported=100000 import_sec={:.6}",
                j.await.unwrap().as_secs_f64()
            );
        }
        offset += steps;
    }
    drop(channels);
    server.shutdown().await.unwrap();
    registry.abort();
}
