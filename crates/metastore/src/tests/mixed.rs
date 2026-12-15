//! Opt-in StatPath and ImportPage workload. The client runs in a separate
//! process to keep its CPU and IO out of the MetaStore measurements.
use super::*;
use std::{env, process::Command, time::Instant};

fn arg(name: &str, default: usize) -> usize {
    env::var(name)
        .map(|s| s.parse().unwrap())
        .unwrap_or(default)
}
fn token() -> open_common::config::InternalToken {
    open_common::config::InternalToken("mixed-load-fixture".into())
}
type Client = MetaServiceClient<tonic::transport::Channel>;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "physical host mixed StatPath and ImportPage benchmark"]
async fn stat_path_load() {
    let scene = env::var("SCENE").unwrap_or_else(|_| "shared".to_owned());
    assert!(matches!(
        scene.as_str(),
        "read" | "shared" | "same_dir" | "other_mount" | "refresh"
    ));
    if let Ok(url) = env::var("STAT_BENCH_CLIENT_URL") {
        assert!(url.starts_with("http://127.0.0.1:"));
        return clients(url, scene).await;
    }
    let (master_addr, server) = registry_with(Registry {
        secondary: true,
        ..Default::default()
    })
    .await;
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = MetaStoreConfig {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        master_addr,
        backend: MetaBackend::RocksDb,
        data_dir: dir.path().into(),
        ..Default::default()
    };
    cfg.internal_token = token();
    cfg.raft.peers.insert(1, cfg.listen_addr);
    let u = Arc::new(open_ufs::MockUfs::new());
    let count = arg("HOT", 10000);
    for n in 0..count {
        u.put(&format!("hot/f{n:07}"), (n as u64).to_be_bytes());
    }
    let source = u.clone();
    let h = start_with_ufs_factory(cfg, Arc::new(move |_| Ok(source.clone())))
        .await
        .unwrap();
    let addr = format!("http://{}", h.addr());
    let mut client = Client::connect(addr.clone()).await.unwrap();
    let imported = client
        .import(ImportRequest {
            mount_id: 7,
            ufs_rel_path: "hot/".into(),
            recursive: true,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(imported.imported_files, count as u64);
    let prefix = if scene == "same_dir" { "hot" } else { "bulk" };
    if scene != "read" && scene != "refresh" {
        for n in 0..arg("COLD", 1_000_000) {
            u.put(&format!("{prefix}/z{n:07}"), b"new");
        }
    }
    let run = |case: &str, readers: usize, seconds: usize| {
        let exe = env::current_exe().unwrap();
        let mut cmd = if let Ok(cpus) = env::var("CLIENT_CPU") {
            let mut cmd = Command::new("taskset");
            cmd.args(["-c", &cpus]).arg(exe);
            cmd
        } else {
            Command::new(exe)
        };
        let status = cmd
            .args([
                "--exact",
                "tests::mixed::stat_path_load",
                "--ignored",
                "--nocapture",
            ])
            .env("STAT_BENCH_CLIENT_URL", &addr)
            .env("SCENE", case)
            .env(
                "TOKIO_WORKER_THREADS",
                arg("CLIENT_THREADS", 12).to_string(),
            )
            .env("READERS", readers.to_string())
            .env("SECONDS_RUN", seconds.to_string())
            .status()
            .unwrap();
        assert!(status.success(), "benchmark client exited with {status}");
    };
    run("read", 64, 1);
    let (a, b) = h.cache_stats();
    run(&scene, arg("READERS", 64), arg("SECONDS_RUN", 5));
    let (i, d) = h.cache_stats();
    println!(
        "scene={scene} inode_hits={} inode_misses={} dentry_hits={} dentry_misses={}",
        i.hits - a.hits,
        i.misses - a.misses,
        d.hits - b.hits,
        d.misses - b.misses
    );
    drop(client);
    h.shutdown().await.unwrap();
    server.abort();
}

fn path(n: usize) -> StatPathRequest {
    StatPathRequest {
        path: format!("/models/hot/f{n:07}"),
        root_shard_end: 0,
    }
}

async fn write(mut client: Client, scene: String, until: Instant) -> u64 {
    let mut done = 0;
    if scene == "refresh" {
        let id = client
            .stat_path(path(0))
            .await
            .unwrap()
            .into_inner()
            .inode_id;
        while Instant::now() < until {
            let r = client
                .refresh(RefreshRequest {
                    inode_id: id,
                    expected_version: 1,
                })
                .await
                .unwrap()
                .into_inner();
            assert_eq!((r.file_version, r.size), (1, 8));
            done += 1;
        }
        return done;
    }
    let same = scene == "same_dir";
    let mut req = ImportPageRequest {
        target: Some(ImportRequest {
            mount_id: if scene == "other_mount" { 8 } else { 7 },
            ufs_rel_path: if same { "hot/" } else { "bulk/" }.into(),
            recursive: true,
        }),
        page_token: if same {
            format!("hot/f{:07}", arg("HOT", 10000) - 1)
        } else {
            String::new()
        },
    };
    while Instant::now() < until {
        let page = client
            .import_page(open_proto::rpc::internal_request(req.clone(), &token()))
            .await
            .unwrap()
            .into_inner();
        assert!(page.imported_files > 0);
        done += page.imported_files;
        req.page_token = page.next_page_token;
        assert!(
            !req.page_token.is_empty(),
            "increase COLD so writes span the measurement"
        );
    }
    done
}

async fn clients(url: String, scene: String) {
    let hot = arg("HOT", 10000);
    let mut clients = Vec::new();
    for _ in 0..arg("CHANNELS", 16) {
        clients.push(Client::connect(url.clone()).await.unwrap());
    }
    let writer = Client::connect(url).await.unwrap();
    let concurrency = arg("READERS", 64);
    let mut readers = tokio::task::JoinSet::new();
    let seconds = arg("SECONDS_RUN", 5);
    assert!(seconds > 0 && hot > 0 && !clients.is_empty());
    let start = Instant::now();
    let until = start + Duration::from_secs(seconds as u64);
    let bg = (scene != "read").then(|| tokio::spawn(write(writer, scene.clone(), until)));
    for id in 0..concurrency {
        let mut client = clients[id % clients.len()].clone();
        let single = scene == "refresh";
        readers.spawn(async move {
            let mut rng = id as u64 + 1;
            let mut latencies = vec![];
            while Instant::now() < until {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                let n = if single { 0 } else { rng as usize % hot };
                let t = Instant::now();
                let attr = client.stat_path(path(n)).await.unwrap().into_inner();
                latencies.push(t.elapsed().as_micros() as u32);
                assert_eq!((attr.mount_id, attr.file_version, attr.size), (7, 1, 8));
                assert_eq!(attr.ufs_rel_path, format!("hot/f{n:07}"));
                assert_eq!(attr.etag, {
                    use std::hash::{DefaultHasher, Hasher};
                    let mut h = DefaultHasher::new();
                    h.write(&(n as u64).to_be_bytes());
                    format!("{:016x}", h.finish())
                });
            }
            latencies
        });
    }
    let mut all = vec![];
    while let Some(r) = readers.join_next().await {
        all.extend(r.unwrap());
    }
    let duration = start.elapsed().as_secs_f64();
    let done = match bg {
        Some(w) => w.await.unwrap(),
        None => 0,
    };
    let wall = start.elapsed().as_secs_f64();
    assert!(concurrency == 0 || !all.is_empty());
    assert!(scene == "read" || done > 0);
    all.sort_unstable();
    let p = |q: usize| {
        if all.is_empty() {
            0
        } else {
            all[all.len() * q / 1000]
        }
    };
    println!(
        "reads={} qps={:.1} p50_us={} p99_us={} p999_us={} writes={} writes_per_s={:.1}",
        all.len(),
        all.len() as f64 / duration,
        p(500),
        p(990),
        p(999),
        done,
        done as f64 / wall
    );
}
