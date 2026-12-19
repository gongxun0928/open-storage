//! End-to-end metadata benchmark. Only the S3 origin is synthetic.
#![cfg(feature = "all-in-one")]

#[path = "import_perf/stat.rs"]
mod stat;

use anyhow::{Result, ensure};
use axum::{
    Router,
    extract::{Query, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use open_client::{CacheFileSystem, InodeKind, JobState};
use open_common::{
    ClientConfig, MasterConfig, MetaStoreConfig, MountConfig, UfsCredentials, config::InternalToken,
};
use std::{
    collections::HashMap,
    fmt::Write,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};
use tokio::{
    sync::Notify,
    time::{sleep, timeout},
};

#[derive(Default)]
struct Race {
    heads: AtomicU64,
    parked: Notify,
    resume: Notify,
}

struct Source {
    count: usize,
    depth: usize,
    lists: AtomicU64,
    version: AtomicU64,
    race: Option<Race>,
}

impl Source {
    fn path(&self, i: usize) -> String {
        let mut s = "tree/".to_owned();
        for d in 0..self.depth {
            write!(s, "d{d}-{:06}/", i / 1000).unwrap();
        }
        write!(s, "f{i:08}").unwrap();
        s
    }
}

async fn list(State(s): State<Arc<Source>>, Query(q): Query<HashMap<String, String>>) -> Response {
    s.lists.fetch_add(1, Relaxed);
    let (prefix, count) = match q.get("prefix").map(String::as_str) {
        Some("tree/") => ("tree/", s.count),
        Some("warm/") => ("warm/", stat::HOT),
        _ => return StatusCode::BAD_REQUEST.into_response(),
    };
    let path = |i| {
        if prefix == "warm/" {
            format!("warm/f{i:08}")
        } else {
            s.path(i)
        }
    };
    let start = q.get("start-after").map_or(0, |k| {
        k.rsplit_once('f').unwrap().1.parse::<usize>().unwrap() + 1
    });
    let end = count.min(start + 1000);
    let mut xml = format!(
        "<ListBucketResult><Name>bucket</Name><Prefix>{prefix}</Prefix><IsTruncated>{}</IsTruncated>",
        end < count
    );
    for i in start..end {
        write!(xml, "<Contents><Key>{}</Key><Size>4096</Size>", path(i)).unwrap();
        // Only the contended file lacks a LIST validator. Park its fallback
        // HEAD after batch preparation so the point import wins the CAS.
        if i != 0 || s.race.is_none() {
            write!(xml, r#"<ETag>"{i:032x}"</ETag>"#).unwrap();
        }
        xml.push_str("<LastModified>2026-12-01T00:00:00Z</LastModified></Contents>");
    }
    if end < count {
        write!(xml, "<NextContinuationToken>{end}</NextContinuationToken>").unwrap();
    }
    xml.push_str("</ListBucketResult>");
    ([(header::CONTENT_TYPE, "application/xml")], xml).into_response()
}

async fn contender(State(source): State<Arc<Source>>) -> Response {
    let race = source.race.as_ref().unwrap();
    let head = race.heads.fetch_add(1, Relaxed);
    if head == 1 {
        race.parked.notify_one();
        race.resume.notified().await;
    }
    (
        [
            (header::CONTENT_LENGTH, "4096".to_owned()),
            (
                header::ETAG,
                match head {
                    0 => "\"original\"".into(),
                    1 => "\"stale\"".into(),
                    _ => format!("\"{:032x}\"", 0),
                },
            ),
        ],
        (),
    )
        .into_response()
}

async fn hot(State(s): State<Arc<Source>>) -> Response {
    (
        [
            (header::CONTENT_LENGTH, "4096".to_owned()),
            (header::ETAG, format!("\"hot-{}\"", s.version.load(Relaxed))),
        ],
        (),
    )
        .into_response()
}

async fn verify(fs: &CacheFileSystem, source: &Source) -> Result<()> {
    let root = fs.stat("/dataset/tree").await?;
    let mut pending = vec![(root.inode_id, "tree".to_owned())];
    let mut seen = vec![false; source.count];
    let mut dirs = 0;
    while let Some((id, path)) = pending.pop() {
        dirs += 1;
        let mut token = String::new();
        loop {
            let page = fs.read_dir_plus_page(id, &token, 1000).await?;
            for child in page.entries {
                let a = child.attr.unwrap();
                ensure!(a.parent_id == id && child.entry.inode_id == a.inode_id);
                if a.kind == InodeKind::Directory {
                    pending.push((a.inode_id, format!("{path}/{}", a.name)));
                } else {
                    let i = a.name.strip_prefix('f').unwrap().parse::<usize>()?;
                    let version = if i == 0 && source.race.is_some() {
                        2
                    } else {
                        1
                    };
                    ensure!(
                        !seen[i]
                            && a.size == 4096
                            && a.etag == format!("{i:032x}")
                            && a.file_version == version
                            && a.ufs_rel_path == source.path(i)
                            && a.ufs_rel_path == format!("{path}/{}", a.name)
                    );
                    seen[i] = true;
                }
            }
            if page.next_page_token.is_empty() {
                break;
            }
            token = page.next_page_token;
        }
    }
    ensure!(dirs == 1 + source.depth * source.count.div_ceil(1000) && seen.into_iter().all(|x| x));
    Ok(())
}

enum Case {
    Import,
    Race,
    Mixed,
}

async fn run(case: Case) -> Result<()> {
    let race = matches!(case, Case::Race);
    let mixed = matches!(case, Case::Mixed);
    let arg = |k: &str, n: usize| {
        if race || mixed {
            n
        } else {
            std::env::var(format!("IMPORT_{k}")).map_or(n, |s| s.parse().unwrap())
        }
    };
    let count = match case {
        Case::Race => 3,
        Case::Mixed => 1_000_000,
        Case::Import => arg("FILES", 100_000),
    };
    let depth = arg("DEPTH", 1);
    let readers = arg("READERS", 0);
    let refresh = arg("REFRESH", 0);
    let source = Arc::new(Source {
        count,
        depth,
        lists: 0.into(),
        version: 1.into(),
        race: race.then(Race::default),
    });
    let addr = "127.0.0.1:0".parse()?;
    let mut router = Router::new()
        .route("/bucket", get(list))
        .route("/bucket/", get(list))
        .route("/bucket/hot", get(hot));
    if race {
        router = router.route(&format!("/bucket/{}", source.path(0)), get(contender));
    }
    let router = router.with_state(source.clone());
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let dir = tempfile::tempdir()?;
    let reserved = std::net::TcpListener::bind(addr)?;
    let token = InternalToken("import-benchmark".into());
    let mut cfg = MasterConfig {
        listen_addr: addr,
        internal_token: token.clone(),
        data_dir: dir.path().join("master"),
        metastore_addrs: vec![format!("http://{}", reserved.local_addr()?)],
        ..Default::default()
    };
    cfg.raft.peers.insert(1, addr);
    let mut master = open_master::start(cfg.clone()).await?;
    cfg.listen_addr = master.addr();
    let client = ClientConfig {
        master_addr: format!("http://{}", master.addr()),
        ..Default::default()
    };
    let mut mc = MetaStoreConfig {
        listen_addr: reserved.local_addr()?,
        internal_token: token,
        data_dir: dir.path().join("meta"),
        master_addr: client.master_addr.clone(),
        ..Default::default()
    };
    mc.raft.peers.insert(1, addr);
    drop(reserved);
    let meta = open_metastore::start(mc).await?;
    let fs = CacheFileSystem::connect(client.clone()).await?;
    let mount = fs
        .create_mount(
            "dataset",
            &MountConfig {
                endpoint,
                bucket: "bucket".into(),
                region: "us-east-1".into(),
                prefix: String::new(),
                credentials: UfsCredentials::Anonymous,
                block_size: 1 << 20,
            },
        )
        .await?;
    if race {
        fs.import(mount.mount_id, &source.path(0), false).await?;
    }
    if mixed {
        ensure!(fs.import(mount.mount_id, "warm/", true).await?.files == stat::HOT as u64);
        stat::window(&client, &fs, None).await?;
    }
    if readers > 0 || refresh > 0 {
        fs.import(mount.mount_id, "hot", false).await?;
    }
    if refresh > 0 {
        let mut attr = fs.stat("/dataset/hot").await?;
        let t = Instant::now();
        for version in 2..=refresh as u64 + 1 {
            source.version.store(version, Relaxed);
            attr = fs.refresh(attr.inode_id, version - 1).await?;
            ensure!(attr.file_version == version && attr.etag == format!("hot-{version}"));
        }
        println!("refresh={refresh} elapsed={:.6}", t.elapsed().as_secs_f64());
    } else {
        let mut cancelled = false;
        let mut restart = arg("RESTART", 0) > 0;
        let mut cancel = arg("CANCEL", 0) > 0;
        let passes = arg("PASSES", if cancel { 2 } else { 1 });
        ensure!(!cancel || passes >= 2, "cancellation needs a second pass");
        for pass in 1..=passes {
            let running = Arc::new(AtomicBool::new(true));
            let mut tasks = Vec::new();
            for _ in 0..readers {
                let fs = fs.clone();
                let running = running.clone();
                tasks.push(tokio::spawn(async move {
                    let mut times = Vec::new();
                    while running.load(Relaxed) {
                        let t = Instant::now();
                        let a = fs.stat("/dataset/hot").await.unwrap();
                        times.push(t.elapsed().as_micros() as u64);
                        assert_eq!(
                            (a.file_version, a.size, a.etag.as_str()),
                            (1, 4096, "hot-1")
                        );
                    }
                    times
                }));
            }
            source.lists.store(0, Relaxed);
            let start = Instant::now();
            let job = fs.import_async("/dataset/tree/").await?;
            if mixed {
                stat::window(&client, &fs, Some(job.job_id)).await?;
            }
            if let Some(race) = &source.race {
                timeout(Duration::from_secs(5), race.parked.notified())
                    .await
                    .map_err(|_| anyhow::anyhow!("expected parked HEAD for first listed file"))?;
                // Commit v2 while the listed batch still expects v1.
                fs.import(mount.mount_id, &source.path(0), false).await?;
                race.resume.notify_one();
            }
            let status = loop {
                sleep(Duration::from_millis(8)).await;
                let j = fs.get_job_status(job.job_id).await?;
                if !matches!(j.state, JobState::Pending | JobState::Running) {
                    break j;
                }
                if j.progress.imported_files > count as u64 / 3 {
                    if restart {
                        master.shutdown().await?;
                        master = open_master::start(cfg.clone()).await?;
                        restart = false;
                        println!(
                            "restarted job={} from={}",
                            job.job_id, j.progress.imported_files
                        );
                    } else if cancel {
                        fs.cancel_job(job.job_id).await?;
                        cancel = false;
                    }
                }
            };
            let dt = start.elapsed().as_secs_f64();
            running.store(false, Relaxed);
            let mut times = Vec::new();
            for task in tasks {
                times.extend(task.await?);
            }
            times.sort_unstable();
            println!(
                "pass={pass} depth={depth} files={} dirs={} lists={} elapsed={dt:.6} reads={} p99us={} state={}",
                status.progress.imported_files,
                status.progress.completed_dirs,
                source.lists.load(Relaxed),
                times.len(),
                times.get(times.len() * 99 / 100).copied().unwrap_or(0),
                status.state
            );
            if status.state == JobState::Cancelled {
                ensure!(status.progress.imported_files < count as u64 && !cancelled);
                cancelled = true;
                continue;
            }
            ensure!(status.state == JobState::Succeeded, "{}", status.error);
            ensure!(
                status.progress.imported_files == count as u64
                    && status.progress.completed_dirs == (1 + depth * count.div_ceil(1000)) as u64
            );
        }
        ensure!(
            !restart && !cancel && cancelled == (arg("CANCEL", 0) > 0),
            "requested disruption did not run"
        );
        if let Some(race) = &source.race {
            ensure!(
                race.heads.load(Relaxed) == 4,
                "expected the seed, two competing HEADs and one retry of the stale object"
            );
            ensure!(source.lists.load(Relaxed) == 1, "unexpected page replay");
        }
        let lists = source.lists.load(Relaxed);
        verify(&fs, &source).await?;
        ensure!(
            source.lists.load(Relaxed) == lists,
            "verification re-listed the origin"
        );
        println!("verified {count}");
    }
    drop(fs);
    meta.shutdown().await?;
    master.shutdown().await?;
    server.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 12)]
#[ignore = "physical-machine Import benchmark"]
async fn import_perf() -> Result<()> {
    timeout(Duration::from_secs(600), run(Case::Import)).await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_import_preserves_winner_and_retries_siblings() -> Result<()> {
    timeout(Duration::from_secs(15), run(Case::Race)).await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 48)]
#[ignore = "physical-machine SDK StatPath and Import benchmark"]
async fn stat_during_import() -> Result<()> {
    timeout(Duration::from_secs(300), run(Case::Mixed)).await?
}
