//! End-to-end guardrails for #39. Only the S3 origin is simulated.
#![cfg(feature = "all-in-one")]

#[path = "version_consistency/cluster.rs"]
mod cluster;

use anyhow::{Result, ensure};
use cluster::{BLOCK, Cluster, PATH, Version};
use open_client::{CacheFileSystem, InodeAttr, JobKind, JobSpec, JobState, StreamExt};
use open_common::Error;
use std::time::Duration;
use tokio::time::{sleep, timeout};

async fn published(fs: &CacheFileSystem, v: &Version, min: u64) -> Result<InodeAttr> {
    let file = fs.open(PATH).await?;
    let a = file.attr();
    ensure!(
        a.file_version >= min && a.etag == v.etag && a.size == v.bytes.len() as u64,
        "{a:?}"
    );
    ensure!(file.read_all().await? == v.bytes, "wrong bytes for {a:?}");
    Ok(a.clone())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn overwritten_handles_and_conditional_ranges() -> Result<()> {
    let a = Version::new(10, 4 * BLOCK);
    let b = Version::new(30, 2 * BLOCK + 17);
    let c = Cluster::start(&a).await?;
    let fs = &c.fs;
    let gateway = open_s3_gateway::start(open_s3_gateway::S3GatewayConfig {
        listen_addr: "127.0.0.1:0".parse()?,
        client: c.config.clone(),
    })
    .await?;
    let url = format!("http://{}{PATH}", gateway.addr());
    let http = reqwest::Client::builder().no_proxy().build()?;
    // Each iteration gets a fresh file_version, even when returning to A.
    for warm in [0, 1, 4] {
        let old = fs.open(PATH).await?;
        let attr = old.attr();
        ensure!(attr.etag == a.etag);
        // A tiny cross-block stream is demand-driven. Publish between its
        // first byte and the next poll, before it can fetch block 1.
        let mut crossing = old.read_stream(BLOCK as u64 - 1, 2);
        if warm == 1 {
            ensure!(crossing.next().await.unwrap()? == a.bytes[BLOCK - 1..BLOCK]);
        } else if warm == 4 {
            ensure!(old.read_all().await? == a.bytes);
        }
        c.source.take_counts();
        c.source.put(&b);
        let next = fs.refresh(attr.inode_id, attr.file_version).await?;
        ensure!(next.file_version == attr.file_version + 1 && next.etag == b.etag);
        if warm == 1 {
            ensure!(matches!(
                crossing.next().await,
                Some(Err(Error::StaleVersion(_)))
            ));
            ensure!(crossing.next().await.is_none());
        }
        let mut stream = old.read_stream(0, u64::MAX);
        let mut offset = 0;
        let mut stale = false;
        while let Some(piece) = stream.next().await {
            match piece {
                Ok(bytes) => {
                    ensure!(bytes == a.bytes[offset..offset + bytes.len()]);
                    offset += bytes.len();
                }
                Err(Error::StaleVersion(_)) => {
                    stale = true;
                    ensure!(stream.next().await.is_none());
                    break;
                }
                Err(e) => return Err(e.into()),
            }
        }
        ensure!(
            stale == (warm < 4) && offset == warm * BLOCK,
            "warm={warm}, bytes={offset}, stale={stale}"
        );
        let counts = c.source.take_counts();
        ensure!(counts.bytes == 0 && counts.rejected == counts.gets);
        if warm == 4 {
            ensure!(counts.heads == 1 && counts.gets == 0);
        }
        let now = published(fs, &b, next.file_version).await?;
        let range = |v: &Version| {
            http.get(&url)
                .header("Range", "bytes=-32")
                .header("If-Match", format!("\"{}\"", v.etag))
        };
        ensure!(range(&a).send().await?.status() == 412);
        let response = range(&b).send().await?;
        ensure!(
            response.status() == 206 && response.headers()["etag"] == format!("\"{}\"", b.etag)
        );
        ensure!(response.bytes().await? == b.bytes[b.bytes.len() - 32..]);
        c.source.put(&a);
        let again = fs.refresh(now.inode_id, now.file_version).await?;
        ensure!(again.file_version == now.file_version + 1 && again.etag == a.etag);
        ensure!(fs.open(PATH).await?.attr() == &again);
    }
    let before = fs.stat(PATH).await?;
    let empty = Version::new(0, 0);
    c.source.put(&empty);
    fs.refresh(before.inode_id, before.file_version).await?;
    published(fs, &empty, before.file_version + 1).await?;
    gateway.shutdown().await?;
    c.shutdown().await
}

async fn job(fs: &CacheFileSystem, mount_id: u32, kind: JobKind) -> Result<()> {
    let mut job = fs
        .submit_job(JobSpec {
            kind,
            mount_id,
            path: "file".into(),
            recursive: false,
            replicas: 0,
            bandwidth_limit: 0,
        })
        .await?;
    while matches!(job.state, JobState::Pending | JobState::Running) {
        sleep(Duration::from_millis(10)).await;
        job = fs.get_job_status(job.job_id).await?;
    }
    ensure!(job.state == JobState::Succeeded, "{job:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn same_key_publishers_and_jobs() -> Result<()> {
    let a = Version::new(10, 2 * BLOCK);
    let b = Version::new(30, BLOCK + 17);
    let d = Version::new(50, 3 * BLOCK);
    let c = Cluster::start(&a).await?;
    let fs = &c.fs;
    let other = CacheFileSystem::connect(c.config.clone()).await?;
    let mut base = published(fs, &a, 1).await?;
    for _ in 0..12 {
        // Both publishers observed the same expected_version. A successful
        // RPC may report the other writer's ETag. Only one CAS can win.
        let publish = async |client: &CacheFileSystem, v: &Version| {
            c.source.put(v);
            client.refresh(base.inode_id, base.file_version).await
        };
        let (left, right) = tokio::try_join!(publish(fs, &b), publish(&other, &d))?;
        ensure!(left == right && left.file_version == base.file_version + 1);
        ensure!(left.etag == b.etag || left.etag == d.etag);
        ensure!(fs.stat(PATH).await? == left);
        // Reconcile the winner with the final object, then publish A with
        // competing Import and Refresh operations and an in-flight old read.
        let last = fs.refresh(left.inode_id, left.file_version).await?;
        let v = if last.etag == b.etag { &b } else { &d };
        ensure!(last.file_version == left.file_version + u64::from(last.etag != left.etag));
        let old = published(&other, v, left.file_version).await?;
        let handle = fs.open(PATH).await?;
        c.source.put(&a);
        let (refresh, _, data) = tokio::try_join!(
            fs.refresh(old.inode_id, old.file_version),
            other.import(old.mount_id, "file", false),
            handle.read_all()
        )?;
        ensure!(data == v.bytes && refresh.file_version == old.file_version + 1);
        base = published(fs, &a, old.file_version + 1).await?;
        ensure!(base == refresh);
    }
    // Interleave version publication with actual Master/Worker cache jobs.
    for (kind, v) in [(JobKind::Free, &b), (JobKind::Load, &d)] {
        c.source.put(v);
        let (next, finished) = timeout(Duration::from_secs(15), async {
            tokio::join!(
                fs.refresh(base.inode_id, base.file_version),
                job(&other, base.mount_id, kind)
            )
        })
        .await?;
        finished?;
        base = published(&other, v, base.file_version + 1).await?;
        ensure!(next? == base);
    }
    drop(other);
    c.shutdown().await
}

#[path = "version_consistency/matrix.rs"]
mod matrix;
