//! Overwrites one disposable object. See docs/version-rustfs.md for setup.
#![cfg(feature = "all-in-one")]

use anyhow::{Result, ensure};
use axum::body::Bytes;
use open_client::{CacheFileSystem, InodeAttr};
use open_common::{ClientConfig, Error};
use std::{
    collections::BTreeMap,
    env,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::task::JoinSet;

const PATH: &str = "/dataset/probe";
const BLOCK: usize = 1 << 20;

async fn put(http: &reqwest::Client, body: Bytes) -> Result<String> {
    let reply = http
        .put(env::var("PROBE_PUT_URL")?)
        .body(body)
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(reqwest::Error::without_url)?;
    Ok(reply.headers()["etag"].to_str()?.trim_matches('"').into())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "overwrites /dataset/probe via a presigned RustFS PUT URL"]
async fn concurrent_publishers() -> Result<()> {
    let config = ClientConfig {
        master_addr: env::var("READ_MASTER")?,
        ..Default::default()
    };
    let fs = CacheFileSystem::connect(config.clone()).await?;
    let other = CacheFileSystem::connect(config).await?;
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(15))
        .build()?;
    let mut base = fs.stat(PATH).await?;
    // Learn the source's ETags before readers can encounter any of them.
    let mut versions = BTreeMap::new();
    for (id, len) in [(10, 2 * BLOCK + 17), (30, BLOCK + 1), (50, 4 * BLOCK)] {
        let mut bytes = vec![id; len];
        for (i, block) in bytes.chunks_mut(BLOCK).enumerate() {
            block.fill(id + i as u8);
        }
        let body = Bytes::from(bytes);
        let tag = put(&http, body.clone()).await?;
        base = fs.refresh(base.inode_id, base.file_version).await?;
        ensure!(base.etag == tag && base.size == len as u64);
        ensure!(versions.insert(tag, body).is_none());
    }
    let original = &versions[&base.etag];
    let replacement = versions
        .values()
        .find(|b| b.len() < original.len())
        .unwrap();
    for warm in 0..=4 {
        let old = fs.open(PATH).await?;
        ensure!(old.attr() == &base);
        for block in 0..warm {
            let offset = block * BLOCK;
            ensure!(old.read_at(offset as u64, 1).await?[0] == original[offset]);
        }
        let tag = put(&http, replacement.clone()).await?;
        let new = other.refresh(base.inode_id, base.file_version).await?;
        ensure!(new.etag == tag && new.file_version == base.file_version + 1);
        match old.read_all().await {
            Ok(data) => ensure!(warm == 4 && data == *original),
            Err(Error::StaleVersion(_)) => ensure!(warm < 4),
            Err(e) => return Err(e.into()),
        }
        let reopened = fs.open(PATH).await?;
        ensure!(reopened.attr() == &new && reopened.read_all().await? == *replacement);
        let tag = put(&http, original.clone()).await?;
        base = other.refresh(new.inode_id, new.file_version).await?;
        ensure!(base.etag == tag && base.file_version == new.file_version + 1);
    }

    let versions = Arc::new(versions);
    let floor = Arc::new(AtomicU64::new(base.file_version));
    let stop = Arc::new(AtomicBool::new(false));
    let mut readers = JoinSet::new();
    for _ in 0..8 {
        let (fs, floor, stop, versions) =
            (fs.clone(), floor.clone(), stop.clone(), versions.clone());
        readers.spawn(async move {
            let (mut ok, mut stale) = (0, 0);
            let mut observed = BTreeMap::new();
            while !stop.load(Ordering::Acquire) {
                let min = floor.load(Ordering::Acquire);
                let file = fs.open(PATH).await?;
                let attr = file.attr();
                ensure!(
                    attr.file_version >= min,
                    "regression from {min} to {attr:?}"
                );
                let expected = &versions[&attr.etag];
                ensure!(attr.size == expected.len() as u64);
                let tag = observed
                    .entry(attr.file_version)
                    .or_insert_with(|| attr.etag.clone());
                ensure!(*tag == attr.etag);
                match file.read_all().await {
                    Ok(data) => {
                        ensure!(data == *expected, "wrong bytes for {attr:?}");
                        ok += 1;
                    }
                    Err(Error::StaleVersion(_)) => stale += 1,
                    Err(e) => return Err(e.into()),
                }
            }
            Ok::<_, anyhow::Error>((ok, stale, observed))
        });
    }
    let mut history = BTreeMap::from([(base.file_version, base.etag.clone())]);
    let mut reconciled = 0;
    for _ in 0..64 {
        let mut candidates = versions.iter().filter(|(tag, _)| **tag != base.etag);
        let publish = async |client: &CacheFileSystem,
                             (tag, bytes): (&String, &Bytes)|
               -> Result<InodeAttr> {
            ensure!(put(&http, bytes.clone()).await? == *tag);
            let reply = client.refresh(base.inode_id, base.file_version).await?;
            floor.fetch_max(reply.file_version, Ordering::Release);
            Ok(reply)
        };
        let (a, b) = tokio::try_join!(
            publish(&fs, candidates.next().unwrap()),
            publish(&other, candidates.next().unwrap())
        )?;
        // Both clients must learn the same winner, which may differ from
        // the last PUT. Reconcile once after both writes have finished.
        ensure!(a == b && a.file_version == base.file_version + 1 && a.etag != base.etag);
        ensure!(a.size == versions[&a.etag].len() as u64);
        history.insert(a.file_version, a.etag.clone());
        let last = fs.refresh(a.inode_id, a.file_version).await?;
        floor.store(last.file_version, Ordering::Release);
        let changed = u64::from(last.etag != a.etag);
        ensure!(last.file_version == a.file_version + changed && last.etag != base.etag);
        reconciled += changed;
        history.insert(last.file_version, last.etag.clone());
        let file = other.open(PATH).await?;
        ensure!(file.attr() == &last && file.read_all().await? == versions[&last.etag]);
        base = last;
    }
    stop.store(true, Ordering::Release);
    let (mut reads, mut conflicts) = (0, 0);
    while let Some(result) = readers.join_next().await {
        let (ok, stale, observed) = result??;
        for (version, tag) in observed {
            ensure!(history.get(&version) == Some(&tag));
        }
        ensure!(ok > 0);
        reads += ok;
        conflicts += stale;
    }
    println!("races=64 reconciled={reconciled} reads={reads} stale={conflicts}");
    Ok(())
}
