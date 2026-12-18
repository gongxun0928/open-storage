//! Run with --ignored --nocapture. Each row is a separate read window.
//! Only one writer advances the version floor. A read that already opened
//! when the writer commits is allowed to finish the version it pinned.
use super::*;
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};
use tokio::task::JoinSet;

fn p99(us: &mut [u128]) -> u128 {
    us.sort_unstable();
    us.get((us.len() * 99).div_ceil(100).saturating_sub(1))
        .copied()
        .unwrap_or(0)
}

#[derive(Clone, Copy, PartialEq)]
enum Pace {
    Off,
    Pause(u64),
    Warm,
}

async fn window(size: usize, pace: Pace, duration: Duration) -> Result<()> {
    let versions = [Version::new(10, size), Version::new(80, size)];
    let c = Cluster::start(&versions[0]).await?;
    let mut attr = published(&c.fs, &versions[0], 1).await?;
    let floor = Arc::new(AtomicU64::new(attr.file_version));
    let mut readers = JoinSet::new();
    let before = c.worker.metrics().snapshot();
    c.source.take_counts();
    let start = Instant::now();
    for _ in 0..8 {
        let fs = c.fs.clone();
        let versions = versions.clone();
        let floor = floor.clone();
        readers.spawn(async move {
            let mut ok = Vec::new();
            let mut stale = Vec::new();
            while start.elapsed() < duration {
                let before = Instant::now();
                let min = floor.load(Ordering::Acquire);
                let file = fs.open(PATH).await?;
                let a = file.attr();
                let v = &versions[((a.file_version - 1) % 2) as usize];
                ensure!(
                    a.file_version >= min && a.etag == v.etag && a.size == size as u64,
                    "floor={min}, {a:?}"
                );
                let data = file.read_all().await;
                let us = before.elapsed().as_micros();
                match data {
                    Ok(bytes) => {
                        ensure!(bytes == v.bytes, "wrong bytes at {a:?}");
                        ok.push(us);
                    }
                    Err(Error::StaleVersion(_)) => stale.push(us),
                    Err(e) => return Err(e.into()),
                }
            }
            Ok::<_, anyhow::Error>((ok, stale))
        });
    }
    let mut updates = 0;
    if pace != Pace::Off {
        while start.elapsed() < duration {
            let next = &versions[(updates + 1) % 2];
            c.source.put(next);
            let after = c.fs.refresh(attr.inode_id, attr.file_version).await?;
            ensure!(after.etag == next.etag && after.file_version == attr.file_version + 1);
            floor.store(after.file_version, Ordering::Release);
            attr = after;
            updates += 1;
            match pace {
                Pace::Pause(ms) if ms > 0 => sleep(Duration::from_millis(ms)).await,
                Pace::Warm => {
                    // Serialize overwrites behind a full read of the confirmed
                    // version. Its cost counts towards the writer's time.
                    let file = c.fs.open_attr(attr.clone())?;
                    ensure!(file.read_all().await? == next.bytes);
                }
                _ => (),
            }
        }
    }
    let (mut ok, mut stale) = (vec![], vec![]);
    while let Some(task) = readers.join_next().await {
        let (o, s) = task??;
        ok.extend(o);
        stale.extend(s);
    }
    ensure!(!ok.is_empty() || !stale.is_empty());
    let counts = c.source.take_counts();
    let metrics = c.worker.metrics().snapshot();
    let hits =
        metrics.cache_hits.load(Ordering::Relaxed) - before.cache_hits.load(Ordering::Relaxed);
    let misses =
        metrics.cache_misses.load(Ordering::Relaxed) - before.cache_misses.load(Ordering::Relaxed);
    let failed = metrics.cache_write_failed.load(Ordering::Relaxed)
        - before.cache_write_failed.load(Ordering::Relaxed);
    if pace == Pace::Off {
        ensure!(stale.is_empty());
        ensure!(
            counts.heads == 0 && counts.gets == 0,
            "unexpected origin request on hot reads"
        );
    } else {
        ensure!(updates > 0);
    }
    let wait = match pace {
        Pace::Off => "off".to_owned(),
        Pace::Pause(ms) => ms.to_string(),
        Pace::Warm => "warm".to_owned(),
    };
    println!(
        "row,{size},{wait},{},{updates},{},{},{},{},{},{},{},{},{hits},{misses},{failed}",
        duration.as_secs(),
        ok.len(),
        stale.len(),
        p99(&mut ok),
        p99(&mut stale),
        counts.heads,
        counts.gets,
        counts.rejected,
        counts.bytes
    );
    published(&c.fs, &versions[updates % 2], attr.file_version).await?;
    c.shutdown().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 12)]
#[ignore = "opt-in #39 load matrix, approximately two minutes"]
async fn refresh_matrix() -> Result<()> {
    println!(
        "row,size,pace,seconds,refresh,ok,stale,ok_p99_us,stale_p99_us,head,get,get_412,source_bytes,hits,misses,cache_write_failures"
    );
    for size in [4096, 4 * BLOCK, 8 * BLOCK + 17] {
        for pace in [
            Pace::Off,
            Pace::Pause(100),
            Pace::Pause(10),
            Pace::Pause(6),
            Pace::Pause(1),
            Pace::Pause(0),
            Pace::Warm,
        ] {
            if matches!(pace, Pace::Pause(0) | Pace::Warm) && size == 4 * BLOCK {
                for _ in 0..3 {
                    window(size, pace, Duration::from_secs(10)).await?;
                }
            } else {
                window(size, pace, Duration::from_secs(3)).await?;
            }
        }
    }
    Ok(())
}

// Unlike the concurrent workload, force a known fraction of old blocks to
// remain cached at the instant the origin drops that version.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "opt-in #39 old-handle cache coverage sweep"]
async fn pinned_cache_coverage() -> Result<()> {
    println!("coverage,warm_blocks,ok,stale,p99_us,heads,gets,get_412,source_bytes");
    for warm in 0..=4 {
        let mut previous = Version::new(0, 4 * BLOCK);
        let c = Cluster::start(&previous).await?;
        let mut times = Vec::new();
        let mut ok = 0;
        let mut totals = cluster::Counters::default();
        for i in 0..100u8 {
            let old = c.fs.open(PATH).await?;
            let attr = old.attr();
            ensure!(attr.etag == previous.etag && attr.file_version == i as u64 + 1);
            // One byte per block warms it without triggering sequential readahead.
            for block in 0..warm {
                let pos = block * BLOCK;
                ensure!(old.read_at(pos as u64, 1).await?[0] == previous.bytes[pos]);
            }
            // A parallel GET can outlive the first stale block. Reusing an
            // ETag would let that GET succeed in a later measurement window.
            let next = Version::new(i + 1, 4 * BLOCK);
            c.source.put(&next);
            let published = c.fs.refresh(attr.inode_id, attr.file_version).await?;
            ensure!(published.etag == next.etag && published.file_version == attr.file_version + 1);
            c.source.take_counts();
            let start = Instant::now();
            let data = old.read_all().await;
            times.push(start.elapsed().as_micros());
            match data {
                Ok(bytes) => {
                    ensure!(warm == 4 && bytes == previous.bytes);
                    ok += 1;
                }
                Err(Error::StaleVersion(_)) => ensure!(warm < 4),
                Err(e) => return Err(e.into()),
            }
            let counts = c.source.take_counts();
            totals.heads += counts.heads;
            totals.gets += counts.gets;
            totals.rejected += counts.rejected;
            totals.bytes += counts.bytes;
            previous = next;
        }
        ensure!(totals.bytes == 0 && totals.gets == totals.rejected);
        println!(
            "coverage,{warm},{ok},{},{},{},{},{},{}",
            100 - ok,
            p99(&mut times),
            totals.heads,
            totals.gets,
            totals.rejected,
            totals.bytes
        );
        c.shutdown().await?;
    }
    Ok(())
}
