//! SDK reproduction of #33. Each client owns its connection pool and runtime.
use super::*;

pub const HOT: usize = 10_000;
const WINDOW: Duration = Duration::from_secs(10);

async fn reader(fs: CacheFileSystem, start: Instant, mut rng: usize) -> Result<Vec<u32>> {
    ensure!(Instant::now() < start, "reader missed warmup");
    let end = start + WINDOW;
    let mut times = Vec::new();
    while Instant::now() < end {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        let i = rng % HOT;
        let path = format!("warm/f{i:08}");
        let t = Instant::now();
        let a = fs.stat(&format!("/dataset/{path}")).await?;
        if t >= start {
            times.push(t.elapsed().as_micros() as u32);
        }
        ensure!(
            a.file_version == 1
                && a.size == 4096
                && a.etag == format!("{i:032x}")
                && a.ufs_rel_path == path
        );
    }
    ensure!(!times.is_empty());
    Ok(times)
}

pub async fn window(client: &ClientConfig, fs: &CacheFileSystem, job: Option<u64>) -> Result<()> {
    ensure!(
        std::env::var("OPEN_STORE_META_CHANNELS").as_deref() == Ok("16"),
        "set OPEN_STORE_META_CHANNELS=16"
    );
    let start = Instant::now() + Duration::from_secs(1);
    let mut clients = tokio::task::JoinSet::new();
    for id in 0..3 {
        let cfg = client.clone();
        clients.spawn_blocking(move || -> Result<_> {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(8)
                .enable_all()
                .build()?;
            rt.block_on(async move {
                let fs = CacheFileSystem::connect(cfg).await?;
                let mut tasks = tokio::task::JoinSet::new();
                for n in 1..=64 {
                    tasks.spawn(reader(fs.clone(), start, id * 64 + n));
                }
                let mut samples = vec![];
                while let Some(r) = tasks.join_next().await {
                    samples.extend(r??);
                }
                samples.sort_unstable();
                Ok((samples.len(), samples[samples.len() * 99 / 100]))
            })
        });
    }
    let mut rate = 0.0;
    if let Some(id) = job {
        tokio::time::sleep_until(start.into()).await;
        let first = fs.get_job_status(id).await?;
        let t = Instant::now();
        tokio::time::sleep_until((start + WINDOW).into()).await;
        let last = fs.get_job_status(id).await?;
        ensure!(first.state == JobState::Running && last.state == JobState::Running);
        let added = last.progress.imported_files - first.progress.imported_files;
        ensure!(added > 0);
        rate = added as f64 / t.elapsed().as_secs_f64();
    }
    let (mut reads, mut worst) = (0, 0);
    while let Some(r) = clients.join_next().await {
        let (n, p99) = r??;
        reads += n;
        worst = worst.max(p99);
    }
    let scene = if job.is_some() { "shared" } else { "read" };
    println!(
        "sdk {scene} reads={reads} qps={:.1} p99_us={worst} writes_per_s={rate:.1}",
        reads as f64 / WINDOW.as_secs_f64()
    );
    Ok(())
}
