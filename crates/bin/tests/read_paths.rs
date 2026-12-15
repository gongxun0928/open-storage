//! Opt-in, read-only client for the isolated physical run in docs/read-path.md.
#![cfg(feature = "all-in-one")]

use anyhow::{Result, ensure};
use open_client::CacheFileSystem;
use open_common::ClientConfig;
use std::{
    env,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::Barrier, task::JoinSet};

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires the 4 KiB dataset and live services described in docs/read-path.md"]
async fn read_paths() -> Result<()> {
    let mode = env::var("READ_MODE")?;
    let width: usize = env::var("READ_CLIENTS")?.parse()?;
    let count: usize = env::var("READ_FILES")?.parse()?;
    let seconds: u64 = env::var("READ_SECONDS")?.parse()?;
    ensure!(width > 0 && count > 0 && seconds > 0);
    let prefix = env::var("READ_PREFIX")?;
    let root = match mode.as_str() {
        "posix" | "s3" => env::var("READ_ENDPOINT")?,
        "stat" | "path" | "pinned" => String::new(),
        _ => anyhow::bail!("unknown READ_MODE"),
    };
    let fs = CacheFileSystem::connect(ClientConfig {
        master_addr: env::var("READ_MASTER")?,
        ..Default::default()
    })
    .await?;
    let mut files = Vec::new();
    for i in 0..count {
        let path = format!("{root}/{prefix}/{i:06}");
        let handle = if mode == "pinned" {
            Some(fs.open(&path).await?)
        } else {
            None
        };
        files.push((path, handle, (i as u32).to_le_bytes().repeat(1024)));
    }
    let files = Arc::new(files);
    let barrier = Arc::new(Barrier::new(width + 1));
    let mut tasks = JoinSet::new();
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()?;
    for worker in 0..width {
        let (fs, files, mode, barrier, http) = (
            fs.clone(),
            files.clone(),
            mode.clone(),
            barrier.clone(),
            http.clone(),
        );
        tasks.spawn(async move {
            let mut samples = Vec::new();
            let mut open_time = Duration::ZERO;
            barrier.wait().await;
            let end = Instant::now() + Duration::from_secs(seconds);
            while Instant::now() < end {
                let (path, handle, bytes) = &files[(worker + samples.len()) % files.len()];
                let start = Instant::now();
                let valid = match mode.as_str() {
                    "stat" => fs.stat(path).await?.size == 4096,
                    "pinned" => handle.as_ref().unwrap().read_all().await?.as_ref() == bytes,
                    "path" => {
                        let file = fs.open(path).await?;
                        open_time += start.elapsed();
                        file.read_all().await?.as_ref() == bytes
                    }
                    "posix" => {
                        tokio::task::block_in_place(|| std::fs::read(path))?.as_slice() == bytes
                    }
                    "s3" => {
                        http.get(path)
                            .send()
                            .await?
                            .error_for_status()?
                            .bytes()
                            .await?
                            .as_ref()
                            == bytes
                    }
                    _ => unreachable!(),
                };
                ensure!(valid, "wrong result for {path}");
                samples.push(start.elapsed().as_nanos() as u64);
            }
            Ok::<_, anyhow::Error>((samples, open_time))
        });
    }
    barrier.wait().await;
    let start = Instant::now();
    let mut samples = Vec::new();
    let mut open_time = Duration::ZERO;
    while let Some(result) = tasks.join_next().await {
        let (values, elapsed) = result??;
        samples.extend(values);
        open_time += elapsed;
    }
    let elapsed = start.elapsed().as_secs_f64();
    samples.sort_unstable();
    let n = samples.len();
    ensure!(n > 0);
    println!(
        "RESULT {}",
        serde_json::json!({
            "mode": mode, "width": width, "files": count, "completed": n,
            "seconds": elapsed, "qps": n as f64/elapsed,
            "mean_us": samples.iter().sum::<u64>() as f64/n as f64/1000.,
            "open_us": open_time.as_secs_f64()*1e6/n as f64,
            "p99_us": samples[(99*n).div_ceil(100)-1] as f64/1000.
        })
    );
    Ok(())
}
