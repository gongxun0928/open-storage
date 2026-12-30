//! A/B test of mount-local handle reuse. No global page-cache operations.
//! Use --trace for a separate short run under strace -e openat,write.
use anyhow::{Result, ensure};
use open_volume::{Allocation, Object, Receipt, Session, Ticket, Uuid, Volume, VolumeId};
use sha2::{Digest, Sha256};
use std::time::Instant;

fn sample(
    volume: &Volume,
    rows: &[(Receipt, Vec<u8>)],
    skew: usize,
    round: usize,
    trace: bool,
) -> Result<()> {
    let kind = if skew == 0 { "colliding" } else { "spread" };
    let n = if trace { 60 } else { 3072 };
    let mut times = Vec::with_capacity(16 * n);
    for i in 0..16 {
        // Each pattern visits every segment the same number of times.
        // Only the order changes. Prime each three-segment working set.
        let ids = [i, 16 + (i + skew) % 16, 32 + (i + 2 * skew) % 16];
        for j in 0..6 {
            let (proof, bytes) = &rows[ids[j % 3]];
            ensure!(volume.read(*proof)? == *bytes);
        }
        if trace {
            println!("start,{kind},{i}");
        }
        for j in 0..n {
            let (proof, bytes) = &rows[ids[j % 3]];
            let start = Instant::now();
            let value = volume.read(*proof)?;
            times.push(start.elapsed().as_nanos());
            ensure!(value == *bytes);
        }
        if trace {
            println!("end,{kind},{i}");
        }
    }
    if !trace {
        times.sort_unstable();
        let percentile = |p: usize| times[(times.len() * p).div_ceil(100) - 1];
        println!(
            "{round},{kind},{},{},{},{}",
            times.len(),
            percentile(50),
            percentile(95),
            percentile(99)
        );
    }
    Ok(())
}

fn main() -> Result<()> {
    let trace = std::env::args().any(|s| s == "--trace");
    let tmp = tempfile::tempdir()?;
    let session = Session {
        volume: VolumeId {
            cluster: Uuid::new_v4(),
            disk: Uuid::new_v4(),
            generation: 1,
        },
        incarnation: 1,
        mount: 1,
    };
    let volume = Volume::format_log(tmp.path(), session)?;
    let mut rows = Vec::new();
    let mut prev = None;
    for i in 1..=48 {
        let bytes = vec![i; 1024];
        let object = Object {
            allocation: Allocation {
                shard: 1,
                issue: u64::from(i),
                id: Uuid::new_v4(),
            },
            upload: Uuid::new_v4(),
            version: Uuid::new_v4(),
            ordinal: 0,
            domain: Uuid::new_v4(),
            len: bytes.len() as u32,
            sha256: Sha256::digest(&bytes).into(),
        };
        let proof = volume.seal(Ticket { session, object }, &bytes)?;
        let sid = volume.close_active()?.expect("expected active segment");
        ensure!(prev.is_none_or(|prior| sid == prior + 1));
        prev = Some(sid);
        rows.push((proof, bytes));
    }
    if !trace {
        println!("round,pattern,reads,p50_ns,p95_ns,p99_ns");
    }
    for r in 0..if trace { 1 } else { 6 } {
        for skew in [r % 2, 1 - r % 2] {
            sample(&volume, &rows, skew, r + 1, trace)?;
        }
    }
    volume.scrub()
}
