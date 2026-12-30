//! Shared Linux snapshot engine for open-cas and cargo-cas.
#![forbid(unsafe_code)]

mod pack;
mod store;
mod tree;

use anyhow::{Result, ensure};
pub use store::{Store, maintain, wait};
pub use tree::{ScanStats, SnapshotFile};

type Id = [u8; 32];

#[derive(Default, clap::Args)]
pub struct Options {
    /// Gear content-defined chunks (16 KiB min, 64 KiB target, 256 KiB max).
    #[arg(long)]
    pub cdc: bool,
    /// Compress new blocks with Zstandard level 3 when smaller.
    #[arg(long)]
    pub zstd: bool,
}

pub fn configure_workers(jobs: usize) -> Result<()> {
    ensure!((1..=32).contains(&jobs), "jobs must be 1..=32");
    rayon::ThreadPoolBuilder::new()
        .num_threads(jobs)
        .build_global()?;
    Ok(())
}

pub struct SnapshotReport {
    pub scan: ScanStats,
    pub files: usize,
    pub logical_bytes: u64,
    pub added_pack_bytes: u64,
}

impl std::fmt::Display for SnapshotReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "files={} logical_bytes={} added_pack_bytes={}",
            self.files, self.logical_bytes, self.added_pack_bytes
        )
    }
}
