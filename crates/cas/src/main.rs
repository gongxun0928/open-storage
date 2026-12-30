//! Linux, local-only snapshot experiment. Never modifies the source tree.
#![forbid(unsafe_code)]
mod pack;
mod store;
mod tree;

use anyhow::{Result, ensure};
use clap::{Args, Parser, Subcommand};
use std::{fs, path::PathBuf, time::Instant};
use store::Store;

type Id = [u8; 32];

#[derive(Parser)]
#[command(about = "Local content-addressed snapshots of idle directories")]
struct Cli {
    /// Private CAS directory. Keep it outside the source and restore trees.
    #[arg(long)]
    store: PathBuf,
    /// Maximum file workers for snapshot, repack, verify and restore.
    #[arg(long, global = true, default_value_t = 4)]
    jobs: usize,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Create a new, empty store.
    Init,
    /// Save an immutable snapshot. Existing names cannot be overwritten.
    Snapshot {
        name: String,
        source: PathBuf,
        #[command(flatten)]
        options: Options,
    },
    /// List snapshots and their incremental storage cost.
    List,
    /// Print the BLAKE3 content ID of a file within a snapshot.
    Id { name: String, path: PathBuf },
    /// Report total logical, unique, stored and allocated bytes.
    Stats,
    /// Rehash stored data and reconstructed files. Defaults to all snapshots.
    Verify { name: Option<String> },
    /// Restore into a new directory, checking contents before publication.
    Restore { name: String, destination: PathBuf },
    /// Rebuild all snapshots into a new store. Leaves the original untouched.
    Repack {
        destination: PathBuf,
        #[command(flatten)]
        options: Options,
    },
}

#[derive(Args)]
struct Options {
    /// Gear content-defined chunks (16 KiB min, 64 KiB target, 256 KiB max).
    #[arg(long)]
    cdc: bool,
    /// Compress new blocks with Zstandard level 3 when smaller.
    #[arg(long)]
    zstd: bool,
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let started = Instant::now();
    if matches!(cli.command, Command::Init) {
        return Store::init(&cli.store);
    }
    ensure!((1..=32).contains(&cli.jobs), "jobs must be 1..=32");
    rayon::ThreadPoolBuilder::new()
        .num_threads(cli.jobs)
        .build_global()?;
    let mut store = Store::open(&cli.store, matches!(cli.command, Command::Snapshot { .. }))?;
    match cli.command {
        Command::Init => unreachable!(),
        Command::Snapshot {
            name,
            source,
            options,
        } => {
            let source = fs::canonicalize(source)?;
            store.snapshot(&name, &source, &options)?;
        }
        Command::List => store.list()?,
        Command::Id { name, path } => store.id(&name, &path)?,
        Command::Stats => store.stats()?,
        Command::Verify { name } => store.verify(name.as_deref())?,
        Command::Restore { name, destination } => store.restore(&name, &destination)?,
        Command::Repack {
            destination,
            options,
        } => {
            store.repack(&destination, &options)?;
        }
    }
    eprintln!("elapsed_s={:.3}", started.elapsed().as_secs_f64());
    Ok(())
}
