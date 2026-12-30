//! Cargo subcommand. Preserve Cargo's streams and compiler wrapper chain.
#![forbid(unsafe_code)]

#[path = "cargo_cas/managed.rs"]
mod managed;
#[path = "cargo_cas/proxy.rs"]
mod proxy;

use anyhow::{Context, Result, ensure};
use clap::{Args, Parser, Subcommand};
use open_cas::{Options, Store, configure_workers, maintain, wait};
use rustix::fs::{CWD, RenameFlags, renameat_with};
use serde::Deserialize;
use std::{
    env,
    ffi::{OsStr, OsString},
    fs,
    os::{
        linux::net::SocketAddrExt,
        unix::{
            net::{SocketAddr, UnixListener},
            process::ExitStatusExt,
        },
    },
    path::{Path, PathBuf},
    process::{Command, ExitCode},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

#[derive(Parser)]
#[command(
    bin_name = "cargo cas",
    about = "Save and restore Cargo targets using open-cas",
    after_help = "Build commands: build, check, test, clippy, bench. Options after them go to Cargo.\nExamples:\n  cargo cas enable --idle 24h --evict\n  cargo cas auto build --release\n  cargo cas sweep --dry-run\n  cargo cas build --release\n  cargo cas --name v1 test --locked\n  cargo cas --restore v1 build --release"
)]
struct Cli {
    /// Shared CAS directory (OPEN_CAS_STORE or XDG data home/open-storage/cargo).
    #[arg(long)]
    store: Option<PathBuf>,
    /// CAS workers (sweep 2, otherwise 4). Cargo's -j goes after the build command.
    #[arg(long)]
    jobs: Option<usize>,
    /// Snapshot name for a build or archive. Defaults to a unique project-based name.
    #[arg(long)]
    name: Option<String>,
    /// Restore before building. The target directory must not exist.
    #[arg(long)]
    restore: Option<String>,
    /// Rehash files even if their metadata matches a previous scan.
    #[arg(long)]
    full: bool,
    #[command(flatten)]
    options: Options,
    #[command(subcommand)]
    action: Action,
}

#[derive(Args)]
struct Target {
    /// Override Cargo's target path.
    #[arg(long)]
    target_dir: Option<PathBuf>,
    /// Workspace manifest for discovering the target path.
    #[arg(long)]
    manifest_path: Option<PathBuf>,
}

#[derive(Args)]
struct Maintenance {
    #[arg(long, conflicts_with = "worker")]
    background: bool,
    #[arg(long, hide = true)]
    worker: bool,
}

#[derive(Subcommand)]
enum Action {
    /// Create a cargo symlink in a separate directory for opt-in PATH use.
    Setup {
        #[arg(long)]
        bin_dir: PathBuf,
        /// Only remove a symlink to this executable.
        #[arg(long)]
        remove: bool,
    },
    /// Register a trusted repository. Never adopts an existing project target.
    Enable(managed::Enable),
    /// Run Cargo with a private target, using the repository's restore and sharing policy.
    Auto {
        #[arg(required = true, trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<OsString>,
    },
    /// Show registered worktrees and their private target directories.
    Status {
        #[arg(long)]
        json: bool,
    },
    /// Apply online size budgets and archive eligible targets, oldest first.
    Sweep {
        #[arg(long)]
        dry_run: bool,
    },
    /// Protect this private target from trimming and eviction.
    Pin,
    /// Allow this target to follow the repository's idle policy.
    Unpin,
    /// Initialize an empty store. Builds and archives also initialize on demand.
    Init,
    /// Snapshot an idle target without running Cargo.
    Archive {
        #[command(flatten)]
        target: Target,
        /// Remove a Cargo-tagged target only after verifying both copies.
        #[arg(long, requires = "target_dir")]
        remove_target: bool,
    },
    /// Restore a trusted snapshot to a new target directory.
    Restore {
        name: String,
        #[command(flatten)]
        target: Target,
    },
    /// List snapshots and incremental storage.
    List,
    /// Report logical and physical space.
    Stats,
    /// Verify stored file contents.
    Verify { name: Option<String> },
    /// Retire one snapshot. Run gc to collect unreachable data.
    Delete { name: String },
    /// Reclaim unreferenced blocks.
    Gc(Maintenance),
    /// Rebuild with CDC and Zstd.
    Compact(Maintenance),
    /// Wait for this workspace’s dependency snapshot, resuming a pending job if needed.
    WaitDeps,
    /// Wait for background maintenance.
    Wait,
    #[command(external_subcommand)]
    Cargo(Vec<OsString>),
}

fn cargo() -> Command {
    Command::new(env::var_os("CARGO").unwrap_or_else(|| "cargo".into()))
}

fn store_path(requested: Option<PathBuf>) -> Result<PathBuf> {
    if let Some(path) = requested.or_else(|| env::var_os("OPEN_CAS_STORE").map(PathBuf::from)) {
        ensure!(!path.as_os_str().is_empty(), "empty store path");
        return Ok(path);
    }
    let base = env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .or_else(|| env::var_os("HOME").map(|h| PathBuf::from(h).join(".local/share")))
        .context("set OPEN_CAS_STORE or --store")?;
    Ok(base.join("open-storage/cargo"))
}

// Canonicalize existing components even before a restore or first build.
fn resolve(path: &Path) -> Result<PathBuf> {
    let mut parent = path;
    let mut tail = vec![];
    while !parent.try_exists()? {
        ensure!(
            parent.symlink_metadata().is_err(),
            "dangling symlink: {parent:?}"
        );
        tail.push(parent.file_name().context("invalid path")?);
        parent = parent.parent().context("missing parent")?;
    }
    let mut resolved = parent.canonicalize()?;
    resolved.extend(tail.into_iter().rev());
    Ok(resolved)
}

fn absolute(path: &Path) -> Result<PathBuf> {
    ensure!(!path.as_os_str().is_empty(), "empty path");
    resolve(&std::path::absolute(path)?)
}

#[derive(Deserialize)]
struct Metadata {
    target_directory: PathBuf,
    build_directory: Option<PathBuf>,
}

impl Target {
    fn path(&self, configs: &[OsString]) -> Result<PathBuf> {
        if let Some(path) = &self.target_dir {
            return absolute(path);
        }
        if configs.is_empty()
            && let Some(path) = env::var_os("CARGO_TARGET_DIR")
        {
            return absolute(Path::new(&path));
        }
        let mut cmd = cargo();
        cmd.args(["metadata", "--format-version=1", "--no-deps"]);
        if let Some(manifest) = &self.manifest_path {
            cmd.arg("--manifest-path").arg(manifest);
        }
        for value in configs {
            cmd.arg("--config").arg(value);
        }
        let output = cmd.output()?;
        ensure!(
            output.status.success(),
            "cargo metadata failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let meta: Metadata = serde_json::from_slice(&output.stdout)?;
        if meta
            .build_directory
            .is_some_and(|p| p != meta.target_directory)
        {
            eprintln!(
                "cargo-cas: a separate build directory is configured. Only target-dir is archived."
            );
        }
        absolute(&meta.target_directory)
    }

    // Parse just the location flags. Leave all original OsStrings, including
    // arguments after a test runner's '--', intact for Cargo.
    fn from_cargo(args: &[OsString]) -> Result<PathBuf> {
        let mut target = Target {
            target_dir: None,
            manifest_path: None,
        };
        let mut configs = vec![];
        let mut args = args.iter().take_while(|v| *v != "--");
        while let Some(arg) = args.next() {
            let bytes = arg.as_encoded_bytes();
            let pos = bytes.iter().position(|&v| v == b'=').unwrap_or(bytes.len());
            let key = &bytes[..pos];
            if matches!(key, b"--target-dir" | b"--manifest-path" | b"--config") {
                let value = if pos < bytes.len() {
                    use std::os::unix::ffi::OsStrExt;
                    OsStr::from_bytes(&bytes[pos + 1..])
                } else {
                    args.next()
                        .context("missing Cargo path or config")?
                        .as_os_str()
                };
                match key {
                    b"--target-dir" => target.target_dir = Some(value.into()),
                    b"--manifest-path" => target.manifest_path = Some(value.into()),
                    _ => configs.push(value.to_owned()),
                }
            }
        }
        target.path(&configs)
    }
}

fn target_guard(target: &Path, store: &Path) -> Result<UnixListener> {
    ensure!(
        !target.starts_with(store) && !store.starts_with(target),
        "target and store must be disjoint"
    );
    // A Linux abstract socket also works when the target doesn't exist.
    // There is no lock file in target, and a crash releases the reservation.
    let hash = blake3::hash(target.as_os_str().as_encoded_bytes());
    let address = SocketAddr::from_abstract_name(format!("cargo-cas-{hash}"))?;
    UnixListener::bind_addr(&address).with_context(|| {
        format!("cannot reserve target {target:?}, another cargo cas may be active")
    })
}

fn init_if_missing(store: &Path) -> Result<()> {
    if !store.try_exists()? {
        fs::create_dir_all(store.parent().context("missing store parent")?)?;
        if let Err(e) = Store::init(store)
            && !store.join(".open-cas").is_file()
        {
            return Err(e);
        }
    }
    ensure!(
        store.join(".open-cas").is_file(),
        "not an open-cas store: {store:?}"
    );
    Ok(())
}

fn auto_name(target: &Path) -> Result<String> {
    let parent = target
        .parent()
        .and_then(Path::file_name)
        .and_then(OsStr::to_str)
        .unwrap_or("build");
    let prefix: String = parent
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-')
        .take(44)
        .collect();
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    Ok(format!("cargo-{prefix}-{now}-{}", std::process::id()))
}

fn restore(store: &Path, name: &str, target: &Path) -> Result<()> {
    fs::create_dir_all(target.parent().context("invalid target")?)?;
    let started = Instant::now();
    Store::open(store, false)?.restore(name, target)?;
    eprintln!(
        "cargo-cas: restored={name} restore_s={:.4}",
        started.elapsed().as_secs_f64()
    );
    Ok(())
}

fn removable(target: &Path) -> Result<()> {
    recognized_cache(target, false)
}

fn recognized_cache(target: &Path, managed: bool) -> Result<()> {
    ensure!(
        !env::current_dir()?.starts_with(target) && !env::current_exe()?.starts_with(target),
        "refusing to remove the current working directory or the running executable"
    );
    let tag = target.join("CACHEDIR.TAG");
    ensure!(
        tag.symlink_metadata().is_ok_and(|m| m.is_file())
            && fs::read(tag)?.starts_with(b"Signature: 8a477f597d28d172789f06886806bc55")
            && (target.join(".rustc_info.json").is_file()
                || managed
                    && target
                        .join(".cargo-cas-build-dir")
                        .symlink_metadata()
                        .is_ok_and(|m| m.is_file()))
            && !target.join("Cargo.toml").exists()
            && !target.join(".git").exists(),
        "refusing to remove an unrecognized Cargo cache directory"
    );
    Ok(())
}

fn release_target(store: &Store, name: &str, target: &Path) -> Result<()> {
    store.verify(Some(name))?;
    // Move out of the way before the last comparison. Never recursively
    // remove the public target path, which another build might recreate.
    let parent = target.parent().context("invalid target")?;
    let temp = tempfile::Builder::new()
        .prefix(".cargo-cas-")
        .tempdir_in(parent)?;
    let held = temp.path().join("target");
    fs::rename(target, &held)?;
    let recovery = temp.keep();
    if let Err(err) = store.check_source(name, &held) {
        renameat_with(CWD, &held, CWD, target, RenameFlags::NOREPLACE)
            .with_context(|| format!("target changed, preserved original at {held:?}"))?;
        fs::remove_dir(&recovery)?;
        return Err(err);
    }
    fs::remove_dir_all(&recovery).with_context(|| format!("cleanup incomplete at {recovery:?}"))?;
    eprintln!("cargo-cas: removed verified target {target:?}");
    Ok(())
}

fn run() -> Result<ExitCode> {
    let mut args: Vec<_> = env::args_os().collect();
    if Path::new(&args[0])
        .file_name()
        .is_some_and(|s| s == "cargo")
    {
        return proxy::run(&args[1..]);
    }
    if managed::active::is_wrapper(&args) {
        return managed::active::rustc(&args[1..]);
    }
    if args.get(1).is_some_and(|arg| arg == "cas") {
        args.remove(1);
    }
    let cli = Cli::parse_from(args);
    let store = absolute(&store_path(cli.store)?)?;
    let jobs = cli
        .jobs
        .unwrap_or(if matches!(cli.action, Action::Sweep { .. }) {
            2
        } else {
            4
        });
    ensure!((1..=32).contains(&jobs), "jobs must be 1..=32");
    if !matches!(cli.action, Action::Auto { .. }) {
        configure_workers(jobs)?;
    }
    ensure!(
        cli.name.is_none() && !cli.full && !cli.options.cdc && !cli.options.zstd
            || matches!(cli.action, Action::Cargo(_) | Action::Archive { .. }),
        "snapshot options are only valid for builds or archive"
    );
    let mut remove = false;
    let mut build_args = None;
    ensure!(
        cli.restore.is_none() || matches!(cli.action, Action::Cargo(_)),
        "--restore must precede a Cargo build command"
    );
    let target = match &cli.action {
        Action::Auto { args } => return managed::auto(&store, args, jobs),
        Action::Cargo(args) => {
            ensure!(
                matches!(
                    args[0].to_str(),
                    Some("build" | "check" | "test" | "clippy" | "bench")
                ),
                "unsupported Cargo command, see cargo cas --help"
            );
            if args
                .iter()
                .take_while(|arg| *arg != "--")
                .any(|a| a == "-h" || a == "--help")
            {
                use std::os::unix::process::CommandExt;
                return Err(cargo().args(args).exec().into());
            }
            build_args = Some(args);
            Target::from_cargo(args)?
        }
        Action::Archive {
            target,
            remove_target,
        } => {
            remove = *remove_target;
            if remove && let Some(path) = &target.target_dir {
                ensure!(!path.is_symlink(), "cannot remove a target symlink");
            }
            target.path(&[])?
        }
        Action::Restore { name, target } => {
            let target = target.path(&[])?;
            let _guard = target_guard(&target, &store)?;
            restore(&store, name, &target)?;
            return Ok(ExitCode::SUCCESS);
        }
        action => {
            match action {
                Action::Setup { bin_dir, remove } => proxy::setup(bin_dir, *remove)?,
                Action::Enable(opts) => managed::enable(&store, opts)?,
                Action::Pin | Action::Unpin => managed::pin(&store, matches!(action, Action::Pin))?,
                Action::Status { json } => managed::status(&store, *json)?,
                Action::Sweep { dry_run } => managed::sweep(&store, *dry_run)?,
                Action::Init => {
                    fs::create_dir_all(store.parent().context("invalid store path")?)?;
                    Store::init(&store)?;
                }
                Action::List => Store::open(&store, false)?.list()?,
                Action::Stats => Store::open(&store, false)?.stats()?,
                Action::Verify { name } => println!(
                    "verified_files={}",
                    Store::open(&store, false)?.verify(name.as_deref())?
                ),
                Action::Delete { name } => managed::delete(&store, name)?,
                Action::Gc(job) | Action::Compact(job) => {
                    if !job.worker {
                        managed::active::prune(&store, true)?;
                    }
                    maintain(
                        &store,
                        matches!(action, Action::Compact(_)),
                        job.background,
                        job.worker,
                        jobs,
                    )?
                }
                Action::WaitDeps => managed::wait_deps(&store)?,
                Action::Wait => wait(&store)?,
                _ => unreachable!(),
            }
            return Ok(ExitCode::SUCCESS);
        }
    };
    let _guard = target_guard(&target, &store)?;
    if remove {
        removable(&target)?;
    }
    init_if_missing(&store)?;
    let name = match cli.name {
        Some(name) => {
            Store::open(&store, false)?.new_name(&name)?;
            name
        }
        None => auto_name(&target)?,
    };
    if let Some(snapshot) = &cli.restore {
        restore(&store, snapshot, &target)?;
    }
    if let Some(args) = build_args {
        let status = cargo().args(args).status().context("starting Cargo")?;
        if !status.success() {
            return Ok(ExitCode::from(
                status
                    .code()
                    .unwrap_or_else(|| 128 + status.signal().unwrap_or(1)) as u8,
            ));
        }
    }
    ensure!(target.canonicalize()? == target, "target path changed");
    let started = Instant::now();
    let mut db = Store::open(&store, true)?;
    let report = db.snapshot(&name, &target, &cli.options, cli.full || remove)?;
    eprintln!(
        "cargo-cas: snapshot={name} {report} {} snapshot_s={:.4}",
        report.scan,
        started.elapsed().as_secs_f64()
    );
    if remove {
        // Verify from persisted manifests, independently of the in-memory
        // writer. Keep a shared lock throughout verification and cleanup.
        drop(db);
        let reader = Store::open(&store, false)?;
        release_target(&reader, &name, &target)?;
    }
    Ok(ExitCode::SUCCESS)
}

fn main() -> ExitCode {
    match run() {
        Ok(status) => status,
        Err(e) => {
            eprintln!("cargo-cas: {e:#}");
            ExitCode::FAILURE
        }
    }
}
