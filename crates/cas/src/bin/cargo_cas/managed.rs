//! Private Cargo targets. The hot path never opens a CAS index or walks a target.
#[path = "active.rs"]
pub(super) mod active;
#[path = "budget.rs"]
mod budget;
#[path = "deps.rs"]
mod deps;
#[path = "local.rs"]
mod local;
#[path = "native.rs"]
mod native;
#[path = "orphan.rs"]
mod orphan;
#[path = "outputs.rs"]
mod outputs;
#[path = "rocks.rs"]
mod rocks;

use super::{cargo, configure_workers, init_if_missing, target_guard};
use anyhow::{Context, Result, bail, ensure};
use clap::Args;
use open_cas::{Options, Store};
use rustix::fs::{CWD, RenameFlags, renameat_with, statvfs};
use rustix::io::{FdFlags, fcntl_setfd};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    env,
    ffi::OsString,
    fs::{self, File},
    io::{self, Write},
    os::{
        linux::net::SocketAddrExt,
        unix::{
            fs::{DirBuilderExt, MetadataExt, PermissionsExt},
            net::{SocketAddr, UnixListener},
            process::{CommandExt, ExitStatusExt},
        },
    },
    path::{Path, PathBuf},
    process::{Command, ExitCode, Stdio},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[derive(Args)]
pub(super) struct Enable {
    /// Opt in to the PATH proxy. Use a private build-dir and keep final artifacts in target/ (Cargo 1.98).
    #[arg(long)]
    transparent: bool,
    /// Idle interval before archiving (e.g. 12h, 7d). Size pressure can trigger it earlier.
    #[arg(long, default_value = "24h", value_parser = parse_idle)]
    idle: u64,
    /// Allow verified eviction of private targets of this repository.
    #[arg(long)]
    evict: bool,
    /// Seed new worktrees from a compressed snapshot of registry dependencies.
    #[arg(long)]
    share_deps: bool,
    /// Share read-only registry libraries across active targets in this trusted repository.
    #[arg(long)]
    share_active: bool,
    /// Reuse verified, path-independent workspace library outputs.
    #[arg(long)]
    share_local: bool,
    /// Share workspace rustc sessions via crate-scoped RUSTC_BOOTSTRAP and experimental -Zremap-cwd-prefix. Implies --share-local.
    #[arg(long)]
    share_incremental: bool,
    /// Keep an edited crate on a stable worktree-specific incremental session.
    #[arg(long)]
    sticky_incremental: bool,
    /// Link identical local rlibs and registry build-script executables read-only.
    #[arg(long)]
    share_outputs: bool,
    /// Remove disposable private caches for deleted worktrees after this grace period.
    #[arg(long,value_parser=parse_idle)]
    prune_missing: Option<u64>,
    /// Coordinate cold dependency builds and workspace library requests. Implies --share-local.
    #[arg(long)]
    coalesce: bool,
    /// Normalize embedded asset timestamps for one library, e.g. curvine_pd=curvine-pd/console/public.
    #[arg(long, value_name = "CRATE=WORKSPACE_DIR")]
    deterministic_assets: Option<String>,
    /// Trim incremental caches over this online limit (e.g. 50GiB). Add --evict to archive older targets.
    #[arg(long, value_parser = budget::parse)]
    max_size: Option<u64>,
    /// Keep bundled librocksdb-sys 0.16 archives in the dependency snapshot. Requires no direct consumers of the .a.
    #[arg(long)]
    share_native: bool,
    /// Verify and remove duplicate librocksdb-sys objects after successful builds.
    #[arg(long)]
    trim_rocksdb: bool,
    /// Publish the first compressed dependency snapshot in a separate process.
    #[arg(long)]
    background_deps: bool,
    /// Relink byte-identical registry libraries after successful rebuilds.
    #[arg(long)]
    rededup: bool,
    /// Explicitly share a relocatable linker script relative to the workspace.
    #[arg(long)]
    linker: Option<PathBuf>,
    /// Target triple for --linker. Defaults to the rustc host.
    #[arg(long, requires = "linker")]
    linker_target: Option<String>,
    /// Minimum free MiB to leave after restore.
    #[arg(long, default_value_t = 512)]
    reserve_mib: u64,
}

#[derive(Serialize, Deserialize)]
struct Policy {
    #[serde(default)]
    sticky_incremental: bool,
    #[serde(default)]
    share_outputs: bool,
    #[serde(default)]
    prune_missing: Option<u64>,
    #[serde(default)]
    transparent: bool,
    idle: u64,
    evict: bool,
    #[serde(default)]
    share_deps: bool,
    #[serde(default)]
    share_active: bool,
    #[serde(default)]
    share_local: bool,
    #[serde(default)]
    share_incremental: bool,
    #[serde(default)]
    coalesce: bool,
    #[serde(default)]
    deterministic_assets: Option<String>,
    #[serde(default)]
    max_size: Option<u64>,
    #[serde(default)]
    trim_rocksdb: bool,
    #[serde(default)]
    share_native: bool,
    #[serde(default)]
    background_deps: bool,
    #[serde(default)]
    rededup: bool,
    reserve_mib: u64,
    linker: Option<(PathBuf, String)>,
}

#[derive(Serialize, Deserialize)]
struct Work {
    #[serde(default)]
    parent: Option<(u64, u64)>,
    workspace: PathBuf,
    policy: String,
    used: u64,
    #[serde(default)]
    used_nanos: u32,
    pinned: bool,
    // Only remove a target whose identity we recorded after our own Cargo ran.
    owned: Option<(u64, u64)>,
    successful: bool,
    #[serde(default)]
    deps_ready: bool,
    snapshot: Option<String>,
    logical_bytes: u64,
    retired: Option<(u64, u64)>,
}

fn parse_idle(value: &str) -> Result<u64> {
    let i = value
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(value.len());
    let unit = match &value[i..] {
        "s" | "" => 1,
        "m" => 60,
        "h" => 3600,
        "d" => 86400,
        _ => bail!("use s, m, h or d"),
    };
    value[..i]
        .parse::<u64>()?
        .checked_mul(unit)
        .context("duration overflow")
}

fn now() -> Result<u64> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs())
}

fn key(path: &Path) -> String {
    blake3::hash(path.as_os_str().as_encoded_bytes())
        .to_hex()
        .to_string()
}

fn identity(dir: &Path) -> Result<(u64, u64)> {
    let meta = dir.symlink_metadata()?;
    ensure!(meta.is_dir(), "refusing non-directory or symlink {dir:?}");
    Ok((meta.dev(), meta.ino()))
}

fn present(path: &Path) -> Result<bool> {
    match path.symlink_metadata() {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

fn private(path: &Path) -> Result<()> {
    match fs::DirBuilder::new().mode(0o700).create(path) {
        Err(e) if e.kind() != io::ErrorKind::AlreadyExists => return Err(e.into()),
        _ => {}
    }
    let m = path.symlink_metadata()?;
    ensure!(
        m.is_dir() && m.mode() & 0o077 == 0 && m.uid() == fs::metadata("/proc/self")?.uid(),
        "expected private directory owned by this user: {path:?}"
    );
    Ok(())
}

fn read<T: DeserializeOwned>(path: &Path) -> Result<T> {
    serde_json::from_slice(&fs::read(path).with_context(|| format!("reading {path:?}"))?)
        .with_context(|| format!("invalid managed state {path:?}"))
}

fn write(path: &Path, value: &impl Serialize) -> Result<()> {
    let parent = path.parent().unwrap();
    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    serde_json::to_writer(&mut tmp, value)?;
    tmp.as_file().sync_all()?;
    tmp.persist(path)?;
    File::open(parent)?.sync_all()?;
    Ok(())
}

fn registry(store: &Path) -> Result<PathBuf> {
    let name = store.file_name().context("invalid store path")?;
    let mut sibling = OsString::from(".");
    sibling.push(name);
    sibling.push(".managed");
    Ok(store.with_file_name(sibling))
}

fn checked_root(store: &Path) -> Result<PathBuf> {
    let root = registry(store)?;
    ensure!(root.exists(), "run cargo cas enable first");
    for path in [
        &root,
        &root.join("targets"),
        &root.join("policies"),
        &root.join("linkers"),
    ] {
        private(path)?;
    }
    Ok(root)
}

fn policy_file(root: &Path, id: &str) -> Result<PathBuf> {
    ensure!(
        id.len() == 64 && id.bytes().all(|x| x.is_ascii_hexdigit()),
        "invalid policy id"
    );
    Ok(root.join("policies").join(id))
}

fn workspace_dir(root: &Path, workspace: &Path) -> Result<PathBuf> {
    let (dev, ino) = identity(workspace)?;
    Ok(root
        .join("targets")
        .join(format!("{}-{dev}-{ino}", key(workspace))))
}

// Git's common dir is shared across linked worktrees. Include the relative
// workspace path so that enabling one workspace never opts in its siblings.
fn repo_key(ws: &Path) -> Result<String> {
    let out = Command::new("git")
        .current_dir(ws)
        .args([
            "rev-parse",
            "--path-format=absolute",
            "--git-common-dir",
            "--show-toplevel",
        ])
        .output();
    if let Ok(out) = out
        && out.status.success()
    {
        let text = String::from_utf8(out.stdout)?;
        let mut lines = text.lines();
        let common = Path::new(lines.next().context("no git common dir")?).canonicalize()?;
        let top = Path::new(lines.next().context("no git root")?).canonicalize()?;
        let (dev, ino) = identity(&common)?;
        return Ok(key(&common
            .join(format!("cas-{dev}-{ino}"))
            .join(ws.strip_prefix(top)?)));
    }
    Ok(key(ws))
}

#[derive(Deserialize)]
struct Workspace {
    workspace_root: PathBuf,
    target_directory: PathBuf,
    build_directory: Option<PathBuf>,
}

fn discover() -> Result<PathBuf> {
    let out = cargo()
        .args(["metadata", "--format-version=1", "--no-deps"])
        .output()?;
    ensure!(
        out.status.success(),
        "cargo metadata: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let m: Workspace = serde_json::from_slice(&out.stdout)?;
    ensure!(
        m.build_directory.is_none_or(|p| p == m.target_directory),
        "separate Cargo build-dir is unsupported"
    );
    m.workspace_root.canonicalize().map_err(Into::into)
}

fn register(root: &Path, ws: &Path, policy: String) -> Result<PathBuf> {
    ensure!(
        policy_file(root, &policy)?.is_file(),
        "run cargo cas enable for this repository first"
    );
    let dir = workspace_dir(root, ws)?;
    private(&dir)?;
    let lock = File::open(&dir)?;
    lock.lock()?;
    let file = dir.join("state.json");
    if !present(&file)? {
        ensure!(
            !present(&dir.join("target"))?,
            "will not adopt an existing target"
        );
        write(
            &file,
            &Work {
                parent: ws.parent().and_then(|p| identity(p).ok()),
                workspace: ws.into(),
                policy,
                used: now()?,
                used_nanos: 0,
                pinned: false,
                owned: None,
                successful: false,
                deps_ready: false,
                snapshot: None,
                logical_bytes: 0,
                retired: None,
            },
        )?;
    } else {
        let w: Work = read(&file)?;
        ensure!(
            w.policy == policy && w.workspace == ws,
            "workspace registration changed"
        );
    }
    Ok(dir)
}

fn current(root: &Path) -> Result<PathBuf> {
    let cwd = env::current_dir()?.canonicalize()?;
    let dir = workspace_dir(root, &cwd)?;
    if dir.join("state.json").is_file() {
        private(&dir)?;
        return Ok(dir);
    }
    let ws = discover()?;
    register(root, &ws, repo_key(&ws)?)
}

fn host() -> Result<String> {
    let out = Command::new(env::var_os("RUSTC").unwrap_or_else(|| "rustc".into()))
        .arg("-vV")
        .output()?;
    ensure!(out.status.success(), "cannot query rustc host");
    String::from_utf8(out.stdout)?
        .lines()
        .find_map(|s| s.strip_prefix("host: ").map(str::to_owned))
        .context("unknown rustc host")
}

fn stable_linker(root: &Path, ws: &Path, script: &Path) -> Result<PathBuf> {
    ensure!(script.is_relative(), "linker must be workspace-relative");
    let src = ws.join(script).canonicalize()?;
    ensure!(
        src.starts_with(ws) && src.is_file() && src.metadata()?.mode() & 0o111 != 0,
        "expected an executable linker inside the workspace"
    );
    let data = fs::read(src)?;
    let links = root.join("linkers");
    let path = links.join(blake3::hash(&data).to_hex().as_str());
    if !present(&path)? {
        let mut tmp = tempfile::NamedTempFile::new_in(&links)?;
        tmp.write_all(&data)?;
        tmp.as_file()
            .set_permissions(fs::Permissions::from_mode(0o500))?;
        tmp.as_file().sync_all()?;
        if let Err(e) = tmp.persist_noclobber(&path)
            && e.error.kind() != io::ErrorKind::AlreadyExists
        {
            return Err(e.into());
        }
    }
    ensure!(
        path.symlink_metadata()?.is_file() && fs::read(&path)? == data,
        "invalid cached linker"
    );
    Ok(path)
}

pub(super) fn enable(store: &Path, opts: &Enable) -> Result<()> {
    let ws = discover()?;
    let id = repo_key(&ws)?;
    init_if_missing(store)?;
    private(&registry(store)?)?;
    let root = checked_root(store)?;
    let linker = if let Some(path) = &opts.linker {
        let triple = match &opts.linker_target {
            Some(t) => t.clone(),
            None => host()?,
        };
        ensure!(
            !triple.is_empty()
                && triple
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b)),
            "invalid target triple"
        );
        let shared = stable_linker(&root, &ws, path)?;
        println!("linker={}", shared.display());
        Some((
            path.clone(),
            format!(
                "CARGO_TARGET_{}_LINKER",
                triple.replace(['-', '.'], "_").to_ascii_uppercase()
            ),
        ))
    } else {
        None
    };
    if let Some(spec) = &opts.deterministic_assets {
        local::asset_spec(&ws, spec)?;
    }
    let share_local = opts.share_local
        || opts.sticky_incremental
        || opts.share_outputs
        || opts.share_incremental
        || opts.coalesce
        || opts.deterministic_assets.is_some();
    let share_active = opts.share_active || opts.rededup || share_local || opts.share_native;
    let policy = Policy {
        transparent: opts.transparent,
        idle: opts.idle,
        evict: opts.evict,
        share_deps: opts.share_deps || share_active || opts.background_deps,
        share_active,
        share_local,
        share_incremental: opts.share_incremental || opts.sticky_incremental,
        sticky_incremental: opts.sticky_incremental,
        share_outputs: opts.share_outputs,
        prune_missing: opts.prune_missing,
        coalesce: opts.coalesce,
        deterministic_assets: opts.deterministic_assets.clone(),
        max_size: opts.max_size,
        trim_rocksdb: opts.trim_rocksdb || opts.share_native,
        share_native: opts.share_native,
        background_deps: opts.background_deps,
        rededup: opts.rededup,
        reserve_mib: opts.reserve_mib,
        linker,
    };
    write(&policy_file(&root, &id)?, &policy)?;
    let dir = register(&root, &ws, id)?;
    println!(
        "sticky_incremental={} share_outputs={} prune_missing_s={}",
        policy.sticky_incremental,
        policy.share_outputs,
        policy
            .prune_missing
            .map_or_else(|| "off".to_string(), |v| v.to_string())
    );
    println!(
        "workspace={} target={} idle_s={} evict={} share_deps={} share_active={} share_local={} share_incremental={} coalesce={} transparent={} share_native={} max_bytes={} trim_rocksdb={} background_deps={} rededup={}",
        ws.display(),
        dir.join("target").display(),
        opts.idle,
        opts.evict,
        policy.share_deps,
        policy.share_active,
        policy.share_local,
        policy.share_incremental,
        policy.coalesce,
        policy.transparent,
        policy.share_native,
        policy.max_size.unwrap_or_default(),
        policy.trim_rocksdb,
        policy.background_deps,
        policy.rededup
    );
    Ok(())
}

pub(super) fn pin(store: &Path, pinned: bool) -> Result<()> {
    let dir = current(&checked_root(store)?)?;
    let lock = File::open(&dir)?;
    lock.lock()?;
    let state = dir.join("state.json");
    let mut w: Work = read(&state)?;
    w.pinned = pinned;
    write(&state, &w)?;
    println!("workspace={} pinned={pinned}", w.workspace.display());
    Ok(())
}

// The registry is a sibling of the store. Serialize its bulk I/O per user and
// filesystem, including distinct stores on the same device. A sweep yields.
fn io_permit(dir: &Path, wait: bool) -> Result<Option<UnixListener>> {
    let m = dir.metadata()?;
    let name = format!("cargo-cas-io-{}-{}", m.uid(), m.dev());
    let addr = SocketAddr::from_abstract_name(name)?;
    let start = Instant::now();
    loop {
        match UnixListener::bind_addr(&addr) {
            Ok(lock) => return Ok(Some(lock)),
            Err(e) if e.kind() == io::ErrorKind::AddrInUse => {
                if !wait {
                    return Ok(None);
                }
                ensure!(
                    start.elapsed() < Duration::from_secs(600),
                    "timeout waiting for disk"
                );
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(e) => return Err(e.into()),
        }
    }
}

fn rename(from: &Path, to: &Path) -> Result<()> {
    renameat_with(CWD, from, CWD, to, RenameFlags::NOREPLACE)?;
    File::open(to.parent().unwrap())?.sync_all()?;
    Ok(())
}

// The durable state update is the commit point. Before it, roll back the
// rename. After it, the verified snapshot is authoritative, even mid-unlink.
fn recover(store: &Path, dir: &Path, w: &mut Work) -> Result<()> {
    orphan::finish(dir, w)?;
    let retired = dir.join("retiring");
    if let Some(expected) = w.retired {
        if present(&retired)? {
            ensure!(
                identity(&retired)? == expected,
                "retired directory was replaced"
            );
            let _permit = io_permit(dir, true)?;
            let db = Store::open(store, false)?;
            db.verify(Some(w.snapshot.as_deref().context("no recovery snapshot")?))?;
            fs::remove_dir_all(&retired)?;
        }
        w.retired = None;
        write(&dir.join("state.json"), w)?;
    } else if present(&retired)? {
        ensure!(
            Some(identity(&retired)?) == w.owned,
            "unknown retired directory"
        );
        rename(&retired, &dir.join("target"))?;
    }
    Ok(())
}

fn check_space(dir: &Path, bytes: u64, reserve_mib: u64) -> Result<()> {
    let v = statvfs(dir)?;
    let free = v.f_bavail.saturating_mul(v.f_frsize);
    let required = bytes
        .saturating_add(bytes / 5)
        .saturating_add(reserve_mib.saturating_mul(1 << 20));
    ensure!(
        free >= required,
        "insufficient disk space for restore: free={free} required={required}"
    );
    Ok(())
}

fn activate(
    store: &Path,
    dir: &Path,
    w: &mut Work,
    policy: &Policy,
    jobs: usize,
    seed: Option<&Path>,
) -> Result<()> {
    let target = dir.join("target");
    let state = dir.join("state.json");
    if present(&target)? {
        let id = identity(&target)?;
        if w.owned.is_none() {
            // A process could have died just after restore published the tree.
            let snap = w
                .snapshot
                .as_deref()
                .context("refusing an unmanaged target")?;
            let _permit = io_permit(dir, true)?;
            Store::open(store, false)?.check_source(snap, &target)?;
            w.owned = Some(id);
            write(&state, w)?;
        }
        ensure!(w.owned == Some(id), "managed target was replaced");
        return Ok(());
    }
    if w.owned.is_some() {
        // A manually cleaned target must not resurrect a stale snapshot.
        w.owned = None;
        w.successful = false;
        w.snapshot = None;
        write(&state, w)?;
    }
    let Some(name) = w.snapshot.as_deref() else {
        // Reserve ownership before the first Cargo invocation. If the wrapper
        // dies during compilation, the next invocation can resume this tree.
        let temp = tempfile::Builder::new()
            .prefix(".initial-")
            .tempdir_in(dir)?;
        let initial = seed.unwrap_or(temp.path());
        File::create_new(initial.join("CACHEDIR.TAG"))?.write_all(
            b"Signature: 8a477f597d28d172789f06886806bc55\n# Managed Cargo build cache.\n",
        )?;
        w.owned = Some(identity(initial)?);
        write(&state, w)?;
        rename(initial, &target)?;
        return Ok(());
    };
    let _permit = io_permit(dir, true)?;
    check_space(dir, w.logical_bytes, policy.reserve_mib)?;
    let start = Instant::now();
    let db = Store::open(store, false)?;
    if policy.share_active && active::registered(dir)? {
        active::restore(&db, name, dir, w, &target, false, None)?;
    } else {
        db.restore(name, &target)?;
    }
    eprintln!(
        "cargo-cas: restored={name} jobs={jobs} restore_s={:.4}",
        start.elapsed().as_secs_f64()
    );
    w.owned = Some(identity(&target)?);
    write(&state, w)?;
    Ok(())
}

fn maybe_sweep(root: &Path, store: &Path) -> Result<()> {
    // At most one opportunistic pass per minute, regardless of worktree count.
    // An optional user timer covers machines without further Cargo invocations.
    let gate = File::open(root)?;
    if gate.try_lock().is_err() {
        return Ok(());
    }
    let tick = root.join("last-sweep");
    if tick.try_exists()?
        && tick
            .metadata()?
            .modified()?
            .elapsed()
            .is_ok_and(|t| t.as_secs() < 60)
    {
        return Ok(());
    }
    File::create(&tick)?;
    let log = File::create(root.join("last-sweep.log"))?;
    Command::new(env::current_exe()?)
        .arg("--store")
        .arg(store)
        .arg("sweep")
        .current_dir(root)
        .process_group(0)
        .stdin(Stdio::null())
        .stdout(Stdio::from(log.try_clone()?))
        .stderr(Stdio::from(log))
        .spawn()?;
    Ok(())
}

const PENDING: &str = "pending-deps.json";

// The ticket is durable before releasing the build lease. A waiter can
// finish an interrupted publication, always under the same target lease.
fn finish(store: &Path, root: &Path, dir: &Path) -> Result<()> {
    let ticket = dir.join(PENDING);
    if !present(&ticket)? {
        return Ok(());
    }
    let state = dir.join("state.json");
    let mut w: Work = read(&state)?;
    let policy: Policy = read(&policy_file(root, &w.policy)?)?;
    let result = (|| -> Result<()> {
        ensure!(
            w.successful && Some(identity(&dir.join("target"))?) == w.owned,
            "publication target changed"
        );
        let job: deps::Job = read(&ticket)?;
        let outputs = job.outputs.clone();
        job.publish(store, dir, &w, &policy)?;
        if policy.share_outputs
            && let Err(e) = outputs::publish(dir, &w, &outputs)
        {
            eprintln!("cargo-cas: outputs skipped: {e:#}");
        }
        Ok::<_, anyhow::Error>(())
    })();
    w.deps_ready = result.is_ok();
    write(&state, &w)?;
    fs::remove_file(ticket)?;
    result
}

pub(super) fn wait_deps(store: &Path) -> Result<()> {
    let root = checked_root(store)?;
    let dir = current(&root)?;
    let lease = File::open(&dir)?;
    lease.lock()?;
    finish(store, &root, &dir)?;
    let w: Work = read(&dir.join("state.json"))?;
    ensure!(
        w.deps_ready,
        "no completed dependency publication for this workspace"
    );
    Ok(())
}

fn schedule(store: &Path, dir: &Path, jobs: usize, flight: Option<File>) -> Result<()> {
    let log = File::create(dir.join("publish.log"))?;
    let child = Command::new(env::current_exe()?)
        .arg("--store")
        .arg(store)
        .arg("--jobs")
        .arg(jobs.to_string())
        .arg("wait-deps")
        .process_group(0)
        // The publisher inherits the flock on the same open description.
        // Other worktrees can recheck the snapshot after publication exits.
        .stdin(flight.map(Stdio::from).unwrap_or_else(Stdio::null))
        .stdout(Stdio::null())
        .stderr(Stdio::from(log))
        .spawn()?;
    eprintln!(
        "cargo-cas: deps_background={} log={}",
        child.id(),
        dir.join("publish.log").display()
    );
    Ok(())
}

fn removable(target: &Path) -> Result<()> {
    super::recognized_cache(target, true)
}

fn manifest(args: &[OsString]) -> Result<Option<PathBuf>> {
    let mut result = None;
    let mut flags = args.iter().take_while(|a| *a != "--");
    while let Some(a) = flags.next() {
        let p = if a == "--manifest-path" {
            PathBuf::from(flags.next().context("missing manifest path")?)
        } else if let Some(p) = a.to_str().and_then(|s| s.strip_prefix("--manifest-path=")) {
            PathBuf::from(p)
        } else {
            continue;
        };
        ensure!(result.is_none(), "repeated manifest path");
        result = Some(p.canonicalize()?);
    }
    Ok(result)
}

pub(super) fn transparent(
    store: &Path,
    args: &[OsString],
    probe: &mut Command,
) -> Result<Option<PathBuf>> {
    let root = registry(store)?;
    if !root.join("policies").is_dir() {
        return Ok(None);
    }
    let cwd = env::current_dir()?;
    if !cwd.ancestors().any(|d| d.join("Cargo.toml").is_file()) {
        return Ok(None);
    }
    let out = probe
        .args(["metadata", "--format-version=1", "--no-deps"])
        .output()?;
    if !out.status.success() {
        return Ok(None);
    }
    let m: Workspace = serde_json::from_slice(&out.stdout)?;
    let ws = m.workspace_root.canonicalize()?;
    if !cwd.starts_with(&ws)
        || m.build_directory.as_ref() != Some(&m.target_directory)
        || m.target_directory != ws.join("target")
        || manifest(args)?.is_some_and(|p| p != ws.join("Cargo.toml"))
    {
        return Ok(None);
    }
    let file = policy_file(&root, &repo_key(&ws)?)?;
    if file.is_file() && read::<Policy>(&file)?.transparent {
        Ok(Some(workspace_dir(&root, &ws)?.join("target")))
    } else {
        Ok(None)
    }
}

pub(super) fn auto(store: &Path, args: &[OsString], jobs: usize) -> Result<ExitCode> {
    ensure!(
        matches!(
            args[0].to_str(),
            Some("build" | "check" | "test" | "clippy" | "bench" | "run" | "clean")
        ),
        "auto supports build, check, test, clippy, bench, run and clean"
    );
    for arg in args.iter().take_while(|s| *s != "--") {
        if arg == "--help" || arg == "-h" {
            return Err(cargo().args(args).exec().into());
        }
        let flag = arg.as_encoded_bytes().split(|b| *b == b'=').next().unwrap();
        ensure!(
            !matches!(flag, b"--target-dir" | b"--build-dir" | b"--config"),
            "auto uses a private target and the current workspace, remove {arg:?}"
        );
    }
    for key in [
        "CARGO_TARGET_DIR",
        "CARGO_BUILD_TARGET_DIR",
        "CARGO_BUILD_BUILD_DIR",
    ] {
        ensure!(env::var_os(key).is_none(), "unset {key} for auto");
    }
    let root = checked_root(store)?;
    let dir = current(&root)?;
    let mut workers = false;
    // Never wait on another workspace while holding our own lease.
    if !present(&dir.join("target"))? {
        let mine: Work = read(&dir.join("state.json"))?;
        if read::<Policy>(&policy_file(&root, &mine.policy)?)?.background_deps {
            for (peer, other) in entries(&root)? {
                if peer == dir || other.policy != mine.policy || !present(&peer.join(PENDING))? {
                    continue;
                }
                if !workers {
                    configure_workers(jobs)?;
                    workers = true;
                }
                let lease = File::open(&peer)?;
                lease.lock()?;
                if let Err(e) = finish(store, &root, &peer) {
                    eprintln!("cargo-cas: peer publication skipped: {e:#}");
                }
            }
        }
    }
    let lease = File::open(&dir)?;
    lease.lock()?;
    if present(&dir.join(PENDING))? {
        if !workers {
            configure_workers(jobs)?;
            workers = true;
        }
        if let Err(e) = finish(store, &root, &dir) {
            eprintln!("cargo-cas: previous publication skipped: {e:#}");
        }
    }
    let state = dir.join("state.json");
    let mut w: Work = read(&state)?;
    ensure!(
        workspace_dir(&root, &w.workspace)? == dir,
        "workspace identity changed"
    );
    let policy: Policy = read(&policy_file(&root, &w.policy)?)?;
    let target = dir.join("target");
    let _guard = target_guard(&target, store)?;
    let mut cmd = cargo();
    if let Some(path) = manifest(args)? {
        ensure!(
            path == w.workspace.join("Cargo.toml"),
            "auto requires the workspace manifest"
        );
    }
    cmd.args(args);
    if policy.transparent {
        let version = cargo().arg("-V").output()?;
        ensure!(
            version.status.success() && version.stdout.starts_with(b"cargo 1.98."),
            "transparent build-dir requires Cargo 1.98"
        );
        cmd.env("CARGO_BUILD_BUILD_DIR", &target);
    } else {
        cmd.env("CARGO_TARGET_DIR", &target);
    }
    if args[0] == "clean" {
        ensure!(
            policy.transparent && w.snapshot.is_none(),
            "clean requires an online transparent workspace"
        );
        if present(&target)? {
            ensure!(w.owned == Some(identity(&target)?), "target was replaced")
        }
        // Keep the lease in Cargo even if this process is interrupted.
        fcntl_setfd(&lease, FdFlags::empty())?;
        let status = cmd.status()?;
        fcntl_setfd(&lease, FdFlags::CLOEXEC)?;
        if status.success() && !present(&target)? {
            w.owned = None;
            w.successful = false;
            w.deps_ready = false;
            if present(&dir.join("native.json"))? {
                fs::remove_file(dir.join("native.json"))?;
            }
            write(&state, &w)?;
        }
        return Ok(ExitCode::from(status.code().unwrap_or(1) as u8));
    }
    if let Some((script, var)) = &policy.linker {
        ensure!(
            env::var_os(var).is_none(),
            "explicit {var} conflicts with managed linker"
        );
        let path = stable_linker(&root, &w.workspace, script)?;
        cmd.env(var, path);
    }
    // A tree's own archive always wins. Existing private targets may opt in
    // after a previous archive has already been restored.
    let share = policy.share_deps
        && (w.snapshot.is_none() || present(&target)?)
        && (!w.deps_ready
            || policy.share_active && (!active::registered(&dir)? || !present(&target)?));
    if !workers && (share || w.retired.is_some() || w.owned.is_none() && w.snapshot.is_some()) {
        configure_workers(jobs)?;
    }
    recover(store, &dir, &mut w)?;
    orphan::reset(&dir)?;
    w.parent = w.workspace.parent().and_then(|p| identity(p).ok());
    if !present(&target)? && w.snapshot.is_none() && present(&dir.join("outputs.json"))? {
        fs::remove_file(dir.join("outputs.json"))?;
    }
    if !present(&target)? && present(&dir.join("native.json"))? {
        fs::remove_file(dir.join("native.json"))?;
    }
    let mut plan = deps::Plan::default();
    let mut flight = None;
    if share {
        match deps::prepare(store, &dir, &w, &policy, &mut cmd, args, &mut flight) {
            Ok(p) => plan = p,
            Err(e) => eprintln!("cargo-cas: skipping dependency cache: {e:#}"),
        }
    }
    activate(
        store,
        &dir,
        &mut w,
        &policy,
        jobs,
        plan.initial().as_deref(),
    )?;
    if policy.transparent && !present(&target.join(".cargo-cas-build-dir"))? {
        File::create_new(target.join(".cargo-cas-build-dir"))?;
    }
    let registered = active::registered(&dir)?;
    let mut local_stats = None;
    let mut lazy_native = false;
    let mut seal_outputs = false;
    if registered || policy.share_local {
        let use_links = policy.share_active
            && active::wrap(&mut cmd, &dir)
                .inspect_err(|err| {
                    eprintln!(
                        "cargo-cas: cannot chain rustc wrapper, using private files: {err:#}"
                    );
                })
                .is_ok();
        seal_outputs = use_links && policy.share_outputs;
        if use_links && policy.share_native {
            cmd.env(native::STORE, store);
            lazy_native = true;
        }
        if use_links && policy.share_local && matches!(args[0].to_str(), Some("build" | "check")) {
            local_stats = local::enable(&mut cmd, &dir, &policy)
                .inspect_err(|e| eprintln!("cargo-cas: local reuse disabled: {e:#}"))
                .ok();
        }
        if registered && !use_links {
            let _permit = io_permit(&dir, true)?;
            active::privatize(&dir, &w)?;
        }
    }
    if !seal_outputs {
        outputs::privatize(&dir)?;
    }
    if !lazy_native {
        native::hydrate(store, &dir, None)?;
    }
    if policy.evict
        && policy.max_size.is_none()
        && let Err(err) = maybe_sweep(&root, store)
    {
        eprintln!("cargo-cas: cannot schedule idle sweep: {err:#}");
    }
    // Cargo inherits the open file description. A killed parent cannot release
    // the lease underneath a running build. Unlock explicitly after normal exit
    // in case an unrelated long-lived compiler cache daemon inherited it too.
    let building = dir.join("building");
    File::create(&building)?;
    fcntl_setfd(&lease, FdFlags::empty())?;
    let watch = if (policy.trim_rocksdb || policy.rededup || seal_outputs)
        && matches!(args[0].to_str(), Some("build" | "check"))
    {
        plan.watch(&mut cmd, args)
    } else {
        None
    };
    let shared = if policy.rededup && watch.is_some() && active::registered(&dir)? {
        active::shared_before(&dir, &w)?
    } else {
        active::Index::new()
    };
    let mut child = cmd.spawn()?;
    fcntl_setfd(&lease, FdFlags::CLOEXEC)?;
    let captured = plan.collect(
        &mut child,
        &target,
        watch,
        seal_outputs && args[0] == "build",
    );
    let result = child.wait()?;
    let events = captured?;
    if let Some(stats) = local_stats {
        local::report(stats);
    }
    w.successful = result.success() && present(&target)?;
    if present(&target)? {
        let id = identity(&target)?;
        ensure!(
            w.owned.is_none_or(|old| old == id),
            "target replaced during build"
        );
        w.owned = Some(id);
    }
    let mut pending = false;
    if w.successful {
        if !shared.is_empty()
            && !events.changed.is_empty()
            && let Err(e) = active::relink(&dir, &w, &shared, &events.changed)
        {
            eprintln!("cargo-cas: relink skipped: {e:#}");
        }
        if share && !matches!(plan, deps::Plan::Deferred) {
            match plan.job(&w, &cmd, args, policy.share_active, &events) {
                Ok(Some(job)) if policy.background_deps => {
                    write(&dir.join(PENDING), &job)?;
                    pending = true;
                    w.deps_ready = false;
                }
                Ok(Some(job)) => match job.publish(store, &dir, &w, &policy) {
                    Ok(()) => w.deps_ready = true,
                    Err(e) => eprintln!("cargo-cas: cannot save dependencies: {e:#}"),
                },
                Ok(None) => w.deps_ready = true,
                Err(e) => eprintln!("cargo-cas: cannot plan dependency snapshot: {e:#}"),
            }
        }
        if !pending
            && seal_outputs
            && let Err(e) = outputs::publish(&dir, &w, &events.outputs)
        {
            eprintln!("cargo-cas: outputs skipped: {e:#}");
        }
        if policy.trim_rocksdb && !pending {
            for rel in events.rocks {
                rocks::trim(&target, &rel);
            }
        }
    }
    let used = SystemTime::now().duration_since(UNIX_EPOCH)?;
    w.used = used.as_secs();
    w.used_nanos = used.subsec_nanos();
    write(&state, &w)?;
    fs::remove_file(building)?;
    if pending && let Err(err) = schedule(store, &dir, jobs, flight) {
        eprintln!("cargo-cas: cannot start publisher, saving inline: {err:#}");
        finish(store, &root, &dir)?;
    }
    if w.successful
        && (policy.max_size.is_some() || policy.prune_missing.is_some())
        && let Err(err) = maybe_sweep(&root, store)
    {
        eprintln!("cargo-cas: cannot schedule budget sweep: {err:#}");
    }
    lease.unlock()?;
    Ok(ExitCode::from(
        result
            .code()
            .unwrap_or_else(|| 128 + result.signal().unwrap_or(1)) as u8,
    ))
}

fn entries(root: &Path) -> Result<Vec<(PathBuf, Work)>> {
    let mut entries = Vec::new();
    for e in fs::read_dir(root.join("targets"))? {
        let e = e?;
        ensure!(e.file_type()?.is_dir(), "unexpected registry entry");
        let dir = e.path();
        let state = dir.join("state.json");
        if present(&state)? {
            let work: Work = read(&state)?;
            entries.push((dir, work));
        }
    }
    entries.sort_by_key(|(_, w)| (w.used, w.used_nanos));
    Ok(entries)
}

pub(super) fn delete(store: &Path, name: &str) -> Result<()> {
    // Keep the store exclusive while checking the pointer. A sweep commits
    // its pointer under a shared store lock, with no inverse workspace lock.
    let db = Store::open(store, true)?;
    let root = registry(store)?;
    if root.try_exists()? {
        for (dir, w) in entries(&checked_root(store)?)? {
            ensure!(
                !native::references(&dir, name)?,
                "snapshot backs a native archive in {:?}",
                w.workspace
            );
            ensure!(
                w.snapshot.as_deref() != Some(name),
                "snapshot is referenced by managed target {:?}",
                w.workspace
            );
        }
    }
    db.delete(name)
}

pub(super) fn status(store: &Path, json: bool) -> Result<()> {
    let root = checked_root(store)?;
    let mut rows = Vec::new();
    for (dir, w) in entries(&root)? {
        let p: Policy = read(&policy_file(&root, &w.policy)?)?;
        let target = dir.join("target");
        let state = if present(&dir.join("retiring"))? {
            "recovering"
        } else if present(&target)? {
            "active"
        } else if w.snapshot.is_some() {
            "archived"
        } else {
            "empty"
        };
        if json {
            rows.push(serde_json::json!({"workspace":w.workspace, "target":target,
                "state":state,"pinned":w.pinned,"evict":p.evict,"idle_s":p.idle,"share_deps":p.share_deps,
                "share_active":p.share_active,"share_local":p.share_local,"share_incremental":p.share_incremental,
                "sticky_incremental":p.sticky_incremental,"share_outputs":p.share_outputs,"prune_missing_s":p.prune_missing,"transparent":p.transparent,"coalesce":p.coalesce,"share_native":p.share_native,"deterministic_assets":p.deterministic_assets,"max_bytes":p.max_size,"trim_rocksdb":p.trim_rocksdb,
                "background_deps":p.background_deps,"rededup":p.rededup,"deps_pending":present(&dir.join(PENDING))?,
                "last_used":w.used,"snapshot":w.snapshot,"logical_bytes":w.logical_bytes}));
        } else {
            println!(
                "workspace={} state={state} target={} evict={} share_deps={} share_active={} share_local={} share_incremental={} coalesce={} sticky_incremental={} share_outputs={} prune_missing_s={} max_bytes={} trim_rocksdb={} background_deps={} rededup={} deps_pending={} pinned={} idle_s={} last_used={} snapshot={}",
                w.workspace.display(),
                target.display(),
                p.evict,
                p.share_deps,
                p.share_active,
                p.share_local,
                p.share_incremental,
                p.coalesce,
                p.sticky_incremental,
                p.share_outputs,
                p.prune_missing
                    .map_or_else(|| "off".to_string(), |v| v.to_string()),
                p.max_size.unwrap_or_default(),
                p.trim_rocksdb,
                p.background_deps,
                p.rededup,
                present(&dir.join(PENDING))?,
                w.pinned,
                p.idle,
                w.used,
                w.snapshot.as_deref().unwrap_or("-")
            );
        }
    }
    if json {
        println!("{}", serde_json::to_string(&rows)?);
    }
    Ok(())
}

fn sweep_one(
    store: &Path,
    root: &Path,
    dir: &Path,
    dry: bool,
    pressure: Option<&Work>,
) -> Result<()> {
    let lease = File::open(dir)?;
    if let Err(e) = lease.try_lock() {
        match e {
            fs::TryLockError::WouldBlock => {
                println!("busy={}", dir.display());
                return Ok(());
            }
            fs::TryLockError::Error(e) => return Err(e.into()),
        }
    }
    let state = dir.join("state.json");
    let mut w: Work = read(&state)?;
    let p: Policy = read(&policy_file(root, &w.policy)?)?;
    if !dry {
        recover(store, dir, &mut w)?;
    }
    if (p.prune_missing.is_some() && orphan::missing(root, dir, &w)?)
        || !p.evict
        || present(&dir.join("building"))?
        || present(&dir.join(PENDING))?
        || w.pinned
        || !w.successful
        || w.owned.is_none()
        || match pressure {
            Some(old) => {
                w.used != old.used
                    || w.used_nanos != old.used_nanos
                    || w.policy != old.policy
                    || p.max_size.is_none()
            }
            None => now()?.saturating_sub(w.used) < p.idle,
        }
    {
        return Ok(());
    }
    let target = dir.join("target");
    if !present(&target)? {
        return Ok(());
    }
    let _guard = target_guard(&target, store)?;
    ensure!(
        identity(&target)? == w.owned.unwrap(),
        "target identity changed"
    );
    removable(&target)?;
    if dry {
        println!(
            "candidate={} target={}",
            w.workspace.display(),
            target.display()
        );
        return Ok(());
    }
    let Some(_permit) = io_permit(dir, false)? else {
        println!("disk_busy={}", dir.display());
        return Ok(());
    };
    let start = Instant::now();
    native::hydrate(store, dir, None)?;
    let name = super::auto_name(&target)?;
    let report = Store::open(store, true)?.snapshot(
        &name,
        &target,
        &Options {
            cdc: true,
            zstd: true,
        },
        true,
    )?;
    let reader = Store::open(store, false)?;
    reader.verify(Some(&name))?;
    let retired = dir.join("retiring");
    rename(&target, &retired)?;
    if let Err(e) = reader.check_source(&name, &retired) {
        rename(&retired, &target)?;
        return Err(e);
    }
    ensure!(
        Some(identity(&retired)?) == w.owned,
        "retired target changed"
    );
    let old = w.snapshot.replace(name.clone());
    w.logical_bytes = report.logical_bytes;
    w.retired = w.owned.take();
    write(&state, &w)?;
    fs::remove_dir_all(&retired)?;
    w.retired = None;
    write(&state, &w)?;
    drop(reader);
    println!(
        "archived={} snapshot={name} {report} archive_s={:.4}",
        w.workspace.display(),
        start.elapsed().as_secs_f64()
    );
    if let Some(old) = old {
        Store::open(store, true)?.delete(&old)?;
    }
    Ok(())
}

pub(super) fn sweep(store: &Path, dry_run: bool) -> Result<()> {
    let root = checked_root(store)?;
    let mut failed = 0;
    orphan::sweep(store, &root, dry_run)?;
    budget::sweep(store, &root, dry_run)?;
    for (dir, _) in entries(&root)? {
        if let Err(err) = sweep_one(store, &root, &dir, dry_run, None) {
            failed += 1;
            eprintln!("cargo-cas: skipping {dir:?}: {err:#}");
        }
    }
    if !dry_run {
        active::prune(store, false)?;
    }
    ensure!(failed == 0, "failed to process {failed} managed targets");
    Ok(())
}
