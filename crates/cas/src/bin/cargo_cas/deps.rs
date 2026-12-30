//! One-time dependency seeding. Cargo, not the cache, decides freshness.
//! Never transplant local fingerprints, the final binary or incremental state.
use super::{Policy, Work, active, cargo, check_space, io_permit, present, rocks};
use anyhow::{Result, ensure};
use open_cas::{Options, Store};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashSet},
    env,
    ffi::OsString,
    fs,
    io::{self, BufRead, BufReader, Write},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::Instant,
};
use tempfile::TempDir;

#[derive(Default)]
pub(super) enum Plan {
    #[default]
    Skip,
    // Cargo may generate a lockfile on this invocation. Leave the option
    // open for a later eligible build, without changing this one's streams.
    Deferred,
    Adopt(String),
    Restore(TempDir),
    Publish {
        name: String,
        forward: bool,
        paths: HashSet<PathBuf>,
    },
}

// A coarse lookup key for the same trusted repository. Keep Cargo's native
// fingerprints intact for the final check, including rerun-if-env-changed.
pub(super) fn key(w: &Work, cmd: &Command, args: &[OsString]) -> Result<String> {
    let mut hash = blake3::Hasher::new();
    let mut add = |bytes: &[u8]| {
        hash.update(&(bytes.len() as u64).to_le_bytes());
        hash.update(bytes);
    };
    add(b"cargo-cas-registry-v2");
    add(w.policy.as_bytes());
    add(&fs::read(w.workspace.join("Cargo.lock"))?);
    add(&fs::read(w.workspace.join("Cargo.toml"))?);
    let home = env::var_os("CARGO_HOME").map(PathBuf::from);
    for dir in env::current_dir()?
        .ancestors()
        .map(|p| p.join(".cargo"))
        .chain(home)
    {
        for name in ["config.toml", "config"] {
            let p = dir.join(name);
            if p.try_exists()? {
                add(name.as_bytes());
                add(&fs::read(p)?);
            }
        }
    }
    let rustc = Command::new(env::var_os("RUSTC").unwrap_or_else(|| "rustc".into()))
        .arg("-vV")
        .output()?;
    let cargo = cargo().arg("-V").output()?;
    ensure!(
        rustc.status.success() && cargo.status.success(),
        "cannot query toolchain"
    );
    add(&rustc.stdout);
    add(&cargo.stdout);
    // A build seed can initialize a check/test/clippy request. Keep a
    // separate namespace for check-only publications (no linkable rlibs).
    add(if args[0] == "check" {
        b"check"
    } else {
        b"build"
    });
    let mut flags = args[1..].iter();
    while let Some(arg) = flags.next() {
        match arg.to_str() {
            Some("--") => break,
            Some(
                "--message-format" | "-j" | "--jobs" | "-p" | "--package" | "--manifest-path"
                | "--bin" | "--example" | "--test" | "--bench",
            ) => {
                flags.next();
            }
            Some(s)
                if s.starts_with("--message-format=")
                    || [
                        "--package=",
                        "--manifest-path=",
                        "--bin=",
                        "--example=",
                        "--test=",
                        "--bench=",
                    ]
                    .iter()
                    .any(|f| s.starts_with(f))
                    || matches!(
                        s,
                        "--no-run"
                            | "--all-targets"
                            | "--tests"
                            | "--lib"
                            | "--bins"
                            | "--workspace"
                            | "--all"
                            | "--benches"
                            | "--examples"
                            | "--quiet"
                            | "-q"
                    )
                    || s.starts_with("--jobs=")
                    || s.starts_with("-j")
                    || matches!(s, "--offline" | "--locked" | "--frozen") => {}
            _ => add(arg.as_encoded_bytes()),
        }
    }
    let mut vars = BTreeMap::new();
    for (k, v) in env::vars_os() {
        let s = k.to_string_lossy();
        if matches!(
            &*s,
            "CARGO_BUILD_BUILD_DIR" | "CARGO_BUILD_TARGET_DIR" | "CARGO_TARGET_DIR"
        ) {
            continue;
        }
        if matches!(
            &*s,
            "CARGO_HOME"
                | "CARGO_ENCODED_RUSTFLAGS"
                | "CC"
                | "CXX"
                | "AR"
                | "CFLAGS"
                | "CXXFLAGS"
                | "LDFLAGS"
        ) || [
            "RUST",
            "CARGO_PROFILE_",
            "CARGO_TARGET_",
            "CARGO_BUILD_",
            "CC_",
            "CXX_",
        ]
        .iter()
        .any(|prefix| s.starts_with(prefix))
        {
            vars.insert(k, v);
        }
    }
    for (k, value) in cmd.get_envs() {
        if k.as_encoded_bytes().starts_with(b"CARGO_TARGET_")
            && k != "CARGO_TARGET_DIR"
            && let Some(v) = value
        {
            vars.insert(k.into(), v.into());
        }
    }
    for (k, v) in vars {
        add(k.as_encoded_bytes());
        add(v.as_encoded_bytes());
    }
    Ok(format!("deps-{}", hash.finalize().to_hex()))
}

pub(super) fn prepare(
    store: &Path,
    dir: &Path,
    w: &Work,
    policy: &Policy,
    cmd: &mut Command,
    args: &[OsString],
    flight: &mut Option<fs::File>,
) -> Result<Plan> {
    if !w.workspace.join("Cargo.lock").is_file() || !env::current_dir()?.starts_with(&w.workspace) {
        return Ok(Plan::Deferred);
    }
    let publish = args[0] == "build" || args[0] == "check";
    let mut name = key(w, cmd, args)?;
    if args[0] == "check" {
        let mut full = args.to_vec();
        full[0] = "build".into();
        let build = key(w, cmd, &full)?;
        if Store::open(store, false)?.snapshot_size(&build)?.is_some() {
            name = build;
        }
    }
    let start = Instant::now();
    // Never queue behind a producer while holding a CAS or device lease.
    // Warm readers do not need this gate. A failed producer leaves no hit.
    let gate =
        if publish && policy.coalesce && Store::open(store, false)?.snapshot_size(&name)?.is_none()
        {
            let gates = super::checked_root(store)?.join("inflight");
            super::private(&gates)?;
            let path = gates.join(&name);
            super::private(&path)?;
            let lock = fs::File::open(path)?;
            if lock.try_lock().is_err() {
                lock.lock()?;
                eprintln!(
                    "cargo-cas: deps_wait_s={:.4}",
                    start.elapsed().as_secs_f64()
                );
            }
            Some(lock)
        } else {
            None
        };
    let _permit = io_permit(dir, true)?;
    let db = Store::open(store, false)?;
    if let Some(bytes) = db.snapshot_size(&name)? {
        if present(&dir.join("target"))? {
            if policy.share_active && !active::registered(dir)? {
                return Ok(Plan::Adopt(name));
            }
            return Ok(Plan::Skip);
        }
        check_space(dir, bytes, policy.reserve_mib)?;
        let temp = tempfile::Builder::new().prefix(".deps-").tempdir_in(dir)?;
        let dest = temp.path().join("seed");
        if policy.share_active {
            let omit = if policy.share_native {
                super::native::seed(&db, &name, dir).unwrap_or_else(|e| {
                    eprintln!("cargo-cas: reading complete native archive: {e}");
                    None
                })
            } else {
                None
            };
            if let Err(e) = active::restore(&db, &name, dir, w, &dest, true, omit.as_deref()) {
                if omit.is_some() {
                    fs::remove_file(dir.join("native.json"))?;
                }
                return Err(e);
            }
        } else {
            db.restore(&name, &dest)?;
        }
        eprintln!(
            "cargo-cas: deps_restored={name} logical_bytes={bytes} deps_restore_s={:.4}",
            start.elapsed().as_secs_f64()
        );
        return Ok(Plan::Restore(temp));
    }
    let Some(forward) = format(args).filter(|_| publish) else {
        return Ok(Plan::Deferred);
    };
    if !forward {
        // Cargo renders its own diagnostics on stderr. Only structured
        // artifact messages are consumed by the wrapper.
        cmd.arg("--message-format=json-render-diagnostics");
    }
    *flight = gate;
    cmd.stdout(Stdio::piped());
    Ok(Plan::Publish {
        name,
        forward,
        paths: HashSet::new(),
    })
}

fn format(args: &[OsString]) -> Option<bool> {
    let mut forward = false;
    let mut flags = args.iter();
    while let Some(arg) = flags.next() {
        match arg.to_str() {
            Some(
                "--message-format=json"
                | "--message-format=json-render-diagnostics"
                | "--message-format=json-diagnostic-rendered-ansi",
            ) => forward = true,
            Some("--message-format")
                if flags.next().is_some_and(|s| {
                    s == "json"
                        || s == "json-render-diagnostics"
                        || s == "json-diagnostic-rendered-ansi"
                }) =>
            {
                forward = true
            }
            Some(s) if s.starts_with("--message-format") || s == "--" => return None,
            _ => {}
        }
    }
    Some(forward)
}

#[derive(Default)]
pub(super) struct Events {
    pub(super) outputs: HashSet<PathBuf>,
    pub(super) rocks: HashSet<PathBuf>,
    pub(super) changed: HashSet<PathBuf>,
    pub(super) native: Option<PathBuf>,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Job {
    #[serde(default)]
    pub(super) outputs: HashSet<PathBuf>,
    name: String,
    paths: HashSet<PathBuf>,
    share_active: bool,
    rocks: HashSet<PathBuf>,
    #[serde(default)]
    native: Option<PathBuf>,
}

impl Plan {
    // Hot builds only observe Cargo's artifact stream when explicitly enabled.
    pub(super) fn watch(&self, cmd: &mut Command, args: &[OsString]) -> Option<bool> {
        if let Self::Publish { forward, .. } = self {
            return Some(*forward);
        }
        let forward = format(args)?;
        if !forward {
            cmd.arg("--message-format=json-render-diagnostics");
        }
        cmd.stdout(Stdio::piped());
        Some(forward)
    }

    pub(super) fn initial(&self) -> Option<PathBuf> {
        match self {
            Self::Restore(temp) => Some(temp.path().join("seed")),
            _ => None,
        }
    }

    pub(super) fn collect(
        &mut self,
        child: &mut Child,
        target: &Path,
        watch: Option<bool>,
        outputs: bool,
    ) -> Result<Events> {
        let mut events = Events::default();
        let forward = match self {
            Self::Publish { forward, .. } => *forward,
            _ => {
                if let Some(f) = watch {
                    f
                } else {
                    return Ok(events);
                }
            }
        };
        let mut stream = BufReader::new(child.stdout.take().expect("piped Cargo stdout"));
        let mut stdout = io::stdout().lock();
        let mut line = Vec::new();
        while stream.read_until(b'\n', &mut line)? != 0 {
            let message = serde_json::from_slice::<Value>(&line).ok();
            if forward || message.as_ref().and_then(|m| m.get("reason")).is_none() {
                stdout.write_all(&line)?;
            }
            if let Some(msg) = message {
                if outputs {
                    super::outputs::select(&mut events.outputs, target, &msg);
                }
                if let Self::Publish { paths, .. } = self {
                    select(paths, target, &msg);
                }
                if msg["fresh"] == false {
                    select(&mut events.changed, target, &msg);
                }
                if msg["reason"] == "build-script-executed"
                    && msg["package_id"].as_str().is_some_and(|s| {
                        s.starts_with("registry+") && s.contains("#librocksdb-sys@")
                    })
                    && let Some(out) = msg["out_dir"].as_str()
                    && let Ok(rel) = Path::new(out).strip_prefix(target)
                    && rocks::eligible(rel)
                {
                    if msg["package_id"]
                        .as_str()
                        .is_some_and(|s| s.ends_with("#librocksdb-sys@0.16.0+8.10.0"))
                        && msg["linked_libs"]
                            .as_array()
                            .is_some_and(|libs| libs.iter().any(|lib| lib == "static=rocksdb"))
                        && msg["linked_paths"].as_array().is_some_and(|paths| {
                            paths.iter().any(|p| p == &format!("native={out}"))
                        })
                    {
                        events.native = Some(rel.to_owned());
                    }
                    events.rocks.insert(rel.to_path_buf());
                }
            }
            line.clear();
        }
        Ok(events)
    }

    pub(super) fn job(
        self,
        w: &Work,
        cmd: &Command,
        args: &[OsString],
        share_active: bool,
        events: &Events,
    ) -> Result<Option<Job>> {
        let (name, paths) = match self {
            Self::Adopt(name) => (name, HashSet::new()),
            Self::Publish { name, paths, .. }
                if !paths.is_empty() && key(w, cmd, args)? == name =>
            {
                (name, paths)
            }
            _ => return Ok(None),
        };
        Ok(Some(Job {
            outputs: events.outputs.clone(),
            name,
            paths,
            share_active,
            rocks: events.rocks.clone(),
            native: events.native.clone(),
        }))
    }
}

impl Job {
    pub(super) fn publish(self, store: &Path, dir: &Path, w: &Work, policy: &Policy) -> Result<()> {
        let Self {
            outputs: _,
            name,
            paths,
            share_active,
            rocks,
            native,
        } = self;
        let share_active = share_active && policy.share_active;
        let _permit = io_permit(dir, true)?;
        if policy.trim_rocksdb {
            for path in rocks {
                rocks::trim(&dir.join("target"), &path);
            }
        }
        ensure!(policy.share_deps, "sharing was disabled");
        if paths.is_empty() {
            if share_active {
                active::publish(&Store::open(store, false)?, &name, dir, w)?;
            }
            return Ok(());
        }
        let start = Instant::now();
        let mut db = Store::open(store, true)?;
        // Another worktree may have populated this key while Cargo ran.
        if db.snapshot_size(&name)?.is_some() {
            if share_active {
                active::publish(&db, &name, dir, w)?;
            }
            return Ok(());
        }
        let report = db.snapshot_filtered(
            &name,
            &dir.join("target"),
            &Options {
                cdc: true,
                zstd: true,
            },
            true,
            |path| {
                // Only traverse the top-level profiles and allowed buckets.
                // At depth three the entire file or directory must be selected.
                let mut c = path.iter();
                match (c.next(), c.next(), c.next()) {
                    (Some(p), None, _) => p == "debug" || p == "release",
                    (_, Some(k), None) => k == "deps" || k == ".fingerprint" || k == "build",
                    _ => paths.contains(&path.iter().take(3).collect::<PathBuf>()),
                }
            },
        )?;
        eprintln!(
            "cargo-cas: deps_saved={name} {report} deps_save_s={:.4}",
            start.elapsed().as_secs_f64()
        );
        if share_active {
            active::publish(&db, &name, dir, w)?;
            if policy.share_native
                && let Some(out) = native
                && let Err(e) = super::native::publish(&db, &name, dir, &out)
            {
                eprintln!("cargo-cas: native archive retained: {e:#}");
            }
        }
        Ok(())
    }
}

// Cargo's registry package IDs end in #package@version. Exact filenames and
// build-script OUT_DIRs come from Cargo, never inferred from a directory scan.
fn select(paths: &mut HashSet<PathBuf>, target: &Path, msg: &Value) {
    let Some(pkg) = msg["package_id"]
        .as_str()
        .and_then(|id| id.strip_prefix("registry+"))
        .and_then(|id| id.rsplit_once('#'))
        .and_then(|(_, spec)| spec.split_once('@'))
        .map(|(pkg, _)| pkg)
        .filter(|pkg| {
            !pkg.is_empty()
                && pkg
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
        })
    else {
        return;
    };
    let mut record = |filename: &str, build: bool| {
        let Ok(path) = Path::new(filename).strip_prefix(target) else {
            return;
        };
        let parts = path.iter().collect::<Vec<_>>();
        if !matches!(
            parts.first().and_then(|p| p.to_str()),
            Some("debug" | "release")
        ) {
            return;
        }
        let (selected, stem) = match parts.as_slice() {
            [_, bucket, package, _] if build && *bucket == "build" => {
                (path.parent().unwrap(), package.to_str())
            }
            [_, bucket, _] if !build && *bucket == "deps" => {
                (path, path.file_stem().and_then(|s| s.to_str()))
            }
            _ => return,
        };
        let Some((prefix, id)) = stem.and_then(|s| s.rsplit_once('-')) else {
            return;
        };
        if (build && prefix != pkg) || id.len() != 16 || !id.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return;
        }
        paths.insert(selected.to_owned());
        paths.insert(
            Path::new(parts[0])
                .join(".fingerprint")
                .join(format!("{pkg}-{id}")),
        );
    };
    match msg["reason"].as_str() {
        Some("compiler-artifact") => {
            let kind = msg["target"]["kind"][0].as_str();
            if matches!(kind, Some("lib" | "rlib" | "proc-macro" | "custom-build"))
                && let Some(files) = msg["filenames"].as_array()
            {
                for file in files.iter().filter_map(Value::as_str) {
                    record(file, kind == Some("custom-build"));
                }
            }
        }
        Some("build-script-executed") => {
            if let Some(out) = msg["out_dir"].as_str() {
                record(out, true);
            }
        }
        _ => {}
    }
}
