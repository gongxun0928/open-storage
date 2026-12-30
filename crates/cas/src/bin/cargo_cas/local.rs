//! Per-rustc reuse for ordinary workspace libraries. Keep the running Cargo
//! in charge of fingerprinting, build scripts, dependency order and linking.
//! Records reference an existing managed output, never a writable hard link.
use super::{Work, policy_file, private, read, write};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    env,
    ffi::OsString,
    fs::{self, File},
    io::Write,
    os::unix::{fs::MetadataExt, process::ExitStatusExt},
    path::{Component, Path, PathBuf},
    process::{Command, ExitCode},
    time::{Instant, SystemTime},
};
use tempfile::TempDir;

const RUN: &str = "OPEN_CAS_LOCAL_RUN";
const SHARE: &str = "OPEN_CAS_LOCAL_INCREMENTAL";
const STICKY: &str = "OPEN_CAS_STICKY_SESSION";
const COALESCE: &str = "OPEN_CAS_LOCAL_COALESCE";
const ASSETS: &str = "OPEN_CAS_LOCAL_ASSETS";

pub(super) fn asset_spec<'a>(ws: &Path, spec: &'a str) -> Result<(&'a str, PathBuf)> {
    let (name, rel) = spec
        .split_once('=')
        .context("expected CRATE=WORKSPACE_DIR")?;
    ensure!(
        !name.is_empty()
            && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
            && !rel.is_empty()
            && relative(Path::new(rel)),
        "invalid asset specification"
    );
    let path = ws.join(rel);
    ensure!(
        path.canonicalize()? == path && path.is_dir(),
        "invalid asset directory"
    );
    Ok((name, path))
}

// A newly added file is absent from the donor's dep-info. Check the entire
// declared set, including additions, and reject links and partial manifests.
fn inventory(dir: &Path, files: &mut BTreeSet<PathBuf>) -> Result<()> {
    for e in fs::read_dir(dir)? {
        let e = e?;
        let ty = e.file_type()?;
        if ty.is_dir() {
            inventory(&e.path(), files)?;
        } else {
            ensure!(ty.is_file(), "unsupported asset");
            files.insert(e.path());
        }
    }
    Ok(())
}

pub(super) fn enable(cmd: &mut Command, dir: &Path, policy: &super::Policy) -> Result<TempDir> {
    ensure!(
        env::var_os("RUSTC_WORKSPACE_WRAPPER").is_none(),
        "custom workspace wrapper"
    );
    let stats = tempfile::Builder::new().prefix(".reuse-").tempdir_in(dir)?;
    cmd.env(RUN, stats.path())
        .env(ASSETS, policy.deterministic_assets.as_deref().unwrap_or(""))
        .env(SHARE, if policy.share_incremental { "1" } else { "0" })
        .env(STICKY, if policy.sticky_incremental { "1" } else { "0" })
        .env(COALESCE, if policy.coalesce { "1" } else { "0" });
    Ok(stats)
}

pub(super) fn report(stats: TempDir) {
    let mut hits = Vec::new();
    let mut misses = 0;
    let mut waits = 0;
    let mut warm = 0;
    let mut private = 0;
    if let Ok(files) = fs::read_dir(stats.path()) {
        for f in files.flatten() {
            let name = f.file_name();
            let name = name.to_string_lossy();
            if let Some(unit) = name.strip_prefix("time-") {
                if let Ok(row) = fs::read_to_string(f.path()) {
                    eprintln!("cargo-cas: unit={unit} {row}");
                }
            } else if let Some(hit) = name.strip_prefix("hit-") {
                hits.push(hit.to_owned());
            } else if name.starts_with("miss-") {
                misses += 1;
            } else if name.starts_with("wait-") {
                waits += 1;
            } else if name.starts_with("private-") {
                private += 1;
            } else if name.starts_with("warm-") {
                warm += 1;
            }
        }
    }
    hits.sort();
    if !hits.is_empty() || misses > 0 {
        eprintln!(
            "cargo-cas: local_hits={} local_misses={misses} unit_waits={waits} incremental_warm={warm} incremental_private={private} reused={}",
            hits.len(),
            hits.join(",")
        );
    }
}

// Probe the compiler actually passed by Cargo, once per toolchain identity.
// A compiler without this experimental flag still gets ordinary local reuse.
fn supports_remap(compiler: &Path, root: &Path, m: &fs::Metadata) -> bool {
    let marker = root.join(format!(
        ".remap-{}-{}-{}-{}",
        m.dev(),
        m.ino(),
        m.ctime(),
        m.ctime_nsec()
    ));
    if marker.is_file() {
        return true;
    }
    let ok = Command::new(compiler)
        .env("RUSTC_BOOTSTRAP", "cargo_cas_probe")
        .args([
            "--crate-name",
            "cargo_cas_probe",
            "-Zallow-features=",
            "-Zremap-cwd-prefix=.",
            "--print=sysroot",
        ])
        .output()
        .is_ok_and(|p| p.status.success());
    if ok {
        let _ = File::create_new(marker);
    }
    ok
}

type Digest = [u8; 32];
fn hash(path: &Path) -> Result<Digest> {
    Ok(blake3::Hasher::new()
        .update_reader(File::open(path)?)?
        .finalize()
        .into())
}
fn add(h: &mut blake3::Hasher, bytes: &[u8]) {
    h.update(&(bytes.len() as u64).to_le_bytes()).update(bytes);
}

#[derive(Serialize, Deserialize)]
struct Record {
    donor: String,
    inputs: Digest,
    depinfo: Digest,
    outputs: Vec<Digest>,
}

struct Unit {
    dir: PathBuf,
    slot: PathBuf,
    out: PathBuf,
    stem: String,
    outputs: Vec<String>,
    started: SystemTime,
    session: Option<PathBuf>,
    assets: Option<PathBuf>,
}

fn relative(p: &Path) -> bool {
    p.components().all(|c| matches!(c, Component::Normal(_)))
}

impl Unit {
    fn new(args: &[OsString], dir: &Path, cmd: &mut Command) -> Result<Self> {
        let started = SystemTime::now();
        let v = args
            .iter()
            .map(|s| s.to_str())
            .collect::<Option<Vec<_>>>()
            .context("non-UTF8")?;
        let flag = |name: &str| v.windows(2).find(|p| p[0] == name).map(|p| p[1]);
        let name = flag("--crate-name").context("probe")?;
        let target = dir.join("target");
        let out = PathBuf::from(flag("--out-dir").context("no output")?);
        ensure!(
            out == target.join("debug/deps") || out == target.join("release/deps"),
            "custom profile"
        );
        ensure!(
            matches!(flag("--crate-type"), Some("lib" | "rlib" | "proc-macro"))
                && !v.contains(&"--test")
                && !v.contains(&"-o"),
            "not a library"
        );
        let source = v
            .iter()
            .find(|s| s.ends_with(".rs"))
            .context("no crate input")?;
        let cwd = env::current_dir()?;
        let manifest =
            PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").context("missing manifest")?);
        ensure!(
            relative(Path::new(source))
                && manifest.starts_with(&cwd)
                && cwd.join(source).starts_with(&manifest)
                && !v
                    .iter()
                    .any(|a| a.starts_with("--remap-path-prefix") || a.starts_with('@')),
            "nonlocal input"
        );
        let w: Work = read(&dir.join("state.json"))?;
        ensure!(
            w.workspace == cwd
                && super::identity(&target)? == w.owned.context("target unavailable")?,
            "unexpected workspace"
        );
        let suffix = v
            .iter()
            .find_map(|arg| arg.strip_prefix("extra-filename=-"))
            .context("unhashed")?;
        let stem = format!("{name}-{suffix}");
        ensure!(
            super::active::eligible(Path::new(&format!("debug/deps/lib{stem}.rlib"))),
            "unknown output"
        );
        // A checkout-specific --remap-path-prefix invalidates rustc's
        // incremental command-line hash. Only normalize cwd for plain
        // incremental libraries. Keep the existing handling for generated code.
        let compiler = Path::new(v[0]);
        ensure!(
            compiler.file_name().is_some_and(|s| s == "rustc"),
            "unknown compiler"
        );
        let meta = compiler.metadata()?;
        let root = dir.parent().unwrap().parent().unwrap();
        let inc = out.parent().unwrap().join("incremental");
        let shared = env::var_os(SHARE).is_some_and(|x| x == "1")
            && flag("--crate-type") != Some("proc-macro")
            && env::var_os("OUT_DIR").is_none()
            && env::var_os("RUSTC_BOOTSTRAP").is_none()
            && !v.iter().any(|s| s.starts_with("-Z"))
            && v.windows(2).any(|pair| {
                pair[0] == "-C"
                    && pair[1]
                        .strip_prefix("incremental=")
                        .is_some_and(|s| Path::new(s) == inc)
            })
            && supports_remap(compiler, root, &meta);
        if !shared {
            cmd.arg(format!("--remap-path-prefix={}=.", cwd.display()))
                .arg(format!(
                    "--remap-path-prefix={}=./.cargo-cas-target",
                    target.display()
                ));
        }
        ensure!(flag("--crate-type") != Some("proc-macro"), "proc macro");
        let emit = v
            .iter()
            .find_map(|s| s.strip_prefix("--emit="))
            .context("custom emit")?;
        let mut outputs = vec![format!("lib{stem}.rmeta")];
        match emit {
            "dep-info,metadata,link" => outputs.push(format!("lib{stem}.rlib")),
            "dep-info,metadata" => (),
            _ => anyhow::bail!("unsupported outputs"),
        }
        policy_file(root, &w.policy)?;
        let local = root.join("local");
        private(&local)?;
        let slots = local.join(&w.policy);
        private(&slots)?;
        let mut h = blake3::Hasher::new();
        h.update(b"open-cas-local-unit-v3");
        h.update(&[u8::from(shared)]);
        let spec = env::var(ASSETS).unwrap_or_default();
        let assets = if spec.split_once('=').is_some_and(|(key, _)| key == name) {
            let (_, path) = asset_spec(&cwd, &spec)?;
            ensure!(
                path.starts_with(&manifest) && path != manifest,
                "nonlocal assets"
            );
            let epoch = env::var_os("SOURCE_DATE_EPOCH").unwrap_or_else(|| "0".into());
            epoch.to_str().context("invalid epoch")?.parse::<u64>()?;
            add(&mut h, spec.as_bytes());
            add(&mut h, epoch.as_encoded_bytes());
            cmd.env("SOURCE_DATE_EPOCH", epoch);
            Some(path)
        } else {
            None
        };
        for f in [
            cwd.join("Cargo.toml"),
            cwd.join("Cargo.lock"),
            manifest.join("Cargo.toml"),
        ] {
            h.update(&hash(&f)?);
        }
        add(
            &mut h,
            format!(
                "{}:{}:{}:{}",
                meta.dev(),
                meta.ino(),
                meta.ctime(),
                meta.ctime_nsec()
            )
            .as_bytes(),
        );
        // A different compiler wrapper may change the resulting code. Record
        // its actual executable identity as well as the compiler's.
        let program = Path::new(cmd.get_program());
        add(&mut h, program.as_os_str().as_encoded_bytes());
        let exe = if program.is_absolute() {
            program.to_owned()
        } else {
            env::split_paths(&env::var_os("PATH").context("no PATH")?)
                .map(|d| d.join(program))
                .find(|p| p.is_file())
                .context("unresolved compiler wrapper")?
        };
        let wrapper = exe.metadata()?;
        for value in [
            wrapper.dev(),
            wrapper.ino(),
            wrapper.ctime() as u64,
            wrapper.ctime_nsec() as u64,
        ] {
            h.update(&value.to_le_bytes());
        }
        let target = target.to_str().context("target")?;
        // Keep one session across source and dependency *content* changes.
        // rustc tracks their effects. The final artifact key below still
        // includes the actual extern bytes.
        let mut session_key = h.clone();
        for (i, arg) in v.iter().enumerate() {
            if i > 0 && v[i - 1] == "--extern" {
                let (_, file) = arg.split_once('=').context("unsupported extern")?;
                h.update(&hash(Path::new(file))?);
            }
            ensure!(!arg.starts_with("--extern="), "custom extern");
            let arg = arg.replace(target, "$TARGET");
            add(&mut session_key, arg.as_bytes());
            add(&mut h, arg.as_bytes());
        }
        let session = if shared {
            let base = root.join("incremental");
            private(&base)?;
            let repo = base.join(&w.policy);
            private(&repo)?;
            let path = repo.join(session_key.finalize().to_hex().as_str());
            private(&path)?;
            Some(path)
        } else {
            None
        };
        let slot = slots.join(h.finalize().to_hex().as_str());
        private(&slot)?;
        Ok(Self {
            dir: dir.to_owned(),
            out,
            slot,
            stem,
            outputs,
            started,
            session,
            assets,
        })
    }

    // Rustc lists actual source inputs and tracked environment in its
    // dep-info. Generated Rust is only eligible for literal include! forms.
    // Each build script still runs locally before the library lookup.
    fn inputs(&self, dep: &str) -> Result<Digest> {
        let (_, files) = dep
            .lines()
            .next()
            .context("empty dep-info")?
            .split_once(": ")
            .context("invalid dep-info")?;
        ensure!(
            !files.is_empty() && !files.contains(['\\', '\t']),
            "unsupported dep-info"
        );
        let mut h = blake3::Hasher::new();
        let cwd = env::current_dir()?;
        let generated = dep.lines().any(|l| l.starts_with("# env-dep:OUT_DIR="));
        let out = env::var_os("OUT_DIR").map(PathBuf::from);
        let mut includes = std::collections::BTreeSet::new();
        let mut external = std::collections::BTreeSet::new();
        let mut assets = BTreeSet::new();
        if let Some(path) = &self.assets {
            inventory(path, &mut assets)?;
            ensure!(!assets.is_empty(), "empty asset directory");
        }
        for name in files.split(' ') {
            let path = Path::new(name);
            let asset = assets.remove(path);
            if asset {
                ensure!(path.canonicalize()? == path, "asset link");
                add(&mut h, b"asset");
                add(
                    &mut h,
                    path.strip_prefix(&cwd)?.as_os_str().as_encoded_bytes(),
                );
            } else if relative(path) {
                ensure!(path.canonicalize()? == cwd.join(path), "nonlocal source");
                add(&mut h, name.as_bytes());
            } else {
                let out = out.as_ref().context("nonlocal source")?;
                let rel = path.strip_prefix(out)?;
                ensure!(
                    generated
                        && out.starts_with(self.dir.join("target"))
                        && relative(rel)
                        && path.canonicalize()? == path
                        && rel.extension().is_some_and(|s| s == "rs"),
                    "unexpected generated file"
                );
                external.insert(rel.to_owned());
                add(&mut h, b"generated");
                add(&mut h, rel.as_os_str().as_encoded_bytes());
            }
            let m = path.symlink_metadata()?;
            ensure!(
                m.is_file() && m.modified()? <= self.started,
                "source changed"
            );
            let data = fs::read(path)?;
            if generated && !asset {
                // Reject arbitrary uses of OUT_DIR, including a runtime string.
                for line in std::str::from_utf8(&data)?
                    .lines()
                    .filter(|s| s.contains("OUT_DIR"))
                {
                    let file = line
                        .trim()
                        .strip_prefix("include!(concat!(env!(\"OUT_DIR\"), \"/")
                        .and_then(|s| s.strip_suffix("\"));"))
                        .context("path-sensitive OUT_DIR")?;
                    includes.insert(PathBuf::from(file));
                }
            }
            h.update(blake3::hash(&data).as_bytes());
        }
        ensure!(assets.is_empty(), "embedded asset set changed");
        ensure!(
            !generated || (!external.is_empty() && includes == external),
            "unverified generated source"
        );
        for line in dep.lines().filter(|s| s.starts_with('#')) {
            let item = line
                .strip_prefix("# env-dep:")
                .context("unsupported dependency")?;
            let (key, value) = item
                .split_once('=')
                .map_or((item, None), |(k, v)| (k, Some(v)));
            ensure!(
                !matches!(key, "CARGO_MANIFEST_DIR" | "CARGO_MANIFEST_PATH" | "PWD")
                    && env::var_os(key).as_deref() == value.map(std::ffi::OsStr::new),
                "environment changed"
            );
            if key == "OUT_DIR" {
                add(
                    &mut h,
                    out.as_ref()
                        .context("no OUT_DIR")?
                        .strip_prefix(&self.dir)?
                        .as_os_str()
                        .as_encoded_bytes(),
                );
            } else {
                ensure!(
                    !item.contains(self.dir.to_str().context("target path")?)
                        && !item.contains(cwd.to_str().context("workspace path")?),
                    "path-bound environment"
                );
                add(&mut h, item.as_bytes());
            }
        }
        Ok(h.finalize().into())
    }

    fn save(&self) -> Result<()> {
        let dep = fs::read_to_string(self.out.join(format!("{}.d", self.stem)))?;
        let inputs = self.inputs(&dep)?;
        let outputs = self
            .outputs
            .iter()
            .map(|s| {
                if !dep.contains("# env-dep:OUT_DIR=") && self.assets.is_none() {
                    return hash(&self.out.join(s));
                }
                let data = fs::read(self.out.join(s))?;
                if self.assets.is_some() {
                    ensure!(
                        memchr::memmem::find(
                            &data,
                            env::current_dir()?.as_os_str().as_encoded_bytes()
                        )
                        .is_none(),
                        "embedded workspace path"
                    );
                }
                ensure!(
                    memchr::memmem::find(&data, self.dir.as_os_str().as_encoded_bytes()).is_none(),
                    "embedded generated path"
                );
                Ok(blake3::hash(&data).into())
            })
            .collect::<Result<_>>()?;
        write(
            &self.slot.join(self.dir.file_name().unwrap()),
            &Record {
                donor: self.dir.file_name().unwrap().to_str().unwrap().to_owned(),
                depinfo: blake3::hash(dep.as_bytes()).into(),
                inputs,
                outputs,
            },
        )
    }

    fn restore(&self) -> Result<()> {
        for entry in fs::read_dir(&self.slot)? {
            let path = entry?.path();
            if !entry_type_is_gate(&path) && path.file_name() != self.dir.file_name() {
                match self.try_provider(&path) {
                    Ok(()) => return Ok(()),
                    Err(e) => self.explain("reject", &e),
                }
            }
        }
        anyhow::bail!("no matching live local library")
    }

    fn explain(&self, action: &str, error: &anyhow::Error) {
        if env::var_os("OPEN_CAS_EXPLAIN").is_some() {
            eprintln!("cargo-cas: {} {action}: {error}", self.stem);
        }
    }

    fn try_provider(&self, path: &Path) -> Result<()> {
        let rec: Record = read(path)?;
        ensure!(
            path.file_name()
                .is_some_and(|n| n == std::ffi::OsStr::new(&rec.donor))
                && rec.outputs.len() == self.outputs.len()
                && rec
                    .donor
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() || b == b'-'),
            "invalid local record"
        );
        let donor = self.dir.parent().unwrap().join(rec.donor);
        ensure!(donor != self.dir, "same target");
        let src = donor.join(self.out.strip_prefix(&self.dir)?);
        let depname = format!("{}.d", self.stem);
        let dep = fs::read_to_string(src.join(&depname))?;
        ensure!(
            *blake3::hash(dep.as_bytes()).as_bytes() == rec.depinfo,
            "donor changed"
        );
        let mut new = dep.replace(
            donor.join("target").to_str().context("source path")?,
            self.dir.join("target").to_str().context("target path")?,
        );
        if let Some(path) = &self.assets {
            let other: Work = read(&donor.join("state.json"))?;
            let old = other
                .workspace
                .join(path.strip_prefix(env::current_dir()?)?);
            // Only rewrite names under the explicitly opted-in asset root.
            new = new.replace(
                &format!("{}/", old.display()),
                &format!("{}/", path.display()),
            );
        }
        ensure!(
            new != dep
                && !new.contains(donor.to_str().context("donor")?)
                && self.inputs(&new)? == rec.inputs,
            "local inputs changed"
        );
        let stage = tempfile::tempdir_in(&self.out)?;
        for (name, expected) in self.outputs.iter().zip(rec.outputs) {
            let dest = stage.path().join(name);
            fs::copy(src.join(name), &dest)?;
            // A sealed donor may be read-only. Keep the new output private
            // and replaceable until Cargo succeeds and it is registered.
            let mode = dest.metadata()?.mode() & 0o777;
            if mode & 0o200 == 0 {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&dest, fs::Permissions::from_mode(mode | 0o200))?;
            }
            ensure!(hash(&dest)? == expected, "compiler output changed");
        }
        File::create_new(stage.path().join(&depname))?.write_all(new.as_bytes())?;
        for name in self.outputs.iter().chain([&depname]) {
            fs::rename(stage.path().join(name), self.out.join(name))?;
        }
        Ok(())
    }
}

fn entry_type_is_gate(path: &Path) -> bool {
    path.file_name()
        .is_some_and(|s| s.as_encoded_bytes().starts_with(b".flight-"))
}

pub(super) fn compile(
    dir: &Path,
    args: &[OsString],
    cmd: &mut Command,
) -> Result<Option<ExitCode>> {
    let Some(stats) = env::var_os(RUN).map(PathBuf::from) else {
        return Ok(None);
    };
    let start = Instant::now();
    cmd.env_remove(RUN)
        .env_remove(STICKY)
        .env_remove(SHARE)
        .env_remove(COALESCE)
        .env_remove(ASSETS);
    let Ok(unit) = Unit::new(args, dir, cmd) else {
        return Ok(None);
    };
    let keyed = start.elapsed();
    let sticky = env::var_os(STICKY).is_some_and(|v| v == "1");
    let mine = unit.dir.file_name().unwrap().to_str().unwrap();
    let editor = |path: &Path| -> Option<PathBuf> {
        if !sticky {
            return None;
        }
        let id = fs::read_to_string(path.join("editor")).ok()?;
        if id.is_empty() || id == mine || !id.bytes().all(|c| c.is_ascii_hexdigit() || c == b'-') {
            return None;
        }
        let tree = unit.dir.parent()?.join(id);
        tree.join("target").is_dir().then_some(tree)
    };
    let personal_dir = |path: &Path| {
        unit.out.parent().unwrap().join("incremental").join(format!(
            ".cas-{}",
            path.file_name().unwrap().to_string_lossy()
        ))
    };
    let mut yielded = false;
    // Recheck under the lock. A producer publishes only after rustc exits
    // successfully. Different source contents still have to pass inputs().
    let _flight = if env::var_os(COALESCE).is_some_and(|x| x == "1") {
        // A previous dep-info gives us the *current* hashes of all known
        // inputs. Bound the number of locks per slot. A collision only
        // serializes requests, it never bypasses restore's full validation.
        let gate_path = fs::read_to_string(unit.out.join(format!("{}.d", unit.stem)))
            .ok()
            .and_then(|dep| unit.inputs(&dep).ok())
            .map(|id| unit.slot.join(format!(".flight-{:02x}", id[0])));
        let gate = if let Some(p) = gate_path {
            File::options()
                .write(true)
                .create(true)
                .truncate(false)
                .open(p)?
        } else {
            File::open(&unit.slot)?
        };
        // Do not let a cold tree win an identical request by a few ms
        // and force the established editor to wait for a full rebuild.
        // No session lock is held during this bounded hand-off. Once both
        // sides have their own cache no preference is necessary.
        if let Some(path) = &unit.session
            && let Some(peer) = editor(path)
            && !personal_dir(path).is_dir()
            && path.join("cache").is_dir()
            && peer.join("building").is_file()
        {
            for _ in 0..20 {
                if gate.try_lock().is_err() {
                    break;
                }
                gate.unlock()?;
                yielded = true;
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
        }
        if gate.try_lock().is_err() {
            let _ = File::create(stats.join(format!("wait-{}", unit.stem)));
            gate.lock()?;
        }
        Some(gate)
    } else {
        None
    };
    let gated = start.elapsed();
    let hit = unit
        .restore()
        .inspect_err(|e| unit.explain("miss", e))
        .is_ok();
    let action = if hit { "hit" } else { "miss" };
    let _ = File::create(stats.join(format!("{action}-{}", unit.stem)));
    let lookup = start.elapsed();
    let trace = |mode: &str, compile: std::time::Duration| {
        if env::var_os("OPEN_CAS_TIMINGS").is_some() {
            let _ = fs::write(
                stats.join(format!("time-{}", unit.stem)),
                format!(
                    "session={mode} yielded={yielded} key_us={} gate_us={} lookup_us={} rustc_us={} total_us={}",
                    keyed.as_micros(),
                    (gated - keyed).as_micros(),
                    (lookup - gated).as_micros(),
                    compile.as_micros(),
                    start.elapsed().as_micros()
                ),
            );
        }
    };
    if hit {
        trace("hit", std::time::Duration::ZERO);
        return Ok(Some(ExitCode::SUCCESS));
    }
    let mut mode = "cargo";
    let session = if let Some(path) = &unit.session {
        // Stable lock directory stays in place even if a sweep drops cache/.
        let gate = File::open(path)?;
        // Use identical remapping in both paths. The private fallback keeps
        // Cargo's original -C incremental directory.
        let (name, _) = unit.stem.split_once('-').unwrap();
        cmd.env("RUSTC_BOOTSTRAP", name)
            .arg("-Zallow-features=")
            .arg("-Zremap-cwd-prefix=.");
        // A session that split under contention remains attached to this
        // worktree. Otherwise the next edit can reuse another tree's history.
        let personal = personal_dir(path);
        let dedicated = sticky && personal.is_dir();
        let acquired = !dedicated && gate.try_lock().is_ok();
        let owner = path.join("editor");
        let owned_elsewhere = acquired && editor(path).is_some();
        if !acquired || owned_elsewhere {
            let _ = File::create(stats.join(format!("private-{}", unit.stem)));
            mode = "private";
            if sticky {
                fs::create_dir_all(&personal)?;
                if fs::read_dir(&personal)?.next().is_some() {
                    mode = "private_warm";
                    let _ = File::create(stats.join(format!("warm-{}", unit.stem)));
                }
                cmd.arg("-C").arg(format!(
                    "incremental={}",
                    personal.to_str().context("private incremental")?
                ));
            }
            None
        } else {
            let cache = path.join("cache");
            // Leave the producer's cold session unclaimed until the first edit.
            if sticky && cache.is_dir() && unit.out.join(format!("{}.d", unit.stem)).is_file() {
                fs::write(&owner, mine)?;
            }
            mode = "shared";
            private(&cache)?;
            if fs::read_dir(&cache)?.next().is_some() {
                let _ = File::create(stats.join(format!("warm-{}", unit.stem)));
            }
            cmd.arg("-C").arg(format!(
                "incremental={}",
                cache.to_str().context("incremental path")?
            ));
            // A compiler can outlive its wrapper. Keep GC out of its session.
            rustix::io::fcntl_setfd(&gate, rustix::io::FdFlags::empty())?;
            let _ = gate.set_modified(SystemTime::now());
            Some(gate)
        }
    } else {
        None
    };
    let compile = Instant::now();
    let status = cmd.status()?;
    let elapsed = compile.elapsed();
    if let Some(gate) = session {
        gate.unlock()?;
    }
    if status.success()
        && let Err(e) = unit.save()
    {
        unit.explain("not cached", &e);
    }
    trace(mode, elapsed);
    Ok(Some(ExitCode::from(
        status
            .code()
            .unwrap_or_else(|| 128 + status.signal().unwrap_or(1)) as u8,
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn explicit_asset_inventory_is_complete_and_content_checked() {
        let cwd = env::current_dir().unwrap();
        let tmp = tempfile::tempdir_in(&cwd).unwrap();
        let assets = tmp.path().join("assets");
        fs::create_dir(&assets).unwrap();
        let file = assets.join("app.bin");
        fs::write(&file, [255, 0, 1]).unwrap();
        let spec = format!("demo={}", assets.strip_prefix(&cwd).unwrap().display());
        assert_eq!(asset_spec(&cwd, &spec).unwrap(), ("demo", assets.clone()));
        assert!(asset_spec(&cwd, "demo=../other").is_err());
        let mut unit = Unit {
            dir: tmp.path().into(),
            slot: tmp.path().into(),
            out: tmp.path().into(),
            stem: "demo".into(),
            outputs: vec![],
            session: None,
            started: SystemTime::now(),
            assets: Some(assets.clone()),
        };
        let dep = format!("libdemo.rlib: {}", file.display());
        let original = unit.inputs(&dep).unwrap();
        fs::write(&file, [255, 0, 2]).unwrap();
        unit.started = SystemTime::now();
        assert_ne!(unit.inputs(&dep).unwrap(), original);
        let extra = assets.join("added");
        fs::write(&extra, "additional").unwrap();
        assert!(unit.inputs(&dep).is_err());
        fs::remove_file(&extra).unwrap();
        std::os::unix::fs::symlink(&file, &extra).unwrap();
        assert!(unit.inputs(&dep).is_err());
        fs::remove_file(&extra).unwrap();
        fs::remove_file(&file).unwrap();
        assert!(unit.inputs(&dep).is_err());
    }
}
