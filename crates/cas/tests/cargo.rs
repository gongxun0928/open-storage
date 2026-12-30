//! Run through Cargo's external command discovery in a private offline workspace.
use std::{
    env, fs,
    os::linux::net::SocketAddrExt,
    os::unix::{
        fs::{PermissionsExt, symlink},
        net::{SocketAddr, UnixListener},
    },
    path::Path,
    process::{Command, Output},
};
use tempfile::TempDir;

fn project() -> TempDir {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    fs::create_dir(dir.join("src")).unwrap();
    fs::write(
        dir.join("Cargo.toml"),
        "[workspace]\n[package]\nname='tiny'\nversion='0.1.0'\nedition='2021'\n",
    )
    .unwrap();
    fs::write(dir.join("src/main.rs"), "fn main(){println!(\"initial\");}").unwrap();
    let wrapper = dir.join("compiler-wrapper");
    fs::write(
        &wrapper,
        "#!/bin/sh\necho invoked >> \"$LOG\"\nexec \"$@\"\n",
    )
    .unwrap();
    fs::set_permissions(wrapper, fs::Permissions::from_mode(0o700)).unwrap();
    root
}

fn cas(dir: &Path) -> Command {
    let bin = Path::new(env!("CARGO_BIN_EXE_cargo-cas")).parent().unwrap();
    let path = env::join_paths(
        std::iter::once(bin.to_owned()).chain(env::split_paths(&env::var_os("PATH").unwrap())),
    )
    .unwrap();
    let mut cmd = Command::new(env!("CARGO"));
    cmd.current_dir(dir)
        .arg("cas")
        .env("PATH", path)
        .env("CARGO_HOME", dir.join("home"))
        .env("CARGO_NET_OFFLINE", "true")
        .env_remove("CARGO_TARGET_DIR")
        .env_remove("CARGO_BUILD_TARGET_DIR")
        .env_remove("CARGO_BUILD_BUILD_DIR")
        .env_remove("RUSTC_WORKSPACE_WRAPPER")
        .env("RUSTC_WRAPPER", dir.join("compiler-wrapper"))
        .env("LOG", dir.join("wrapper.log"))
        .env("OPEN_CAS_STORE", dir.join("cas"));
    cmd
}

fn output(cmd: &mut Command) -> Output {
    let out = cmd.output().unwrap();
    assert!(
        out.status.success(),
        "{cmd:?} {}",
        String::from_utf8_lossy(&out.stderr)
    );
    out
}

fn run(dir: &Path, args: &[&str]) -> String {
    String::from_utf8(output(cas(dir).args(args)).stdout).unwrap()
}

fn reject(dir: &Path, args: &[&str]) -> Output {
    let out = cas(dir).args(args).output().unwrap();
    assert!(!out.status.success(), "{args:?}");
    out
}

#[test]
fn build_json_wrapper_failures_and_restore() {
    let t = project();
    let p = t.path();
    let json = run(
        p,
        &[
            "--name",
            "one",
            "build",
            "--message-format=json",
            "--release",
            "--target-dir=build path",
            "-j",
            "1",
        ],
    );
    let events: Vec<serde_json::Value> = json
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    assert_eq!(events.last().unwrap()["success"], true);
    assert!(p.join("wrapper.log").exists());
    assert!(p.join("build path/release/tiny").exists());
    fs::write(p.join("src/main.rs"), "compile_error!(\"broken\");").unwrap();
    let result = reject(p, &["--name", "bad", "build", "--target-dir", "build path"]);
    assert_eq!(result.status.code(), Some(101));
    assert!(String::from_utf8_lossy(&result.stderr).contains("broken"));
    assert!(!run(p, &["list"]).contains("bad"));
    fs::write(p.join("src/main.rs"), "fn main(){println!(\"changed\");}").unwrap();
    run(
        p,
        &[
            "--restore",
            "one",
            "--name",
            "two",
            "build",
            "--target-dir",
            "other",
            "--release",
        ],
    );
    assert_eq!(
        output(&mut Command::new(p.join("other/release/tiny"))).stdout,
        b"changed\n"
    );
    run(p, &["restore", "one", "--target-dir", "recover"]);
    assert_eq!(
        output(&mut Command::new(p.join("recover/release/tiny"))).stdout,
        b"initial\n"
    );
    reject(p, &["restore", "two", "--target-dir", "recover"]);
    reject(p, &["--name", "two", "check"]);
    run(p, &["verify"]);
}

#[test]
fn cargo_paths_metadata_and_safe_archive() {
    let t = project();
    let p = t.path();
    fs::create_dir(p.join(".cargo")).unwrap();
    fs::write(
        p.join(".cargo/config.toml"),
        "[build]\ntarget-dir='from-config'\n",
    )
    .unwrap();
    run(
        p,
        &[
            "--name",
            "configured",
            "check",
            "--manifest-path=Cargo.toml",
        ],
    );
    assert!(p.join("from-config/debug").is_dir());
    output(
        cas(p)
            .env("CARGO_TARGET_DIR", "env-output")
            .args(["--name", "env", "build"]),
    );
    assert!(p.join("env-output/debug/tiny").exists());
    run(
        p,
        &["--name", "idle", "archive", "--target-dir", "env-output"],
    );
    assert!(p.join("env-output").exists());
    run(
        p,
        &[
            "--name",
            "remove",
            "archive",
            "--target-dir",
            "env-output",
            "--remove-target",
        ],
    );
    assert!(!p.join("env-output").exists());
    run(p, &["compact", "--background"]);
    assert!(run(p, &["wait"]).contains("done compact"));
    run(p, &["delete", "env"]);
    run(p, &["gc"]);
    run(p, &["restore", "remove", "--target-dir", "env-output"]);
    assert_eq!(
        output(&mut Command::new(p.join("env-output/debug/tiny"))).stdout,
        b"initial\n"
    );
    run(p, &["verify"]);
}

#[test]
fn rejects_unsafe_paths_and_busy_targets() {
    let t = project();
    let p = t.path();
    reject(p, &["archive", "--target-dir", "src", "--remove-target"]);
    assert!(p.join("src/main.rs").exists());
    symlink("src", p.join("link")).unwrap();
    reject(p, &["archive", "--target-dir", "link", "--remove-target"]);
    reject(p, &["--store", "src/cas", "archive", "--target-dir", "src"]);
    reject(p, &["--name", "../x", "build"]);
    assert!(!p.join("target").exists());
    let target = p.canonicalize().unwrap().join("busy");
    let hash = blake3::hash(target.as_os_str().as_encoded_bytes());
    let addr = SocketAddr::from_abstract_name(format!("cargo-cas-{hash}")).unwrap();
    let _lock = UnixListener::bind_addr(&addr).unwrap();
    let err = reject(p, &["build", "--target-dir", "busy"]);
    assert!(String::from_utf8_lossy(&err.stderr).contains("cannot reserve"));
    assert!(!target.exists());
}

#[test]
fn corrupted_store_never_removes_target() {
    let t = project();
    let p = t.path();
    run(p, &["--name", "good", "build"]);
    let pack = p.join("cas/good/data.pack");
    let mut bytes = fs::read(&pack).unwrap();
    bytes[0] ^= 1;
    fs::write(pack, bytes).unwrap();
    reject(p, &["archive", "--remove-target", "--target-dir", "target"]);
    assert!(p.join("target/debug/tiny").exists());
}

#[test]
fn help_does_not_snapshot_and_runner_arguments_are_opaque() {
    let t = project();
    let p = t.path();
    run(p, &["build", "--help"]);
    assert!(!p.join("cas").exists());
    fs::write(p.join("src/main.rs"), "#[test] fn sample(){} fn main(){}").unwrap();
    let result = run(
        p,
        &[
            "test",
            "--target-dir",
            "artifacts",
            "--",
            "--exact",
            "sample",
        ],
    );
    assert!(result.contains("1 passed"));
    assert_eq!(run(p, &["list"]).lines().count(), 1);
}

// The managed I/O permit is scoped by user and filesystem, like production.
static BULK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn managed_status(dir: &Path) -> serde_json::Value {
    let rows: Vec<serde_json::Value> =
        serde_json::from_str(&run(dir, &["status", "--json"])).unwrap();
    rows.into_iter()
        .find(|r| Path::new(r["workspace"].as_str().unwrap()) == dir.canonicalize().unwrap())
        .unwrap()
}

fn managed_target(dir: &Path) -> std::path::PathBuf {
    managed_status(dir)["target"].as_str().unwrap().into()
}

#[test]
fn private_hot_path_archive_restore_and_pin() {
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let t = project();
    let p = t.path();
    fs::create_dir(p.join("target")).unwrap();
    fs::write(p.join("target/mine"), "not managed").unwrap();
    reject(p, &["auto", "build"]);
    run(p, &["enable", "--idle", "0s", "--evict"]);
    let target = managed_target(p);
    run(p, &["auto", "build"]);
    let hot = run(p, &["auto", "build", "--message-format=json"]);
    assert!(hot.contains("\"fresh\":true"));
    assert!(run(p, &["list"]).is_empty());
    run(p, &["pin"]);
    run(p, &["sweep"]);
    assert!(target.exists());
    run(p, &["unpin"]);
    assert!(run(p, &["sweep", "--dry-run"]).contains("candidate="));
    assert!(target.exists());
    run(p, &["sweep"]);
    assert!(!target.exists());
    let status = managed_status(p);
    assert_eq!(status["state"], "archived");
    let name = status["snapshot"].as_str().unwrap();
    reject(p, &["delete", name]);
    run(p, &["gc"]);
    run(
        p,
        &[
            "enable",
            "--evict",
            "--idle",
            "0",
            "--reserve-mib",
            "999999999",
        ],
    );
    let insufficient = reject(p, &["auto", "build"]);
    assert!(String::from_utf8_lossy(&insufficient.stderr).contains("insufficient disk space"));
    assert!(!target.exists());
    run(p, &["enable", "--evict", "--idle", "0"]);
    let restored = output(cas(p).args(["--jobs", "1", "auto", "build", "--message-format=json"]));
    assert!(String::from_utf8_lossy(&restored.stderr).contains("jobs=1 restore_s="));
    assert!(String::from_utf8_lossy(&restored.stdout).contains("\"fresh\":true"));
    assert_eq!(run(p, &["list"]).lines().count(), 1);
    run(p, &["sweep"]);
    assert_eq!(run(p, &["list"]).lines().count(), 1);
    fs::write(p.join("src/main.rs"), "fn main(){println!(\"new code\");}").unwrap();
    run(p, &["auto", "build"]);
    assert_eq!(
        output(&mut Command::new(target.join("debug/tiny"))).stdout,
        b"new code\n"
    );
    assert_eq!(fs::read(p.join("target/mine")).unwrap(), b"not managed");
}

#[test]
fn managed_rejects_foreign_target_and_failed_build() {
    let t = project();
    let p = t.path();
    reject(p, &["enable", "--idle", "5years"]);
    run(p, &["enable", "--idle", "0s", "--evict"]);
    reject(p, &["auto", "build", "--target-dir=src"]);
    reject(p, &["auto", "build", "--config", "build.target-dir='src'"]);
    assert!(
        !cas(p)
            .args(["auto", "build"])
            .env("CARGO_TARGET_DIR", "src")
            .output()
            .unwrap()
            .status
            .success()
    );
    let target = managed_target(p);
    symlink(p.join("src"), &target).unwrap();
    reject(p, &["auto", "build"]);
    fs::remove_file(&target).unwrap();
    run(p, &["auto", "build"]);
    fs::write(p.join("src/main.rs"), "compile_error!(\"fail\");").unwrap();
    assert_eq!(reject(p, &["auto", "build"]).status.code(), Some(101));
    run(p, &["sweep"]);
    assert!(target.join("debug/tiny").exists());
    assert!(run(p, &["list"]).is_empty());
}

#[test]
fn exclusive_lease_interrupted_rename_and_corruption() {
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let t = project();
    let p = t.path();
    run(p, &["enable", "--evict", "--idle", "0s"]);
    run(p, &["auto", "build"]);
    let target = managed_target(p);
    let dir = target.parent().unwrap();
    let lease = fs::File::open(dir).unwrap();
    lease.lock().unwrap();
    assert!(run(p, &["sweep"]).contains("busy="));
    assert!(target.exists());
    lease.unlock().unwrap();
    fs::rename(&target, dir.join("retiring")).unwrap();
    run(p, &["auto", "build"]);
    assert!(target.join("debug/tiny").exists());
    run(p, &["sweep"]);
    let state = managed_status(p);
    let name = state["snapshot"].as_str().unwrap();
    let pack = p.join("cas").join(name).join("data.pack");
    let mut bytes = fs::read(&pack).unwrap();
    bytes[0] ^= 1;
    fs::write(pack, bytes).unwrap();
    reject(p, &["auto", "build"]);
    assert!(!target.exists());
    assert_eq!(managed_status(p)["snapshot"], name);
}

#[test]
fn stable_linker_is_content_addressed_and_repository_scoped() {
    let t = project();
    let p = t.path();
    let link = p.join("link");
    fs::write(
        &link,
        "#!/bin/sh\necho \"$0\" >> \"$LOG.link\"\nexec cc \"$@\"\n",
    )
    .unwrap();
    fs::set_permissions(&link, fs::Permissions::from_mode(0o700)).unwrap();
    run(p, &["enable", "--linker", "link", "--idle", "0s"]);
    run(p, &["auto", "build"]);
    let path = fs::read_to_string(p.join("wrapper.log.link")).unwrap();
    assert!(path.contains(".cas.managed/linkers/"));
    assert_eq!(
        fs::read(path.lines().next().unwrap()).unwrap(),
        fs::read(&link).unwrap()
    );
    fs::write(&link, "#!/bin/sh\nexec cc \"$@\"\n").unwrap();
    run(p, &["auto", "build"]);
    assert_eq!(
        fs::read_dir(p.join(".cas.managed/linkers"))
            .unwrap()
            .count(),
        2
    );
    run(p, &["sweep"]);
    assert!(managed_target(p).exists()); // enable without --evict
}

#[test]
fn background_sweep_and_two_concurrent_restores() {
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let a = project();
    let b = project();
    let shared = a.path().join("cas");
    run(a.path(), &["enable", "--evict", "--idle", "0s"]);
    run(a.path(), &["auto", "build"]);
    let target = managed_target(a.path());
    let tick = a.path().join(".cas.managed/last-sweep");
    fs::remove_file(tick).unwrap();
    output(
        cas(b.path())
            .env("OPEN_CAS_STORE", &shared)
            .args(["enable", "--evict"]),
    );
    output(
        cas(b.path())
            .env("OPEN_CAS_STORE", &shared)
            .args(["auto", "build"]),
    );
    for _ in 0..200 {
        if !target.exists() && !target.parent().unwrap().join("retiring").exists() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    assert!(!target.exists());
    let results: Vec<_> = (0..2)
        .map(|_| {
            cas(a.path())
                .args(["auto", "build", "--message-format=json"])
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    let mut restores = 0;
    for child in results {
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(String::from_utf8_lossy(&out.stdout).contains("\"fresh\":true"));
        restores += String::from_utf8_lossy(&out.stderr)
            .matches("restore_s=")
            .count();
    }
    assert_eq!(restores, 1);
}

#[test]
fn auto_lease_survives_parent_exit_and_prevents_partial_eviction() {
    use std::time::Duration;
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let t = project();
    let p = t.path();
    run(p, &["enable", "--idle", "0", "--evict"]);
    let target = managed_target(p);
    let stub = p.join("stub");
    fs::write(
        &stub,
        "#!/bin/sh\ntouch started\nwhile test ! -e proceed; do sleep 0.03; done\ntouch finished\n",
    )
    .unwrap();
    fs::set_permissions(&stub, fs::Permissions::from_mode(0o700)).unwrap();
    let mut wrapper = Command::new(env!("CARGO_BIN_EXE_cargo-cas"))
        .current_dir(p)
        .env("CARGO", &stub)
        .env("OPEN_CAS_STORE", p.join("cas"))
        .env_remove("CARGO_TARGET_DIR")
        .env_remove("CARGO_BUILD_TARGET_DIR")
        .env_remove("CARGO_BUILD_BUILD_DIR")
        .args(["auto", "build"])
        .spawn()
        .unwrap();
    for _ in 0..200 {
        if p.join("started").exists() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(p.join("started").exists());
    wrapper.kill().unwrap();
    wrapper.wait().unwrap();
    let busy = run(p, &["sweep"]);
    fs::write(p.join("proceed"), b"").unwrap();
    assert!(busy.contains("busy="), "{busy}");
    run(p, &["auto", "build"]);
    assert!(p.join("finished").exists());
    assert!(target.join("debug/tiny").exists());
}

#[test]
fn busy_device_defers_background_io_and_allows_hot_builds() {
    use std::os::unix::fs::MetadataExt;
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let temp = project();
    let p = temp.path();
    run(p, &["enable", "--evict", "--idle", "0"]);
    run(p, &["auto", "build"]);
    let target = managed_target(p);
    let meta = target.metadata().unwrap();
    let lock_name = format!("cargo-cas-io-{}-{}", meta.uid(), meta.dev());
    let addr = SocketAddr::from_abstract_name(lock_name).unwrap();
    let busy = UnixListener::bind_addr(&addr).unwrap();
    assert!(run(p, &["sweep"]).contains("disk_busy="));
    assert!(target.exists());
    run(p, &["auto", "check"]);
    drop(busy);
    run(p, &["sweep"]);
    assert!(!target.exists());
}

#[test]
fn new_target_at_managed_path_is_never_deleted() {
    let temp = project();
    let p = temp.path();
    run(p, &["enable", "--evict", "--idle", "0"]);
    run(p, &["auto", "build"]);
    let target = managed_target(p);
    fs::rename(&target, p.join("kept")).unwrap();
    fs::create_dir(&target).unwrap();
    fs::write(target.join("important"), "mine").unwrap();
    reject(p, &["sweep"]);
    reject(p, &["auto", "build"]);
    assert_eq!(
        fs::read_to_string(target.join("important")).unwrap(),
        "mine"
    );
}

// Use Cargo's directory source to exercise actual registry package IDs without
// depending on the user's registry cache or contacting a server.
fn linked_projects(shared_source: bool) -> (TempDir, TempDir) {
    let t = project();
    let p = t.path();
    fs::create_dir(p.join(".cargo")).unwrap();
    let source = if shared_source {
        p.join("vendor")
    } else {
        "vendor".into()
    };
    fs::write(
        p.join(".cargo/config.toml"),
        format!("[source.crates-io]\nreplace-with='local'\n[source.local]\ndirectory={source:?}\n"),
    )
    .unwrap();
    let dep = p.join("vendor/fixture-1.0.0");
    fs::create_dir_all(dep.join("src")).unwrap();
    fs::write(
        dep.join(".cargo-checksum.json"),
        r#"{"files":{},"package":null}"#,
    )
    .unwrap();
    fs::write(
        dep.join("Cargo.toml"),
        "[package]\nname='fixture'\nversion='1.0.0'\nedition='2021'\n",
    )
    .unwrap();
    fs::write(dep.join("src/lib.rs"), "pub fn num() -> i32 { 1 }").unwrap();
    fs::write(dep.join("build.rs"), "fn main() {}").unwrap();
    let manifest = p.join("Cargo.toml");
    fs::write(
        &manifest,
        fs::read_to_string(&manifest).unwrap() + "[dependencies]\nfixture='1'\n",
    )
    .unwrap();
    output(
        Command::new(env!("CARGO"))
            .current_dir(p)
            .env("CARGO_HOME", p.join("home"))
            .args(["generate-lockfile", "--offline"]),
    );
    let git = |args: &[&str]| {
        output(
            Command::new("git")
                .current_dir(p)
                .args([
                    "-c",
                    "user.name=Fixture",
                    "-c",
                    "user.email=fixture@example.invalid",
                    "-c",
                    "core.hooksPath=/dev/null",
                ])
                .args(args),
        );
    };
    git(&["init", "-b", "main"]);
    git(&["add", "Cargo.toml", "Cargo.lock", "src", ".cargo", "vendor"]);
    git(&["commit", "--no-gpg-sign", "-m", "fixture"]);
    // A nested worktree would inherit the parent's .cargo/config.toml too.
    let second = tempfile::tempdir().unwrap();
    git(&[
        "worktree",
        "add",
        "--detach",
        second.path().to_str().unwrap(),
        "HEAD",
    ]);
    (t, second)
}

#[test]
fn registry_seed_reuses_only_external_artifacts_and_preserves_cargo_output() {
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let (t, second) = linked_projects(true);
    let p = t.path();
    let other = second.path();
    fs::write(
        other.join("src/main.rs"),
        r#"fn main() { println!("second {}",fixture::num()); }"#,
    )
    .unwrap();
    run(p, &["enable", "--share-deps"]);
    assert_eq!(managed_status(p)["share_deps"], true);
    let saved = output(cas(p).args(["auto", "build", "--locked"]));
    assert!(saved.stdout.is_empty());
    assert!(String::from_utf8_lossy(&saved.stderr).contains("deps_saved="));
    let target = managed_target(p);
    fs::remove_dir_all(&target).unwrap();
    let result = output(
        cas(p)
            .current_dir(other)
            .args(["auto", "build", "--message-format=json"]),
    );
    assert!(String::from_utf8_lossy(&result.stderr).contains("deps_restored="));
    let mut registry = 0;
    let mut local = 0;
    for line in String::from_utf8(result.stdout).unwrap().lines() {
        let msg: serde_json::Value = serde_json::from_str(line).unwrap();
        if msg["reason"] != "compiler-artifact" {
            continue;
        }
        if msg["package_id"].as_str().unwrap().starts_with("registry+") {
            registry += 1;
            assert_eq!(
                msg["fresh"],
                true,
                "{msg} {}",
                String::from_utf8_lossy(&result.stderr)
            );
        } else {
            local += 1;
            assert_eq!(msg["fresh"], false);
            assert_eq!(
                output(&mut Command::new(msg["executable"].as_str().unwrap())).stdout,
                b"second 1\n"
            );
        }
    }
    assert_eq!((registry, local), (2, 1));
    let list = run(p, &["list"]);
    let name = list
        .split_whitespace()
        .next()
        .unwrap()
        .strip_prefix("snapshot=")
        .unwrap();
    run(p, &["restore", name, "--target-dir", "inspect"]);
    assert!(!p.join("inspect/debug/tiny").exists());
    assert!(!p.join("inspect/debug/incremental").exists());
    for file in fs::read_dir(p.join("inspect/debug/.fingerprint")).unwrap() {
        assert!(
            file.unwrap()
                .file_name()
                .to_str()
                .unwrap()
                .starts_with("fixture-")
        );
    }
    let hot = output(cas(p).current_dir(other).args(["auto", "build"]));
    assert!(!String::from_utf8_lossy(&hot.stderr).contains("deps_"));
}

#[test]
fn failed_build_does_not_publish_and_corrupt_seed_falls_back_to_cargo() {
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let (t, second) = linked_projects(true);
    let p = t.path();
    run(p, &["enable", "--share-deps"]);
    fs::write(p.join("src/main.rs"), "bad!").unwrap();
    let failed = reject(p, &["auto", "build"]);
    assert!(String::from_utf8_lossy(&failed.stderr).contains("error"));
    assert!(run(p, &["list"]).is_empty());
    fs::write(p.join("src/main.rs"), "fn main() {}").unwrap();
    let saved = run(p, &["auto", "build", "--message-format=json"]);
    assert!(saved.contains("build-finished"));
    let list = run(p, &["list"]);
    let name = list
        .split_whitespace()
        .next()
        .unwrap()
        .strip_prefix("snapshot=")
        .unwrap();
    let pack = p.join("cas").join(name).join("data.pack");
    let mut bytes = fs::read(&pack).unwrap();
    bytes[0] ^= 1;
    fs::write(&pack, bytes).unwrap();
    let fallback =
        output(
            cas(p)
                .current_dir(second.path())
                .args(["auto", "build", "--message-format=json"]),
        );
    assert!(String::from_utf8_lossy(&fallback.stderr).contains("skipping dependency cache"));
    assert!(!String::from_utf8_lossy(&fallback.stdout).contains("\"fresh\":true"));
}

#[test]
fn dependency_snapshot_key_respects_compiler_flags() {
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let (t, second) = linked_projects(true);
    let p = t.path();
    run(p, &["enable", "--share-deps"]);
    run(p, &["auto", "build", "--message-format=short"]);
    assert!(run(p, &["list"]).is_empty());
    run(p, &["auto", "build"]);
    let other = output(
        cas(p)
            .current_dir(second.path())
            .env("RUSTFLAGS", "--cfg alternative")
            .args(["auto", "build", "--message-format", "json"]),
    );
    assert!(String::from_utf8_lossy(&other.stderr).contains("deps_saved="));
    assert!(!String::from_utf8_lossy(&other.stdout).contains("\"fresh\":true"));
    assert_eq!(run(p, &["list"]).lines().count(), 2);
}

#[test]
fn check_can_publish_after_cargo_generates_a_lockfile() {
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let (t, second) = linked_projects(true);
    let p = t.path();
    fs::remove_file(p.join("Cargo.lock")).unwrap();
    run(p, &["enable", "--share-deps"]);
    run(p, &["auto", "check"]);
    assert!(run(p, &["list"]).is_empty());
    assert!(p.join("Cargo.lock").is_file());
    run(p, &["auto", "check", "-j", "1"]);
    let other = output(cas(p).current_dir(second.path()).args([
        "auto",
        "check",
        "--jobs=2",
        "--message-format=json",
    ]));
    assert!(String::from_utf8_lossy(&other.stderr).contains("deps_restored="));
    assert!(String::from_utf8_lossy(&other.stdout).contains("\"fresh\":true"));
}

#[test]
fn cargo_can_reject_relocated_vendor_sources_after_seeding() {
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let (t, second) = linked_projects(false);
    let p = t.path();
    run(p, &["enable", "--share-deps"]);
    run(p, &["auto", "build"]);
    fs::write(
        second.path().join("vendor/fixture-1.0.0/src/lib.rs"),
        "pub fn num() -> i32 { 42 }",
    )
    .unwrap();
    fs::write(
        second.path().join("src/main.rs"),
        "fn main() { assert_eq!(fixture::num(), 42); }",
    )
    .unwrap();
    let r =
        output(
            cas(p)
                .current_dir(second.path())
                .args(["auto", "build", "--message-format=json"]),
        );
    assert!(String::from_utf8_lossy(&r.stderr).contains("deps_restored="));
    assert!(!String::from_utf8_lossy(&r.stdout).contains("\"fresh\":true"));
    let messages = String::from_utf8(r.stdout).unwrap();
    let binary = messages
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .find(|m| m["executable"].is_string())
        .unwrap();
    output(&mut Command::new(binary["executable"].as_str().unwrap()));
}

fn peer_target(p: &Path, peer: &Path) -> std::path::PathBuf {
    let rows: Vec<serde_json::Value> =
        serde_json::from_str(&run(p, &["status", "--json"])).unwrap();
    rows.iter()
        .find(|r| Path::new(r["workspace"].as_str().unwrap()) == peer.canonicalize().unwrap())
        .unwrap()["target"]
        .as_str()
        .unwrap()
        .into()
}

fn registry_library(target: &Path) -> std::path::PathBuf {
    fs::read_dir(target.join("debug/deps"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| {
            p.extension().is_some_and(|x| x == "rlib")
                && p.file_name()
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .starts_with("libfixture-")
        })
        .unwrap()
        .strip_prefix(target)
        .unwrap()
        .to_owned()
}

#[test]
fn active_registry_links_detach_for_rebuild_and_chain_wrapper() {
    use std::os::unix::fs::MetadataExt;
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let (t, second) = linked_projects(true);
    let (p, peer) = (t.path(), second.path());
    run(p, &["enable", "--share-active"]);
    assert_eq!(managed_status(p)["share_active"], true);
    assert_eq!(managed_status(p)["share_deps"], true);
    let first = output(cas(p).args(["auto", "build"]));
    assert!(String::from_utf8_lossy(&first.stderr).contains("active_published=2"));
    let log = p.join("wrapper.log");
    let len = log.metadata().unwrap().len();
    fs::write(
        peer.join("src/main.rs"),
        r#"fn main(){println!("{}",fixture::num());}"#,
    )
    .unwrap();
    let next = output(cas(p).current_dir(peer).args(["auto", "build"]));
    assert!(String::from_utf8_lossy(&next.stderr).contains("active_linked=2"));
    assert!(log.metadata().unwrap().len() > len);
    let (a, b) = (managed_target(p), peer_target(p, peer));
    assert_eq!(
        output(&mut Command::new(b.join("debug/tiny"))).stdout,
        b"1\n"
    );
    let lib = registry_library(&a);
    let meta = lib.with_extension("rmeta");
    let suffix = lib
        .file_stem()
        .unwrap()
        .to_str()
        .unwrap()
        .rsplit_once('-')
        .unwrap()
        .1;
    let fingerprint = format!("debug/.fingerprint/fixture-{suffix}/lib-fixture");
    assert_ne!(
        a.join(&fingerprint).metadata().unwrap().ino(),
        b.join(&fingerprint).metadata().unwrap().ino()
    );
    let before = [&lib, &meta].map(|r| {
        let m = a.join(r).metadata().unwrap();
        assert_eq!(m.nlink(), 3);
        assert_eq!(m.mode() & 0o222, 0);
        assert_eq!(m.ino(), b.join(r).metadata().unwrap().ino());
        (m.ino(), m.modified().unwrap(), fs::read(a.join(r)).unwrap())
    });
    fs::remove_file(b.join(fingerprint)).unwrap();
    output(cas(p).current_dir(peer).args(["auto", "build"]));
    for (r, (ino, modified, content)) in [&lib, &meta].into_iter().zip(before) {
        let m = a.join(r).metadata().unwrap();
        assert_eq!(
            (m.ino(), m.modified().unwrap(), fs::read(a.join(r)).unwrap()),
            (ino, modified, content)
        );
        assert_eq!(m.nlink(), 2);
        assert_ne!(ino, b.join(r).metadata().unwrap().ino());
    }
}

#[test]
fn active_archive_relinks_then_opt_out_copies_and_gc_reclaims() {
    use std::os::unix::fs::MetadataExt;
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let (t, second) = linked_projects(true);
    let (p, peer) = (t.path(), second.path());
    run(p, &["enable", "--share-deps"]);
    run(p, &["auto", "build"]);
    run(p, &["enable", "--share-active"]);
    let adopted = output(cas(p).args(["auto", "build"]));
    assert!(String::from_utf8_lossy(&adopted.stderr).contains("active_published=2"));
    output(cas(p).current_dir(peer).args(["auto", "build"]));
    output(cas(p).current_dir(peer).arg("pin"));
    let (a, b) = (managed_target(p), peer_target(p, peer));
    let lib = registry_library(&a);
    let shared = b.join(&lib).metadata().unwrap().ino();
    run(p, &["enable", "--share-active", "--evict", "--idle", "0s"]);
    assert!(run(p, &["sweep"]).contains("archived="));
    assert!(!a.exists());
    run(p, &["enable", "--share-active"]);
    let reopen = output(cas(p).args(["auto", "build"]));
    assert!(String::from_utf8_lossy(&reopen.stderr).contains("active_linked=2"));
    assert_eq!(a.join(&lib).metadata().unwrap().ino(), shared);
    run(p, &["enable", "--share-deps"]);
    run(p, &["auto", "build"]);
    let m = a.join(&lib).metadata().unwrap();
    assert_ne!(m.ino(), shared);
    assert_ne!(m.mode() & 0o200, 0);
    assert_eq!(b.join(&lib).metadata().unwrap().ino(), shared);
    assert_eq!(b.join(&lib).metadata().unwrap().nlink(), 2);
    output(cas(p).current_dir(peer).args(["auto", "build"]));
    let result = output(cas(p).arg("gc"));
    assert!(String::from_utf8_lossy(&result.stderr).contains("active_pruned=2"));
    assert_eq!(a.join(&lib).metadata().unwrap().nlink(), 1);
    assert_eq!(b.join(&lib).metadata().unwrap().nlink(), 1);
}

#[test]
fn active_corrupt_pool_object_with_matching_metadata_falls_back_to_pack() {
    use std::os::unix::fs::MetadataExt;
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let (t, second) = linked_projects(true);
    let (p, peer) = (t.path(), second.path());
    run(p, &["enable", "--share-active"]);
    run(p, &["auto", "build"]);
    let a = managed_target(p);
    let lib = registry_library(&a);
    let original = fs::read(a.join(&lib)).unwrap();
    let m = a.join(&lib).metadata().unwrap();
    let pool = fs::read_dir(p.join(".cas.managed/active"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let path = fs::read_dir(&pool)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|path| path.metadata().unwrap().ino() == m.ino())
        .unwrap();
    fs::remove_file(&path).unwrap();
    fs::write(&path, vec![0; original.len()]).unwrap();
    let f = fs::File::open(path).unwrap();
    f.set_modified(m.modified().unwrap()).unwrap();
    f.set_permissions(m.permissions()).unwrap();
    let result = output(cas(p).current_dir(peer).args(["auto", "build"]));
    assert!(String::from_utf8_lossy(&result.stderr).contains("active_linked=1"));
    let b = peer_target(p, peer);
    assert_eq!(fs::read(b.join(&lib)).unwrap(), original);
    assert_eq!(b.join(&lib).metadata().unwrap().nlink(), 1);
    assert_ne!(b.join(&lib).metadata().unwrap().mode() & 0o200, 0);
}

#[test]
fn active_check_chains_config_and_recovers_after_failed_compiler() {
    use std::os::unix::fs::MetadataExt;
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let (t, second) = linked_projects(true);
    let (p, peer) = (t.path(), second.path());
    let wrapper = p.join("compiler-wrapper");
    for ws in [p, peer] {
        let config = ws.join(".cargo/config.toml");
        fs::write(
            &config,
            fs::read_to_string(&config).unwrap() + &format!("[build]\nrustc-wrapper={wrapper:?}\n"),
        )
        .unwrap();
    }
    let check = |ws: &Path| {
        let mut cmd = cas(p);
        cmd.current_dir(ws)
            .env_remove("RUSTC_WRAPPER")
            .env_remove("CARGO_BUILD_RUSTC_WRAPPER")
            .args(["auto", "check", "--locked"]);
        cmd
    };
    run(p, &["enable", "--share-active"]);
    output(&mut check(p));
    let next = output(&mut check(peer));
    assert!(String::from_utf8_lossy(&next.stderr).contains("active_linked=1"));
    let (a, b) = (managed_target(p), peer_target(p, peer));
    let meta = fs::read_dir(b.join("debug/deps"))
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .find(|name| name.to_string_lossy().starts_with("libfixture-"))
        .unwrap();
    let meta = Path::new("debug/deps").join(meta);
    let suffix = meta
        .file_stem()
        .unwrap()
        .to_str()
        .unwrap()
        .rsplit_once('-')
        .unwrap()
        .1;
    assert_eq!(a.join(&meta).metadata().unwrap().nlink(), 3);
    fs::remove_file(b.join(format!("debug/.fingerprint/fixture-{suffix}/lib-fixture"))).unwrap();
    let original = fs::read(&wrapper).unwrap();
    fs::write(&wrapper, "#!/bin/sh\ncase \" $* \" in *' --crate-name fixture '*) echo interrupted >&2; exit 2;; esac\nexec \"$@\"\n").unwrap();
    let failed = check(peer).output().unwrap();
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("interrupted"));
    assert!(!b.join(&meta).exists());
    assert_eq!(a.join(&meta).metadata().unwrap().nlink(), 2);
    fs::write(&wrapper, original).unwrap();
    output(&mut check(peer));
    assert_eq!(b.join(&meta).metadata().unwrap().nlink(), 1);
    assert_eq!(a.join(&meta).metadata().unwrap().nlink(), 2);
}

#[test]
fn active_last_archive_repopulates_pool_and_preserves_unknown_files() {
    use std::os::unix::fs::MetadataExt;
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let (t, _second) = linked_projects(true);
    let p = t.path();
    run(p, &["enable", "--share-active"]);
    run(p, &["auto", "build"]);
    let a = managed_target(p);
    let lib = registry_library(&a);
    let pool = fs::read_dir(p.join(".cas.managed/active"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let unrelated = pool.join("unrelated");
    fs::write(&unrelated, b"keep").unwrap();
    run(p, &["enable", "--share-active", "--evict", "--idle", "0s"]);
    assert!(run(p, &["sweep"]).contains("archived="));
    assert_eq!(fs::read_dir(&pool).unwrap().count(), 1);
    assert_eq!(fs::read(&unrelated).unwrap(), b"keep");
    run(p, &["enable", "--share-active"]);
    let reopen = output(cas(p).args(["auto", "build"]));
    assert!(String::from_utf8_lossy(&reopen.stderr).contains("active_promoted=2"));
    assert_eq!(a.join(&lib).metadata().unwrap().nlink(), 2);
    assert_eq!(a.join(&lib).metadata().unwrap().mode() & 0o222, 0);
}

fn workspace_library(p: &Path, peer: &Path, source: &str) {
    for root in [p, peer] {
        let dir = root.join("helper");
        fs::create_dir_all(dir.join("src")).unwrap();
        fs::write(dir.join("src/lib.rs"), source).unwrap();
        fs::write(
            dir.join("Cargo.toml"),
            "[package]\nname='helper'\nversion='0.1.0'\nedition='2021'\n",
        )
        .unwrap();
        let manifest = root.join("Cargo.toml");
        fs::write(
            &manifest,
            fs::read_to_string(&manifest).unwrap() + "helper={path='helper'}\n",
        )
        .unwrap();
        fs::write(
            root.join("src/main.rs"),
            r#"fn main(){println!("{}", helper::answer());}"#,
        )
        .unwrap();
        output(
            Command::new(env!("CARGO"))
                .current_dir(root)
                .env("CARGO_HOME", p.join("home"))
                .args(["generate-lockfile", "--offline"]),
        );
    }
}

#[test]
fn background_publication_workspace_hit_and_independent_edit() {
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let (first, second) = linked_projects(true);
    let (p, other) = (first.path(), second.path());
    workspace_library(p, other, "pub fn answer()->usize{42}");
    run(
        p,
        &[
            "enable",
            "--share-local",
            "--background-deps",
            "--rededup",
            "--trim-rocksdb",
        ],
    );
    let initial = output(cas(p).args(["auto", "build"]));
    assert!(String::from_utf8_lossy(&initial.stderr).contains("deps_background="));
    let built = output(
        cas(p)
            .current_dir(other)
            .args(["auto", "build", "--message-format=json"]),
    );
    let log = String::from_utf8_lossy(&built.stderr);
    assert!(
        log.contains("active_linked=2") && log.contains("local_hits=1"),
        "{log}"
    );
    run(p, &["wait-deps"]);
    assert_eq!(managed_status(p)["deps_pending"], false);
    let a = managed_target(p);
    let b = peer_target(p, other);
    let binary = |target: &Path| output(&mut Command::new(target.join("debug/tiny"))).stdout;
    assert_eq!(binary(&b), b"42\n");
    let hot = output(
        cas(p)
            .current_dir(other)
            .args(["auto", "build", "--message-format=json"]),
    );
    assert!(!String::from_utf8_lossy(&hot.stdout).contains("\"fresh\":false"));
    fs::write(
        other.join("helper/src/lib.rs"),
        "pub fn answer()->usize{43}",
    )
    .unwrap();
    output(cas(p).current_dir(other).args(["auto", "build"]));
    assert_eq!(binary(&b), b"43\n");
    assert_eq!(binary(&a), b"42\n");
}

#[test]
fn local_reuse_rejects_backdated_source_changes_and_path_dependent_code() {
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    for path_sensitive in [false, true] {
        let (first, second) = linked_projects(true);
        let (p, other) = (first.path(), second.path());
        let source = if path_sensitive {
            r#"pub fn answer()->&'static str{env!("CARGO_MANIFEST_DIR")}"#
        } else {
            "pub fn answer()->usize{40}"
        };
        workspace_library(p, other, source);
        run(p, &["enable", "--share-local"]);
        run(p, &["auto", "build"]);
        if !path_sensitive {
            let f = other.join("helper/src/lib.rs");
            fs::write(&f, "pub fn answer()->usize{41}").unwrap();
            fs::File::open(f)
                .unwrap()
                .set_modified(std::time::SystemTime::UNIX_EPOCH)
                .unwrap();
        }
        let built = output(cas(p).current_dir(other).args(["auto", "build"]));
        assert!(String::from_utf8_lossy(&built.stderr).contains("local_hits=0"));
        let b = peer_target(p, other);
        let expected = if path_sensitive {
            format!("{}\n", other.join("helper").display())
        } else {
            "41\n".to_owned()
        };
        assert_eq!(
            output(&mut Command::new(b.join("debug/tiny"))).stdout,
            expected.as_bytes()
        );
    }
}

#[test]
fn rebuilt_identical_registry_output_relinks_without_a_rebuild_loop() {
    use std::os::unix::fs::MetadataExt;
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let (first, second) = linked_projects(true);
    let (p, other) = (first.path(), second.path());
    run(p, &["enable", "--rededup"]);
    run(p, &["auto", "build"]);
    output(cas(p).current_dir(other).args(["auto", "build"]));
    let (a, b) = (managed_target(p), peer_target(p, other));
    let lib = registry_library(&a);
    let old = a.join(&lib).metadata().unwrap();
    let suffix = lib
        .file_stem()
        .unwrap()
        .to_str()
        .unwrap()
        .rsplit_once('-')
        .unwrap()
        .1;
    fs::remove_file(b.join(format!("debug/.fingerprint/fixture-{suffix}/lib-fixture"))).unwrap();
    let built = output(cas(p).current_dir(other).args(["auto", "build"]));
    let log = String::from_utf8_lossy(&built.stderr);
    assert!(log.contains("active_relinked=2"), "{log}");
    assert_eq!(b.join(&lib).metadata().unwrap().ino(), old.ino());
    assert_eq!(
        a.join(&lib).metadata().unwrap().modified().unwrap(),
        old.modified().unwrap()
    );
    let hot = output(
        cas(p)
            .current_dir(other)
            .args(["auto", "build", "--message-format=json"]),
    );
    assert!(!String::from_utf8_lossy(&hot.stdout).contains("\"fresh\":false"));
}

#[test]
fn generated_workspace_library_requires_current_build_script_output() {
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let (first, second) = linked_projects(true);
    let (p, other) = (first.path(), second.path());
    workspace_library(
        p,
        other,
        r#"include!(concat!(env!("OUT_DIR"), "/generated.rs"));"#,
    );
    for ws in [p, other] {
        fs::write(ws.join("helper/build.rs"),r#"
            fn main(){
                println!("cargo:rerun-if-env-changed=TEST_GENERATED");
                let path=std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap()).join("generated.rs");
                std::fs::write(path,format!("pub fn answer()->usize {{{}}}",std::env::var("TEST_GENERATED").unwrap())).unwrap();
            }
        "#).unwrap();
    }
    run(p, &["enable", "--share-local"]);
    let build = |root: &Path, value: &str| {
        output(
            cas(p)
                .current_dir(root)
                .env("TEST_GENERATED", value)
                .args(["auto", "build"]),
        )
    };
    build(p, "100");
    let built = build(other, "100");
    let log = String::from_utf8_lossy(&built.stderr);
    assert!(log.contains("local_hits=1"), "{log}");
    let b = peer_target(p, other);
    let d = fs::read_dir(b.join("debug/deps"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|f| {
            f.extension().is_some_and(|x| x == "d")
                && f.file_stem()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("helper-")
        })
        .unwrap();
    let dep = fs::read_to_string(d).unwrap();
    assert!(
        dep.contains(b.to_str().unwrap()) && !dep.contains(managed_target(p).to_str().unwrap())
    );
    let changed = build(other, "200");
    assert!(String::from_utf8_lossy(&changed.stderr).contains("local_hits=0"));
    assert_eq!(
        output(&mut Command::new(b.join("debug/tiny"))).stdout,
        b"200\n"
    );
}

#[test]
fn workspace_library_rejects_damaged_donor_and_tracked_env_changes() {
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    for damage in [false, true] {
        let (first, second) = linked_projects(true);
        let (p, other) = (first.path(), second.path());
        workspace_library(
            p,
            other,
            r#"pub fn answer()->&'static str{env!("CAS_TEST_INPUT")}"#,
        );
        run(p, &["enable", "--share-local"]);
        output(
            cas(p)
                .env("CAS_TEST_INPUT", "alpha")
                .args(["auto", "build"]),
        );
        if damage {
            let lib = fs::read_dir(managed_target(p).join("debug/deps"))
                .unwrap()
                .map(|e| e.unwrap().path())
                .find(|f| {
                    f.extension().is_some_and(|e| e == "rlib")
                        && f.file_name()
                            .unwrap()
                            .to_string_lossy()
                            .starts_with("libhelper-")
                })
                .unwrap();
            fs::write(lib, b"truncated").unwrap();
        }
        let value = if damage { "alpha" } else { "beta" };
        let built = output(
            cas(p)
                .current_dir(other)
                .env("CAS_TEST_INPUT", value)
                .args(["auto", "build"]),
        );
        assert!(String::from_utf8_lossy(&built.stderr).contains("local_hits=0"));
        assert_eq!(
            output(&mut Command::new(peer_target(p, other).join("debug/tiny"))).stdout,
            format!("{value}\n").as_bytes()
        );
    }
}

#[test]
fn simultaneous_worktrees_share_one_registry_build_and_one_local_compile() {
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let (a, b) = linked_projects(true);
    let (p, peer) = (a.path(), b.path());
    workspace_library(p, peer, "pub fn answer()->usize{1}");
    fs::write(
        p.join("compiler-wrapper"),
        r#"#!/bin/sh
case " $* " in
  *" --crate-name helper "*) echo "helper $*" >> "$LOG"; sleep 0.25 ;;
  *" --crate-name fixture "*) echo fixture >> "$LOG" ;;
esac
exec "$@"
"#,
    )
    .unwrap();
    run(
        p,
        &[
            "enable",
            "--coalesce",
            "--background-deps",
            "--share-incremental",
        ],
    );
    let build = || {
        let children = [p, peer].map(|root| {
            cas(p)
                .current_dir(root)
                .args(["auto", "build"])
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap()
        });
        children
            .map(|c| {
                let out = c.wait_with_output().unwrap();
                let log = String::from_utf8(out.stderr).unwrap();
                assert!(out.status.success(), "{log}");
                log
            })
            .join("\n")
    };
    let first = build();
    assert_eq!(first.matches("deps_restored=").count(), 1, "{first}");
    assert_eq!(first.matches("local_hits=1").count(), 1, "{first}");
    let calls = || fs::read_to_string(p.join("wrapper.log")).unwrap();
    assert_eq!(calls().lines().filter(|l| *l == "fixture").count(), 1);
    assert_eq!(
        calls().lines().filter(|l| l.starts_with("helper ")).count(),
        1
    );
    assert!(calls().contains("-Zremap-cwd-prefix=."));
    let replace = |root: &Path, n: u8| {
        fs::write(
            root.join("helper/src/lib.rs"),
            format!("pub fn answer()->usize{{{n}}}"),
        )
        .unwrap();
    };
    replace(p, 2);
    replace(peer, 2);
    let second = build();
    assert!(second.contains("incremental_warm=1"), "{second}");
    assert_eq!(second.matches("local_hits=1").count(), 1, "{second}");
    assert_eq!(
        calls().lines().filter(|l| l.starts_with("helper ")).count(),
        2
    );
    let binary = |t: &Path| output(&mut Command::new(t.join("debug/tiny"))).stdout;
    assert_eq!(binary(&managed_target(p)), b"2\n");
    assert_eq!(binary(&peer_target(p, peer)), b"2\n");
    replace(p, 3);
    replace(peer, 4);
    let divergent = build();
    assert_eq!(divergent.matches("local_hits=1").count(), 0, "{divergent}");
    assert_eq!(binary(&managed_target(p)), b"3\n");
    assert_eq!(binary(&peer_target(p, peer)), b"4\n");
}

#[test]
fn budget_trims_only_unlocked_sessions_and_preserves_private_outputs() {
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let (a, b) = linked_projects(true);
    let (p, peer) = (a.path(), b.path());
    workspace_library(p, peer, "pub fn answer()->usize{42}");
    for value in ["0", "-1", "42MB", "18446744073709551615GiB"] {
        reject(p, &["enable", "--max-size", value]);
    }
    run(p, &["enable", "--share-incremental"]);
    run(p, &["auto", "build"]);
    let first = managed_target(p);
    let one = |d: &Path| fs::read_dir(d).unwrap().next().unwrap().unwrap().path();
    let shared = one(&one(&p.join(".cas.managed/incremental")));
    let cache = shared.join("cache");
    assert!(cache.is_dir());
    output(cas(p).current_dir(peer).args(["auto", "build"]));
    let second = peer_target(p, peer);
    run(p, &["enable", "--share-incremental", "--max-size", "1KiB"]);
    assert_eq!(managed_status(p)["max_bytes"], 1024);
    let dry = run(p, &["sweep", "--dry-run"]);
    assert!(dry.contains("incremental=") && cache.exists(), "{dry}");
    let lease = fs::File::open(&shared).unwrap();
    lease.lock().unwrap();
    run(p, &["pin"]);
    run(p, &["sweep"]);
    assert!(cache.exists() && first.join("debug/incremental").exists());
    drop(lease);
    let actual = run(p, &["sweep"]);
    assert!(
        actual.contains("max_bytes=1024") && !cache.exists(),
        "{actual}"
    );
    for target in [&first, &second] {
        assert_eq!(
            output(&mut Command::new(target.join("debug/tiny"))).stdout,
            b"42\n"
        );
    }
}

#[test]
fn budget_background_preserves_latest_and_requires_eviction_opt_in() {
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let (a, b) = linked_projects(true);
    let (p, peer) = (a.path(), b.path());
    run(p, &["enable"]);
    run(p, &["auto", "build"]);
    let first = managed_target(p);
    let inc = first.join("debug/incremental");
    assert!(inc.is_dir());
    run(p, &["enable", "--max-size", "1B"]);
    output(cas(p).current_dir(peer).args(["auto", "build"]));
    let second = peer_target(p, peer);
    for _ in 0..200 {
        if !inc.exists() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    assert!(!inc.exists());
    assert!(first.join("debug/tiny").is_file());
    assert!(second.join("debug/incremental").is_dir());
    run(p, &["enable", "--evict", "--max-size", "1B"]);
    let lease = fs::File::open(first.parent().unwrap()).unwrap();
    lease.lock().unwrap();
    run(p, &["sweep"]);
    assert!(first.is_dir());
    drop(lease);
    run(p, &["sweep"]);
    assert_eq!(managed_status(p)["state"], "archived");
    assert!(second.join("debug/tiny").is_file());
    run(p, &["enable"]);
    run(p, &["auto", "build"]);
    assert_eq!(
        output(&mut Command::new(first.join("debug/tiny"))).stdout,
        b"initial\n"
    );
}

#[test]
fn incremental_does_not_enable_language_features_or_reuse_failed_compilations() {
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let (a, b) = linked_projects(true);
    let (p, peer) = (a.path(), b.path());
    workspace_library(p, peer, "pub fn answer()->usize{42}");
    run(p, &["enable", "--share-incremental", "--coalesce"]);
    fs::write(
        p.join("helper/src/lib.rs"),
        "#![feature(never_type)]\npub fn answer()->usize{42}",
    )
    .unwrap();
    let fail = reject(p, &["auto", "build"]);
    assert!(String::from_utf8_lossy(&fail.stderr).contains("never_type"));
    let success = output(cas(p).current_dir(peer).args(["auto", "build"]));
    assert!(String::from_utf8_lossy(&success.stderr).contains("local_hits=0"));
    assert_eq!(
        output(&mut Command::new(peer_target(p, peer).join("debug/tiny"))).stdout,
        b"42\n"
    );
}

#[test]
fn new_worktree_can_check_or_test_before_first_build() {
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    for request in [
        vec!["check", "--message-format=short"],
        vec!["test", "--no-run"],
    ] {
        let (a, b) = linked_projects(true);
        let (p, peer) = (a.path(), b.path());
        run(p, &["enable", "--share-active"]);
        run(p, &["auto", "build", "-p", "tiny", "--bin", "tiny"]);
        let first = output(cas(p).current_dir(peer).arg("auto").args(request));
        assert!(String::from_utf8_lossy(&first.stderr).contains("deps_restored="));
        let out = output(
            cas(p)
                .current_dir(peer)
                .args(["auto", "build", "--message-format=json"]),
        );
        let rows: Vec<serde_json::Value> = String::from_utf8(out.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .filter(|row: &serde_json::Value| row["target"]["name"] == "fixture")
            .collect();
        assert!(
            !rows.is_empty() && rows.iter().all(|r| r["fresh"] == true),
            "{rows:?}"
        );
    }
}

#[test]
fn path_proxy_is_opt_in_and_preserves_final_artifacts() {
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let t = project();
    let p = t.path();
    let bin = p.join("shim");
    let shim = bin.join("cargo");
    run(p, &["setup", "--bin-dir", bin.to_str().unwrap()]);
    let invoke = |args: &[&str]| {
        let mut cmd = Command::new(&shim);
        let path = env::join_paths(
            std::iter::once(bin.clone()).chain(env::split_paths(&env::var_os("PATH").unwrap())),
        )
        .unwrap();
        cmd.current_dir(p)
            .env("PATH", path)
            .env("CARGO_HOME", p.join("home"))
            .env("OPEN_CAS_STORE", p.join("cas"))
            .env("RUSTC_WRAPPER", p.join("compiler-wrapper"))
            .env("LOG", p.join("wrapper.log"))
            .env_remove("OPEN_CAS_BYPASS")
            .env_remove("CI")
            .env_remove("CARGO_TARGET_DIR")
            .env_remove("CARGO_BUILD_BUILD_DIR")
            .env_remove("CARGO_BUILD_TARGET_DIR")
            .args(args);
        output(&mut cmd)
    };
    let version = invoke(&["-V"]);
    invoke(&["check"]);
    assert!(p.join("target/debug/deps").is_dir());
    invoke(&["clean"]);
    run(p, &["enable", "--transparent", "--share-local"]);
    invoke(&[
        "build",
        "--manifest-path",
        p.join("Cargo.toml").to_str().unwrap(),
    ]);
    assert!(p.join("target/debug/tiny").is_file());
    if version.stdout.starts_with(b"cargo 1.98.") {
        let target = managed_target(p);
        assert!(target.join("debug/deps").is_dir());
        assert!(!p.join("target/debug/deps").exists());
        let metadata: serde_json::Value = serde_json::from_slice(
            &invoke(&["metadata", "--no-deps", "--format-version=1"]).stdout,
        )
        .unwrap();
        assert_eq!(metadata["build_directory"], target.to_str().unwrap());
        assert_eq!(
            metadata["target_directory"],
            p.join("target").to_str().unwrap()
        );
        assert_eq!(invoke(&["run", "-q"]).stdout, b"initial\n");
        invoke(&["check", "--target-dir", "other"]);
        assert!(p.join("other/debug/deps").exists());
        invoke(&["clean"]);
        assert!(!target.join("debug/deps").exists());
        invoke(&["b"]);
        assert!(target.join("debug/deps").is_dir());
    }
    run(
        p,
        &["setup", "--bin-dir", bin.to_str().unwrap(), "--remove"],
    );
    assert!(!shim.is_symlink());
    fs::write(&shim, "owned by user").unwrap();
    for extra in [vec![], vec!["--remove"]] {
        assert!(
            !cas(p)
                .args(["setup", "--bin-dir", bin.to_str().unwrap()])
                .args(extra)
                .output()
                .unwrap()
                .status
                .success()
        );
        assert_eq!(fs::read_to_string(&shim).unwrap(), "owned by user");
    }
}

#[test]
fn native_archive_recovers_for_a_second_panic_strategy() {
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let (a, b) = linked_projects(true);
    let (p, peer) = (a.path(), b.path());
    let dep = p.join("vendor/librocksdb-sys-0.16.0+8.10.0");
    fs::create_dir_all(dep.join("src")).unwrap();
    fs::write(
        dep.join(".cargo-checksum.json"),
        r#"{"files":{},"package":null}"#,
    )
    .unwrap();
    fs::write(dep.join("Cargo.toml"),"[package]\nname='librocksdb-sys'\nversion='0.16.0+8.10.0'\nedition='2021'\nlinks='rocksdb'\n").unwrap();
    fs::write(
        dep.join("src/lib.rs"),
        r#"extern "C" {fn answer() -> i32;}
        pub fn num() -> i32 {unsafe {answer()}}"#,
    )
    .unwrap();
    fs::write(dep.join("build.rs"),r#"fn main(){
        let out=std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
        std::fs::write(out.join("x.c"),"int answer(void) {return 42;}").unwrap();
        for args in [&["cc","-c","x.c","-o","x.o"][..],&["ar","rcs","librocksdb.a","x.o"][..]] {
            assert!(std::process::Command::new(args[0]).current_dir(&out).args(&args[1..]).status().unwrap().success());
        }
        println!("cargo:rustc-link-search=native={}",out.display());
        println!("cargo:rustc-link-lib=static=rocksdb");
    }"#).unwrap();
    for root in [p, peer] {
        let manifest = root.join("Cargo.toml");
        fs::write(
            &manifest,
            fs::read_to_string(&manifest).unwrap()
                + "librocksdb-sys='0.16'\n[profile.release]\npanic='abort'\n",
        )
        .unwrap();
        fs::write(
            root.join("src/main.rs"),
            "fn main(){assert_eq!(librocksdb_sys::num(),42);}\n#[test] fn it_works(){main()}",
        )
        .unwrap();
        output(
            Command::new(env!("CARGO"))
                .current_dir(root)
                .env("CARGO_HOME", p.join("home"))
                .args(["generate-lockfile", "--offline"]),
        );
    }
    run(p, &["enable", "--share-native"]);
    let first = output(cas(p).args(["auto", "build", "--release"]));
    let log = String::from_utf8_lossy(&first.stderr);
    assert!(log.contains("native_bundled=1"), "{log}");
    let ticket = managed_target(p).parent().unwrap().join("native.json");
    let record: serde_json::Value = serde_json::from_slice(&fs::read(&ticket).unwrap()).unwrap();
    let archive = record["archive"].as_str().unwrap();
    assert!(!managed_target(p).join(archive).exists());
    assert!(
        !cas(p)
            .args(["delete", record["snapshot"].as_str().unwrap()])
            .output()
            .unwrap()
            .status
            .success()
    );
    output(
        cas(p)
            .current_dir(peer)
            .args(["auto", "build", "--release"]),
    );
    let other = peer_target(p, peer);
    assert!(!other.join(archive).exists());
    output(
        cas(p)
            .current_dir(peer)
            .args(["auto", "check", "--release"]),
    );
    assert!(!other.join(archive).exists());
    let tests = output(cas(p).current_dir(peer).args(["auto", "test", "--release"]));
    assert!(String::from_utf8_lossy(&tests.stderr).contains("native_restored=1"));
    assert!(other.join(archive).is_file());
    assert!(!managed_target(p).join(archive).exists());
    output(&mut Command::new(managed_target(p).join("release/tiny")));
}

#[test]
fn outputs_are_read_only_and_detach_both_build_script_names() {
    use std::os::unix::fs::MetadataExt;
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let (a, b) = linked_projects(true);
    let (p, q) = (a.path(), b.path());
    workspace_library(p, q, "pub fn answer()->usize{42}");
    run(
        p,
        &[
            "enable",
            "--share-outputs",
            "--background-deps",
            "--sticky-incremental",
        ],
    );
    run(p, &["auto", "build"]);
    run(p, &["wait-deps"]);
    let build = || {
        output(
            cas(p)
                .current_dir(q)
                .args(["auto", "build", "--message-format=json"]),
        )
    };
    let first = build();
    let log = String::from_utf8_lossy(&first.stderr);
    assert!(log.contains("linked_local=1 linked_scripts=1"), "{log}");
    let t = managed_target(p);
    let u = peer_target(p, q);
    let item = |root: &Path, prefix: &str, ends: &str| {
        fs::read_dir(root)
            .unwrap()
            .flatten()
            .find(|f| {
                let name = f.file_name();
                let name = name.to_string_lossy();
                name.starts_with(prefix) && name.ends_with(ends)
            })
            .unwrap()
            .path()
    };
    let lib = item(&t.join("debug/deps"), "libhelper-", ".rlib");
    let other = u.join(lib.strip_prefix(&t).unwrap());
    let script = fs::read_dir(t.join("debug/build"))
        .unwrap()
        .flatten()
        .map(|e| e.path().join("build-script-build"))
        .find(|p| p.is_file())
        .unwrap();
    let peer = u.join(script.strip_prefix(&t).unwrap());
    let alias = item(script.parent().unwrap(), "build_script_build-", "");
    let same = |a: &Path, b: &Path| {
        let m = a.metadata().unwrap();
        assert_eq!(m.ino(), b.metadata().unwrap().ino());
        assert_eq!(m.mode() & 0o222, 0);
    };
    same(&lib, &other);
    same(&script, &peer);
    assert_eq!(script.metadata().unwrap().nlink(), 4);
    assert!(alias.is_file());
    let idle = build();
    assert!(!String::from_utf8_lossy(&idle.stdout).contains("\"fresh\":false"));
    fs::write(q.join("helper/src/lib.rs"), "pub fn answer()->usize{43}").unwrap();
    build();
    assert_ne!(
        lib.metadata().unwrap().ino(),
        other.metadata().unwrap().ino()
    );
    assert_eq!(
        output(&mut Command::new(t.join("debug/tiny"))).stdout,
        b"42\n"
    );
    assert_eq!(
        output(&mut Command::new(u.join("debug/tiny"))).stdout,
        b"43\n"
    );
    let fp = item(
        &u.join("debug/.fingerprint")
            .join(peer.parent().unwrap().file_name().unwrap()),
        "build-script-build-script-build",
        "build",
    );
    fs::remove_file(fp).unwrap();
    let before = fs::read(&script).unwrap();
    build();
    assert_eq!(fs::read(&script).unwrap(), before);
    assert_ne!(
        script.metadata().unwrap().ino(),
        peer.metadata().unwrap().ino()
    );
    assert_eq!(script.metadata().unwrap().nlink(), 2);
    run(p, &["enable"]);
    run(p, &["auto", "build"]);
    assert_ne!(lib.metadata().unwrap().mode() & 0o200, 0);
    assert_ne!(script.metadata().unwrap().mode() & 0o200, 0);
}

#[test]
fn missing_worktree_sweep_respects_pins_locks_and_grace() {
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let (a, b) = linked_projects(true);
    let (p, q) = (a.path(), b.path());
    run(p, &["enable", "--prune-missing", "1h", "--share-outputs"]);
    run(p, &["auto", "build"]);
    output(cas(p).current_dir(q).args(["auto", "build"]));
    let t = managed_target(p);
    let u = peer_target(p, q);
    let dir = u.parent().unwrap();
    let mark = dir.join("missing-since.json");
    output(cas(p).current_dir(q).arg("pin"));
    let moved = q.with_extension("moved");
    fs::rename(q, &moved).unwrap();
    run(p, &["sweep"]);
    assert!(u.is_dir() && !mark.exists());
    fs::rename(&moved, q).unwrap();
    output(cas(p).current_dir(q).arg("unpin"));
    fs::rename(q, &moved).unwrap();
    run(p, &["sweep", "--dry-run"]);
    assert!(!mark.exists());
    run(p, &["sweep"]);
    assert!(mark.is_file() && u.is_dir());
    fs::rename(&moved, q).unwrap();
    run(p, &["sweep"]);
    assert!(!mark.exists());
    fs::rename(q, &moved).unwrap();
    run(p, &["enable", "--prune-missing", "0s", "--share-outputs"]);
    let lock = fs::File::open(dir).unwrap();
    lock.lock().unwrap();
    run(p, &["sweep"]);
    assert!(u.is_dir());
    drop(lock);
    assert!(run(p, &["sweep", "--dry-run"]).contains("prune_candidate="));
    assert!(u.is_dir());
    assert!(run(p, &["sweep"]).contains("pruned_missing="));
    assert!(!u.exists() && t.join("debug/tiny").is_file() && moved.join("Cargo.toml").is_file());
    run(p, &["sweep"]);
    fs::rename(&moved, q).unwrap();
    output(cas(p).current_dir(q).args(["auto", "build"]));
    assert!(u.join("debug/tiny").is_file());
}

#[test]
fn sticky_sessions_keep_diverging_worktrees_warm() {
    let _guard = BULK.lock().unwrap_or_else(|e| e.into_inner());
    let (a, b) = linked_projects(true);
    let (p, q) = (a.path(), b.path());
    workspace_library(p, q, "pub fn answer()->usize{1}");
    run(p, &["enable", "--sticky-incremental", "--coalesce"]);
    let build = |root: &Path, session: &str| {
        let result = output(
            cas(p)
                .current_dir(root)
                .env("OPEN_CAS_TIMINGS", "1")
                .args(["auto", "build"]),
        );
        let log = String::from_utf8(result.stderr).unwrap();
        assert!(
            log.lines()
                .any(|s| s.contains("unit=helper-") && s.contains(&format!(" session={session} "))),
            "{log}"
        );
    };
    build(p, "shared");
    build(q, "hit");
    for (root, n, session) in [
        (p, 2, "shared"),
        (q, 3, "private"),
        (p, 4, "shared"),
        (q, 5, "private_warm"),
    ] {
        fs::write(
            root.join("helper/src/lib.rs"),
            format!("pub fn answer()->usize{{{n}}}"),
        )
        .unwrap();
        build(root, session);
    }
    for (target, expected) in [(managed_target(p), b"4\n"), (peer_target(p, q), b"5\n")] {
        assert_eq!(
            output(&mut Command::new(target.join("debug/tiny"))).stdout,
            expected
        );
    }
}
