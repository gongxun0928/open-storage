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
