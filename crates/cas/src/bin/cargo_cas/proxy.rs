//! Opt-in PATH entry. Never replace or canonicalize the rustup cargo proxy.
use super::{absolute, managed, store_path};
use anyhow::{Context, Result, ensure};
use std::{
    env,
    ffi::OsString,
    fs,
    os::unix::{
        fs::{MetadataExt, symlink},
        process::CommandExt,
    },
    path::Path,
    process::{Command, ExitCode},
};

pub(super) fn setup(bin: &Path, remove: bool) -> Result<()> {
    let exe = env::current_exe()?;
    let link = bin.join("cargo");
    if remove {
        ensure!(fs::read_link(&link)? == exe, "not this cargo-cas symlink");
        fs::remove_file(&link)?;
    } else {
        fs::create_dir_all(bin)?;
        if fs::read_link(&link).ok().as_ref() != Some(&exe) {
            symlink(exe, &link).context("refusing to replace an existing cargo")?;
        }
        println!(
            "Prepend {} to PATH for this session.",
            bin.canonicalize()?.display()
        );
    }
    Ok(())
}

fn eligible(args: &[OsString]) -> bool {
    matches!(
        args.first().and_then(|s| s.to_str()),
        Some(
            "build"
                | "check"
                | "test"
                | "bench"
                | "clippy"
                | "run"
                | "clean"
                | "metadata"
                | "b"
                | "c"
                | "t"
                | "r"
        )
    ) && [
        "CARGO_TARGET_DIR",
        "CARGO_BUILD_TARGET_DIR",
        "CARGO_BUILD_BUILD_DIR",
        "OPEN_CAS_BYPASS",
        "OPEN_CAS_WRAPPER_DIR",
        "CI",
    ]
    .iter()
    .all(|k| env::var_os(k).is_none())
        && !args.iter().take_while(|a| *a != "--").any(|a| {
            matches!(
                a.as_encoded_bytes().split(|b| *b == b'=').next(),
                Some(
                    b"--config"
                        | b"--target-dir"
                        | b"--help"
                        | b"-h"
                        | b"--artifact-dir"
                        | b"--build-dir"
                )
            )
        })
}

pub(super) fn run(args: &[OsString]) -> Result<ExitCode> {
    let exe = env::current_exe()?;
    let me = exe.metadata()?;
    let mut paths = Vec::new();
    let mut real = None;
    for dir in env::split_paths(&env::var_os("PATH").context("no PATH")?) {
        let candidate = dir.join("cargo");
        if let Ok(m) = candidate.metadata() {
            if (me.dev(), me.ino()) == (m.dev(), m.ino()) {
                continue;
            }
            if real.is_none() && m.is_file() && m.mode() & 0o111 != 0 {
                real = Some(std::path::absolute(candidate)?);
            }
        }
        paths.push(dir);
    }
    let cargo = real.context("no real cargo after the cargo-cas PATH entry")?;
    let path = env::join_paths(paths)?;
    let mut direct = Command::new(&cargo);
    direct.env("PATH", &path).args(args);
    let plus = args
        .first()
        .and_then(|a| a.to_str())
        .and_then(|a| a.strip_prefix('+'));
    let rest = &args[usize::from(plus.is_some())..];
    if !eligible(rest) {
        return Err(direct.exec().into());
    }
    let mut version = Command::new(&cargo);
    version.env("PATH", &path);
    if plus.is_some() {
        version.arg(&args[0]);
    }
    let mut auto = Command::new(exe);
    auto.env("PATH", &path).env("CARGO", &cargo);
    let mut probe = Command::new(&cargo);
    probe.env("PATH", &path);
    if let Some(toolchain) = plus {
        auto.env("RUSTUP_TOOLCHAIN", toolchain);
        probe.env("RUSTUP_TOOLCHAIN", toolchain);
    }
    let opted_in = store_path(None)
        .and_then(|s| absolute(&s))
        .and_then(|store| managed::transparent(&store, rest, &mut probe));
    let Ok(Some(build_dir)) = opted_in else {
        return Err(direct.exec().into());
    };
    if !version
        .arg("-V")
        .output()
        .is_ok_and(|o| o.status.success() && o.stdout.starts_with(b"cargo 1.98."))
    {
        return Err(direct.exec().into());
    }
    // Tooling such as rust-analyzer sees the same split as a build, without
    // acquiring the build lease or registering a new worktree.
    if rest[0] == "metadata" {
        return Err(direct.env("CARGO_BUILD_BUILD_DIR", build_dir).exec().into());
    }
    let sub = match rest[0].to_str().unwrap() {
        "b" => "build",
        "c" => "check",
        "t" => "test",
        "r" => "run",
        other => other,
    };
    Err(auto.args(["auto", sub]).args(&rest[1..]).exec().into())
}
