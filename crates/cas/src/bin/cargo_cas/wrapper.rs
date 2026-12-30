//! cargo-cas doubles as the outer rustc wrapper. Only complete, enumerated
//! compiler outputs are unlinked. Inputs and arbitrary paths are never edited.
use super::super::identity;
use super::{Work, eligible, index, matches, object, pool, read, same_inode, verify};
use anyhow::{Context, Result, ensure};
use std::{
    env,
    ffi::{OsStr, OsString},
    fs,
    os::unix::{fs::MetadataExt, process::CommandExt},
    path::{Path, PathBuf},
    process::{Command, ExitCode},
};

const DIR: &str = "OPEN_CAS_WRAPPER_DIR";
const NEXT: &str = "OPEN_CAS_WRAPPER_NEXT";

fn configured_wrapper() -> Result<OsString> {
    if let Some(next) =
        env::var_os("RUSTC_WRAPPER").or_else(|| env::var_os("CARGO_BUILD_RUSTC_WRAPPER"))
    {
        return Ok(next);
    }
    // Cargo's closest config wins. Preserve path-relative wrapper settings.
    let cwd = env::current_dir()?;
    let home = env::var_os("CARGO_HOME")
        .map(PathBuf::from)
        .or_else(|| env::var_os("HOME").map(|h| PathBuf::from(h).join(".cargo")));
    for dir in cwd.ancestors().map(|d| d.join(".cargo")).chain(home) {
        let mut config = dir.join("config");
        if !config.is_file() {
            config = dir.join("config.toml");
        }
        if !config.try_exists()? {
            continue;
        }
        let data: toml::Value = toml::from_str(&fs::read_to_string(&config)?)?;
        ensure!(
            data.get("include").is_none(),
            "set RUSTC_WRAPPER explicitly with Cargo config includes"
        );
        if let Some(next) = data
            .get("build")
            .and_then(|v| v.get("rustc-wrapper"))
            .and_then(|v| v.as_str())
        {
            if next.contains('/') && Path::new(next).is_relative() {
                return Ok(dir
                    .parent()
                    .context("config path")?
                    .join(next)
                    .into_os_string());
            }
            return Ok(next.into());
        }
    }
    Ok(OsString::new())
}

pub(crate) fn wrap(cmd: &mut Command, dir: &Path) -> Result<()> {
    let exe = env::current_exe()?;
    let next = configured_wrapper()?;
    ensure!(
        next != exe && next != "cargo-cas",
        "recursive RUSTC_WRAPPER"
    );
    cmd.env(DIR, dir).env(NEXT, next).env("RUSTC_WRAPPER", exe);
    Ok(())
}

pub(crate) fn is_wrapper(args: &[OsString]) -> bool {
    env::var_os(DIR).is_some()
        && env::var_os(NEXT).is_some()
        && args
            .get(1)
            .is_some_and(|s| s != "cas" && !s.as_encoded_bytes().starts_with(b"-"))
}

fn detach(dir: &Path, args: &[OsString]) -> Result<()> {
    let flag = |name: &str| {
        args.iter().enumerate().find_map(|(i, arg)| {
            if arg == name {
                args.get(i + 1).map(OsString::as_os_str)
            } else {
                arg.to_str()?
                    .strip_prefix(name)?
                    .strip_prefix('=')
                    .map(OsStr::new)
            }
        })
    };
    let (Some(out), Some(name), Some(kind), Some(emit)) = (
        flag("--out-dir"),
        flag("--crate-name").and_then(OsStr::to_str),
        flag("--crate-type").and_then(OsStr::to_str),
        flag("--emit").and_then(OsStr::to_str),
    ) else {
        return Ok(());
    };
    let target = dir.join("target");
    let out = Path::new(out);
    if name == "build_script_build"
        && kind == "bin"
        && emit.split(',').any(|s| s == "link")
        && flag("--print").is_none()
        && flag("-o").is_none()
        && let Ok(path) = out.strip_prefix(&target)
    {
        super::super::outputs::detach(dir, &path.join("build-script-build"))?;
    }
    if flag("--print").is_some()
        || flag("-o").is_some()
        || emit.contains('=')
        || !matches!(kind, "lib" | "rlib" | "proc-macro")
        || !(out == target.join("debug/deps") || out == target.join("release/deps"))
    {
        return Ok(());
    }
    let Some(hash) = args.iter().find_map(|s| {
        s.to_str()?
            .trim_start_matches("-C")
            .strip_prefix("extra-filename=-")
    }) else {
        return Ok(());
    };
    let mut registration = None;
    for output in emit.split(',') {
        let ext = match output {
            "metadata" => "rmeta",
            "link" if kind == "proc-macro" => "so",
            "link" => "rlib",
            _ => continue,
        };
        let path = out.join(format!("lib{name}-{hash}.{ext}"));
        let relative = path.strip_prefix(&target)?;
        if !eligible(relative) {
            continue;
        }
        let Ok(m) = path.symlink_metadata() else {
            continue;
        };
        if !m.is_file() || (m.mode() & 0o222 != 0 && m.nlink() == 1) {
            continue;
        }
        if ext == "rlib" && super::super::outputs::detach(dir, relative)? {
            continue;
        }
        if registration.is_none() {
            let w: Work = read(&dir.join("state.json"))?;
            ensure!(
                w.owned == Some(identity(&target)?),
                "target identity changed"
            );
            registration = Some((index(dir)?, pool(dir, &w)?));
        }
        let (idx, objects) = registration.as_ref().unwrap();
        let Some(spec) = idx.get(relative) else {
            continue;
        };
        ensure!(path.canonicalize()? == path, "unexpected output link");
        // An interrupted publish or manual pool cleanup can leave a single
        // read-only file. Only detach it if its exact digest still matches.
        let recognized = if m.nlink() == 1 {
            verify(&path, spec)
        } else {
            let key = object(objects, spec);
            same_inode(&m, &key.symlink_metadata()?)
                && (matches(&m, spec) || (m.nlink() == 2 && m.mode() & 0o777 == spec.mode))
        };
        ensure!(recognized, "unexpected shared output {path:?}");
        fs::remove_file(&path)?;
    }
    Ok(())
}

pub(crate) fn rustc(args: &[OsString]) -> Result<ExitCode> {
    let dir = PathBuf::from(env::var_os(DIR).context("missing active registration")?);
    super::super::native::before_rustc(&dir, args)?;
    detach(&dir, args)?;
    let next = env::var_os(NEXT).context("missing wrapper chain")?;
    let mut cmd = if next.is_empty() {
        let mut c = Command::new(&args[0]);
        c.args(&args[1..]);
        c
    } else {
        let mut c = Command::new(&next);
        c.args(args);
        c
    };
    cmd.env_remove(super::super::native::STORE)
        .env_remove(DIR)
        .env_remove(NEXT)
        .env("RUSTC_WRAPPER", next);
    if let Some(code) = super::super::local::compile(&dir, args, &mut cmd)? {
        return Ok(code);
    }
    Err(cmd.exec().into())
}
