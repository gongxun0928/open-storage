//! Standalone rustc wrapper used only by bench_active.py on its disposable tree.
//! Restrict unlink-before-rebuild to known read-only registry outputs in that
//! tree. No arbitrary path handling, write interception or general COW guarantee.
#![forbid(unsafe_code)]
use std::{
    env, fs,
    io::{self, Write},
    os::unix::{fs::MetadataExt, process::CommandExt},
    path::Path,
    process::Command,
};

fn unlink_outputs(args: &[String]) -> io::Result<()> {
    let flag = |name: &str| {
        args.iter().enumerate().find_map(|(i, arg)| {
            if arg == name {
                args.get(i + 1).map(String::as_str)
            } else {
                arg.strip_prefix(name)?.strip_prefix('=')
            }
        })
    };
    let (Some(dir), Some(name), Some(kind), Some(emit)) = (
        flag("--out-dir"),
        flag("--crate-name"),
        flag("--crate-type"),
        flag("--emit"),
    ) else {
        return Ok(());
    };
    if flag("--print").is_some()
        || !matches!(kind, "lib" | "rlib" | "proc-macro")
        || !name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
        || emit.contains('=')
        || env::var("CAS_PROBE_DEPS").as_deref() != Ok(dir)
    {
        return Ok(());
    }
    let Some(hash) = args
        .iter()
        .find_map(|s| s.trim_start_matches("-C").strip_prefix("extra-filename=-"))
        .filter(|s| s.len() == 16 && s.bytes().all(|c| c.is_ascii_hexdigit()))
    else {
        return Ok(());
    };
    let root = env::var_os("CAS_PROBE_ROOT").expect("missing benchmark directory");
    let root = Path::new(&root);
    let index = fs::read_to_string(root.join("shared.txt"))?;
    for output in emit.split(',') {
        let ext = match output {
            "metadata" => "rmeta",
            "link" if kind == "proc-macro" => "so",
            "link" => "rlib",
            _ => continue,
        };
        let file = format!("lib{name}-{hash}.{ext}");
        let path = Path::new(dir).join(&file);
        let m = match path.symlink_metadata() {
            Ok(m) => m,
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        if !m.is_file() || m.mode() & 0o222 != 0 || m.nlink() <= 1 {
            continue;
        }
        let expected = format!("{} {} {file}", m.dev(), m.ino());
        if index.lines().any(|line| line == expected) {
            // These outputs are recreated in full. The experiment has exclusive
            // control of the workspace and a separate copy in the snapshot.
            fs::remove_file(path)?;
            let mut log = fs::OpenOptions::new()
                .append(true)
                .create(true)
                .open(root.join("unlinked.txt"))?;
            writeln!(log, "{file}")?;
        }
    }
    Ok(())
}

fn main() -> io::Result<()> {
    let args = env::args_os().skip(1).collect::<Vec<_>>();
    if let Some(text) = args
        .iter()
        .map(|a| a.to_str().map(str::to_owned))
        .collect::<Option<Vec<_>>>()
    {
        unlink_outputs(&text)?;
    }
    Err(
        Command::new(env::var_os("CAS_PROBE_NEXT").expect("missing sccache"))
            .args(args)
            .exec(),
    )
}
