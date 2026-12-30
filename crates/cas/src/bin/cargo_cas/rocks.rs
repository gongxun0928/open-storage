//! Only the registry librocksdb-sys OUT_DIR is eligible. GNU ar reads the
//! archive once in member order. No object is removed before the full check.
use anyhow::{Context, Result, ensure};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::Read,
    os::unix::fs::MetadataExt,
    path::Path,
    process::{Command, Stdio},
    time::Instant,
};

pub(super) fn eligible(path: &Path) -> bool {
    let mut p = path.iter();
    matches!(p.next().and_then(|x| x.to_str()), Some("debug" | "release"))
        && p.next().is_some_and(|x| x == "build")
        && p.next()
            .and_then(|x| x.to_str())
            .and_then(|x| x.strip_prefix("librocksdb-sys-"))
            .is_some_and(|id| id.len() == 16 && id.bytes().all(|c| c.is_ascii_hexdigit()))
        && p.next().is_some_and(|x| x == "out")
        && p.next().is_none()
}

fn signature(path: &Path) -> Result<(u64, u64, u64, i64, i64)> {
    let m = path.symlink_metadata()?;
    ensure!(
        m.is_file() && m.nlink() == 1,
        "expected private RocksDB file"
    );
    Ok((m.dev(), m.ino(), m.len(), m.ctime(), m.ctime_nsec()))
}

// Visit each regular member in the same order reported by GNU ar. Reject
// unknown output formats, thin archives, partially consumed and extra bytes.
pub(super) fn members(
    path: &Path,
    mut visit: impl FnMut(&str, u64, &mut dyn Read) -> Result<()>,
) -> Result<()> {
    let mut magic = [0; 8];
    File::open(path)?.read_exact(&mut magic)?;
    ensure!(&magic == b"!<arch>\n", "unsupported archive");
    let list = Command::new("ar")
        .env("LC_ALL", "C")
        .arg("tv")
        .arg(path)
        .output()?;
    ensure!(list.status.success(), "cannot list archive");
    let mut cmd = Command::new("ar")
        .arg("p")
        .arg(path)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let mut stream = cmd.stdout.take().unwrap();
    let result = (|| -> Result<_> {
        for row in std::str::from_utf8(&list.stdout)?.lines() {
            let fields: Vec<_> = row.split_whitespace().collect();
            ensure!(fields.len() == 8, "unsupported archive listing");
            let size = fields[2].parse::<u64>()?;
            let name = fields[7];
            let mut member = (&mut stream).take(size);
            visit(name, size, &mut member)?;
            ensure!(member.limit() == 0, "archive member length mismatch");
        }
        ensure!(stream.read(&mut [0])? == 0, "archive length mismatch");
        Ok(())
    })();
    drop(stream);
    let status = cmd.wait()?;
    result?;
    ensure!(status.success(), "reading archive failed");
    Ok(())
}

fn clean(out: &Path) -> Result<(usize, u64)> {
    ensure!(out.canonicalize()? == out, "unexpected RocksDB output link");
    let mut objects = BTreeMap::new();
    for entry in fs::read_dir(out)? {
        let path = entry?.path();
        if path.extension().is_some_and(|s| s == "o") {
            let name = path
                .file_name()
                .unwrap()
                .to_str()
                .context("non-UTF8 object")?
                .to_owned();
            objects.insert(name, signature(&path)?);
        }
    }
    if objects.is_empty() {
        return Ok((0, 0));
    }
    let archive = out.join("librocksdb.a");
    let original = signature(&archive)?;
    let mut remaining = objects.clone();
    let mut bytes = 0;
    let mut buffer = vec![0; 256 * 1024];
    let mut member = vec![0; buffer.len()];
    members(&archive, |name, size, stream| {
        let sig = remaining
            .remove(name)
            .context("unknown or duplicate archive member")?;
        ensure!(size == sig.2, "unexpected member size");
        let mut f = File::open(out.join(name))?;
        loop {
            let n = f.read(&mut buffer)?;
            if n == 0 {
                break;
            }
            stream.read_exact(&mut member[..n])?;
            ensure!(member[..n] == buffer[..n], "object differs from archive");
        }
        bytes += sig.2;
        Ok(())
    })?;
    ensure!(
        remaining.is_empty() && signature(&archive)? == original,
        "archive changed or members differ"
    );
    for (name, sig) in &objects {
        ensure!(signature(&out.join(name))? == *sig, "object changed");
    }
    for name in objects.keys() {
        fs::remove_file(out.join(name))?;
    }
    Ok((objects.len(), bytes))
}

pub(super) fn trim(target: &Path, rel: &Path) {
    if !eligible(rel) {
        return;
    }
    let start = Instant::now();
    match clean(&target.join(rel)) {
        Ok((0, _)) => {}
        Ok((count, bytes)) => eprintln!(
            "cargo-cas: rocks_trimmed={count} rocks_bytes={bytes} rocks_s={:.4}",
            start.elapsed().as_secs_f64()
        ),
        Err(e) => eprintln!("cargo-cas: skipping RocksDB cleanup: {e:#}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn verify_all_members_before_removing_anything() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        for name in ["a.o", "b.o"] {
            fs::write(dir.join(name), name).unwrap();
        }
        assert!(
            Command::new("ar")
                .current_dir(dir)
                .args(["crs", "librocksdb.a", "a.o", "b.o"])
                .status()
                .unwrap()
                .success()
        );
        fs::write(dir.join("b.o"), "bad").unwrap();
        assert!(clean(dir).is_err());
        assert!(dir.join("a.o").exists() && dir.join("b.o").exists());
        fs::write(dir.join("b.o"), "b.o").unwrap();
        assert_eq!(clean(dir).unwrap(), (2, 6));
        assert!(dir.join("librocksdb.a").exists());
        assert!(!eligible(Path::new(
            "debug/build/other-123456789abcdef0/out"
        )));
    }
}
