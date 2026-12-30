//! Active sharing is opt-in for trusted managed targets. Only Cargo-reported
//! registry libraries, never arbitrary build-script outputs, enter the pool.
use super::{Work, checked_root, io_permit, policy_file, present, private, read, registry, write};
use anyhow::{Context, Result, ensure};
use open_cas::{SnapshotFile, Store};
use rayon::prelude::*;
use std::{
    collections::BTreeMap,
    fs::{self, File, Metadata, Permissions},
    io,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::Instant,
};

#[path = "wrapper.rs"]
mod wrapper;
pub(crate) use wrapper::{is_wrapper, rustc, wrap};

pub(super) type Index = BTreeMap<PathBuf, SnapshotFile>;
const INDEX: &str = "active.json";

pub(super) fn registered(dir: &Path) -> Result<bool> {
    present(&dir.join(INDEX))
}

pub(super) fn eligible(p: &Path) -> bool {
    let Some(s) = p.to_str() else { return false };
    let Some(file) = s
        .strip_prefix("debug/deps/lib")
        .or_else(|| s.strip_prefix("release/deps/lib"))
    else {
        return false;
    };
    let Some((stem, "rlib" | "rmeta" | "so")) = file.rsplit_once('.') else {
        return false;
    };
    let Some((name, id)) = stem.rsplit_once('-') else {
        return false;
    };
    !name.is_empty()
        && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
        && id.len() == 16
        && id.bytes().all(|c| c.is_ascii_hexdigit())
}

fn index(dir: &Path) -> Result<Index> {
    let idx: Index = read(&dir.join(INDEX))?;
    ensure!(idx.keys().all(|p| eligible(p)), "invalid active file index");
    Ok(idx)
}

fn pool(dir: &Path, w: &Work) -> Result<PathBuf> {
    let root = dir
        .parent()
        .and_then(Path::parent)
        .context("invalid workspace registration")?;
    policy_file(root, &w.policy)?;
    let pools = root.join("active");
    private(&pools)?;
    let path = pools.join(&w.policy);
    private(&path)?;
    Ok(path)
}

fn object(pool: &Path, spec: &SnapshotFile) -> PathBuf {
    pool.join(format!(
        "{}-{:o}-{}-{}",
        blake3::Hash::from(spec.id),
        spec.mode,
        spec.seconds,
        spec.nanos
    ))
}

// GC only owns paths produced by object(). Leave unexpected entries alone.
fn is_object(path: &Path) -> bool {
    let Some((id, rest)) = path
        .file_name()
        .and_then(|s| s.to_str())
        .and_then(|s| s.split_once('-'))
    else {
        return false;
    };
    let Some((mode, stamp)) = rest.split_once('-') else {
        return false;
    };
    let Some((seconds, nanos)) = stamp.rsplit_once('-') else {
        return false;
    };
    let (Ok(id), Ok(mode), Ok(seconds), Ok(nanos)) = (
        blake3::Hash::from_hex(id),
        u32::from_str_radix(mode, 8),
        seconds.parse(),
        nanos.parse(),
    ) else {
        return false;
    };
    let spec = SnapshotFile {
        id: id.into(),
        mode,
        seconds,
        nanos,
    };
    mode <= 0o777
        && mode & 0o200 != 0
        && nanos < 1_000_000_000
        && object(path.parent().unwrap(), &spec) == path
}

fn matches(m: &Metadata, spec: &SnapshotFile) -> bool {
    m.is_file()
        && m.mtime() == spec.seconds
        && m.mtime_nsec() == i64::from(spec.nanos)
        && m.mode() & 0o777 == spec.mode & !0o222
}

fn verify(path: &Path, spec: &SnapshotFile) -> bool {
    let Ok(m) = path.symlink_metadata() else {
        return false;
    };
    matches(&m, spec)
        && File::open(path).is_ok_and(|f| {
            blake3::Hasher::new()
                .update_reader(f)
                .is_ok_and(|h| h.finalize().as_bytes() == &spec.id)
        })
}

fn same_inode(a: &Metadata, b: &Metadata) -> bool {
    a.dev() == b.dev() && a.ino() == b.ino()
}

fn candidates(db: &Store, name: &str) -> Result<Index> {
    ensure!(name.starts_with("deps-"), "expected dependency snapshot");
    Ok(db
        .files(name)?
        .filter(|(p, s)| eligible(p) && s.mode & 0o200 != 0)
        .map(|(p, s)| (p.to_owned(), s))
        .collect())
}

// Caller holds both the target lease and the device I/O permit. Never change
// permissions on an existing shared inode. The index is durable before the
// first link, including when opting in an already built private target.
fn adopt(pool: &Path, target: &Path, rel: &Path, spec: &SnapshotFile) -> Result<bool> {
    let path = target.join(rel);
    let key = object(pool, spec);
    let m = path.symlink_metadata()?;
    if !m.is_file()
        || m.nlink() != 1
        || path.canonicalize()? != path
        || m.mtime() != spec.seconds
        || m.mtime_nsec() != i64::from(spec.nanos)
        || m.mode() & 0o777 != spec.mode && !matches(&m, spec)
    {
        return Ok(false);
    }
    let f = File::open(&path)?;
    if blake3::Hasher::new()
        .update_reader(&f)?
        .finalize()
        .as_bytes()
        != &spec.id
    {
        return Ok(false);
    }
    if present(&key)? {
        if !verify(&key, spec) {
            if matches(&m, spec) {
                f.set_permissions(Permissions::from_mode(spec.mode))?;
            }
            return Ok(false);
        }
        let tmp = tempfile::tempdir_in(path.parent().unwrap())?;
        let link = tmp.path().join("link");
        fs::hard_link(&key, &link)?;
        fs::rename(link, path)?;
    } else {
        // Hold the device permit through chmod. After a crash, a writable
        // orphan in the pool fails verify() and cannot be linked by a peer.
        fs::hard_link(&path, &key)?;
        if let Err(e) = f.set_permissions(Permissions::from_mode(spec.mode & !0o222)) {
            fs::remove_file(&key)?;
            return Err(e.into());
        }
    }
    Ok(true)
}

fn promote(pool: &Path, target: &Path, idx: &Index) -> usize {
    idx.par_iter()
        .filter(|(rel, spec)| {
            let p = target.join(rel);
            if !p.symlink_metadata().is_ok_and(|m| m.nlink() == 1) {
                return false;
            }
            adopt(pool, target, rel, spec).unwrap_or(false)
        })
        .count()
}

pub(super) fn publish(db: &Store, name: &str, dir: &Path, w: &Work) -> Result<()> {
    let start = Instant::now();
    let pool = pool(dir, w)?;
    let idx = candidates(db, name)?;
    write(&dir.join(INDEX), &idx)?;
    let count = promote(&pool, &dir.join("target"), &idx);
    eprintln!(
        "cargo-cas: active_published={count} active_publish_s={:.4}",
        start.elapsed().as_secs_f64()
    );
    Ok(())
}

pub(super) fn restore(
    db: &Store,
    name: &str,
    dir: &Path,
    w: &Work,
    dest: &Path,
    seed: bool,
    omit: Option<&Path>,
) -> Result<()> {
    let pool = pool(dir, w)?;
    let idx = if seed {
        let idx = candidates(db, name)?;
        write(&dir.join(INDEX), &idx)?;
        idx
    } else {
        // Only relink the exact previously shared instances, never a local
        // crate that happens to have a similar name in a whole-tree archive.
        let old = index(dir)?;
        db.files(name)?
            .filter_map(|(path, actual)| {
                let spec = old.get(path)?;
                let mut archived = *spec;
                archived.mode &= !0o222;
                (archived == actual).then(|| (path.to_owned(), *spec))
            })
            .collect()
    };
    let count = AtomicU64::new(0);
    let bytes = AtomicU64::new(0);
    db.restore_with_links(name, dest, |rel, out| {
        if Some(rel) == omit {
            return Ok(true);
        }
        let Some(spec) = idx.get(rel) else {
            return Ok(false);
        };
        let key = object(&pool, spec);
        if !verify(&key, spec) || fs::hard_link(&key, out).is_err() {
            return Ok(false);
        }
        count.fetch_add(1, Ordering::Relaxed);
        bytes.fetch_add(out.metadata()?.len(), Ordering::Relaxed);
        Ok(true)
    })?;
    let linked = count.into_inner();
    let promoted = if linked == idx.len() as u64 {
        0
    } else {
        promote(&pool, dest, &idx)
    };
    eprintln!(
        "cargo-cas: active_linked={linked} active_linked_bytes={} active_promoted={promoted}",
        bytes.into_inner()
    );
    Ok(())
}

// Switching a repository back to ordinary private targets is lazy per tree.
// Atomic replacement preserves peers even if the process dies halfway through.
pub(super) fn privatize(dir: &Path, w: &Work) -> Result<()> {
    let target = dir.join("target");
    let pool = pool(dir, w)?;
    for (rel, spec) in index(dir)? {
        let path = target.join(&rel);
        if !present(&path)? {
            continue;
        }
        let m = path.symlink_metadata()?;
        if !m.is_file() || (m.nlink() == 1 && !matches(&m, &spec)) {
            continue;
        }
        ensure!(path.canonicalize()? == path, "unexpected link in {path:?}");
        if m.nlink() > 1 {
            let pooled = object(&pool, &spec).symlink_metadata();
            if !pooled.is_ok_and(|k| same_inode(&m, &k)) {
                ensure!(!matches(&m, &spec), "unrecognized active link: {path:?}");
                continue;
            }
            let mut tmp = tempfile::NamedTempFile::new_in(path.parent().unwrap())?;
            io::copy(&mut File::open(&path)?, tmp.as_file_mut())?;
            tmp.as_file().set_modified(m.modified()?)?;
            tmp.as_file()
                .set_permissions(Permissions::from_mode(spec.mode))?;
            tmp.persist(&path)?;
        } else {
            fs::set_permissions(path, Permissions::from_mode(spec.mode))?;
        }
    }
    fs::remove_file(dir.join(INDEX))?;
    Ok(())
}

pub(crate) fn prune(store: &Path, wait: bool) -> Result<()> {
    if !registry(store)?.join("active").is_dir() {
        return Ok(());
    }
    let root = checked_root(store)?;
    let Some(_permit) = io_permit(&root, wait)? else {
        return Ok(());
    };
    let pools = root.join("active");
    private(&pools)?;
    let mut removed = 0;
    for p in fs::read_dir(pools)? {
        let entry = p?;
        let p = entry.path();
        if !entry.file_type()?.is_dir()
            || !entry
                .file_name()
                .to_str()
                .is_some_and(|id| policy_file(&root, id).is_ok())
        {
            continue;
        }
        private(&p)?;
        for entry in fs::read_dir(p)? {
            let path = entry?.path();
            if !is_object(&path) {
                continue;
            }
            let m = path.symlink_metadata()?;
            if m.is_file() && m.nlink() == 1 {
                fs::remove_file(path)?;
                removed += 1;
            }
        }
    }
    if removed > 0 {
        eprintln!("cargo-cas: active_pruned={removed}");
    }
    Ok(())
}

// A private output may have represented a different version on the last
// build. Never roll its timestamp back, even if it now matches a pool object.
// Check just the registered paths, without hashing any inputs here.
pub(super) fn shared_before(dir: &Path, w: &Work) -> Result<Index> {
    let mut shared = index(dir)?;
    let target = dir.join("target");
    let pool = pool(dir, w)?;
    shared.retain(|rel, spec| {
        target.join(rel).symlink_metadata().is_ok_and(|m| {
            m.nlink() > 1
                && matches(&m, spec)
                && object(&pool, spec)
                    .symlink_metadata()
                    .is_ok_and(|k| same_inode(&m, &k))
        })
    });
    Ok(shared)
}

// Only touch registry outputs Cargo actually rebuilt. A successful relink
// restores the earlier mtime of the identical immutable dependency. Never
// advance timestamps, change pooled metadata or relink different bytes.
pub(super) fn relink(
    dir: &Path,
    w: &Work,
    idx: &Index,
    changed: &std::collections::HashSet<PathBuf>,
) -> Result<()> {
    let _permit = io_permit(dir, true)?;
    let target = dir.join("target");
    let pool = pool(dir, w)?;
    let mut count = 0;
    let mut bytes = 0;
    let start = Instant::now();
    for rel in changed {
        let Some(spec) = idx.get(rel) else { continue };
        let path = target.join(rel);
        let Ok(m) = path.symlink_metadata() else {
            continue;
        };
        if !m.is_file()
            || m.nlink() != 1
            || m.mode() & 0o777 != spec.mode
            || (m.mtime(), m.mtime_nsec()) < (spec.seconds, i64::from(spec.nanos))
            || path.canonicalize()? != path
        {
            continue;
        }
        let key = object(&pool, spec);
        if blake3::Hasher::new()
            .update_reader(File::open(&path)?)?
            .finalize()
            .as_bytes()
            != &spec.id
            || !verify(&key, spec)
        {
            continue;
        }
        let tmp = tempfile::tempdir_in(path.parent().unwrap())?;
        let link = tmp.path().join("link");
        fs::hard_link(&key, &link)?;
        fs::rename(link, path)?;
        count += 1;
        bytes += m.len();
    }
    eprintln!(
        "cargo-cas: active_relinked={count} relinked_bytes={bytes} relink_s={:.4}",
        start.elapsed().as_secs_f64()
    );
    Ok(())
}
