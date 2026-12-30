//! Per-repository soft limit. Only count online data. Compressed snapshots
//! can be the only copy of an archived tree and have a separate lifetime.
use super::{
    PENDING, Policy, Work, active, entries, identity, io_permit, policy_file, present, read,
    removable, sweep_one, target_guard,
};
use anyhow::{Result, ensure};
use std::{
    collections::{BTreeMap, HashSet},
    fs::{self, File},
    io,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::UNIX_EPOCH,
};

pub(super) fn parse(input: &str) -> Result<u64, String> {
    let (number, unit) = input.split_at(input.bytes().take_while(u8::is_ascii_digit).count());
    let scale = match unit {
        "" | "B" => 1,
        "KiB" => 1 << 10,
        "MiB" => 1 << 20,
        "GiB" => 1 << 30,
        "TiB" => 1 << 40,
        _ => return Err("use bytes, KiB, MiB, GiB or TiB".into()),
    };
    number
        .parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(scale))
        .filter(|n| *n > 0)
        .ok_or_else(|| "expected a positive byte count".into())
}

// st_blocks is in 512 byte units even on a filesystem with 4 KiB blocks.
// Never follow symlinks. Concurrent builds may be replacing files.
fn allocated(path: &Path, seen: &mut HashSet<(u64, u64)>) -> io::Result<u64> {
    let m = match path.symlink_metadata() {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
        other => other?,
    };
    if !m.is_dir() && m.nlink() > 1 && !seen.insert((m.dev(), m.ino())) {
        return Ok(0);
    }
    let mut bytes = m.blocks() * 512;
    if m.is_dir() {
        let files = match fs::read_dir(path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
            other => other?,
        };
        for entry in files {
            bytes += allocated(&entry?.path(), seen)?;
        }
    }
    Ok(bytes)
}

type Trees = Vec<(PathBuf, Work)>;

fn usage(root: &Path, id: &str, trees: &Trees) -> Result<u64> {
    let mut seen = HashSet::new();
    let mut total = 0;
    for (dir, _) in trees {
        total += allocated(&dir.join("target"), &mut seen)?;
    }
    for name in ["active", "incremental", "local"] {
        let base = root.join(name);
        if present(&base)? {
            identity(&base)?;
            total += allocated(&base.join(id), &mut seen)?;
        }
    }
    Ok(total)
}

fn trim(path: &Path, dry: bool) -> Result<u64> {
    if !present(path)? {
        return Ok(0);
    }
    identity(path)?;
    let bytes = allocated(path, &mut HashSet::new())?;
    if !dry {
        fs::remove_dir_all(path)?;
    }
    println!("incremental={} bytes={bytes} dry_run={dry}", path.display());
    Ok(bytes)
}

fn collect(
    store: &Path,
    root: &Path,
    id: &str,
    trees: &Trees,
    limit: u64,
    dry: bool,
) -> Result<()> {
    let before = usage(root, id, trees)?;
    let mut current = before;
    // Leave the most recently used private target online. Lock the unit
    // directory, not cache/, so a new writer can't race with deletion.
    let older = &trees[..trees.len() - 1];
    let mut candidates = Vec::new();
    if current > limit {
        for (dir, w) in older {
            candidates.push((w.used, dir.clone(), Some(w)));
        }
        let sessions = root.join("incremental").join(id);
        if present(&sessions)? {
            identity(&sessions)?;
            for item in fs::read_dir(sessions)? {
                let item = item?;
                if item.file_type()?.is_dir()
                    && item
                        .file_name()
                        .to_str()
                        .is_some_and(|s| policy_file(root, s).is_ok())
                {
                    candidates.push((
                        item.metadata()?
                            .modified()?
                            .duration_since(UNIX_EPOCH)?
                            .as_secs(),
                        item.path(),
                        None,
                    ));
                }
            }
        }
        candidates.sort_by_key(|c| c.0);
    }
    for (_, dir, used) in candidates {
        if current <= limit {
            break;
        }
        let lease = File::open(&dir)?;
        if lease.try_lock().is_err() {
            continue;
        }
        let Some(_permit) = io_permit(&dir, false)? else {
            break;
        };
        if let Some(old) = used {
            let w: Work = read(&dir.join("state.json"))?;
            if w.used != old.used
                || w.used_nanos != old.used_nanos
                || w.policy != id
                || w.pinned
                || !w.successful
                || w.owned.is_none()
                || present(&dir.join("building"))?
                || present(&dir.join(PENDING))?
            {
                continue;
            }
            let target = dir.join("target");
            let _guard = target_guard(&target, store)?;
            ensure!(
                Some(identity(&target)?) == w.owned,
                "target identity changed"
            );
            removable(&target)?;
            for profile in ["debug", "release"] {
                let path = target.join(profile);
                if present(&path)? && current > limit {
                    identity(&path)?;
                    current = current.saturating_sub(trim(&path.join("incremental"), dry)?);
                }
            }
        } else {
            current = current.saturating_sub(trim(&dir.join("cache"), dry)?);
        }
    }
    // Whole targets still require explicit --evict, snapshot verification,
    // and the normal lease/ownership checks. Recount after hard links go away.
    let policy: Policy = read(&policy_file(root, id)?)?;
    if current > limit && policy.evict {
        for (dir, w) in older {
            sweep_one(store, root, dir, dry, Some(w))?;
            if !dry {
                active::prune(store, false)?;
                current = usage(root, id, trees)?;
                if current <= limit {
                    break;
                }
            }
        }
    }
    let after = if dry || before <= limit {
        before
    } else {
        usage(root, id, trees)?
    };
    println!(
        "budget={id} max_bytes={limit} before_bytes={before} after_bytes={after} over_bytes={}",
        after.saturating_sub(limit)
    );
    Ok(())
}

pub(super) fn sweep(store: &Path, root: &Path, dry: bool) -> Result<()> {
    let mut projects: BTreeMap<String, Trees> = BTreeMap::new();
    for (dir, work) in entries(root)? {
        projects
            .entry(work.policy.clone())
            .or_default()
            .push((dir, work));
    }
    for (id, trees) in projects {
        let policy: Policy = read(&policy_file(root, &id)?)?;
        if let Some(limit) = policy.max_size {
            collect(store, root, &id, &trees, limit, dry)?;
        }
    }
    Ok(())
}
