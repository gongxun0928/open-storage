//! Only explicitly disposable private caches are eligible. The parent must
//! still be mounted. Measure grace from observation, not last compilation.
use super::{
    PENDING, Policy, Work, entries, identity, io_permit, now, policy_file, present, read,
    removable, rename, target_guard, workspace_dir, write,
};
use anyhow::{Result, ensure};
use std::{
    fs::{self, File},
    io,
    path::Path,
};

const MISSING: &str = "missing-since.json";
const DISCARD: &str = "discarding";
pub(super) fn missing(root: &Path, dir: &Path, w: &Work) -> Result<bool> {
    let Some(parent) = w.workspace.parent() else {
        return Ok(false);
    };
    if w.parent.is_none() || identity(parent).ok() != w.parent {
        return Ok(false);
    }
    match w.workspace.symlink_metadata() {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(true),
        Ok(m) if m.is_dir() => Ok(workspace_dir(root, &w.workspace)? != dir),
        _ => Ok(false),
    }
}

pub(super) fn reset(dir: &Path) -> Result<()> {
    let stamp = dir.join(MISSING);
    if present(&stamp)? {
        fs::remove_file(stamp)?;
    }
    Ok(())
}

// The atomic rename is the commit point. A crash during unlink leaves an
// identifiable, disposable tree. Never continue on a replaced directory.
pub(super) fn finish(dir: &Path, w: &mut Work) -> Result<()> {
    let old = dir.join(DISCARD);
    if !present(&old)? {
        return Ok(());
    }
    ensure!(
        Some(identity(&old)?) == w.owned
            && !present(&dir.join("target"))?
            && w.snapshot.is_none()
            && present(&dir.join(MISSING))?,
        "unknown discarded target"
    );
    for name in ["outputs.json", "active.json", "native.json", "publish.log"] {
        let p = dir.join(name);
        if present(&p)? {
            fs::remove_file(p)?;
        }
    }
    // Drop only the obsolete provider's records. Keep slot lock files:
    // other worktrees can be compiling against the same slot concurrently.
    let root = dir.parent().unwrap().parent().unwrap();
    policy_file(root, &w.policy)?;
    let local = root.join("local");
    let slots = local.join(&w.policy);
    if present(&slots)? {
        identity(&local)?;
        identity(&slots)?;
        for item in fs::read_dir(slots)? {
            let item = item?;
            if item.file_type()?.is_dir()
                && item
                    .file_name()
                    .to_str()
                    .is_some_and(|s| policy_file(root, s).is_ok())
            {
                let record = item.path().join(dir.file_name().unwrap());
                if record.symlink_metadata().is_ok_and(|m| m.is_file()) {
                    fs::remove_file(record)?;
                }
            }
        }
    }
    fs::remove_dir_all(old)?;
    w.owned = None;
    w.successful = false;
    w.deps_ready = false;
    write(&dir.join("state.json"), w)?;
    reset(dir)
}

pub(super) fn sweep(store: &Path, root: &Path, dry: bool) -> Result<()> {
    for (dir, prior) in entries(root)? {
        if read::<Policy>(&policy_file(root, &prior.policy)?)?
            .prune_missing
            .is_none()
            && !present(&dir.join(DISCARD))?
        {
            continue;
        }
        let lease = File::open(&dir)?;
        if lease.try_lock().is_err() {
            continue;
        }
        let mut w: Work = read(&dir.join("state.json"))?;
        let target = dir.join("target");
        if present(&dir.join(DISCARD))? {
            if !dry {
                let _guard = target_guard(&target, store)?;
                let Some(_io) = io_permit(&dir, false)? else {
                    continue;
                };
                finish(&dir, &mut w)?;
            }
            continue;
        }
        let Some(grace) = read::<Policy>(&policy_file(root, &w.policy)?)?.prune_missing else {
            continue;
        };
        if w.pinned
            || !w.successful
            || w.owned.is_none()
            || w.snapshot.is_some()
            || w.retired.is_some()
            || present(&dir.join("building"))?
            || present(&dir.join(PENDING))?
            || present(&dir.join("retiring"))?
            || !missing(root, &dir, &w)?
        {
            if !dry {
                reset(&dir)?;
            }
            continue;
        }
        if !present(&target)? || Some(identity(&target)?) != w.owned {
            continue;
        }
        removable(&target)?;
        let stamp = dir.join(MISSING);
        let now = now()?;
        let seen: u64 = if present(&stamp)? {
            read(&stamp)?
        } else {
            if !dry {
                write(&stamp, &now)?;
            }
            now
        };
        if now.saturating_sub(seen) < grace {
            println!(
                "missing={} since={seen} grace_s={grace}",
                w.workspace.display()
            );
            continue;
        }
        if dry {
            println!("prune_candidate={}", w.workspace.display());
            continue;
        }
        let Some(_io) = io_permit(&dir, false)? else {
            continue;
        };
        let _guard = target_guard(&target, store)?;
        if !missing(root, &dir, &w)? || Some(identity(&target)?) != w.owned {
            continue;
        }
        rename(&target, &dir.join(DISCARD))?;
        finish(&dir, &mut w)?;
        println!("pruned_missing={}", w.workspace.display());
    }
    Ok(())
}
