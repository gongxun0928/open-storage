//! Only one maintenance process may rebuild a store at a time. Ordinary
//! snapshots and readers use the marker lock and can run during the rebuild.
use super::*;
use std::{
    io::{BufRead, BufReader},
    os::unix::process::CommandExt,
    process::{Command, Stdio},
};

fn control(root: &Path) -> Result<File> {
    ensure!(
        fs::read(root.join(MARKER))? == FORMAT,
        "not an open-cas store"
    );
    Ok(File::open(root)?)
}

fn status(root: &Path, line: &str) -> Result<()> {
    let mut tmp = tempfile::Builder::new()
        .prefix(".stage-")
        .tempfile_in(root)?;
    writeln!(tmp, "{line}")?;
    tmp.as_file().sync_all()?;
    tmp.persist(root.join(STATUS))?;
    sync(root)
}

pub fn wait(root: &Path) -> Result<()> {
    let gate = control(root)?;
    gate.lock_shared()?;
    let msg = fs::read_to_string(root.join(STATUS)).context("no maintenance job")?;
    ensure!(
        msg.starts_with("done "),
        "maintenance incomplete: {}",
        msg.trim()
    );
    print!("{msg}");
    Ok(())
}

pub fn maintain(
    root: &Path,
    compact: bool,
    background: bool,
    worker: bool,
    jobs: usize,
) -> Result<()> {
    let action = if compact { "compact" } else { "gc" };
    if background {
        // The worker acknowledges only after acquiring the maintenance gate.
        // This makes an immediate 'wait' safe even on a busy machine.
        let mut child = Command::new(std::env::current_exe()?)
            .arg("--store")
            .arg(root)
            .arg("--jobs")
            .arg(jobs.to_string())
            .arg(action)
            .arg("--worker")
            .process_group(0)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap()).read_line(&mut line)?;
        if line.trim() != "ready" {
            child.wait()?;
            anyhow::bail!("cannot start maintenance, check store and active jobs");
        }
        println!("started={action} pid={}", child.id());
        return Ok(());
    }

    let gate = control(root)?;
    gate.try_lock().context("maintenance already running")?;
    status(
        root,
        &format!("running {action} pid={}", std::process::id()),
    )?;
    if worker {
        writeln!(io::stdout().lock(), "ready")?;
    }
    let result = rebuild(root, compact);
    let message = match &result {
        Ok((before, after, retries)) => {
            format!("done {action} before_bytes={before} after_bytes={after} retries={retries}")
        }
        Err(e) => format!("failed {action}: {e:#}"),
    };
    status(root, &message)?;
    result?;
    if !worker {
        println!("{message}");
    }
    Ok(())
}

fn rebuild(root: &Path, compact: bool) -> Result<(u64, u64, usize)> {
    let policy = compact.then_some(Options {
        cdc: true,
        zstd: true,
    });
    let mut prepared: Option<(TempDir, BTreeSet<String>)> = None;
    for retry in 0..3 {
        let old = Store::open(root, false)?;
        let before = old.allocated()?;
        if !compact && old.deleted.is_empty() {
            return Ok((before, before, retry));
        }
        let dest = old.root.join(LIVE);
        let tmp = match prepared.take() {
            // Reuse all completed packs after additions. Re-evaluate the
            // subset *after* reacquiring the marker lock, since more deletes
            // might have landed between attempts.
            Some((tmp, names)) if names.is_subset(&old.names()) => tmp,
            _ => stage(&dest)?,
        };
        old.lock.unlock()?;
        // All recipes and immutable pack FDs are pinned by old. Foreground
        // deletes rename directories only, so even a racing delete is safe.
        old.rebuild(tmp.path(), policy.as_ref())?;
        fs::remove_file(tmp.path().join(MARKER))?;
        sync(tmp.path())?;
        old.lock.lock()?;
        if let Some(pending) = old.publish_generation(tmp, &dest)? {
            prepared = Some((pending, old.names()));
            continue;
        }
        drop(old);
        let after = Store::open(root, false)?.allocated()?;
        return Ok((before, after, retry));
    }
    anyhow::bail!("store changed during all three attempts, retry when quieter")
}

impl Store {
    fn publish_generation(&self, tmp: TempDir, dest: &Path) -> Result<Option<TempDir>> {
        // While the gate is held, names cannot be recycled. The only possible
        // changes are new names and one-way renames to tombstones.
        let names = self.names();
        if names != catalog(&self.data)? {
            return Ok(Some(tmp));
        }
        if self.data == self.root {
            // First maintenance of a flat v1/v2 store. Publish the new layout
            // durably before unlinking any of the old files.
            publish(tmp, dest)?;
            for name in names {
                let dir = self.root.join(name);
                fs::remove_file(dir.join(PACK))?;
                fs::remove_file(dir.join(META))?;
                fs::remove_dir(dir)?;
            }
        } else {
            renameat_with(CWD, tmp.path(), CWD, dest, RenameFlags::EXCHANGE)?;
            let retired = tmp.keep();
            // On fsync failure leave both trees intact for recovery.
            sync(&self.root)?;
            fs::remove_dir_all(retired)?;
        }
        sync(&self.root)?;
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn append_during_maintenance_reuses_prepared_packs_and_copies_new_bytes() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().join("store");
        let src = tmp.path().join("tree");
        fs::create_dir(&src)?;
        Store::init(&root)?;
        let opts = Options {
            cdc: false,
            zstd: false,
        };
        fs::write(src.join("x"), b"shared")?;
        let mut original = Store::open(&root, true)?;
        original.snapshot("first", &src, &opts, false)?;
        let dest = root.join(LIVE);
        let candidate = stage(&dest)?;
        original.lock.unlock()?;
        original.rebuild(candidate.path(), None)?;
        fs::remove_file(candidate.path().join(MARKER))?;
        let first_pack = candidate.path().join("first").join(PACK);
        let ino = first_pack.metadata()?.ino();
        fs::write(src.join("y"), b"new")?;
        Store::open(&root, true)?.snapshot("second", &src, &opts, false)?;
        original.lock.lock()?;
        let pending = original.publish_generation(candidate, &dest)?.unwrap();
        drop(original);
        let current = Store::open(&root, true)?;
        current.rebuild(pending.path(), None)?;
        assert_eq!(first_pack.metadata()?.ino(), ino);
        fs::remove_file(pending.path().join(MARKER))?;
        assert!(current.publish_generation(pending, &dest)?.is_none());
        drop(current);
        let final_store = Store::open(&root, false)?;
        assert_eq!(final_store.verify(Some("second"))?, 2);
        assert_eq!(final_store.get("second")?.added, 3);
        Ok(())
    }

    #[test]
    fn stale_generation_cannot_override_a_concurrent_create_or_delete() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().join("store");
        let src = tmp.path().join("tree");
        fs::create_dir(&src)?;
        fs::write(src.join("x"), b"x")?;
        Store::init(&root)?;
        for create in [true, false] {
            let old = Store::open(&root, false)?;
            let dest = root.join(LIVE);
            let candidate = stage(&dest)?;
            old.lock.unlock()?;
            old.rebuild(candidate.path(), None)?;
            {
                let mut writer = Store::open(&root, true)?;
                if create {
                    writer.snapshot(
                        "added",
                        &src,
                        &Options {
                            cdc: false,
                            zstd: false,
                        },
                        false,
                    )?;
                } else {
                    writer.delete("added")?;
                }
            }
            old.lock.lock()?;
            assert!(old.publish_generation(candidate, &dest)?.is_some());
            drop(old);
            let current = Store::open(&root, false)?;
            assert_eq!(current.get("added").is_ok(), create);
        }
        Ok(())
    }
}
