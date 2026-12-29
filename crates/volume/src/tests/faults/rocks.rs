//! Damage copies of a crashed, fully published SWAP. Each case owns its
//! files. The parent holds an independent witness and never repairs the DB.
use super::*;
use crate::tests::wal;
use anyhow::{Context, ensure};
use std::{io, path::PathBuf};

#[derive(Clone, Copy, Debug)]
enum Damage {
    Flip,
    Tear,
    Missing,
    Footer,
}

fn clone_tree(from: &Path, to: &Path) -> Result<()> {
    fs::create_dir(to)?;
    for entry in fs::read_dir(from)? {
        let e = entry?;
        let dst = to.join(e.file_name());
        if e.file_type()?.is_dir() {
            clone_tree(&e.path(), &dst)?;
        } else {
            ensure!(e.file_type()?.is_file(), "unexpected non-file");
            fs::copy(e.path(), dst)?;
        }
    }
    Ok(())
}

fn essential(root: &Path) -> Result<BTreeMap<PathBuf, Vec<u8>>> {
    let mut files = BTreeMap::new();
    for i in 1..=3 {
        let p = segment(root, i);
        files.insert(p.clone(), fs::read(p)?);
    }
    for entry in fs::read_dir(root.join("meta"))? {
        let p = entry?.path();
        let n = p.file_name().unwrap().to_str().unwrap();
        if n == "CURRENT"
            || n.starts_with("MANIFEST-")
            || n.ends_with(".sst")
            || n.ends_with(".log")
        {
            files.insert(p.clone(), fs::read(p)?);
        }
    }
    Ok(files)
}

fn damage(path: &Path, kind: Damage) -> Result<()> {
    let mut bytes = fs::read(path)?;
    let n = bytes.len();
    ensure!(n > 12, "fixture too small");
    match kind {
        Damage::Missing => return Ok(fs::remove_file(path)?),
        Damage::Flip => bytes[12] ^= 0x40,
        Damage::Footer => bytes[n - 1] ^= 0x20,
        Damage::Tear => bytes.truncate(n - 1),
    }
    fs::write(path, bytes)?;
    fs::File::open(path)?.sync_all()?;
    Ok(())
}

fn reject(root: &Path, label: &str) -> Result<()> {
    let next = permit(2, &[3], &[1, 2, 4])?;
    let before = essential(root)?;
    let results = [
        ("inspect", Volume::inspect(root, next.session.volume).err()),
        ("open", Volume::open(root, next).err()),
    ];
    eprintln!(
        "{label} inspect rejected={} open rejected={}",
        results[0].1.is_some(),
        results[1].1.is_some()
    );
    for (stage, error) in results {
        let error = error.with_context(|| format!("{label} unexpectedly accepted at {stage}"))?;
        ensure!(
            error.downcast_ref::<rocksdb::Error>().is_some()
                || error.to_string() == "invalid RocksDB descriptor"
                || error.to_string().contains("missing volume header")
                || error
                    .downcast_ref::<io::Error>()
                    .is_some_and(|e| e.kind() == io::ErrorKind::NotFound),
            "{label} unexpected rejection at {stage}: {error:#}"
        );
        if stage == "open" {
            eprintln!("isolation {label} -> {error:#}");
        }
    }
    ensure!(essential(root)? == before, "changed evidence after {label}");
    Ok(())
}

fn make_fixture(flush: bool) -> Result<()> {
    let v = setup_gc(Path::new("vol"))?;
    v.compact_with(&[1, 2], || {
        v.terminate(grant(1))?;
        Ok(())
    })?;
    if flush {
        v.db.flush()?;
    }
    v.db.flush_wal(true)?;
    ensure!(
        v.db.live_files()?.len() == usize::from(flush),
        "unexpected SST fixture"
    );
    fault::crash_now()?;
    Ok(())
}

#[test]
fn damaged_database() -> Result<()> {
    if let Some(idx) = runner::child_step()? {
        return make_fixture(idx == 1);
    }
    let mut issues = Vec::new();
    for flush in [false, true] {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().join("vol");
        runner::crash(
            &root,
            "tests::faults::rocks::damaged_database",
            usize::from(flush),
        )?;
        let clean = tmp.path().join("control");
        clone_tree(&root, &clean)?;
        verify_gc(&clean, SwappedFiles(0), 1)?;
        let db = root.join("meta");
        let files = if flush {
            let name = fs::read_to_string(db.join("CURRENT"))?;
            ensure!(
                name.trim().starts_with("MANIFEST-") && !name.contains('/'),
                "bad fixture pointer"
            );
            let sst = fs::read_dir(&db)?
                .collect::<io::Result<Vec<_>>>()?
                .into_iter()
                .map(|e| e.path())
                .find(|p| p.extension().is_some_and(|ext| ext == "sst"))
                .context("missing fixture SST")?;
            vec![
                ("MANIFEST", db.join(name.trim())),
                ("SST", sst),
                ("CURRENT", db.join("CURRENT")),
            ]
        } else {
            vec![("WAL", wal(&root)?)]
        };
        for (name, original) in files {
            for kind in [Damage::Flip, Damage::Tear, Damage::Missing, Damage::Footer] {
                if matches!(kind, Damage::Footer) && name != "SST" {
                    continue;
                }
                let case = tempfile::tempdir()?;
                let volume = case.path().join("copy");
                clone_tree(&root, &volume)?;
                let path = volume.join("meta").join(original.file_name().unwrap());
                damage(&path, kind)?;
                let label = format!("{name}/{kind:?}");
                if let Err(e) = reject(&volume, &label) {
                    issues.push(format!("{label}: {e:#}"));
                }
            }
        }
    }
    ensure!(issues.is_empty(), "{}", issues.join("\n"));
    Ok(())
}

/// Exercise the actual engine's block padding and continuation records.
#[test]
fn intact_large_descriptor_opens() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path();
    let v = setup_gc(root)?;
    let db = root.join("meta");
    let mut floor = 0;
    let mut size = 0;
    while floor < 512 && size < 65536 {
        floor += 1;
        v.advance_floor(v.session(), 1, floor)?;
        v.db.flush()?;
        let name = fs::read_to_string(db.join("CURRENT"))?;
        size = fs::metadata(db.join(name.trim()))?.len();
    }
    ensure!(
        size >= 65536,
        "expected a multi-block MANIFEST, found {size} bytes"
    );
    eprintln!("healthy descriptor {size} bytes after {floor} flushes");
    drop(v);
    let mut next = permit(2, &[1, 3], &[2, 4])?;
    next.expected.floors.insert(1, floor);
    let expected = next.expected.clone();
    let v = Volume::open(root, next)?;
    check_live(&v, &expected)
}
