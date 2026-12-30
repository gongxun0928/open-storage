//! First successful build in each profile. Only seal Cargo-reported outputs.
//! Each inode lives in one or more private build directories, never in a
//! permanent pool. The local compiler output cache may still miss independently.
use super::{Work, active, entries, identity, io_permit, present, read, write};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashSet},
    fs::{self, File, Permissions},
    io,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
};

const INDEX: &str = "outputs.json";
#[derive(Serialize, Deserialize, Clone, PartialEq, Eq)]
struct Spec {
    digest: [u8; 32],
    mode: u32,
}
type Index = BTreeMap<PathBuf, Spec>;

fn alias(p: &Path) -> Option<PathBuf> {
    let mut parts = p.iter();
    let profile = parts.next()?.to_str()?;
    if !matches!(profile, "debug" | "release") || parts.next()? != "build" {
        return None;
    }
    let (pkg, id) = parts.next()?.to_str()?.rsplit_once('-')?;
    if pkg.is_empty()
        || !pkg
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
        || id.len() != 16
        || !id.bytes().all(|b| b.is_ascii_hexdigit())
        || parts.next()? != "build-script-build"
        || parts.next().is_some()
    {
        return None;
    }
    Some(p.with_file_name(format!("build_script_build-{id}")))
}

fn eligible(p: &Path) -> bool {
    (active::eligible(p) && p.extension().is_some_and(|s| s == "rlib")) || alias(p).is_some()
}

pub(super) fn select(paths: &mut HashSet<PathBuf>, target: &Path, msg: &Value) {
    if msg["reason"] != "compiler-artifact" {
        return;
    }
    let Some(id) = msg["package_id"].as_str() else {
        return;
    };
    let script = msg["target"]["kind"][0] == "custom-build" && id.starts_with("registry+");
    let local = id.starts_with("path+")
        && matches!(msg["target"]["kind"][0].as_str(), Some("lib" | "rlib"));
    if !script && !local {
        return;
    }
    if let Some(files) = msg["filenames"].as_array() {
        for file in files.iter().filter_map(Value::as_str) {
            if let Ok(rel) = Path::new(file).strip_prefix(target)
                && eligible(rel)
                && script == alias(rel).is_some()
            {
                paths.insert(rel.to_owned());
            }
        }
    }
}

fn index(dir: &Path) -> Result<Index> {
    let path = dir.join(INDEX);
    if !present(&path)? {
        return Ok(Index::new());
    }
    let records: Index = read(&path)?;
    ensure!(
        records
            .iter()
            .all(|(p, s)| eligible(p) && s.mode <= 0o777 && s.mode & 0o200 != 0),
        "invalid output index"
    );
    Ok(records)
}

fn digest(path: &Path) -> Result<[u8; 32]> {
    Ok(blake3::Hasher::new()
        .update_reader(File::open(path)?)?
        .finalize()
        .into())
}

fn checked(path: &Path, spec: &Spec) -> Result<()> {
    let m = path.symlink_metadata()?;
    ensure!(
        m.is_file()
            && m.mode() & 0o777 == spec.mode & !0o222
            && path.canonicalize()? == path
            && digest(path)? == spec.digest,
        "unexpected shared output {path:?}"
    );
    Ok(())
}

struct Candidate {
    rel: PathBuf,
    spec: Spec,
    file: File,
    peer: Option<tempfile::TempDir>,
    size: u64,
}

fn candidate(target: &Path, rel: &Path, peers: &[(PathBuf, Index)]) -> Result<Candidate> {
    let path = target.join(rel);
    let m = path.symlink_metadata()?;
    ensure!(
        m.is_file() && path.canonicalize()? == path && m.mode() & 0o200 != 0,
        "not a private file"
    );
    if let Some(second) = alias(rel) {
        let other = target.join(second).symlink_metadata()?;
        ensure!(
            m.nlink() == 2 && (m.dev(), m.ino()) == (other.dev(), other.ino()),
            "unrecognized script aliases"
        );
    } else {
        ensure!(m.nlink() == 1, "other hard links")
    }
    let file = File::open(&path)?;
    let spec = Spec {
        digest: digest(&path)?,
        mode: m.mode() & 0o777,
    };
    for (base, idx) in peers {
        if idx.get(rel) != Some(&spec) {
            continue;
        }
        let source = base.join(rel);
        let tmp = tempfile::tempdir_in(path.parent().unwrap())?;
        let link = tmp.path().join("file");
        // Pin the exact inode before checking its bytes. A peer may detach
        // or disappear at any point. Never move a newer mtime into this tree.
        if fs::hard_link(&source, &link).is_err()
            || checked(&link, &spec).is_err()
            || link.metadata()?.modified()? > m.modified()?
        {
            continue;
        }
        if alias(rel).is_some() {
            fs::hard_link(&link, tmp.path().join("alias"))?;
        }
        return Ok(Candidate {
            rel: rel.into(),
            spec,
            file,
            peer: Some(tmp),
            size: m.len(),
        });
    }
    Ok(Candidate {
        rel: rel.into(),
        spec,
        file,
        peer: None,
        size: m.len(),
    })
}

pub(super) fn publish(dir: &Path, w: &Work, paths: &HashSet<PathBuf>) -> Result<()> {
    if paths.is_empty() {
        return Ok(());
    }
    let mut idx = index(dir)?;
    // Do not rehash a hot tree or move an edited artifact back in time.
    let fresh: Vec<_> = paths
        .iter()
        .filter(|p| eligible(p) && !idx.keys().any(|q| q.iter().next() == p.iter().next()))
        .collect();
    if fresh.is_empty() {
        return Ok(());
    }
    let _io = io_permit(dir, true)?;
    let target = dir.join("target");
    ensure!(Some(identity(&target)?) == w.owned, "target changed");
    let root = dir.parent().unwrap().parent().unwrap();
    let peers: Vec<_> = entries(root)?
        .into_iter()
        .filter(|(d, v)| d != dir && v.policy == w.policy && v.owned.is_some())
        .filter_map(|(d, _)| Some((d.join("target"), index(&d).ok()?)))
        .collect();
    let staged: Vec<_> = fresh
        .iter()
        .filter_map(|p| candidate(&target, p, &peers).ok())
        .collect();
    for c in &staged {
        idx.insert(c.rel.clone(), c.spec.clone());
    }
    write(&dir.join(INDEX), &idx)?;
    let (mut libs, mut scripts, mut bytes) = (0, 0, 0);
    for c in staged {
        if let Some(tmp) = c.peer {
            fs::rename(tmp.path().join("file"), target.join(&c.rel))?;
            if let Some(other) = alias(&c.rel) {
                fs::rename(tmp.path().join("alias"), target.join(other))?;
                scripts += 1;
            } else {
                libs += 1;
            }
            bytes += c.size;
        } else {
            c.file
                .set_permissions(Permissions::from_mode(c.spec.mode & !0o222))?;
        }
    }
    eprintln!("cargo-cas: linked_local={libs} linked_scripts={scripts} output_bytes={bytes}");
    Ok(())
}

// Rustc is about to replace a specific library or a custom-build executable.
// Check both Cargo names, including the case of an interrupted publication.
pub(super) fn detach(dir: &Path, rel: &Path) -> Result<bool> {
    if !eligible(rel) {
        return Ok(false);
    }
    let target = dir.join("target");
    let other = alias(rel);
    let files = std::iter::once(rel)
        .chain(other.as_deref())
        .map(|p| target.join(p));
    if !files
        .clone()
        .any(|p| p.symlink_metadata().is_ok_and(|m| m.mode() & 0o222 == 0))
    {
        return Ok(false);
    }
    let idx = index(dir)?;
    let Some(spec) = idx.get(rel) else {
        return Ok(false);
    };
    let w: Work = read(&dir.join("state.json"))?;
    ensure!(Some(identity(&target)?) == w.owned, "target changed");
    for path in files {
        if present(&path)? && path.symlink_metadata()?.mode() & 0o222 == 0 {
            checked(&path, spec)?;
            fs::remove_file(path)?;
        }
    }
    Ok(true)
}

pub(super) fn privatize(dir: &Path) -> Result<()> {
    if !present(&dir.join(INDEX))? {
        return Ok(());
    }
    for (rel, spec) in index(dir)? {
        for p in std::iter::once(rel.clone()).chain(alias(&rel)) {
            let path = dir.join("target").join(p);
            if !present(&path)? || path.symlink_metadata()?.mode() & 0o222 != 0 {
                continue;
            }
            checked(&path, &spec)?;
            let mut tmp =
                tempfile::NamedTempFile::new_in(path.parent().context("missing parent")?)?;
            let mut f = File::open(&path)?;
            io::copy(&mut f, &mut tmp)?;
            tmp.as_file().set_modified(f.metadata()?.modified()?)?;
            tmp.as_file()
                .set_permissions(Permissions::from_mode(spec.mode))?;
            tmp.persist(path)?;
        }
    }
    fs::remove_file(dir.join(INDEX))?;
    Ok(())
}
