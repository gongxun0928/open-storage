//! Separate inode identity and per-path metadata from immutable content IDs.
use crate::Id;
use anyhow::{Context, Result, bail, ensure};
use rayon::prelude::*;
use rustix::fs::{Mode, OFlags, ResolveFlags, openat2};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    ffi::OsStr,
    fs::{self, File, Metadata},
    os::unix::{
        ffi::OsStrExt,
        fs::{MetadataExt, PermissionsExt, symlink},
    },
    path::{Component, Path},
    time::{Duration, SystemTime},
};

#[derive(Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct Entry {
    path: Vec<u8>,
    mode: u32,
    seconds: i64,
    nanos: u32,
    pub kind: Kind,
}

#[derive(Serialize, Deserialize, Clone, PartialEq, Eq)]
pub enum Kind {
    Directory,
    File(Id),
    HardLink(Vec<u8>),
    SymLink(Vec<u8>),
}

pub fn path(bytes: &[u8]) -> &Path {
    Path::new(OsStr::from_bytes(bytes))
}

impl Entry {
    pub fn path(&self) -> &Path {
        path(&self.path)
    }
    fn attributes(&self, f: &File) -> Result<()> {
        let secs = Duration::from_secs(self.seconds.unsigned_abs());
        let t = if self.seconds < 0 {
            SystemTime::UNIX_EPOCH.checked_sub(secs)
        } else {
            SystemTime::UNIX_EPOCH.checked_add(secs)
        };
        let t = t
            .and_then(|t| t.checked_add(Duration::from_nanos(self.nanos.into())))
            .context("invalid mtime")?;
        f.set_modified(t)?;
        f.set_permissions(fs::Permissions::from_mode(self.mode & 0o777))?;
        Ok(())
    }
}

// Compare before hashing and again after all reads, including directories.
// This catches common races, but is not a filesystem-wide snapshot.
#[derive(PartialEq, Eq)]
struct Stamp(u64, u64, u64, i64, i64, i64, i64, u32);
fn stamp(m: &Metadata) -> Stamp {
    Stamp(
        m.dev(),
        m.ino(),
        m.len(),
        m.mtime(),
        m.mtime_nsec(),
        m.ctime(),
        m.ctime_nsec(),
        m.mode(),
    )
}

fn inventory(root: &Path) -> Result<Vec<(Entry, Stamp)>> {
    let mut out = Vec::new();
    let mut inodes: HashMap<_, Vec<u8>> = HashMap::new();
    let mut stack = vec![root.to_owned()];
    while let Some(p) = stack.pop() {
        let meta = p.symlink_metadata()?;
        let relative = p.strip_prefix(root)?.as_os_str().as_bytes().to_vec();
        let kind = if meta.is_dir() {
            let mut children = fs::read_dir(&p)?
                .map(|e| e.map(|e| e.path()))
                .collect::<std::io::Result<Vec<_>>>()?;
            children.sort_unstable();
            stack.extend(children.into_iter().rev());
            Kind::Directory
        } else if meta.is_file() {
            match inodes.entry((meta.dev(), meta.ino())) {
                std::collections::hash_map::Entry::Occupied(e) => Kind::HardLink(e.get().clone()),
                std::collections::hash_map::Entry::Vacant(e) => {
                    e.insert(relative.clone());
                    Kind::File([0; 32])
                }
            }
        } else if meta.is_symlink() {
            Kind::SymLink(fs::read_link(&p)?.as_os_str().as_bytes().to_vec())
        } else {
            bail!("unsupported special file {p:?}");
        };
        out.push((
            Entry {
                path: relative,
                mode: meta.mode() & 0o777,
                seconds: meta.mtime(),
                nanos: meta.mtime_nsec() as u32,
                kind,
            },
            stamp(&meta),
        ));
    }
    ensure!(
        matches!(out[0].0.kind, Kind::Directory),
        "expected a directory"
    );
    Ok(out)
}

// Reject path aliases, missing parents, traversing a symlink, and forward links.
pub fn validate(entries: &[Entry]) -> Result<()> {
    let mut names = HashSet::new();
    let mut dirs = HashSet::new();
    let mut files = HashSet::new();
    ensure!(!entries.is_empty(), "missing root");
    for (i, e) in entries.iter().enumerate() {
        let p = e.path();
        ensure!(names.insert(p), "duplicate path");
        if i == 0 {
            ensure!(
                e.path.is_empty() && matches!(e.kind, Kind::Directory),
                "invalid root"
            );
        } else {
            ensure!(
                e.path
                    .split(|&b| b == b'/')
                    .all(|s| !s.is_empty() && s != b"." && s != b".." && !s.contains(&0)),
                "invalid path {p:?}"
            );
            ensure!(
                dirs.contains(p.parent().context("no parent")?),
                "invalid parent {p:?}"
            );
        }
        match &e.kind {
            Kind::Directory => {
                dirs.insert(p);
            }
            Kind::File(_) => {
                files.insert(p);
            }
            Kind::HardLink(target) => ensure!(files.contains(path(target)), "invalid hard link"),
            Kind::SymLink(target) => {
                // Allow leading ../ within the tree. Reject .. after a
                // named component, which might itself be another symlink.
                let mut depth = p.components().count() - 1;
                for c in path(target).components() {
                    match c {
                        Component::Normal(_) => depth = 0,
                        Component::CurDir => {}
                        Component::ParentDir if depth > 0 => depth -= 1,
                        _ => {
                            bail!("symlink must be relative and stay below the source root: {p:?}")
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

pub struct Source<'a> {
    path: &'a Path,
    root: File,
    items: Vec<(Entry, Stamp)>,
}

impl<'a> Source<'a> {
    pub fn new(root: &'a Path) -> Result<Self> {
        Ok(Self {
            path: root,
            root: File::open(root)?,
            items: inventory(root)?,
        })
    }
    pub fn open(&self, e: &Entry) -> Result<File> {
        let f = File::from(openat2(
            &self.root,
            e.path(),
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK,
            Mode::empty(),
            ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS,
        )?);
        ensure!(f.metadata()?.is_file(), "source changed");
        Ok(f)
    }
    pub fn entries(&self) -> Result<Vec<Entry>> {
        let mut entries: Vec<_> = self.items.iter().map(|(e, _)| e.clone()).collect();
        validate(&entries)?;
        entries.par_iter_mut().zip(&self.items).try_for_each(
            |(e, (_, expected))| -> Result<()> {
                if matches!(e.kind, Kind::File(_)) {
                    let f = self
                        .open(e)
                        .with_context(|| format!("opening {:?}", e.path()))?;
                    ensure!(
                        stamp(&f.metadata()?) == *expected,
                        "source changed {:?}",
                        e.path()
                    );
                    e.kind = Kind::File(
                        *blake3::Hasher::new()
                            .update_reader(&f)?
                            .finalize()
                            .as_bytes(),
                    );
                }
                Ok(())
            },
        )?;
        Ok(entries)
    }
    pub fn check(&self) -> Result<()> {
        ensure!(
            inventory(self.path)? == self.items,
            "source changed during snapshot"
        );
        Ok(())
    }
}

pub fn restore(
    root: &Path,
    entries: &[Entry],
    copy: impl Fn(&Id, &mut File) -> Result<()> + Sync,
) -> Result<()> {
    validate(entries)?;
    for e in entries {
        if matches!(e.kind, Kind::Directory) && !e.path.is_empty() {
            fs::create_dir(root.join(e.path()))?;
        }
    }
    entries.par_iter().try_for_each(|e| -> Result<()> {
        if let Kind::File(id) = &e.kind {
            let mut file = File::create_new(root.join(e.path()))?;
            copy(id, &mut file).with_context(|| format!("restoring {:?}", e.path()))?;
            e.attributes(&file)?;
        }
        Ok(())
    })?;
    for e in entries {
        match &e.kind {
            Kind::HardLink(target) => fs::hard_link(root.join(path(target)), root.join(e.path()))?,
            Kind::SymLink(target) => symlink(path(target), root.join(e.path()))?,
            _ => {}
        }
    }
    // Children affect directory mtimes. Set these only after the last link.
    for e in entries
        .iter()
        .rev()
        .filter(|e| matches!(e.kind, Kind::Directory))
    {
        e.attributes(&File::open(root.join(e.path()))?)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detect_changed_contents_and_directory_membership() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("file");
        fs::write(&file, b"first").unwrap();
        let first = Source::new(dir.path()).unwrap();
        first.entries().unwrap();
        first.check().unwrap();
        fs::write(&file, b"changed").unwrap();
        assert!(first.entries().is_err());
        assert!(first.check().is_err());

        let second = Source::new(dir.path()).unwrap();
        let renamed = dir.path().join("renamed");
        fs::rename(&file, &renamed).unwrap();
        assert!(second.check().is_err());
        let third = Source::new(dir.path()).unwrap();
        fs::remove_file(&renamed).unwrap();
        assert!(third.check().is_err());
    }
}
