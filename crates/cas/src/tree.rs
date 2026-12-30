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

/// Identity and metadata of one ordinary file in a verified manifest.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotFile {
    pub id: [u8; 32],
    pub mode: u32,
    pub seconds: i64,
    pub nanos: u32,
}

pub fn path(bytes: &[u8]) -> &Path {
    Path::new(OsStr::from_bytes(bytes))
}

impl Entry {
    pub fn file(&self) -> Option<SnapshotFile> {
        let Kind::File(id) = self.kind else {
            return None;
        };
        Some(SnapshotFile {
            id,
            mode: self.mode,
            seconds: self.seconds,
            nanos: self.nanos,
        })
    }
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
#[derive(PartialEq, Eq, Serialize, Deserialize, Clone, Copy, Hash)]
struct Stamp {
    device: u64,
    inode: u64,
    len: u64,
    mtime: i64,
    mtime_ns: i64,
    ctime: i64,
    ctime_ns: i64,
    mode: u32,
}
fn stamp(m: &Metadata) -> Stamp {
    Stamp {
        device: m.dev(),
        inode: m.ino(),
        len: m.len(),
        mtime: m.mtime(),
        mtime_ns: m.mtime_nsec(),
        ctime: m.ctime(),
        ctime_ns: m.ctime_nsec(),
        mode: m.mode(),
    }
}

// The list is paired with regular files in manifest order, excluding hard links.
// It is an optimization for trusted local trees, never used by verify or restore.
#[derive(Clone, Serialize, Deserialize)]
pub struct Scan {
    source: Id,
    stamps: Vec<Stamp>,
}

impl Scan {
    fn source(root: &Path, stamp: &Stamp) -> Id {
        let mut hash = blake3::Hasher::new();
        hash.update(&stamp.device.to_le_bytes());
        hash.update(&stamp.inode.to_le_bytes());
        hash.update(root.as_os_str().as_bytes());
        *hash.finalize().as_bytes()
    }
}

type Include<'a> = &'a (dyn Fn(&Path) -> bool + Sync);

fn inventory(root: &Path, include: Include<'_>) -> Result<Vec<(Entry, Stamp)>> {
    let mut out = Vec::new();
    let mut inodes: HashMap<_, Vec<u8>> = HashMap::new();
    let mut stack = vec![root.to_owned()];
    while let Some(p) = stack.pop() {
        let relative = p.strip_prefix(root)?;
        if !relative.as_os_str().is_empty() && !include(relative) {
            continue;
        }
        let meta = p.symlink_metadata()?;
        let relative = relative.as_os_str().as_bytes().to_vec();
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

pub struct ScanStats {
    pub hashed_files: usize,
    pub reused_files: usize,
    pub hashed_bytes: u64,
}

impl std::fmt::Display for ScanStats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "hashed_files={} reused_files={} hashed_bytes={}",
            self.hashed_files, self.reused_files, self.hashed_bytes
        )
    }
}

pub struct Source<'a> {
    path: &'a Path,
    include: Include<'a>,
    root: File,
    items: Vec<(Entry, Stamp)>,
}

impl<'a> Source<'a> {
    pub fn new(root: &'a Path) -> Result<Self> {
        Self::filtered(root, &|_| true)
    }
    pub fn filtered(root: &'a Path, include: Include<'a>) -> Result<Self> {
        Ok(Self {
            path: root,
            include,
            root: File::open(root)?,
            items: inventory(root, include)?,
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
    pub fn entries<'b>(
        &self,
        previous: impl Iterator<Item = (&'b Scan, &'b [Entry])>,
    ) -> Result<(Vec<Entry>, Scan, ScanStats)> {
        let source = Scan::source(self.path, &self.items[0].1);
        let mut known = HashMap::new();
        for (scan, entries) in previous.filter(|(scan, _)| scan.source == source) {
            let mut stamps = scan.stamps.iter();
            for e in entries {
                if let Kind::File(id) = e.kind {
                    let stamp = stamps.next().context("incomplete scan index")?;
                    known.insert((e.path(), stamp), id);
                }
            }
            ensure!(stamps.next().is_none(), "long scan index");
        }

        let mut entries: Vec<_> = self.items.iter().map(|(e, _)| e.clone()).collect();
        validate(&entries)?;
        let mut stamps = Vec::new();
        let mut hashed_bytes = 0;
        let mut misses = Vec::new();
        for (entry, (_, stamp)) in entries.iter_mut().zip(&self.items) {
            if matches!(entry.kind, Kind::File(_)) {
                stamps.push(*stamp);
                if let Some(id) = known.get(&(entry.path(), stamp)) {
                    entry.kind = Kind::File(*id);
                } else {
                    hashed_bytes += stamp.len;
                    misses.push((entry, stamp));
                }
            }
        }
        let hashed = misses.len();
        misses
            .into_par_iter()
            .try_for_each(|(e, expected)| -> Result<()> {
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
                Ok(())
            })?;
        let stats = ScanStats {
            hashed_files: hashed,
            reused_files: stamps.len() - hashed,
            hashed_bytes,
        };
        Ok((entries, Scan { source, stamps }, stats))
    }
    pub fn check(&self) -> Result<()> {
        ensure!(
            inventory(self.path, self.include)? == self.items,
            "source changed during snapshot"
        );
        Ok(())
    }
}

pub fn restore(
    root: &Path,
    entries: &[Entry],
    copy: impl Fn(&Id, &mut File) -> Result<()> + Sync,
    link: impl Fn(&Path, &Path) -> Result<bool> + Sync,
) -> Result<()> {
    validate(entries)?;
    for e in entries {
        if matches!(e.kind, Kind::Directory) && !e.path.is_empty() {
            fs::create_dir(root.join(e.path()))?;
        }
    }
    entries.par_iter().try_for_each(|e| -> Result<()> {
        if let Kind::File(id) = &e.kind {
            let dest = root.join(e.path());
            if link(e.path(), &dest)? {
                return Ok(());
            }
            let mut file = File::create_new(dest)?;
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
    fn filter_prunes_before_hard_link_resolution_and_rechecks_selected_files() {
        let dir = tempfile::tempdir().unwrap();
        let excluded = dir.path().join("a");
        fs::create_dir(&excluded).unwrap();
        fs::write(excluded.join("original"), b"seed").unwrap();
        let included = dir.path().join("b");
        fs::hard_link(excluded.join("original"), &included).unwrap();
        let source = Source::filtered(dir.path(), &|p| p != Path::new("a")).unwrap();
        let (entries, _, stats) = source.entries(std::iter::empty()).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(stats.hashed_files, 1);
        assert!(matches!(entries[1].kind, Kind::File(_)));
        fs::write(excluded.join("unrelated"), b"other").unwrap();
        source.check().unwrap();
        fs::write(included, b"changed").unwrap();
        assert!(source.check().is_err());
    }

    #[test]
    fn detect_changed_contents_and_directory_membership() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("file");
        fs::write(&file, b"first").unwrap();
        let first = Source::new(dir.path()).unwrap();
        first.entries(std::iter::empty()).unwrap();
        first.check().unwrap();
        fs::write(&file, b"changed").unwrap();
        assert!(first.entries(std::iter::empty()).is_err());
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
