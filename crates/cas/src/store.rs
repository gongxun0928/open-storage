use crate::{
    Options, SnapshotReport,
    pack::{Delta, Index},
    tree::{self, Entry, Kind, Scan, Source},
};
use anyhow::{Context, Result, ensure};
use bincode::Options as _;
use rayon::prelude::*;
use rustix::fs::{CWD, RenameFlags, renameat_with};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    fs::{self, File},
    io::{self, Read, Write},
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
};
use tempfile::TempDir;

const FORMAT: &[u8] = b"open-cas-v1\n";
const MARKER: &str = ".open-cas";
const PACK: &str = "data.pack";
const META: &str = "manifest";
const V2: &[u8] = b"\xffCAS2";
const LIVE: &str = ".live";
const DELETED: &str = ".deleted-";
const STATUS: &str = ".maintenance";

mod maintenance;
pub use maintenance::{maintain, wait};

#[derive(Serialize, Deserialize)]
struct Manifest {
    name: String,
    entries: Vec<Entry>,
    delta: Delta,
}

struct Snapshot {
    entries: Vec<Entry>,
    scan: Option<Scan>,
    added: u64,
}

pub struct Store {
    root: PathBuf,
    data: PathBuf,
    lock: File,
    writable: bool,
    deleted: BTreeSet<String>,
    index: Index,
    snapshots: BTreeMap<String, Snapshot>,
}

fn valid_name(name: &str) -> Result<()> {
    ensure!(
        (1..=128).contains(&name.len())
            && !name.starts_with('.')
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b)),
        "expected a snapshot name of 1..128 ASCII letters, digits, dots, underscores or hyphens without a leading dot"
    );
    Ok(())
}

fn sync(path: &Path) -> Result<()> {
    File::open(path)?.sync_all()?;
    Ok(())
}

fn destination(path: &Path) -> Result<PathBuf> {
    let parent = path.parent().context("missing parent")?;
    let dir = fs::canonicalize(if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    })?;
    let result = dir.join(path.file_name().context("expected a new directory name")?);
    match result.symlink_metadata() {
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
        Ok(_) => anyhow::bail!("destination already exists: {result:?}"),
    }
    Ok(result)
}

fn stage(dest: &Path) -> Result<TempDir> {
    Ok(tempfile::Builder::new()
        .prefix(".stage-")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(dest.parent().unwrap())?)
}

fn publish(temp: TempDir, dest: &Path) -> Result<()> {
    renameat_with(CWD, temp.path(), CWD, dest, RenameFlags::NOREPLACE)?;
    let _ = temp.keep();
    sync(dest.parent().unwrap())
}

fn persist(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut f = File::create_new(path)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    Ok(())
}

fn read_manifest(root: &Path, name: &str) -> Result<(Manifest, Option<Scan>)> {
    let bytes = fs::read(root.join(META))?;
    let (digest, body) = bytes.split_at_checked(32).context("short manifest")?;
    ensure!(
        blake3::hash(body).as_bytes() == digest,
        "manifest checksum mismatch"
    );
    let codec = bincode::DefaultOptions::new().with_limit(body.len() as u64);
    // V1 starts with a name length <= 128, so 0xff is unambiguous.
    let (m, scan): (Manifest, Option<Scan>) = match body.strip_prefix(V2) {
        Some(payload) => codec.deserialize(payload)?,
        None => (codec.deserialize(body)?, None),
    };
    ensure!(m.name == name, "snapshot name mismatch");
    tree::validate(&m.entries)?;
    Ok((m, scan))
}

fn catalog(data: &Path) -> Result<BTreeSet<String>> {
    let mut names = BTreeSet::new();
    for entry in fs::read_dir(data)? {
        let entry = entry?;
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| anyhow::anyhow!("invalid snapshot name"))?;
        if name == MARKER || name == STATUS || name.starts_with(".stage-") {
            continue;
        }
        valid_name(name.strip_prefix(DELETED).unwrap_or(&name))?;
        ensure!(entry.file_type()?.is_dir(), "unexpected store entry");
        names.insert(name);
    }
    Ok(names)
}

impl Store {
    pub fn init(root: &Path) -> Result<()> {
        let dest = destination(root)?;
        let tmp = stage(&dest)?;
        persist(&tmp.path().join(MARKER), FORMAT)?;
        sync(tmp.path())?;
        publish(tmp, &dest)
    }

    pub fn open(path: &Path, exclusive: bool) -> Result<Self> {
        let root = fs::canonicalize(path).context("store not found, use init first")?;
        let mut lock = File::open(root.join(MARKER)).context("not an open-cas store")?;
        if exclusive {
            lock.lock()?
        } else {
            lock.lock_shared()?
        }
        let mut magic = Vec::new();
        lock.read_to_end(&mut magic)?;
        ensure!(magic == FORMAT, "unexpected store format");
        let live = root.join(LIVE);
        let data = if live.try_exists()? {
            live
        } else {
            root.clone()
        };
        let mut store = Store {
            root,
            data,
            lock,
            writable: exclusive,
            deleted: BTreeSet::new(),
            index: Index::default(),
            snapshots: BTreeMap::new(),
        };
        for dir in catalog(&store.data)? {
            let name = dir.strip_prefix(DELETED).unwrap_or(&dir);
            let (m, scan) = read_manifest(&store.data.join(&dir), name)
                .with_context(|| format!("loading {name}"))?;
            let pack = File::open(store.data.join(&dir).join(PACK))?;
            let added = pack.metadata()?.len();
            store.index.attach(pack, m.delta)?;
            store.new_name(name)?;
            if dir == name {
                store.snapshots.insert(
                    m.name,
                    Snapshot {
                        entries: m.entries,
                        scan,
                        added,
                    },
                );
            } else {
                // A live snapshot can still depend on this pack and its recipes.
                store.deleted.insert(m.name);
            }
        }
        store.index.check()?;
        for s in store.snapshots.values() {
            store.totals(s)?;
        }
        Ok(store)
    }

    fn totals(&self, s: &Snapshot) -> Result<(usize, u64)> {
        let mut count = 0;
        let mut bytes = 0;
        for e in &s.entries {
            if let Kind::File(id) = e.kind {
                bytes += self.index.size(&id)?;
                count += 1;
            }
        }
        Ok((count, bytes))
    }

    /// Logical bytes to materialize, excluding hard links. Deleted snapshots
    /// are not available for restore, even if their packs still exist.
    pub fn snapshot_size(&self, name: &str) -> Result<Option<u64>> {
        self.snapshots
            .get(name)
            .map(|s| self.totals(s).map(|(_, bytes)| bytes))
            .transpose()
    }

    fn report(&self, name: &str) -> Result<()> {
        let s = &self.snapshots[name];
        let (files, logical) = self.totals(s)?;
        println!(
            "snapshot={name} files={files} logical_bytes={logical} added_pack_bytes={}",
            s.added
        );
        Ok(())
    }

    pub fn list(&self) -> Result<()> {
        self.snapshots.keys().try_for_each(|name| self.report(name))
    }

    pub fn id(&self, name: &str, path: &Path) -> Result<()> {
        let entries = &self.get(name)?.entries;
        let find = |p: &Path| {
            entries
                .iter()
                .find(|e| e.path() == p)
                .context("unknown file")
        };
        let mut entry = find(path)?;
        if let Kind::HardLink(target) = &entry.kind {
            entry = find(tree::path(target))?;
        }
        let Kind::File(id) = entry.kind else {
            anyhow::bail!("expected a regular file")
        };
        println!("{}", blake3::Hash::from(id));
        Ok(())
    }

    fn allocated(&self) -> Result<u64> {
        let mut blocks =
            self.root.metadata()?.blocks() + self.root.join(MARKER).metadata()?.blocks();
        if self.root != self.data {
            blocks += self.data.metadata()?.blocks();
        }
        if let Ok(m) = self.root.join(STATUS).metadata() {
            blocks += m.blocks();
        }
        for dir in self.names() {
            let dir = self.data.join(dir);
            blocks += dir.metadata()?.blocks()
                + dir.join(PACK).metadata()?.blocks()
                + dir.join(META).metadata()?.blocks();
        }
        Ok(blocks * 512)
    }

    fn names(&self) -> BTreeSet<String> {
        self.snapshots
            .keys()
            .cloned()
            .chain(self.deleted.iter().map(|n| format!("{DELETED}{n}")))
            .collect()
    }

    pub fn stats(&self) -> Result<()> {
        let mut logical = 0;
        for s in self.snapshots.values() {
            logical += self.totals(s)?.1;
        }
        println!(
            "snapshots={} logical_bytes={logical} allocated_bytes={} deleted_snapshots={}",
            self.snapshots.len(),
            self.allocated()?,
            self.deleted.len()
        );
        let ids = self
            .snapshots
            .values()
            .flat_map(|s| &s.entries)
            .filter_map(|e| {
                if let Kind::File(id) = e.kind {
                    Some(id)
                } else {
                    None
                }
            });
        self.index.stats(ids);
        Ok(())
    }

    pub fn delete(&self, name: &str) -> Result<()> {
        ensure!(self.writable, "delete requires an exclusive store lock");
        self.get(name)?;
        renameat_with(
            CWD,
            self.data.join(name),
            CWD,
            self.data.join(format!("{DELETED}{name}")),
            RenameFlags::NOREPLACE,
        )?;
        sync(&self.data)?;
        println!("deleted={name} run_gc_to_reclaim=true");
        Ok(())
    }

    pub fn new_name(&self, name: &str) -> Result<()> {
        valid_name(name)?;
        ensure!(
            !self.snapshots.contains_key(name) && !self.deleted.contains(name),
            "snapshot exists or is pending GC"
        );
        Ok(())
    }

    fn write(
        &mut self,
        name: &str,
        entries: Vec<Entry>,
        scan: Option<Scan>,
        build: impl FnOnce(&Index, File, &[Entry]) -> Result<Delta>,
    ) -> Result<()> {
        let dest = self.data.join(name);
        let tmp = stage(&dest)?;
        let delta = build(
            &self.index,
            File::create_new(tmp.path().join(PACK))?,
            &entries,
        )?;
        let m = Manifest {
            name: name.to_owned(),
            entries,
            delta,
        };
        let mut bytes = vec![0; 32];
        bytes.extend_from_slice(V2);
        bincode::DefaultOptions::new().serialize_into(&mut bytes, &(&m, &scan))?;
        let digest = blake3::hash(&bytes[32..]);
        bytes[..32].copy_from_slice(digest.as_bytes());
        persist(&tmp.path().join(META), &bytes)?;
        let pack = File::open(tmp.path().join(PACK))?;
        let added = pack.metadata()?.len();
        self.index.attach(pack, m.delta)?;
        sync(tmp.path())?;
        publish(tmp, &dest)?;
        self.snapshots.insert(
            m.name,
            Snapshot {
                entries: m.entries,
                scan,
                added,
            },
        );
        Ok(())
    }

    pub fn snapshot(
        &mut self,
        name: &str,
        root: &Path,
        opt: &Options,
        full: bool,
    ) -> Result<SnapshotReport> {
        self.snapshot_filtered(name, root, opt, full, |_| true)
    }

    /// Select relative paths before descending into directories or resolving
    /// hard links. A rejected directory excludes the whole subtree.
    pub fn snapshot_filtered(
        &mut self,
        name: &str,
        root: &Path,
        opt: &Options,
        full: bool,
        include: impl Fn(&Path) -> bool + Sync,
    ) -> Result<SnapshotReport> {
        ensure!(self.writable, "snapshot requires an exclusive store lock");
        self.new_name(name)?;
        let root = root.canonicalize()?;
        let root = root.as_path();
        ensure!(
            !root.starts_with(&self.root) && !self.root.starts_with(root),
            "source and store must be disjoint"
        );
        let source = Source::filtered(root, &include)?;
        let previous = self
            .snapshots
            .values()
            .filter(|_| !full)
            .filter_map(|s| Some((s.scan.as_ref()?, s.entries.as_slice())));
        let (entries, scan, stats) = source.entries(previous)?;
        self.write(name, entries, Some(scan), |index, pack, entries| {
            let delta = index.build(pack, entries, opt, |e, _| source.open(e))?;
            source.check()?;
            Ok(delta)
        })?;
        let snapshot = self.get(name)?;
        let (files, logical_bytes) = self.totals(snapshot)?;
        Ok(SnapshotReport {
            scan: stats,
            files,
            logical_bytes,
            added_pack_bytes: snapshot.added,
        })
    }

    /// Rehash a live tree and compare paths, contents, links and metadata
    /// with a published snapshot before releasing a disposable build cache.
    pub fn check_source(&self, name: &str, path: &Path) -> Result<()> {
        let source = Source::new(path)?;
        let (entries, _, _) = source.entries(std::iter::empty())?;
        ensure!(
            self.get(name)?.entries == entries,
            "target changed since snapshot"
        );
        source.check()
    }

    fn get(&self, name: &str) -> Result<&Snapshot> {
        self.snapshots.get(name).context("unknown snapshot")
    }

    pub fn verify(&self, name: Option<&str>) -> Result<usize> {
        let mut ids = HashSet::new();
        let mut files = Vec::new();
        let snapshots: Vec<_> = match name {
            Some(n) => vec![self.get(n)?],
            None => self.snapshots.values().collect(),
        };
        for s in snapshots {
            for e in &s.entries {
                if let Kind::File(id) = e.kind
                    && ids.insert(id)
                {
                    files.push((e.path(), id));
                }
            }
        }
        files.par_iter().try_for_each(|(path, id)| {
            self.index
                .copy(id, io::sink())
                .with_context(|| format!("checking {path:?}"))
        })?;
        Ok(ids.len())
    }

    fn output(&self, path: &Path) -> Result<PathBuf> {
        let dest = destination(path)?;
        ensure!(!dest.starts_with(&self.root), "destination inside store");
        Ok(dest)
    }

    pub fn restore(&self, name: &str, output: &Path) -> Result<()> {
        self.restore_with_links(name, output, |_, _| Ok(false))
    }

    /// Stream one ordinary snapshot entry after checking its manifest identity.
    /// The caller stages the result privately until the pack reader verifies it.
    pub fn copy_file(
        &self,
        name: &str,
        path: &Path,
        expected: &crate::SnapshotFile,
        out: impl Write,
    ) -> Result<()> {
        ensure!(
            self.files(name)?
                .any(|(p, file)| p == path && file == *expected),
            "snapshot file identity changed"
        );
        self.index.copy(&expected.id, out)
    }

    pub fn files(&self, name: &str) -> Result<impl Iterator<Item = (&Path, crate::SnapshotFile)>> {
        Ok(self
            .get(name)?
            .entries
            .iter()
            .filter_map(|e| Some((e.path(), e.file()?))))
    }

    /// A trusted materializer can supply verified read-only links in the
    /// staging directory. A miss uses the normal checked pack reader.
    pub fn restore_with_links(
        &self,
        name: &str,
        output: &Path,
        link: impl Fn(&Path, &Path) -> Result<bool> + Sync,
    ) -> Result<()> {
        let s = self.get(name)?;
        let dest = self.output(output)?;
        let tmp = stage(&dest)?;
        tree::restore(tmp.path(), &s.entries, |id, f| self.index.copy(id, f), link)?;
        publish(tmp, &dest)?;
        Ok(())
    }

    fn rebuild(&self, dir: &Path, options: Option<&Options>) -> Result<()> {
        persist(&dir.join(MARKER), FORMAT)?;
        let mut new = Store::open(dir, true)?;
        for (name, s) in &self.snapshots {
            // A maintenance retry may already have prepared this immutable
            // snapshot. The gate prevents name reuse between attempts.
            if new.snapshots.contains_key(name) {
                continue;
            }
            new.write(
                name,
                s.entries.clone(),
                s.scan.clone(),
                |index, pack, entries| match options {
                    Some(opt) => index.build(pack, entries, opt, |_, id| Ok(self.index.reader(id))),
                    None => index.retain(&self.index, pack, entries),
                },
            )?;
        }
        drop(new);
        // Re-open the serialized manifests as a fresh reader would.
        let persisted = Store::open(dir, false)?;
        ensure!(
            persisted.snapshots.keys().eq(self.snapshots.keys()),
            "incomplete generation"
        );
        persisted.verify(None)?;
        sync(dir)
    }

    pub fn repack(&self, output: &Path, opt: &Options) -> Result<()> {
        let dest = self.output(output)?;
        let temp = stage(&dest)?;
        self.rebuild(temp.path(), Some(opt))?;
        publish(temp, &dest)
    }
}
