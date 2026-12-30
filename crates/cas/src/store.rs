use crate::{
    Id, Options,
    pack::{Delta, Index},
    tree::{self, Entry, Kind, Source},
};
use anyhow::{Context, Result, ensure};
use bincode::Options as _;
use rayon::prelude::*;
use rustix::fs::{CWD, RenameFlags, renameat_with};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashSet},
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

#[derive(Serialize, Deserialize)]
struct Manifest {
    name: String,
    entries: Vec<Entry>,
    delta: Delta,
}

struct Snapshot {
    entries: Vec<Entry>,
    added: u64,
}

pub struct Store {
    root: PathBuf,
    _lock: File,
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

fn read_manifest(root: &Path, name: &str) -> Result<Manifest> {
    let bytes = fs::read(root.join(META))?;
    let (digest, body) = bytes.split_at_checked(32).context("short manifest")?;
    ensure!(
        blake3::hash(body).as_bytes() == digest,
        "manifest checksum mismatch"
    );
    let m: Manifest = bincode::DefaultOptions::new()
        .with_limit(body.len() as u64)
        .deserialize(body)?;
    ensure!(m.name == name, "snapshot name mismatch");
    tree::validate(&m.entries)?;
    Ok(m)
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
        let mut store = Store {
            root,
            _lock: lock,
            index: Index::default(),
            snapshots: BTreeMap::new(),
        };
        for entry in fs::read_dir(&store.root)? {
            let entry = entry?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| anyhow::anyhow!("invalid snapshot name"))?;
            if name == MARKER || name.starts_with(".stage-") {
                continue;
            }
            valid_name(&name)?;
            ensure!(entry.file_type()?.is_dir(), "unexpected store entry");
            let m =
                read_manifest(&entry.path(), &name).with_context(|| format!("loading {name}"))?;
            store.attach(m)?;
        }
        store.index.check()?;
        for s in store.snapshots.values() {
            store.totals(s)?;
        }
        Ok(store)
    }

    fn attach(&mut self, m: Manifest) -> Result<()> {
        let pack = File::open(self.root.join(&m.name).join(PACK))?;
        let added = pack.metadata()?.len();
        self.index.attach(pack, m.delta)?;
        self.snapshots.insert(
            m.name,
            Snapshot {
                entries: m.entries,
                added,
            },
        );
        Ok(())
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

    pub fn stats(&self) -> Result<()> {
        let mut logical = 0;
        let mut allocated =
            self.root.metadata()?.blocks() + self.root.join(MARKER).metadata()?.blocks();
        for (name, s) in &self.snapshots {
            logical += self.totals(s)?.1;
            let dir = self.root.join(name);
            allocated += dir.metadata()?.blocks()
                + dir.join(PACK).metadata()?.blocks()
                + dir.join(META).metadata()?.blocks();
        }
        println!(
            "snapshots={} logical_bytes={logical} allocated_bytes={}",
            self.snapshots.len(),
            allocated * 512
        );
        self.index.stats();
        Ok(())
    }

    fn new_name(&self, name: &str) -> Result<()> {
        valid_name(name)?;
        ensure!(
            !self.snapshots.contains_key(name),
            "snapshot already exists"
        );
        Ok(())
    }

    fn write<R: Read>(
        &mut self,
        name: &str,
        entries: Vec<Entry>,
        opt: &Options,
        open: impl Fn(&Entry, &Id) -> Result<R> + Sync,
        check: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let dest = self.root.join(name);
        let tmp = stage(&dest)?;
        let delta = self.index.build(
            File::create_new(tmp.path().join(PACK))?,
            &entries,
            opt,
            open,
        )?;
        check()?;
        let m = Manifest {
            name: name.to_owned(),
            entries,
            delta,
        };
        let mut bytes = vec![0; 32];
        bincode::DefaultOptions::new().serialize_into(&mut bytes, &m)?;
        let digest = blake3::hash(&bytes[32..]);
        bytes[..32].copy_from_slice(digest.as_bytes());
        persist(&tmp.path().join(META), &bytes)?;
        sync(tmp.path())?;
        publish(tmp, &dest)?;
        self.attach(m)?;
        self.report(name)
    }

    pub fn snapshot(&mut self, name: &str, root: &Path, opt: &Options) -> Result<()> {
        self.new_name(name)?;
        ensure!(
            !root.starts_with(&self.root) && !self.root.starts_with(root),
            "source and store must be disjoint"
        );
        let source = Source::new(root)?;
        self.write(
            name,
            source.entries()?,
            opt,
            |e, _| source.open(e),
            || source.check(),
        )
    }

    fn get(&self, name: &str) -> Result<&Snapshot> {
        self.snapshots.get(name).context("unknown snapshot")
    }

    pub fn verify(&self, name: Option<&str>) -> Result<()> {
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
        println!("verified_files={}", ids.len());
        Ok(())
    }

    fn output(&self, path: &Path) -> Result<PathBuf> {
        let dest = destination(path)?;
        ensure!(!dest.starts_with(&self.root), "destination inside store");
        Ok(dest)
    }

    pub fn restore(&self, name: &str, output: &Path) -> Result<()> {
        let s = self.get(name)?;
        let dest = self.output(output)?;
        let tmp = stage(&dest)?;
        tree::restore(tmp.path(), &s.entries, |id, f| self.index.copy(id, f))?;
        publish(tmp, &dest)?;
        println!("restored={name}");
        Ok(())
    }

    pub fn repack(&self, output: &Path, opt: &Options) -> Result<()> {
        let dest = self.output(output)?;
        let temp = stage(&dest)?;
        persist(&temp.path().join(MARKER), FORMAT)?;
        let mut new = Store::open(temp.path(), true)?;
        for (name, s) in &self.snapshots {
            new.write(
                name,
                s.entries.clone(),
                opt,
                |_, id| Ok(self.index.reader(id)),
                || Ok(()),
            )?;
        }
        new.verify(None)?;
        sync(temp.path())?;
        drop(new);
        publish(temp, &dest)
    }
}
