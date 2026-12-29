mod readers;
pub(crate) use readers::ReadFile;

use crate::{
    catalog::{Catalog, Segment},
    format,
    types::*,
};
use anyhow::{Context, Result, ensure};
use rustix::fs::{self as at, AtFlags, Mode, OFlags};
use std::{
    fs::{self, File},
    io::{Read, Write},
    path::{Path, PathBuf},
};

const DIR: OFlags = OFlags::DIRECTORY
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC);
const CREATE: OFlags = OFlags::CREATE.union(OFlags::EXCL).union(OFlags::RDWR);
fn file(dir: &File, name: &str, mode: OFlags) -> std::io::Result<File> {
    Ok(at::openat(
        dir,
        name,
        mode | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::from_raw_mode(0o600),
    )?
    .into())
}
fn name(id: u64) -> String {
    format!("{id:016x}.seg")
}

// A concurrent fork may briefly inherit the descriptor even with CLOEXEC.
// Closing just our descriptor would then leave the lock held until exec.
// Explicit unlock belongs only to the process that acquired this lock.
struct MountLock {
    file: File,
    owner: u32,
}

impl MountLock {
    fn acquire(file: File) -> Result<Self> {
        ensure!(file.metadata()?.is_file(), "bad lock file");
        file.try_lock().context("volume already in use")?;
        Ok(Self {
            file,
            owner: std::process::id(),
        })
    }
}

impl Drop for MountLock {
    fn drop(&mut self) {
        if self.owner == std::process::id() {
            // Closing the final descriptor still releases the kernel lock
            // if explicit unlock fails or the process is killed.
            let _ = self.file.unlock();
        }
    }
}

pub(crate) struct Disk {
    pub root: PathBuf,
    pub id: VolumeId,
    pub log: bool,
    root_dir: File,
    segments: File,
    readers: readers::Cache,
    writer: parking_lot::Mutex<std::collections::BTreeMap<u64, File>>,
    _lock: MountLock,
}

impl Disk {
    pub fn acquire(path: &Path, id: VolumeId, formatting: bool) -> Result<Self> {
        if formatting && !path.try_exists()? {
            fs::create_dir(path)?;
        }
        let mut log = false;
        let root_dir: File = at::open(path, DIR, Mode::empty())?.into();
        let root = path.canonicalize()?;
        if formatting {
            ensure!(
                fs::read_dir(&root)?.next().is_none(),
                "format needs an empty directory"
            );
        }
        let lock = file(
            &root_dir,
            "LOCK",
            if formatting { CREATE } else { OFlags::RDWR },
        )?;
        let lock = MountLock::acquire(lock)?;
        if formatting {
            fs::create_dir(root.join("segments"))?;
            for i in 0..256 {
                fs::create_dir(root.join("segments").join(format!("{i:02x}")))?;
            }
        } else {
            let mut label = file(&root_dir, "VOLUME", OFlags::RDONLY)?;
            ensure!(
                label.metadata()?.len() == format::PAGE as u64,
                "wrong volume label length"
            );
            let mut bytes = [0; format::PAGE];
            label.read_exact(&mut bytes)?;
            log = &bytes[..8] == b"OVVOL003";
            ensure!(bytes == format::label(id, log), "volume label mismatch");
            ensure!(
                fs::symlink_metadata(root.join("meta"))?.is_dir(),
                "bad database directory"
            );
        }
        let segments = file(&root_dir, "segments", DIR)?;
        if formatting {
            segments.sync_all()?;
        }
        Ok(Self {
            root,
            id,
            log,
            root_dir,
            segments,
            readers: readers::Cache::default(),
            writer: Default::default(),
            _lock: lock,
        })
    }
    pub fn finish_format(&self) -> Result<()> {
        file(&self.root_dir, "meta", DIR)?.sync_all()?;
        let mut label = file(&self.root_dir, "VOLUME", CREATE)?;
        label.write_all(&format::label(self.id, self.log))?;
        label.sync_all()?;
        self.root_dir.sync_all()?;
        File::open(self.root.parent().context("invalid volume path")?)?.sync_all()?;
        Ok(())
    }
    fn dir(&self, sid: u64) -> Result<File> {
        Ok(file(&self.segments, &format!("{:02x}", sid as u8), DIR)?)
    }
    pub fn available(&self) -> Result<u64> {
        let stats = at::fstatvfs(&self.segments)?;
        Ok(stats.f_bavail.saturating_mul(stats.f_frsize))
    }
    pub fn create(&self, s: &Segment) -> Result<File> {
        fault!(BeforeCreate);
        let mut f = file(&self.dir(s.id)?, &name(s.id), CREATE)?;
        fault!(Created);
        write_segment!(Page, &mut f, &format::page(self.id, s.into()));
        Ok(f)
    }
    pub fn sync_new(&self, f: &File, sid: u64) -> Result<()> {
        fault!(BeforeFileSync);
        timed!("sync_all", f.sync_all()).with_context(|| format!("sync segment {sid}"))?;
        fault!(FileSynced);
        let dir = self.dir(sid)?;
        fault!(BeforeCreateDirSync);
        timed!("sync_dir", dir.sync_all())?;
        fault!(CreateDirSynced);
        Ok(())
    }
    fn open_file(&self, sid: u64, write: bool) -> Result<File> {
        let f = timed!(
            "openat",
            file(
                &self.dir(sid)?,
                &name(sid),
                if write { OFlags::RDWR } else { OFlags::RDONLY },
            )
        )?;
        Ok(f)
    }
    pub fn open(&self, s: &Segment, write: bool) -> Result<File> {
        let f = self.open_file(s.id, write)?;
        ensure!(f.metadata()?.is_file(), "expected regular file");
        timed!("verify_page", format::verify_page(&f, self.id, s))?;
        Ok(f)
    }
    // Only the writer owning this segment takes its descriptor. Its path, identity
    // page and EOF must still agree before every new append.
    pub fn append_file(&self, s: &Segment) -> Result<File> {
        use std::os::unix::fs::MetadataExt;
        let cached = if self.log {
            self.writer.lock().remove(&s.id)
        } else {
            None
        };
        if let Some(f) = cached {
            let id = s.id;
            let meta = f.metadata()?;
            let st = at::statat(&self.dir(id)?, name(id), AtFlags::SYMLINK_NOFOLLOW)?;
            ensure!(
                meta.dev() == st.st_dev && meta.ino() == st.st_ino,
                "active segment replaced"
            );
            timed!("verify_page", format::verify_page(&f, self.id, s))?;
            observe!("writer_hit", 1);
            return Ok(f);
        }
        self.open(s, true)
    }

    pub fn cache_writer(&self, id: u64, f: File) {
        self.writer.lock().insert(id, f);
    }

    pub fn retain_writers(&self, active: &[Option<u64>]) {
        self.writer
            .lock()
            .retain(|id, _| active.contains(&Some(*id)));
    }

    fn check_remnant(&self, dir: &File, s: &Segment) -> Result<bool> {
        let mut f = match file(dir, &name(s.id), OFlags::RDONLY) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(e.into()),
        };
        let meta = f.metadata()?;
        ensure!(meta.is_file(), "invalid segment entry");
        let n = meta.len().min(format::PAGE as u64) as usize;
        ensure!(n == format::PAGE || s.slots == 0, "short published segment");
        let mut h = vec![0; n];
        f.read_exact(&mut h)?;
        ensure!(
            format::page(self.id, s.into()).starts_with(&h),
            "foreign or malformed segment"
        );
        Ok(true)
    }

    pub fn inventory(
        &self,
        c: &Catalog,
        later: impl Fn(u64) -> Result<Option<Segment>>,
    ) -> Result<()> {
        let base = self.root.join("segments");
        ensure!(
            fs::read_dir(&base)?.count() == 256,
            "unexpected segment directories"
        );
        for i in 0..256 {
            let dir = self.dir(i)?;
            for entry in fs::read_dir(base.join(format!("{i:02x}")))? {
                let entry = entry?;
                let n = entry.file_name();
                let n = n.to_str().context("non-UTF8 entry")?;
                let sid = u64::from_str_radix(
                    n.strip_suffix(".seg").context("unknown segment file")?,
                    16,
                )?;
                ensure!(
                    n == name(sid) && sid % 256 == i && entry.file_type()?.is_file(),
                    "foreign segment path"
                );
                // Concurrent creates reserve a strictly newer ID before the
                // file appears. Never exempt an unknown path by ID alone.
                let newer;
                let s = if sid > c.header.high {
                    newer = later(sid)?.context("unregistered segment, possible rollback")?;
                    &newer
                } else {
                    c.segments
                        .get(&sid)
                        .context("unregistered segment, possible rollback")?
                };
                ensure!(
                    self.check_remnant(&dir, s)?,
                    "segment vanished during audit"
                );
            }
        }
        Ok(())
    }
    pub fn unlink(&self, s: &Segment) -> Result<()> {
        // An obsolete segment cannot admit another pin. Reap checked zero.
        self.readers.remove(s.id);
        let dir = self.dir(s.id)?;
        if self.check_remnant(&dir, s)? {
            fault!(BeforeUnlink);
            at::unlinkat(&dir, name(s.id), AtFlags::empty())?;
            fault!(Unlinked);
        }
        fault!(BeforeUnlinkDirSync);
        timed!("sync_dir", dir.sync_all())?;
        fault!(UnlinkDirSynced);
        Ok(())
    }
}

#[cfg(test)]
#[test]
fn duplicated_descriptor_does_not_extend_mount_ownership() -> Result<()> {
    use crate::{Uuid, Volume};
    let dir = tempfile::tempdir()?;
    let volume = VolumeId {
        cluster: Uuid::new_v4(),
        disk: Uuid::new_v4(),
        generation: 1,
    };
    let session = Session {
        volume,
        incarnation: 1,
        mount: 1,
    };
    let v = Volume::format(dir.path(), session)?;
    // A concurrent fork can retain this open file description until exec.
    let inherited = v.disk._lock.file.try_clone()?;
    assert!(Volume::inspect(dir.path(), volume).is_err());
    drop(v);
    let owner = Disk::acquire(dir.path(), volume, false)?;
    drop(inherited);
    assert!(Volume::inspect(dir.path(), volume).is_err());
    drop(owner);
    Volume::inspect(dir.path(), volume)?;
    Ok(())
}
