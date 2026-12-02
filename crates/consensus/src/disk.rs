use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    path::{Path, PathBuf},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrashPoint {
    WalTail,
    BeforeRename,
    AfterRename,
    BeforeDirSync,
    AfterDirSync,
    BeforePurge,
    AfterPurge,
}

/// A hook returning an error simulates process death. Discard the store and reopen.
#[derive(Clone, Default)]
pub struct Faults {
    #[cfg(any(test, feature = "fault-injection"))]
    point: Option<CrashPoint>,
}
impl Faults {
    #[cfg(any(test, feature = "fault-injection"))]
    pub fn at(point: CrashPoint) -> Self {
        Self { point: Some(point) }
    }
    pub(crate) fn check(&self, _point: CrashPoint) -> io::Result<()> {
        #[cfg(any(test, feature = "fault-injection"))]
        if self.point == Some(_point) {
            return Err(io::Error::other(format!("injected crash at {_point:?}")));
        }
        Ok(())
    }
}

pub(crate) fn numbered(dir: &Path, prefix: &str) -> io::Result<Vec<(u64, PathBuf)>> {
    let mut files = vec![];
    for file in fs::read_dir(dir)? {
        let file = file?;
        if let Some(n) = file
            .file_name()
            .to_str()
            .and_then(|s| s.strip_prefix(prefix))
            .and_then(|s| s.parse().ok())
        {
            files.push((n, file.path()));
        }
    }
    files.sort_by_key(|(n, _)| *n);
    Ok(files)
}

pub(crate) struct Wal {
    dir: PathBuf,
    number: u64,
    file: File,
    limit: u64,
    pub faults: Faults,
}
impl Wal {
    pub fn open(
        dir: &Path,
        limit: u64,
        faults: Faults,
        mut replay: impl FnMut(&[u8]) -> io::Result<()>,
    ) -> io::Result<Self> {
        fs::create_dir_all(dir)?;
        let files = numbered(dir, "wal-")?;
        let number = files.last().map_or(0, |(n, _)| *n);
        for (id, path) in files {
            let mut file = OpenOptions::new().read(true).write(true).open(path)?;
            let size = file.metadata()?.len();
            let mut offset = 0;
            while offset < size {
                let mut h = [0; 8];
                if size - offset >= 8 {
                    file.read_exact(&mut h)?;
                    let len = u32::from_be_bytes(h[..4].try_into().unwrap());
                    if u64::from(len) <= size - offset - 8 {
                        let mut record = vec![0; len as usize];
                        file.read_exact(&mut record)?;
                        if crc32fast::hash(&record)
                            == u32::from_be_bytes(h[4..].try_into().unwrap())
                        {
                            replay(&record)?;
                            offset += 8 + u64::from(len);
                            continue;
                        }
                        if offset + 8 + u64::from(len) != size {
                            return Err(io::Error::other("interior WAL corruption"));
                        }
                    }
                }
                if id != number {
                    return Err(io::Error::other("invalid sealed WAL segment"));
                }
                file.set_len(offset)?;
                file.sync_data()?;
                break;
            }
        }
        let file = Self::segment(dir, number)?;
        Ok(Self {
            dir: dir.into(),
            number,
            file,
            limit,
            faults,
        })
    }
    fn segment(dir: &Path, number: u64) -> io::Result<File> {
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join(format!("wal-{number:020}")))?;
        File::open(dir)?.sync_all()?;
        Ok(file)
    }
    pub fn append(&mut self, record: &[u8], checkpoint: bool) -> io::Result<()> {
        let len = u32::try_from(record.len()).map_err(io::Error::other)?;
        let used = self.file.metadata()?.len();
        if used > 0 && (checkpoint || used + 8 + u64::from(len) > self.limit) {
            self.number += 1;
            self.file = Self::segment(&self.dir, self.number)?;
        }
        self.file.write_all(&len.to_be_bytes())?;
        self.file
            .write_all(&crc32fast::hash(record).to_be_bytes())?;
        if let Err(crash) = self.faults.check(CrashPoint::WalTail) {
            self.file.write_all(&record[..record.len() / 2])?;
            self.file.sync_data()?;
            return Err(crash);
        }
        self.file.write_all(record)?;
        self.file.sync_data()?;
        if checkpoint {
            for (n, path) in numbered(&self.dir, "wal-")? {
                if n < self.number {
                    fs::remove_file(path)?;
                }
            }
            File::open(&self.dir)?.sync_all()?;
        }
        Ok(())
    }
}
pub(crate) fn snapshot(dir: &Path, index: u64, data: &[u8], faults: &Faults) -> io::Result<()> {
    let target = dir.join(format!("snapshot-{index}"));
    let tmp = target.with_extension("tmp");
    let mut file = File::create(&tmp)?;
    file.write_all(data)?;
    file.sync_all()?;
    faults.check(CrashPoint::BeforeRename)?;
    fs::rename(tmp, target)?;
    faults.check(CrashPoint::AfterRename)?;
    faults.check(CrashPoint::BeforeDirSync)?;
    File::open(dir)?.sync_all()?;
    faults.check(CrashPoint::AfterDirSync)?;
    // Once the new name is durable, older snapshots are no longer needed for recovery.
    for (old_index, path) in numbered(dir, "snapshot-")? {
        if old_index < index {
            fs::remove_file(path)?;
        }
    }
    Ok(())
}
