//! Mount-local read files. The catalog and pins, never the cache, authorize reads.
use super::{AtFlags, Disk, File, Result, at, ensure, format};
use format::PageKey;
use parking_lot::Mutex;
use std::{collections::VecDeque, ffi::CString, os::unix::fs::MetadataExt, sync::Arc};

const SHARDS: usize = 16;
const PER_SHARD: usize = 2;

pub(crate) struct ReadFile {
    pub file: File,
    key: PageKey,
    name: CString,
    dev: u64,
    ino: u64,
    expected: [u8; format::PAGE],
}

#[derive(Default)]
pub(super) struct Cache {
    shards: [Mutex<VecDeque<Arc<ReadFile>>>; SHARDS],
}

impl Cache {
    fn shard(&self, id: u64) -> &Mutex<VecDeque<Arc<ReadFile>>> {
        &self.shards[id as usize % SHARDS]
    }

    fn get(&self, id: u64) -> Option<Arc<ReadFile>> {
        let mut files = self.shard(id).lock();
        let index = files.iter().position(|r| r.key.id == id)?;
        if index != 0 {
            let entry = files.remove(index)?;
            files.push_front(entry);
        }
        files.front().cloned()
    }

    fn insert(&self, entry: Arc<ReadFile>) {
        let mut files = self.shard(entry.key.id).lock();
        // Simultaneous misses may each open and validate their own file.
        // The second pin owns its file independently until it drops.
        if files.iter().any(|r| r.key.id == entry.key.id) {
            return;
        }
        if files.len() == PER_SHARD {
            files.pop_back();
        }
        files.push_front(entry);
    }

    pub(super) fn remove(&self, id: u64) {
        self.shard(id).lock().retain(|r| r.key.id != id);
    }
}

impl Disk {
    // Called with a registered pin, outside all catalog and pin locks. A
    // failed open, changed name, or damaged page must fence the mount.
    pub(crate) fn reader(&self, key: PageKey) -> Result<Arc<ReadFile>> {
        if let Some(reader) = self.readers.get(key.id) {
            observe!("reader_hit", 1);
            ensure!(reader.key == key, "segment identity changed");
            // A cached fd alone could keep returning a valid but unlinked
            // inode. Check that the name still denotes that exact file.
            let st = timed!(
                "reader_stat",
                at::statat(
                    &self.dir(key.id)?,
                    reader.name.as_c_str(),
                    AtFlags::SYMLINK_NOFOLLOW
                )
            )?;
            ensure!(
                st.st_dev == reader.dev && st.st_ino == reader.ino,
                "segment file replaced"
            );
            timed!(
                "verify_page",
                format::check_page(&reader.file, &reader.expected)
            )?;
            return Ok(reader);
        }
        observe!("reader_miss", 1);
        let file = self.open_file(key.id, false)?;
        let meta = file.metadata()?;
        ensure!(meta.is_file(), "expected regular file");
        let expected = timed!("verify_page", {
            let expected = format::page(self.id, key);
            format::check_page(&file, &expected)?;
            expected
        });
        let reader = Arc::new(ReadFile {
            file,
            key,
            name: CString::new(super::name(key.id))?,
            dev: meta.dev(),
            ino: meta.ino(),
            expected,
        });
        self.readers.insert(reader.clone());
        Ok(reader)
    }
}
