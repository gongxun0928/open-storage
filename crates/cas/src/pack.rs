//! One append-only pack per snapshot. No read-modify-write of existing packs.
use crate::{
    Id, Options,
    tree::{Entry, Kind},
};
use anyhow::{Context, Result, ensure};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    fs::File,
    io::{self, BufWriter, Cursor, Read, Write},
    os::unix::fs::FileExt,
    sync::{Arc, LazyLock, Mutex},
};

const WINDOW: usize = 8 << 20;
const MIN: usize = 16 << 10;
const MAX: usize = 256 << 10;

// Gear selects a boundary with probability 1/65536 per byte after MIN.
// The minimum, maximum and data distribution also affect average size.
fn cut(data: &[u8]) -> usize {
    static GEAR: LazyLock<[u64; 256]> = LazyLock::new(|| {
        std::array::from_fn(|i| {
            u64::from_le_bytes(blake3::hash(&[i as u8]).as_bytes()[..8].try_into().unwrap())
        })
    });
    let end = data.len().min(MAX);
    let mut h = 0u64;
    let gear = &*GEAR;
    for (i, &b) in data[MIN.min(end)..end].iter().enumerate() {
        h = h.wrapping_shl(1).wrapping_add(gear[b as usize]);
        if h & 0xffff == 0 {
            return MIN + i + 1;
        }
    }
    end
}

#[derive(Serialize, Deserialize)]
pub struct Delta {
    blocks: Vec<Block>,
    files: Vec<Recipe>,
}

#[derive(Serialize, Deserialize)]
struct Block {
    id: Id,
    raw: u32,
    // Smaller than raw iff this is a Zstd frame.
    stored: u32,
}

#[derive(Serialize, Deserialize)]
struct Recipe {
    id: Id,
    parts: Vec<Id>,
}

struct Location {
    file: Arc<File>,
    at: u64,
    block: Block,
}

impl Location {
    fn read(&self) -> Result<Vec<u8>> {
        let mut bytes = vec![0; self.block.stored as usize];
        self.file.read_exact_at(&mut bytes, self.at)?;
        let data = if self.block.stored < self.block.raw {
            zstd::bulk::decompress(&bytes, self.block.raw as usize)?
        } else {
            bytes
        };
        ensure!(
            data.len() == self.block.raw as usize
                && blake3::hash(&data).as_bytes() == &self.block.id,
            "pack checksum mismatch at offset {}",
            self.at
        );
        Ok(data)
    }
}

#[derive(Default)]
pub struct Index {
    blocks: HashMap<Id, Location>,
    files: HashMap<Id, Vec<Id>>,
}

// Repack streams each old recipe while retaining at most one decoded block.
pub struct BlockReader<'a> {
    index: &'a Index,
    parts: std::slice::Iter<'a, Id>,
    current: Cursor<Vec<u8>>,
}

impl Read for BlockReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.current.position() == self.current.get_ref().len() as u64 {
            let Some(id) = self.parts.next() else {
                return Ok(0);
            };
            self.current = Cursor::new(self.index.blocks[id].read().map_err(io::Error::other)?);
        }
        self.current.read(buf)
    }
}

struct Output {
    file: BufWriter<File>,
    ids: HashSet<Id>,
    blocks: Vec<Block>,
}
impl Output {
    fn finish(mut self, files: Vec<Recipe>) -> Result<Delta> {
        self.file.flush()?;
        self.file.get_ref().sync_all()?;
        Ok(Delta {
            blocks: self.blocks,
            files,
        })
    }

    fn write(&mut self, id: Id, raw: usize, data: &[u8]) -> Result<()> {
        if self.ids.insert(id) {
            self.file.write_all(data)?;
            self.blocks.push(Block {
                id,
                raw: raw as u32,
                stored: data.len() as u32,
            });
        }
        Ok(())
    }
}

impl Index {
    pub fn attach(&mut self, file: File, delta: Delta) -> Result<()> {
        let file = Arc::new(file);
        let mut at = 0;
        for block in delta.blocks {
            ensure!(
                block.stored > 0 && block.stored <= block.raw && block.raw as usize <= WINDOW,
                "invalid block sizes"
            );
            let len = block.stored as u64;
            let loc = Location {
                file: file.clone(),
                at,
                block,
            };
            ensure!(
                self.blocks.insert(loc.block.id, loc).is_none(),
                "duplicate stored block"
            );
            at += len;
        }
        ensure!(file.metadata()?.len() == at, "pack length mismatch");
        for f in delta.files {
            ensure!(
                self.files.insert(f.id, f.parts).is_none(),
                "duplicate file recipe"
            );
        }
        Ok(())
    }

    pub fn check(&self) -> Result<()> {
        for id in self.files.values().flatten() {
            ensure!(self.blocks.contains_key(id), "missing block");
        }
        Ok(())
    }

    pub fn stats(&self, ids: impl Iterator<Item = Id>) {
        let live_files: HashSet<_> = ids.collect();
        let live_blocks: HashSet<_> = live_files.iter().flat_map(|id| &self.files[id]).collect();
        let reclaimable: u64 = self
            .blocks
            .iter()
            .filter(|(id, _)| !live_blocks.contains(*id))
            .map(|(_, loc)| u64::from(loc.block.stored))
            .sum();
        println!(
            "live_files={} live_blocks={} reclaimable_pack_bytes={reclaimable}",
            live_files.len(),
            live_blocks.len()
        );
        let unique: u64 = self.blocks.values().map(|l| l.block.raw as u64).sum();
        let stored: u64 = self.blocks.values().map(|l| l.block.stored as u64).sum();
        println!(
            "unique_files={} unique_blocks={} unique_bytes={unique} pack_bytes={stored}",
            self.files.len(),
            self.blocks.len()
        );
    }

    pub fn size(&self, id: &Id) -> Result<u64> {
        Ok(self
            .files
            .get(id)
            .context("missing file recipe")?
            .iter()
            .map(|k| self.blocks[k].block.raw as u64)
            .sum())
    }

    pub fn reader(&self, id: &Id) -> BlockReader<'_> {
        BlockReader {
            index: self,
            parts: self.files[id].iter(),
            current: Cursor::new(Vec::new()),
        }
    }

    pub fn copy(&self, id: &Id, mut out: impl Write) -> Result<()> {
        let mut hash = blake3::Hasher::new();
        for key in &self.files[id] {
            let data = self.blocks[key].read()?;
            hash.update(&data);
            out.write_all(&data)?;
        }
        ensure!(hash.finalize().as_bytes() == id, "file checksum mismatch");
        Ok(())
    }

    // Mark from live file recipes, then copy stored frames verbatim. No
    // rechunking or recompression for GC. The new generation is verified
    // in full before publication, including every copied block.
    pub fn retain(&self, src: &Index, file: File, entries: &[Entry]) -> Result<Delta> {
        let mut output = Output {
            file: BufWriter::with_capacity(1 << 20, file),
            ids: HashSet::new(),
            blocks: vec![],
        };
        let mut seen = HashSet::new();
        let mut files = vec![];
        let mut bytes = Vec::new();
        for e in entries {
            let Kind::File(id) = e.kind else { continue };
            if self.files.contains_key(&id) || !seen.insert(id) {
                continue;
            }
            let parts = src.files[&id].clone();
            for part in &parts {
                if self.blocks.contains_key(part) || output.ids.contains(part) {
                    continue;
                }
                let loc = &src.blocks[part];
                bytes.resize(loc.block.stored as usize, 0);
                loc.file.read_exact_at(&mut bytes, loc.at)?;
                output.write(*part, loc.block.raw as usize, &bytes)?;
            }
            files.push(Recipe { id, parts });
        }
        output.finish(files)
    }

    pub fn build<R: Read>(
        &self,
        file: File,
        entries: &[Entry],
        opt: &Options,
        open: impl Fn(&Entry, &Id) -> Result<R> + Sync,
    ) -> Result<Delta> {
        // Decide on whole-file hits first. Duplicate files never pay for
        // chunking or compression, even with different snapshot policies.
        let mut seen = HashSet::new();
        let fresh: Vec<_> = entries
            .iter()
            .filter_map(|e| match e.kind {
                Kind::File(id) if !self.files.contains_key(&id) && seen.insert(id) => Some((e, id)),
                _ => None,
            })
            .collect();
        let output = Mutex::new(Output {
            file: BufWriter::with_capacity(1 << 20, file),
            ids: HashSet::new(),
            blocks: vec![],
        });
        let files = fresh
            .into_par_iter()
            .map_init(
                || vec![0; WINDOW],
                |buf, (e, id)| -> Result<_> {
                    let reader = open(e, &id)?;
                    let mut parts = Vec::new();
                    let actual = pieces(reader, buf, opt.cdc, |data| {
                        let key = *blake3::hash(data).as_bytes();
                        parts.push(key);
                        if self.blocks.contains_key(&key) {
                            return Ok(());
                        }
                        let encoded = if opt.zstd && data.len() >= 128 {
                            Some(zstd::bulk::compress(data, 3)?)
                        } else {
                            None
                        };
                        let bytes = encoded
                            .as_deref()
                            .filter(|s| s.len() < data.len())
                            .unwrap_or(data);
                        output.lock().unwrap().write(key, data.len(), bytes)
                    })?;
                    ensure!(actual == id, "file changed while packing {:?}", e.path());
                    Ok(Recipe { id, parts })
                },
            )
            .collect::<Result<Vec<_>>>()?;
        output.into_inner().unwrap().finish(files)
    }
}

// Keep the unfinished chunk for the next window. The size of a read
// must never change the chunk boundaries or the whole-file identity.
fn pieces(
    mut reader: impl Read,
    buf: &mut [u8],
    cdc: bool,
    mut emit: impl FnMut(&[u8]) -> Result<()>,
) -> Result<Id> {
    let mut hash = blake3::Hasher::new();
    ensure!(buf.len() >= MAX, "window too small to make progress");
    let mut tail = 0;
    loop {
        let mut n = tail;
        let mut eof = false;
        while n < buf.len() {
            let count = reader.read(&mut buf[n..])?;
            if count == 0 {
                eof = true;
                break;
            }
            n += count;
        }
        hash.update(&buf[tail..n]);
        let mut pos = 0;
        while pos < n && (eof || !cdc || n - pos >= MAX) {
            let end = if cdc { pos + cut(&buf[pos..n]) } else { n };
            emit(&buf[pos..end])?;
            pos = end;
        }
        if eof {
            break;
        }
        buf.copy_within(pos..n, 0);
        tail = n - pos;
    }
    Ok(*hash.finalize().as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cdc_boundaries_are_independent_of_buffer_size() {
        let mut data = vec![0; WINDOW + 321];
        blake3::Hasher::new().finalize_xof().fill(&mut data);
        let mut start = 0;
        let mut boundaries = Vec::new();
        while start < data.len() {
            start += cut(&data[start..]);
            boundaries.push(start);
        }

        for size in [MAX, MAX + 17, WINDOW] {
            let mut offset = 0;
            let mut actual = Vec::new();
            let hash = pieces(data.as_slice(), &mut vec![0; size], true, |part| {
                assert_eq!(part, &data[offset..offset + part.len()]);
                offset += part.len();
                actual.push(offset);
                Ok(())
            })
            .unwrap();
            assert_eq!(actual, boundaries);
            assert_eq!(hash, *blake3::hash(&data).as_bytes());
        }
    }
}
