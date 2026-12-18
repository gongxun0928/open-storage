//! A logical block can be reused after restoring an older metadata history.
//! Compute the cache identity before consulting either storage or in-flight reads.
use open_common::{BlockKey, Error, Result, block_len};
use open_proto::rpc::pb::{master::v1::MountInfo, worker::v1::BlockMeta};
use sha2::{Digest, Sha256};

/// Length framing keeps field boundaries unambiguous, including empty prefixes.
fn field(hash: &mut Sha256, value: &str) {
    hash.update((value.len() as u64).to_be_bytes());
    hash.update(value.as_bytes());
}

/// Derived once per Worker mount. Credential changes do not move the object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceId([u8; 32]);

impl SourceId {
    pub fn of(mount: &MountInfo) -> Self {
        let mut hash = Sha256::new();
        hash.update(b"open-store/source/v1");
        hash.update(mount.mount_id.to_be_bytes());
        for part in [&mount.endpoint, &mount.region, &mount.bucket, &mount.prefix] {
            field(&mut hash, part);
        }
        Self(hash.finalize().into())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CacheKey {
    pub block: BlockKey,
    pub content_id: [u8; 32],
}

/// Checked, immutable request. The key, logical length and conditional GET
/// always refer to the same snapshot, including when a read is promoted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchBlockMeta {
    block: BlockMeta,
    source: SourceId,
    key: CacheKey,
    logical_len: u32,
}

impl FetchBlockMeta {
    pub fn new(block: BlockMeta, source: SourceId) -> Result<Self> {
        if block.etag.is_empty() {
            return Err(Error::InvalidArgument("missing If-Match ETag".into()));
        }
        let logical_len = block_len(block.file_size, block.block_size, block.block_idx)?;
        let mut hash = Sha256::new();
        // A short, versioned domain tag keeps common S3 path + ETag inputs
        // within two SHA-256 compression blocks (including padding).
        hash.update(b"OSC1");
        hash.update(source.0);
        field(&mut hash, &block.ufs_rel_path);
        field(&mut hash, &block.etag);
        hash.update(block.file_size.to_be_bytes());
        hash.update(block.block_size.to_be_bytes());
        let key = CacheKey {
            block: BlockKey::new(block.inode_id, block.file_version, block.block_idx),
            content_id: hash.finalize().into(),
        };
        Ok(Self {
            block,
            source,
            key,
            logical_len,
        })
    }

    pub fn block(&self) -> &BlockMeta {
        &self.block
    }
    pub fn source(&self) -> SourceId {
        self.source
    }
    pub fn key(&self) -> CacheKey {
        self.key
    }
    /// The exact next byte position. EOF has no successor, even for a full block.
    pub fn position_after(&self, end: u32) -> Option<(CacheKey, u32)> {
        if end < self.logical_len {
            return Some((self.key, end));
        }
        let mut next = self.key;
        let idx = self.block.block_idx.checked_add(1)?;
        if end != self.logical_len
            || u64::from(idx) * u64::from(self.block.block_size) >= self.block.file_size
        {
            return None;
        }
        next.block.block_idx = idx;
        Some((next, 0))
    }

    pub fn logical_len(&self) -> u32 {
        self.logical_len
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block() -> BlockMeta {
        BlockMeta {
            mount_id: 3,
            mount_rev: 4,
            inode_id: 1,
            file_version: 2,
            block_idx: 1,
            block_size: 65536,
            file_size: 131073,
            ufs_rel_path: "ab".into(),
            etag: "c".into(),
        }
    }

    #[test]
    fn same_address_distinguishes_objects_and_layouts() {
        let mount = MountInfo {
            mount_id: 3,
            bucket: "bucket".into(),
            ..Default::default()
        };
        let key = |b, m: &MountInfo| FetchBlockMeta::new(b, SourceId::of(m)).unwrap().key();
        let pinned = key(block(), &mount);
        for b in [
            BlockMeta {
                etag: "d".into(),
                ..block()
            },
            BlockMeta {
                ufs_rel_path: "x".into(),
                ..block()
            },
            BlockMeta {
                ufs_rel_path: "a".into(),
                etag: "bc".into(),
                ..block()
            },
            BlockMeta {
                block_size: 131072,
                ..block()
            },
            BlockMeta {
                file_size: 131074,
                ..block()
            },
        ] {
            let other = key(b, &mount);
            assert_eq!(other.block, pinned.block);
            assert_ne!(other.content_id, pinned.content_id);
        }
        for m in [
            MountInfo {
                endpoint: "other".into(),
                ..mount.clone()
            },
            MountInfo {
                bucket: "other".into(),
                ..mount.clone()
            },
            MountInfo {
                prefix: "other/".into(),
                ..mount.clone()
            },
            MountInfo {
                region: "other".into(),
                ..mount.clone()
            },
        ] {
            assert_ne!(key(block(), &m), pinned);
        }
        let rotated = MountInfo {
            mount_rev: 5,
            ..mount
        };
        assert_eq!(
            key(
                BlockMeta {
                    mount_rev: 5,
                    ..block()
                },
                &rotated
            ),
            pinned
        );
    }

    #[test]
    fn sequential_reads_stop_at_eof_and_do_not_switch_content() {
        let source = SourceId::of(&Default::default());
        let meta = FetchBlockMeta::new(block(), source).unwrap();
        assert_eq!(meta.position_after(15), Some((meta.key(), 15)));
        let mut next = block();
        next.block_idx += 1;
        let tail = FetchBlockMeta::new(next.clone(), source).unwrap();
        assert_eq!(meta.position_after(65536), Some((tail.key(), 0)));
        assert_eq!(tail.position_after(1), None);
        next.etag = "other".into();
        let replacement = FetchBlockMeta::new(next, source).unwrap();
        assert_ne!(meta.position_after(65536), Some((replacement.key(), 0)));
        let full = FetchBlockMeta::new(
            BlockMeta {
                file_size: 131072,
                ..block()
            },
            source,
        )
        .unwrap();
        assert_eq!(full.position_after(65536), None);
    }

    #[test]
    fn reject_unpinned_and_out_of_range_blocks() {
        let source = SourceId::of(&Default::default());
        let tail = BlockMeta {
            block_idx: 2,
            ..block()
        };
        assert_eq!(
            FetchBlockMeta::new(tail.clone(), source)
                .unwrap()
                .logical_len(),
            1
        );
        for bad in [
            BlockMeta {
                file_size: 0,
                ..block()
            },
            BlockMeta {
                file_size: 131072,
                ..tail
            },
            BlockMeta {
                etag: String::new(),
                ..block()
            },
        ] {
            assert!(FetchBlockMeta::new(bad, source).is_err());
        }
    }
}
