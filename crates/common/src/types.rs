use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

pub type MountId = u32;
pub type MountRev = u64;
pub type InodeId = u64;
pub type FileVersion = u64;
pub type BlockIdx = u32;
pub type SlotId = u32;
pub type WorkerId = u64;
pub type DiskId = [u8; 16];
pub type JobId = u64;

pub const ROOT_INODE_ID: InodeId = 1;
pub const DEFAULT_SLOT_COUNT: u32 = 4096;
pub const MIN_BLOCK_SIZE: u32 = 64 * 1024;
pub const DEFAULT_BLOCK_SIZE: u32 = 4 * 1024 * 1024;
pub const MAX_BLOCK_SIZE: u32 = 64 * 1024 * 1024;
pub const BLOCK_ALIGN: u32 = 4096;

/// Logical block address for placement. A restored metadata history can reuse it.
/// Cache lookups must also identify the object and its block boundaries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct BlockKey {
    pub inode_id: InodeId,
    pub file_version: FileVersion,
    pub block_idx: BlockIdx,
}

impl BlockKey {
    pub const ENCODED_LEN: usize = 20;

    pub const fn new(inode_id: InodeId, file_version: FileVersion, block_idx: BlockIdx) -> Self {
        Self {
            inode_id,
            file_version,
            block_idx,
        }
    }

    /// Canonical 20-byte big-endian encoding:
    /// `inode_id(8) || file_version(8) || block_idx(4)`.
    pub fn to_be_bytes(&self) -> [u8; Self::ENCODED_LEN] {
        let mut buf = [0u8; Self::ENCODED_LEN];
        buf[0..8].copy_from_slice(&self.inode_id.to_be_bytes());
        buf[8..16].copy_from_slice(&self.file_version.to_be_bytes());
        buf[16..20].copy_from_slice(&self.block_idx.to_be_bytes());
        buf
    }

    pub fn from_be_bytes(buf: [u8; Self::ENCODED_LEN]) -> Self {
        let inode_id = u64::from_be_bytes(buf[0..8].try_into().unwrap());
        let file_version = u64::from_be_bytes(buf[8..16].try_into().unwrap());
        let block_idx = u32::from_be_bytes(buf[16..20].try_into().unwrap());
        Self {
            inode_id,
            file_version,
            block_idx,
        }
    }
}

pub fn validate_block_size(block_size: u32) -> Result<()> {
    if !(MIN_BLOCK_SIZE..=MAX_BLOCK_SIZE).contains(&block_size)
        || !block_size.is_multiple_of(BLOCK_ALIGN)
    {
        return Err(Error::InvalidArgument(format!(
            "block_size {block_size} must be in [{MIN_BLOCK_SIZE}, {MAX_BLOCK_SIZE}] and multiple of {BLOCK_ALIGN}"
        )));
    }
    Ok(())
}

/// Compute exact logical length for `block_idx` of a file with `file_size`.
pub fn block_len(file_size: u64, block_size: u32, block_idx: BlockIdx) -> Result<u32> {
    validate_block_size(block_size)?;
    let offset = (block_idx as u64)
        .checked_mul(block_size as u64)
        .ok_or_else(|| Error::OutOfRange("block offset overflow".into()))?;
    if offset >= file_size {
        return Err(Error::OutOfRange(format!(
            "block_idx {block_idx} at offset {offset} exceeds file_size {file_size}"
        )));
    }
    let remaining = file_size - offset;
    Ok(remaining.min(block_size as u64) as u32)
}
