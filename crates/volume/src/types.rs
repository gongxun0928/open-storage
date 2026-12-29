use std::collections::BTreeMap;

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub const BLOCK: usize = 4 * 1024 * 1024;
pub const MAX_EXTENT: usize = 64 * 1024 * 1024;
/// Maximum independently appendable v3 tails within one volume.
pub const MAX_WRITERS: usize = 8;
pub const MAX_SLOTS: usize = 8192;
pub const MAX_SEGMENT: u64 = 128 * 1024 * 1024;
/// Experimental free-space margin. Does not bound real RocksDB compaction.
pub const KV_HEADROOM: u64 = 64 * 1024 * 1024;

/// Exact committed lengths for the current catalog. A preview reserves no
/// space and confers no authority. Compact always computes its own plan.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct CompactionPlan {
    pub live_records: u32,
    pub input_bytes: u64,
    pub output_bytes: u64,
}
pub type Hash = [u8; 32];

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VolumeId {
    pub cluster: Uuid,
    pub disk: Uuid,
    pub generation: u64,
}

/// Trusted control-plane context. The embedder must fence the old owner first.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Session {
    pub volume: VolumeId,
    pub incarnation: u64,
    pub mount: u64,
}

impl Session {
    pub(crate) fn check(self) -> Result<()> {
        ensure!(
            !self.volume.cluster.is_nil()
                && !self.volume.disk.is_nil()
                && self.volume.generation > 0
                && self.incarnation > 0
                && self.mount > 0,
            "invalid volume identity or epoch"
        );
        Ok(())
    }
}

#[derive(Debug, Copy, Clone, Ord, PartialOrd, PartialEq, Eq, Serialize, Deserialize)]
pub struct Allocation {
    pub shard: u32,
    pub issue: u64,
    pub id: Uuid,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Object {
    pub allocation: Allocation,
    pub upload: Uuid,
    pub version: Uuid,
    pub ordinal: u64,
    pub domain: Uuid,
    pub len: u32,
    pub sha256: Hash,
}

impl Object {
    pub(crate) fn check(&self) -> Result<()> {
        ensure!(
            (1..=MAX_EXTENT).contains(&(self.len as usize)),
            "invalid extent length"
        );
        ensure!(
            self.allocation.issue > 0
                && !self.allocation.id.is_nil()
                && !self.version.is_nil()
                && !self.upload.is_nil(),
            "invalid object identity"
        );
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Ticket {
    pub session: Session,
    pub object: Object,
}

/// Stable logical identity. Never contains a segment number or offset.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Content {
    pub object: Object,
    pub block_root: Hash,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub session: Session,
    pub content: Content,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Action {
    Cancel,
    Retire,
}

#[derive(Debug, Copy, Clone)]
pub struct Grant {
    pub session: Session,
    pub allocation: Allocation,
    pub intent: Uuid,
    pub action: Action,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Outcome {
    Retired,
    Fenced,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Terminal {
    pub intent: Uuid,
    pub action: Action,
    pub result: Outcome,
}

/// Proof that the controller durably recorded this particular result.
/// A deletion grant on its own does not authorize discarding the result.
#[derive(Debug, Copy, Clone)]
pub struct DeleteAck {
    pub grant: Grant,
    pub result: Outcome,
}

/// Exact independent witness required by this prototype. Include unpublished
/// receipts and unacknowledged terminal results, not only visible objects.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Manifest {
    pub volume: VolumeId,
    pub allocations: BTreeMap<Allocation, Content>,
    pub terminal: BTreeMap<Allocation, Terminal>,
    pub floors: BTreeMap<u32, u64>,
}

impl Manifest {
    pub fn empty(volume: VolumeId) -> Self {
        Self {
            volume,
            allocations: BTreeMap::new(),
            terminal: BTreeMap::new(),
            floors: BTreeMap::new(),
        }
    }
}

/// Diagnostic evidence from one locked disk, never sufficient to authorize
/// a mount. Compare with the independent upload and retirement decisions.
#[derive(Debug, Clone)]
pub struct Inspection {
    /// Unanchored final fragment. Only an independent cancellation decision
    /// for the exact fragment permits closing the active log before it.
    pub torn_tail: Option<TornTail>,
    pub last_session: Session,
    pub observed: Manifest,
    pub reservations: BTreeMap<Allocation, Object>,
    pub interrupted_gc: Option<u64>,
    pub queued: Vec<u64>,
}

/// Explicit authorization for an exclusive, reconciled mount. The caller
/// supplies a cancellation intent for every interrupted reservation, if any.
pub struct Permit {
    pub session: Session,
    pub expected: Manifest,
    pub cancel: BTreeMap<Allocation, Uuid>,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum State {
    Creating,
    Active,
    Closed,
    Building,
    Obsolete,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentInfo {
    pub id: u64,
    pub state: State,
    pub dedicated: bool,
    pub slots: u32,
    pub live: u32,
    pub live_bytes: u64,
    pub committed_end: u64,
    pub pins: usize,
}

/// Hash the fixed, ordered block manifest from the design. One 4 MiB scratch
/// buffer is sufficient for a streaming dedicated extent.
pub(crate) struct Verifier {
    whole: Sha256,
    single: Option<Hash>,
    blocks: Sha256,
    offset: u32,
    len: u32,
}

impl Verifier {
    pub(crate) fn new(len: u32) -> Self {
        let mut blocks = Sha256::new();
        blocks.update(b"OVBLOCK1");
        blocks.update((len as u64).to_be_bytes());
        blocks.update((BLOCK as u32).to_be_bytes());
        blocks.update(len.div_ceil(BLOCK as u32).to_be_bytes());
        Self {
            whole: Sha256::new(),
            single: None,
            blocks,
            offset: 0,
            len,
        }
    }

    pub(crate) fn push(&mut self, data: &[u8]) -> Result<()> {
        ensure!(
            data.len() == BLOCK.min((self.len - self.offset) as usize) && !data.is_empty(),
            "invalid block size"
        );
        let digest = ring::digest::digest(&ring::digest::SHA256, data);
        if self.len as usize <= BLOCK {
            // The only block is the whole extent. Keep the original manifest.
            self.single = Some(digest.as_ref().try_into().expect("SHA-256 length"));
        } else {
            self.whole.update(data);
        }
        self.blocks
            .update((self.offset / BLOCK as u32).to_be_bytes());
        self.blocks.update((data.len() as u32).to_be_bytes());
        self.blocks.update(digest.as_ref());
        self.offset += data.len() as u32;
        Ok(())
    }

    pub(crate) fn finish(self, object: Object) -> Result<Content> {
        ensure!(
            self.offset == self.len
                && self.len == object.len
                && self.single.unwrap_or_else(|| self.whole.finalize().into()) == object.sha256,
            "extent digest or length mismatch"
        );
        Ok(Content {
            object,
            block_root: self.blocks.finalize().into(),
        })
    }
}

impl Content {
    pub fn verify(object: Object, data: &[u8]) -> Result<Self> {
        object.check()?;
        ensure!(object.len as usize == data.len(), "extent length mismatch");
        let mut verifier = Verifier::new(object.len);
        for block in data.chunks(BLOCK) {
            verifier.push(block)?;
        }
        verifier.finish(object)
    }
}

/// Controller's independent physical deletion high-water mark for this volume.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReclaimToken {
    pub sequence: u64,
    pub digest: Hash,
}

/// Identity of an incomplete last frame. Not a deletion grant.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TornTail {
    pub sid: u64,
    pub offset: u64,
    pub length: u64,
    pub digest: Hash,
}
