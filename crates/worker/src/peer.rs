use async_trait::async_trait;
use bytes::Bytes;
use open_common::{Error, Result, metrics::Metrics};
use open_fetch::{FetchBlockMeta, FetchPolicy, PeerBlockReader};
use open_proto::{
    frame::*,
    rpc::pb::master::v1::{ClusterView, SlotEntry},
};
use std::{
    collections::HashMap,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::net::TcpStream;

/// Reads committed blocks from another worker, over the data plane.
pub struct PeerClient {
    /// How long one peer read may take, before UFS is asked instead.
    timeout: Duration,
    counted: Arc<Metrics>,
}

impl PeerClient {
    pub fn new(timeout: Duration, counted: Arc<Metrics>) -> Self {
        Self { timeout, counted }
    }
}

#[async_trait]
impl PeerBlockReader for PeerClient {
    async fn read_from_peer(&self, addr: &str, meta: &FetchBlockMeta) -> Result<Option<Bytes>> {
        let length = if meta.file_size == 0 {
            meta.block_size
        } else {
            meta.expected_block_len()?
        };
        tokio::time::timeout(self.timeout, async {
            let mut stream = TcpStream::connect(addr).await?;
            let _ = stream.set_nodelay(true);
            Frame {
                flags: FLAG_LOCAL_ONLY | FLAG_CRC32 | FLAG_CANCEL_ON_EOF,
                request_id: 1,
                payload: Payload::ReadBlockReq(ReadBlockReq {
                    inode_id: meta.key.inode_id,
                    file_version: meta.key.file_version,
                    block_idx: meta.key.block_idx,
                    block_size: meta.block_size,
                    mount_id: meta.mount_id,
                    mount_rev: meta.mount_rev,
                    offset_in_block: 0,
                    length,
                    etag: meta.etag.clone(),
                    timeout_ms: self.timeout.as_millis().try_into().unwrap_or(u64::MAX),
                    ufs_rel_path: meta.ufs_rel_path.clone(),
                }),
            }
            .write_to(&mut stream)
            .await?;
            match read_block(&mut stream, 1, length).await? {
                Ok(bytes) => {
                    self.counted
                        .peer_fetch_bytes
                        .fetch_add(bytes.len() as u64, Ordering::Relaxed);
                    Ok(Some(bytes))
                }
                Err(FrameStatus::Miss) => Ok(None),
                Err(status) => Err(Error::Io(std::io::Error::other(format!(
                    "peer returned {status:?}"
                )))),
            }
        })
        .await
        .map_err(|_| Error::Io(std::io::ErrorKind::TimedOut.into()))?
    }
}

#[derive(Default)]
pub(crate) struct Routes {
    id: u64,
    pub version: u64,
    count: u32,
    workers: HashMap<u64, String>,
    slots: HashMap<u32, SlotEntry>,
}
impl Routes {
    pub fn update(&mut self, id: u64, view: &ClusterView) {
        self.id = id;
        self.workers = view
            .workers
            .iter()
            .map(|w| (w.worker_id, w.data_addr.clone()))
            .collect();
        if let Some(table) = &view.slot_table {
            if table.full {
                self.slots.clear();
            }
            self.version = table.version;
            self.count = table.slot_count;
            self.slots
                .extend(table.entries.iter().cloned().map(|e| (e.slot_id, e)));
        }
    }
    pub fn local_primary(&self, inode: u64, block: u32) -> bool {
        self.count > 0
            && self
                .slots
                .get(&open_common::slot_of(inode, block, self.count))
                .is_some_and(|s| s.primary == self.id)
    }
    pub fn policy(&self, inode: u64, block: u32) -> FetchPolicy {
        if self.count > 0 {
            let slot = open_common::slot_of(inode, block, self.count);
            if let Some(entry) = self.slots.get(&slot)
                && entry.primary == self.id
                && let Some(prev) = entry.prev_primary
                && prev != self.id
                && let Some(addr) = self.workers.get(&prev)
                && !addr.is_empty()
            {
                return FetchPolicy::PeerThenUfs {
                    peer_addr: addr.clone(),
                };
            }
        }
        FetchPolicy::UfsOnly
    }
}
