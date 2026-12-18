use super::{mounts::Mounts, peer::Routes};
use bytes::Bytes;
use open_common::{Error, Result, metrics::Metrics};
use open_fetch::{
    CacheKey, FetchBlockMeta, FetchPolicy, FetchPriority, FetchRequest, P0FetchEngine,
};
use open_proto::frame::*;
use parking_lot::RwLock;
use std::{
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Notify, watch},
    task::JoinSet,
};

#[derive(Clone)]
pub(crate) struct Reader {
    pub mounts: Arc<Mounts>,
    pub routes: Arc<RwLock<Routes>>,
    pub engine: P0FetchEngine,
    pub sync_now: Arc<Notify>,
    pub rev_rx: watch::Receiver<u64>,
}

impl Reader {
    async fn read(
        &mut self,
        req: ReadBlockReq,
        cursor: &mut Option<(CacheKey, u32)>,
        flags: u8,
    ) -> Result<Bytes> {
        let block = req.block;
        let source = match self.mounts.source_id(block.mount_id, block.mount_rev) {
            Ok(source) => source,
            Err(_) => {
                let _ = self.rev_rx.borrow_and_update();
                self.sync_now.notify_one();
                let _ =
                    tokio::time::timeout(Duration::from_millis(500), self.rev_rx.changed()).await;
                self.mounts.source_id(block.mount_id, block.mount_rev)?
            }
        };
        let meta = FetchBlockMeta::new(block, source)?;
        let key = meta.key();
        if !req.expected_content_id.is_empty() && req.expected_content_id[..] != key.content_id {
            return Err(Error::NotFound("peer content identity mismatch".into()));
        }
        let end = req
            .offset_in_block
            .checked_add(req.length)
            .filter(|end| *end <= meta.logical_len())
            .ok_or_else(|| Error::OutOfRange("range exceeds logical block length".into()))?;
        let local_only = flags & FLAG_LOCAL_ONLY != 0;
        let policy = if local_only {
            FetchPolicy::LocalOnly
        } else {
            self.routes
                .read()
                .policy(key.block.inode_id, key.block.block_idx)
        };

        // Prepare a candidate only for contiguous foreground reads in this snapshot.
        // Do not advance the cursor or queue the next block until this read succeeds.
        let position = if local_only || req.length == 0 {
            None
        } else {
            meta.position_after(end)
        };
        let next = if let Some((next, 0)) = position
            && *cursor == Some((key, req.offset_in_block))
            && self
                .routes
                .read()
                .local_primary(next.block.inode_id, next.block.block_idx)
        {
            let mut block = meta.block().clone();
            block.block_idx = next.block.block_idx;
            Some(FetchBlockMeta::new(block, source)?)
        } else {
            None
        };
        let data = self
            .engine
            .fetch(FetchRequest {
                meta,
                policy,
                priority: FetchPriority::Foreground,
            })
            .await?;
        *cursor = position;
        if let Some(meta) = next {
            let block = meta.block();
            let policy = self.routes.read().policy(block.inode_id, block.block_idx);
            self.engine.submit_readahead(meta, policy);
        }
        Ok(data.slice(req.offset_in_block as usize..end as usize))
    }
}
fn status(error: &Error) -> FrameStatus {
    match error {
        Error::InvalidMount(_) => FrameStatus::InvalidMount,
        Error::StaleVersion(_) => FrameStatus::StaleVersion,
        Error::OutOfRange(_) => FrameStatus::OutOfRange,
        Error::NotFound(_) => FrameStatus::Miss,
        Error::Cancelled(_) => FrameStatus::Cancelled,
        _ => FrameStatus::IoError,
    }
}
async fn connection(
    mut stream: TcpStream,
    mut reader: Reader,
    counted: Arc<Metrics>,
    read_timeout: Duration,
) -> Result<()> {
    let mut last_end = None;
    loop {
        let frame = Frame::read_from(&mut stream).await?;
        let response = |payload| Frame {
            flags: frame.flags & FLAG_CRC32,
            request_id: frame.request_id,
            payload,
        };
        match frame.payload {
            Payload::Ping => response(Payload::Pong).write_to(&mut stream).await?,
            Payload::ReadBlockReq(req) => {
                let started = Instant::now();
                let timeout = if req.timeout_ms == 0 {
                    read_timeout
                } else {
                    read_timeout.min(Duration::from_millis(req.timeout_ms))
                };
                let fetch = reader.read(req, &mut last_end, frame.flags);
                let mut probe = [0u8; 1];
                let result = tokio::select! {
                    result = fetch => result,
                    _ = tokio::time::sleep(timeout) => Err(Error::Cancelled("read deadline exceeded".into())),
                    ready = stream.peek(&mut probe), if frame.flags & FLAG_CANCEL_ON_EOF != 0 => {
                        if ready? == 0 {
                            counted.read_block_latency.observe(started.elapsed());
                            return Ok(());
                        }
                        return Err(Error::Protocol("overlapping requests on a sequential connection".into()));
                    }
                };
                let data = match result {
                    Ok(data) => data,
                    Err(e) => {
                        counted.read_block_latency.observe(started.elapsed());
                        if matches!(e, Error::StaleVersion(_)) {
                            counted.stale_version.fetch_add(1, Ordering::Relaxed);
                        }
                        response(Payload::ReadBlockRespHeader {
                            status: status(&e),
                            expected_len: 0,
                        })
                        .write_to(&mut stream)
                        .await?;
                        continue;
                    }
                };
                let len = data.len() as u32;
                response(Payload::ReadBlockRespHeader {
                    status: FrameStatus::Ok,
                    expected_len: len,
                })
                .write_to(&mut stream)
                .await?;
                for start in (0..data.len()).step_by(MAX_PAYLOAD) {
                    response(Payload::DataChunk(
                        data.slice(start..(start + MAX_PAYLOAD).min(data.len())),
                    ))
                    .write_to(&mut stream)
                    .await?;
                }
                response(Payload::ReadBlockEnd {
                    final_status: FrameStatus::Ok,
                    total_bytes_sent: len,
                })
                .write_to(&mut stream)
                .await?;
                counted.read_block_latency.observe(started.elapsed());
            }
            _ => return Err(Error::Protocol("expected request".into())),
        }
    }
}
pub(crate) async fn serve(
    listener: TcpListener,
    reader: Reader,
    counted: Arc<Metrics>,
    read_timeout: Duration,
    connections: &mut JoinSet<Result<()>>,
) -> Result<()> {
    loop {
        tokio::select! {
            result = listener.accept() => {
                let (stream, _) = result?;
                let _ = stream.set_nodelay(true);
                connections.spawn(connection(stream, reader.clone(), counted.clone(),read_timeout));
            }
            Some(_)=connections.join_next()=>{}
        }
    }
}
