use super::{mounts::Mounts, peer::Routes};
use bytes::Bytes;
use open_common::{BlockKey, Error, Result, metrics::Metrics, validate_block_size};
use open_fetch::{FetchBlockMeta, FetchPolicy, FetchPriority, FetchRequest, P0FetchEngine};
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

async fn read(
    req: &ReadBlockReq,
    flags: u8,
    mounts: &Mounts,
    routes: &RwLock<Routes>,
    engine: &P0FetchEngine,
    sync_now: &Notify,
    rev_rx: &mut watch::Receiver<u64>,
) -> Result<Bytes> {
    if let Err(Error::InvalidMount(_)) = mounts.validate(req.mount_id, req.mount_rev) {
        let _ = rev_rx.borrow_and_update();
        sync_now.notify_one();
        let _ = tokio::time::timeout(Duration::from_millis(500), rev_rx.changed()).await;
    }
    mounts.validate(req.mount_id, req.mount_rev)?;
    validate_block_size(req.block_size).map_err(|e| Error::OutOfRange(e.to_string()))?;
    let end = req
        .offset_in_block
        .checked_add(req.length)
        .filter(|end| *end <= req.block_size)
        .ok_or_else(|| Error::OutOfRange("range exceeds block size".into()))?;
    let data = engine
        .fetch_without_file_size(FetchRequest {
            meta: FetchBlockMeta {
                key: BlockKey::new(req.inode_id, req.file_version, req.block_idx),
                mount_id: req.mount_id,
                mount_rev: req.mount_rev,
                ufs_rel_path: req.ufs_rel_path.clone(),
                etag: req.etag.clone(),
                block_size: req.block_size,
                file_size: 0,
            },
            policy: if flags & FLAG_LOCAL_ONLY != 0 {
                FetchPolicy::LocalOnly
            } else {
                routes.read().policy(req.inode_id, req.block_idx)
            },
            priority: FetchPriority::Foreground,
        })
        .await?;
    // Local-only whole-block requests may return the shorter committed tail.
    if flags & FLAG_LOCAL_ONLY != 0 && req.offset_in_block == 0 && req.length == req.block_size {
        return Ok(data);
    }
    if end as usize > data.len() {
        return Err(Error::OutOfRange(
            "range exceeds logical block length".into(),
        ));
    }
    Ok(data.slice(req.offset_in_block as usize..end as usize))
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
#[allow(clippy::too_many_arguments)]
async fn connection(
    mut stream: TcpStream,
    mounts: Arc<Mounts>,
    routes: Arc<RwLock<Routes>>,
    engine: P0FetchEngine,
    counted: Arc<Metrics>,
    sync_now: Arc<Notify>,
    mut rev_rx: watch::Receiver<u64>,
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
                let fetch = read(
                    &req,
                    frame.flags,
                    &mounts,
                    &routes,
                    &engine,
                    &sync_now,
                    &mut rev_rx,
                );
                let timeout = if req.timeout_ms == 0 {
                    read_timeout
                } else {
                    read_timeout.min(Duration::from_millis(req.timeout_ms))
                };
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
                if frame.flags & FLAG_LOCAL_ONLY == 0 && req.length > 0 {
                    let start = u64::from(req.block_idx) * u64::from(req.block_size)
                        + u64::from(req.offset_in_block);
                    let end = start + u64::from(req.length);
                    if last_end == Some((req.inode_id, req.file_version, start))
                        && end.is_multiple_of(u64::from(req.block_size))
                        && let Some(next) = req.block_idx.checked_add(1)
                        && mounts
                            .known_size(req.inode_id, req.file_version)
                            .is_none_or(|sz| u64::from(next) * u64::from(req.block_size) < sz)
                    {
                        let routes = routes.read();
                        if routes.local_primary(req.inode_id, next) {
                            engine.submit_readahead(
                                FetchBlockMeta {
                                    key: BlockKey::new(req.inode_id, req.file_version, next),
                                    mount_id: req.mount_id,
                                    mount_rev: req.mount_rev,
                                    block_size: req.block_size,
                                    file_size: 0,
                                    ufs_rel_path: req.ufs_rel_path,
                                    etag: req.etag,
                                },
                                routes.policy(req.inode_id, next),
                            );
                        }
                    }
                    last_end = Some((req.inode_id, req.file_version, end));
                }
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
#[allow(clippy::too_many_arguments)]
pub(crate) async fn serve(
    listener: TcpListener,
    mounts: Arc<Mounts>,
    routes: Arc<RwLock<Routes>>,
    engine: P0FetchEngine,
    counted: Arc<Metrics>,
    sync_now: Arc<Notify>,
    rev_rx: watch::Receiver<u64>,
    read_timeout: Duration,
    connections: &mut JoinSet<Result<()>>,
) -> Result<()> {
    loop {
        tokio::select! {
            result = listener.accept() => {
                let (stream, _) = result?;
                let _ = stream.set_nodelay(true);
                connections.spawn(connection(
                    stream,
                    mounts.clone(),
                    routes.clone(),
                    engine.clone(),
                    counted.clone(),
                    sync_now.clone(),
                    rev_rx.clone(),
                    read_timeout,
                ));
            }
            Some(_)=connections.join_next()=>{}
        }
    }
}
