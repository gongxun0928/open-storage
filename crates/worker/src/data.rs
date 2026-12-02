use super::mounts::Mounts;
use bytes::Bytes;
use open_common::{BlockKey, Error, Result, validate_block_size};
use open_fetch::{FetchBlockMeta, FetchPolicy, FetchPriority, FetchRequest, P0FetchEngine};
use open_proto::frame::*;
use std::sync::Arc;
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinSet,
};

async fn read(
    req: ReadBlockReq,
    flags: u8,
    mounts: &Mounts,
    engine: &P0FetchEngine,
) -> Result<Bytes> {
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
                ufs_rel_path: req.ufs_rel_path,
                etag: req.etag,
                block_size: req.block_size,
                file_size: 0,
            },
            policy: if flags & FLAG_LOCAL_ONLY != 0 {
                FetchPolicy::LocalOnly
            } else {
                FetchPolicy::UfsOnly
            },
            priority: FetchPriority::Foreground,
        })
        .await?;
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
async fn connection(
    mut stream: TcpStream,
    mounts: Arc<Mounts>,
    engine: P0FetchEngine,
) -> Result<()> {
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
                let data = match read(req, frame.flags, &mounts, &engine).await {
                    Ok(data) => data,
                    Err(e) => {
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
            }
            _ => return Err(Error::Protocol("expected request".into())),
        }
    }
}
pub(crate) async fn serve(
    listener: TcpListener,
    mounts: Arc<Mounts>,
    engine: P0FetchEngine,
    connections: &mut JoinSet<Result<()>>,
) -> Result<()> {
    loop {
        tokio::select! {
            result = listener.accept() => {
                let (stream, _) = result?;
                connections.spawn(connection(stream, mounts.clone(), engine.clone()));
            }
            Some(_)=connections.join_next()=>{}
        }
    }
}
