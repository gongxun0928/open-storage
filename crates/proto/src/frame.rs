//! V1 serves one request at a time per connection. EOF cancels an outstanding read.
use crate::rpc::pb::worker::v1::BlockMeta;
use bytes::{Bytes, BytesMut};
use prost::Message;
use std::io::{self, ErrorKind};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

const VERSION: u8 = 1;
pub const FLAG_LOCAL_ONLY: u8 = 1;
pub const FLAG_CRC32: u8 = 2;
pub const MAX_PAYLOAD: usize = 4 << 20;
pub const HEADER_LEN: usize = 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
pub enum FrameStatus {
    Ok = 0,
    Miss = 1,
    StaleVersion = 2,
    InvalidMount = 3,
    OutOfRange = 4,
    IoError = 5,
    Cancelled = 6,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
pub enum FrameType {
    ReadBlockReq = 1,
    ReadBlockRespHeader = 2,
    DataChunk = 3,
    ReadBlockEnd = 4,
    Ping = 5,
    Pong = 6,
}

#[derive(Clone, PartialEq, Eq, Message)]
pub struct ReadBlockReq {
    #[prost(message, required, tag = "1")]
    pub block: BlockMeta,
    #[prost(uint32, tag = "2")]
    pub offset_in_block: u32,
    #[prost(uint32, tag = "3")]
    pub length: u32,
    /// Relative deadline from receipt. Zero uses the worker limit.
    #[prost(uint64, tag = "4")]
    pub timeout_ms: u64,
    /// Peers must agree on the backing store even if their mount IDs were reused.
    /// This is checked against the receiving worker's own key, never used as the key.
    #[prost(bytes = "bytes", tag = "5")]
    pub expected_content_id: Bytes,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Payload {
    ReadBlockReq(ReadBlockReq),
    ReadBlockRespHeader {
        status: FrameStatus,
        expected_len: u32,
    },
    DataChunk(Bytes),
    ReadBlockEnd {
        final_status: FrameStatus,
        total_bytes_sent: u32,
    },
    Ping,
    Pong,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub request_id: u64,
    pub flags: u8,
    pub payload: Payload,
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message)
}
fn checksum(header: &[u8], body: &[u8]) -> u32 {
    let mut hash = crc32fast::Hasher::new();
    hash.update(header);
    hash.update(body);
    hash.finalize()
}
fn status_bytes(status: FrameStatus, size: u32) -> Bytes {
    let mut out = [0; 5];
    out[0] = status as u8;
    out[1..].copy_from_slice(&size.to_be_bytes());
    Bytes::copy_from_slice(&out)
}

impl Frame {
    pub async fn write_to(&self, out: &mut (impl AsyncWrite + Unpin)) -> io::Result<()> {
        let (kind, body) = match &self.payload {
            Payload::ReadBlockReq(req) => {
                if req.encoded_len() > MAX_PAYLOAD {
                    return Err(invalid("oversize request"));
                }
                (FrameType::ReadBlockReq, Bytes::from(req.encode_to_vec()))
            }
            Payload::ReadBlockRespHeader {
                status,
                expected_len,
            } => (
                FrameType::ReadBlockRespHeader,
                status_bytes(*status, *expected_len),
            ),
            Payload::ReadBlockEnd {
                final_status,
                total_bytes_sent,
            } => (
                FrameType::ReadBlockEnd,
                status_bytes(*final_status, *total_bytes_sent),
            ),
            Payload::DataChunk(bytes) => (FrameType::DataChunk, bytes.clone()),
            Payload::Ping => (FrameType::Ping, Bytes::new()),
            Payload::Pong => (FrameType::Pong, Bytes::new()),
        };
        if body.len() > MAX_PAYLOAD {
            return Err(invalid("oversize frame"));
        }
        let mut h = [0; HEADER_LEN];
        h[..5].copy_from_slice(&[0x4f, 0x53, VERSION, kind as u8, self.flags]);
        h[5..13].copy_from_slice(&self.request_id.to_be_bytes());
        h[13..17].copy_from_slice(&(body.len() as u32).to_be_bytes());
        out.write_all(&h).await?;
        out.write_all(&body).await?;
        if self.flags & FLAG_CRC32 != 0 {
            out.write_u32(checksum(&h, &body)).await?;
        }
        Ok(())
    }

    pub async fn read_from(input: &mut (impl AsyncRead + Unpin)) -> io::Result<Self> {
        let mut h = [0; HEADER_LEN];
        input.read_exact(&mut h).await?;
        if h[..3] != [0x4f, 0x53, VERSION] {
            return Err(invalid("bad magic or version"));
        }
        let kind =
            FrameType::try_from(i32::from(h[3])).map_err(|_| invalid("unknown frame type"))?;
        let flags = h[4];
        if flags & !(FLAG_LOCAL_ONLY | FLAG_CRC32) != 0 {
            return Err(invalid("unknown frame flags"));
        }
        let request_id = u64::from_be_bytes(h[5..13].try_into().unwrap());
        let len = u32::from_be_bytes(h[13..17].try_into().unwrap()) as usize;
        if len > MAX_PAYLOAD {
            return Err(invalid("oversize frame"));
        }
        let mut body = BytesMut::with_capacity(len);
        if len > 0 {
            let mut limited = input.take(len as u64);
            while body.len() < len {
                if limited.read_buf(&mut body).await? == 0 {
                    return Err(io::Error::new(
                        ErrorKind::UnexpectedEof,
                        "early eof reading frame body",
                    ));
                }
            }
        }
        let body = body.freeze();
        if flags & FLAG_CRC32 != 0 && input.read_u32().await? != checksum(&h, &body) {
            return Err(invalid("CRC32 mismatch"));
        }
        let payload = match kind {
            FrameType::ReadBlockReq => Payload::ReadBlockReq(ReadBlockReq::decode(&body[..])?),
            FrameType::DataChunk => Payload::DataChunk(body),
            FrameType::ReadBlockRespHeader | FrameType::ReadBlockEnd if len == 5 => {
                let status = FrameStatus::try_from(i32::from(body[0]))
                    .map_err(|_| invalid("unknown status"))?;
                let size = u32::from_be_bytes(body[1..].try_into().unwrap());
                if kind == FrameType::ReadBlockEnd {
                    Payload::ReadBlockEnd {
                        final_status: status,
                        total_bytes_sent: size,
                    }
                } else {
                    Payload::ReadBlockRespHeader {
                        status,
                        expected_len: size,
                    }
                }
            }
            FrameType::Ping if len == 0 => Payload::Ping,
            FrameType::Pong if len == 0 => Payload::Pong,
            _ => return Err(invalid("invalid control frame length")),
        };
        Ok(Self {
            request_id,
            flags,
            payload,
        })
    }
}

/// Checks a successful response including its mandatory terminal frame.
pub async fn read_block(
    input: &mut (impl AsyncRead + Unpin),
    request_id: u64,
    requested_len: u32,
) -> io::Result<Result<Bytes, FrameStatus>> {
    let header = Frame::read_from(input).await?;
    let Payload::ReadBlockRespHeader {
        status,
        expected_len,
    } = header.payload
    else {
        return Err(invalid("expected response header"));
    };
    if header.request_id != request_id {
        return Err(invalid("wrong request id"));
    }
    if status != FrameStatus::Ok {
        return Ok(Err(status));
    }
    if expected_len != requested_len {
        return Err(invalid("response length differs from pinned range"));
    }
    let mut single: Option<Bytes> = None;
    let mut multi: Option<Vec<u8>> = None;
    let mut received = 0usize;
    loop {
        let frame = Frame::read_from(input).await?;
        if frame.request_id != request_id {
            return Err(invalid("wrong request id"));
        }
        match frame.payload {
            Payload::DataChunk(chunk) if chunk.len() <= expected_len as usize - received => {
                received += chunk.len();
                if let Some(buf) = multi.as_mut() {
                    buf.extend_from_slice(&chunk);
                } else if let Some(first) = single.take() {
                    let mut buf = Vec::with_capacity(expected_len as usize);
                    buf.extend_from_slice(&first);
                    buf.extend_from_slice(&chunk);
                    multi = Some(buf);
                } else {
                    single = Some(chunk);
                }
            }
            Payload::ReadBlockEnd {
                final_status,
                total_bytes_sent,
            } => {
                if final_status != FrameStatus::Ok {
                    return Ok(Err(final_status));
                }
                if total_bytes_sent != expected_len || received != expected_len as usize {
                    return Err(invalid("incomplete block response"));
                }
                let out = match (multi, single) {
                    (Some(buf), _) => Bytes::from(buf),
                    (None, Some(chunk)) => chunk,
                    (None, None) => Bytes::new(),
                };
                return Ok(Ok(out));
            }
            _ => return Err(invalid("unexpected block response")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn read_requires_a_typed_block() {
        let mut wire = vec![0; HEADER_LEN];
        wire[..4].copy_from_slice(&[0x4f, 0x53, 1, FrameType::ReadBlockReq as u8]);
        wire[16] = 2;
        wire.extend_from_slice(&[0x08, 1]); // field 1 is a message, never a scalar
        assert_eq!(
            Frame::read_from(&mut &wire[..]).await.unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    }

    #[tokio::test]
    async fn reject_unknown_version_and_flags() {
        let mut wire = [0; HEADER_LEN];
        wire[..4].copy_from_slice(&[0x4f, 0x53, 0xff, FrameType::Ping as u8]);
        assert_eq!(
            Frame::read_from(&mut &wire[..]).await.unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        wire[2] = VERSION;
        wire[4] = 0x80;
        assert_eq!(
            Frame::read_from(&mut &wire[..]).await.unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    }
    #[tokio::test]
    async fn wire_roundtrip() {
        for (i, payload) in [
            Payload::ReadBlockReq(ReadBlockReq {
                block: BlockMeta {
                    mount_id: 7,
                    etag: "abc".into(),
                    file_size: 1234,
                    ..Default::default()
                },
                expected_content_id: Bytes::from_static(&[1; 32]),
                ..Default::default()
            }),
            Payload::DataChunk(Bytes::from_static(b"hello")),
            Payload::ReadBlockRespHeader {
                status: FrameStatus::Ok,
                expected_len: 5,
            },
            Payload::ReadBlockEnd {
                final_status: FrameStatus::Cancelled,
                total_bytes_sent: 3,
            },
            Payload::Ping,
            Payload::Pong,
        ]
        .into_iter()
        .enumerate()
        {
            let frame = Frame {
                request_id: 42,
                flags: FLAG_CRC32 | FLAG_LOCAL_ONLY,
                payload,
            };
            let mut wire = vec![];
            frame.write_to(&mut wire).await.unwrap();
            assert_eq!(&wire[..5], &[0x4f, 0x53, 1, [1, 3, 2, 4, 5, 6][i], 3]);
            assert_eq!(Frame::read_from(&mut &wire[..]).await.unwrap(), frame);
            wire[5] ^= 1;
            assert_eq!(
                Frame::read_from(&mut &wire[..]).await.unwrap_err().kind(),
                ErrorKind::InvalidData
            );
            wire.pop();
            assert_eq!(
                Frame::read_from(&mut &wire[..]).await.unwrap_err().kind(),
                ErrorKind::UnexpectedEof
            );
        }
    }
    #[tokio::test]
    async fn response_requires_matching_terminal_status_and_count() {
        for (status, count, sent) in [
            (FrameStatus::Ok, 2, 2),
            (FrameStatus::Ok, 1, 2),
            (FrameStatus::Ok, 2, 1),
            (FrameStatus::StaleVersion, 1, 1),
        ] {
            let mut wire = Vec::new();
            for payload in [
                Payload::ReadBlockRespHeader {
                    status: FrameStatus::Ok,
                    expected_len: 2,
                },
                Payload::DataChunk(Bytes::from_static(&b"ab"[..sent])),
                Payload::ReadBlockEnd {
                    final_status: status,
                    total_bytes_sent: count,
                },
            ] {
                Frame {
                    flags: FLAG_CRC32,
                    request_id: 7,
                    payload,
                }
                .write_to(&mut wire)
                .await
                .unwrap();
            }
            for requested in [1, 3] {
                assert_eq!(
                    read_block(&mut &wire[..], 7, requested)
                        .await
                        .unwrap_err()
                        .kind(),
                    ErrorKind::InvalidData
                );
            }
            let result = read_block(&mut &wire[..], 7, 2).await;
            if status != FrameStatus::Ok {
                assert_eq!(result.unwrap(), Err(status));
            } else if count == 2 && sent == 2 {
                assert_eq!(result.unwrap().unwrap(), &b"ab"[..]);
            } else {
                assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidData);
            }
        }
    }
    #[tokio::test]
    async fn missing_end_and_oversize() {
        let mut wire = vec![];
        Frame {
            request_id: 1,
            flags: 0,
            payload: Payload::ReadBlockRespHeader {
                status: FrameStatus::Ok,
                expected_len: 0,
            },
        }
        .write_to(&mut wire)
        .await
        .unwrap();
        assert_eq!(
            read_block(&mut &wire[..], 1, 0).await.unwrap_err().kind(),
            ErrorKind::UnexpectedEof
        );
        wire[13..17].copy_from_slice(&u32::MAX.to_be_bytes());
        assert_eq!(
            Frame::read_from(&mut &wire[..HEADER_LEN])
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidData
        );
    }
}
