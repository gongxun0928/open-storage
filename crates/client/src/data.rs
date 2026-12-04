//! Data-plane client: block reads over pooled TCP connections to the workers.

use std::{
    collections::HashMap,
    io,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use open_common::{Error, Result};
use open_proto::frame::{self, Frame, FrameStatus, Payload, ReadBlockReq};
use parking_lot::Mutex;
use tokio::{net::TcpStream, time::timeout};

use crate::rpc;

/// Idle connections kept per worker; further ones are closed once used.
const MAX_IDLE: usize = 64;

/// Connections to one worker's data plane.
struct WorkerPool {
    data_addr: String,
    connect_limit: Duration,
    idle: Mutex<Vec<TcpStream>>,
}

impl WorkerPool {
    /// One `ReadBlock` exchange on a connection of its own.
    ///
    /// The connection returns to the pool only after a complete successful
    /// answer. Following a failure the worker may or may not have sent more
    /// frames, so the connection is no longer at a known position.
    async fn exchange(
        &self,
        request_id: u64,
        request: &ReadBlockReq,
    ) -> io::Result<std::result::Result<Bytes, FrameStatus>> {
        // The pool lock ends with this statement: nobody waits on it while a
        // connection is being made.
        let idle = self.idle.lock().pop();
        let mut stream = match idle {
            Some(stream) => stream,
            None => self.connect().await?,
        };
        let answer = exchange(&mut stream, request_id, request).await;
        if matches!(answer, Ok(Ok(_))) {
            let mut idle = self.idle.lock();
            if idle.len() < MAX_IDLE {
                idle.push(stream);
            }
        }
        answer
    }

    async fn connect(&self) -> io::Result<TcpStream> {
        let stream = timeout(
            self.connect_limit,
            TcpStream::connect(self.data_addr.as_str()),
        )
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "connecting to {} took more than {} ms",
                    self.data_addr,
                    self.connect_limit.as_millis()
                ),
            )
        })??;
        // Requests are two small writes; waiting for their ACKs would only add latency.
        stream.set_nodelay(true)?;
        Ok(stream)
    }
}

async fn exchange(
    stream: &mut TcpStream,
    request_id: u64,
    request: &ReadBlockReq,
) -> io::Result<std::result::Result<Bytes, FrameStatus>> {
    Frame {
        request_id,
        flags: frame::FLAG_CANCEL_ON_EOF,
        payload: Payload::ReadBlockReq(request.clone()),
    }
    .write_to(stream)
    .await?;
    frame::read_block(stream, request_id, request.length).await
}

/// The workers the client reads from, each with a pool of its own.
pub(crate) struct DataPlane {
    connect_limit: Duration,
    /// How long one block read may take, connecting included.
    read_limit: Duration,
    pools: Mutex<HashMap<String, Arc<WorkerPool>>>,
    request_ids: AtomicU64,
}

impl DataPlane {
    pub fn new(connect_limit: Duration, read_limit: Duration) -> Self {
        Self {
            connect_limit,
            read_limit,
            pools: Mutex::new(HashMap::new()),
            request_ids: AtomicU64::new(0),
        }
    }

    pub(crate) fn read_timeout_ms(&self) -> u64 {
        self.read_limit.as_millis() as u64
    }

    /// Reads the range `request` names from the worker at `data_addr`.
    ///
    /// Fails with an I/O error whenever the worker did not deliver the block:
    /// it could not be reached, the connection dropped, or it stayed silent
    /// for the read timeout. The cached topology may name a worker that does.
    pub async fn read_block(&self, data_addr: &str, request: &ReadBlockReq) -> Result<Bytes> {
        let request_id = self.request_ids.fetch_add(1, Ordering::Relaxed) + 1;
        let answer = match timeout(
            self.read_limit,
            self.pool(data_addr).exchange(request_id, request),
        )
        .await
        {
            Ok(answer) => answer,
            Err(_) => {
                return Err(rpc::unreachable(format!(
                    "worker at {data_addr} did not return block {} of inode {} within {} ms",
                    request.block_idx,
                    request.inode_id,
                    self.read_limit.as_millis()
                )));
            }
        };
        match answer {
            Ok(Ok(data)) => Ok(data),
            Ok(Err(status)) => Err(rpc::block_refused(status, data_addr)),
            // The worker does not speak the protocol this client expects; trying
            // again would end the same way.
            Err(io) if io.kind() == io::ErrorKind::InvalidData => {
                Err(Error::Protocol(io.to_string()))
            }
            Err(io) => Err(io.into()),
        }
    }

    /// Drops the pools of every worker the topology no longer names.
    pub fn retain(&self, named: impl Fn(&str) -> bool) {
        self.pools.lock().retain(|data_addr, _| named(data_addr));
    }

    fn pool(&self, data_addr: &str) -> Arc<WorkerPool> {
        self.pools
            .lock()
            .entry(data_addr.to_owned())
            .or_insert_with(|| {
                Arc::new(WorkerPool {
                    data_addr: data_addr.to_owned(),
                    connect_limit: self.connect_limit,
                    idle: Mutex::new(Vec::new()),
                })
            })
            .clone()
    }
}
