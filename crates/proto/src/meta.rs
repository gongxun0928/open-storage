//! Route one metadata RPC within the owning shard. Any replica can forward
//! to the leader. Address order is a preference, never proof of leadership.
use crate::rpc::pb::{
    master::v1::MetaRoute, metastore::v1::meta_service_client::MetaServiceClient,
};
use std::{
    cmp::Reverse,
    collections::HashMap,
    error::Error as _,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::OnceCell,
    time::{Instant, timeout_at},
};
use tonic::{
    Code, Response, Status,
    transport::{Channel, Endpoint},
};

type Client = MetaServiceClient<Channel>;

impl MetaRoute {
    pub fn serves(&self, inode: u64) -> bool {
        (self.inode_id_start..=self.inode_id_end).contains(&inode)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Operation {
    Read,
    /// Each attempt carries the same expected file version.
    Refresh,
    /// Only the job checkpoint commits the input cursor's progress.
    ImportPage,
    /// A single synchronous call may commit many pages before replying.
    Import,
}

struct Pool {
    next: AtomicUsize,
    slots: Vec<OnceCell<Client>>,
}

impl Pool {
    fn new(size: usize) -> Self {
        Self {
            next: AtomicUsize::new(0),
            slots: (0..size).map(|_| OnceCell::new()).collect(),
        }
    }

    fn slot(&self) -> &OnceCell<Client> {
        &self.slots[self.next.fetch_add(1, Ordering::Relaxed) % self.slots.len()]
    }
}

#[derive(Default)]
struct Peer {
    pool: Option<Arc<Pool>>,
    last_success: Option<Instant>,
    retry_after: Option<Instant>,
}

pub struct MetaRouter {
    limit: Duration,
    channels: usize,
    rotate_reads: bool,
    rotation: AtomicUsize,
    peers: Mutex<HashMap<String, Peer>>,
}

impl MetaRouter {
    pub fn new(limit: Duration, channels: usize, rotate_reads: bool) -> Self {
        Self {
            limit,
            channels: channels.max(1),
            rotate_reads,
            rotation: AtomicUsize::new(0),
            peers: Mutex::default(),
        }
    }

    pub fn retain(&self, routes: &[MetaRoute]) {
        self.peers
            .lock()
            .unwrap()
            .retain(|address, _| routes.iter().any(|r| r.replicas.contains(address)));
    }

    fn order<'a>(&self, replicas: &'a [String], op: Operation) -> Vec<&'a str> {
        let rotate = op == Operation::Read && self.rotate_reads;
        let mut order: Vec<_> = replicas.iter().map(String::as_str).collect();
        if rotate {
            order.rotate_left(self.rotation.fetch_add(1, Ordering::Relaxed) % replicas.len());
        }
        let peers = self.peers.lock().unwrap();
        let now = Instant::now();
        // Keep failed peers as a last resort, even if every peer just failed.
        order.sort_by_key(|addr| {
            let peer = peers.get(*addr);
            let cooling = peer.and_then(|p| p.retry_after).is_some_and(|at| now < at);
            let recent = if rotate {
                None
            } else {
                peer.and_then(|p| p.last_success)
            };
            (cooling, Reverse(recent))
        });
        order
    }

    fn pool(&self, addr: &str) -> Arc<Pool> {
        let mut peers = self.peers.lock().unwrap();
        let peer = match peers.get_mut(addr) {
            Some(peer) => peer,
            None => peers.entry(addr.to_owned()).or_default(),
        };
        peer.pool
            .get_or_insert_with(|| Arc::new(Pool::new(self.channels)))
            .clone()
    }

    // Late completions on a discarded connection must not change the
    // health of a replacement pool.
    fn record(&self, addr: &str, pool: &Arc<Pool>, success: bool) {
        let mut peers = self.peers.lock().unwrap();
        if let Some(peer) = peers.get_mut(addr)
            && peer
                .pool
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, pool))
        {
            if success {
                peer.retry_after = None;
                peer.last_success = Some(Instant::now());
            } else {
                peer.pool = None;
                peer.last_success = None;
                peer.retry_after = Some(Instant::now() + Duration::from_secs(2));
            }
        }
    }

    /// The caller recreates the same request on every attempt, including the
    /// expected version, page token and any required internal credentials.
    pub async fn call<T, F>(
        &self,
        routes: &[MetaRoute],
        inode: u64,
        op: Operation,
        send: impl Fn(Client) -> F,
    ) -> Result<T, Status>
    where
        F: Future<Output = Result<Response<T>, Status>>,
    {
        let route = routes
            .iter()
            .find(|r| r.serves(inode))
            .filter(|r| !r.replicas.is_empty())
            .ok_or_else(|| Status::unavailable(format!("no MetaStore serves inode {inode}")))?;
        let replicas = &route.replicas;
        // Avoid allocating and sorting on the single-replica hot path.
        let first = [replicas[0].as_str()];
        let order = (replicas.len() > 1).then(|| self.order(replicas, op));
        let mut last = None;
        for &addr in order.as_deref().unwrap_or(&first) {
            let pool = self.pool(addr);
            let deadline = Instant::now() + self.limit;
            // A pooled connection could have gone stale. For a non-replayable
            // import, establish a fresh connection before submitting any work.
            let connect = async {
                if op == Operation::Import {
                    connect(addr).await
                } else {
                    pool.slot().get_or_try_init(|| connect(addr)).await.cloned()
                }
            };
            let client = timeout_at(deadline, connect)
                .await
                .unwrap_or_else(|_| Err(Status::deadline_exceeded("connection timed out")));
            let dispatched = client.is_ok();
            let result = match client {
                Ok(client) => timeout_at(deadline, send(client))
                    .await
                    .unwrap_or_else(|_| Err(Status::deadline_exceeded("RPC timed out"))),
                Err(e) => Err(e),
            };
            let err = match result.map_err(transport_status) {
                Ok(reply) => {
                    if order.is_some() {
                        self.record(addr, &pool, true);
                    }
                    return Ok(reply.into_inner());
                }
                Err(e) if matches!(e.code(), Code::Unavailable | Code::DeadlineExceeded) => e,
                Err(e) => return Err(e),
            };
            self.record(addr, &pool, false);
            if dispatched && op == Operation::Import {
                return Err(Status::unknown(format!(
                    "synchronous import at {addr}: {err}"
                )));
            }
            last = Some(Status::unavailable(format!("MetaStore at {addr}: {err}")));
        }
        Err(last.expect("nonempty replica set"))
    }
}

/// A local HTTP/2 failure can have the same code as an application error.
/// Preserve that distinction across a forwarding hop: tonic does not send
/// the original error source over gRPC.
pub fn transport_status(e: Status) -> Status {
    if matches!(e.code(), Code::Unknown | Code::Cancelled | Code::Internal) && e.source().is_some()
    {
        Status::unavailable(e.message().to_owned())
    } else {
        e
    }
}

async fn connect(addr: &str) -> Result<Client, Status> {
    let uri = if addr.contains("://") {
        addr.to_owned()
    } else {
        format!("http://{addr}")
    };
    let endpoint = Endpoint::from_shared(uri)
        .map_err(|e| Status::invalid_argument(format!("invalid MetaStore address {addr}: {e}")))?;
    endpoint
        .connect()
        .await
        .map(MetaServiceClient::new)
        .map_err(|e| Status::unavailable(format!("connect failed: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forwarding_only_reclassifies_local_transport_errors() {
        for code in [Code::Unknown, Code::Cancelled, Code::Internal] {
            let mut status = Status::new(code, "lost response");
            assert_eq!(transport_status(status.clone()).code(), code);
            status.set_source(Arc::new(std::io::Error::from(
                std::io::ErrorKind::ConnectionReset,
            )));
            assert_eq!(transport_status(status).code(), Code::Unavailable);
        }
    }

    #[test]
    fn cycles_through_independent_connections() {
        for size in [1, 4, 8, 16] {
            let pool = Pool::new(size);
            for slot in pool.slots.iter().cycle().take(size * 2) {
                assert!(std::ptr::eq(pool.slot(), slot));
            }
        }
    }
}
