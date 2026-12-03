//! MetaStore shards: pooled gRPC connections per address the topology names.

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use open_common::Result;
use parking_lot::Mutex;
use tonic::transport::Channel;

use crate::{pb::metastore::v1::meta_service_client::MetaServiceClient, rpc};

/// Clients of the MetaStore shards. Kept per address, so that connections are
/// shared by every call to the same shard.
struct Pool {
    next: AtomicUsize,
    slots: Vec<tokio::sync::OnceCell<MetaServiceClient<Channel>>>,
}
impl Pool {
    fn new(size: usize) -> Self {
        Self {
            next: AtomicUsize::new(0),
            slots: (0..size).map(|_| Default::default()).collect(),
        }
    }
    fn slot(&self) -> &tokio::sync::OnceCell<MetaServiceClient<Channel>> {
        &self.slots[self.next.fetch_add(1, Ordering::Relaxed) % self.slots.len()]
    }
}
pub(crate) struct MetaRouter {
    /// How long one call may take.
    pub limit: Duration,
    pub rotation: AtomicUsize,
    pub follower_reads: bool,
    channels: usize,
    clients: Mutex<HashMap<String, Arc<Pool>>>,
}

impl MetaRouter {
    pub fn new(limit: Duration) -> Self {
        Self::configured(
            limit,
            std::env::var("OPEN_STORE_META_CHANNELS").ok().as_deref(),
        )
    }

    fn configured(limit: Duration, channels: Option<&str>) -> Self {
        Self {
            limit,
            rotation: Default::default(),
            follower_reads: std::env::var("OPEN_STORE_FOLLOWER_READ").as_deref() != Ok("0"),
            channels: channels
                .and_then(|v| v.parse().ok())
                .filter(|n| *n > 0)
                .unwrap_or(4),
            clients: Mutex::new(HashMap::new()),
        }
    }

    fn pool(&self, address: &str) -> Arc<Pool> {
        let mut clients = self.clients.lock();
        clients.get(address).cloned().unwrap_or_else(|| {
            clients
                .entry(address.to_owned())
                .or_insert_with(|| Arc::new(Pool::new(self.channels)))
                .clone()
        })
    }

    /// The client of the shard at `address`.
    pub async fn client(&self, address: &str) -> Result<MetaServiceClient<Channel>> {
        let pool = self.pool(address);
        pool.slot()
            .get_or_try_init(|| async {
                rpc::connect(address, "metastore")
                    .await
                    .map(MetaServiceClient::new)
            })
            .await
            .cloned()
    }

    /// Drops the clients of every shard the topology no longer names.
    pub fn retain(&self, named: impl Fn(&str) -> bool) {
        self.clients.lock().retain(|address, _| named(address));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cycles_through_independent_connections() {
        for (setting, size) in [(None, 4), (Some("8"), 8), (Some("16"), 16)] {
            let router = MetaRouter::configured(Duration::from_secs(1), setting);
            let pool = router.pool("meta");
            assert_eq!(pool.slots.len(), size);
            for slot in pool.slots.iter().cycle().take(size * 2) {
                assert!(std::ptr::eq(pool.slot(), slot));
            }
        }
    }
}
