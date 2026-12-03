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
#[derive(Default)]
struct Pool {
    next: AtomicUsize,
    slots: [tokio::sync::OnceCell<MetaServiceClient<Channel>>; 4],
}
impl Pool {
    fn slot(&self) -> &tokio::sync::OnceCell<MetaServiceClient<Channel>> {
        &self.slots[self.next.fetch_add(1, Ordering::Relaxed) % self.slots.len()]
    }
}
pub(crate) struct MetaRouter {
    /// How long one call may take.
    pub limit: Duration,
    clients: Mutex<HashMap<String, Arc<Pool>>>,
}

impl MetaRouter {
    pub fn new(limit: Duration) -> Self {
        Self {
            limit,
            clients: Mutex::new(HashMap::new()),
        }
    }

    /// The client of the shard at `address`.
    pub async fn client(&self, address: &str) -> Result<MetaServiceClient<Channel>> {
        let pool = {
            let mut clients = self.clients.lock();
            clients
                .get(address)
                .cloned()
                .unwrap_or_else(|| clients.entry(address.to_owned()).or_default().clone())
        };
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
        let pool = Pool::default();
        for slot in pool.slots.iter().cycle().take(8) {
            assert!(std::ptr::eq(pool.slot(), slot));
        }
    }
}
