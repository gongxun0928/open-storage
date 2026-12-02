//! MetaStore shards: one gRPC client per address the topology names.

use std::{collections::HashMap, time::Duration};

use open_common::Result;
use parking_lot::Mutex;
use tonic::transport::Channel;

use crate::{pb::metastore::v1::meta_service_client::MetaServiceClient, rpc};

/// Clients of the MetaStore shards. Kept per address, so that connections are
/// shared by every call to the same shard.
pub(crate) struct MetaRouter {
    /// How long one call may take.
    pub limit: Duration,
    clients: Mutex<HashMap<String, MetaServiceClient<Channel>>>,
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
        if let Some(client) = self.clients.lock().get(address) {
            return Ok(client.clone());
        }
        let client = MetaServiceClient::new(rpc::connect(address, "metastore").await?);
        self.clients
            .lock()
            .insert(address.to_owned(), client.clone());
        Ok(client)
    }

    /// Drops the clients of every shard the topology no longer names.
    pub fn retain(&self, named: impl Fn(&str) -> bool) {
        self.clients.lock().retain(|address, _| named(address));
    }
}
