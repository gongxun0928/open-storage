use super::*;
use openraft::{
    BasicNode,
    error::{InstallSnapshotError, RPCError, RaftError, RemoteError, Unreachable},
    network::{RPCOption, RaftNetwork, RaftNetworkFactory},
    raft::*,
};
use std::{
    collections::BTreeMap,
    io,
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
};

#[derive(Clone, Default)]
pub struct MemoryNetwork(Arc<RwLock<BTreeMap<u64, RaftNode>>>);
pub struct Connection {
    id: u64,
    network: MemoryNetwork,
}
type Rpc<E> = RPCError<u64, BasicNode, RaftError<u64, E>>;
impl Connection {
    fn node(&self) -> Result<RaftNode, Unreachable> {
        self.network
            .0
            .read()
            .unwrap()
            .get(&self.id)
            .cloned()
            .ok_or_else(|| Unreachable::new(&io::Error::other("node offline")))
    }
}
impl RaftNetworkFactory<Config> for MemoryNetwork {
    type Network = Connection;
    async fn new_client(&mut self, id: u64, _: &BasicNode) -> Connection {
        Connection {
            id,
            network: self.clone(),
        }
    }
}
impl RaftNetwork<Config> for Connection {
    async fn append_entries(
        &mut self,
        req: AppendEntriesRequest<Config>,
        _: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, Rpc<openraft::error::Infallible>> {
        self.node()
            .map_err(RPCError::Unreachable)?
            .append_entries(req)
            .await
            .map_err(|e| RPCError::RemoteError(RemoteError::new(self.id, e)))
    }
    async fn vote(
        &mut self,
        req: VoteRequest<u64>,
        _: RPCOption,
    ) -> Result<VoteResponse<u64>, Rpc<openraft::error::Infallible>> {
        self.node()
            .map_err(RPCError::Unreachable)?
            .vote(req)
            .await
            .map_err(|e| RPCError::RemoteError(RemoteError::new(self.id, e)))
    }
    async fn install_snapshot(
        &mut self,
        req: InstallSnapshotRequest<Config>,
        _: RPCOption,
    ) -> Result<InstallSnapshotResponse<u64>, Rpc<InstallSnapshotError>> {
        self.node()
            .map_err(RPCError::Unreachable)?
            .install_snapshot(req)
            .await
            .map_err(|e| RPCError::RemoteError(RemoteError::new(self.id, e)))
    }
}

/// Local nodes use independent durable stores. Stopped nodes can reopen the same directory.
pub struct LocalCluster<A> {
    dir: PathBuf,
    config: Arc<openraft::Config>,
    network: MemoryNetwork,
    pub nodes: BTreeMap<u64, (RaftNode, StateStore<A>)>,
}
impl<A: Application> LocalCluster<A> {
    pub fn new(path: impl AsRef<Path>, config: openraft::Config) -> anyhow::Result<Self> {
        Ok(Self {
            dir: path.as_ref().to_owned(),
            config: Arc::new(config.validate()?),
            network: MemoryNetwork::default(),
            nodes: BTreeMap::new(),
        })
    }
    pub async fn start(&mut self, id: u64) -> anyhow::Result<()> {
        anyhow::ensure!(!self.nodes.contains_key(&id), "node already running");
        let dir = self.dir.join(id.to_string());
        let logs = LogStore::open(&dir, 8 << 20, Faults::default())?;
        let sm = StateStore::open(&dir, Faults::default())?;
        let raft = RaftNode::new(
            id,
            self.config.clone(),
            self.network.clone(),
            logs,
            sm.clone(),
        )
        .await?;
        self.network.0.write().unwrap().insert(id, raft.clone());
        self.nodes.insert(id, (raft, sm));
        Ok(())
    }
    pub async fn initialize(&self) -> anyhow::Result<()> {
        let (_, (node, _)) = self
            .nodes
            .first_key_value()
            .ok_or_else(|| io::Error::other("empty cluster"))?;
        let voters = self
            .nodes
            .keys()
            .map(|id| (*id, BasicNode::new(id.to_string())))
            .collect::<BTreeMap<_, _>>();
        node.initialize(voters).await?;
        Ok(())
    }
    pub async fn stop(&mut self, id: u64) -> anyhow::Result<()> {
        self.network.0.write().unwrap().remove(&id);
        if let Some((node, _)) = self.nodes.remove(&id) {
            node.shutdown().await?;
        }
        Ok(())
    }
}

impl<A> Drop for LocalCluster<A> {
    fn drop(&mut self) {
        // Each running Raft owns a network handle. Release the reverse handles too.
        self.network.0.write().unwrap().clear();
    }
}
