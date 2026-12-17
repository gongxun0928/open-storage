use super::*;
use openraft::{
    BasicNode,
    errors::{RPCError, ReplicationClosed, StreamingError, Unreachable},
    network::{RPCOption, RaftNetworkFactory, RaftNetworkV2},
    raft::{AppendEntriesRequest, AppendResult, SnapshotResponse, VoteRequest, VoteResponse},
    storage::RaftStateMachine,
};
use std::{
    collections::BTreeMap,
    io,
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
};

pub struct MemoryNetwork<SM: RaftStateMachine<Config>>(Arc<RwLock<BTreeMap<u64, RaftNode<SM>>>>);
impl<SM: RaftStateMachine<Config>> Clone for MemoryNetwork<SM> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}
impl<SM: RaftStateMachine<Config>> Default for MemoryNetwork<SM> {
    fn default() -> Self {
        Self(Default::default())
    }
}
pub struct Connection<SM: RaftStateMachine<Config>> {
    id: u64,
    network: MemoryNetwork<SM>,
}
impl<SM: RaftStateMachine<Config>> Connection<SM> {
    fn node(&self) -> Result<RaftNode<SM>, Unreachable<Config>> {
        self.network
            .0
            .read()
            .unwrap()
            .get(&self.id)
            .cloned()
            .ok_or_else(|| Unreachable::from_string("node offline"))
    }
}
impl<SM: RaftStateMachine<Config, SnapshotData = SnapshotFile>> RaftNetworkFactory<Config>
    for MemoryNetwork<SM>
{
    type Network = Connection<SM>;
    async fn new_client(&mut self, id: u64, _: &BasicNode) -> Connection<SM> {
        Connection {
            id,
            network: self.clone(),
        }
    }
}
impl<SM: RaftStateMachine<Config, SnapshotData = SnapshotFile>> RaftNetworkV2<Config>
    for Connection<SM>
{
    type SnapshotData = SnapshotFile;
    async fn append_entries(
        &mut self,
        req: AppendEntriesRequest<Config>,
        _: RPCOption,
    ) -> Result<AppendResult<Config>, RPCError<Config>> {
        self.node()?
            .append_entries(req)
            .await
            .map_err(|e| Unreachable::new(&e).into())
    }
    async fn vote(
        &mut self,
        req: VoteRequest<Config>,
        _: RPCOption,
    ) -> Result<VoteResponse<Config>, RPCError<Config>> {
        self.node()?
            .vote(req)
            .await
            .map_err(|e| Unreachable::new(&e).into())
    }
    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snapshot: Snapshot,
        cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
        _: RPCOption,
    ) -> Result<SnapshotResponse<Config>, StreamingError<Config>> {
        let node = self.node()?;
        tokio::select! {
            closed = cancel => Err(closed.into()),
            result = node.install_full_snapshot(vote, snapshot) => result.map_err(|e| Unreachable::new(&e).into()),
        }
    }
}

/// Local nodes use independent durable stores. Stopped nodes can reopen the same directory.
pub struct LocalCluster<A: Application> {
    dir: PathBuf,
    config: Arc<openraft::Config>,
    network: MemoryNetwork<StateStore<A>>,
    pub nodes: BTreeMap<u64, (RaftNode<StateStore<A>>, StateStore<A>)>,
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

impl<A: Application> Drop for LocalCluster<A> {
    fn drop(&mut self) {
        // Each running Raft owns a network handle. Release the reverse handles too.
        self.network.0.write().unwrap().clear();
    }
}
