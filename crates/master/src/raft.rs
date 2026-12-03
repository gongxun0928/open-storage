//! TCP transport for a configured group. One bounded request per connection.
use open_common::{Error, RaftConfig};
use open_consensus::{
    Config, Faults, LogStore, RaftNode,
    openraft::{
        self, BasicNode,
        error::{InstallSnapshotError, RPCError, RaftError, Unreachable},
        network::{RPCOption, RaftNetwork, RaftNetworkFactory},
        raft::*,
        storage::RaftStateMachine,
    },
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{collections::BTreeMap, io, path::Path, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::{JoinHandle, JoinSet},
};

#[derive(Serialize, Deserialize)]
enum Rpc {
    Append(AppendEntriesRequest<Config>),
    Vote(VoteRequest<u64>),
    Install(InstallSnapshotRequest<Config>),
}

async fn read<T: DeserializeOwned>(s: &mut TcpStream) -> io::Result<T> {
    let len = s.read_u32().await? as usize;
    if len > 64 << 20 {
        return Err(io::Error::other("raft frame exceeds limit"));
    }
    let mut bytes = vec![0; len];
    s.read_exact(&mut bytes).await?;
    bincode::deserialize(&bytes).map_err(io::Error::other)
}
async fn write<T: Serialize>(s: &mut TcpStream, value: &T) -> io::Result<()> {
    let bytes = bincode::serialize(value).map_err(io::Error::other)?;
    if bytes.len() > 64 << 20 {
        return Err(io::Error::other("raft frame exceeds limit"));
    }
    s.write_u32(bytes.len() as u32).await?;
    s.write_all(&bytes).await
}
async fn dispatch(mut s: TcpStream, node: RaftNode) -> io::Result<()> {
    s.set_nodelay(true)?;
    match read(&mut s).await? {
        Rpc::Append(r) => {
            write(
                &mut s,
                &node.append_entries(r).await.map_err(io::Error::other)?,
            )
            .await
        }
        Rpc::Vote(r) => write(&mut s, &node.vote(r).await.map_err(io::Error::other)?).await,
        Rpc::Install(r) => {
            write(
                &mut s,
                &node.install_snapshot(r).await.map_err(io::Error::other)?,
            )
            .await
        }
    }
}
struct Network;
struct Peer(String);
impl RaftNetworkFactory<Config> for Network {
    type Network = Peer;
    async fn new_client(&mut self, _: u64, node: &BasicNode) -> Peer {
        Peer(node.addr.clone())
    }
}
impl Peer {
    async fn call<T: DeserializeOwned, E>(
        &self,
        r: Rpc,
        opt: RPCOption,
    ) -> Result<T, RPCError<u64, BasicNode, RaftError<u64, E>>>
    where
        E: std::error::Error,
    {
        tokio::time::timeout(opt.hard_ttl(), async {
            let mut s = TcpStream::connect(&self.0).await?;
            s.set_nodelay(true)?;
            write(&mut s, &r).await?;
            read(&mut s).await
        })
        .await
        .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?
        .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))
    }
}
type Remote<E = openraft::error::Infallible> = RPCError<u64, BasicNode, RaftError<u64, E>>;
impl RaftNetwork<Config> for Peer {
    async fn append_entries(
        &mut self,
        r: AppendEntriesRequest<Config>,
        o: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, Remote> {
        self.call(Rpc::Append(r), o).await
    }
    async fn vote(
        &mut self,
        r: VoteRequest<u64>,
        o: RPCOption,
    ) -> Result<VoteResponse<u64>, Remote> {
        self.call(Rpc::Vote(r), o).await
    }
    async fn install_snapshot(
        &mut self,
        r: InstallSnapshotRequest<Config>,
        o: RPCOption,
    ) -> Result<InstallSnapshotResponse<u64>, Remote<InstallSnapshotError>> {
        self.call(Rpc::Install(r), o).await
    }
}
pub(crate) async fn start<S: RaftStateMachine<Config>>(
    cfg: &RaftConfig,
    dir: &Path,
    state: S,
) -> open_common::Result<(RaftNode, JoinHandle<()>)> {
    let err = |s: String| Error::Consensus(s);
    let addr = cfg
        .peers
        .get(&cfg.node_id)
        .ok_or_else(|| Error::InvalidArgument("missing local raft address".into()))?;
    let listener = TcpListener::bind(addr).await?;
    let logs = LogStore::open(dir, 8 << 20, Faults::default())?;
    let node = RaftNode::new(
        cfg.node_id,
        Arc::new(openraft::Config::default()),
        Network,
        logs,
        state,
    )
    .await
    .map_err(|e| err(e.to_string()))?;
    let server = node.clone();
    let task = tokio::spawn(async move {
        let mut tasks = JoinSet::new();
        loop {
            tokio::select! {
                Ok((stream,_))=listener.accept(), if tasks.len()<256 =>{let n=server.clone(); tasks.spawn(async move{ let _=tokio::time::timeout(Duration::from_secs(30),dispatch(stream,n)).await; });}
                Some(_)=tasks.join_next()=>{}
            }
        }
    });
    let ready = async {
        if cfg.peers.keys().next() == Some(&cfg.node_id)
            && !node
                .is_initialized()
                .await
                .map_err(|e| err(e.to_string()))?
        {
            let voters = cfg
                .peers
                .iter()
                .map(|(id, a)| (*id, BasicNode::new(a.to_string())))
                .collect::<BTreeMap<_, _>>();
            node.initialize(voters)
                .await
                .map_err(|e| err(e.to_string()))?;
        }
        if cfg.peers.len() == 1 {
            node.wait(Some(Duration::from_secs(10)))
                .current_leader(cfg.node_id, "single voter")
                .await
                .map_err(|e| err(e.to_string()))?;
        }
        Ok(())
    }
    .await;
    if let Err(e) = ready {
        task.abort();
        let _ = node.shutdown().await;
        return Err(e);
    }
    Ok((node, task))
}
