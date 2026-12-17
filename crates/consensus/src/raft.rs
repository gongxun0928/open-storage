//! TCP transport for a configured group. One bounded request per connection.
use crate::{Config, Faults, Id, LogStore, Meta, RaftNode, Snapshot, SnapshotFile, Vote};
use open_common::{Error, RaftConfig};
use openraft::{
    BasicNode,
    errors::{RPCError, ReplicationClosed, StreamingError, Unreachable},
    network::{RPCOption, RaftNetworkFactory, RaftNetworkV2},
    raft::{
        AppendEntriesRequest, AppendError, AppendResult, ConflictHint, SnapshotResponse,
        VoteRequest, VoteResponse,
    },
    storage::RaftStateMachine,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{collections::BTreeMap, io, path::Path, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::{JoinHandle, JoinSet},
};

// The v2 transport sends and installs an entire snapshot in one RPC.
const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(300);
const INCOMING_PREFIX: &str = "raft-install-";

#[derive(Serialize, Deserialize)]
enum Rpc {
    Append(AppendEntriesRequest<Config>),
    Vote(VoteRequest<Config>),
    Install(Vote, Meta, u64),
}

// OpenRaft leaves the wire representation of AppendResult to the transport.
#[derive(Serialize, Deserialize)]
enum AppendReply {
    Accepted(Option<Id>),
    Conflict(Id, Option<Vec<Id>>),
    HigherVote(Vote),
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
async fn dispatch<S: RaftStateMachine<Config, SnapshotData = SnapshotFile>>(
    mut s: TcpStream,
    node: RaftNode<S>,
    incoming: &Path,
) -> io::Result<()> {
    s.set_nodelay(true)?;
    let request = tokio::time::timeout(Duration::from_secs(30), read(&mut s)).await??;
    match request {
        Rpc::Append(r) => {
            let reply = match node.append_entries(r).await.map_err(io::Error::other)? {
                Ok(id) => AppendReply::Accepted(id),
                Err(AppendError::Conflict { log_id, hint }) => {
                    AppendReply::Conflict(log_id, hint.map(|h| h.log_ids))
                }
                Err(AppendError::HigherVote(v)) => AppendReply::HigherVote(v),
            };
            write(&mut s, &reply).await
        }
        Rpc::Vote(r) => write(&mut s, &node.vote(r).await.map_err(io::Error::other)?).await,
        Rpc::Install(vote, meta, len) => {
            // Stream into a private file outside the published snapshot set.
            // An interrupted stream must never reach the state machine.
            let (file, path) = tempfile::Builder::new()
                .prefix(INCOMING_PREFIX)
                .tempfile_in(incoming)?
                .into_parts();
            let mut file = tokio::fs::File::from_std(file);
            let copied = tokio::io::copy(&mut (&mut s).take(len), &mut file).await?;
            if copied != len {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            file.flush().await?;
            file.rewind().await?;
            let snapshot = SnapshotFile::File {
                file,
                staged_path: Some(path),
            };
            let response = node
                .install_full_snapshot(vote, Snapshot { meta, snapshot })
                .await
                .map_err(io::Error::other)?;
            write(&mut s, &response).await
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
    async fn call<T: DeserializeOwned>(
        &self,
        request: Rpc,
        opt: RPCOption,
        data: Option<SnapshotFile>,
    ) -> Result<T, Unreachable<Config>> {
        tokio::time::timeout(opt.hard_ttl(), async {
            let mut stream = TcpStream::connect(&self.0).await?;
            stream.set_nodelay(true)?;
            write(&mut stream, &request).await?;
            if let Some(mut data) = data {
                tokio::io::copy(&mut data, &mut stream).await?;
            }
            read(&mut stream).await
        })
        .await
        .map_err(|e| Unreachable::new(&e))?
        .map_err(|e| Unreachable::new(&e))
    }
}
impl RaftNetworkV2<Config> for Peer {
    type SnapshotData = SnapshotFile;
    async fn append_entries(
        &mut self,
        request: AppendEntriesRequest<Config>,
        opt: RPCOption,
    ) -> Result<AppendResult<Config>, RPCError<Config>> {
        Ok(match self.call(Rpc::Append(request), opt, None).await? {
            AppendReply::Accepted(id) => Ok(id),
            AppendReply::Conflict(log_id, hint) => Err(AppendError::Conflict {
                log_id,
                hint: hint.map(ConflictHint::new),
            }),
            AppendReply::HigherVote(v) => Err(AppendError::HigherVote(v)),
        })
    }
    async fn vote(
        &mut self,
        request: VoteRequest<Config>,
        opt: RPCOption,
    ) -> Result<VoteResponse<Config>, RPCError<Config>> {
        Ok(self.call(Rpc::Vote(request), opt, None).await?)
    }
    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snap: Snapshot,
        cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
        opt: RPCOption,
    ) -> Result<SnapshotResponse<Config>, StreamingError<Config>> {
        let Snapshot { meta, mut snapshot } = snap;
        let len = snapshot
            .seek(io::SeekFrom::End(0))
            .await
            .map_err(|e| Unreachable::new(&e))?;
        snapshot.rewind().await.map_err(|e| Unreachable::new(&e))?;
        tokio::select! {
            closed = cancel => Err(closed.into()),
            res = self.call(Rpc::Install(vote, meta, len), opt, Some(snapshot)) => Ok(res?),
        }
    }
}

pub async fn start<S: RaftStateMachine<Config, SnapshotData = SnapshotFile>>(
    cfg: &RaftConfig,
    dir: &Path,
    state: S,
) -> open_common::Result<(RaftNode<S>, JoinHandle<()>)> {
    let err = |s: String| Error::Consensus(s);
    let addr = cfg
        .peers
        .get(&cfg.node_id)
        .ok_or_else(|| Error::InvalidArgument("missing local raft address".into()))?;
    let listener = TcpListener::bind(addr).await?;
    let logs = LogStore::open(dir, 8 << 20, Faults::default())?;
    let incoming = dir.join("incoming");
    std::fs::create_dir_all(&incoming)?;
    // TempPath removes canceled transfers. Clean up interrupted processes
    // before accepting any new streams for this data directory.
    for entry in std::fs::read_dir(&incoming)? {
        let entry = entry?;
        if entry
            .file_name()
            .as_encoded_bytes()
            .starts_with(INCOMING_PREFIX.as_bytes())
        {
            std::fs::remove_file(entry.path())?;
        }
    }
    let node = RaftNode::new(
        cfg.node_id,
        Arc::new(openraft::Config {
            install_snapshot_timeout: SNAPSHOT_TIMEOUT.as_millis() as u64,
            enable_local_lease_read: Some(cfg.peers.len() == 1),
            ..Default::default()
        }),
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
                Ok((stream, _)) = listener.accept(), if tasks.len() < 256 => {
                    let node = server.clone();
                    let incoming = incoming.clone();
                    tasks.spawn(async move {
                        let _ = tokio::time::timeout(
                            SNAPSHOT_TIMEOUT, dispatch(stream, node, &incoming)
                        ).await;
                    });
                }
                Some(_) = tasks.join_next() => {}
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

#[cfg(test)]
mod tests;
