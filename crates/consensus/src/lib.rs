//! OpenRaft storage and transports shared by metadata services.
mod disk;
mod log;
mod network;
pub mod raft;
mod state;
pub use disk::{CrashPoint, Faults};
pub use log::LogStore;
pub use network::{LocalCluster, MemoryNetwork};
pub use openraft;
pub use state::{Application, StateStore};

use std::{
    io::{self, Cursor, SeekFrom},
    path::Path,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, AsyncSeek, AsyncSeekExt, AsyncWriteExt, ReadBuf};

pub enum SnapshotFile {
    Memory(Cursor<Vec<u8>>),
    File {
        file: tokio::fs::File,
        staged_path: Option<tempfile::TempPath>,
    },
}

impl SnapshotFile {
    pub fn from_bytes(bytes: Vec<u8>) -> Self {
        Self::Memory(Cursor::new(bytes))
    }

    pub fn from_std_file(file: std::fs::File) -> Self {
        Self::File {
            file: tokio::fs::File::from_std(file),
            staged_path: None,
        }
    }

    /// Reuse a completed incoming stream. In-process replicas instead have
    /// their own copy of the sender's snapshot, which must remain intact.
    pub async fn stage(mut self, dir: &Path) -> io::Result<tempfile::TempPath> {
        let (mut file, path) = match self {
            Self::File {
                file,
                staged_path: Some(path),
            } => (file, path),
            _ => {
                self.rewind().await?;
                let (file, path) = tempfile::NamedTempFile::new_in(dir)?.into_parts();
                let mut out = tokio::fs::File::from_std(file);
                tokio::io::copy(&mut self, &mut out).await?;
                (out, path)
            }
        };
        file.flush().await?;
        file.sync_all().await?;
        Ok(path)
    }
}

impl AsyncRead for SnapshotFile {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match &mut *self {
            Self::Memory(c) => Pin::new(c).poll_read(cx, buf),
            Self::File { file, .. } => Pin::new(file).poll_read(cx, buf),
        }
    }
}

impl AsyncSeek for SnapshotFile {
    fn start_seek(mut self: Pin<&mut Self>, position: SeekFrom) -> io::Result<()> {
        match &mut *self {
            Self::Memory(c) => Pin::new(c).start_seek(position),
            Self::File { file, .. } => Pin::new(file).start_seek(position),
        }
    }

    fn poll_complete(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        match &mut *self {
            Self::Memory(c) => Pin::new(c).poll_complete(cx),
            Self::File { file, .. } => Pin::new(file).poll_complete(cx),
        }
    }
}

// Raft formats application data for diagnostics. Never print command
// contents, which may include mount credentials.
#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
pub struct CommandBytes(pub Vec<u8>);

impl std::fmt::Display for CommandBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "command({} bytes)", self.0.len())
    }
}
impl std::fmt::Debug for CommandBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}
impl From<Vec<u8>> for CommandBytes {
    fn from(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }
}
openraft::declare_raft_types!(pub Config: D = CommandBytes, R = Vec<u8>);
pub type RaftNode<SM> = openraft::Raft<Config, SM>;
use openraft::type_config::alias;
pub type LeaderId = alias::CommittedLeaderIdOf<Config>;
pub type Id = alias::LogIdOf<Config>;
pub type Entry = alias::EntryOf<Config>;
pub type Membership = alias::StoredMembershipOf<Config>;
pub type Meta = alias::SnapshotMetaOf<Config>;
pub type Snapshot = alias::SnapshotOf<Config, SnapshotFile>;
pub type Vote = alias::VoteOf<Config>;

#[cfg(test)]
mod tests;
