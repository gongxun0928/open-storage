//! OpenRaft storage and in-process transport shared by metadata services.
mod disk;
mod log;
mod network;
mod state;
pub use disk::{CrashPoint, Faults};
pub use log::LogStore;
pub use network::{LocalCluster, MemoryNetwork};
pub use openraft;
pub use state::{Application, StateStore};

use std::{
    io::{self, Cursor, SeekFrom},
    path::PathBuf,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, AsyncSeek, AsyncWrite, ReadBuf};

pub enum SnapshotFile {
    Memory(Cursor<Vec<u8>>),
    File {
        file: tokio::fs::File,
        staged_path: Option<PathBuf>,
    },
}

impl Default for SnapshotFile {
    fn default() -> Self {
        Self::Memory(Cursor::new(Vec::new()))
    }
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

    pub fn from_staged_file(file: std::fs::File, path: PathBuf) -> Self {
        Self::File {
            file: tokio::fs::File::from_std(file),
            staged_path: Some(path),
        }
    }

    pub fn take_staged_path(&mut self) -> Option<PathBuf> {
        match self {
            Self::Memory(_) => None,
            Self::File { staged_path, .. } => staged_path.take(),
        }
    }

    pub async fn sync_all(&mut self) -> io::Result<()> {
        match self {
            Self::Memory(_) => Ok(()),
            Self::File { file, .. } => file.sync_all().await,
        }
    }
}

impl Drop for SnapshotFile {
    fn drop(&mut self) {
        if let Self::File {
            staged_path: Some(path),
            ..
        } = self
        {
            let _ = std::fs::remove_file(path);
        }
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

impl AsyncWrite for SnapshotFile {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match &mut *self {
            Self::Memory(c) => Pin::new(c).poll_write(cx, buf),
            Self::File { file, .. } => Pin::new(file).poll_write(cx, buf),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut *self {
            Self::Memory(c) => Pin::new(c).poll_flush(cx),
            Self::File { file, .. } => Pin::new(file).poll_flush(cx),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut *self {
            Self::Memory(c) => Pin::new(c).poll_shutdown(cx),
            Self::File { file, .. } => Pin::new(file).poll_shutdown(cx),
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

openraft::declare_raft_types!(pub Config: D = Vec<u8>, R = Vec<u8>, SnapshotData = SnapshotFile);
pub type RaftNode = openraft::Raft<Config>;
type Id = openraft::LogId<u64>;
type Entry = openraft::Entry<Config>;
type Membership = openraft::StoredMembership<u64, openraft::BasicNode>;
type StoreError = openraft::StorageError<u64>;

fn storage_err(e: impl std::fmt::Display) -> StoreError {
    openraft::StorageIOError::new(
        openraft::ErrorSubject::Store,
        openraft::ErrorVerb::Write,
        openraft::AnyError::error(e.to_string()),
    )
    .into()
}

#[cfg(test)]
mod tests;
