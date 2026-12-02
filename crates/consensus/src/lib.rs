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

openraft::declare_raft_types!(pub Config: D = Vec<u8>, R = Vec<u8>, SnapshotData = std::io::Cursor<Vec<u8>>);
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
