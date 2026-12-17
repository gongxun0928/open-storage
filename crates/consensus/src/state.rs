use super::*;
use futures::{Stream, StreamExt};
use openraft::{
    EntryPayload, RaftSnapshotBuilder,
    storage::{EntryResponder, RaftStateMachine},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tokio::io::{AsyncReadExt, AsyncSeekExt};

/// A deterministic service state. Encode application-level errors in the response.
pub trait Application: Serialize + DeserializeOwned + Default + Send + Sync + 'static {
    fn apply(&mut self, command: &[u8]) -> Vec<u8>;
}

#[derive(Serialize, Deserialize, Default)]
struct Applied<A> {
    last: Option<Id>,
    membership: Membership,
    app: A,
}
struct Inner<A> {
    state: Applied<A>,
    dir: PathBuf,
    current: Option<(Meta, Vec<u8>)>,
    faults: Faults,
}
pub struct StateStore<A>(Arc<Mutex<Inner<A>>>);
impl<A> Clone for StateStore<A> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}
fn metadata<A>(state: &Applied<A>) -> Meta {
    Meta {
        last_log_id: state.last,
        last_membership: state.membership.clone(),
    }
}
impl<A: Application> StateStore<A> {
    pub fn open(dir: impl AsRef<Path>, faults: Faults) -> io::Result<Self> {
        let dir = dir.as_ref().to_owned();
        fs::create_dir_all(&dir)?;
        let (state, current) = if let Some((_, path)) = disk::numbered(&dir, "snapshot-")?.pop() {
            let bytes = fs::read(path)?;
            let state = bincode::deserialize(&bytes).map_err(io::Error::other)?;
            let meta = metadata(&state);
            (state, Some((meta, bytes)))
        } else {
            (Applied::default(), None)
        };
        Ok(Self(Arc::new(Mutex::new(Inner {
            state,
            current,
            dir,
            faults,
        }))))
    }
    pub fn inspect<T>(&self, f: impl FnOnce(Option<Id>, &A) -> T) -> T {
        let inner = self.0.lock().unwrap();
        f(inner.state.last, &inner.state.app)
    }
}
fn snapshot(meta: Meta, bytes: Vec<u8>) -> Snapshot {
    Snapshot {
        meta,
        snapshot: SnapshotFile::from_bytes(bytes),
    }
}
impl<A: Application> RaftSnapshotBuilder<Config> for StateStore<A> {
    type SnapshotData = SnapshotFile;
    async fn build_snapshot(&mut self) -> Result<Snapshot, io::Error> {
        let mut inner = self.0.lock().unwrap();
        let meta = metadata(&inner.state);
        let bytes = bincode::serialize(&inner.state).map_err(io::Error::other)?;
        disk::snapshot(
            &inner.dir,
            meta.last_log_id.map_or(0, |id| id.index),
            &bytes,
            &inner.faults,
        )?;
        inner.current = Some((meta.clone(), bytes.clone()));
        Ok(snapshot(meta, bytes))
    }
}
impl<A: Application> RaftStateMachine<Config> for StateStore<A> {
    type SnapshotBuilder = Self;
    type SnapshotData = SnapshotFile;
    async fn get_snapshot_builder(&mut self) -> Self {
        self.clone()
    }
    async fn applied_state(&mut self) -> Result<(Option<Id>, Membership), io::Error> {
        let inner = self.0.lock().unwrap();
        Ok((inner.state.last, inner.state.membership.clone()))
    }
    async fn apply<S>(&mut self, mut entries: S) -> io::Result<()>
    where
        S: Stream<Item = io::Result<EntryResponder<Config>>> + Unpin + Send,
    {
        while let Some(item) = entries.next().await {
            let (e, responder) = item?;
            let response = {
                let mut inner = self.0.lock().unwrap();
                let state = &mut inner.state;
                state.last = Some(e.log_id);
                match e.payload {
                    EntryPayload::Normal(cmd) => state.app.apply(&cmd.0),
                    EntryPayload::Membership(m) => {
                        state.membership = Membership::new(Some(e.log_id), m);
                        vec![]
                    }
                    EntryPayload::Blank => vec![],
                }
            };
            if let Some(tx) = responder {
                tx.send(response);
            }
        }
        Ok(())
    }
    async fn install_snapshot(
        &mut self,
        meta: &Meta,
        mut data: SnapshotFile,
    ) -> Result<(), io::Error> {
        data.rewind().await?;
        let mut bytes = Vec::new();
        data.read_to_end(&mut bytes).await?;
        let state: Applied<A> = bincode::deserialize(&bytes).map_err(io::Error::other)?;
        if (state.last, &state.membership) != (meta.last_log_id, &meta.last_membership) {
            return Err(io::Error::other("snapshot metadata mismatch"));
        }
        let mut inner = self.0.lock().unwrap();
        disk::snapshot(
            &inner.dir,
            state.last.map_or(0, |id| id.index),
            &bytes,
            &inner.faults,
        )?;
        inner.state = state;
        inner.current = Some((meta.clone(), bytes));
        Ok(())
    }
    async fn get_current_snapshot(&mut self) -> Result<Option<Snapshot>, io::Error> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .current
            .clone()
            .map(|(m, b)| snapshot(m, b)))
    }
}
