use crate::{
    backend::*,
    tree::{Command, apply},
};
use open_consensus::{
    Config,
    openraft::{
        self, BasicNode, Entry, EntryPayload, LogId, RaftSnapshotBuilder, Snapshot, SnapshotMeta,
        StorageError, StoredMembership, storage::RaftStateMachine,
    },
};
use std::io::{self, Cursor};
type Id = LogId<u64>;
type Members = StoredMembership<u64, BasicNode>;
type Meta = SnapshotMeta<u64, BasicNode>;
type Err = StorageError<u64>;
fn err(e: io::Error) -> Err {
    openraft::StorageIOError::new(
        openraft::ErrorSubject::StateMachine,
        openraft::ErrorVerb::Write,
        openraft::AnyError::error(e.to_string()),
    )
    .into()
}
fn position(db: &dyn ReadView) -> io::Result<(Option<Id>, Members)> {
    Ok((
        fetch(db, b"last")?,
        fetch(db, b"members")?.unwrap_or_default(),
    ))
}
fn snap(meta: Meta, data: Vec<u8>) -> Snapshot<Config> {
    Snapshot {
        meta,
        snapshot: Box::new(Cursor::new(data)),
    }
}
impl RaftSnapshotBuilder<Config> for Store {
    async fn build_snapshot(&mut self) -> Result<Snapshot<Config>, Err> {
        let _snapshot = self.snapshot.lock();
        let db = &self.backend;
        let ((last_log_id, last_membership), rows) = {
            let view = db.view();
            (
                position(view.as_ref()).map_err(err)?,
                view.scan(b"d", b"", usize::MAX).map_err(err)?,
            )
        };
        let meta = Meta {
            last_log_id,
            last_membership,
            snapshot_id: format!("{last_log_id:?}"),
        };

        let bytes = encode(&rows).map_err(err)?;
        db.commit(
            Records::from([(
                b"@snapshot".to_vec(),
                encode(&(&meta, &bytes)).map_err(err)?,
            )]),
            false,
        )
        .map_err(err)?;
        Ok(snap(meta, bytes))
    }
}
impl RaftStateMachine<Config> for Store {
    type SnapshotBuilder = Self;
    async fn get_snapshot_builder(&mut self) -> Self {
        self.clone()
    }
    async fn applied_state(&mut self) -> Result<(Option<Id>, Members), Err> {
        position(self.backend.view().as_ref()).map_err(err)
    }
    async fn apply<I>(&mut self, entries: I) -> Result<Vec<Vec<u8>>, Err>
    where
        I: IntoIterator<Item = Entry<Config>> + Send,
        I::IntoIter: Send,
    {
        let mut out = vec![];
        let db = &self.backend;
        for e in entries {
            let mut batch = Records::new();
            let response = match e.payload {
                EntryPayload::Blank => vec![],
                EntryPayload::Membership(m) => {
                    batch.insert(
                        b"members".to_vec(),
                        encode(&Members::new(Some(e.log_id), m)).map_err(err)?,
                    );
                    vec![]
                }
                EntryPayload::Normal(bytes) => {
                    let cmd: Command = decode(&bytes).map_err(err)?;
                    let reply = apply(db.as_ref(), &mut batch, cmd).map_err(err)?;
                    if reply.is_err() {
                        batch.clear()
                    }
                    encode(&reply).map_err(err)?
                }
            };
            batch.insert(b"last".to_vec(), encode(&e.log_id).map_err(err)?);
            db.commit(batch, false).map_err(err)?;
            out.push(response);
        }
        Ok(out)
    }
    async fn begin_receiving_snapshot(&mut self) -> Result<Box<Cursor<Vec<u8>>>, Err> {
        Ok(Box::default())
    }
    async fn install_snapshot(
        &mut self,
        meta: &Meta,
        data: Box<Cursor<Vec<u8>>>,
    ) -> Result<(), Err> {
        let bytes = data.into_inner();
        let mut rows: Records = decode(&bytes).map_err(err)?;
        let last: Option<Id> = rows
            .get(b"last".as_slice())
            .map(|v| decode(v))
            .transpose()
            .map_err(err)?;
        let members: Members = rows
            .get(b"members".as_slice())
            .map(|v| decode(v))
            .transpose()
            .map_err(err)?
            .unwrap_or_default();
        if last != meta.last_log_id || members != meta.last_membership {
            return Err(err(io::Error::other("snapshot position mismatch")));
        }
        rows.insert(b"@snapshot".to_vec(), encode(&(meta, bytes)).map_err(err)?);
        let _install = self.snapshot.lock();
        self.backend.commit(rows, true).map_err(err)
    }
    async fn get_current_snapshot(&mut self) -> Result<Option<Snapshot<Config>>, Err> {
        Ok(fetch(self.backend.as_ref(), b"@snapshot")
            .map_err(err)?
            .map(|(m, b)| snap(m, b)))
    }
}
