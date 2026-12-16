use crate::{
    backend::*,
    tree::{self, Command, apply},
};
use open_consensus::{
    Config, CrashPoint, SnapshotFile,
    openraft::{
        self, BasicNode, Entry, EntryPayload, LogId, RaftSnapshotBuilder, Snapshot, SnapshotMeta,
        StorageError, StoredMembership, storage::RaftStateMachine,
    },
};
use std::{
    io::{self, SeekFrom},
    sync::atomic::{AtomicU64, Ordering},
};
use tokio::io::{AsyncSeekExt, AsyncWriteExt};

type Id = LogId<u64>;
type Members = StoredMembership<u64, BasicNode>;
type Meta = SnapshotMeta<u64, BasicNode>;
type Err = StorageError<u64>;

static RECEIVE_SEQ: AtomicU64 = AtomicU64::new(1);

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
fn open_snapshot(meta: Meta, path: &std::path::Path) -> io::Result<Snapshot<Config>> {
    let file = std::fs::File::open(path)?;
    Ok(Snapshot {
        meta,
        snapshot: Box::new(SnapshotFile::from_std_file(file)),
    })
}
impl RaftSnapshotBuilder<Config> for Store {
    async fn build_snapshot(&mut self) -> Result<Snapshot<Config>, Err> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || store.build_local_snapshot())
            .await
            .map_err(|e| err(io::Error::other(e)))?
    }
}

impl Store {
    fn build_local_snapshot(&self) -> Result<Snapshot<Config>, Err> {
        let _snapshot = self.snapshot.publish.blocking_lock();
        self.snapshot.check_running().map_err(err)?;
        let db = &self.backend;

        let (meta, file_name, total_len, checksum) = {
            let view = db.view();
            let (last_log_id, last_membership) = position(view.as_ref()).map_err(err)?;
            let meta = Meta {
                last_log_id,
                last_membership,
                snapshot_id: format!("{last_log_id:?}"),
            };
            let file_name =
                next_snapshot_file_name(&self.snapshot_dir, last_log_id).map_err(err)?;
            let final_path = self.snapshot_dir.join(&file_name);
            let (tmp_path, total_len, checksum) =
                write_snapshot_records(&self.snapshot_dir, &file_name, |start| {
                    #[cfg(test)]
                    if start != b"d"
                        && let Some(probe) = self.snapshot.between_pages.get()
                    {
                        probe();
                    }
                    self.snapshot.check_running()?;
                    view.scan(start, b"", SNAPSHOT_BATCH_SIZE)
                })
                .and_then(|output| {
                    // Once renamed, finish publishing the descriptor atomically.
                    self.snapshot.check_running()?;
                    Ok(output)
                })
                .inspect_err(|_| {
                    let _ = std::fs::remove_file(final_path.with_extension("tmp"));
                })
                .map_err(err)?;
            self.faults.check(CrashPoint::BeforeRename).map_err(err)?;
            std::fs::rename(&tmp_path, &final_path).map_err(err)?;
            self.faults.check(CrashPoint::AfterRename).map_err(err)?;
            self.faults.check(CrashPoint::BeforeDirSync).map_err(err)?;
            std::fs::File::open(&self.snapshot_dir)
                .and_then(|d| d.sync_all())
                .map_err(err)?;
            self.faults.check(CrashPoint::AfterDirSync).map_err(err)?;
            (meta, file_name, total_len, checksum)
        };

        let desc = SnapshotDescriptor {
            meta: meta.clone(),
            file_name: file_name.clone(),
            file_len: total_len,
            checksum,
        };
        self.faults.check(CrashPoint::BeforePurge).map_err(err)?;
        db.apply_batch(
            Records::from([(b"@snapshot".to_vec(), encode(&desc).map_err(err)?)]),
            Vec::new(),
        )
        .map_err(err)?;
        self.faults.check(CrashPoint::AfterPurge).map_err(err)?;
        cleanup_unreferenced_snapshots(&self.snapshot_dir, Some(&file_name)).map_err(err)?;
        open_snapshot(meta, &self.snapshot_dir.join(&file_name)).map_err(err)
    }
}

// Only the serial applier can publish this, after checking the committed
// command and its predecessor. It covers exactly one log index.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Additions {
    pub index: u64,
    pub first_new: u64,
}

// A local hint for the next log entry. The replicated command is unchanged.
// Followers, recovery and concurrent writers can always run tree::apply.
pub(crate) struct PreparedImport {
    previous: Id,
    first_new: Option<u64>,
    epoch: u64,
    request: Vec<u8>,
    rows: Records,
    reply: Vec<u8>,
}

impl Store {
    pub(crate) fn proposal(&self, cmd: Command) -> io::Result<Vec<u8>> {
        let request = encode(&cmd)?;
        // Only one batch can immediately follow the current position. Avoid
        // queuing writers behind speculative work, or blocking the applier.
        if let Command::ImportBatch(mut entries) = cmd
            && let Some(mut slot) = self.prepared.try_lock()
        {
            *slot = self.prepare_import(&request, &mut entries);
        }
        Ok(request)
    }

    fn prepare_import(
        &self,
        request: &[u8],
        entries: &mut [tree::ImportEntry],
    ) -> Option<PreparedImport> {
        // Get the applied ID and every tree key from the same snapshot.
        // A failed speculative read must not fail or acknowledge a proposal.
        let epoch = self.epoch.begin_read()?;
        let view = self.backend.view();
        let previous = fetch(view.as_ref(), b"last").ok()??;
        let mut rows = Records::new();
        let imported = tree::import(view.as_ref(), &mut rows, entries).ok()?.ok()?;
        if !self.epoch.valid(epoch) {
            return None;
        }
        Some(PreparedImport {
            previous,
            epoch,
            request: request.to_vec(),
            rows,
            first_new: imported.first_new,
            reply: encode(&tree::Outcome::Ok(imported.reply())).ok()?,
        })
    }

    fn take_prepared(&self, index: u64, request: &[u8]) -> Option<PreparedImport> {
        let candidate = self.prepared.try_lock()?.take()?;
        // Raft serializes Apply and snapshot installation. Compare the full
        // preceding LogId, even when the index matches, before reusing IDs.
        (candidate.previous.index.checked_add(1)? == index
            && candidate.request == request
            && self.epoch.valid(candidate.epoch)
            && fetch::<Id>(self.backend.as_ref(), b"last").ok()?? == candidate.previous)
            .then_some(candidate)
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
            let mut additions = None;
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
                    if let Some(prepared) = self.take_prepared(e.log_id.index, &bytes) {
                        additions = prepared.first_new.map(|first_new| Additions {
                            index: e.log_id.index,
                            first_new,
                        });
                        batch = prepared.rows;
                        prepared.reply
                    } else {
                        let reply = apply(db.as_ref(), &mut batch, decode(&bytes).map_err(err)?)
                            .map_err(err)?;
                        if reply.is_err() {
                            batch.clear()
                        }
                        encode(&reply).map_err(err)?
                    }
                }
            };
            batch.insert(b"last".to_vec(), encode(&e.log_id).map_err(err)?);
            if additions.is_some() {
                *self.adding.write() = additions;
            }
            #[cfg(test)]
            if let Some(gate) = self.apply_gate.get() {
                gate.pause().await;
            }
            let result = self.commit(batch, false);
            if additions.is_some() {
                *self.adding.write() = None;
            }
            result.map_err(err)?;
            out.push(response);
        }
        Ok(out)
    }
    async fn begin_receiving_snapshot(&mut self) -> Result<Box<SnapshotFile>, Err> {
        let seq = RECEIVE_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = self.snapshot_dir.join(format!("receiving-{seq}.tmp"));
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&path)
            .map_err(err)?;
        Ok(Box::new(SnapshotFile::from_staged_file(file, path)))
    }
    async fn install_snapshot(
        &mut self,
        meta: &Meta,
        mut data: Box<SnapshotFile>,
    ) -> Result<(), Err> {
        data.flush().await.map_err(err)?;
        data.sync_all().await.map_err(err)?;

        let file_name =
            next_snapshot_file_name(&self.snapshot_dir, meta.last_log_id).map_err(err)?;
        let final_path = self.snapshot_dir.join(&file_name);
        let tmp_path = if let Some(staged) = data.take_staged_path() {
            drop(data);
            staged
        } else {
            data.seek(SeekFrom::Start(0)).await.map_err(err)?;
            let tmp = final_path.with_extension("tmp");
            let mut out = tokio::fs::File::create(&tmp).await.map_err(err)?;
            tokio::io::copy(&mut *data, &mut out).await.map_err(err)?;
            out.flush().await.map_err(err)?;
            out.sync_all().await.map_err(err)?;
            tmp
        };

        let summary = stream_snapshot_batches(&tmp_path, |_| Ok(())).map_err(err)?;
        if summary.last != meta.last_log_id || summary.members != meta.last_membership {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(err(io::Error::other("snapshot position mismatch")));
        }

        let _install = self.snapshot.publish.lock().await;
        self.faults.check(CrashPoint::BeforeRename).map_err(err)?;
        std::fs::rename(&tmp_path, &final_path).map_err(err)?;
        self.faults.check(CrashPoint::AfterRename).map_err(err)?;
        self.faults.check(CrashPoint::BeforeDirSync).map_err(err)?;
        std::fs::File::open(&self.snapshot_dir)
            .and_then(|d| d.sync_all())
            .map_err(err)?;
        self.faults.check(CrashPoint::AfterDirSync).map_err(err)?;

        let desc = SnapshotDescriptor {
            meta: meta.clone(),
            file_name: file_name.clone(),
            file_len: summary.file_len,
            checksum: summary.checksum,
        };
        self.faults.check(CrashPoint::BeforePurge).map_err(err)?;
        self.replace_from_snapshot(&desc).map_err(err)?;
        self.faults.check(CrashPoint::AfterPurge).map_err(err)?;
        cleanup_unreferenced_snapshots(&self.snapshot_dir, Some(&file_name)).map_err(err)?;
        Ok(())
    }
    async fn get_current_snapshot(&mut self) -> Result<Option<Snapshot<Config>>, Err> {
        let Some(desc) =
            fetch::<SnapshotDescriptor>(self.backend.as_ref(), b"@snapshot").map_err(err)?
        else {
            return Ok(None);
        };
        let path = self.snapshot_dir.join(&desc.file_name);
        let file = std::fs::File::open(&path).map_err(err)?;
        if file.metadata().map_err(err)?.len() != desc.file_len {
            return Err(err(io::Error::other("snapshot file length mismatch")));
        }
        Ok(Some(Snapshot {
            meta: desc.meta,
            snapshot: Box::new(SnapshotFile::from_std_file(file)),
        }))
    }
}
