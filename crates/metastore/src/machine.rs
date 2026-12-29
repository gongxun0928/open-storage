use crate::{
    backend::*,
    tree::{self, Command, apply},
};
use futures::{Stream, StreamExt};
use open_consensus::{
    Config, CrashPoint, Entry, Id, Membership as Members, Meta, Snapshot, SnapshotFile,
    openraft::{
        EntryPayload, RaftSnapshotBuilder,
        storage::{EntryResponder, RaftStateMachine},
    },
};
use std::io;

fn position(db: &dyn ReadView) -> io::Result<(Option<Id>, Members)> {
    Ok((
        fetch(db, b"last")?,
        fetch(db, b"members")?.unwrap_or_default(),
    ))
}
fn open_snapshot(meta: Meta, path: &std::path::Path) -> io::Result<Snapshot> {
    let file = std::fs::File::open(path)?;
    Ok(Snapshot {
        meta,
        snapshot: SnapshotFile::from_std_file(file),
    })
}
impl RaftSnapshotBuilder<Config> for Store {
    type SnapshotData = SnapshotFile;
    async fn build_snapshot(&mut self) -> Result<Snapshot, io::Error> {
        let store = self.clone();
        tokio::task::spawn_blocking(move || store.build_local_snapshot())
            .await
            .map_err(io::Error::other)?
    }
}

impl Store {
    fn build_local_snapshot(&self) -> Result<Snapshot, io::Error> {
        let _snapshot = self.snapshot.publish.blocking_lock();
        self.snapshot.check_running()?;
        let db = &self.backend;

        let (meta, file_name, total_len, checksum) = {
            let view = db.view();
            let (last_log_id, last_membership) = position(view.as_ref())?;
            let meta = Meta {
                last_log_id,
                last_membership,
            };
            let file_name = next_snapshot_file_name(&self.snapshot_dir, last_log_id)?;
            let final_path = self.snapshot_dir.join(&file_name);
            let (tmp_path, total_len, checksum) =
                write_snapshot_records(&self.snapshot_dir, &file_name, |start| {
                    #[cfg(test)]
                    if start != REPLICATED_START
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
                })?;
            self.faults.check(CrashPoint::BeforeRename)?;
            std::fs::rename(&tmp_path, &final_path)?;
            self.faults.check(CrashPoint::AfterRename)?;
            self.faults.check(CrashPoint::BeforeDirSync)?;
            std::fs::File::open(&self.snapshot_dir).and_then(|d| d.sync_all())?;
            self.faults.check(CrashPoint::AfterDirSync)?;
            (meta, file_name, total_len, checksum)
        };

        let desc = SnapshotDescriptor {
            meta: meta.clone(),
            file_name: file_name.clone(),
            file_len: total_len,
            checksum,
        };
        self.faults.check(CrashPoint::BeforePurge)?;
        db.apply_batch(
            Records::from([(b"@snapshot".to_vec(), encode(&desc)?)]),
            Vec::new(),
        )?;
        self.faults.check(CrashPoint::AfterPurge)?;
        cleanup_unreferenced_snapshots(&self.snapshot_dir, Some(&file_name))?;
        open_snapshot(meta, &self.snapshot_dir.join(&file_name))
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
        if let Command::Native(op) = &cmd
            && let crate::native::Mutation::BeginBuild(input) = op.as_ref()
        {
            self.build_hints.remember(&request, input);
        }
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
        let previous: Id = fetch(view.as_ref(), b"last").ok()??;
        let index = previous.index.checked_add(1)?;
        let mut rows = Records::new();
        let imported = tree::import(view.as_ref(), &mut rows, index, entries)
            .ok()?
            .ok()?;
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
    type SnapshotData = SnapshotFile;
    async fn get_snapshot_builder(&mut self) -> Self {
        self.clone()
    }
    async fn applied_state(&mut self) -> Result<(Option<Id>, Members), io::Error> {
        position(self.backend.view().as_ref())
    }
    async fn apply<S>(&mut self, mut entries: S) -> io::Result<()>
    where
        S: Stream<Item = io::Result<EntryResponder<Config>>> + Unpin + Send,
    {
        while let Some(item) = entries.next().await {
            let (entry, responder) = item?;
            let response = self.apply_entry(entry).await?;
            if let Some(tx) = responder {
                tx.send(response);
            }
        }
        Ok(())
    }
    async fn install_snapshot(&mut self, meta: &Meta, data: SnapshotFile) -> Result<(), io::Error> {
        let _install = self.snapshot.publish.lock().await;
        let tmp_path = data.stage(&self.snapshot_dir).await?;
        let summary = stream_snapshot_batches(&tmp_path, |_| Ok(()))?;
        if summary.last != meta.last_log_id || summary.members != meta.last_membership {
            return Err(io::Error::other("snapshot position mismatch"));
        }

        let file_name = next_snapshot_file_name(&self.snapshot_dir, meta.last_log_id)?;
        let final_path = self.snapshot_dir.join(&file_name);
        self.faults.check(CrashPoint::BeforeRename)?;
        tmp_path.persist(&final_path)?;
        self.faults.check(CrashPoint::AfterRename)?;
        self.faults.check(CrashPoint::BeforeDirSync)?;
        std::fs::File::open(&self.snapshot_dir).and_then(|d| d.sync_all())?;
        self.faults.check(CrashPoint::AfterDirSync)?;

        let desc = SnapshotDescriptor {
            meta: meta.clone(),
            file_name: file_name.clone(),
            file_len: summary.file_len,
            checksum: summary.checksum,
        };
        self.faults.check(CrashPoint::BeforePurge)?;
        self.replace_from_snapshot(&desc)?;
        self.faults.check(CrashPoint::AfterPurge)?;
        cleanup_unreferenced_snapshots(&self.snapshot_dir, Some(&file_name))?;
        Ok(())
    }
    async fn get_current_snapshot(&mut self) -> Result<Option<Snapshot>, io::Error> {
        let Some(desc) = fetch::<SnapshotDescriptor>(self.backend.as_ref(), b"@snapshot")? else {
            return Ok(None);
        };
        let path = self.snapshot_dir.join(&desc.file_name);
        let file = std::fs::File::open(&path)?;
        if file.metadata()?.len() != desc.file_len {
            return Err(io::Error::other("snapshot file length mismatch"));
        }
        Ok(Some(Snapshot {
            meta: desc.meta,
            snapshot: SnapshotFile::from_std_file(file),
        }))
    }
}

impl Store {
    async fn apply_entry(&mut self, e: Entry) -> io::Result<Vec<u8>> {
        let db = &self.backend;
        let mut batch = Records::new();
        let mut additions = None;
        let response = match e.payload {
            EntryPayload::Blank => vec![],
            EntryPayload::Membership(m) => {
                batch.insert(
                    b"members".to_vec(),
                    encode(&Members::new(Some(e.log_id), m))?,
                );
                vec![]
            }
            EntryPayload::Normal(open_consensus::CommandBytes(bytes)) => {
                if let Some(prepared) = self.take_prepared(e.log_id.index, &bytes) {
                    additions = prepared.first_new.map(|first_new| Additions {
                        index: e.log_id.index,
                        first_new,
                    });
                    batch = prepared.rows;
                    prepared.reply
                } else {
                    let cmd = match self.build_hints.take(&bytes) {
                        Some(cmd) => cmd,
                        None => decode(&bytes)?,
                    };
                    let reply = apply(db.as_ref(), &mut batch, e.log_id.index, cmd)?;
                    if reply.is_err() {
                        batch.clear()
                    }
                    encode(&reply)?
                }
            }
        };
        batch.insert(b"last".to_vec(), encode(&e.log_id)?);
        if additions.is_some() {
            #[cfg(test)]
            if let Some(gate) = self.apply_gate.get() {
                gate.pause().await;
            }
            self.adding.send_replace(additions);
        }
        #[cfg(test)]
        if let Some(gate) = self.apply_gate.get() {
            gate.pause().await;
        }
        let result = self.commit(batch, false);
        if additions.is_some() {
            self.adding.send_replace(None);
        }
        result?;
        Ok(response)
    }
    #[cfg(test)]
    pub(crate) async fn apply_entries(
        &mut self,
        entries: impl IntoIterator<Item = Entry>,
    ) -> io::Result<Vec<Vec<u8>>> {
        let mut replies = vec![];
        for entry in entries {
            replies.push(self.apply_entry(entry).await?);
        }
        Ok(replies)
    }
}
