use super::*;
use bincode::Options;
use openraft::{
    RaftLogReader, Vote,
    storage::{LogFlushed, LogState, RaftLogStorage},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io,
    ops::RangeBounds,
    path::Path,
    sync::{Arc, Mutex},
};

#[derive(Serialize, Deserialize, Default)]
struct Logs {
    vote: Option<Vote<u64>>,
    committed: Option<Id>,
    purged: Option<Id>,
    entries: BTreeMap<u64, Entry>,
}
#[derive(Serialize, Deserialize)]
enum Record {
    Vote(Vote<u64>),
    Commit(Option<Id>),
    Entries(Vec<Entry>),
    Truncate(u64),
    Checkpoint(Logs),
}

// A CRC-valid record from another format must stop recovery even at the tail.
const WAL_FORMAT: &[u8; 4] = b"OSW1";

impl Record {
    fn encode(&self) -> io::Result<Vec<u8>> {
        bincode::serialize(&(WAL_FORMAT, self)).map_err(io::Error::other)
    }
    fn decode(bytes: &[u8]) -> io::Result<Self> {
        let payload = bytes.strip_prefix(WAL_FORMAT).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "unsupported Raft WAL format, expected OSW1",
            )
        })?;
        bincode::options()
            .with_fixint_encoding()
            .reject_trailing_bytes()
            .deserialize(payload)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }
}

impl Logs {
    fn apply(&mut self, record: Record) {
        match record {
            Record::Vote(v) => self.vote = Some(v),
            Record::Commit(id) => self.committed = id,
            Record::Entries(batch) => self
                .entries
                .extend(batch.into_iter().map(|e| (e.log_id.index, e))),
            Record::Truncate(index) => {
                self.entries.split_off(&index);
            }
            Record::Checkpoint(state) => *self = state,
        }
    }
}
struct Inner {
    logs: Logs,
    wal: disk::Wal,
}
#[derive(Clone)]
pub struct LogStore(Arc<Mutex<Inner>>);
impl LogStore {
    pub fn open(dir: impl AsRef<Path>, segment_bytes: u64, faults: Faults) -> io::Result<Self> {
        let mut logs = Logs::default();
        let wal = disk::Wal::open(dir.as_ref(), segment_bytes, faults, |bytes| {
            logs.apply(Record::decode(bytes)?);
            Ok(())
        })?;
        Ok(Self(Arc::new(Mutex::new(Inner { wal, logs }))))
    }
    fn save(&self, record: Record) -> io::Result<()> {
        let bytes = record.encode()?;
        let mut inner = self.0.lock().unwrap();
        inner.wal.append(&bytes, false)?;
        inner.logs.apply(record);
        Ok(())
    }
}
impl RaftLogReader<Config> for LogStore {
    async fn try_get_log_entries<R: RangeBounds<u64> + Clone + std::fmt::Debug + Send>(
        &mut self,
        range: R,
    ) -> Result<Vec<Entry>, StoreError> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .logs
            .entries
            .range(range)
            .map(|(_, e)| e.clone())
            .collect())
    }
}
impl RaftLogStorage<Config> for LogStore {
    type LogReader = Self;
    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }
    async fn get_log_state(&mut self) -> Result<LogState<Config>, StoreError> {
        let inner = self.0.lock().unwrap();
        let logs = &inner.logs;
        Ok(LogState {
            last_purged_log_id: logs.purged,
            last_log_id: logs
                .entries
                .last_key_value()
                .map(|(_, e)| e.log_id)
                .or(logs.purged),
        })
    }
    async fn save_vote(&mut self, vote: &Vote<u64>) -> Result<(), StoreError> {
        self.save(Record::Vote(*vote)).map_err(storage_err)
    }
    async fn read_vote(&mut self) -> Result<Option<Vote<u64>>, StoreError> {
        Ok(self.0.lock().unwrap().logs.vote)
    }
    async fn save_committed(&mut self, id: Option<Id>) -> Result<(), StoreError> {
        self.save(Record::Commit(id)).map_err(storage_err)
    }
    async fn read_committed(&mut self) -> Result<Option<Id>, StoreError> {
        Ok(self.0.lock().unwrap().logs.committed)
    }
    async fn append<I>(
        &mut self,
        entries: I,
        callback: LogFlushed<Config>,
    ) -> Result<(), StoreError>
    where
        I: IntoIterator<Item = Entry> + Send,
        I::IntoIter: Send,
    {
        let result = self.save(Record::Entries(entries.into_iter().collect()));
        callback.log_io_completed(
            result
                .as_ref()
                .map(|_| ())
                .map_err(|e| io::Error::other(e.to_string())),
        );
        result.map_err(storage_err)
    }
    async fn truncate(&mut self, id: Id) -> Result<(), StoreError> {
        self.save(Record::Truncate(id.index)).map_err(storage_err)
    }
    async fn purge(&mut self, id: Id) -> Result<(), StoreError> {
        let mut inner = self.0.lock().unwrap();
        inner
            .wal
            .faults
            .check(CrashPoint::BeforePurge)
            .map_err(storage_err)?;
        let logs = &inner.logs;
        let entries = logs
            .entries
            .range((
                std::ops::Bound::Excluded(id.index),
                std::ops::Bound::Unbounded,
            ))
            .map(|(k, v)| (*k, v.clone()))
            .collect();
        let record = Record::Checkpoint(Logs {
            entries,
            purged: Some(id),
            vote: logs.vote,
            committed: logs.committed,
        });
        inner
            .wal
            .append(&record.encode().map_err(storage_err)?, true)
            .map_err(storage_err)?;
        inner.logs.apply(record);
        inner
            .wal
            .faults
            .check(CrashPoint::AfterPurge)
            .map_err(storage_err)
    }
}

#[cfg(test)]
mod tests;
