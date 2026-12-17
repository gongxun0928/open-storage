use super::*;
use bincode::Options;
use openraft::{
    RaftLogReader,
    storage::{IOFlushed, LogState, RaftLogStorage},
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
    vote: Option<Vote>,
    committed: Option<Id>,
    purged: Option<Id>,
    entries: BTreeMap<u64, Entry>,
}
#[derive(Serialize, Deserialize)]
enum Record {
    Vote(Vote),
    Commit(Option<Id>),
    Entries(Vec<Entry>),
    Truncate(u64),
    Checkpoint(Logs),
}

// A CRC-valid record from another format must stop recovery even at the tail.
const WAL_FORMAT: &[u8; 4] = b"OSW2";

impl Record {
    fn encode(&self) -> io::Result<Vec<u8>> {
        bincode::serialize(&(WAL_FORMAT, self)).map_err(io::Error::other)
    }
    fn decode(bytes: &[u8]) -> io::Result<Self> {
        let payload = bytes.strip_prefix(WAL_FORMAT).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "unsupported Raft WAL format, expected OSW2",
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
    async fn read_vote(&mut self) -> Result<Option<Vote>, io::Error> {
        Ok(self.0.lock().unwrap().logs.vote)
    }
    async fn try_get_log_entries<R: RangeBounds<u64> + Clone + std::fmt::Debug + Send>(
        &mut self,
        range: R,
    ) -> Result<Vec<Entry>, io::Error> {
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
    async fn get_log_state(&mut self) -> Result<LogState<Config>, io::Error> {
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
    async fn save_vote(&mut self, vote: &Vote) -> Result<(), io::Error> {
        self.save(Record::Vote(*vote))
    }
    async fn save_committed(&mut self, id: Option<Id>) -> Result<(), io::Error> {
        self.save(Record::Commit(id))
    }
    async fn read_committed(&mut self) -> Result<Option<Id>, io::Error> {
        Ok(self.0.lock().unwrap().logs.committed)
    }
    async fn append<I>(&mut self, entries: I, callback: IOFlushed<Config>) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = Entry> + Send,
        I::IntoIter: Send,
    {
        let result = self.save(Record::Entries(entries.into_iter().collect()));
        callback.io_completed(
            result
                .as_ref()
                .map(|_| ())
                .map_err(|e| io::Error::other(e.to_string())),
        );
        result
    }
    async fn truncate_after(&mut self, last: Option<Id>) -> Result<(), io::Error> {
        let first = match last {
            Some(id) => match id.index.checked_add(1) {
                Some(i) => i,
                None => return Ok(()),
            },
            None => 0,
        };
        self.save(Record::Truncate(first))
    }
    async fn purge(&mut self, id: Id) -> Result<(), io::Error> {
        let mut inner = self.0.lock().unwrap();
        inner.wal.faults.check(CrashPoint::BeforePurge)?;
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
        inner.wal.append(&record.encode()?, true)?;
        inner.logs.apply(record);
        inner.wal.faults.check(CrashPoint::AfterPurge)
    }
}

#[cfg(test)]
mod tests;
