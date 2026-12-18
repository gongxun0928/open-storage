use super::*;
use openraft::{EntryPayload, vote::RaftLeaderId};
use std::fs;

fn entry(term: u64, index: u64) -> Entry {
    Entry {
        log_id: Id::new(LeaderId::new(term, 1), index),
        payload: EntryPayload::Normal(vec![term as u8, index as u8].into()),
    }
}

#[tokio::test]
async fn truncated_suffix_and_checkpoint_survive_rotation_and_torn_writes() {
    let dir = tempfile::tempdir().unwrap();
    // Force each record into its own segment, including failed writes.
    let open = |faults| LogStore::open(dir.path(), 1, faults).unwrap();
    let mut logs = open(Faults::default());
    let first = entry(1, 1);
    let vote = Vote::new_committed(2, 1);
    logs.save(Record::Entries(vec![
        first.clone(),
        entry(1, 2),
        entry(1, 3),
    ]))
    .unwrap();
    logs.save_committed(Some(first.log_id)).await.unwrap();
    logs.save_vote(&vote).await.unwrap();
    logs.truncate_after(Some(first.log_id)).await.unwrap();
    drop(logs);

    let mut logs = open(Faults::at(CrashPoint::WalTail));
    let suffix = vec![entry(2, 2), entry(2, 3)];
    assert_eq!(
        logs.try_get_log_entries(..).await.unwrap(),
        std::slice::from_ref(&first)
    );
    assert!(logs.save(Record::Entries(suffix.clone())).is_err());
    assert_eq!(
        logs.get_log_state().await.unwrap().last_log_id,
        Some(first.log_id)
    );
    drop(logs);

    let mut logs = open(Faults::default());
    assert_eq!(
        logs.try_get_log_entries(..).await.unwrap(),
        std::slice::from_ref(&first)
    );
    logs.save(Record::Entries(suffix.clone())).unwrap();
    let last = suffix[1].log_id;
    logs.save_committed(Some(last)).await.unwrap();
    drop(logs);

    // A partial checkpoint must leave the previous log recoverable.
    let mut logs = open(Faults::at(CrashPoint::WalTail));
    assert!(logs.purge(first.log_id).await.is_err());
    assert_eq!(logs.get_log_state().await.unwrap().last_purged_log_id, None);
    drop(logs);
    let mut logs = open(Faults::default());
    let mut expected = vec![first.clone()];
    expected.extend_from_slice(&suffix);
    assert_eq!(logs.try_get_log_entries(..).await.unwrap(), expected);
    logs.purge(first.log_id).await.unwrap();
    drop(logs);

    assert_eq!(disk::numbered(dir.path(), "wal-").unwrap().len(), 1);
    let mut logs = open(Faults::default());
    let state = logs.get_log_state().await.unwrap();
    assert_eq!(state.last_purged_log_id, Some(first.log_id));
    assert_eq!(state.last_log_id, Some(last));
    assert_eq!(logs.read_vote().await.unwrap(), Some(vote));
    assert_eq!(logs.read_committed().await.unwrap(), Some(last));
    assert_eq!(logs.try_get_log_entries(..).await.unwrap(), suffix);
}

#[test]
fn corrupt_record_before_wal_tail_fails_without_truncating() {
    for segment_bytes in [1, u64::MAX] {
        let dir = tempfile::tempdir().unwrap();
        let open = || LogStore::open(dir.path(), segment_bytes, Faults::default());
        let logs = open().unwrap();
        for index in 1..=2 {
            logs.save(Record::Entries(vec![entry(1, index)])).unwrap();
        }
        drop(logs);
        let files = disk::numbered(dir.path(), "wal-").unwrap();
        let first = &files[0].1;
        let mut damaged = fs::read(first).unwrap();
        damaged[4] ^= 1; // Bad CRC in a sealed segment or inside the active segment.
        fs::write(first, &damaged).unwrap();
        assert!(open().is_err());
        assert_eq!(fs::read(first).unwrap(), damaged);
    }
}

#[test]
fn wrong_format_is_rejected_without_truncation() {
    let dir = tempfile::tempdir().unwrap();
    let mut wal = disk::Wal::open(dir.path(), 1024, Faults::default(), |_| Ok(())).unwrap();
    let vote = Record::Vote(Vote::new_committed(2, 1));
    let mut old = disk::WAL.encode(&vote).unwrap();
    assert_eq!(&old[..4], b"OSW\x01");
    old[..4].copy_from_slice(b"OSW1");
    wal.append(&old, false).unwrap();
    drop(wal);
    let path = &disk::numbered(dir.path(), "wal-").unwrap()[0].1;
    let before = fs::read(path).unwrap();
    let result = LogStore::open(dir.path(), 1024, Faults::default());
    assert!(matches!(result, Err(e) if e.kind()==io::ErrorKind::InvalidData));
    assert_eq!(fs::read(path).unwrap(), before);
}

#[test]
fn replay_requires_exactly_one_complete_record() {
    let mut bytes = disk::WAL.encode(&Record::Truncate(7)).unwrap();
    assert!(matches!(
        disk::WAL.decode::<Record>(&bytes).unwrap(),
        Record::Truncate(7)
    ));
    assert!(
        disk::WAL
            .decode::<Record>(&bytes[..bytes.len() - 1])
            .is_err()
    );
    bytes.push(0);
    assert!(disk::WAL.decode::<Record>(&bytes).is_err());
}

#[tokio::test]
async fn truncate_without_predecessor_removes_index_zero_on_restart() {
    let dir = tempfile::tempdir().unwrap();
    let open = || LogStore::open(dir.path(), 1024, Faults::default()).unwrap();
    let mut logs = open();
    logs.save(Record::Entries(vec![entry(1, 0), entry(1, 1)]))
        .unwrap();
    logs.truncate_after(None).await.unwrap();
    drop(logs);
    let mut reopened = open();
    assert!(reopened.try_get_log_entries(..).await.unwrap().is_empty());
    assert_eq!(reopened.get_log_state().await.unwrap().last_log_id, None);
}
