use anyhow::Result;
use open_volume::*;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    io::Write,
    path::{Path, PathBuf},
};
use tempfile::tempdir;

fn session() -> Session {
    Session {
        volume: VolumeId {
            cluster: Uuid::from_u128(123),
            disk: Uuid::from_bytes([b'D'; 16]),
            generation: 3,
        },
        incarnation: 1,
        mount: 1,
    }
}

fn permit(v: &Volume) -> Permit {
    let s = v.session();
    Permit {
        session: Session {
            mount: s.mount + 1,
            ..s
        },
        expected: v.manifest().unwrap(),
        cancel: BTreeMap::new(),
    }
}

fn ticket(id: u128, data: &[u8]) -> Ticket {
    Ticket {
        session: session(),
        object: Object {
            allocation: Allocation {
                shard: 11,
                issue: 9,
                id: Uuid::from_u128(id),
            },
            upload: Uuid::from_bytes([b'U'; 16]),
            version: Uuid::from_bytes([b'V'; 16]),
            domain: Uuid::from_bytes([b'T'; 16]),
            ordinal: 0,
            len: data.len() as u32,
            sha256: Sha256::digest(data).into(),
        },
    }
}

fn grant(t: Ticket) -> Grant {
    Grant {
        session: t.session,
        allocation: t.object.allocation,
        intent: Uuid::new_v4(),
        action: Action::Retire,
    }
}
fn seg(path: &Path, sid: u64) -> PathBuf {
    path.join(format!("segments/{:02x}/{sid:016x}.seg", sid as u8))
}

#[test]
fn segment_bytes_match_the_python_golden_vector() -> Result<()> {
    let root = tempdir()?;
    let v = Volume::format(root.path(), session())?;
    for id in 100..106 {
        v.seal(ticket(id, b"a"), b"a")?;
        v.close_active()?;
    }
    v.seal_batch(&[(ticket(1, b"abc"), b"abc"), (ticket(2, b"defg"), b"defg")])?;
    v.seal(ticket(3, b"xyz"), b"xyz")?;
    let bytes = fs::read(seg(root.path(), 7))?;
    assert_eq!(bytes.len(), 12288);
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        "d88ee20b7a80c58234a13a53743258d061149b42633605911a35c8547165b2d6"
    );
    v.scrub()
}

#[test]
fn compact_two_packs_while_old_reader_is_alive() -> Result<()> {
    let root = tempdir()?;
    let v = Volume::format(root.path(), session())?;
    let a = ticket(1, b"alpha");
    let b = ticket(2, b"bravo");
    let c = ticket(3, b"charlie");
    let d = ticket(4, b"delta");
    let first = v.seal_batch(&[(a, b"alpha"), (b, b"bravo")])?;
    assert_eq!(v.close_active()?, Some(1));
    v.seal_batch(&[(c, b"charlie"), (d, b"delta")])?;
    v.close_active()?;
    let pin = v.pin(first[0])?;
    v.terminate(grant(b))?;
    v.terminate(grant(c))?;
    let plan = v.plan_compaction(&[1, 2])?;
    assert_eq!(
        plan,
        CompactionPlan {
            live_records: 2,
            input_bytes: 16384,
            output_bytes: 12288
        }
    );
    assert_eq!(v.segments().len(), 2);
    assert_eq!(v.compact(&[1, 2])?, 3);
    assert_eq!(fs::metadata(seg(root.path(), 3))?.len(), plan.output_bytes);
    assert_eq!(v.read_range(first[0], 1..4)?, b"lph");
    assert_eq!(v.reap()?, [2]);
    assert!(seg(root.path(), 1).exists());
    assert_eq!(pin.read()?, b"alpha");
    drop(pin);
    assert_eq!(v.reap()?, [1]);
    assert!(!seg(root.path(), 1).exists());
    assert_eq!(v.segments()[0].slots, 2);
    let next = permit(&v);
    drop(v);
    let v = Volume::open(root.path(), next)?;
    assert!(v.read(first[0]).is_err());
    assert!(v.receipt(b.object.allocation).is_err());
    assert_eq!(v.read(v.receipt(d.object.allocation)?)?, b"delta");
    assert_eq!(v.read(v.receipt(a.object.allocation)?)?, b"alpha");
    v.scrub()
}

#[test]
fn reservations_and_replays_cannot_alias() -> Result<()> {
    let root = tempdir()?;
    let v = Volume::format(root.path(), session())?;
    let t = ticket(1, b"abc");
    let repeated = v.seal_batch(&[(t, b"abc"), (t, b"abc")])?;
    assert_eq!(repeated, [v.seal(t, b"abc")?; 2]);
    assert_eq!(v.segments()[0].slots, 1);
    assert!(v.seal(t, b"def").is_err());
    assert!(v.seal(ticket(1, b"def"), b"def").is_err());
    assert!(v.seal(ticket(2, b""), b"").is_err());
    let mut other = ticket(2, b"a");
    other.object.domain = Uuid::new_v4();
    assert!(v.seal_batch(&[(t, b"abc"), (other, b"a")]).is_err());
    let mut invalid = repeated[0];
    invalid.content.block_root[1] ^= 1;
    assert!(v.read(invalid).is_err());
    assert!(v.read_range(repeated[0], 0..4).is_err());
    v.seal(other, b"a")?;
    assert_eq!(v.segments()[0].state, State::Closed);
    assert_eq!(v.close_active()?, Some(2));
    assert!(v.compact(&[1, 2]).is_err());
    assert!(!v.is_fenced());
    Ok(())
}

#[test]
fn volume_ownership_and_witness_are_required() -> Result<()> {
    let root = tempdir()?;
    let path = root.path();
    assert!(
        Volume::open(
            path,
            Permit {
                session: session(),
                expected: Manifest::empty(session().volume),
                cancel: BTreeMap::new()
            }
        )
        .is_err()
    );
    let v = Volume::format(path, session())?;
    assert!(Volume::format(path, session()).is_err());
    let stale = permit(&v);
    assert!(Volume::open(path, permit(&v)).is_err());
    v.seal(ticket(1, b"ok"), b"ok")?;
    let mut old = permit(&v);
    old.session.mount = 1;
    let mut foreign = permit(&v);
    foreign.session.volume.generation += 1;
    foreign.expected.volume = foreign.session.volume;
    let actual = permit(&v);
    drop(v);
    assert!(Volume::open(path, old).is_err());
    assert!(Volume::open(path, foreign).is_err());
    assert!(Volume::open(path, stale).is_err());
    Volume::open(path, actual)?.scrub()
}

#[test]
fn dedicated_stream_and_direct_reap() -> Result<()> {
    let root = tempdir()?;
    let v = Volume::format(root.path(), session())?;
    let body = vec![42; BLOCK + 1];
    let t = ticket(42, &body);
    let receipt = v.seal_stream(t, body.as_slice())?;
    assert_eq!(receipt.content, Content::verify(t.object, &body)?);
    assert_eq!(v.read_range(receipt, BLOCK - 1..BLOCK + 1)?, [42, 42]);
    assert!(v.segments()[0].dedicated);
    assert!(v.compact(&[1]).is_err());
    let pin = v.pin(receipt)?;
    let g = grant(t);
    assert_eq!(v.terminate(g)?, Outcome::Retired);
    assert_eq!(v.terminate(g)?, Outcome::Retired);
    assert!(v.pin(receipt).is_err());
    assert!(v.reap()?.is_empty());
    assert_eq!(pin.read()?, body);
    drop(pin);
    assert_eq!(v.reap()?, [1]);
    assert!(v.segments().is_empty());
    assert!(!seg(root.path(), 2).exists());
    Ok(())
}

#[test]
fn bad_stream_requires_explicit_cancellation_and_new_mount() -> Result<()> {
    let root = tempdir()?;
    let v = Volume::format(root.path(), session())?;
    let mut next = permit(&v);
    let mut bad = ticket(1, b"short");
    bad.object.len = BLOCK as u32;
    assert!(v.seal_stream(bad, b"short".as_slice()).is_err());
    assert!(v.is_fenced() && v.reap().is_err());
    drop(v);
    assert!(
        Volume::open(
            root.path(),
            Permit {
                session: next.session,
                expected: next.expected.clone(),
                cancel: BTreeMap::new()
            }
        )
        .is_err()
    );
    let diagnosis = Volume::inspect(root.path(), bad.session.volume)?;
    assert_eq!(
        diagnosis.reservations,
        BTreeMap::from([(bad.object.allocation, bad.object)])
    );
    assert_eq!(diagnosis.observed, next.expected);
    assert_eq!(diagnosis.last_session, bad.session);
    let intent = Uuid::new_v4();
    next.cancel.insert(bad.object.allocation, intent);
    let v = Volume::open(root.path(), next)?;
    assert_eq!(
        v.terminate(Grant {
            session: v.session(),
            action: Action::Cancel,
            intent,
            allocation: bad.object.allocation
        })?,
        Outcome::Fenced
    );
    assert_eq!(v.reap()?, [1]);
    Ok(())
}

#[test]
fn recovery_closes_unpublished_tail_without_adopting_it() -> Result<()> {
    let root = tempdir()?;
    let v = Volume::format(root.path(), session())?;
    let t = ticket(1, b"ok");
    v.seal(t, b"ok")?;
    let next = permit(&v);
    drop(v);
    let mut f = fs::OpenOptions::new()
        .append(true)
        .open(seg(root.path(), 1))?;
    f.write_all(b"partial")?;
    f.sync_all()?;
    let v = Volume::open(root.path(), next)?;
    assert_eq!(v.segments()[0].state, State::Closed);
    assert_eq!(v.read(v.receipt(t.object.allocation)?)?, b"ok");
    assert_eq!(v.compact(&[1])?, 2);
    assert_eq!(v.reap()?, [1]);
    Ok(())
}

#[test]
fn cancellation_and_old_epoch_results_are_distinct() -> Result<()> {
    let root = tempdir()?;
    let v = Volume::format(root.path(), session())?;
    let t = ticket(1, b"abc");
    let g = Grant {
        action: Action::Cancel,
        ..grant(t)
    };
    assert_eq!(v.terminate(g)?, Outcome::Fenced);
    assert!(v.seal(t, b"abc").is_err());
    assert!(
        v.forget_confirmed(DeleteAck {
            grant: g,
            result: Outcome::Fenced
        })
        .is_err()
    );
    let other = ticket(2, b"def");
    v.seal(other, b"def")?;
    v.advance_floor(v.session(), 11, 100)?;
    let old = grant(other);
    assert_eq!(v.terminate(old)?, Outcome::Retired);
    let next = permit(&v);
    drop(v);
    let v = Volume::open(root.path(), next)?;
    assert!(v.terminate(old).is_err());
    let current = Grant {
        session: v.session(),
        ..old
    };
    assert_eq!(v.terminate(current)?, Outcome::Retired);
    assert!(
        v.forget_confirmed(DeleteAck {
            result: Outcome::Retired,
            grant: Grant {
                intent: Uuid::new_v4(),
                ..current
            }
        })
        .is_err()
    );
    assert!(
        v.forget_confirmed(DeleteAck {
            grant: current,
            result: Outcome::Fenced
        })
        .is_err()
    );
    v.forget_confirmed(DeleteAck {
        grant: current,
        result: Outcome::Retired,
    })?;
    assert!(
        v.seal(
            Ticket {
                session: v.session(),
                ..other
            },
            b"def"
        )
        .is_err()
    );
    assert!(
        v.terminate(Grant {
            session: v.session(),
            ..grant(ticket(3, b"x"))
        })
        .is_err()
    );
    assert!(v.is_fenced() && v.reap().is_err());
    Ok(())
}

#[test]
fn concurrent_duplicate_writes_and_cancellation_have_one_result() -> Result<()> {
    let root = tempdir()?;
    let v = Volume::format(root.path(), session())?;
    let t = ticket(1, b"payload");
    let proof = std::thread::scope(|scope| -> Result<Receipt> {
        let writers: Vec<_> = (0..8)
            .map(|_| scope.spawn(|| v.seal(t, b"payload")))
            .collect();
        let proofs = writers
            .into_iter()
            .map(|w| w.join().unwrap())
            .collect::<Result<Vec<_>>>()?;
        assert!(proofs.iter().all(|p| *p == proofs[0]));
        Ok(proofs[0])
    })?;
    assert_eq!(v.segments()[0].slots, 1);
    let cancel = Grant {
        action: Action::Cancel,
        ..grant(t)
    };
    let pin = v.pin(proof)?;
    std::thread::scope(|scope| -> Result<()> {
        let canceler = scope.spawn(|| v.terminate(cancel));
        let duplicate = scope.spawn(|| v.seal(t, b"payload"));
        assert_eq!(canceler.join().unwrap()?, Outcome::Retired);
        if let Ok(replayed) = duplicate.join().unwrap() {
            assert_eq!(proof, replayed);
        }
        Ok(())
    })?;
    assert!(v.receipt(t.object.allocation).is_err());
    assert_eq!(v.terminate(cancel)?, Outcome::Retired);
    assert_eq!(pin.read()?, b"payload");
    assert!(v.reap()?.is_empty());
    drop(pin);
    assert_eq!(v.reap()?, [1]);
    assert!(!v.is_fenced());
    v.scrub()
}

#[test]
fn explicit_batch_limits_and_alignment() -> Result<()> {
    let root = tempdir()?;
    let v = Volume::format(root.path(), session())?;
    let data = [0x5a; 1024];
    let batch: Vec<_> = (1..=513)
        .map(|i| (ticket(i, &data), data.as_slice()))
        .collect();
    assert!(v.seal_batch(&batch).is_err());
    let large = vec![1; 2 * 1024 * 1024];
    assert!(
        v.seal_batch(&[(ticket(514, &large), &large), batch[0]])
            .is_err()
    );
    let mut invalid = ticket(515, b"m");
    invalid.object.len = MAX_EXTENT as u32 + 1;
    assert!(v.seal_stream(invalid, std::io::empty()).is_err());
    assert!(v.segments().is_empty());
    let receipts = v.seal_batch(&batch[..512])?;
    assert_eq!(receipts.len(), 512);
    assert_eq!(v.segments()[0].committed_end, 4096 + 580 * 1024);
    assert_eq!(v.read(receipts[511])?, data);
    v.scrub()
}

#[test]
fn damaged_live_target_blocks_reaping_and_mount() -> Result<()> {
    use std::os::unix::fs::FileExt;
    let root = tempdir()?;
    let v = Volume::format(root.path(), session())?;
    let t = ticket(1, b"hello");
    let receipt = v.seal(t, b"hello")?;
    v.close_active()?;
    v.compact(&[1])?;
    let next = permit(&v);
    let target = fs::OpenOptions::new()
        .write(true)
        .open(seg(root.path(), 2))?;
    target.write_all_at(b"!", 4096 + 64 + 128 + 4)?;
    target.sync_all()?;
    assert!(v.reap().is_err());
    assert!(v.is_fenced() && v.read(receipt).is_err());
    drop(v);
    assert!(Volume::inspect(root.path(), session().volume).is_err());
    assert!(Volume::open(root.path(), next).is_err());
    assert!(seg(root.path(), 1).exists() && seg(root.path(), 2).exists());
    Ok(())
}

#[test]
fn verify_full_payload_even_on_a_short_range() -> Result<()> {
    use std::os::unix::fs::FileExt;
    let root = tempdir()?;
    let v = Volume::format(root.path(), session())?;
    let receipt = v.seal(ticket(1, b"hello"), b"hello")?;
    let f = fs::OpenOptions::new()
        .write(true)
        .open(seg(root.path(), 1))?;
    f.write_all_at(b"!", 4096 + 64 + 128 + 4)?;
    f.sync_all()?;
    assert!(v.read_range(receipt, 0..1).is_err());
    assert!(v.is_fenced());
    Ok(())
}

#[test]
fn unknown_file_and_conflicting_intent_are_never_auto_cleaned() -> Result<()> {
    let root = tempdir()?;
    let v = Volume::format(root.path(), session())?;
    let t = ticket(1, b"abc");
    v.seal(t, b"abc")?;
    v.terminate(grant(t))?;
    let next = permit(&v);
    assert!(v.terminate(grant(t)).is_err());
    assert!(v.is_fenced() && v.reap().is_err());
    drop(v);
    fs::copy(seg(root.path(), 1), seg(root.path(), 2))?;
    let err = Volume::open(root.path(), next).err().unwrap();
    assert!(err.to_string().contains("unregistered segment"));
    assert!(seg(root.path(), 1).exists() && seg(root.path(), 2).exists());
    Ok(())
}
