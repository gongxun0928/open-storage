pub(crate) mod interleave;
mod reads;
use super::*;
use sha2::{Digest, Sha256};
use std::{
    env, fs,
    os::unix::fs::FileExt,
    path::PathBuf,
    process::{self, Command},
};
use tempfile::tempdir;

fn ticket(id: u128) -> Ticket {
    Ticket {
        session: Session {
            volume: VolumeId {
                cluster: Uuid::from_u128(11),
                disk: Uuid::from_u128(22),
                generation: 1,
            },
            incarnation: 1,
            mount: 1,
        },
        object: Object {
            allocation: Allocation {
                shard: 1,
                issue: 1,
                id: Uuid::from_u128(id),
            },
            upload: Uuid::from_u128(33),
            version: Uuid::from_u128(44),
            ordinal: id as u64,
            domain: Uuid::from_u128(55),
            len: 3,
            sha256: Sha256::digest(b"abc").into(),
        },
    }
}

fn retire(v: &Volume, t: Ticket) -> Result<()> {
    assert_eq!(
        v.terminate(Grant {
            session: t.session,
            allocation: t.object.allocation,
            intent: Uuid::new_v4(),
            action: Action::Retire,
        })?,
        Outcome::Retired
    );
    Ok(())
}

fn expected_mount(t: Ticket) -> Result<Permit> {
    let mut expected = Manifest::empty(t.session.volume);
    expected
        .allocations
        .insert(t.object.allocation, Content::verify(t.object, b"abc")?);
    Ok(Permit {
        session: Session {
            mount: 2,
            ..t.session
        },
        expected,
        cancel: BTreeMap::new(),
    })
}

fn segment(root: &Path, id: u64) -> PathBuf {
    root.join(format!("segments/{:02x}/{id:016x}.seg", id as u8))
}

#[test]
fn retire_during_copy_cannot_resurrect_a_record() -> Result<()> {
    for retire_both in [false, true] {
        let dir = tempdir()?;
        let a = ticket(1);
        let b = ticket(2);
        let v = Volume::format(dir.path(), a.session)?;
        let receipts = v.seal_batch(&[(a, b"abc"), (b, b"abc")])?;
        v.close_active()?;
        let pin = v.pin(receipts[0])?;
        v.compact_with(&[1], || {
            retire(&v, a)?;
            if retire_both {
                retire(&v, b)?;
            }
            assert!(v.reap().is_err());
            assert_eq!(v.segments()[0].state, State::Closed);
            Ok(())
        })?;
        assert!(v.read(receipts[0]).is_err());
        assert_eq!(pin.read()?, b"abc");
        if retire_both {
            assert!(v.read(receipts[1]).is_err());
            assert_eq!(v.reap()?, [2]);
        } else {
            assert_eq!(v.read(receipts[1])?, b"abc");
            assert_eq!(v.catalog.read().index[&b.object.allocation].slot, 1);
            assert!(v.reap()?.is_empty());
        }
        drop(pin);
        assert_eq!(v.reap()?, [1]);
        v.scrub()?;
    }
    Ok(())
}

#[test]
fn corrupted_copy_never_replaces_its_source() -> Result<()> {
    let dir = tempdir()?;
    let t = ticket(1);
    let v = Volume::format(dir.path(), t.session)?;
    v.seal(t, b"abc")?;
    v.close_active()?;
    let result = v.compact_with(&[1], || {
        let file = fs::OpenOptions::new()
            .write(true)
            .open(segment(dir.path(), 2))?;
        file.write_all_at(b"!", 4096 + 64 + 128)?;
        file.sync_all()?;
        Ok(())
    });
    assert!(result.unwrap_err().to_string().contains("digest"));
    assert!(v.is_fenced() && v.reap().is_err());
    drop(v);
    let v = Volume::open(dir.path(), expected_mount(t)?)?;
    assert_eq!(v.read(v.receipt(t.object.allocation)?)?, b"abc");
    assert_eq!(v.reap()?, [2]);
    v.scrub()
}

#[test]
fn internally_consistent_dead_bit_cannot_hide_a_live_mapping() -> Result<()> {
    let dir = tempdir()?;
    let t = ticket(1);
    let v = Volume::format(dir.path(), t.session)?;
    v.seal_batch(&[(t, b"abc"), (ticket(2), b"abc")])?;
    v.close_active()?;
    let mut c = v.catalog.read().clone();
    c.segments
        .get_mut(&1)
        .unwrap()
        .invalidate(&c.index[&t.object.allocation])?;
    v.install(c)?;
    assert!(
        v.compact(&[1])
            .unwrap_err()
            .to_string()
            .contains("unexpected mapping")
    );
    assert!(v.is_fenced() && v.reap().is_err());
    assert!(segment(dir.path(), 1).exists());
    Ok(())
}

#[test]
fn interrupted_job_needs_even_a_fully_retired_source() -> Result<()> {
    let dir = tempdir()?;
    let t = ticket(1);
    let v = Volume::format(dir.path(), t.session)?;
    v.seal(t, b"abc")?;
    v.close_active()?;
    v.seal(ticket(2), b"abc")?;
    v.close_active()?;
    let mut permit = expected_mount(t)?;
    let result = v.compact_with(&[1, 2], || {
        retire(&v, ticket(2))?;
        permit.expected = v.manifest()?;
        fs::remove_file(segment(dir.path(), 2))?;
        Ok(())
    });
    assert!(result.is_err() && v.is_fenced());
    drop(v);
    assert!(Volume::open(dir.path(), permit).is_err());
    for id in [1, 3] {
        assert!(segment(dir.path(), id).exists());
    }
    Ok(())
}

// Exit without dropping Volume, the DB or the disk lock. The parent owns
// this case's temporary directory and supplies a separate logical witness.
const CUT: &str = "OPEN_VOLUME_TEST_CRASH_CUT";
const CRASH: i32 = 86;

fn wal(root: &Path) -> Result<PathBuf> {
    let mut logs = Vec::new();
    for entry in fs::read_dir(root.join("meta"))? {
        let p = entry?.path();
        if p.extension().is_some_and(|s| s == "log") {
            logs.push(p);
        }
    }
    ensure!(logs.len() == 1, "expected a single fresh RocksDB WAL");
    Ok(logs.remove(0))
}

fn crash_child(cut: &str) -> Result<()> {
    let root = Path::new("vol");
    fs::create_dir(root)?;
    let t = ticket(1);
    let v = Volume::format(root, t.session)?;
    v.seal(t, b"abc")?;
    v.close_active()?;
    let wal = wal(root)?;
    let record = || -> Result<()> {
        fs::write("rollback", fs::metadata(&wal)?.len().to_be_bytes())?;
        Ok(())
    };
    if cut == "before-g" {
        record()?;
    }
    v.compact_with(&[1], || {
        if cut == "copy" {
            process::exit(CRASH);
        }
        if cut == "after-g" {
            record()?;
        }
        Ok(())
    })?;
    match cut {
        "swap" | "torn" => (),
        "unlink" => v.disk.unlink(&v.catalog.read().segments[&1])?,
        "before-g" | "after-g" => assert_eq!(v.reap()?, [1]),
        _ => anyhow::bail!("unknown crash cut"),
    }
    process::exit(CRASH)
}

#[test]
fn gc_crash_recovery() -> Result<()> {
    if let Ok(cut) = env::var(CUT) {
        return crash_child(&cut);
    }
    let t = ticket(1);
    for cut in ["copy", "swap", "unlink", "before-g", "after-g", "torn"] {
        let dir = tempdir()?;
        let root = dir.path().join("vol");
        let output = Command::new(env::current_exe()?)
            .args(["--exact", "tests::gc_crash_recovery", "--quiet"])
            .current_dir(dir.path())
            .env(CUT, cut)
            .output()?;
        assert_eq!(
            output.status.code(),
            Some(CRASH),
            "{cut}: {} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let source = segment(&root, 1);
        let target = segment(&root, 2);
        assert!(target.exists());
        assert_eq!(source.exists(), matches!(cut, "copy" | "swap" | "torn"));
        let permit = expected_mount(t)?;
        if cut == "torn" {
            let file = fs::OpenOptions::new().write(true).open(wal(&root)?)?;
            file.set_len(file.metadata()?.len() - 1)?;
            file.sync_all()?;
            assert!(Volume::open(&root, permit).is_err());
            assert!(source.exists() && target.exists());
            continue;
        }
        if matches!(cut, "before-g" | "after-g") {
            // Simulate durable metadata rolling back to a complete earlier
            // batch while the source unlink remains durable.
            let len =
                u64::from_be_bytes(fs::read(dir.path().join("rollback"))?.try_into().unwrap());
            let file = fs::OpenOptions::new().write(true).open(wal(&root)?)?;
            assert!(len > 0 && len < file.metadata()?.len());
            file.set_len(len)?;
            file.sync_all()?;
            let bytes = fs::read(&target)?;
            assert!(Volume::open(&root, permit).is_err(), "{cut}");
            assert_eq!(fs::read(target)?, bytes);
            continue;
        }
        let view = Volume::inspect(&root, t.session.volume)?;
        assert_eq!(
            view.interrupted_gc,
            if cut == "copy" { Some(2) } else { None }
        );
        assert_eq!(view.observed, permit.expected);
        let v = Volume::open(&root, permit)?;
        let proof = v.receipt(t.object.allocation)?;
        assert_eq!(proof.session.mount, 2);
        assert_eq!(v.reap()?, [if cut == "copy" { 2 } else { 1 }]);
        assert_eq!(v.read(proof)?, b"abc");
        assert_eq!(v.segments()[0].id, if cut == "copy" { 1 } else { 2 });
        v.scrub()?;
    }
    Ok(())
}

#[test]
fn whole_batch_rollback_needs_the_unpublished_receipt() -> Result<()> {
    let first = ticket(1);
    let pending = ticket(2);
    if env::var(CUT).as_deref() == Ok("receipt") {
        fs::create_dir("vol")?;
        let root = Path::new("vol");
        let v = Volume::format(root, first.session)?;
        v.seal(first, b"abc")?;
        let before = fs::metadata(wal(root)?)?.len();
        let proof = v.seal(pending, b"abc")?;
        assert_eq!(proof.content, Content::verify(pending.object, b"abc")?);
        fs::write("rollback", before.to_be_bytes())?;
        process::exit(CRASH)
    }
    let dir = tempdir()?;
    let root = dir.path().join("vol");
    let output = Command::new(env::current_exe()?)
        .args([
            "--exact",
            "tests::whole_batch_rollback_needs_the_unpublished_receipt",
            "--quiet",
        ])
        .current_dir(dir.path())
        .env(CUT, "receipt")
        .output()?;
    assert_eq!(
        output.status.code(),
        Some(CRASH),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    let before = u64::from_be_bytes(fs::read(dir.path().join("rollback"))?.try_into().unwrap());
    let f = fs::OpenOptions::new().write(true).open(wal(&root)?)?;
    assert!(before > 0 && before < f.metadata()?.len());
    f.set_len(before)?;
    f.sync_all()?;
    // Locally the second frame now looks like an uncommitted dirty tail.
    // Only the independently recorded receipt proves something is missing.
    let view = Volume::inspect(&root, first.session.volume)?;
    let mut permit = expected_mount(first)?;
    assert_eq!(view.observed, permit.expected);
    permit.expected.allocations.insert(
        pending.object.allocation,
        Content::verify(pending.object, b"abc")?,
    );
    let path = segment(&root, 1);
    let bytes = fs::read(&path)?;
    let error = Volume::open(&root, permit).err().unwrap();
    assert!(error.to_string().contains("controller inventory mismatch"));
    assert_eq!(fs::read(path)?, bytes);
    Ok(())
}

#[test]
fn a_kv_value_cannot_be_transplanted_to_a_different_key() -> Result<()> {
    let dir = tempdir()?;
    let t = ticket(1);
    let v = Volume::format(dir.path(), t.session)?;
    v.seal_batch(&[(t, b"abc"), (ticket(2), b"abc")])?;
    let mut keys =
        v.db.iterator(rocksdb::IteratorMode::Start)
            .map(|row| row.unwrap().0)
            .filter(|key| key.first() == Some(&b'A'));
    let a = keys.next().unwrap();
    let b = keys.next().unwrap();
    drop(keys);
    v.db.put(&a, v.db.get(&b)?.unwrap())?;
    assert!(
        v.scrub()
            .unwrap_err()
            .to_string()
            .contains("KV checksum mismatch")
    );
    assert!(v.is_fenced() && v.reap().is_err());
    drop(v);
    assert!(Volume::inspect(dir.path(), t.session.volume).is_err());
    Ok(())
}

mod faults;

#[test]
fn rotated_reservation_survives_lost_sync_reply() -> Result<()> {
    use fault::Point::{AfterKv, BeforeKv};
    let root = tempdir()?;
    let a = ticket(1);
    let mut b = ticket(2);
    b.object.domain = Uuid::from_u128(77);
    let v = Volume::format(root.path(), a.session)?;
    v.seal(a, b"abc")?;
    let lost = fault::inject(vec![BeforeKv, AfterKv], fault::Mode::Eio, || {
        v.seal(b, b"abc")
    });
    assert!(lost.is_err() && v.is_fenced());
    // No in-memory install on uncertain commit. Recovery must use the
    // persisted reservation and preserve the first segment.
    assert_eq!(v.catalog.read().active[0], Some(1));
    assert!(v.catalog.read().pending.is_empty());
    drop(v);
    let view = Volume::inspect(root.path(), a.session.volume)?;
    assert_eq!(
        view.reservations,
        BTreeMap::from([(b.object.allocation, b.object)])
    );
    let mut permit = expected_mount(a)?;
    permit
        .cancel
        .insert(b.object.allocation, Uuid::from_u128(10));
    let v = Volume::open(root.path(), permit)?;
    assert_eq!(v.catalog.read().active[0], None);
    assert_eq!(v.read(v.receipt(a.object.allocation)?)?, b"abc");
    assert!(v.receipt(b.object.allocation).is_err());
    assert_eq!(v.reap()?, [2]);
    let mut next = ticket(3);
    next.session = v.session();
    v.seal(next, b"abc")?;
    assert_eq!(v.catalog.read().active[0], Some(3));
    v.scrub()
}

#[test]
fn append_preserves_gc_job_and_handles_unsorted_mixed_replays() -> Result<()> {
    let root = tempdir()?;
    let t = ticket(9);
    let v = Volume::format(root.path(), t.session)?;
    let old = v.seal(t, b"abc")?;
    v.close_active()?;
    let live = ticket(8);
    v.seal(live, b"abc")?;
    let target = v.compact_with(&[1], || {
        let (a, b) = (ticket(6), ticket(3));
        let r = v.seal_batch(&[(a, b"abc"), (t, b"abc"), (b, b"abc"), (a, b"abc")])?;
        assert_eq!(r[0], r[3]);
        assert_eq!(r[1], old);
        assert_eq!(v.catalog.read().active[0], Some(2));
        assert_eq!(v.catalog.read().segments[&2].slots, 3);
        Ok(())
    })?;
    assert_eq!(target, 3);
    assert_eq!(v.reap()?, [1]);
    for id in [8, 6, 3] {
        retire(&v, ticket(id))?;
    }
    assert_eq!(v.catalog.read().active[0], None);
    assert_eq!(v.reap()?, [2]);
    assert_eq!(v.read(old)?, b"abc");
    v.seal(ticket(4), b"abc")?;
    assert_eq!(v.catalog.read().active[0], Some(4));
    v.scrub()
}

#[test]
fn dedicated_write_does_not_displace_shared_append_target() -> Result<()> {
    let root = tempdir()?;
    let t = ticket(1);
    let v = Volume::format(root.path(), t.session)?;
    v.seal(t, b"abc")?;
    let data = vec![11; BLOCK];
    let mut large = ticket(2);
    large.object.len = BLOCK as u32;
    large.object.sha256 = Sha256::digest(&data).into();
    v.seal_stream(large, data.as_slice())?;
    v.seal(ticket(3), b"abc")?;
    assert_eq!(v.catalog.read().active[0], Some(1));
    assert_eq!(v.catalog.read().segments[&1].slots, 2);
    assert_eq!(v.catalog.read().segments[&2].state, State::Closed);
    v.scrub()
}

#[test]
fn prepared_writes_bind_body_session_and_recheck_admission() -> Result<()> {
    let dir = tempdir()?;
    let a = ticket(1);
    let b = ticket(2);
    let v = Volume::format_log(dir.path(), a.session)?;
    let ca = Content::verify(a.object, b"abc")?;
    let cb = Content::verify(b.object, b"abc")?;
    assert!(PreparedWrite::verify(a.session, ca, b"bad".to_vec()).is_err());
    let mut wrong = ca;
    wrong.block_root[0] ^= 1;
    assert!(PreparedWrite::verify(a.session, wrong, b"abc".to_vec()).is_err());
    let prepare = |session, content| PreparedWrite::verify(session, content, b"abc".to_vec());
    let other = Session {
        mount: 2,
        ..a.session
    };
    assert!(
        v.seal_prepared(&[prepare(a.session, ca)?, prepare(other, cb)?])
            .is_err()
    );
    assert!(v.segments().is_empty());
    let group = [prepare(a.session, ca)?, prepare(a.session, ca)?];
    let receipts = v.seal_prepared(&group)?;
    assert_eq!(receipts[0], receipts[1]);
    assert_eq!(v.seal(a, b"abc")?, receipts[0]);
    assert_eq!(v.read(receipts[0])?, b"abc");
    let pending = [prepare(b.session, cb)?, prepare(a.session, ca)?];
    retire(&v, a)?;
    assert!(v.seal_prepared(&pending).is_err());
    assert!(v.receipt(b.object.allocation).is_err());
    v.advance_floor(b.session, b.object.allocation.shard, 2)?;
    assert!(v.seal_prepared(&pending[..1]).is_err());
    assert!(!v.is_fenced());
    v.scrub()
}

#[test]
fn vectored_log_frame_spans_iov_limit() -> Result<()> {
    let root = tempdir()?;
    let v = Volume::format_log(root.path(), ticket(1).session)?;
    // Each record has a header, a three-byte body and padding.
    let batch: Vec<_> = (1..=512)
        .map(|id| (ticket(id), b"abc".as_slice()))
        .collect();
    let receipts = v.seal_batch(&batch)?;
    assert_eq!(receipts.len(), 512);
    for receipt in receipts {
        assert_eq!(v.read(receipt)?, b"abc");
    }
    v.scrub()
}
