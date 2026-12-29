//! Pause a writer or GC at a deterministic point with bounded waits.
use super::*;
use std::{cell::RefCell, sync::mpsc, thread, time::Duration};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Stage {
    BatchSync,
    Planned,
    VerifiedSwap,
    ReapSnapshot,
    Unlinked,
}

struct Pause {
    stage: Stage,
    stopped: mpsc::Sender<()>,
    resume: mpsc::Receiver<()>,
}
thread_local! {
    static PAUSE: RefCell<Option<Pause>> = const {RefCell::new(None)};
}
const WAIT: Duration = Duration::from_secs(5);

pub(crate) fn checkpoint(stage: Stage) {
    PAUSE.with_borrow(|pause| {
        if let Some(p) = pause
            && p.stage == stage
        {
            p.stopped.send(()).unwrap();
            p.resume
                .recv_timeout(WAIT)
                .expect("concurrent operation did not reach the rendezvous");
        }
    });
}

fn during<T: Send>(
    stage: Stage,
    collect: impl FnOnce() -> Result<T> + Send,
    foreground: impl FnOnce() -> Result<()>,
) -> Result<T> {
    let (stopped, ready) = mpsc::channel();
    let (wake, resume) = mpsc::channel();
    thread::scope(|scope| {
        let task = scope.spawn(move || {
            PAUSE.set(Some(Pause {
                stage,
                stopped,
                resume,
            }));
            collect()
        });
        ready.recv_timeout(WAIT)?;
        foreground()?;
        wake.send(())?;
        task.join().unwrap()
    })
}

#[test]
fn foreground_rotation_survives_every_gc_edit() -> Result<()> {
    let root = tempdir()?;
    let v = Volume::format(root.path(), ticket(1).session)?;
    let first = v.seal(ticket(1), b"abc")?;
    v.close_active()?;
    let write = |id| -> Result<()> {
        v.seal(ticket(id), b"abc")?;
        Ok(())
    };
    // Consume the would-be target ID between plan and reservation.
    assert_eq!(during(Stage::Planned, || v.compact(&[1]), || write(2))?, 3);
    v.close_active()?;
    // Both V and the new active segment change after SWAP has been encoded.
    assert_eq!(
        during(Stage::VerifiedSwap, || v.compact(&[3]), || write(3))?,
        4
    );
    assert_eq!(v.catalog.read().active[0], Some(5));
    let removed = during(
        Stage::ReapSnapshot,
        || v.reap(),
        || {
            write(4)?;
            assert_eq!(v.close_active()?, Some(5));
            write(5)?;
            // A new Q item belongs to a later drain.
            retire(&v, ticket(2))?;
            assert!(v.scrub().is_err() && v.reap().is_err());
            Ok(())
        },
    )?;
    assert_eq!(removed, [1, 3]);
    assert_eq!(during(Stage::Unlinked, || v.reap(), || write(6))?, [2]);
    assert_eq!(v.read(first)?, b"abc");
    assert_eq!(v.catalog.read().active[0], Some(6));
    assert_eq!(v.catalog.read().segments[&6].slots, 2);
    assert_eq!(v.catalog.read().header.high, 6);
    assert!(v.receipt(ticket(2).object.allocation).is_err());
    for id in [1, 3, 4, 5, 6] {
        let r = v.receipt(ticket(id).object.allocation)?;
        assert_eq!(v.read(r)?, b"abc");
    }
    v.scrub()
}

#[test]
fn stale_plan_rejects_before_allocating_a_target() -> Result<()> {
    let root = tempdir()?;
    let v = Volume::format(root.path(), ticket(1).session)?;
    v.seal(ticket(1), b"abc")?;
    v.close_active()?;
    let err = during(Stage::Planned, || v.compact(&[1]), || retire(&v, ticket(1))).unwrap_err();
    assert!(err.to_string().contains("inputs changed"));
    assert!(!v.is_fenced() && v.catalog.read().job.is_none());
    assert_eq!(v.catalog.read().header.high, 1);
    assert_eq!(v.reap()?, [1]);
    v.scrub()
}

#[test]
fn high_id_without_a_concurrent_owner_still_fences_reap() -> Result<()> {
    let root = tempdir()?;
    let v = Volume::format(root.path(), ticket(1).session)?;
    v.seal(ticket(1), b"abc")?;
    retire(&v, ticket(1))?;
    let err = during(
        Stage::ReapSnapshot,
        || v.reap(),
        || {
            fs::copy(segment(root.path(), 1), segment(root.path(), 9))?;
            Ok(())
        },
    )
    .unwrap_err();
    assert!(err.to_string().contains("unregistered segment"));
    assert!(v.is_fenced() && segment(root.path(), 1).is_file());
    Ok(())
}

#[test]
fn cancel_one_slot_and_advance_floor_during_log_sync() -> Result<()> {
    use crate::fault::{
        Point::{BeforeDataSync, LogFrame},
        barrier,
    };
    let dir = tempdir()?;
    let first = ticket(1);
    let a = ticket(2);
    let b = ticket(3);
    let grant = Grant {
        session: a.session,
        allocation: a.object.allocation,
        intent: Uuid::from_u128(102),
        action: Action::Cancel,
    };
    let v = Volume::format_log(dir.path(), first.session)?;
    v.seal(first, b"abc")?;
    thread::scope(|scope| -> Result<()> {
        // The frame is written but has not yet reached sync_data. Both
        // controls must order after the whole frame, including b.
        let (entered, ready) = mpsc::channel();
        let v = &v;
        let receipts = during(
            Stage::BatchSync,
            || {
                barrier(
                    vec![LogFrame, BeforeDataSync],
                    || checkpoint(Stage::BatchSync),
                    || v.seal_batch(&[(a, b"abc"), (b, b"abc")]),
                )
            },
            || {
                let cancel = entered.clone();
                scope.spawn(move || {
                    cancel.send(()).unwrap();
                    assert_eq!(v.terminate(grant).unwrap(), Outcome::Retired);
                });
                scope.spawn(move || {
                    entered.send(()).unwrap();
                    v.advance_floor(a.session, a.object.allocation.shard, 2)
                        .unwrap();
                });
                ready.recv_timeout(WAIT)?;
                ready.recv_timeout(WAIT)?;
                assert!(v.receipt(a.object.allocation).is_err());
                assert!(v.receipt(b.object.allocation).is_err());
                Ok(())
            },
        )?;
        assert_eq!(receipts.len(), 2);
        assert_eq!(v.read(receipts[1])?, b"abc");
        Ok(())
    })?;
    assert!(!v.is_fenced());
    assert!(v.receipt(a.object.allocation).is_err());
    assert_eq!(v.terminate(grant)?, Outcome::Retired);
    drop(v);

    let mut permit = expected_mount(first)?;
    permit
        .expected
        .allocations
        .insert(b.object.allocation, Content::verify(b.object, b"abc")?);
    permit.expected.terminal.insert(
        grant.allocation,
        Terminal {
            intent: grant.intent,
            action: grant.action,
            result: Outcome::Retired,
        },
    );
    permit.expected.floors.insert(a.object.allocation.shard, 2);
    let v = Volume::open_log(dir.path(), permit, ReclaimToken::default(), None)?;
    assert_eq!(v.read(v.receipt(b.object.allocation)?)?, b"abc");
    assert!(
        v.seal(
            Ticket {
                session: v.session(),
                ..a
            },
            b"abc"
        )
        .is_err()
    );
    assert!(v.receipt(a.object.allocation).is_err());
    assert!(!v.is_fenced());
    v.scrub()
}

fn prepared(id: u128) -> Result<PreparedWrite> {
    let t = ticket(id);
    PreparedWrite::verify(
        t.session,
        Content::verify(t.object, b"abc")?,
        b"abc".to_vec(),
    )
}

#[test]
fn independent_log_tails_sync_in_parallel_and_replay_once() -> Result<()> {
    let root = tempdir()?;
    let session = ticket(1).session;
    let v = Volume::format_log(root.path(), session)?;
    assert!(v.seal_prepared_on(MAX_WRITERS, &[prepared(1)?]).is_err());
    v.seal_prepared_on(0, &[prepared(1)?])?;
    v.seal_prepared_on(1, &[prepared(2)?])?;
    let seq = v.db.latest_sequence_number();
    // Lane zero is blocked between write and sync. A disjoint allocation on
    // lane one must finish before lane zero resumes. No early visibility.
    during(
        Stage::BatchSync,
        || {
            fault::barrier(
                vec![fault::Point::LogFrame, fault::Point::BeforeDataSync],
                || checkpoint(Stage::BatchSync),
                || v.seal_prepared_on(0, &[prepared(3)?]),
            )
        },
        || {
            assert!(v.receipt(ticket(3).object.allocation).is_err());
            let r = v.seal_prepared_on(1, &[prepared(4)?])?;
            assert_eq!(v.read(r[0])?, b"abc");
            Ok(())
        },
    )?;
    // A retry on another lane is idempotent even when both appends race.
    let duplicate = prepared(5)?;
    thread::scope(|scope| -> Result<()> {
        let v = &v;
        let group = std::slice::from_ref(&duplicate);
        let handles = [0, 1].map(|lane| scope.spawn(move || v.seal_prepared_on(lane, group)));
        let [a, b] = handles;
        assert_eq!(a.join().unwrap()?, b.join().unwrap()?);
        Ok(())
    })?;
    assert_eq!(seq, v.db.latest_sequence_number());
    assert_eq!(
        v.catalog
            .read()
            .segments
            .values()
            .map(|s| s.slots)
            .sum::<u32>(),
        5
    );
    v.scrub()?;
    drop(v);
    let mut permit = expected_mount(ticket(1))?;
    for id in 2..=5 {
        let c = prepared(id)?.content();
        permit.expected.allocations.insert(c.object.allocation, c);
    }
    let reopened = Volume::open_log(root.path(), permit, Default::default(), None)?;
    assert_eq!(reopened.close_active()?, None);
    for id in 1..=5 {
        assert_eq!(
            reopened.read(reopened.receipt(ticket(id).object.allocation)?)?,
            b"abc"
        );
    }
    reopened.scrub()
}
