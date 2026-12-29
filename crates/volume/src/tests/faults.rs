//! The oracle below uses fixed inputs and protocol commit points. Never
//! manufacture a mount permit by copying observed KV state.
mod log;
mod model;

mod rocks;
mod runner;
mod vm;

use super::{segment, ticket};
use crate::{
    fault::{self, Mode, Point, Point::*},
    *,
};
use anyhow::Result;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs, path::Path};

fn body(id: u64) -> [u8; 8] {
    [id as u8; 8]
}
fn request(id: u64) -> Ticket {
    let mut t = ticket(id as u128);
    t.object.len = 8;
    t.object.sha256 = Sha256::digest(body(id)).into();
    t
}
fn grant(id: u64) -> Grant {
    let t = request(id);
    Grant {
        session: t.session,
        allocation: t.object.allocation,
        action: Action::Retire,
        intent: Uuid::from_u128(100 + id as u128),
    }
}

fn permit(mount: u64, live: &[u64], retired: &[u64]) -> Result<Permit> {
    let session = Session {
        mount,
        ..request(1).session
    };
    let mut expected = Manifest::empty(session.volume);
    for &id in live {
        let object = request(id).object;
        expected
            .allocations
            .insert(object.allocation, Content::verify(object, &body(id))?);
    }
    for &id in retired {
        let g = grant(id);
        expected.terminal.insert(
            g.allocation,
            Terminal {
                intent: g.intent,
                action: g.action,
                result: Outcome::Retired,
            },
        );
    }
    Ok(Permit {
        session,
        expected,
        cancel: BTreeMap::new(),
    })
}

fn check_frozen(v: &Volume) {
    assert!(v.is_fenced());
    assert!(v.manifest().is_err());
    assert!(v.receipt(request(3).object.allocation).is_err());
    assert!(
        v.read(Receipt {
            session: v.session(),
            content: Content::verify(request(3).object, &body(3)).unwrap()
        })
        .is_err()
    );
    assert!(
        v.seal(
            Ticket {
                session: v.session(),
                ..request(9)
            },
            &body(9)
        )
        .is_err()
    );
    assert!(
        v.terminate(Grant {
            session: v.session(),
            ..grant(3)
        })
        .is_err()
    );
    assert!(v.compact(&[2]).is_err());
    assert!(v.reap().is_err());
}

fn check_live(v: &Volume, expected: &Manifest) -> Result<()> {
    assert_eq!(v.manifest()?, *expected);
    for (&a, &content) in &expected.allocations {
        let fresh = v.receipt(a)?;
        assert_eq!(
            fresh,
            Receipt {
                session: v.session(),
                content
            }
        );
        assert_eq!(v.read(fresh)?, body(content.object.ordinal));
        assert!(
            v.read(Receipt {
                session: request(1).session,
                content
            })
            .is_err()
        );
    }
    for (&a, &terminal) in &expected.terminal {
        assert!(v.receipt(a).is_err());
        let g = Grant {
            session: v.session(),
            allocation: a,
            action: terminal.action,
            intent: terminal.intent,
        };
        assert_eq!(v.terminate(g)?, terminal.result);
    }
    v.scrub()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Image {
    Original,
    // GC intent is durable. Physical length is independent of KV visibility.
    Copying(Option<u64>),
    // The last live allocation in source 1 retired before the swap.
    Retired,
    // Both sources are queued. Zero, one or two unlinks have completed.
    SwappedFiles(u8),
    Clean,
    // A second interruption occurred after the recovery batch.
    Recovered,
}

use Image::*;
const GC_TEST: &str = "tests::faults::gc";
const GC: &[(Point, Image)] = &[
    (BeforeKv, Original),
    (AfterKv, Copying(None)),
    (BeforeCreate, Copying(None)),
    (Created, Copying(Some(0))),
    (Page, Copying(Some(2048))),
    (BeforeSource, Copying(Some(4096))),
    (Group, Copying(Some(4096 + 32))),
    (Record, Copying(Some(4096 + 64 + 64))),
    (Payload, Copying(Some(4096 + 64 + 128 + 4))),
    (BeforeSource, Copying(Some(8192))),
    (Group, Copying(Some(8192 + 32))),
    (Record, Copying(Some(8192 + 64 + 64))),
    (Payload, Copying(Some(8192 + 64 + 128 + 4))),
    (BeforeFileSync, Copying(Some(12288))),
    (FileSynced, Copying(Some(12288))),
    (BeforeCreateDirSync, Copying(Some(12288))),
    (CreateDirSynced, Copying(Some(12288))),
    (BeforeVerify, Copying(Some(12288))),
    (Verified, Copying(Some(12288))),
    // Persist RETIRE during the unlocked interval.
    (BeforeKv, Copying(Some(12288))),
    (AfterKv, Retired),
    (BeforeSwap, Retired),
    (BeforeKv, Retired),
    (AfterKv, SwappedFiles(0)),
    (Swapped, SwappedFiles(0)),
    (BeforeReapAudit, SwappedFiles(0)),
    (BeforeUnlink, SwappedFiles(0)),
    (Unlinked, SwappedFiles(1)),
    (BeforeUnlinkDirSync, SwappedFiles(1)),
    (UnlinkDirSynced, SwappedFiles(1)),
    (BeforeUnlink, SwappedFiles(1)),
    (Unlinked, SwappedFiles(2)),
    (BeforeUnlinkDirSync, SwappedFiles(2)),
    (UnlinkDirSynced, SwappedFiles(2)),
    (BeforeKv, SwappedFiles(2)),
    (AfterKv, Clean),
];

fn setup_gc(root: &Path) -> Result<Volume> {
    let v = Volume::format(root, request(1).session)?;
    for first in [1, 3] {
        v.seal_batch(&[
            (request(first), &body(first)),
            (request(first + 1), &body(first + 1)),
        ])?;
        v.close_active()?;
        v.terminate(grant(first + 1))?;
    }
    Ok(v)
}

fn exercise_gc(root: &Path, trace: Vec<Point>, mode: Mode) -> Result<()> {
    let v = setup_gc(root)?;
    if mode == Mode::Crash && trace.last() == Some(&Unlinked) {
        // Saved outside the volume solely to model an unsynced unlink rolling back.
        fs::copy(segment(root, 1), root.parent().unwrap().join("source-1"))?;
    }
    let result = fault::inject(trace, mode, || -> Result<()> {
        v.compact_with(&[1, 2], || {
            assert_eq!(v.terminate(grant(1))?, Outcome::Retired);
            Ok(())
        })?;
        v.reap()?;
        Ok(())
    });
    check_frozen(&v);
    result
}

fn check_files(root: &Path, image: Image) -> Result<()> {
    let removed = match image {
        SwappedFiles(n) => n,
        Clean => 2,
        _ => 0,
    };
    for sid in [1, 2] {
        assert_eq!(segment(root, sid).try_exists()?, sid > removed as u64);
    }
    let len = match image {
        Original => None,
        Copying(n) => n,
        _ => Some(12288),
    };
    let target = segment(root, 3);
    assert_eq!(target.try_exists()?, len.is_some());
    if let Some(n) = len {
        assert_eq!(fs::metadata(target)?.len(), n);
    }
    Ok(())
}

fn verify_gc(root: &Path, image: Image, prior_mount: u64) -> Result<()> {
    check_files(root, image)?;
    let was_retired = !matches!(image, Original | Copying(_));
    let swapped = matches!(image, SwappedFiles(_) | Clean);
    let mut next = if was_retired {
        permit(prior_mount + 1, &[3], &[1, 2, 4])?
    } else {
        permit(prior_mount + 1, &[1, 3], &[2, 4])?
    };
    let expected = next.expected.clone();
    let report =
        Volume::inspect(root, next.session.volume).context("first read-only inspection")?;
    assert_eq!(report.observed, expected);
    assert_eq!(report.last_session.mount, prior_mount);
    assert!(report.reservations.is_empty());
    assert_eq!(
        report.interrupted_gc,
        matches!(image, Copying(_) | Retired).then_some(3)
    );
    let queued: &[u64] = match image {
        SwappedFiles(_) => &[1, 2],
        Recovered => &[1, 3],
        _ => &[],
    };
    assert_eq!(report.queued, queued);
    if image == Recovered {
        next.session.mount = 2;
        let rejected = Volume::open(root, next)
            .err()
            .context("reused a committed mount epoch")?;
        assert!(rejected.to_string().contains("wrong or stale mount"));
        next = permit(3, &[3], &[1, 2, 4])?;
    }
    let v = Volume::open(root, next).context("mount following inspection")?;
    // Recovery may queue files but cannot unlink them.
    check_files(root, image)?;
    check_live(&v, &expected)?;
    let to_reap: &[u64] = match image {
        Original | Clean => &[],
        Copying(_) => &[3],
        Retired | Recovered => &[1, 3],
        SwappedFiles(_) => &[1, 2],
    };
    assert_eq!(v.reap()?, to_reap);
    assert!(v.reap()?.is_empty());
    let survivors: Vec<_> = v.segments().into_iter().map(|s| (s.id, s.live)).collect();
    if swapped {
        assert_eq!(survivors, [(3, 1)]);
    } else if was_retired {
        assert_eq!(survivors, [(2, 1)]);
    } else {
        assert_eq!(survivors, [(1, 1), (2, 1)]);
    }
    check_live(&v, &expected)?;
    let session = Session {
        mount: prior_mount + 2,
        ..v.session()
    };
    drop(v);
    let v = Volume::open(
        root,
        Permit {
            session,
            expected: expected.clone(),
            cancel: BTreeMap::new(),
        },
    )
    .context("second mount after cleanup")?;
    check_live(&v, &expected)?;
    assert!(v.reap()?.is_empty());
    Ok(())
}

#[test]
fn gc() -> Result<()> {
    runner::matrix(
        GC_TEST,
        GC,
        |_| Ok(()),
        exercise_gc,
        |root, image| verify_gc(root, image, 1),
    )
}

fn first_crash(root: &Path, point: Point) -> Result<()> {
    let idx = GC.iter().position(|&(p, _)| p == point).unwrap();
    runner::crash(root, GC_TEST, idx)
}

#[test]
fn recovery() -> Result<()> {
    // First die after a committed concurrent retirement with both sources
    // still owned by G. Then interrupt the mount that aborts that job.
    let cuts = &[
        (BeforeInspect, Retired),
        (BeforeRecoveryAudit, Retired),
        (RecoveryAudited, Retired),
        (BeforeResume, Retired),
        (Resumed, Retired),
        (BeforeKv, Retired),
        (AfterKv, Recovered),
        (RecoveryCommitted, Recovered),
    ];
    runner::matrix(
        "tests::faults::recovery",
        cuts,
        |root| first_crash(root, BeforeSwap),
        |root, trace, mode| {
            let next = permit(2, &[3], &[1, 2, 4])?;
            fault::inject(trace, mode, || Volume::open(root, next).map(drop))
        },
        |root, image| verify_gc(root, image, if image == Recovered { 2 } else { 1 }),
    )
}

#[test]
fn interrupted_reap() -> Result<()> {
    // The first process died after unlink(1) but before fsync(parent).
    // The next reap must sync that directory even though the file is gone.
    let cuts = &[
        (BeforeReapAudit, SwappedFiles(1)),
        (BeforeUnlinkDirSync, SwappedFiles(1)),
        (UnlinkDirSynced, SwappedFiles(1)),
        (BeforeUnlink, SwappedFiles(1)),
        (Unlinked, SwappedFiles(2)),
        (BeforeUnlinkDirSync, SwappedFiles(2)),
        (UnlinkDirSynced, SwappedFiles(2)),
        (BeforeKv, SwappedFiles(2)),
        (AfterKv, Clean),
    ];
    runner::matrix(
        "tests::faults::interrupted_reap",
        cuts,
        |root| first_crash(root, Unlinked),
        |root, trace, mode| {
            let v = Volume::open(root, permit(2, &[3], &[1, 2, 4])?)?;
            let result = fault::inject(trace, mode, || v.reap().map(drop));
            check_frozen(&v);
            result
        },
        |root, image| verify_gc(root, image, 2),
    )
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Append {
    OriginalPrefix,
    Reserved(Option<u64>),
    Tail(u64),
    Published,
}

#[test]
fn append() -> Result<()> {
    use Append::*;
    append_matrix(
        "tests::faults::append",
        false,
        &[
            (Group, Tail(32)),
            (Record, Tail(64 + 64)),
            (Payload, Tail(64 + 128 + 4)),
            (Record, Tail(64 + 136 + 64)),
            (Payload, Tail(64 + 136 + 128 + 4)),
            (BeforeDataSync, Tail(4096)),
            (DataSynced, Tail(4096)),
            (BeforeKv, Tail(4096)),
            (AfterKv, Published),
        ],
    )
}

#[test]
fn rotated_append() -> Result<()> {
    use Append::*;
    append_matrix(
        "tests::faults::rotated_append",
        true,
        &[
            (BeforeKv, OriginalPrefix),
            (AfterKv, Reserved(None)),
            (BeforeCreate, Reserved(None)),
            (Created, Reserved(Some(0))),
            (Page, Reserved(Some(2048))),
            (Group, Reserved(Some(4096 + 32))),
            (Record, Reserved(Some(4096 + 64 + 64))),
            (Payload, Reserved(Some(4096 + 64 + 128 + 4))),
            (Record, Reserved(Some(4096 + 64 + 136 + 64))),
            (Payload, Reserved(Some(4096 + 64 + 136 + 128 + 4))),
            (BeforeFileSync, Reserved(Some(8192))),
            (FileSynced, Reserved(Some(8192))),
            (BeforeCreateDirSync, Reserved(Some(8192))),
            (CreateDirSynced, Reserved(Some(8192))),
            (BeforeKv, Reserved(Some(8192))),
            (AfterKv, Published),
        ],
    )
}

fn append_matrix(name: &str, rotate: bool, cuts: &[(Point, Append)]) -> Result<()> {
    runner::matrix(
        name,
        cuts,
        |_| Ok(()),
        |root, trace, mode| {
            let v = Volume::format(root, request(1).session)?;
            v.seal(request(3), &body(3))?;
            if rotate {
                assert_eq!(v.close_active()?, Some(1));
            }
            let result = fault::inject(trace, mode, || {
                v.seal_batch(&[(request(5), &body(5)), (request(6), &body(6))])
                    .map(drop)
            });
            check_frozen(&v);
            result
        },
        |root, state| verify_append(root, state, rotate),
    )
}

fn verify_append(root: &Path, state: Append, rotate: bool) -> Result<()> {
    use Append::*;
    let len = match state {
        OriginalPrefix => None,
        Reserved(bytes) => bytes,
        Tail(bytes) => Some(8192 + bytes),
        Published => Some(if rotate { 8192 } else { 12288 }),
    };
    let path = segment(root, if rotate { 2 } else { 1 });
    let observed_file =
        || -> Result<_> { Ok(path.try_exists()?.then(|| fs::read(&path)).transpose()?) };
    let bytes = observed_file()?;
    assert_eq!(bytes.as_ref().map(|b| b.len() as u64), len);
    let live: &[u64] = if state == Published { &[3, 5, 6] } else { &[3] };
    let mut next = permit(2, live, &[])?;
    let view = Volume::inspect(root, next.session.volume)?;
    assert_eq!(view.observed, next.expected);
    assert_eq!(view.last_session.mount, 1);
    assert!(view.queued.is_empty() && view.interrupted_gc.is_none());
    let mut expected = next.expected.clone();
    if matches!(state, Reserved(_)) {
        assert_eq!(view.reservations.len(), 2);
        // Omitting even one reservation must prevent the recovery batch.
        let mut incomplete = permit(2, live, &[])?;
        incomplete
            .cancel
            .insert(grant(5).allocation, grant(5).intent);
        let rejected = Volume::open(root, incomplete)
            .err()
            .context("accepted partial cancellation")?;
        assert!(
            rejected
                .to_string()
                .contains("unresolved write reservations")
        );
        for id in [5, 6] {
            let g = grant(id);
            assert_eq!(view.reservations[&g.allocation], request(id).object);
            next.cancel.insert(g.allocation, g.intent);
            expected.terminal.insert(
                g.allocation,
                Terminal {
                    intent: g.intent,
                    action: Action::Cancel,
                    result: Outcome::Fenced,
                },
            );
        }
    } else {
        assert!(view.reservations.is_empty());
    }
    let v = Volume::open(root, next).context("mount following inspection")?;
    assert_eq!(observed_file()?, bytes);
    assert_eq!(v.segments()[0].state, State::Closed);
    assert_eq!(
        v.segments()[0].committed_end,
        if !rotate && state == Published {
            12288
        } else {
            8192
        }
    );
    for id in [5, 6] {
        assert!(v.seal(request(id), &body(id)).is_err());
    }
    check_live(&v, &expected)?;
    if matches!(state, Reserved(_)) {
        for id in [5, 6] {
            assert!(
                v.seal(
                    Ticket {
                        session: v.session(),
                        ..request(id)
                    },
                    &body(id)
                )
                .is_err()
            );
        }
    }
    // A complete but unpublished frame must not reappear during compaction.
    let created = rotate && state != OriginalPrefix;
    assert_eq!(v.compact(&[1])?, if created { 3 } else { 2 });
    if matches!(state, Reserved(_)) {
        assert_eq!(v.reap()?, [1, 2]);
    } else {
        assert_eq!(v.reap()?, [1]);
    }
    check_live(&v, &expected)?;
    let session = Session {
        mount: 3,
        ..v.session()
    };
    drop(v);
    let v = Volume::open(
        root,
        Permit {
            session,
            expected: expected.clone(),
            cancel: BTreeMap::new(),
        },
    )?;
    check_live(&v, &expected)
}

/// SIGKILL preserves the kernel view. Model the opposite namespace outcome
/// only in the window where the corresponding directory sync is still pending.
#[test]
fn directory_entries_can_roll_back_before_sync() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path().join("vol");
    first_crash(&root, BeforeCreateDirSync)?;
    fs::remove_file(segment(&root, 3))?;
    verify_gc(&root, Copying(None), 1)?;

    let temp = tempfile::tempdir()?;
    let root = temp.path().join("vol");
    first_crash(&root, Unlinked)?;
    assert!(!segment(&root, 1).try_exists()?);
    fs::copy(temp.path().join("source-1"), segment(&root, 1))?;
    verify_gc(&root, SwappedFiles(0), 1)
}

/// A missing source before SWAP or a missing destination after SWAP is
/// evidence of storage failure. No rollback, cleanup or promotion is safe.
#[test]
fn missing_required_file_preserves_every_survivor() -> Result<()> {
    for (cut, missing) in [(BeforeSwap, 1), (BeforeSwap, 2), (Swapped, 3)] {
        let temp = tempfile::tempdir()?;
        let root = temp.path().join("vol");
        first_crash(&root, cut)?;
        fs::remove_file(segment(&root, missing))?;
        let survivors: Vec<_> = (1..=3)
            .filter(|&i| i != missing)
            .map(|i| segment(&root, i))
            .map(|path| Ok((fs::read(&path)?, path)))
            .collect::<Result<_>>()?;
        let next = permit(2, &[3], &[1, 2, 4])?;
        for error in [
            Volume::inspect(&root, next.session.volume).err(),
            Volume::open(&root, next).err(),
        ] {
            let error = error.context("accepted a missing required segment")?;
            assert_eq!(
                error
                    .downcast_ref::<std::io::Error>()
                    .map(std::io::Error::kind),
                Some(std::io::ErrorKind::NotFound),
                "{error:#}"
            );
        }
        for (bytes, path) in survivors {
            assert_eq!(fs::read(path)?, bytes);
        }
    }
    Ok(())
}
