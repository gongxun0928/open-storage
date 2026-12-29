use super::*;
use std::os::unix::fs::FileExt;
use tempfile::tempdir;

fn create(root: &Path) -> Result<Volume> {
    let v = Volume::format_log(root, request(1).session)?;
    v.seal(request(1), &body(1))?;
    Ok(v)
}

#[test]
fn append() -> Result<()> {
    runner::matrix(
        "tests::faults::log::append",
        &[
            (LogFrame, true),
            (BeforeDataSync, false),
            (DataSynced, false),
            (LogPublished, false),
        ],
        |_| Ok(()),
        |root, trace, mode| {
            let v = create(root)?;
            let r = fault::inject(trace, mode, || {
                v.seal_batch(&[(request(2), &body(2)), (request(3), &body(3))])
            });
            check_frozen(&v);
            r.map(drop)
        },
        |root, torn| {
            let tail = Volume::inspect(root, request(1).session.volume)?.torn_tail;
            assert_eq!(tail.is_some(), torn);
            let token = ReclaimToken::default();
            assert!(Volume::open_log(root, permit(2, &[1], &[])?, token, None).is_err());
            let mut p = permit(2, if torn { &[1] } else { &[1, 2] }, &[])?;
            let mut expected = p.expected.clone();
            for &id in if torn { &[2, 3][..] } else { &[3][..] } {
                let g = grant(id);
                p.cancel.insert(g.allocation, g.intent);
                expected.terminal.insert(
                    g.allocation,
                    Terminal {
                        intent: g.intent,
                        action: Action::Cancel,
                        result: if torn {
                            Outcome::Fenced
                        } else {
                            Outcome::Retired
                        },
                    },
                );
            }
            if let Some(mut wrong) = tail {
                wrong.digest[0] ^= 1;
                assert!(Volume::open_log(root, permit(2, &[1, 2], &[])?, token, tail).is_err());
                let mut bad = permit(2, &[1], &[])?;
                bad.cancel = p.cancel.clone();
                assert!(Volume::open_log(root, bad, token, Some(wrong)).is_err());
            }
            let v = Volume::open_log(root, p, token, tail)?;
            check_live(&v, &expected)?;
            drop(v);
            let mut p = permit(3, &[], &[])?;
            p.expected = expected.clone();
            let v = Volume::open_log(root, p, token, None)?;
            check_live(&v, &expected)
        },
    )
}

#[test]
fn anchor_and_replay() -> Result<()> {
    let dir = tempdir()?;
    let root = &dir.path().join("vol");
    let v = create(root)?;
    let seq = v.db.latest_sequence_number();
    v.seal(request(2), &body(2))?;
    let r = v.seal_batch(&[
        (request(3), &body(3)),
        (request(4), &body(4)),
        (request(3), &body(3)),
    ])?;
    assert_eq!(r[0], r[2]);
    assert_eq!(v.read_range(r[0], 2..5)?, vec![3; 3]);
    assert_eq!(seq, v.db.latest_sequence_number());
    assert!(Catalog::load(&v.db)?.index.is_empty());
    v.scrub()?;
    v.terminate(grant(2))?;
    let seq = v.db.latest_sequence_number();
    v.seal(request(5), &body(5))?;
    assert_eq!(seq, v.db.latest_sequence_number());
    drop(v);
    assert!(Volume::open(root, permit(2, &[1, 3, 4, 5], &[2])?).is_err());
    let p = permit(2, &[1, 3, 4, 5], &[2])?;
    let expected = p.expected.clone();
    let v = Volume::open_log(root, p, Default::default(), None)?;
    assert_eq!(v.close_active()?, None);
    check_live(&v, &expected)
}

#[test]
fn corrupt_or_missing_frame_fails_closed() -> Result<()> {
    for pos in [8192, 8256, 8384, 8500, 12287, 0] {
        let dir = tempdir()?;
        let root = &dir.path().join("vol");
        let v = create(root)?;
        v.seal(request(2), &body(2))?;
        drop(v);
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(segment(root, 1))?;
        if pos == 0 {
            file.set_len(8192)?;
        } else {
            let mut byte = [0];
            file.read_exact_at(&mut byte, pos)?;
            byte[0] ^= 1;
            file.write_all_at(&byte, pos)?;
            assert!(Volume::inspect(root, request(1).session.volume).is_err());
        }
        assert!(
            Volume::open_log(root, permit(2, &[1, 2], &[])?, Default::default(), None).is_err()
        );
        assert_eq!(file.metadata()?.len(), if pos == 0 { 8192 } else { 12288 });
    }
    Ok(())
}

#[test]
fn gc_with_foreground_write_retire_and_pin() -> Result<()> {
    let dir = tempdir()?;
    let root = &dir.path().join("vol");
    let v = create(root)?;
    let r = v.seal(request(2), &body(2))?;
    v.close_active()?;
    let pin = v.pin(r)?;
    v.compact_with(&[1], || {
        v.terminate(grant(2))?;
        v.seal(request(3), &body(3))?;
        v.seal(request(4), &body(4))?;
        Ok(())
    })?;
    assert!(v.reap_log(|_, _| unreachable!())?.is_empty());
    assert_eq!(pin.read()?, body(2));
    drop(pin);
    assert!(v.reap().is_err());
    let mut token = ReclaimToken::default();
    assert_eq!(
        v.reap_log(|old, new| {
            assert_eq!(old, token);
            token = new;
            Ok(new)
        })?,
        [1]
    );
    drop(v);
    assert!(
        Volume::open_log(root, permit(2, &[1, 3, 4], &[2])?, Default::default(), None).is_err()
    );
    let p = permit(2, &[1, 3, 4], &[2])?;
    let expected = p.expected.clone();
    let v = Volume::open_log(root, p, token, None)?;
    check_live(&v, &expected)
}

#[test]
fn resume_deletion_after_lost_ack_or_partial_unlink() -> Result<()> {
    for lost_ack in [false, true] {
        let dir = tempdir()?;
        let root = &dir.path().join("vol");
        let v = create(root)?;
        v.close_active()?;
        v.seal(request(2), &body(2))?;
        v.close_active()?;
        v.compact(&[1, 2])?;
        let mut token = ReclaimToken::default();
        let mut operation = || {
            v.reap_log(|old, new| {
                assert_eq!(old, token);
                token = new;
                if lost_ack {
                    anyhow::bail!("lost CAS reply");
                }
                Ok(new)
            })
        };
        let r = if lost_ack {
            operation()
        } else {
            fault::inject(
                vec![BeforeReapAudit, BeforeKv, AfterKv, BeforeUnlink, Unlinked],
                Mode::Eio,
                operation,
            )
        };
        assert!(r.is_err());
        check_frozen(&v);
        drop(v);
        assert_eq!(segment(root, 1).try_exists()?, lost_ack);
        assert!(segment(root, 2).try_exists()?);
        if !lost_ack {
            assert!(
                Volume::open_log(root, permit(2, &[1, 2], &[])?, Default::default(), None).is_err()
            );
        }
        let p = permit(2, &[1, 2], &[])?;
        let expected = p.expected.clone();
        let v = Volume::open_log(root, p, token, None)?;
        assert_eq!(
            v.reap_log(|old, new| {
                assert_eq!(old, ReclaimToken::default());
                assert_eq!(new, token);
                Ok(new)
            })?,
            [1, 2]
        );
        check_live(&v, &expected)?;
    }
    Ok(())
}

#[test]
fn rotating_domains_and_streamed_extent() -> Result<()> {
    let dir = tempdir()?;
    let root = &dir.path().join("vol");
    let v = create(root)?;
    v.seal(request(2), &body(2))?;
    let data = vec![7u8; BLOCK + 1];
    let mut large = request(3);
    large.object.len = data.len() as u32;
    large.object.sha256 = Sha256::digest(&data).into();
    let r = v.seal_stream(large, &data[..])?;
    assert_eq!(v.read_range(r, BLOCK - 1..BLOCK + 1)?, [7, 7]);
    v.seal(request(4), &body(4))?;
    let mut other = request(5);
    other.object.domain = Uuid::from_u128(1000);
    v.seal(other, &body(5))?;
    v.scrub()?;
    drop(v);
    let mut p = permit(2, &[1, 2, 4], &[])?;
    for (t, b) in [(large, &data[..]), (other, &body(5)[..])] {
        p.expected
            .allocations
            .insert(t.object.allocation, Content::verify(t.object, b)?);
    }
    let v = Volume::open_log(root, p, Default::default(), None)?;
    assert_eq!(v.read(v.receipt(large.object.allocation)?)?, data);
    assert_eq!(v.read(v.receipt(other.object.allocation)?)?, body(5));
    v.scrub()
}

#[test]
fn writer_rejects_replaced_inode_and_long_tail() -> Result<()> {
    for replace in [true, false] {
        let dir = tempdir()?;
        let root = &dir.path().join("vol");
        let v = create(root)?;
        let path = segment(root, 1);
        if replace {
            let old = dir.path().join("old");
            fs::rename(&path, &old)?;
            fs::copy(old, &path)?;
        } else {
            fs::OpenOptions::new()
                .write(true)
                .open(&path)?
                .set_len(8193)?;
        }
        assert!(v.seal(request(2), &body(2)).is_err());
        check_frozen(&v);
    }
    Ok(())
}

#[test]
fn interrupted_gc() -> Result<()> {
    runner::matrix(
        "tests::faults::log::interrupted_gc",
        &[
            (BeforeKv, Original),
            (AfterKv, Copying(None)),
            (BeforeCreate, Copying(None)),
            (Created, Copying(None)),
            (Page, Copying(None)),
            (BeforeSource, Copying(None)),
            (Group, Copying(None)),
            (Record, Copying(None)),
            (Payload, Copying(None)),
            (LogFooter, Copying(None)),
            (BeforeFileSync, Copying(None)),
            (FileSynced, Copying(None)),
            (BeforeCreateDirSync, Copying(None)),
            (CreateDirSynced, Copying(None)),
            (BeforeVerify, Copying(None)),
            (Verified, Copying(None)),
            (BeforeSwap, Copying(None)),
            (BeforeKv, Copying(None)),
            (AfterKv, SwappedFiles(0)),
            (Swapped, SwappedFiles(0)),
        ],
        |_| Ok(()),
        |root, trace, mode| {
            let v = create(root)?;
            v.close_active()?;
            let r = fault::inject(trace, mode, || v.compact(&[1]));
            check_frozen(&v);
            r.map(drop)
        },
        |root, image| {
            let p = permit(2, &[1], &[])?;
            let expected = p.expected.clone();
            let v = Volume::open_log(root, p, Default::default(), None)?;
            let ids = match image {
                Original => vec![],
                Copying(_) => vec![2],
                SwappedFiles(0) => vec![1],
                _ => unreachable!(),
            };
            assert_eq!(v.reap_log(|_, new| Ok(new))?, ids);
            check_live(&v, &expected)
        },
    )
}

#[test]
fn recovery() -> Result<()> {
    // Commit a cancellation of a complete but unregistered frame. The
    // recovery batch changes the mount, bitmap, terminal and anchor together.
    let cuts = &[
        (BeforeInspect, false),
        (BeforeRecoveryAudit, false),
        (RecoveryAudited, false),
        (BeforeResume, false),
        (Resumed, false),
        (BeforeKv, false),
        (AfterKv, true),
        (RecoveryCommitted, true),
    ];
    let plan = || -> Result<Permit> {
        let mut p = permit(2, &[1], &[])?;
        p.cancel.insert(grant(2).allocation, grant(2).intent);
        Ok(p)
    };
    runner::matrix(
        "tests::faults::log::recovery",
        cuts,
        |root| {
            let v = create(root)?;
            v.seal(request(2), &body(2))?;
            Ok(())
        },
        |root, trace, mode| {
            fault::inject(trace, mode, || {
                Volume::open_log(root, plan()?, Default::default(), None).map(drop)
            })
        },
        |root, committed| {
            let g = grant(2);
            let mut p = permit(3, &[1], &[])?;
            p.expected.terminal.insert(
                g.allocation,
                Terminal {
                    action: Action::Cancel,
                    intent: g.intent,
                    result: Outcome::Retired,
                },
            );
            let expected = p.expected.clone();
            let view = Volume::inspect(root, p.session.volume)?;
            if committed {
                assert_eq!(view.last_session.mount, 2);
                assert_eq!(view.observed, expected);
                assert!(Volume::open_log(root, plan()?, Default::default(), None).is_err());
            } else {
                assert_eq!(view.last_session.mount, 1);
                assert_eq!(view.observed, permit(2, &[1, 2], &[])?.expected);
                p = plan()?;
            }
            let v = Volume::open_log(root, p, Default::default(), None)?;
            check_live(&v, &expected)
        },
    )
}

#[test]
fn rollback_of_reclaim_with_intact_layout_is_rejected() -> Result<()> {
    let dir = tempdir()?;
    let root = &dir.path().join("vol");
    let v = create(root)?;
    v.close_active()?;
    v.compact(&[1])?;
    let swapped = Catalog::load(&v.db)?;
    let mut token = ReclaimToken::default();
    assert_eq!(
        v.reap_log(|_, new| {
            token = new;
            Ok(new)
        })?,
        [1]
    );
    // Simulate a self-consistent old control snapshot from before D. All
    // live records still match, but the source has already been unlinked.
    swapped.commit(&v.db, Some(&Catalog::load(&v.db)?))?;
    drop(v);
    for proof in [token, ReclaimToken::default()] {
        let err = Volume::open_log(root, permit(2, &[1], &[])?, proof, None)
            .err()
            .context("accepted rolled-back control")?;
        assert!(err.to_string().contains(if proof == token {
            "external reclaim witness mismatch"
        } else {
            "unwitnessed missing queued file"
        }));
        assert!(segment(root, 2).try_exists()?);
    }
    Ok(())
}

#[test]
fn second_active_tail_corruption_fences_all_lanes() -> Result<()> {
    let dir = tempdir()?;
    let v = create(dir.path())?;
    let input = |id| {
        let data = body(id);
        PreparedWrite::verify(
            request(id).session,
            Content::verify(request(id).object, &data)?,
            data.to_vec(),
        )
    };
    v.seal_prepared_on(1, &[input(2)?])?;
    v.seal_prepared_on(0, &[input(3)?])?;
    let failed = fault::inject(vec![LogFrame], Mode::Eio, || {
        v.seal_prepared_on(1, &[input(4)?])
    });
    assert!(failed.is_err());
    assert!(v.is_fenced());
    assert!(v.seal_prepared_on(0, &[input(5)?]).is_err());
    drop(v);
    let torn = Volume::inspect(dir.path(), request(1).session.volume)?
        .torn_tail
        .unwrap();
    assert_eq!(torn.sid, 2);
    let mut p = permit(2, &[1, 2, 3], &[])?;
    p.cancel.insert(grant(4).allocation, grant(4).intent);
    assert!(
        Volume::open_log(
            dir.path(),
            permit(2, &[1, 2, 3], &[])?,
            Default::default(),
            None
        )
        .is_err()
    );
    Volume::open_log(dir.path(), p, Default::default(), Some(torn))?.scrub()
}
