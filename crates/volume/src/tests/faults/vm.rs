//! Run only through scripts/volume_vm.py inside its disposable guest.
use super::*;
use std::{
    env,
    io::{self, Write},
    process::Command,
    thread,
};

fn cut() -> ! {
    println!("OVM CUT");
    io::stdout().flush().unwrap();
    loop {
        thread::park();
    }
}

fn trigger() {
    let case = env::var("OV_CASE").unwrap();
    if matches!(case.as_str(), "full" | "eio") {
        assert!(
            Command::new("/trigger")
                .arg(case)
                .status()
                .unwrap()
                .success()
        );
    } else {
        cut()
    }
}

fn interrupt(root: &Path, case: &str) -> Result<()> {
    if matches!(case, "log_synced" | "log_unlink") {
        let v = Volume::format_log(root, request(1).session)?;
        v.seal(request(1), &body(1))?;
        println!("OVM step {case}");
        if case == "log_synced" {
            fault::barrier(vec![LogFrame, BeforeDataSync, DataSynced], trigger, || {
                v.seal(request(2), &body(2))
            })?;
        } else {
            v.seal(request(2), &body(2))?;
            v.close_active()?;
            v.compact(&[1])?;
            fault::barrier(
                vec![BeforeReapAudit, BeforeKv, AfterKv, BeforeUnlink, Unlinked],
                trigger,
                || {
                    v.reap_log(|_, token| {
                        // Separate file in the guest, outside the volume. Simulates
                        // a durable controller response for this one deletion.
                        let mut f = fs::File::create("/disk/witness")?;
                        f.write_all(&bincode::serialize(&token)?)?;
                        f.sync_all()?;
                        fs::File::open("/disk")?.sync_all()?;
                        Ok(token)
                    })
                },
            )?;
        }
        anyhow::bail!("log passed the VM cut");
    }
    if matches!(case, "append_data" | "append_commit") {
        let v = Volume::format(root, request(1).session)?;
        v.seal(request(3), &body(3))?;
        let mut trace = vec![
            Group,
            Record,
            Payload,
            Record,
            Payload,
            BeforeDataSync,
            DataSynced,
        ];
        if case == "append_commit" {
            trace.extend([BeforeKv, AfterKv]);
        }
        println!("OVM step {:?}", trace.last().unwrap());
        fault::barrier(trace, trigger, || {
            v.seal_batch(&[(request(5), &body(5)), (request(6), &body(6))])
        })?;
        anyhow::bail!("append passed the VM cut");
    }
    let step = match case {
        "dirty" | "eio" => 13,
        "intent" => 21,
        "swap" => 23,
        "unlink" => 27,
        "reap" => 35,
        "full" => 2,
        _ => anyhow::bail!("unknown cut"),
    };
    let v = setup_gc(root)?;
    println!("OVM step {step} {:?}", GC[step].0);
    let trace = GC[..=step].iter().map(|&(p, _)| p).collect();
    let err = fault::barrier(trace, trigger, || -> Result<()> {
        v.compact_with(&[1, 2], || {
            v.terminate(grant(1))?;
            Ok(())
        })?;
        v.reap()?;
        Ok(())
    })
    .expect_err("device fault did not stop GC");
    let errno = err
        .downcast_ref::<io::Error>()
        .and_then(io::Error::raw_os_error);
    println!("OVM GC returned {err:#}");
    assert_eq!(
        errno,
        Some(match case {
            "full" => Mode::NoSpace.errno(),
            "eio" => Mode::Eio.errno(),
            _ => unreachable!(),
        })
    );
    if case == "eio" {
        assert_eq!(err.to_string(), "sync segment 3");
    }
    check_frozen(&v);
    cut()
}

fn verify(root: &Path, case: &str) -> Result<()> {
    if matches!(case, "log_synced" | "log_unlink") {
        println!(
            "OVM source1={} target2={}",
            segment(root, 1).try_exists()?,
            segment(root, 2).try_exists()?
        );
        let token = if case == "log_unlink" {
            bincode::deserialize(&fs::read("/disk/witness")?)?
        } else {
            ReclaimToken::default()
        };
        let p = permit(2, &[1, 2], &[])?;
        let expected = p.expected.clone();
        let v = Volume::open_log(root, p, token, None)?;
        if case == "log_unlink" {
            assert_eq!(
                v.reap_log(|_, new| {
                    assert_eq!(new, token);
                    Ok(token)
                })?,
                [1]
            );
        }
        return check_live(&v, &expected);
    }
    let path = segment(root, 3);
    let len = if path.try_exists()? {
        Some(fs::metadata(path)?.len())
    } else {
        None
    };
    let first = segment(root, 1).try_exists()?;
    println!("OVM source1={first} target_bytes={len:?}");
    if matches!(case, "append_data" | "append_commit") {
        let expected = if case == "append_data" {
            Append::Tail(4096)
        } else {
            Append::Published
        };
        return verify_append(root, expected, false);
    }
    let image = match case {
        "eio" => {
            // The failed generation is quarantined. No resume or cleanup.
            let expected = permit(2, &[1, 3], &[2, 4])?.expected;
            let view = Volume::inspect(root, expected.volume)?;
            assert_eq!(view.observed, expected);
            assert_eq!(view.interrupted_gc, Some(3));
            assert!(view.queued.is_empty());
            assert_eq!(view.last_session.mount, 1);
            println!("OVM read-only audit OK, no mount or reap");
            return Ok(());
        }
        "dirty" | "full" => {
            if case == "full" {
                fs::remove_file("/disk/fill")?;
            }
            Copying(len)
        }
        "intent" => Retired,
        "swap" => SwappedFiles(0),
        "unlink" => SwappedFiles(u8::from(!first)),
        "reap" => Clean,
        _ => anyhow::bail!("unknown case"),
    };
    verify_gc(root, image, 1)
}

#[test]
#[ignore = "boot a disposable VM with scripts/volume_vm.py"]
fn guest() -> Result<()> {
    assert_eq!(env::current_dir()?, Path::new("/disk"));
    assert!(fs::read_to_string("/proc/cmdline")?.contains("OV_CASE="));
    let case = env::var("OV_CASE")?;
    let root = Path::new("vol");
    match env::var("OV_PHASE")?.as_str() {
        "fault" => interrupt(root, &case),
        "verify" => verify(root, &case),
        _ => anyhow::bail!("unexpected guest phase"),
    }
}
