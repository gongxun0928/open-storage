//! Run the same declared trace with process exit and returned OS errors.
//! Each cut has fresh media. The parent alone checks the recovered image.
use crate::fault::{Mode, Point, REACHED};
use anyhow::{Context, Result, bail, ensure};
use std::{
    env, fs, io,
    os::unix::process::ExitStatusExt,
    path::Path,
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

const CHILD: &str = "OPEN_VOLUME_TEST_CHILD_STEP";
const SINGLE: &str = "OPEN_VOLUME_FAULT_STEP";

pub(super) fn crash(root: &Path, test: &str, step: usize) -> Result<()> {
    // A separate process can die without running even the DB destructor.
    let dir = root.parent().unwrap();
    let marker = dir.join("child");
    fs::File::create_new(&marker)?;
    let reached = dir.join(REACHED);
    ensure!(!reached.try_exists()?, "stale crash marker");
    let log = dir.join("child.log");
    let output = fs::File::create(&log)?;
    // On Linux execute the parent's running image even if another build
    // atomically replaces the test binary midway through a long history.
    let exe = if cfg!(target_os = "linux") && Path::new("/proc/self/exe").exists() {
        std::path::PathBuf::from("/proc/self/exe")
    } else {
        env::current_exe()?
    };
    let mut child = Command::new(&exe)
        .args(["--exact", test, "--nocapture"])
        .current_dir(dir)
        .env(CHILD, step.to_string())
        .stdin(Stdio::piped())
        .stdout(output.try_clone()?)
        .stderr(output)
        .spawn()
        .with_context(|| format!("spawn test executable {}", exe.display()))?;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = child.try_wait()? {
            bail!(
                "{test} step {step} exited before SIGKILL with {status}\n{}",
                fs::read_to_string(&log)?
            );
        }
        if reached.try_exists()? {
            child.kill()?;
            break;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            child.wait()?;
            bail!("{test} step {step} hung");
        }
        thread::sleep(Duration::from_millis(5));
    }
    let status = child.wait()?;
    ensure!(
        status.signal() == Some(9),
        "{test} step {step} expected SIGKILL, got {status}"
    );
    fs::remove_file(marker)?;
    fs::remove_file(reached)?;
    Ok(())
}

pub(super) fn child_step() -> Result<Option<usize>> {
    let Some(raw) = env::var_os(CHILD) else {
        return Ok(None);
    };
    ensure!(Path::new("child").is_file(), "not in a test sandbox");
    Ok(Some(raw.to_string_lossy().parse::<usize>()?))
}

fn writes(point: Point) -> bool {
    use Point::*;
    matches!(
        point,
        BeforeKv
            | AfterKv
            | BeforeCreate
            | Page
            | LogFrame
            | LogFooter
            | Group
            | Record
            | Payload
            | BeforeFileSync
            | FileSynced
            | BeforeDataSync
            | DataSynced
            | BeforeCreateDirSync
            | CreateDirSynced
            | BeforeUnlinkDirSync
            | UnlinkDirSynced
    )
}

pub(super) fn matrix<S: Copy + std::fmt::Debug>(
    test: &str,
    steps: &[(Point, S)],
    prepare: impl Fn(&Path) -> Result<()>,
    exercise: impl Fn(&Path, Vec<Point>, Mode) -> Result<()>,
    verify: impl Fn(&Path, S) -> Result<()>,
) -> Result<()> {
    let trace = |idx: usize| steps[..=idx].iter().map(|&(p, _)| p).collect();
    if let Some(idx) = child_step()? {
        exercise(Path::new("vol"), trace(idx), Mode::Crash)?;
        bail!("child returned instead of exiting");
    }
    let selected = env::var_os(SINGLE)
        .map(|s| s.to_string_lossy().parse::<usize>())
        .transpose()?;
    let mut count = 0;
    for (idx, &(point, expected)) in steps.iter().enumerate() {
        if selected.is_some_and(|n| n != idx) {
            continue;
        }
        for mode in [Mode::Crash, Mode::Eio, Mode::NoSpace] {
            if mode == Mode::NoSpace && !writes(point) {
                continue;
            }
            let case = format!("{test} step {idx} {point:?} {mode:?} -> {expected:?}");
            eprintln!("{case}");
            let temp = tempfile::tempdir()?;
            let root = temp.path().join("vol");
            prepare(&root).with_context(|| case.clone())?;
            if mode == Mode::Crash {
                crash(&root, test, idx)?;
            } else {
                let error = exercise(&root, trace(idx), mode).expect_err("fault was swallowed");
                let errno = error
                    .downcast_ref::<io::Error>()
                    .and_then(io::Error::raw_os_error);
                ensure!(
                    errno == Some(mode.errno()),
                    "{case} returned unexpected error {error:#}"
                );
            }
            verify(&root, expected).context(case)?;
            count += 1;
        }
    }
    ensure!(
        count > 0,
        "no matching cut in {test}, select 0..{}",
        steps.len()
    );
    eprintln!("{test} passed {count} injections");
    Ok(())
}
