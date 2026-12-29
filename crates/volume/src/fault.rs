//! Deterministic, one-shot faults for synchronous volume operations.
//! A test declares the exact trace prefix, including repeated calls to the
//! same site. An unexpected ordering or a missing cut fails the test.
use std::{
    cell::RefCell,
    fs::File,
    io::{self, Read, Write},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Point {
    BeforeKv,
    AfterKv,
    BeforeCreate,
    Created,
    Page,
    Group,
    LogFrame,
    LogFooter,
    LogPublished,
    Record,
    Payload,
    BeforeFileSync,
    FileSynced,
    BeforeCreateDirSync,
    CreateDirSynced,
    BeforeDataSync,
    DataSynced,
    BeforeSource,
    BeforeVerify,
    Verified,
    BeforeSwap,
    Swapped,
    BeforeReapAudit,
    BeforeUnlink,
    Unlinked,
    BeforeUnlinkDirSync,
    UnlinkDirSynced,
    BeforeInspect,
    BeforeRecoveryAudit,
    RecoveryAudited,
    BeforeResume,
    Resumed,
    RecoveryCommitted,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Mode {
    Crash,
    Eio,
    NoSpace,
}

pub(crate) const REACHED: &str = "reached";

impl Mode {
    pub fn errno(self) -> i32 {
        match self {
            Self::Crash => unreachable!("a crash never returns"),
            Self::Eio => rustix::io::Errno::IO.raw_os_error(),
            Self::NoSpace => rustix::io::Errno::NOSPC.raw_os_error(),
        }
    }
}

#[derive(Clone, Copy)]
enum Action {
    Fail(Mode),
    Barrier(fn()),
}

struct Plan {
    trace: Vec<Point>,
    seen: usize,
    action: Action,
    fired: bool,
}

thread_local! {
    static PLAN: RefCell<Option<Plan>> = const { RefCell::new(None) };
}

struct Reset;
impl Drop for Reset {
    fn drop(&mut self) {
        PLAN.set(None);
    }
}

/// Only the invoking thread is armed. Work on other volumes in parallel
/// tests and RocksDB background threads cannot consume the fault.
pub(crate) fn inject<T>(trace: Vec<Point>, mode: Mode, run: impl FnOnce() -> T) -> T {
    armed(trace, Action::Fail(mode), run)
}

/// Invoke a guest-side device operation instead of returning a synthetic errno.
pub(crate) fn barrier<T>(trace: Vec<Point>, callback: fn(), run: impl FnOnce() -> T) -> T {
    armed(trace, Action::Barrier(callback), run)
}

fn armed<T>(trace: Vec<Point>, action: Action, run: impl FnOnce() -> T) -> T {
    assert!(!trace.is_empty());
    PLAN.with_borrow_mut(|slot| {
        assert!(slot.is_none(), "nested fault injection");
        *slot = Some(Plan {
            trace,
            seen: 0,
            action,
            fired: false,
        });
    });
    let _reset = Reset;
    let result = run();
    PLAN.with_borrow(|slot| {
        let plan = slot.as_ref().unwrap();
        assert!(
            plan.fired,
            "fault never reached after {} steps of {:?}",
            plan.seen, plan.trace
        );
    });
    result
}

/// At a write site leave a real prefix on disk. At other sites the operation
/// immediately before the hook has already happened and is never undone.
pub(crate) fn hit(point: Point, write: Option<(&mut File, &[u8])>) -> io::Result<()> {
    let action = PLAN.with_borrow_mut(|slot| {
        let plan = slot.as_mut()?;
        if plan.fired && matches!(plan.action, Action::Barrier(_)) {
            return None;
        }
        assert!(
            !plan.fired,
            "continued I/O at {point:?} after injected failure"
        );
        assert_eq!(
            plan.trace[plan.seen], point,
            "unexpected step {} of {:?}",
            plan.seen, plan.trace
        );
        plan.seen += 1;
        (plan.seen == plan.trace.len()).then_some(plan.action)
    });
    let mode = match action {
        None => return Ok(()),
        Some(Action::Barrier(callback)) => {
            PLAN.with_borrow_mut(|slot| slot.as_mut().unwrap().fired = true);
            callback();
            return Ok(());
        }
        Some(Action::Fail(mode)) => mode,
    };
    if let Some((file, bytes)) = write {
        file.write_all(&bytes[..bytes.len() / 2])?;
    }
    PLAN.with_borrow_mut(|slot| slot.as_mut().unwrap().fired = true);
    if mode == Mode::Crash {
        return crash_now();
    }
    Err(io::Error::from_raw_os_error(mode.errno()))
}

pub(crate) fn crash_now() -> io::Result<()> {
    // The parent's pipe closes on parent death, avoiding an orphan.
    File::create_new(REACHED)?;
    io::stdin().read_exact(&mut [0])?;
    unreachable!("the controller must never release the child");
}
