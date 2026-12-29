use rocksdb::{
    DB, Options, WriteBatch,
    statistics::{Histogram, StatsLevel, Ticker},
};
use serde::Serialize;
use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    time::Instant,
};

#[derive(Default, Serialize)]
pub(super) struct Profile {
    pub nanos: BTreeMap<&'static str, Vec<u64>>,
    pub counts: BTreeMap<&'static str, u64>,
    pub rows: BTreeMap<char, [u64; 3]>,
}

thread_local! {
    static STATS: Cell<bool> = const { Cell::new(false) };
    static PROFILING: Cell<bool> = const { Cell::new(false) };
    static LOG: RefCell<Profile> = RefCell::default();
    static OPT: RefCell<Option<Options>> = const { RefCell::new(None) };
    static CAPTURE: RefCell<Option<Vec<Vec<u8>>>> = const {RefCell::new(None)};
    // Avoid a map lookup per serialized KV.
    static ROWS: RefCell<[[u64;3]; 256]> = const { RefCell::new([[0;3];256]) };
}

pub(super) fn stats(value: bool) {
    STATS.set(value);
}
pub(crate) fn stats_enabled() -> bool {
    STATS.get()
}

pub(super) fn start(enabled: bool) {
    PROFILING.set(enabled);
}

pub(super) fn finish() -> Profile {
    PROFILING.set(false);
    let mut p = LOG.take();
    ROWS.with_borrow_mut(|rows| {
        for (k, r) in rows.iter_mut().enumerate() {
            if *r != [0; 3] {
                p.rows.insert(k as u8 as char, std::mem::take(r));
            }
        }
    });
    p
}

pub(crate) struct Timer(&'static str, Option<Instant>);
impl Timer {
    pub(crate) fn new(name: &'static str) -> Self {
        Self(name, PROFILING.get().then(Instant::now))
    }
}
impl Drop for Timer {
    fn drop(&mut self) {
        if let Some(t) = self.1 {
            let ns = t.elapsed().as_nanos() as u64;
            LOG.with_borrow_mut(|l| l.nanos.entry(self.0).or_default().push(ns));
        }
    }
}

pub(crate) fn count(key: &'static str, value: u64) {
    if PROFILING.get() {
        LOG.with_borrow_mut(|l| *l.counts.entry(key).or_default() += value);
    }
}

// [encoded rows, encoded bytes, bytes changed by Put/Delete].
pub(crate) fn row(k: &[u8], len: usize, dirty: bool) {
    if PROFILING.get() {
        ROWS.with_borrow_mut(|rows| {
            let r = &mut rows[k[0] as usize];
            if dirty {
                r[2] += (k.len() + len) as u64;
            } else {
                r[0] += 1;
                r[1] += (k.len() + len) as u64;
            }
        });
    }
}

pub(super) fn capture() {
    CAPTURE.set(Some(Vec::new()));
}
pub(super) fn captured() -> Vec<Vec<u8>> {
    CAPTURE.take().expect("capture active")
}
pub(crate) fn batch(b: &WriteBatch) {
    count("changed_keys", b.len() as u64);
    CAPTURE.with_borrow_mut(|c| {
        if let Some(trace) = c {
            trace.push(b.data().to_vec());
        }
    });
}

pub(crate) fn enable(options: &mut Options) {
    options.enable_statistics();
    options.set_statistics_level(StatsLevel::ExceptTimeForMutex);
}
pub(crate) fn register(options: Options) {
    OPT.set(Some(options));
}

pub(super) fn snapshot(db: &DB) -> anyhow::Result<BTreeMap<String, u64>> {
    let mut out = BTreeMap::new();
    OPT.with_borrow(|opt| {
        if let Some(o) = opt {
            for t in [
                Ticker::WalFileSynced,
                Ticker::WalFileBytes,
                Ticker::StallMicros,
                Ticker::FlushWriteBytes,
                Ticker::CompactReadBytes,
                Ticker::CompactWriteBytes,
            ] {
                out.insert(t.name().to_string(), o.get_ticker_count(t));
            }
            for h in [
                Histogram::DbWrite,
                Histogram::WalFileSyncMicros,
                Histogram::CompactionTime,
            ] {
                let data = o.get_histogram_data(h);
                out.insert(format!("{}.count", h.name()), data.count());
                out.insert(format!("{}.sum", h.name()), data.sum());
            }
        }
    });
    for prop in [
        "num-immutable-mem-table",
        "num-running-flushes",
        "num-running-compactions",
        "estimate-pending-compaction-bytes",
        "cur-size-all-mem-tables",
        "total-sst-files-size",
        "block-cache-usage",
        "is-write-stopped",
        "num-files-at-level0",
    ] {
        let key = format!("rocksdb.{prop}");
        if let Some(value) = db.property_value(&key)?.and_then(|v| v.parse().ok()) {
            out.insert(key, value);
        }
    }
    Ok(out)
}
