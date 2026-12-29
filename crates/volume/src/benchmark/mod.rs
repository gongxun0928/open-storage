//! Offline synthetic single-volume experiments. Only present in bench builds.
mod fixture;
mod linux;
pub(crate) mod metrics;
mod replay;
mod workload;

use anyhow::{Result, ensure};
use fixture::Data;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    path::Path,
    time::{Duration, Instant},
};

#[derive(Deserialize)]
struct Spec {
    fixture: String,
    seed: u64,
    read_objects: usize,
    write_objects: usize,
    write_batch: usize,
    read_workers: usize,
    read_order: String,
    segment_cache: String,
    gc_mode: String,
    path: String,
    interval_ns: u64,
    profile: bool,
    #[serde(default)]
    segment_log: bool,
    #[serde(default)]
    compare_formats: bool,
}

#[derive(Serialize)]
struct Part {
    op: &'static str,
    // [request id, scheduled time, start, finish], nanoseconds since epoch.
    events: Vec<[u64; 4]>,
    profile: metrics::Profile,
}
impl Part {
    fn new(op: &'static str, n: usize, profile: bool) -> Self {
        metrics::start(profile);
        Self {
            op,
            events: Vec::with_capacity(n),
            profile: metrics::Profile::default(),
        }
    }
    fn record(&mut self, i: usize, start: Duration, end: Duration) {
        self.event(i, start, start, end);
    }
    fn event(&mut self, i: usize, scheduled: Duration, start: Duration, end: Duration) {
        self.events.push([
            i as u64,
            scheduled.as_nanos() as u64,
            start.as_nanos() as u64,
            end.as_nanos() as u64,
        ]);
    }
    fn finish(&mut self) {
        self.profile = metrics::finish();
    }
}

fn sample(s: &Spec, template: &Path) -> Result<Value> {
    ensure!(
        s.write_objects == 0
            || (s.write_objects == 512
                && (1..=512).contains(&s.write_batch)
                && 512 % s.write_batch == 0)
    );
    ensure!(s.interval_ns <= 100_000_000 && s.read_workers <= 8);
    let d = Data::new(&s.fixture, s.seed, s.write_objects, s.segment_log)?;
    ensure!(
        !s.compare_formats || matches!(s.path.as_str(), "seal" | "volume"),
        "KV replay is v2 only"
    );
    let temp = tempfile::Builder::new()
        .prefix("sample-")
        .tempdir_in(template.parent().unwrap())?;
    if s.path == "seal" {
        ensure!(
            s.fixture.starts_with('W')
                && s.write_batch == 1
                && s.write_objects == 512
                && s.read_objects == 0
        );
    }
    let trace = if s.path != "volume" && s.path != "seal" {
        ensure!(s.fixture.starts_with('W') && s.write_batch == 32 && s.write_objects == 512);
        let p = temp.path().join("capture");
        linux::copy(template, &p)?;
        Some(replay::Trace::capture(d.open(&p)?, &d)?)
    } else {
        None
    };
    let p = temp.path().join("trial");
    linux::copy(template, &p)?;
    metrics::stats(s.profile);
    let open = Instant::now();
    let v = d.open(&p)?;
    let setup_open_ns = open.elapsed().as_nanos() as u64;
    metrics::stats(false);
    let input = if s.compare_formats {
        linux::logical_fingerprint(&v)?
    } else {
        linux::fingerprint(&v)?
    };
    let space_before = linux::space(&v)?;
    let cache = linux::cache(&v, &s.segment_cache)?;
    let mut series = vec![];
    let mut swap = None;
    let db_before = metrics::snapshot(&v.db)?;
    let host_before = linux::host(&p)?;
    let parts = if let Some(k) = &trace {
        vec![k.run(&v, &d, &s.path, &input, s.profile)?]
    } else if s.read_objects != 0 {
        workload::concurrent(&v, &d, s)?
    } else if s.write_objects != 0 {
        vec![workload::write(&v, &d, s, &mut series)?]
    } else {
        let (parts, space) = workload::gc(&v, &d, s)?;
        swap = space;
        parts
    };
    let host_after = linux::host(&p)?;
    let db_after = metrics::snapshot(&v.db)?;
    let space_after = linux::space(&v)?;
    let mut deferred_ns = None;
    if let Some(k) = &trace {
        k.verify(&v, &s.path)?;
    } else {
        if s.gc_mode == "compact" {
            let t = Instant::now();
            ensure!(d.reap(&v)? == [1]);
            deferred_ns = Some(t.elapsed().as_nanos());
        }
        d.verify(v, &p)?;
    }
    Ok(
        json!({"append_protocol":if s.segment_log {"log"} else {"direct"},"setup_open_ns":setup_open_ns,"input":input,"trace":trace.map(|k|k.digest),"parts":parts,
        "cache":cache,"db_before":db_before,"db_after":db_after,"series":series,
        "space_before":space_before,"space_swap":swap,"space_after":space_after,
        "host_before":host_before,"host_after":host_after,"deferred_ns":deferred_ns}),
    )
}

pub fn run() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("prepare" | "prepare-split" | "prepare-log") if args.len() == 5 => {
            let path = Path::new(&args[4]);
            ensure!(!path.try_exists()?);
            let split = args[1] == "prepare-split";
            ensure!(!split || args[2] == "R8192", "split requires R8192");
            Data::new(&args[2], args[3].parse()?, 0, args[1] == "prepare-log")?.prepare(path, split)
        }
        Some("sample") if args.len() == 4 => {
            let s: Spec = serde_json::from_str(&args[2])?;
            println!("{}", sample(&s, Path::new(&args[3]))?);
            Ok(())
        }
        _ => anyhow::bail!(
            "prepare[-log] <fixture> <seed> <new path> | prepare-split R8192 <seed> <new path> | sample <spec JSON> <template>"
        ),
    }
}
