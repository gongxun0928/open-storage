use super::{Data, Part, Spec, fixture::Stream, linux, metrics};
use crate::{Receipt, Volume};
use anyhow::{Result, ensure};
use serde_json::Value;
use std::{
    thread,
    time::{Duration, Instant},
};

pub(super) fn write(
    v: &Volume,
    d: &Data,
    s: &Spec,
    series: &mut Vec<(u64, Value)>,
) -> Result<Part> {
    let b = s.write_batch;
    let groups: Vec<_> = (d.primed..d.items.len())
        .step_by(b)
        .map(|i| d.batch(d.session, i, b))
        .collect();
    let mut part = Part::new("write", groups.len(), s.profile);
    let t = Instant::now();
    let mut next = Duration::from_secs(1);
    for (i, batch) in groups.iter().enumerate() {
        let start = t.elapsed();
        if s.path == "seal" {
            let got = v.seal(batch[0].0, batch[0].1)?;
            part.record(i, start, t.elapsed());
            d.check_write(d.primed + i, &[got], d.session)?;
        } else {
            let got = v.seal_batch(batch)?;
            part.record(i, start, t.elapsed());
            ensure!(got.len() == b);
            d.check_write(d.primed + i * b, &got, d.session)?;
        }
        if t.elapsed() >= next {
            series.push((
                t.elapsed().as_nanos() as u64,
                serde_json::to_value(metrics::snapshot(&v.db)?)?,
            ));
            next += Duration::from_secs(1);
        }
    }
    part.finish();
    Ok(part)
}

fn wait(t: Instant) {
    if let Some(delay) = t.checked_duration_since(Instant::now()) {
        thread::sleep(delay);
    }
}

fn collect(
    v: &Volume,
    d: &Data,
    s: &Spec,
    t: Instant,
    trigger: Duration,
) -> Result<(Vec<Part>, Option<Value>)> {
    wait(t + trigger);
    let mut parts = Vec::new();
    let mut compact = Part::new("compact", 1, s.profile);
    let start = t.elapsed();
    let target = v.compact(&[1])?;
    compact.event(0, trigger, start, t.elapsed());
    compact.finish();
    parts.push(compact);
    let snapshot = if s.read_objects == 0 {
        Some(linux::space(v)?)
    } else {
        None
    };
    if s.gc_mode == "compact_reap" {
        let mut reap = Part::new("reap", 1, s.profile);
        let start = t.elapsed();
        let done = d.reap(v)?;
        reap.record(0, start, t.elapsed());
        reap.finish();
        ensure!(done == [1]);
        parts.push(reap);
    }
    let output = v.segments().into_iter().find(|x| x.id == target).unwrap();
    let kib = if s.fixture == "Gscatter" { 516 } else { 260 };
    ensure!(output.live == 512 && output.committed_end == kib * 1024);
    Ok((parts, snapshot))
}

pub(super) fn gc(v: &Volume, d: &Data, s: &Spec) -> Result<(Vec<Part>, Option<Value>)> {
    collect(v, d, s, Instant::now(), Duration::ZERO)
}

pub(super) fn concurrent(v: &Volume, d: &Data, s: &Spec) -> Result<Vec<Part>> {
    let mixed = s.write_objects != 0;
    let offset = if mixed { 1024 } else { 0 };
    let mut order: Vec<_> = (offset..d.primed).collect();
    let mut rng = Stream(s.seed ^ 0x85fdc);
    if s.read_order == "permutation" {
        for i in (1..order.len()).rev() {
            order.swap(i, (rng.next() % (i + 1) as u64) as usize);
        }
    }
    let mut reads = vec![Vec::new(); s.read_workers];
    let mut writes = Vec::new();
    let mut id = 0;
    let mut r = 0;
    // Materialize the bounded per-worker queues before the shared epoch.
    // A slow worker never moves the scheduled time of a later request.
    let reads_per_write = if mixed {
        s.read_objects / (s.write_objects / s.write_batch)
    } else {
        56
    };
    ensure!(reads_per_write > 0);
    for chunk in order[..s.read_objects].chunks(reads_per_write) {
        let pos = if mixed {
            rng.next() as usize % (chunk.len() + 1)
        } else {
            usize::MAX
        };
        for i in 0..=chunk.len() {
            if pos == i {
                let index = d.primed + writes.len() * s.write_batch;
                writes.push((id, index, d.batch(d.session, index, s.write_batch)));
                id += 1;
            }
            if let Some(&index) = chunk.get(i) {
                let content = d.items[index].0;
                let receipt = v.receipt(content.object.allocation)?;
                ensure!(
                    receipt
                        == Receipt {
                            content,
                            session: d.session
                        }
                );
                reads[r % s.read_workers].push((id, index, receipt));
                r += 1;
                id += 1;
            }
        }
    }
    ensure!(r == s.read_objects && writes.len() * s.write_batch == s.write_objects);
    let interval = Duration::from_nanos(s.interval_ns);
    let trigger = interval * (id as u32) / 4;
    let t = Instant::now() + Duration::from_millis(20);
    let schedule = |id: usize| {
        if interval.is_zero() {
            return t.elapsed();
        }
        let target = interval * (id as u32);
        wait(t + target);
        target
    };
    thread::scope(|scope| -> Result<Vec<Part>> {
        let mut tasks = Vec::new();
        for requests in reads {
            let schedule = &schedule;
            tasks.push(scope.spawn(move || -> Result<Vec<Part>> {
                let mut p = Part::new("read", requests.len(), s.profile);
                wait(t);
                for (id, index, proof) in requests {
                    let target = schedule(id);
                    let start = t.elapsed();
                    let bytes = v.read(proof)?;
                    p.event(id, target, start, t.elapsed());
                    ensure!(bytes == d.items[index].1, "read mismatch");
                }
                p.finish();
                Ok(vec![p])
            }));
        }
        if mixed {
            let schedule = &schedule;
            tasks.push(scope.spawn(move || {
                let mut p = Part::new("write", writes.len(), s.profile);
                wait(t);
                for (id, index, batch) in writes {
                    let target = schedule(id);
                    let start = t.elapsed();
                    if s.write_batch == 1 {
                        let got = v.seal(batch[0].0, batch[0].1)?;
                        p.event(id, target, start, t.elapsed());
                        d.check_write(index, &[got], d.session)?;
                        continue;
                    }
                    let got = v.seal_batch(&batch)?;
                    p.event(id, target, start, t.elapsed());
                    ensure!(got.len() == batch.len());
                    d.check_write(index, &got, d.session)?;
                }
                p.finish();
                Ok(vec![p])
            }));
            if s.gc_mode != "off" {
                tasks.push(scope.spawn(move || Ok(collect(v, d, s, t, trigger)?.0)));
            }
        }
        let mut parts = vec![];
        for task in tasks {
            parts.extend(
                task.join()
                    .map_err(|_| anyhow::anyhow!("worker panicked"))??,
            );
        }
        Ok(parts)
    })
}
