//! Capture from a throwaway sibling through seal_batch. Only in-process
//! WriteBatches from that capture may enter the isolated DB replay.
use super::{Data, Part, linux, metrics};
use crate::{
    Volume,
    catalog::{AppendEdit, Catalog, Location, Segment},
    format,
    types::*,
};
use anyhow::{Result, ensure};
use rocksdb::{WriteBatch, WriteOptions};
use sha2::{Digest, Sha256};
use std::{fs, io::Write, time::Instant};

struct Step {
    seg: Segment,
    locs: Vec<Location>,
}

pub(super) struct Trace {
    input: String,
    expected: Catalog,
    steps: Vec<Step>,
    raw: Vec<Vec<u8>>,
    file: Hash,
    pub digest: String,
}

impl Trace {
    pub fn capture(v: Volume, d: &Data) -> Result<Self> {
        let input = linux::fingerprint(&v)?;
        let sid = v.catalog.read().header.high;
        let mut steps = vec![];
        metrics::capture();
        for i in (d.primed..d.items.len()).step_by(32) {
            let batch = d.batch(d.session, i, 32);
            let got = v.seal_batch(&batch)?;
            ensure!(got.len() == 32);
            d.check_write(i, &got, d.session)?;
            let c = v.catalog.read();
            let locs = batch
                .iter()
                .map(|(t, _)| c.index[&t.object.allocation])
                .collect::<Vec<_>>();
            ensure!(locs.iter().all(|l| l.sid == sid));
            steps.push(Step {
                seg: c.segments[&sid].clone(),
                locs,
            });
        }
        let raw = metrics::captured();
        ensure!(raw.len() == steps.len() && v.manifest()? == d.after);
        v.scrub()?;
        let file = Sha256::digest(fs::read(linux::segment(&v, sid))?).into();
        let expected = v.catalog.read().clone();
        let mut h = Sha256::new();
        for b in &raw {
            h.update((b.len() as u64).to_be_bytes());
            h.update(b);
        }
        let digest = format!("{:x}", h.finalize());
        Ok(Self {
            input,
            expected,
            steps,
            raw,
            file,
            digest,
        })
    }

    pub fn run(
        &self,
        v: &Volume,
        d: &Data,
        path: &str,
        input: &str,
        profile: bool,
    ) -> Result<Part> {
        ensure!(self.input == input && d.items.len() == d.primed + 512);
        let mut old = v.catalog.read().clone();
        let sid = old.header.high;
        let mut segment = old.segments[&sid].clone();
        let mut opts = WriteOptions::default();
        opts.disable_wal(false);
        opts.set_sync(true);
        let batches: Vec<_> = self.raw.iter().map(|b| WriteBatch::from_data(b)).collect();
        let mut batches = batches.into_iter();
        let objects: Vec<_> = d.items[d.primed..].iter().map(|(c, _)| c.object).collect();
        let mut out = Part::new("replay", self.steps.len(), profile);
        let t = Instant::now();
        for (i, step) in self.steps.iter().enumerate() {
            let start = t.elapsed();
            match path {
                "catalog_build" => {
                    let edit = AppendEdit::publish(
                        &old,
                        &step.seg,
                        &step.locs,
                        &objects[i * 32..i * 32 + 32],
                    )?;
                    replay_edit(&mut old, edit, &self.raw[i])?;
                }
                "rocksdb_replay" => {
                    let b = batches.next().unwrap();
                    metrics::batch(&b);
                    let a = t.elapsed();
                    timed!("db_write", v.db.write_opt(b, &opts))?;
                    out.record(i, a, t.elapsed());
                    continue;
                }
                "segment_replay" => {
                    let mut f = v.disk.open(&segment, true)?;
                    timed!(
                        "append",
                        format::append(
                            &mut f,
                            &mut segment,
                            &objects[i * 32..i * 32 + 32],
                            |j, w| {
                                let (c, data) = &d.items[d.primed + i * 32 + j];
                                w.write_all(data)?;
                                Ok(*c)
                            }
                        )
                    )?;
                    timed!("sync_data", f.sync_data())?;
                    ensure!(segment == step.seg);
                }
                _ => anyhow::bail!("unknown replay"),
            }
            out.record(i, start, t.elapsed());
        }
        out.finish();
        if path == "catalog_build" {
            ensure!(old == self.expected);
        }
        Ok(out)
    }

    pub fn verify(&self, v: &Volume, path: &str) -> Result<()> {
        match path {
            "catalog_build" => (),
            "rocksdb_replay" => ensure!(Catalog::load(&v.db)? == self.expected),
            "segment_replay" => {
                let sid = self.expected.header.high;
                ensure!(Hash::from(Sha256::digest(fs::read(linux::segment(v, sid))?)) == self.file)
            }
            _ => anyhow::bail!("unknown replay"),
        }
        Ok(())
    }
}

fn replay_edit(c: &mut Catalog, edit: AppendEdit<'_>, reference: &[u8]) -> Result<()> {
    let batch = timed!("append_rows", edit.batch())?;
    metrics::batch(&batch);
    ensure!(batch.data() == reference, "different KV delta");
    timed!("install", edit.apply(c));
    Ok(())
}
