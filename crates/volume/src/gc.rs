use crate::{
    Volume,
    catalog::{Catalog, GcEdit, Header, Job, Location, Segment},
    format,
    recovery::audit_segment,
    types::*,
};
use anyhow::{Context, Result, ensure};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Write,
};

#[cfg(test)]
use crate::tests::interleave::{Stage, checkpoint};

impl Volume {
    /// Copy 1..=8 explicitly chosen closed packs into one new pack. There is
    /// no policy engine. The allocation identities and their receipts survive.
    pub fn compact(&self, sources: &[u64]) -> Result<u64> {
        self.compact_with(sources, || Ok(()))
    }

    // A test may interleave another writer at the real, unlocked copy barrier.
    pub(crate) fn compact_with(
        &self,
        sources: &[u64],
        after_copy: impl FnOnce() -> Result<()>,
    ) -> Result<u64> {
        let _maintenance = self
            .maintenance
            .try_lock()
            .context("maintenance in progress")?;
        let (snapshot, job) = timed!("gc_plan", self.begin_gc(sources))?;
        self.guarded(|| {
            let (dest, moves) = timed!("gc_copy", self.copy(&snapshot, &job))?;
            after_copy()?;
            fault!(BeforeSwap);
            timed!("gc_swap", self.publish_gc(&snapshot, &job, dest, moves))?;
            fault!(Swapped);
            Ok(job.target)
        })
    }

    /// Verify sources and compute the exact aligned size without mutating the disk.
    pub fn plan_compaction(&self, sources: &[u64]) -> Result<CompactionPlan> {
        let _maintenance = self
            .maintenance
            .try_lock()
            .context("maintenance in progress")?;
        let c = self.gc_view(sources, None)?;
        self.plan(&c, sources)
    }

    fn gc_critical<T>(&self, work: impl FnOnce() -> Result<T>) -> Result<T> {
        let _writer = timed!("gc_wait", self.writer.write());
        #[cfg(feature = "bench")]
        let _held = crate::benchmark::metrics::Timer::new("gc_held");
        self.check(self.session)?;
        work()
    }

    // Called under writer. The prepared delta must own only the keys that
    // cannot change between validation and publication.
    fn install_gc(&self, edit: &GcEdit<'_>, batch: rocksdb::WriteBatch) -> Result<()> {
        self.guarded(|| {
            #[cfg(test)]
            edit.check_full_diff(&self.catalog.read(), &batch)?;
            timed!("commit", Catalog::sync_batch(&self.db, batch))?;
            timed!("install", edit.apply(&mut self.catalog.write()));
            Ok(())
        })
    }

    // Only closed inputs, their reverse mappings and (at SWAP) the building
    // target. The forward map must still be searched for unexpected aliases.
    fn gc_view(&self, sources: &[u64], target: Option<u64>) -> Result<Catalog> {
        self.check(self.session)?;
        ensure!(
            (1..=8).contains(&sources.len())
                && sources.iter().collect::<BTreeSet<_>>().len() == sources.len(),
            "invalid GC inputs"
        );
        let c = self.catalog.read();
        let mut view = Catalog::new(self.session);
        view.job = c.job.clone();
        view.log = c.log.clone();
        for id in sources.iter().chain(target.iter()) {
            view.segments.insert(
                *id,
                c.segments.get(id).context("unknown GC segment")?.clone(),
            );
        }
        for (&a, l) in &c.index {
            if view.segments.contains_key(&l.sid) {
                view.index.insert(a, *l);
                if let Some(t) = c.terminal.get(&a) {
                    view.terminal.insert(a, *t);
                }
            }
        }
        Ok(view)
    }

    fn plan(&self, c: &Catalog, sources: &[u64]) -> Result<CompactionPlan> {
        ensure!(c.job.is_none(), "another GC in progress");
        let domain = c
            .segments
            .get(&sources[0])
            .context("unknown segment")?
            .domain;
        let mut count = 0;
        let mut bytes = format::PAGE as u64;
        let mut input = 0;
        for id in sources {
            let s = c.segments.get(id).context("unknown GC source")?;
            ensure!(
                s.state == State::Closed && s.domain == domain && !s.dedicated && s.live > 0,
                "expected nonempty closed packs in one domain"
            );
            count += s.live;
            input += s.end;
            bytes += self.guarded(|| audit_segment(&self.disk, c, s))?;
        }
        ensure!(
            count as usize <= MAX_SLOTS && bytes <= MAX_SEGMENT,
            "GC output would overflow"
        );
        Ok(CompactionPlan {
            live_records: count,
            input_bytes: input,
            output_bytes: bytes,
        })
    }

    fn begin_gc(&self, sources: &[u64]) -> Result<(Catalog, Job)> {
        let mut view = self.gc_view(sources, None)?;
        let plan = self.plan(&view, sources)?;
        let domain = view.segments[&sources[0]].domain;
        #[cfg(test)]
        checkpoint(Stage::Planned);
        let (job, dest) = self.gc_critical(|| {
            // A retirement while planning invalidates this plan harmlessly.
            // Concurrent appends may have consumed IDs, so allocate only now.
            let target = {
                let c = self.catalog.read();
                ensure!(
                    c.job.is_none()
                        && sources
                            .iter()
                            .all(|id| c.segments.get(id) == view.segments.get(id)),
                    "GC inputs changed during planning"
                );
                c.next_id()?
            };
            self.admit(plan.output_bytes, true)?;
            let job = Job {
                sources: sources.to_vec(),
                target,
                output_bytes: plan.output_bytes,
            };
            let dest = if self.disk.log {
                format::log::segment(self.session, target, domain, false, State::Building)
            } else {
                format::new_segment(self.disk.id, target, domain, false, State::Building)
            };
            let edit = GcEdit::Begin(
                &job,
                &dest,
                Header {
                    session: self.session,
                    high: target,
                },
            );
            self.install_gc(&edit, edit.batch()?)?;
            Ok((job, dest))
        })?;
        view.segments.insert(job.target, dest);
        Ok((view, job))
    }

    // The persisted job exclusively owns the immutable input files until
    // publication. Retirement can change S and B but cannot queue these files.
    fn copy(&self, snapshot: &Catalog, job: &Job) -> Result<(Segment, Vec<(Location, Location)>)> {
        let mut dest = snapshot.segments[&job.target].clone();
        let mut file = self.disk.create(&dest)?;
        let mut moves = Vec::new();
        for id in &job.sources {
            fault!(BeforeSource);
            let src = &snapshot.segments[id];
            audit_segment(&self.disk, snapshot, src)?;
            let input = self.disk.open(src, false)?;
            format::scan(&input, self.disk.id, src, |rows| {
                if rows.is_empty() {
                    return Ok(());
                }
                let objects: Vec<_> = rows.iter().map(|(l, _)| l.content.object).collect();
                let out = format::append(&mut file, &mut dest, &objects, |i, w| {
                    write_segment!(Payload, w, rows[i].1);
                    Ok(rows[i].0.content)
                })?;
                moves.extend(rows.iter().zip(out).map(|((old, _), new)| (*old, new)));
                Ok(())
            })?;
        }
        ensure!(dest.end == job.output_bytes, "GC size differs from plan");
        self.disk.sync_new(&file, job.target)?;
        drop(file);
        // Decode the actual synced candidate again. The independent source
        // witness is the original indexed location, not the copy encoder.
        fault!(BeforeVerify);
        #[cfg(feature = "bench")]
        let _verify = crate::benchmark::metrics::Timer::new("gc_verify");
        let target = self.disk.open(&dest, false)?;
        let mut expected = moves.iter();
        format::scan(&target, self.disk.id, &dest, |group| {
            for (actual, _) in group {
                let (old, new) = expected.next().context("unexpected output record")?;
                ensure!(
                    actual == new
                        && old.content == actual.content
                        && snapshot.index.get(&actual.content.object.allocation) == Some(old),
                    "GC identity or payload mismatch"
                );
            }
            Ok(())
        })?;
        ensure!(expected.next().is_none(), "missing output records");
        fault!(Verified);
        Ok((dest, moves))
    }

    fn publish_gc(
        &self,
        initial: &Catalog,
        job: &Job,
        mut dest: Segment,
        moves: Vec<(Location, Location)>,
    ) -> Result<()> {
        // Retirement is the only legal mutation of closed sources. Keep it
        // out of final verification without blocking append or rotating packs.
        let _retirement = self.retirement.lock();
        let mut c = self.gc_view(&job.sources, Some(job.target))?;
        ensure!(
            c.job.as_ref() == Some(job)
                && c.segments.get(&job.target) == initial.segments.get(&job.target)
                && !c.index.values().any(|l| l.sid == job.target),
            "stale GC job"
        );
        for sid in &job.sources {
            let now = c.segments.get(sid).context("source disappeared")?;
            let old = &initial.segments[sid];
            ensure!(
                now.state == State::Closed
                    && now.chain == old.chain
                    && now.end == old.end
                    && now.slots == old.slots
                    && now.domain == old.domain
                    && now.dead.iter().zip(&old.dead).all(|(&n, &o)| n & o == o),
                "source changed outside RETIRE"
            );
            audit_segment(&self.disk, &c, now)?;
        }
        let mut pending: BTreeMap<_, _> = c
            .index
            .iter()
            .filter(|(_, l)| job.sources.contains(&l.sid))
            .map(|(&a, &loc)| (a, loc))
            .collect();
        let mut seen = BTreeSet::new();
        for (old, new) in moves {
            let a = old.content.object.allocation;
            ensure!(
                seen.insert(a) && initial.index.get(&a) == Some(&old) && new.content == old.content,
                "duplicate or mismatched move"
            );
            if c.segments[&old.sid].dead(old.slot) {
                ensure!(
                    !self.catalog.read().index.contains_key(&a),
                    "retired slot still mapped"
                );
                dest.invalidate(&new)?;
            } else {
                ensure!(pending.remove(&a) == Some(old), "source allocation changed");
                c.index.insert(a, new);
            }
        }
        ensure!(pending.is_empty(), "live inputs missing from GC output");
        dest.state = State::Closed;
        audit_segment(&self.disk, &c, &dest)?;
        let empty = dest.live == 0;
        c.segments.insert(dest.id, dest);
        for id in &job.sources {
            c.obsolete(*id)?;
        }
        if empty {
            c.obsolete(job.target)?;
        }
        c.job = None;
        let edit = GcEdit::Swap(job, &c);
        let batch = edit.batch()?;
        #[cfg(test)]
        checkpoint(Stage::VerifiedSwap);
        self.gc_critical(|| {
            ensure!(
                self.catalog.read().job.as_ref() == Some(job),
                "GC lost ownership"
            );
            self.install_gc(&edit, batch)
        })
    }

    /// Drain the durable unlink queue. Returns file IDs accounted for, not
    /// bytes freed. Readers holding an old location delay only its deletion.
    pub fn reap(&self) -> Result<Vec<u64>> {
        ensure!(
            !self.disk.log || self.catalog.read().queue.is_empty(),
            "use reap_log with an external witness"
        );
        self.drain(|_, _| anyhow::bail!("missing v3 witness"))
    }

    /// The controller must atomically persist new iff its previous value for
    /// this volume matches old. It may return new for an identical lost reply.
    pub fn reap_log(
        &self,
        witness: impl FnOnce(ReclaimToken, ReclaimToken) -> Result<ReclaimToken>,
    ) -> Result<Vec<u64>> {
        ensure!(self.disk.log, "expected a log volume");
        self.drain(witness)
    }

    fn drain(
        &self,
        witness: impl FnOnce(ReclaimToken, ReclaimToken) -> Result<ReclaimToken>,
    ) -> Result<Vec<u64>> {
        let _maintenance = self
            .maintenance
            .try_lock()
            .context("maintenance in progress")?;
        self.check(self.session)?;
        if self.catalog.read().queue.is_empty() {
            return Ok(Vec::new());
        }
        // Pair RAM and RocksDB at one writer boundary. Later appends can
        // extend an active file but never overwrite a committed prefix.
        let (c, snapshot) = self.gc_critical(|| {
            let c = self.catalog.read();
            ensure!(c.job.is_none(), "GC still writing its target");
            Ok((c.clone(), self.db.snapshot()))
        })?;
        self.guarded(|| {
            #[cfg(test)]
            checkpoint(Stage::ReapSnapshot);
            let persisted = timed!(
                "reap_load",
                Catalog::load_iter(snapshot.iterator(rocksdb::IteratorMode::Start))
            )?;
            drop(snapshot);
            ensure!(
                c.matches_control(&persisted)?,
                "catalog changed before unlink"
            );
            drop(persisted);
            fault!(BeforeReapAudit);
            timed!(
                "reap_audit",
                crate::recovery::audit_with_creates(&self.disk, &c, |sid| {
                    // A concurrent create may still be writing the file header.
                    self.gc_critical(|| Ok(self.catalog.read().segments.get(&sid).cloned()))
                })
            )?;
            if self.disk.log {
                return self.drain_log(&c, witness);
            }
            let mut done = Vec::new();
            for &id in &c.queue {
                // Obsolete is irreversible. New pins require a live mapping
                // under the catalog read guard, so this count can only fall.
                if self.pins.lock().contains_key(&id) {
                    continue;
                }
                self.check(self.session)?;
                timed!("unlink", self.disk.unlink(&c.segments[&id]))?;
                done.push(id);
            }
            if !done.is_empty() {
                #[cfg(test)]
                checkpoint(Stage::Unlinked);
                let edit = GcEdit::Reap(&done);
                let batch = edit.batch()?;
                self.gc_critical(|| {
                    let current = self.catalog.read();
                    ensure!(
                        done.iter().all(|id| current.queue.contains(id)
                            && current.segments.get(id) == c.segments.get(id)),
                        "reap lost ownership"
                    );
                    drop(current);
                    self.install_gc(&edit, batch)
                })?;
            }
            Ok(done)
        })
    }

    // The maintenance lock covers the whole cycle. No writer lock is held
    // during the external CAS, file checks, unlink, or directory sync.
    fn drain_log(
        &self,
        c: &Catalog,
        witness: impl FnOnce(ReclaimToken, ReclaimToken) -> Result<ReclaimToken>,
    ) -> Result<Vec<u64>> {
        let mut control = c.log.clone().context("missing log control")?;
        if control.deleting.is_none() {
            let ids: Vec<_> = c
                .queue
                .iter()
                .copied()
                .filter(|id| !self.pins.lock().contains_key(id))
                .take(1024)
                .collect();
            if ids.is_empty() {
                return Ok(ids);
            }
            for id in &ids {
                let s = &c.segments[id];
                if s.slots > 0 {
                    self.disk.open(s, false)?;
                }
            }
            control.deleting = Some(c.deletion(&ids)?);
            let batch = control.batch(&[])?;
            self.gc_critical(|| {
                Catalog::sync_batch(&self.db, batch)?;
                self.catalog.write().log = Some(control.clone());
                Ok(())
            })?;
        }
        let deletion = control.deleting.take().context("missing deletion")?;
        ensure!(deletion == c.deletion(&deletion.ids)?, "stale deletion");
        self.check(self.session)?;
        let confirmed = witness(control.last, deletion.token)?;
        ensure!(confirmed == deletion.token, "wrong deletion proof");
        for id in &deletion.ids {
            self.check(self.session)?;
            ensure!(!self.pins.lock().contains_key(id), "pinned obsolete source");
            timed!("unlink", self.disk.unlink(&c.segments[id]))?;
        }
        control.last = confirmed;
        let batch = control.batch(&deletion.ids)?;
        self.gc_critical(|| {
            let view = self.catalog.read();
            ensure!(
                view.log.as_ref().and_then(|l| l.deleting.as_ref()) == Some(&deletion)
                    && view.deletion(&deletion.ids)? == deletion,
                "reclaim ownership changed"
            );
            drop(view);
            Catalog::sync_batch(&self.db, batch)?;
            let mut view = self.catalog.write();
            GcEdit::Reap(&deletion.ids).apply(&mut view);
            view.log = Some(control);
            Ok(())
        })?;
        Ok(deletion.ids)
    }
}
