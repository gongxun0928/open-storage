use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use crate::{
    Volume,
    catalog::{self, Catalog, Segment},
    disk::Disk,
    format,
    types::*,
};
use anyhow::{Context, Result, ensure};

/// Every live physical slot must agree with the forward index and vice versa.
/// Checking just the population count would miss aliases and swapped slots.
/// Return the exact bytes of the surviving frames, excluding the file header.
pub(crate) fn audit_segment(disk: &Disk, c: &Catalog, s: &Segment) -> Result<u64> {
    let mut surviving = 0u64;
    let file = disk.open(s, false)?;
    observe!("audit_index_visits", c.index.len());
    let mut reverse: BTreeMap<_, _> = timed!(
        "reverse",
        c.index
            .iter()
            .filter(|(_, l)| l.sid == s.id)
            .map(|(id, loc)| (*id, *loc))
            .collect()
    );
    format::scan(&file, disk.id, s, |group| {
        if !group.is_empty() {
            let objects: Vec<_> = group.iter().map(|(loc, _)| loc.content.object).collect();
            surviving += if disk.log {
                format::log::size(&objects)
            } else {
                format::frame_len(&objects)
            } as u64;
        }
        for (loc, _) in group {
            let a = loc.content.object.allocation;
            ensure!(
                reverse.remove(&a) == Some(*loc) && !c.terminal.contains_key(&a),
                "index/slot mismatch for {:?}",
                a
            );
        }
        Ok(())
    })?;
    ensure!(
        reverse.is_empty(),
        "unexpected mapping into segment {}",
        s.id
    );
    Ok(surviving)
}

pub(crate) fn audit(disk: &Disk, c: &Catalog) -> Result<()> {
    audit_with_creates(disk, c, |_| Ok(None))
}

pub(crate) fn audit_with_creates(
    disk: &Disk,
    c: &Catalog,
    later: impl Fn(u64) -> Result<Option<Segment>>,
) -> Result<()> {
    timed!("inventory", disk.inventory(c, later))?;
    let mut active = 0;
    let mut sources = BTreeSet::new();
    if let Some(job) = &c.job {
        ensure!(
            (1..=8).contains(&job.sources.len())
                && (2 * format::PAGE as u64..=MAX_SEGMENT).contains(&job.output_bytes)
                && job.output_bytes.is_multiple_of(format::PAGE as u64),
            "invalid GC plan"
        );
        let dst = c
            .segments
            .get(&job.target)
            .context("missing GC destination")?;
        ensure!(
            dst.state == State::Building && !dst.dedicated,
            "invalid GC destination"
        );
        for sid in &job.sources {
            let s = c.segments.get(sid).context("missing GC source")?;
            ensure!(
                sources.insert(*sid)
                    && s.state == State::Closed
                    && !s.dedicated
                    && s.domain == dst.domain,
                "bad GC input"
            );
        }
    }
    for s in c.segments.values() {
        ensure!(
            s.id > 0
                && s.id <= c.header.high
                && s.live <= s.slots
                && s.slots <= MAX_SLOTS as u32
                && s.dead.len() == MAX_SLOTS / 8,
            "invalid segment descriptor"
        );
        ensure!(
            (s.slots..MAX_SLOTS as u32).all(|i| !s.dead(i)),
            "out-of-range dead bits"
        );
        ensure!(
            c.queue.contains(&s.id) == (s.state == State::Obsolete),
            "Q/S disagreement"
        );
        match s.state {
            State::Creating | State::Building => {
                ensure!(
                    s.slots == 0 && s.live_bytes == 0 && s.end == format::PAGE as u64,
                    "published unfinished segment"
                );
                if s.state == State::Building {
                    ensure!(
                        c.job.as_ref().is_some_and(|j| j.target == s.id),
                        "unowned GC target"
                    );
                } else {
                    ensure!(
                        c.pending.values().any(|(sid, _)| *sid == s.id),
                        "unowned creation"
                    );
                }
            }
            State::Active | State::Closed => {
                if s.state == State::Active {
                    active += 1;
                    ensure!(!s.dedicated, "dedicated segment still active");
                }
                // Includes completely retired inputs of an interrupted GC.
                audit_segment(disk, c, s)?;
            }
            State::Obsolete => {}
        }
    }
    ensure!(
        active == c.active.iter().flatten().count()
            && c.queue.iter().all(|sid| c.segments.contains_key(sid)),
        "invalid queue or active segment"
    );
    for (&a, l) in &c.index {
        let s = c.segments.get(&l.sid).context("unresolved allocation")?;
        ensure!(
            matches!(s.state, State::Active | State::Closed) && a == l.content.object.allocation,
            "mapping to invisible segment"
        );
    }
    for (&a, (sid, o)) in &c.pending {
        let s = c.segments.get(sid).context("missing reserved segment")?;
        o.check()?;
        ensure!(
            matches!(s.state, State::Active | State::Creating)
                && o.domain == s.domain
                && s.dedicated == (o.len as usize >= BLOCK)
                && o.allocation == a
                && a.issue >= c.floors.get(&a.shard).copied().unwrap_or(0)
                && !c.index.contains_key(&a)
                && !c.terminal.contains_key(&a),
            "conflicting reservation"
        );
    }
    Ok(())
}

fn active_tail(c: &Catalog) -> Result<Option<TornTail>> {
    let mut tails = c
        .active
        .iter()
        .flatten()
        .filter_map(|id| c.segments.get(id)?.log?.tail);
    let first = tails.next();
    // The v3 recovery authority can authorize only one exact suffix.
    ensure!(
        tails.next().is_none(),
        "multiple incomplete tails require offline reconciliation"
    );
    Ok(first)
}

fn rebuild_log(disk: &Disk, c: &mut Catalog) -> Result<()> {
    ensure!(c.index.is_empty(), "persisted positions on a log volume");
    let control = c.log.as_ref().context("missing log control")?;
    if let Some(d) = &control.deleting {
        ensure!(c.deletion(&d.ids)? == *d, "reclaim batch disagrees with Q");
    }
    for s in c.segments.values_mut() {
        let meta = s.log.context("mixed volume formats")?;
        let sess = c.header.session;
        ensure!(
            meta.creation.mount > 0
                && meta.creation.mount <= sess.mount
                && meta.creation.incarnation > 0
                && meta.creation.incarnation <= sess.incarnation,
            "invalid log creation epoch"
        );
        if !matches!(s.state, State::Active | State::Closed) {
            continue;
        }
        let discover = s.state == State::Active;
        if discover {
            ensure!(
                meta.creation.mount == sess.mount && meta.creation.incarnation == sess.incarnation,
                "foreign active log"
            );
        }
        let file = disk.open(s, false)?;
        let rebuilt = format::log::decode(&file, disk.id, s, discover, |group| {
            for (loc, _) in group {
                let a = loc.content.object.allocation;
                ensure!(
                    !c.terminal.contains_key(&a)
                        && !c.pending.contains_key(&a)
                        && c.index.insert(a, *loc).is_none(),
                    "conflicting live log allocation"
                );
            }
            Ok(())
        })?;
        *s = rebuilt;
    }
    Ok(())
}

fn verify_witness(disk: &Disk, c: &Catalog, token: ReclaimToken) -> Result<()> {
    let log = c.log.as_ref().context("expected log volume")?;
    let confirmed = log.deleting.as_ref().filter(|d| d.token == token);
    ensure!(
        token == log.last || confirmed.is_some(),
        "external reclaim witness mismatch"
    );
    for sid in &c.queue {
        let s = &c.segments[sid];
        if s.slots > 0 && !confirmed.is_some_and(|d| d.ids.contains(sid)) {
            disk.open(s, false)
                .context("unwitnessed missing queued file")?;
        }
    }
    Ok(())
}

fn inspect_catalog(disk: &Disk) -> Result<Catalog> {
    fault!(BeforeInspect);
    crate::manifest::check(&disk.root.join("meta")).context("invalid RocksDB descriptor")?;
    let db = catalog::database(&disk.root.join("meta"), catalog::Access::Inspect)?;
    let mut c = Catalog::load(&db)?;
    ensure!(c.log.is_some() == disk.log, "volume format disagreement");
    c.header.session.check()?;
    ensure!(
        c.header.session.volume == disk.id,
        "disk and database disagree"
    );
    fault!(BeforeRecoveryAudit);
    if disk.log {
        rebuild_log(disk, &mut c)?;
    }
    audit(disk, &c)?;
    fault!(RecoveryAudited);
    Ok(c)
}

impl Volume {
    /// Read-only offline inventory. No mount change, GC cancellation, WAL
    /// repair or unlink. A failed integrity check yields no usable witness.
    pub fn inspect(path: impl AsRef<Path>, volume: VolumeId) -> Result<Inspection> {
        let disk = Disk::acquire(path.as_ref(), volume, false)?;
        let c = inspect_catalog(&disk)?;
        Ok(Inspection {
            torn_tail: active_tail(&c)?,
            last_session: c.header.session,
            observed: c.manifest(),
            reservations: c
                .pending
                .into_iter()
                .map(|(a, (_, obj))| (a, obj))
                .collect(),
            interrupted_gc: c.job.map(|job| job.target),
            queued: c.queue.into_iter().collect(),
        })
    }

    /// Reopening requires independent evidence of current ownership and the
    /// full logical inventory. No file is unlinked during recovery.
    pub fn open(path: impl AsRef<Path>, permit: Permit) -> Result<Self> {
        Self::resume(path.as_ref(), permit, None)
    }

    /// Recover with independent control-plane evidence, including the last
    /// durable reclaim token. A torn suffix needs explicit cancellation of
    /// all affected plans plus authorization for the exact fragment.
    pub fn open_log(
        path: impl AsRef<Path>,
        permit: Permit,
        token: ReclaimToken,
        discard: Option<TornTail>,
    ) -> Result<Self> {
        Self::resume(path.as_ref(), permit, Some((token, discard)))
    }

    fn resume(
        path: &Path,
        permit: Permit,
        authority: Option<(ReclaimToken, Option<TornTail>)>,
    ) -> Result<Self> {
        let session = permit.session;
        session.check()?;
        ensure!(session.volume == permit.expected.volume, "foreign manifest");
        let disk = Disk::acquire(path, session.volume, false)?;
        ensure!(
            disk.log == authority.is_some(),
            "wrong recovery API for volume format"
        );
        let before = inspect_catalog(&disk)?;
        let prev = before.header.session;
        ensure!(
            prev.volume == session.volume
                && session.incarnation >= prev.incarnation
                && session.mount > prev.mount,
            "wrong or stale mount"
        );
        if let Some((token, discard)) = authority {
            verify_witness(&disk, &before, token)?;
            ensure!(
                active_tail(&before)? == discard
                    && (discard.is_none() || !permit.cancel.is_empty()),
                "incomplete log suffix needs exact authorized cancellation"
            );
        } else {
            ensure!(
                before.pending.keys().eq(permit.cancel.keys()),
                "unresolved write reservations"
            );
        }
        let mut next = before.clone();
        let mut expected = permit.expected;
        for (a, intent) in permit.cancel {
            ensure!(
                !intent.is_nil()
                    && a.issue > 0
                    && !a.id.is_nil()
                    && !expected.allocations.contains_key(&a)
                    && !expected.terminal.contains_key(&a),
                "invalid or conflicting cancellation"
            );
            let reserved = next.pending.remove(&a).is_some();
            let mut result = Outcome::Fenced;
            if !reserved {
                ensure!(
                    disk.log && a.issue >= next.floors.get(&a.shard).copied().unwrap_or(0),
                    "unknown or expired plan"
                );
                if let Some(loc) = next.index.remove(&a) {
                    result = Outcome::Retired;
                    next.segments
                        .get_mut(&loc.sid)
                        .context("missing cancellation source")?
                        .invalidate(&loc)?;
                }
            }
            let t = Terminal {
                intent,
                action: Action::Cancel,
                result,
            };
            ensure!(
                next.terminal.insert(a, t).is_none(),
                "duplicate cancellation"
            );
            expected.terminal.insert(a, t);
        }
        ensure!(next.pending.is_empty(), "unresolved write reservations");
        ensure!(next.manifest() == expected, "controller inventory mismatch");
        if disk.log {
            for id in before.active.into_iter().flatten() {
                // The page cache can expose a fully written but unconfirmed
                // frame. The caller must have independently re-admitted the disk.
                let s = &before.segments[&id];
                disk.open(s, true)?.sync_data()?;
                audit_segment(&disk, &before, s)?;
            }
        }
        next.header.session = session;
        next.job = None;
        for (&id, s) in &before.segments {
            match s.state {
                State::Active => next.close(id)?,
                State::Creating | State::Building => next.obsolete(id)?,
                State::Closed if next.segments[&id].live == 0 => next.obsolete(id)?,
                _ => {}
            }
        }
        // Keep the exclusive volume lock across both DB opens. Do not
        // allow recovery to apply a decision to a different logical state.
        fault!(BeforeResume);
        let db = catalog::database(&disk.root.join("meta"), catalog::Access::Resume)?;
        fault!(Resumed);
        ensure!(
            before.matches_control(&Catalog::load(&db)?)?,
            "database changed during recovery"
        );
        next.checkpoint_active();
        next.commit(&db, Some(&before))?;
        fault!(RecoveryCommitted);
        Ok(Self::mount(disk, db, next))
    }

    /// Full offline-style audit while the volume is idle.
    pub fn scrub(&self) -> Result<()> {
        let _maintenance = self
            .maintenance
            .try_lock()
            .context("maintenance in progress")?;
        let _writer = self.writer.write();
        let c = self.catalog.read();
        ensure!(c.job.is_none(), "GC in progress");
        self.guarded(|| {
            let persisted = Catalog::load(&self.db)?;
            ensure!(c.matches_control(&persisted)?, "in-memory catalog diverged");
            audit(&self.disk, &c)
        })
    }
}
