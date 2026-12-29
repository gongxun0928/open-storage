use crate::{
    Volume,
    catalog::{AppendEdit, Catalog, Segment},
    format,
    types::*,
};
use anyhow::{Context, Result, bail, ensure};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{Read, Write},
};

fn validate_ticket(c: &Catalog, t: Ticket) -> Result<Option<Content>> {
    let o = t.object;
    o.check()?;
    let a = o.allocation;
    ensure!(c.header.session == t.session, "wrong volume session");
    ensure!(
        a.issue >= c.floors.get(&a.shard).copied().unwrap_or(0),
        "write window closed"
    );
    ensure!(
        !c.terminal.contains_key(&a) && !c.pending.contains_key(&a),
        "allocation terminated or reserved"
    );
    if let Some(loc) = c.index.get(&a) {
        ensure!(loc.content.object == o, "allocation identity conflict");
        return Ok(Some(loc.content));
    }
    Ok(None)
}

/// Own the exact bytes checked against a small write's proof. No mutable
/// access, serialization or way to rebind this input to another session.
/// Preparation grants no write authority. Admission still runs at commit.
pub struct PreparedWrite {
    session: Session,
    content: Content,
    data: Vec<u8>,
}

impl PreparedWrite {
    pub fn verify(session: Session, expected: Content, data: Vec<u8>) -> Result<Self> {
        ensure!(data.len() < BLOCK, "expected a small write");
        let content = Content::verify(expected.object, &data)?;
        ensure!(content == expected, "block root mismatch");
        Ok(Self {
            session,
            content,
            data,
        })
    }

    pub fn content(&self) -> Content {
        self.content
    }
}

impl Volume {
    /// Explicitly seal the shared segment before selecting it for compaction.
    pub fn close_active(&self) -> Result<Option<u64>> {
        let _writer = timed!("writer_wait", self.writer.write());
        #[cfg(feature = "bench")]
        let _held = crate::benchmark::metrics::Timer::new("writer_held");
        self.check(self.session)?;
        let id = self.catalog.read().active.into_iter().flatten().next();
        if let Some(id) = id {
            let mut c = self.catalog.read().clone();
            c.close(id)?;
            self.install(c)?;
        }
        Ok(id)
    }

    pub fn seal(&self, ticket: Ticket, data: &[u8]) -> Result<Receipt> {
        if ticket.object.len as usize >= BLOCK {
            Content::verify(ticket.object, data)?;
            return self.seal_stream(ticket, data);
        }
        Ok(self.seal_batch(&[(ticket, data)])?.remove(0))
    }

    /// Caller batches already complete small payloads. Conflicts reject the
    /// group before I/O. Repeated identical tickets share one physical slot.
    pub fn seal_batch(&self, batch: &[(Ticket, &[u8])]) -> Result<Vec<Receipt>> {
        self.seal_inputs(
            None,
            batch.iter().map(|&(ticket, data)| (ticket, data, None)),
        )
    }

    /// Same atomicity, limits and per-ticket checks as seal_batch. Only the
    /// immutable, owned input above can supply a precomputed verification.
    pub fn seal_prepared(&self, batch: &[PreparedWrite]) -> Result<Vec<Receipt>> {
        self.prepared_on(None, batch)
    }

    /// Use a specific v3 tail. The lane number is local scheduling state,
    /// never part of an object's identity. Retries may choose another lane.
    pub fn seal_prepared_on(&self, lane: usize, batch: &[PreparedWrite]) -> Result<Vec<Receipt>> {
        ensure!(
            self.disk.log && lane < MAX_WRITERS,
            "invalid parallel append lane"
        );
        self.prepared_on(Some(lane), batch)
    }

    fn prepared_on(&self, lane: Option<usize>, batch: &[PreparedWrite]) -> Result<Vec<Receipt>> {
        self.seal_inputs(
            lane,
            batch.iter().map(|item| {
                let ticket = Ticket {
                    session: item.session,
                    object: item.content.object,
                };
                (ticket, item.data.as_slice(), Some(item.content))
            }),
        )
    }

    fn seal_inputs<'a>(
        &self,
        lane: Option<usize>,
        batch: impl ExactSizeIterator<Item = (Ticket, &'a [u8], Option<Content>)>,
    ) -> Result<Vec<Receipt>> {
        let count = batch.len();
        ensure!(
            (1..=format::MAX_BATCH).contains(&count),
            "invalid batch length"
        );
        let mut total = 0;
        let mut domain = None;
        let mut checked = Vec::with_capacity(count);
        for (ticket, data, proof) in batch {
            self.check(ticket.session)?;
            let obj = ticket.object;
            ensure!(
                *domain.get_or_insert(obj.domain) == obj.domain && data.len() < BLOCK,
                "mixed domains or large record"
            );
            total += data.len();
            ensure!(
                count == 1 || total <= format::BATCH_BYTES,
                "batch payload exceeds 2 MiB"
            );
            let content = match proof {
                Some(content) => content,
                None => timed!("verify_input", Content::verify(obj, data))?,
            };
            checked.push((content, data));
        }
        if let Some(lane) = lane {
            let _lane = self.lanes[lane].lock();
            let gate = self.writer.read();
            self.check(self.session)?;
            // Only a non-rotating log append can be published entirely
            // in RAM. Count even retries in this conservative size check.
            let fits = {
                let c = self.catalog.read();
                c.active[lane]
                    .and_then(|id| c.segments.get(&id))
                    .is_some_and(|s| {
                        s.state == State::Active
                            && Some(s.domain) == domain
                            && (s.slots as usize + count) < MAX_SLOTS
                            && s.end + (format::log::batch_size(&checked) as u64) < MAX_SEGMENT
                    })
            };
            if fits {
                let keys = || checked.iter().map(|(c, _)| c.object.allocation);
                let mut pending = self.appending.lock();
                if !keys().any(|a| pending.contains(&a)) {
                    pending.extend(keys());
                    drop(pending);
                    let result = self.commit_inputs(lane, &checked);
                    let mut pending = self.appending.lock();
                    for a in keys() {
                        pending.remove(&a);
                    }
                    return result;
                }
            }
            // Wait for any competing allocation to publish, then recheck
            // the entire batch under the same gate as maintenance.
            drop(gate);
        }
        let _writer = timed!("writer_wait", self.writer.write());
        #[cfg(feature = "bench")]
        let _held = crate::benchmark::metrics::Timer::new("writer_held");
        self.commit_inputs(lane.unwrap_or(0), &checked)
    }

    fn commit_inputs(&self, lane: usize, checked: &[(Content, &[u8])]) -> Result<Vec<Receipt>> {
        self.check(self.session)?;
        let c = self.catalog.read();
        let mut unique = BTreeMap::new();
        let mut objects = Vec::new();
        let mut fresh = Vec::new();
        for &(content, data) in checked {
            let obj = content.object;
            let ticket = Ticket {
                session: self.session,
                object: obj,
            };
            if let Some(old) = validate_ticket(&c, ticket)? {
                ensure!(old == content, "different content for existing ticket");
            } else if let Some(old) = unique.insert(obj.allocation, content) {
                ensure!(old == content, "conflicting batch duplicate");
            } else {
                objects.push(obj);
                fresh.push((content, data));
            }
        }
        drop(c);
        if !fresh.is_empty() {
            self.append(lane, &objects, Some(&fresh), |i, file| {
                write_segment!(Payload, file, fresh[i].1);
                Ok(fresh[i].0)
            })?;
        }
        Ok(checked
            .iter()
            .map(|&(content, _)| Receipt {
                session: self.session,
                content,
            })
            .collect())
    }

    /// One length-delimited extent. Supply a stream ending at the ticket
    /// boundary. A repeated committed ticket returns its receipt without I/O.
    pub fn seal_stream(&self, ticket: Ticket, mut input: impl Read) -> Result<Receipt> {
        self.check(ticket.session)?;
        ticket.object.check()?;
        let o = ticket.object;
        if (o.len as usize) < BLOCK {
            let mut buf = Vec::new();
            input.take(o.len as u64 + 1).read_to_end(&mut buf)?;
            return self.seal(ticket, &buf);
        }
        let _writer = timed!("writer_wait", self.writer.write());
        #[cfg(feature = "bench")]
        let _held = crate::benchmark::metrics::Timer::new("writer_held");
        if let Some(content) = validate_ticket(&self.catalog.read(), ticket)? {
            self.check(ticket.session)?;
            return Ok(Receipt {
                session: self.session,
                content,
            });
        }
        self.append(0, &[o], None, |_, file| format::stream(&mut input, file, o))?;
        self.receipt(o.allocation)
    }

    // Called with the single writer held. Do not retain a catalog guard
    // across RocksDB sync, file I/O or a caller-provided stream.
    fn install_append(&self, edit: AppendEdit<'_>) -> Result<()> {
        self.guarded(|| {
            if edit.log_only() {
                observe!("log_only", 1);
                timed!("install", edit.apply(&mut self.catalog.write()));
                fault!(LogPublished);
                return Ok(());
            }
            timed!("commit", {
                let batch = timed!("append_rows", edit.batch())?;
                #[cfg(test)]
                edit.check_full_diff(&self.catalog.read(), &batch)?;
                Catalog::sync_batch(&self.db, batch)?;
            });
            timed!("install", edit.apply(&mut self.catalog.write()));
            Ok(())
        })
    }

    fn append_target(&self, lane: usize, objects: &[Object], frame_len: u64) -> Result<Segment> {
        let c = self.catalog.read();
        let domain = objects[0].domain;
        let dedicated = objects[0].len as usize >= BLOCK;
        if !dedicated && let Some(id) = c.active[lane] {
            let s = c.segments.get(&id).context("missing active segment")?;
            ensure!(
                s.state == State::Active && !s.dedicated,
                "invalid active segment"
            );
            if s.domain == domain
                && s.slots as usize + objects.len() <= MAX_SLOTS
                && s.end + frame_len <= MAX_SEGMENT
            {
                return Ok(s.clone());
            }
        }
        if self.disk.log {
            return Ok(format::log::segment(
                self.session,
                c.next_id()?,
                domain,
                dedicated,
                State::Creating,
            ));
        }
        Ok(format::new_segment(
            self.session.volume,
            c.next_id()?,
            domain,
            dedicated,
            State::Creating,
        ))
    }

    fn append(
        &self,
        lane: usize,
        objects: &[Object],
        ready: Option<&[(Content, &[u8])]>,
        body: impl FnMut(usize, &mut File) -> Result<Content>,
    ) -> Result<()> {
        let len = if self.disk.log {
            format::log::size(objects)
        } else {
            format::frame_len(objects)
        } as u64;
        let mut seg = self.append_target(lane, objects, len)?;
        let creating = seg.state == State::Creating;
        let growth = len + if creating { format::PAGE as u64 } else { 0 };
        timed!("admit", self.admit(growth, false))?;

        // A new file needs durable ownership before create. On an active
        // log S.end is a minimum prefix, not the recovered end. Both formats
        // fence on failure and recovery never appends to an old tail.
        if creating {
            let reservation = AppendEdit::reserve(&self.catalog.read(), lane, &seg, objects)?;
            self.install_append(reservation)?;
            self.disk.retain_writers(&self.catalog.read().active);
        }
        self.guarded(|| {
            let mut f = if creating {
                self.disk.create(&seg)?
            } else {
                self.disk.append_file(&seg)?
            };
            let locs = timed!(
                "append",
                if self.disk.log {
                    format::log::append(&mut f, &mut seg, objects, ready, body)
                } else {
                    format::append(&mut f, &mut seg, objects, body)
                }
            )?;
            if creating {
                self.disk.sync_new(&f, seg.id)?;
            } else {
                fault!(BeforeDataSync);
                timed!("sync_data", f.sync_data())?;
                fault!(DataSynced);
            }
            seg.state =
                if seg.dedicated || seg.slots as usize == MAX_SLOTS || seg.end == MAX_SEGMENT {
                    State::Closed
                } else {
                    State::Active
                };
            let publication =
                AppendEdit::publish(&self.catalog.read(), lane, &seg, &locs, objects)?;
            self.install_append(publication)?;
            if self.disk.log && !seg.dedicated {
                if seg.state == State::Active {
                    self.disk.cache_writer(seg.id, f);
                } else {
                    self.disk.retain_writers(&self.catalog.read().active);
                }
            }
            Ok(())
        })
    }

    /// Apply one already-authorized stable intent. Unknown registered data
    /// must never be treated as a successfully acknowledged deletion.
    pub fn terminate(&self, grant: Grant) -> Result<Outcome> {
        let _retirement = self.retirement.lock();
        let _writer = timed!("writer_wait", self.writer.write());
        #[cfg(feature = "bench")]
        let _held = crate::benchmark::metrics::Timer::new("writer_held");
        self.check(grant.session)?;
        let a = grant.allocation;
        ensure!(
            !grant.intent.is_nil() && a.issue > 0 && !a.id.is_nil(),
            "invalid grant"
        );
        let mut c = self.catalog.read().clone();
        if let Some(t) = c.terminal.get(&a) {
            if t.intent != grant.intent || t.action != grant.action {
                self.fenced
                    .store(true, std::sync::atomic::Ordering::Release);
                bail!("conflicting intent, volume fenced");
            }
            return Ok(t.result);
        }
        let result = if let Some(loc) = c.index.remove(&a) {
            let s = c.segments.get_mut(&loc.sid).context("missing segment")?;
            self.guarded(|| s.invalidate(&loc))?;
            if s.live == 0 && !c.job.as_ref().is_some_and(|j| j.sources.contains(&loc.sid)) {
                c.obsolete(loc.sid)?;
            }
            Outcome::Retired
        } else if grant.action == Action::Cancel {
            Outcome::Fenced
        } else {
            self.fenced
                .store(true, std::sync::atomic::Ordering::Release);
            bail!("UNKNOWN: registered allocation missing, volume fenced");
        };
        c.terminal.insert(
            a,
            Terminal {
                intent: grant.intent,
                action: grant.action,
                result,
            },
        );
        self.install(c)?;
        Ok(result)
    }

    /// Only after the controller has irreversibly drained earlier writes.
    pub fn advance_floor(&self, session: Session, shard: u32, floor: u64) -> Result<()> {
        let _writer = timed!("writer_wait", self.writer.write());
        #[cfg(feature = "bench")]
        let _held = crate::benchmark::metrics::Timer::new("writer_held");
        self.check(session)?;
        let mut c = self.catalog.read().clone();
        ensure!(
            floor > 0 && floor >= c.floors.get(&shard).copied().unwrap_or(0),
            "floor regression"
        );
        c.floors.insert(shard, floor);
        self.install(c)
    }

    /// Passing this proof represents an independent, durable DeleteAck.
    pub fn forget_confirmed(&self, ack: DeleteAck) -> Result<()> {
        let _writer = timed!("writer_wait", self.writer.write());
        #[cfg(feature = "bench")]
        let _held = crate::benchmark::metrics::Timer::new("writer_held");
        let DeleteAck { grant, result } = ack;
        self.check(grant.session)?;
        let mut c = self.catalog.read().clone();
        let a = grant.allocation;
        let t = c.terminal.get(&a).context("unknown terminal result")?;
        ensure!(
            t.intent == grant.intent
                && t.action == grant.action
                && t.result == result
                && c.floors.get(&a.shard).is_some_and(|floor| a.issue < *floor),
            "ack mismatch or open write window"
        );
        c.terminal.remove(&a);
        self.install(c)
    }
}
