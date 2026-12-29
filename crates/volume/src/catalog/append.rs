//! Only a new file needs a reservation. Every append publishes after data sync.
//! The writer owns the transition from planning through installation. A
//! prepared edit contains no references into the shared in-memory catalog.
use super::{Catalog, Header, Location, Rows, Segment, alloc_key, changes, put};
use crate::{Object, State};
use anyhow::{Context, Result, ensure};
use rocksdb::WriteBatch;

enum Records<'a> {
    Reserve(u64, &'a [Object]),
    Publish {
        locs: &'a [Location],
        reserved: bool,
    },
}

pub(crate) struct AppendEdit<'a> {
    lane: usize,
    // V and a possible previous S change only on segment creation.
    header: Option<Header>,
    closed: Option<Segment>,
    target: &'a Segment,
    close_bitmap: bool,
    records: Records<'a>,
}

impl<'a> AppendEdit<'a> {
    pub fn reserve(
        c: &Catalog,
        lane: usize,
        seg: &'a Segment,
        objects: &'a [Object],
    ) -> Result<Self> {
        let mut closed = None;
        ensure!(
            seg.state == State::Creating
                && seg.id == c.next_id()?
                && !c.segments.contains_key(&seg.id),
            "invalid segment allocation"
        );
        if !seg.dedicated
            && let Some(id) = c.active[lane]
        {
            let mut old = c
                .segments
                .get(&id)
                .context("missing active segment")?
                .clone();
            // Retiring the last live slot already makes the segment obsolete.
            ensure!(
                old.state == State::Active && old.live > 0,
                "invalid active segment"
            );
            old.state = State::Closed;
            closed = Some(old);
        }
        Ok(Self {
            lane,
            header: Some(Header {
                session: c.header.session,
                high: seg.id,
            }),
            close_bitmap: closed
                .as_ref()
                .is_some_and(|s| c.anchors.get(&s.id).is_some_and(|a| a.slots != s.slots)),
            closed,
            target: seg,
            records: Records::Reserve(seg.id, objects),
        })
    }

    pub fn publish(
        c: &Catalog,
        lane: usize,
        seg: &'a Segment,
        locs: &'a [Location],
        objects: &[Object],
    ) -> Result<Self> {
        let old = c.segments.get(&seg.id).context("missing append target")?;
        let reserved = old.state == State::Creating;
        ensure!(
            (reserved || (old.state == State::Active && c.active[lane] == Some(seg.id)))
                && old.domain == seg.domain
                && old.dedicated == seg.dedicated
                && locs.len() == objects.len()
                && !locs.is_empty()
                && seg.slots as usize == old.slots as usize + locs.len()
                && seg.end > old.end,
            "invalid append transition"
        );
        for (i, (loc, obj)) in locs.iter().zip(objects).enumerate() {
            let a = obj.allocation;
            ensure!(
                loc.sid == seg.id
                    && loc.slot == old.slots + i as u32
                    && loc.content.object == *obj
                    && c.pending.get(&a).copied() == reserved.then_some((seg.id, *obj))
                    && !c.terminal.contains_key(&a)
                    && !c.index.contains_key(&a),
                "publication conflict"
            );
        }
        Ok(Self {
            lane,
            header: None,
            closed: None,
            close_bitmap: false,
            target: seg,
            records: Records::Publish { locs, reserved },
        })
    }

    pub fn log_only(&self) -> bool {
        self.target.log.is_some()
            && self.target.state == State::Active
            && matches!(
                self.records,
                Records::Publish {
                    reserved: false,
                    ..
                }
            )
    }

    pub fn batch(&self) -> Result<WriteBatch> {
        let mut puts = Rows::new();
        let mut deletes = Vec::new();
        if let Some(h) = &self.header {
            put(&mut puts, b"V".to_vec(), h)?;
        }
        if let Some(s) = &self.closed {
            super::log::put_segment(&mut puts, s, self.close_bitmap)?;
        }
        super::log::put_segment(&mut puts, self.target, true)?;
        match self.records {
            Records::Reserve(sid, objects) => {
                for obj in objects {
                    put(&mut puts, alloc_key(b'R', obj.allocation), &(sid, obj))?;
                }
            }
            Records::Publish { locs, reserved } => {
                for loc in locs {
                    let a = loc.content.object.allocation;
                    if reserved {
                        deletes.push(alloc_key(b'R', a));
                    }
                    if self.target.log.is_none() {
                        put(&mut puts, alloc_key(b'A', a), loc)?;
                    }
                }
                deletes.sort_unstable();
            }
        }
        Ok(changes(&deletes, &puts))
    }

    // No fallible checks or I/O after sync. Readers take the catalog read
    // lock and observe all of this edit at once.
    pub fn apply(&self, c: &mut Catalog) {
        if let Some(h) = &self.header {
            c.header = h.clone();
        }
        if let Some(old) = &self.closed {
            c.segments.insert(old.id, old.clone());
            c.active[self.lane] = None;
            c.anchors.remove(&old.id);
        }
        {
            let s = self.target;
            if !s.dedicated {
                c.active[self.lane] = (s.state == State::Active).then_some(s.id);
            }
            c.segments.insert(s.id, s.clone());
            if s.log.is_some() && !s.dedicated && !self.log_only() {
                // Never advance an unrelated lane's durable prefix here.
                if s.state == State::Active {
                    c.anchors.insert(s.id, s.clone());
                } else {
                    c.anchors.remove(&s.id);
                }
            }
        }
        match self.records {
            Records::Reserve(sid, objects) => {
                for &obj in objects {
                    c.pending.insert(obj.allocation, (sid, obj));
                }
            }
            Records::Publish { locs, reserved } => {
                for &loc in locs {
                    let a = loc.content.object.allocation;
                    if reserved {
                        c.pending.remove(&a);
                    }
                    c.index.insert(a, loc);
                }
            }
        }
    }

    #[cfg(test)]
    pub fn check_full_diff(&self, c: &Catalog, batch: &WriteBatch) -> Result<()> {
        let mut next = c.clone();
        self.apply(&mut next);
        let (_, full) = next.build_batch(Some(c))?;
        ensure!(
            batch.data() == full.data(),
            "incremental append differs from full catalog diff"
        );
        let mut expected: Vec<_> = next
            .segments
            .values()
            .filter(|s| s.state == State::Active)
            .map(|s| s.id)
            .collect();
        let mut active: Vec<_> = next.active.into_iter().flatten().collect();
        expected.sort_unstable();
        active.sort_unstable();
        ensure!(active == expected, "incorrect active segment cache");
        Ok(())
    }
}
