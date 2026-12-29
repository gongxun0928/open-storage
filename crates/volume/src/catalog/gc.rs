//! GC never installs an old catalog over concurrent foreground commits.
//! Only the begin edit allocates an ID. Swap owns the closed inputs and
//! their live mappings. Reap can only forget previously obsolete files.
use super::{Catalog, Header, Job, Rows, Segment, alloc_key, changes, put, seg_key};
use anyhow::{Result, ensure};
use rocksdb::WriteBatch;

pub(crate) enum GcEdit<'a> {
    Begin(&'a Job, &'a Segment, Header),
    Swap(&'a Job, &'a Catalog),
    Reap(&'a [u64]),
}

impl GcEdit<'_> {
    pub fn batch(&self) -> Result<WriteBatch> {
        let mut puts = Rows::new();
        let mut deletes = Vec::new();
        match *self {
            Self::Begin(job, s, ref header) => {
                put(&mut puts, b"V".to_vec(), header)?;
                put(&mut puts, seg_key(b'G', job.target), job)?;
                super::log::put_segment(&mut puts, s, true)?;
            }
            Self::Swap(job, view) => {
                deletes.push(seg_key(b'G', job.target));
                for (&a, l) in &view.index {
                    ensure!(l.sid == job.target, "non-target GC mapping");
                    if view.log.is_none() {
                        put(&mut puts, alloc_key(b'A', a), l)?;
                    }
                }
                for (&id, s) in &view.segments {
                    super::log::put_segment(&mut puts, s, id == job.target)?;
                }
                for &id in &view.queue {
                    put(&mut puts, seg_key(b'Q', id), &id)?;
                }
            }
            Self::Reap(ids) => {
                for &tag in b"BQS" {
                    deletes.extend(ids.iter().map(|&id| seg_key(tag, id)));
                }
            }
        }
        Ok(changes(&deletes, &puts))
    }

    pub fn apply(&self, c: &mut Catalog) {
        match *self {
            Self::Begin(job, s, ref header) => {
                c.header = header.clone();
                c.job = Some(job.clone());
                c.segments.insert(s.id, s.clone());
            }
            Self::Swap(_, view) => {
                c.job = None;
                for (&a, &l) in &view.index {
                    c.index.insert(a, l);
                }
                for (&id, s) in &view.segments {
                    c.segments.insert(id, s.clone());
                }
                c.queue.extend(&view.queue);
            }
            Self::Reap(ids) => {
                for id in ids {
                    c.queue.remove(id);
                    c.segments.remove(id);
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
            "GC edit differs from full catalog diff"
        );
        Ok(())
    }
}
