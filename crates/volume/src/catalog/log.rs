//! v3 control projection. No allocation positions live in RocksDB.
use super::*;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct Creation {
    pub nonce: Uuid,
    pub incarnation: u64,
    pub mount: u64,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct LogSegment {
    pub creation: Creation,
    pub frames: u64,
    pub tail: Option<TornTail>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct Control {
    pub last: ReclaimToken,
    pub deleting: Option<Deletion>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct Deletion {
    pub token: ReclaimToken,
    pub ids: Vec<u64>,
}

pub(super) fn put_segment(r: &mut Rows, s: &Segment, bitmap: bool) -> Result<()> {
    let key = seg_key(b'S', s.id);
    if let Some(meta) = s.log {
        // Bind the exact bitmap to S as well as checking the individual B row.
        let hash: Hash = Sha256::digest(&s.dead).into();
        put(r, key, &(s, meta, hash))?;
    } else {
        put(r, key, s)?;
    }
    if bitmap {
        put(r, seg_key(b'B', s.id), &(s.slots, &s.dead))?;
    }
    Ok(())
}

pub(super) fn decode_segment(k: &[u8], v: &[u8], log: bool) -> Result<Segment> {
    if !log {
        return decode(k, v);
    }
    // Catalog::load_iter re-encodes the entire projection after loading B.
    let (mut s, meta, _): (Segment, LogSegment, Hash) = decode(k, v)?;
    ensure!(
        !meta.creation.nonce.is_nil() && meta.frames <= s.slots as u64,
        "bad log descriptor"
    );
    s.log = Some(meta);
    Ok(s)
}

impl Catalog {
    pub fn checkpoint_active(&mut self) {
        if self.log.is_some() {
            self.anchors = self
                .active
                .iter()
                .flatten()
                .map(|&sid| (sid, self.segments[&sid].clone()))
                .collect();
        }
    }

    // For live maintenance the immutable prefix can be longer than the DB
    // anchor. Verify its actual bytes against the RAM snapshot separately.
    pub fn matches_control(&self, stored: &Catalog) -> Result<bool> {
        Ok(if self.log.is_some() {
            self.rows()? == stored.rows()?
        } else {
            self == stored
        })
    }

    pub fn deletion(&self, ids: &[u64]) -> Result<Deletion> {
        let last = self.log.as_ref().context("not a log volume")?.last;
        ensure!(
            !ids.is_empty() && ids.len() <= 1024 && ids.windows(2).all(|w| w[0] < w[1]),
            "invalid reclaim batch"
        );
        let sequence = last
            .sequence
            .checked_add(1)
            .context("deletion sequence exhausted")?;
        let mut h = Sha256::new()
            .chain_update(b"OVREAP03")
            .chain_update(codec().serialize(&(self.header.session.volume, last, sequence))?);
        for id in ids {
            let s = self
                .segments
                .get(id)
                .context("missing reclaim descriptor")?;
            ensure!(
                s.state == State::Obsolete && self.queue.contains(id),
                "invalid queued source"
            );
            h.update(codec().serialize(&(s, s.log.context("missing creation")?, &s.dead))?);
        }
        Ok(Deletion {
            token: ReclaimToken {
                sequence,
                digest: h.finalize().into(),
            },
            ids: ids.to_vec(),
        })
    }
}

impl Control {
    pub fn batch(&self, done: &[u64]) -> Result<WriteBatch> {
        let mut puts = Rows::new();
        put(&mut puts, b"L3".to_vec(), self)?;
        let mut deletes = Vec::new();
        for &tag in b"BQS" {
            deletes.extend(done.iter().map(|id| seg_key(tag, *id)));
        }
        Ok(changes(&deletes, &puts))
    }
}
