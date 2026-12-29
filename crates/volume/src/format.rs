//! OVSEG002. Fixed offsets are intentionally independent of the KV codec.
pub(crate) mod log;
use std::collections::BTreeSet;
use std::fs::File;
use std::io::{IoSliceMut, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;

use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::catalog::{Location, Segment};
use crate::types::*;

pub(crate) const PAGE: usize = 4096;
const GROUP: usize = 64;
const HEADER: usize = 128;
pub(crate) const MAX_BATCH: usize = 512;
pub(crate) const BATCH_BYTES: usize = 2 * 1024 * 1024;

fn field<const N: usize>(b: &[u8], i: usize) -> [u8; N] {
    // Called only on fixed-length headers checked before decoding.
    b[i..i + N].try_into().expect("fixed field")
}

fn word(b: &[u8], i: usize) -> u32 {
    u32::from_le_bytes(field(b, i))
}

fn finish_page(mut pg: [u8; PAGE]) -> [u8; PAGE] {
    let hash = Sha256::digest(&pg[..PAGE - 32]);
    pg[PAGE - 32..].copy_from_slice(&hash);
    pg
}

pub(crate) fn label(id: VolumeId, log: bool) -> [u8; PAGE] {
    let mut pg = [0; PAGE];
    pg[..8].copy_from_slice(b"OVVOL002");
    pg[8..10].copy_from_slice(&2u16.to_le_bytes());
    pg[10..12].copy_from_slice(&(PAGE as u16).to_le_bytes());
    pg[12..28].copy_from_slice(id.cluster.as_bytes());
    pg[28..44].copy_from_slice(id.disk.as_bytes());
    pg[44..52].copy_from_slice(&id.generation.to_le_bytes());
    if log {
        pg[..8].copy_from_slice(b"OVVOL003");
        pg[8..10].copy_from_slice(&3u16.to_le_bytes());
    }
    finish_page(pg)
}

// Only these immutable fields participate in a segment page. In particular,
// a read need not copy the death bitmap out of the catalog.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct PageKey {
    pub id: u64,
    domain: Uuid,
    dedicated: bool,
    hash: Hash,
    pub creation: Option<crate::catalog::log::Creation>,
}

impl From<&Segment> for PageKey {
    fn from(s: &Segment) -> Self {
        Self {
            id: s.id,
            domain: s.domain,
            dedicated: s.dedicated,
            hash: s.page_hash,
            creation: s.log.map(|m| m.creation),
        }
    }
}

fn segment_page_body(id: VolumeId, s: PageKey) -> [u8; PAGE] {
    let mut pg = [0; PAGE];
    pg[..8].copy_from_slice(b"OVSEG002");
    pg[8..10].copy_from_slice(&2u16.to_le_bytes());
    pg[10..12].copy_from_slice(&(PAGE as u16).to_le_bytes());
    pg[12..28].copy_from_slice(id.disk.as_bytes());
    pg[28..36].copy_from_slice(&id.generation.to_le_bytes());
    pg[36..44].copy_from_slice(&s.id.to_le_bytes());
    pg[44..48].copy_from_slice(&(1 + u32::from(s.dedicated)).to_le_bytes());
    pg[48..64].copy_from_slice(s.domain.as_bytes());
    if let Some(c) = s.creation {
        pg[..8].copy_from_slice(b"OVSEG003");
        pg[8..10].copy_from_slice(&3u16.to_le_bytes());
        pg[64..80].copy_from_slice(id.cluster.as_bytes());
        pg[80..96].copy_from_slice(c.nonce.as_bytes());
        pg[96..104].copy_from_slice(&c.incarnation.to_le_bytes());
        pg[104..112].copy_from_slice(&c.mount.to_le_bytes());
    }
    pg
}

pub(crate) fn page_hash(id: VolumeId, s: &Segment) -> Hash {
    let pg = segment_page_body(id, s.into());
    Sha256::digest(&pg[..PAGE - 32]).into()
}

pub(crate) fn page(id: VolumeId, s: PageKey) -> [u8; PAGE] {
    let mut pg = segment_page_body(id, s);
    pg[PAGE - 32..].copy_from_slice(&s.hash);
    pg
}

pub(crate) fn new_segment(
    id: VolumeId,
    sid: u64,
    domain: Uuid,
    dedicated: bool,
    state: State,
) -> Segment {
    let mut s = Segment {
        id: sid,
        domain,
        dedicated,
        state,
        end: PAGE as u64,
        slots: 0,
        live: 0,
        live_bytes: 0,
        chain: [0; 32],
        page_hash: [0; 32],
        log: None,
        dead: vec![0; MAX_SLOTS / 8],
    };
    s.page_hash = page_hash(id, &s);
    s.chain = s.page_hash;
    s
}

pub(crate) fn record_size(n: u32) -> u32 {
    (n + HEADER as u32).next_multiple_of(8)
}

pub(crate) fn frame_len(objects: &[Object]) -> usize {
    (GROUP
        + objects
            .iter()
            .map(|o| record_size(o.len) as usize)
            .sum::<usize>())
    .next_multiple_of(PAGE)
}

fn record(o: Object) -> [u8; HEADER] {
    record_for(o, false)
}

fn record_for(o: Object, log: bool) -> [u8; HEADER] {
    let mut h = [0; HEADER];
    h[..4].copy_from_slice(if log { b"OVR3" } else { b"OVR2" });
    h[4..6].copy_from_slice(&(if log { 3u16 } else { 2u16 }).to_le_bytes());
    h[8..24].copy_from_slice(o.allocation.id.as_bytes());
    h[24..40].copy_from_slice(o.version.as_bytes());
    h[40..56].copy_from_slice(o.upload.as_bytes());
    h[56..64].copy_from_slice(&o.ordinal.to_le_bytes());
    h[64..68].copy_from_slice(&o.len.to_le_bytes());
    h[68..72].copy_from_slice(&record_size(o.len).to_le_bytes());
    h[72..104].copy_from_slice(&o.sha256);
    h[104..112].copy_from_slice(&o.allocation.issue.to_le_bytes());
    h[112..116].copy_from_slice(&o.allocation.shard.to_le_bytes());
    let crc = crc32fast::hash(&h[..124]);
    h[124..].copy_from_slice(&crc.to_le_bytes());
    h
}

fn parse(h: &[u8], domain: Uuid, log: bool) -> Result<Object> {
    let obj = Object {
        allocation: Allocation {
            id: Uuid::from_bytes(field(h, 8)),
            shard: word(h, 112),
            issue: u64::from_le_bytes(field(h, 104)),
        },
        version: Uuid::from_bytes(field(h, 24)),
        upload: Uuid::from_bytes(field(h, 40)),
        ordinal: u64::from_le_bytes(field(h, 56)),
        len: word(h, 64),
        sha256: field(h, 72),
        domain,
    };
    obj.check()?;
    ensure!(
        record_for(obj, log) == h,
        "invalid record header, size or CRC"
    );
    Ok(obj)
}

fn group(s: &Segment, objects: &[Object]) -> [u8; GROUP] {
    let mut h = [0; GROUP];
    h[..4].copy_from_slice(b"OVG2");
    h[4..6].copy_from_slice(&2u16.to_le_bytes());
    h[8..16].copy_from_slice(&s.id.to_le_bytes());
    h[16..20].copy_from_slice(&s.slots.to_le_bytes());
    h[20..24].copy_from_slice(&(objects.len() as u32).to_le_bytes());
    h[24..28].copy_from_slice(&(frame_len(objects) as u32).to_le_bytes());
    let used = GROUP as u32 + objects.iter().map(|o| record_size(o.len)).sum::<u32>();
    h[28..32].copy_from_slice(&used.to_le_bytes());
    let mut chain = Sha256::new().chain_update(s.chain).chain_update(&h[..32]);
    for &o in objects {
        chain.update(record(o));
    }
    h[32..].copy_from_slice(&chain.finalize());
    h
}

/// The caller has already durably reserved the segment. The seal is not
/// published until this whole frame, the file, and its directory are synced.
pub(crate) fn append(
    file: &mut File,
    s: &mut Segment,
    objects: &[Object],
    mut body: impl FnMut(usize, &mut File) -> Result<Content>,
) -> Result<Vec<Location>> {
    ensure!(
        !objects.is_empty()
            && objects.len() <= MAX_BATCH
            && s.slots as usize + objects.len() <= MAX_SLOTS,
        "invalid group count"
    );
    if s.log.is_some() {
        return log::append(file, s, objects, None, body);
    }
    let header = group(s, objects);
    let size = word(&header, 24);
    ensure!(
        s.end + size as u64 <= MAX_SEGMENT && file.metadata()?.len() == s.end,
        "segment full or dirty tail"
    );
    file.seek(SeekFrom::Start(s.end))?;
    write_segment!(Group, file, &header);
    let mut offset = s.end + GROUP as u64;
    let mut locs = Vec::new();
    for (i, &o) in objects.iter().enumerate() {
        ensure!(
            o.domain == s.domain && (o.len as usize >= BLOCK) == s.dedicated,
            "wrong segment class"
        );
        let n = record_size(o.len);
        write_segment!(Record, file, &record(o));
        let content = body(i, file)?;
        ensure!(content.object == o, "wrong input");
        file.write_all(&[0; 8][..n as usize - HEADER - o.len as usize])?;
        locs.push(Location {
            sid: s.id,
            slot: s.slots,
            offset,
            size: n,
            content,
        });
        s.slots += 1;
        s.live += 1;
        s.live_bytes += n as u64;
        offset += n as u64;
    }
    file.write_all(&[0; PAGE][..(size - word(&header, 28)) as usize])?;
    s.end += size as u64;
    s.chain = field(&header, 32);
    Ok(locs)
}

pub(crate) fn verify_page(file: &File, id: VolumeId, s: &Segment) -> Result<()> {
    check_page(file, &page(id, s.into()))
}

pub(crate) fn check_page(file: &File, expected: &[u8; PAGE]) -> Result<()> {
    let mut h = [0; PAGE];
    file.read_exact_at(&mut h, 0)?;
    ensure!(&h == expected, "wrong segment identity or header checksum");
    Ok(())
}

/// Reads at most one bounded frame at a time, including on malformed input.
pub(crate) fn scan(
    file: &File,
    id: VolumeId,
    s: &Segment,
    mut visit: impl FnMut(&[(Location, &[u8])]) -> Result<()>,
) -> Result<()> {
    if s.log.is_some() {
        return log::scan(file, id, s, visit);
    }
    verify_page(file, id, s)?;
    ensure!(
        (PAGE as u64..=MAX_SEGMENT).contains(&s.end)
            && file.metadata()?.len() >= s.end
            && s.slots > 0
            && s.slots as usize <= MAX_SLOTS
            && (!s.dedicated || s.slots == 1),
        "invalid committed prefix"
    );
    observe!("scan_bytes", s.end - PAGE as u64);
    observe!("scans", 1);
    let mut cursor = new_segment(id, s.id, s.domain, s.dedicated, s.state);
    let mut seen = BTreeSet::new();
    while cursor.end < s.end {
        let mut gh = [0; GROUP];
        file.read_exact_at(&mut gh, cursor.end)?;
        let count = word(&gh, 20) as usize;
        let size = word(&gh, 24) as usize;
        let used = word(&gh, 28) as usize;
        let limit = if s.dedicated {
            MAX_EXTENT + PAGE
        } else {
            BLOCK + PAGE
        };
        ensure!(
            (1..=MAX_BATCH).contains(&count)
                && count + cursor.slots as usize <= s.slots as usize
                && (GROUP..=limit).contains(&used)
                && size == used.next_multiple_of(PAGE)
                && cursor.end + size as u64 <= s.end,
            "invalid group bounds"
        );
        let mut data = vec![0u8; size - GROUP];
        file.read_exact_at(&mut data, cursor.end + GROUP as u64)?;
        let mut live = Vec::new();
        let mut objects = Vec::new();
        let mut start = 0;
        for i in 0..count {
            let h = data
                .get(start..start + HEADER)
                .context("truncated record")?;
            let obj = parse(h, s.domain, false)?;
            ensure!(
                seen.insert(obj.allocation) && (obj.len as usize >= BLOCK) == s.dedicated,
                "duplicate or misplaced record"
            );
            let n = record_size(obj.len) as usize;
            let begin = start + HEADER;
            let end = begin + obj.len as usize;
            ensure!(
                start + n <= used - GROUP && data[end..start + n].iter().all(|&b| b == 0),
                "invalid record bounds or padding"
            );
            let slot = cursor.slots + i as u32;
            if !s.dead(slot) {
                let payload = &data[begin..end];
                let loc = Location {
                    sid: s.id,
                    slot,
                    offset: cursor.end + (GROUP + start) as u64,
                    size: n as u32,
                    content: Content::verify(obj, payload)?,
                };
                live.push((loc, payload));
                cursor.live += 1;
                cursor.live_bytes += n as u64;
            }
            objects.push(obj);
            start += n;
        }
        ensure!(
            start == used - GROUP
                && data[start..].iter().all(|&b| b == 0)
                && gh == group(&cursor, &objects),
            "bad group chain or padding"
        );
        visit(&live)?;
        cursor.slots += count as u32;
        cursor.chain = field(&gh, 32);
        cursor.end += size as u64;
    }
    ensure!(
        cursor.slots == s.slots
            && cursor.chain == s.chain
            && cursor.live == s.live
            && cursor.live_bytes == s.live_bytes,
        "segment totals or chain mismatch"
    );
    Ok(())
}

pub(crate) fn read(file: &File, loc: Location, log: bool) -> Result<Vec<u8>> {
    let obj = loc.content.object;
    let mut h = [0; HEADER];
    let mut data = vec![0; obj.len as usize];
    // Use trusted catalog bounds and scatter directly into the return buffer.
    // A short read can stop inside either slice. Preserve read_exact_at semantics.
    timed!("read_record", {
        let mut offset = loc.offset;
        let mut slices = &mut [IoSliceMut::new(&mut h), IoSliceMut::new(&mut data)][..];
        while !slices.is_empty() {
            let n = rustix::io::retry_on_intr(|| rustix::io::preadv(file, slices, offset))?;
            ensure!(n != 0, "truncated record");
            IoSliceMut::advance_slices(&mut slices, n);
            offset += n as u64;
        }
    });
    ensure!(h == record_for(obj, log), "record identity mismatch");
    ensure!(
        timed!("verify_body", Content::verify(obj, &data))? == loc.content,
        "content proof mismatch"
    );
    Ok(data)
}

pub(crate) fn stream(mut input: impl Read, file: &mut File, obj: Object) -> Result<Content> {
    let mut verifier = Verifier::new(obj.len);
    let mut buf = vec![0; BLOCK];
    let mut len = obj.len as usize;
    while len > 0 {
        let chunk = &mut buf[..len.min(BLOCK)];
        input.read_exact(chunk)?;
        verifier.push(chunk)?;
        write_segment!(Payload, file, chunk);
        len -= chunk.len();
    }
    ensure!(input.read(&mut [0])? == 0, "input longer than ticket");
    verifier.finish(obj)
}
