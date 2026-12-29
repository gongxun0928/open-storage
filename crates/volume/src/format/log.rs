//! OVSEG003. The chain binds each record's identity, length and expected
//! digest. Reading the physical payload is still required to verify it.
use super::*;
use crate::catalog::log::{Creation, LogSegment};
use std::io::IoSlice;

const FOOTER: usize = 64;

pub(crate) fn segment(
    session: Session,
    id: u64,
    domain: Uuid,
    dedicated: bool,
    state: State,
) -> Segment {
    let mut s = new_segment(session.volume, id, domain, dedicated, state);
    s.log = Some(LogSegment {
        creation: Creation {
            nonce: Uuid::new_v4(),
            incarnation: session.incarnation,
            mount: session.mount,
        },
        frames: 0,
        tail: None,
    });
    s.page_hash = page_hash(session.volume, &s);
    s.chain = s.page_hash;
    s
}

pub(crate) fn size(objects: &[Object]) -> usize {
    frame_size(objects.iter().map(|o| o.len))
}

pub(crate) fn batch_size(batch: &[(Content, &[u8])]) -> usize {
    frame_size(batch.iter().map(|(c, _)| c.object.len))
}

fn frame_size(lengths: impl Iterator<Item = u32>) -> usize {
    (GROUP + lengths.map(|len| record_size(len) as usize).sum::<usize>() + FOOTER)
        .next_multiple_of(PAGE)
}

fn header(s: &Segment, count: u32, used: u32) -> [u8; GROUP] {
    let mut h = [0; GROUP];
    h[..4].copy_from_slice(b"OVG3");
    h[4..6].copy_from_slice(&3u16.to_le_bytes());
    h[8..12].copy_from_slice(&s.slots.to_le_bytes());
    h[12..16].copy_from_slice(&count.to_le_bytes());
    h[16..20].copy_from_slice(&used.to_le_bytes());
    h[20..24].copy_from_slice(
        &(used + FOOTER as u32)
            .next_multiple_of(PAGE as u32)
            .to_le_bytes(),
    );
    h[24..32].copy_from_slice(&s.log.unwrap().frames.to_le_bytes());
    h[32..].copy_from_slice(&s.chain);
    h
}

fn chain(s: &Segment, h: &[u8; GROUP]) -> Sha256 {
    Sha256::new()
        .chain_update(b"OVFRAME3")
        .chain_update(s.page_hash)
        .chain_update(s.end.to_le_bytes())
        .chain_update(h)
}

fn footer(s: &Segment, h: &[u8; GROUP], mut hash: Sha256) -> [u8; FOOTER] {
    let mut tail = [0; FOOTER];
    tail[..8].copy_from_slice(b"OVEND003");
    tail[8..16].copy_from_slice(&h[24..32]);
    tail[16..24].copy_from_slice(&(s.end + word(h, 20) as u64).to_le_bytes());
    tail[24..28].copy_from_slice(&h[16..20]);
    tail[28..32].copy_from_slice(&h[12..16]);
    hash.update(&tail[..32]);
    tail[32..].copy_from_slice(&hash.finalize());
    tail
}

fn advance(s: &mut Segment, count: u32, size: usize, tail: &[u8]) {
    s.slots += count;
    s.end += size as u64;
    s.chain = field(tail, 32);
    s.log.as_mut().unwrap().frames += 1;
}

// Write the original v3 wire format without copying payloads or seeking
// the shared descriptor. A maximum batch may require more than IOV_MAX.
fn write_frame(file: &mut File, mut offset: u64, mut slices: &mut [IoSlice<'_>]) -> Result<()> {
    #[cfg(test)]
    {
        // The fault injector can persist the first half of the exact frame.
        let frame = slices
            .iter()
            .flat_map(|s| s.iter().copied())
            .collect::<Vec<_>>();
        file.seek(SeekFrom::Start(offset))?;
        crate::fault::hit(crate::fault::Point::LogFrame, Some((file, &frame)))?;
    }
    while !slices.is_empty() {
        let part = &slices[..slices.len().min(1024)];
        match rustix::io::pwritev(&*file, part, offset) {
            Ok(0) => anyhow::bail!("short log frame write"),
            Ok(n) => {
                offset += n as u64;
                IoSlice::advance_slices(&mut slices, n);
            }
            Err(rustix::io::Errno::INTR) => continue,
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

// GC and dedicated extents stream through the supplied body callback.
pub(crate) fn append(
    file: &mut File,
    s: &mut Segment,
    objects: &[Object],
    ready: Option<&[(Content, &[u8])]>,
    mut body: impl FnMut(usize, &mut File) -> Result<Content>,
) -> Result<Vec<Location>> {
    let count = objects.len();
    let len = size(objects);
    ensure!(
        (1..=MAX_BATCH).contains(&count)
            && s.slots as usize + count <= MAX_SLOTS
            && s.end + len as u64 <= MAX_SEGMENT
            && s.log.is_some_and(|m| m.tail.is_none())
            && file.metadata()?.len() == s.end,
        "invalid log capacity or append boundary"
    );
    let used = GROUP as u32 + objects.iter().map(|o| record_size(o.len)).sum::<u32>();
    let h = header(s, count as u32, used);
    let mut hash = chain(s, &h);
    let mut headers = Vec::new();
    if let Some(batch) = ready {
        ensure!(batch.len() == count && !s.dedicated, "invalid log batch");
        headers.reserve_exact(count);
    } else {
        file.seek(SeekFrom::Start(s.end))?;
        write_segment!(Group, file, &h);
    }
    let mut locs = Vec::with_capacity(count);
    let mut offset = s.end + GROUP as u64;
    for (i, &o) in objects.iter().enumerate() {
        ensure!(
            o.domain == s.domain && (o.len as usize >= BLOCK) == s.dedicated,
            "wrong log class"
        );
        let record = record_for(o, true);
        hash.update(record);
        let size = record_size(o.len);
        let pad = size as usize - HEADER - o.len as usize;
        let content = if let Some(batch) = ready {
            let (proof, bytes) = batch[i];
            ensure!(bytes.len() == o.len as usize, "wrong record length");
            headers.push((record, pad));
            proof
        } else {
            write_segment!(Record, file, &record);
            let proof = body(i, file)?;
            file.write_all(&[0; 8][..pad])?;
            proof
        };
        ensure!(content.object == o, "unexpected log input");
        locs.push(Location {
            sid: s.id,
            slot: s.slots + i as u32,
            offset,
            size,
            content,
        });
        offset += size as u64;
    }
    let tail = footer(s, &h, hash);
    if let Some(batch) = ready {
        let mut parts = Vec::with_capacity(3 * count + 3);
        parts.push(IoSlice::new(&h));
        for ((record, pad), (_, bytes)) in headers.iter().zip(batch) {
            parts.push(IoSlice::new(record));
            parts.push(IoSlice::new(bytes));
            if *pad > 0 {
                parts.push(IoSlice::new(&[0; 8][..*pad]));
            }
        }
        let padding = len - FOOTER - used as usize;
        if padding > 0 {
            parts.push(IoSlice::new(&[0; PAGE][..padding]));
        }
        parts.push(IoSlice::new(&tail));
        write_frame(file, s.end, &mut parts)?;
    } else {
        file.write_all(&[0; PAGE][..len - FOOTER - used as usize])?;
        write_segment!(LogFooter, file, &tail);
    }
    s.live += count as u32;
    s.live_bytes += used as u64 - GROUP as u64;
    advance(s, count as u32, len, &tail);
    Ok(locs)
}

fn fragment(file: &File, s: &Segment, limit: u64) -> Result<TornTail> {
    let length = limit.checked_sub(s.end).context("invalid tail offset")?;
    ensure!(
        (1..=(BLOCK + PAGE) as u64).contains(&length),
        "invalid tail length"
    );
    let mut buf = vec![0; length as usize];
    file.read_exact_at(&mut buf, s.end)?;
    ensure!(
        !buf.chunks(PAGE).skip(1).any(|p| p.starts_with(b"OVG3")),
        "later frame after torn prefix"
    );
    Ok(TornTail {
        sid: s.id,
        offset: s.end,
        length,
        digest: Sha256::digest(buf).into(),
    })
}

/// Rebuild a physical prefix and check its mandatory anchor before trusting
/// anything past it. Only the offline caller may discover a short final frame.
pub(crate) fn decode(
    file: &File,
    id: VolumeId,
    anchor: &Segment,
    discover: bool,
    mut visit: impl FnMut(&[(Location, &[u8])]) -> Result<()>,
) -> Result<Segment> {
    verify_page(file, id, anchor)?;
    let meta = anchor.log.context("missing log descriptor")?;
    let physical = file.metadata()?.len();
    let limit = if discover { physical } else { anchor.end };
    ensure!(
        anchor.slots > 0
            && anchor.slots as usize <= MAX_SLOTS
            && anchor.end > PAGE as u64
            && anchor.end <= limit
            && limit <= MAX_SEGMENT
            && physical >= limit
            && (!discover || (anchor.state == State::Active && meta.tail.is_none()))
            && (anchor.slots..MAX_SLOTS as u32).all(|i| !anchor.dead(i)),
        "invalid log anchor or dead bitmap"
    );
    if let Some(t) = meta.tail {
        ensure!(
            t == fragment(file, anchor, physical)?,
            "torn tail evidence changed"
        );
    } else if anchor.state != State::Active {
        ensure!(physical == limit, "closed log length mismatch");
    }
    let mut cursor = anchor.clone();
    cursor.slots = 0;
    cursor.live = 0;
    cursor.live_bytes = 0;
    cursor.chain = anchor.page_hash;
    cursor.end = PAGE as u64;
    cursor.log.as_mut().unwrap().frames = 0;
    let mut seen = BTreeSet::new();
    let mut matched = false;
    observe!("scans", 1);
    observe!("scan_bytes", limit - PAGE as u64);
    loop {
        if cursor.end == anchor.end {
            ensure!(
                cursor == *anchor,
                "anchor root, frame count or live totals mismatch"
            );
            matched = true;
        }
        if cursor.end == limit {
            break;
        }
        let left = limit - cursor.end;
        let mut h = [0; GROUP];
        let mut size = 0;
        let mut count = 0;
        let mut used = 0;
        if left >= GROUP as u64 {
            file.read_exact_at(&mut h, cursor.end)?;
            count = word(&h, 12);
            used = word(&h, 16) as usize;
            size = word(&h, 20) as usize;
            let max = if anchor.dedicated {
                MAX_EXTENT + PAGE
            } else {
                BLOCK + PAGE
            };
            ensure!(
                (1..=MAX_BATCH as u32).contains(&count)
                    && cursor.slots + count <= MAX_SLOTS as u32
                    && (GROUP + HEADER..=max - FOOTER).contains(&used)
                    && h == header(&cursor, count, used as u32)
                    && size <= max
                    && cursor.end + size as u64 <= MAX_SEGMENT,
                "invalid log frame header or chain"
            );
        }
        if size == 0 || size as u64 > left {
            ensure!(discover && matched, "torn anchored frame");
            cursor.log.as_mut().unwrap().tail = Some(fragment(file, &cursor, limit)?);
            break;
        }
        let mut data = vec![0; size - GROUP];
        file.read_exact_at(&mut data, cursor.end + GROUP as u64)?;
        let mut hash = chain(&cursor, &h);
        let mut live = Vec::new();
        let mut start = 0;
        let mut bytes = 0;
        for i in 0..count {
            let rec = data
                .get(start..start + HEADER)
                .context("truncated log record")?;
            let o = parse(rec, cursor.domain, true)?;
            hash.update(rec);
            let n = record_size(o.len) as usize;
            let end = start + HEADER + o.len as usize;
            bytes += o.len as usize;
            ensure!(
                seen.insert(o.allocation)
                    && (o.len as usize >= BLOCK) == cursor.dedicated
                    && (count == 1 || bytes <= BATCH_BYTES)
                    && start + n <= used - GROUP
                    && data[end..start + n].iter().all(|&b| b == 0),
                "invalid log record, size or padding"
            );
            let slot = cursor.slots + i;
            if !cursor.dead(slot) {
                let payload = &data[start + HEADER..end];
                let content = Content::verify(o, payload)?;
                live.push((
                    Location {
                        sid: cursor.id,
                        slot,
                        offset: cursor.end + (GROUP + start) as u64,
                        size: n as u32,
                        content,
                    },
                    payload,
                ));
            }
            start += n;
        }
        let tail = footer(&cursor, &h, hash);
        ensure!(
            start == used - GROUP
                && data[start..size - GROUP - FOOTER].iter().all(|&b| b == 0)
                && data[size - GROUP - FOOTER..] == tail,
            "invalid log footer, padding or root"
        );
        visit(&live)?;
        cursor.live += live.len() as u32;
        cursor.live_bytes += live.iter().map(|(l, _)| l.size as u64).sum::<u64>();
        advance(&mut cursor, count, size, &tail);
    }
    ensure!(
        matched && (!cursor.dedicated || cursor.slots == 1),
        "log skipped anchor"
    );
    Ok(cursor)
}

pub(super) fn scan(
    file: &File,
    id: VolumeId,
    s: &Segment,
    visit: impl FnMut(&[(Location, &[u8])]) -> Result<()>,
) -> Result<()> {
    decode(file, id, s, false, visit).map(|_| ())
}
