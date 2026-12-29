use super::{Content, Stats, Volume};
use open_proto::native::MAX_BODY;
use open_volume::{PreparedWrite, Session};
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::{OwnedSemaphorePermit, mpsc, oneshot};
use tonic::Status;

pub(super) enum Payload {
    Pending(Content, Vec<u8>),
    Checked(PreparedWrite),
}

impl Payload {
    fn len(&self) -> usize {
        match self {
            Self::Pending(_, bytes) => bytes.len(),
            Self::Checked(input) => input.content().object.len as usize,
        }
    }

    pub fn verify(self, session: Session) -> Result<PreparedWrite, Status> {
        match self {
            Self::Pending(content, bytes) => PreparedWrite::verify(session, content, bytes)
                .map_err(|_| Status::invalid_argument("digest mismatch")),
            Self::Checked(input) => Ok(input),
        }
    }
}

pub(super) struct Item {
    pub payload: Payload,
    pub reply: oneshot::Sender<Result<(), Status>>,
    pub _bytes: OwnedSemaphorePermit,
}

#[derive(Default)]
pub(super) struct Counters {
    requests: AtomicU64,
    batches: AtomicU64,
}
impl Counters {
    pub fn snapshot(&self) -> Stats {
        Stats {
            successful_requests: self.requests.load(Ordering::Relaxed),
            successful_batches: self.batches.load(Ordering::Relaxed),
        }
    }
}

// The channel already bounds count and resident bytes. Preserve FIFO order
// across an overflowing frame and keep ownership after client disconnect.
pub(super) fn run(v: &Volume, mut rx: mpsc::Receiver<Item>, limit: usize, stats: &Counters) {
    let mut carry = None;
    let mut batch = Vec::with_capacity(limit);
    let mut replies = Vec::with_capacity(limit);
    while let Some(first) = carry.take().or_else(|| rx.blocking_recv()) {
        // At light load, flush the ready set promptly. Once at least half
        // a frame is waiting, include arrivals during verification too.
        // Never wait for the frame to fill, even under sustained load.
        let ready = 1 + rx.len();
        let cap = if ready >= limit.div_ceil(2) {
            limit
        } else {
            ready
        };
        let mut bytes = 0;
        let mut seen = std::collections::BTreeMap::new();
        let drain = std::iter::once(first).chain(std::iter::from_fn(|| rx.try_recv().ok()));
        for item in drain.take(cap) {
            bytes += item.payload.len();
            if bytes > MAX_BODY {
                carry = Some(item);
                break;
            }
            // Only valid inputs take part in conflict resolution.
            let input = match item.payload.verify(v.session()) {
                Ok(input) => input,
                Err(e) => {
                    let _ = item.reply.send(Err(e));
                    continue;
                }
            };
            let content = input.content();
            let a = content.object.allocation;
            if cap > 1
                && (v.receipt(a).is_ok_and(|old| old.content != content)
                    || *seen.entry(a).or_insert(content) != content)
            {
                let _ = item.reply.send(Err(Status::failed_precondition(
                    "allocation identity conflict",
                )));
                continue;
            }
            batch.push(input);
            replies.push((item.reply, item._bytes));
        }
        if batch.is_empty() {
            continue;
        }
        let result = v.seal_prepared(&batch);
        let status = match result {
            Ok(receipts)
                if receipts.len() == batch.len()
                    && receipts
                        .iter()
                        .zip(&batch)
                        .all(|(a, b)| a.session == v.session() && a.content == b.content())
                    && !v.is_fenced() =>
            {
                stats
                    .requests
                    .fetch_add(batch.len() as u64, Ordering::Relaxed);
                stats.batches.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            _ if v.is_fenced() => Err(Status::unavailable("volume fenced, outcome unknown")),
            _ => Err(Status::failed_precondition(
                "seal rejected or invalid receipt",
            )),
        };
        batch.clear();
        for (reply, _bytes) in replies.drain(..) {
            let _ = reply.send(status.clone());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use open_volume::{Allocation, Object, Session, Uuid, VolumeId};
    use sha2::{Digest, Sha256};
    use tokio::sync::Semaphore;

    #[test]
    fn bounded_fifo_does_not_mix_invalid_payloads_or_lose_cancelled_callers() {
        let dir = tempfile::tempdir().unwrap();
        let v = Volume::format_log(
            dir.path(),
            Session {
                volume: VolumeId {
                    cluster: Uuid::new_v4(),
                    disk: Uuid::new_v4(),
                    generation: 1,
                },
                incarnation: 1,
                mount: 1,
            },
        )
        .unwrap();
        let budget = std::sync::Arc::new(Semaphore::new(4 * MAX_BODY));
        let (tx, rx) = mpsc::channel(8);
        let make = |id: u128, len: usize, broken: bool| {
            let mut body = vec![id as u8; len];
            let uid = Uuid::from_u128(id);
            let object = Object {
                allocation: Allocation {
                    shard: 1,
                    issue: 1,
                    id: uid,
                },
                upload: uid,
                version: uid,
                ordinal: 0,
                domain: v.session().volume.cluster,
                len: len as u32,
                sha256: Sha256::digest(&body).into(),
            };
            let content = Content::verify(object, &body).unwrap();
            if broken {
                body[0] ^= 1;
            }
            let (reply, recv) = oneshot::channel();
            tx.try_send(Item {
                payload: Payload::Pending(content, body),
                reply,
                _bytes: budget.clone().try_acquire_many_owned(len as u32).unwrap(),
            })
            .unwrap();
            (object.allocation, recv)
        };
        let (_, first) = make(1, 8, false);
        let (_, conflict) = make(1, 9, false);
        let (bad, second) = make(2, 8, true);
        let (detached, third) = make(3, 8, false);
        drop(third);
        let (_, fourth) = make(4, MAX_BODY, false);
        let (_, late_conflict) = make(1, 10, false);
        let (last, fifth) = make(5, 8, false);
        drop(tx);
        let stats = Counters::default();
        run(&v, rx, 8, &stats);
        assert_eq!(stats.snapshot().successful_batches, 3);
        assert_eq!(stats.snapshot().successful_requests, 4);
        assert_eq!(budget.available_permits(), 4 * MAX_BODY);
        first.blocking_recv().unwrap().unwrap();
        for rx in [conflict, late_conflict] {
            assert_eq!(
                rx.blocking_recv().unwrap().unwrap_err().code(),
                tonic::Code::FailedPrecondition
            );
        }
        assert_eq!(
            second.blocking_recv().unwrap().unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
        fourth.blocking_recv().unwrap().unwrap();
        fifth.blocking_recv().unwrap().unwrap();
        assert!(v.receipt(bad).is_err());
        assert_eq!(v.read(v.receipt(detached).unwrap()).unwrap(), vec![3; 8]);
        assert_eq!(v.read(v.receipt(last).unwrap()).unwrap(), vec![5; 8]);
        v.scrub().unwrap();
    }
}
