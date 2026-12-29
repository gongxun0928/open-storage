//! A batch shares a Raft log entry. Each operation observes all earlier
//! successes in that entry; conflicts have no effects and have their own reply.
use super::*;
use crate::service::internal;
use crate::{service::Service, tree::Command};
use futures::{StreamExt, stream::FuturesOrdered};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
};
use tonic::{Response, Status};

struct Staged<'a> {
    db: &'a dyn ReadView,
    writes: &'a Records,
    keys: &'a [Vec<u8>],
    values: &'a [Option<Vec<u8>>],
}
impl ReadView for Staged<'_> {
    fn get(&self, k: &[u8]) -> io::Result<Option<Vec<u8>>> {
        match self.writes.get(k) {
            Some(v) => Ok(Some(v.clone())),
            None => match self.keys.iter().position(|key| key == k) {
                Some(i) => Ok(self.values[i].clone()),
                None => self.db.get(k),
            },
        }
    }
    fn scan(&self, _: &[u8], _: &[u8], _: usize) -> io::Result<Records> {
        Err(io::Error::other("range scan in a point-operation batch"))
    }
}

pub(crate) const LIMIT: usize = 32;
pub(crate) fn apply_batch(
    db: &dyn ReadView,
    writes: &mut Records,
    ops: Vec<Mutation>,
) -> io::Result<Outcome> {
    if ops.is_empty()
        || ops.len() > LIMIT
        || !ops
            .iter()
            .all(|op| matches!(op, Mutation::Begin(_) | Mutation::Receipt { .. }))
    {
        return reject("invalid native batch");
    }
    // Gate and volume rows are immutable for the duration of this entry.
    // Keep per-request errors identical to individual replay, even while frozen.
    let mount = gate(db)?;
    let session = match mount {
        Some(ref m) if m.online => super::session(m)?,
        other => {
            let message = if other.is_none() {
                "disk not registered"
            } else {
                "volume reconciling"
            };
            return Ok(Ok(Reply::NativeBatch(vec![Err(message.into()); ops.len()])));
        }
    };
    // Staged writes always take precedence, including HEAD changes, CAS
    // failures that consume a slot and retries of the same allocation.
    // One positional pair per valid operation. An overwrite may also
    // need the previous version's OPS row, which falls back to get().
    fn point(op: &Mutation) -> Option<&Put> {
        match op {
            Mutation::Begin(p) => Some(p),
            Mutation::Receipt { plan, .. } => plan.record.as_ref().and_then(|r| r.put.as_ref()),
            _ => None,
        }
        .filter(|p| valid_put(p))
    }
    let mut keys = Vec::with_capacity(2 * ops.len());
    let mut ranges = Vec::with_capacity(ops.len());
    for op in &ops {
        let start = keys.len();
        if ops.len() >= 4
            && let Some(p) = point(op)
        {
            keys.push([OPS, &p.request_id].concat());
            keys.push([HEAD, p.key.as_bytes()].concat());
        }
        ranges.push(start..keys.len());
    }
    let values = if keys.is_empty() {
        Vec::new()
    } else {
        db.multi_get(&keys)?
    };
    if values.len() != keys.len() {
        return Err(io::Error::other("incomplete point lookup"));
    }
    let mut replies = Vec::with_capacity(ops.len());
    for (op, range) in ops.into_iter().zip(ranges) {
        let mut changes = Records::new();
        match super::apply_online(
            &Staged {
                db,
                writes,
                keys: &keys[range.clone()],
                values: &values[range],
            },
            &mut changes,
            session.clone(),
            op,
        )? {
            Ok(Reply::Native(answer)) => {
                let Answer::Operation(plan) = *answer else {
                    return Err(io::Error::other("invalid batch reply"));
                };
                writes.extend(changes);
                replies.push(Ok(plan));
            }
            Err(e) => replies.push(Err(e)),
            _ => return Err(io::Error::other("non-object reply")),
        }
    }
    Ok(Ok(Reply::NativeBatch(replies)))
}

type Item = (Mutation, oneshot::Sender<Result<Plan, Status>>);
pub(super) struct Queue(mpsc::Sender<Item>);

impl Queue {
    pub(super) async fn submit(&self, op: Mutation) -> Result<Plan, Status> {
        let (reply, rx) = oneshot::channel();
        self.0.try_send((op, reply)).map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => {
                Status::resource_exhausted("native metadata queue full")
            }
            mpsc::error::TrySendError::Closed(_) => {
                Status::unavailable("metadata proposer stopped")
            }
        })?;
        rx.await
            .map_err(|_| Status::unavailable("operation outcome unknown"))?
    }

    pub(super) fn spawn(
        service: Arc<Service>,
        limit: usize,
        depth: usize,
        proposals: Arc<AtomicU64>,
    ) -> (Self, JoinHandle<()>) {
        let (tx, mut rx) = mpsc::channel::<Item>(256);
        let task = tokio::spawn(async move {
            let mut pending = FuturesOrdered::new();
            let mut batch = Vec::<Item>::with_capacity(limit);
            let mut closed = false;
            while !closed || !pending.is_empty() || !batch.is_empty() {
                // Don't send a tail of tiny batches while an earlier proposal
                // is in flight. Flush it as soon as the pipeline drains.
                if pending.len() < depth
                    && !batch.is_empty()
                    && (batch.len() == limit || pending.is_empty() || closed)
                {
                    let (ops, replies): (Vec<_>, Vec<_>) = batch.drain(..).unzip();
                    proposals.fetch_add(1, Ordering::Relaxed);
                    if depth == 1 {
                        dispatch(replies, serial(&service, ops).await);
                        continue;
                    }
                    // Await admission here, in FIFO order. Spawning whole
                    // client_write futures would reorder dependent requests.
                    let admitted = admit(&service, ops).await;
                    pending.push_back(async move {
                        let result = match admitted {
                            Ok(wait) => wait.await,
                            Err(status) => Err(status),
                        };
                        (replies, result)
                    });
                    continue;
                }
                let room = limit - batch.len();
                tokio::select! {
                    count = rx.recv_many(&mut batch, room), if !closed && pending.len() < depth && room > 0 => {
                        closed = count == 0;
                    }
                    Some((replies, result)) = pending.next(), if !pending.is_empty() => {
                        dispatch(replies, result);
                    }
                }
            }
        });
        (Self(tx), task)
    }
}

type Rows = Vec<Result<Plan, String>>;

fn dispatch(replies: Vec<oneshot::Sender<Result<Plan, Status>>>, result: Result<Rows, Status>) {
    match result {
        Ok(rows) => {
            for (tx, row) in replies.into_iter().zip(rows) {
                let _ = tx.send(row.map_err(Status::failed_precondition));
            }
        }
        Err(status) => {
            for tx in replies {
                let _ = tx.send(Err(status.clone()));
            }
        }
    }
}

fn unpack(reply: Reply, count: usize) -> Result<Response<Rows>, Status> {
    match reply {
        Reply::NativeBatch(rows) if rows.len() == count => Ok(Response::new(rows)),
        _ => Err(Status::internal("metadata reply count mismatch")),
    }
}

async fn serial(service: &Service, ops: Vec<Mutation>) -> Result<Rows, Status> {
    let local = service.local()?;
    let count = ops.len();
    let result = local
        .write(Command::NativeBatch(ops))
        .await
        .and_then(|reply| unpack(reply, count));
    local.finish(result).map(Response::into_inner)
}

async fn admit(
    service: &Service,
    ops: Vec<Mutation>,
) -> Result<impl Future<Output = Result<Rows, Status>> + Send + '_, Status> {
    let count = ops.len();
    let local = service.local()?;
    let bytes = local.prepare_write(Command::NativeBatch(ops))?;
    // The stream is tied to this entry, including when leadership changes.
    // Admission alone never completes an RPC.
    let mut stream = local
        .node
        .client_write_many([bytes.into()], Default::default())
        .await
        .map_err(|e| Status::unavailable(e.to_string()))?;
    Ok(async move {
        let reply = async {
            let applied = stream
                .next()
                .await
                .ok_or_else(|| Status::unavailable("missing proposal response"))?
                .map_err(|e| Status::unavailable(e.to_string()))?
                .map_err(|e| Status::unavailable(e.to_string()))?;
            let reply = decode::<Outcome>(&applied.response)
                .map_err(internal)?
                .map_err(Status::failed_precondition)?;
            unpack(reply, count)
        }
        .await;
        local.finish(reply).map(Response::into_inner)
    })
}
