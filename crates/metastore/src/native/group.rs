//! A batch shares a Raft log entry. Each operation observes all earlier
//! successes in that entry; conflicts have no effects and have their own reply.
use super::*;
use crate::{service::Service, tree::Command};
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
}
impl ReadView for Staged<'_> {
    fn get(&self, k: &[u8]) -> io::Result<Option<Vec<u8>>> {
        match self.writes.get(k) {
            Some(v) => Ok(Some(v.clone())),
            None => self.db.get(k),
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
    let mut replies = Vec::with_capacity(ops.len());
    for op in ops {
        let mut changes = Records::new();
        match super::apply(&Staged { db, writes }, &mut changes, op)? {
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
        proposals: Arc<AtomicU64>,
    ) -> (Self, JoinHandle<()>) {
        let (tx, mut rx) = mpsc::channel::<Item>(256);
        let task = tokio::spawn(async move {
            while let Some((op, reply)) = rx.recv().await {
                let mut ops = vec![op];
                let mut responses = vec![reply];
                while ops.len() < limit {
                    let Ok((op, reply)) = rx.try_recv() else {
                        break;
                    };
                    ops.push(op);
                    responses.push(reply);
                }
                proposals.fetch_add(1, Ordering::Relaxed);
                let result = propose(&service, ops).await;
                match result {
                    Ok(rows) => {
                        for (tx, row) in responses.into_iter().zip(rows) {
                            let _ = tx.send(row.map_err(Status::failed_precondition));
                        }
                    }
                    Err(status) => {
                        for tx in responses {
                            let _ = tx.send(Err(status.clone()));
                        }
                    }
                }
            }
        });
        (Self(tx), task)
    }
}

async fn propose(
    service: &Service,
    ops: Vec<Mutation>,
) -> Result<Vec<Result<Plan, String>>, Status> {
    let n = ops.len();
    let local = service.local()?;
    let out = local
        .write(Command::NativeBatch(ops))
        .await
        .and_then(|r| match r {
            Reply::NativeBatch(rows) if rows.len() == n => Ok(Response::new(rows)),
            _ => Err(Status::internal("metadata reply count mismatch")),
        });
    local.finish(out).map(Response::into_inner)
}
