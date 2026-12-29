//! Coalesce only the forwarding hop. Every PutObject still waits for the
//! result of its own durable, independently authenticated publication.
use super::mount::Meta;
use open_common::config::InternalToken;
use open_proto::{
    native::MAX_PUBLISH_BATCH,
    rpc::{
        internal_request,
        pb::native::v1::{Proof, PublishReceipts, Record},
    },
};
use tokio::{
    sync::{OwnedSemaphorePermit, mpsc, oneshot},
    task::{JoinHandle, JoinSet},
};
use tonic::{Code, Status};

type Item = (
    Proof,
    oneshot::Sender<Result<Record, Status>>,
    OwnedSemaphorePermit,
);
pub(super) struct Publisher {
    tx: mpsc::Sender<Item>,
    meta: Meta,
    node: InternalToken,
}

impl Publisher {
    pub async fn submit(
        &self,
        receipt: Proof,
        permit: OwnedSemaphorePermit,
    ) -> Result<Record, Status> {
        // With at most 32 outstanding operations, waiting behind an
        // unrelated publication costs more than a direct forward.
        if permit.semaphore().available_permits() >= super::PUBLISH_SLOTS - MAX_PUBLISH_BATCH {
            return single(self.meta.clone(), &self.node, receipt).await;
        }
        let (tx, rx) = oneshot::channel();
        self.tx
            .try_send((receipt, tx, permit))
            .map_err(|_| Status::unavailable("publisher stopped"))?;
        rx.await
            .map_err(|_| Status::unavailable("publish outcome unknown"))?
    }
}

pub(super) fn start(
    meta: Meta,
    node: InternalToken,
) -> (Publisher, JoinHandle<anyhow::Result<()>>) {
    let (tx, mut rx) = mpsc::channel(super::PUBLISH_SLOTS);
    let publisher = Publisher {
        tx,
        meta: meta.clone(),
        node: node.clone(),
    };
    let task = tokio::spawn(async move {
        let mut running = JoinSet::new();
        let mut items = Vec::with_capacity(MAX_PUBLISH_BATCH);
        let mut closed = false;
        while !closed || !running.is_empty() || !items.is_empty() {
            if !items.is_empty()
                && running.len() < 8
                && (items.len() == MAX_PUBLISH_BATCH || running.is_empty() || closed)
            {
                let batch = std::mem::replace(&mut items, Vec::with_capacity(MAX_PUBLISH_BATCH));
                running.spawn(forward(meta.clone(), node.clone(), batch));
                continue;
            }
            let room = MAX_PUBLISH_BATCH - items.len();
            tokio::select! {
                n = rx.recv_many(&mut items, room), if !closed && room > 0 && running.len() < 8 => {
                    closed = n == 0;
                }
                Some(result) = running.join_next(), if !running.is_empty() => result?,
            }
        }
        Ok(())
    });
    (publisher, task)
}

async fn single(mut meta: Meta, node: &InternalToken, proof: Proof) -> Result<Record, Status> {
    let result = meta
        .publish_reserved(internal_request(proof, node))
        .await?
        .into_inner();
    result
        .record
        .filter(|_| result.write.is_none())
        .ok_or_else(|| Status::unavailable("invalid publish reply"))
}

async fn forward(mut meta: Meta, node: InternalToken, items: Vec<Item>) {
    let (receipts, replies): (Vec<_>, Vec<_>) = items
        .into_iter()
        .map(|(p, tx, permit)| (p, (tx, permit)))
        .unzip();
    if receipts.len() == 1 {
        let proof = receipts.into_iter().next().unwrap();
        let result = single(meta, &node, proof).await;
        let (reply, permit) = replies.into_iter().next().unwrap();
        drop(permit);
        let _ = reply.send(result);
        return;
    }
    let result = meta
        .publish_reserved_batch(internal_request(PublishReceipts { receipts }, &node))
        .await
        .and_then(|r| {
            let rows = r.into_inner().results;
            if rows.len() != replies.len() {
                return Err(Status::unavailable("publish response count mismatch"));
            }
            Ok(rows)
        });
    match result {
        Ok(rows) => {
            for ((reply, permit), row) in replies.into_iter().zip(rows) {
                let res = match (Code::from_i32(row.code), row.record) {
                    (Code::Ok, Some(record)) => Ok(record),
                    (Code::Ok, None) | (_, Some(_)) => {
                        Err(Status::unavailable("invalid publish reply"))
                    }
                    (code, None) => Err(Status::new(code, row.message)),
                };
                drop(permit);
                let _ = reply.send(res);
            }
        }
        Err(error) => {
            for (reply, permit) in replies {
                drop(permit);
                let _ = reply.send(Err(error.clone()));
            }
        }
    }
}
