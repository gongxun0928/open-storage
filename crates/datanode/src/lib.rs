//! Loopback-only Native P0. One independently mounted v3 volume per server.
#![forbid(unsafe_code)]
mod mount;
mod publish;
mod writer;

use anyhow::{Result, ensure};
use open_common::config::InternalToken;
use open_proto::{
    native::{MAX_BODY, MAX_BUILD_BATCH, Purpose, block_root, unbound, valid_put},
    rpc::pb::{
        metastore::v1::VolumeSession,
        native::v1::{
            Body, BuildReceipts, BuildWrites, Mount, Operation, Phase, Plan, Proof, ReadBodies,
            ReadGrants, ReservedWrite, Write,
            native_data_server::{NativeData, NativeDataServer},
        },
    },
};
use open_volume::{Content, Receipt, Volume};
use std::{
    net::SocketAddr,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::{
    net::TcpListener,
    sync::{Semaphore, mpsc, oneshot},
    task::JoinHandle,
};
use tonic::{Request, Response, Status};

pub struct Config {
    pub listen: SocketAddr,
    pub metastore: SocketAddr,
    pub root: PathBuf,
    pub node: InternalToken,
    pub signing: InternalToken,
    /// One disables grouping. The writer never waits for a second request.
    pub max_batch: usize,
}

pub struct Handle {
    addr: SocketAddr,
    stop: oneshot::Sender<()>,
    task: JoinHandle<Result<()>>,
    counters: Arc<writer::Counters>,
}

#[derive(Clone, Copy, Debug)]
pub struct Stats {
    pub successful_requests: u64,
    pub successful_batches: u64,
}

impl Handle {
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }
    pub fn stats(&self) -> Stats {
        self.counters.snapshot()
    }
    pub async fn shutdown(self) -> Result<()> {
        let _ = self.stop.send(());
        self.task.await?
    }
}

/// The caller holds exclusive ownership and must fence any previous owner
/// before preparing the mount. No data RPC is served before confirmation.
pub async fn start(config: Config, mount: Mount) -> Result<Handle> {
    start_with_writers(config, mount, 1).await
}

/// Select the number of v3 append lanes before mounting. A request stays
/// on one lane. All lanes share the node's byte and queue budgets.
pub async fn start_with_writers(config: Config, mount: Mount, writers: usize) -> Result<Handle> {
    ensure!(
        (1..=open_volume::MAX_WRITERS).contains(&writers),
        "invalid active writer count"
    );
    ensure!(
        config.listen.ip().is_loopback() && config.metastore.ip().is_loopback(),
        "P0 requires loopback"
    );
    ensure!(
        !config.node.0.is_empty() && config.signing.0.len() >= 32 && config.node != config.signing,
        "distinct node and signing credentials required"
    );
    ensure!((1..=512).contains(&config.max_batch), "invalid batch cap");
    let listener = TcpListener::bind(config.listen).await?;
    let addr = listener.local_addr()?;
    // Send small RPC acknowledgments immediately, as on the MetaStore listener.
    let incoming = tonic::transport::server::TcpIncoming::from_listener(listener, true, None)
        .map_err(anyhow::Error::msg)?;
    let (volume, wire, meta) = mount::reconcile(&config, mount).await?;
    let volume = Arc::new(volume);
    let counters = Arc::new(writer::Counters::default());
    let mut tx = Vec::with_capacity(writers);
    let mut workers = Vec::with_capacity(writers);
    for lane in 0..writers {
        let (sender, rx) = mpsc::channel(256);
        tx.push(sender);
        let stats = counters.clone();
        let volume = volume.clone();
        workers.push(
            std::thread::Builder::new()
                .name(format!("native-writer-{lane}"))
                .spawn(move || {
                    writer::run(
                        &volume,
                        rx,
                        config.max_batch,
                        &stats,
                        (writers > 1).then_some(lane),
                    )
                })?,
        );
    }
    let (publisher, publishes) = publish::start(meta, config.node);
    let service = Data {
        volume: volume.clone(),
        wire,
        publisher,
        commits: Arc::new(Semaphore::new(PUBLISH_SLOTS)),
        signing: config.signing,
        tx,
        next: AtomicUsize::new(0),
        stripe: config.max_batch.min(32),
        batch_next: AtomicUsize::new(0),
        queued: Arc::new(Semaphore::new(256)),
        bytes: Arc::new(Semaphore::new(32 << 20)),
        reads: Arc::new(Semaphore::new(32)),
        verifiers: Arc::new(Semaphore::new(8)),
    };
    let (stop, done) = oneshot::channel();
    let task = tokio::spawn(async move {
        let result = tonic::transport::Server::builder()
            .add_service(NativeDataServer::new(service))
            .serve_with_incoming_shutdown(incoming, async {
                let _ = done.await;
            })
            .await;
        tokio::task::spawn_blocking(move || {
            let mut failed = false;
            for worker in workers {
                failed |= worker.join().is_err();
            }
            ensure!(!failed, "volume writer panicked");
            Ok::<(), anyhow::Error>(())
        })
        .await??;
        publishes.await??;
        result?;
        Ok(())
    });
    Ok(Handle {
        addr,
        stop,
        task,
        counters,
    })
}

const PUBLISH_SLOTS: usize = 256;

struct Data {
    volume: Arc<Volume>,
    wire: VolumeSession,
    publisher: publish::Publisher,
    commits: Arc<Semaphore>,
    signing: InternalToken,
    tx: Vec<mpsc::Sender<writer::Item>>,
    next: AtomicUsize,
    stripe: usize,
    batch_next: AtomicUsize,
    queued: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    reads: Arc<Semaphore>,
    verifiers: Arc<Semaphore>,
}
impl Data {
    fn queue(&self, payload: &writer::Payload) -> &mpsc::Sender<writer::Item> {
        let i = if self.tx.len() == 1 {
            0
        } else {
            // Stripe contiguous bursts, not individual objects. Distributing
            // neighbors to every writer fragments one sync into many small ones.
            let group = match payload {
                writer::Payload::Pending(..) => {
                    self.next.fetch_add(1, Ordering::Relaxed) / self.stripe
                }
                writer::Payload::Checked(_) => self.batch_next.fetch_add(1, Ordering::Relaxed),
            };
            group % self.tx.len()
        };
        &self.tx[i]
    }

    fn authorize(&self, verified: Option<Plan>, write: bool) -> Result<(Plan, Content), Status> {
        let plan = verified.ok_or_else(|| Status::permission_denied("invalid capability"))?;
        if plan.session.as_ref() != Some(&self.wire) || self.volume.is_fenced() {
            return Err(Status::failed_precondition("stale or fenced volume"));
        }
        let row = plan
            .record
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("missing plan"))?;
        if !(if write {
            matches!(
                row.phase(),
                Phase::Pending | Phase::Registered | Phase::BuildMember
            )
        } else {
            row.phase() == Phase::Published
        }) {
            return Err(Status::permission_denied("invalid capability phase"));
        }
        let c = mount::content(self.volume.session(), row)
            .map_err(|_| Status::invalid_argument("invalid plan"))?;
        Ok((plan, c))
    }

    fn reserve(&self, count: usize, len: usize) -> Result<writer::Budget, Status> {
        let slots = self
            .queued
            .clone()
            .try_acquire_many_owned(count as u32)
            .map_err(|_| Status::resource_exhausted("volume queue full"))?;
        let bytes = self
            .bytes
            .clone()
            .try_acquire_many_owned(len as u32)
            .map_err(|_| Status::resource_exhausted("volume byte limit"))?;
        Ok(writer::Budget {
            _slots: slots,
            _bytes: bytes,
        })
    }

    async fn persist(&self, content: Content, data: Vec<u8>) -> Result<(), Status> {
        if data.len() != content.object.len as usize || data.len() > MAX_BODY {
            return Err(Status::invalid_argument("payload length mismatch"));
        }
        let budget = self.reserve(1, data.len())?;
        self.submit(writer::Payload::Pending(content, data), budget)
            .await
    }

    async fn submit(&self, payload: writer::Payload, budget: writer::Budget) -> Result<(), Status> {
        let (reply, rx) = oneshot::channel();
        let item = writer::Item {
            payload,
            reply,
            budget,
        };
        self.queue(&item.payload)
            .try_send(item)
            .map_err(|e| match e {
                mpsc::error::TrySendError::Closed(_) => Status::unavailable("writer stopped"),
                mpsc::error::TrySendError::Full(_) => {
                    Status::resource_exhausted("volume queue full")
                }
            })?;
        rx.await
            .map_err(|_| Status::unavailable("write outcome unknown"))??;
        if self.volume.is_fenced() {
            return Err(Status::unavailable("volume fenced"));
        }
        Ok(())
    }

    async fn read_on_disk<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Volume) -> Result<T> + Send + 'static,
    ) -> Result<Response<T>, Status> {
        let slot = self
            .reads
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("read queue full"))?;
        let volume = self.volume.clone();
        let result = tokio::task::spawn_blocking(move || {
            let _slot = slot;
            work(&volume)
        })
        .await
        .map_err(|_| Status::unavailable("reader stopped"))?
        .map_err(|_| Status::data_loss("unreadable native allocation"))?;
        Ok(Response::new(result))
    }

    async fn seal_slot(&self, req: ReservedWrite) -> Result<Proof, Status> {
        let mut plan = req
            .grant
            .and_then(|g| Purpose::Reservation.verify(&self.signing, g))
            .ok_or_else(|| Status::permission_denied("invalid reservation"))?;
        if plan.session.as_ref() != Some(&self.wire) || self.volume.is_fenced() {
            return Err(Status::failed_precondition("stale or fenced volume"));
        }
        let row = plan
            .record
            .as_mut()
            .filter(|r| r.phase() == Phase::Reserved && r.issue == self.wire.mount && unbound(r))
            .ok_or_else(|| Status::permission_denied("expected an unbound slot"))?;
        let put = req
            .put
            .filter(|p| {
                valid_put(p)
                    && row
                        .put
                        .as_ref()
                        .is_some_and(|r| r.request_id == p.request_id)
            })
            .ok_or_else(|| Status::invalid_argument("invalid or mismatched request ID"))?;
        row.block_root = block_root(&put);
        row.put = Some(put);
        let content = mount::content(self.volume.session(), row)
            .map_err(|_| Status::invalid_argument("invalid reserved plan"))?;
        self.persist(content, req.data).await?;
        Ok(Purpose::Receipt.sign(&self.signing, plan))
    }
}

#[tonic::async_trait]
impl NativeData for Data {
    async fn seal_reserved(&self, r: Request<ReservedWrite>) -> Result<Response<Proof>, Status> {
        self.seal_slot(r.into_inner()).await.map(Response::new)
    }

    async fn put_object(&self, r: Request<ReservedWrite>) -> Result<Response<Operation>, Status> {
        // Keep the number of in-flight publish calls bounded even if Raft stalls.
        let permit = self
            .commits
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("publish queue full"))?;
        let receipt = self.seal_slot(r.into_inner()).await?;
        let mut expected = receipt
            .plan
            .as_ref()
            .and_then(|p| p.record.clone())
            .ok_or_else(|| Status::internal("missing seal receipt"))?;
        expected.set_phase(Phase::Published);
        let record = self.publisher.submit(receipt, permit).await?;
        if record != expected {
            return Err(Status::unavailable("publish outcome unknown"));
        }
        Ok(Response::new(Operation {
            record: Some(record),
            write: None,
        }))
    }

    async fn seal_build_batch(
        &self,
        r: Request<BuildWrites>,
    ) -> Result<Response<BuildReceipts>, Status> {
        let writes = r.into_inner().writes;
        let len = writes.iter().map(|w| w.data.len()).sum::<usize>();
        if !(1..=MAX_BUILD_BATCH).contains(&writes.len()) || len > MAX_BODY {
            return Err(Status::invalid_argument("invalid build batch size"));
        }
        let mut records = Vec::with_capacity(writes.len());
        let mut plans = Vec::with_capacity(writes.len());
        let mut ids = std::collections::BTreeSet::new();
        let mut verifier = Purpose::Write.batch(&self.signing);
        for req in writes {
            let grant = req
                .grant
                .ok_or_else(|| Status::permission_denied("missing grant"))?;
            let (plan, content) = self.authorize(verifier.verify(grant), true)?;
            if plan.record.as_ref().unwrap().phase() != Phase::BuildMember
                || !ids.insert(content.object.allocation)
            {
                return Err(Status::invalid_argument("expected distinct build members"));
            }
            if req.data.len() != content.object.len as usize {
                return Err(Status::invalid_argument("payload length mismatch"));
            }
            records.push((content, req.data));
            plans.push(plan);
        }
        // Bound both the bytes and member count, including cancelled jobs.
        // A whole authenticated batch needs just one queue entry and reply.
        let budget = self.reserve(records.len(), len)?;
        let permit = self
            .verifiers
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Status::unavailable("verifier stopped"))?;
        let session = self.volume.session();
        let (checked, budget) = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let checked = records
                .into_iter()
                .map(|(content, data)| {
                    open_volume::PreparedWrite::verify(session, content, data)
                        .map_err(|_| Status::invalid_argument("digest mismatch"))
                })
                .collect::<Result<Vec<_>, Status>>()?;
            Ok::<_, Status>((checked, budget))
        })
        .await
        .map_err(|_| Status::unavailable("verifier stopped"))??;
        self.submit(writer::Payload::Checked(checked), budget)
            .await?;
        let mut signer = Purpose::Receipt.batch(&self.signing);
        let receipts = plans.into_iter().map(|plan| signer.sign(plan)).collect();
        Ok(Response::new(BuildReceipts { receipts }))
    }

    async fn seal(&self, r: Request<Write>) -> Result<Response<Proof>, Status> {
        let req = r.into_inner();
        let grant = req
            .grant
            .ok_or_else(|| Status::permission_denied("missing write grant"))?;
        let (plan, content) = self.authorize(Purpose::Write.verify(&self.signing, grant), true)?;
        self.persist(content, req.data).await?;
        Ok(Response::new(Purpose::Receipt.sign(&self.signing, plan)))
    }
    async fn read(&self, r: Request<Proof>) -> Result<Response<Body>, Status> {
        let (_, content) =
            self.authorize(Purpose::Read.verify(&self.signing, r.into_inner()), false)?;
        self.read_on_disk(move |v| read_body(v, content)).await
    }

    async fn read_batch(&self, r: Request<ReadGrants>) -> Result<Response<ReadBodies>, Status> {
        let grants = r.into_inner().grants;
        if !(1..=MAX_BUILD_BATCH).contains(&grants.len()) {
            return Err(Status::invalid_argument("invalid read batch size"));
        }
        // Check all capabilities and bound the response before issuing I/O.
        let mut inputs = Vec::with_capacity(grants.len());
        let mut bytes = 0;
        let mut verifier = Purpose::Read.batch(&self.signing);
        for grant in grants {
            let (_, content) = self.authorize(verifier.verify(grant), false)?;
            bytes += content.object.len as usize;
            if bytes > MAX_BODY {
                return Err(Status::invalid_argument("read batch exceeds byte limit"));
            }
            inputs.push(content);
        }
        self.read_on_disk(move |v| {
            let bodies = inputs
                .into_iter()
                .map(|c| read_body(v, c))
                .collect::<Result<_>>()?;
            Ok(ReadBodies { bodies })
        })
        .await
    }
}

fn read_body(v: &Volume, content: Content) -> Result<Body> {
    let data = v.read(Receipt {
        session: v.session(),
        content,
    })?;
    Ok(Body { data })
}
