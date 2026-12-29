use super::*;
use crate::{
    service::{Service, internal},
    tree::Command,
};
use open_common::config::InternalToken;
use open_proto::{
    native::{MAX_BUILD_FILES, ProofBatch, Purpose, build_digest, valid_id},
    rpc::{authorize_internal, pb::native::v1::native_meta_server::NativeMeta},
};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use tokio::sync::Semaphore;
use tonic::{Request, Response, Status};

/// Local experimental roles. Signing material is never sent in RPC headers.
#[derive(Clone)]
pub struct NativeAuth {
    pub admin: InternalToken,
    pub node: InternalToken,
    pub client: InternalToken,
    pub signing: InternalToken,
}
impl NativeAuth {
    pub(crate) fn valid(&self, external: &InternalToken) -> bool {
        let keys = [&self.admin, &self.node, &self.client, &self.signing];
        self.signing.0.len() >= 32
            && keys
                .iter()
                .enumerate()
                .all(|(i, k)| !k.0.is_empty() && *k != external && !keys[..i].contains(k))
    }
}
pub(crate) struct Native {
    service: Arc<Service>,
    auth: NativeAuth,
    queue: Option<group::Queue>,
    proof_workers: Arc<Semaphore>,
    proposals: Arc<AtomicU64>,
}
type Rpc<T> = Result<Response<T>, Status>;

impl Native {
    pub(crate) fn new(
        service: Arc<Service>,
        auth: NativeAuth,
        limit: usize,
        depth: usize,
        proposals: Arc<AtomicU64>,
    ) -> (Self, Option<tokio::task::JoinHandle<()>>) {
        let (queue, task) = (limit > 1)
            .then(|| group::Queue::spawn(service.clone(), limit, depth, proposals.clone()))
            .unzip();
        (
            Self {
                service,
                auth,
                queue,
                proof_workers: Arc::new(Semaphore::new(4)),
                proposals,
            },
            task,
        )
    }
    async fn query<T>(&self, f: impl FnOnce(&dyn ReadView, Mount) -> Result<T, Status>) -> Rpc<T> {
        let local = self.service.local()?;
        self.service.read().await?;
        let db = local.db.backend.view();
        let result = gate(db.as_ref())
            .map_err(internal)
            .and_then(|m| m.ok_or_else(|| Status::not_found("disk not registered")))
            .and_then(|m| f(db.as_ref(), m))
            .map(Response::new);
        local.finish(result)
    }
    async fn update<T>(&self, op: Mutation, f: impl FnOnce(Answer) -> Result<T, Status>) -> Rpc<T> {
        let local = self.service.local()?;
        let result =
            local
                .write(Command::Native(Box::new(op)))
                .await
                .and_then(|reply| match reply {
                    Reply::Native(a) => f(*a).map(Response::new),
                    _ => Err(Status::internal("unexpected reply")),
                });
        local.finish(result)
    }
    async fn mount(&self, op: Mutation) -> Rpc<Mount> {
        self.update(op, |answer| match answer {
            Answer::Mount(m) => Ok(m),
            _ => Err(Status::internal("expected mount")),
        })
        .await
    }
    async fn put(&self, op: Mutation, issue: bool) -> Rpc<Operation> {
        let plan = if let Some(q) = &self.queue {
            q.submit(op).await?
        } else {
            self.proposals.fetch_add(1, Ordering::Relaxed);
            self.update(op, |a| match a {
                Answer::Operation(plan) => Ok(plan),
                _ => Err(Status::internal("expected plan")),
            })
            .await?
            .into_inner()
        };
        if !issue {
            return Ok(Response::new(Operation {
                record: plan.record,
                write: None,
            }));
        }
        let record = plan.record.clone();
        let write = record
            .as_ref()
            .is_some_and(|r| matches!(r.phase(), Phase::Pending | Phase::Registered))
            .then(|| Purpose::Write.sign(&self.auth.signing, plan));
        Ok(Response::new(Operation { record, write }))
    }
    async fn build_decision(&self, op: Mutation) -> Rpc<BuildState> {
        self.proposals.fetch_add(1, Ordering::Relaxed);
        self.update(op, |answer| match answer {
            Answer::Build(row, _) => Ok(row),
            _ => Err(Status::internal("missing build result")),
        })
        .await
    }
    // Keep small manifests local. Large manifests share a bounded CPU
    // budget across RPCs and return results in original order, including
    // across chunk boundaries. No worker holds a database snapshot.
    async fn proof_batches<T: Send + 'static, U: Send + 'static>(
        &self,
        purpose: Purpose,
        items: Vec<T>,
        apply: impl Fn(&mut ProofBatch, T) -> Result<U, Status> + Clone + Send + 'static,
    ) -> Result<Vec<U>, Status> {
        let mut codec = purpose.batch(&self.auth.signing);
        if items.len() <= 128 {
            return items
                .into_iter()
                .map(|item| apply(&mut codec, item))
                .collect();
        }
        let count = items.len();
        let chunk = count.div_ceil(4).max(128);
        let mut items = items.into_iter();
        let mut workers = Vec::new();
        while items.len() > 0 {
            let permit = self
                .proof_workers
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| Status::unavailable("proof workers stopped"))?;
            let group: Vec<_> = items.by_ref().take(chunk).collect();
            let mut codec = codec.clone();
            let apply = apply.clone();
            workers.push(tokio::task::spawn_blocking(move || {
                let _permit = permit;
                group
                    .into_iter()
                    .map(|item| apply(&mut codec, item))
                    .collect::<Result<Vec<_>, _>>()
            }));
        }
        let mut results = Vec::with_capacity(count);
        for worker in workers {
            results.extend(
                worker
                    .await
                    .map_err(|_| Status::unavailable("proof worker failed"))??,
            );
        }
        Ok(results)
    }

    async fn build_view(
        &self,
        row: BuildState,
        session: VolumeSession,
        files: Vec<Put>,
        read: bool,
    ) -> Rpc<BuildView> {
        let purpose = if read { Purpose::Read } else { Purpose::Write };
        let grants = self
            .proof_batches(purpose, files, move |codec, p| {
                let mut record = build::member(p, row.issue);
                if read {
                    record.set_phase(Phase::Published);
                }
                Ok(codec.sign(Plan {
                    session: Some(session.clone()),
                    record: Some(record),
                }))
            })
            .await?;
        Ok(Response::new(BuildView {
            state: Some(row),
            grants,
        }))
    }

    async fn receipt(&self, r: Request<Proof>, publish: bool) -> Rpc<Operation> {
        authorize_internal(&r, &self.auth.client)?;
        let plan = Purpose::Receipt
            .verify(&self.auth.signing, r.into_inner())
            .ok_or_else(|| Status::permission_denied("invalid seal receipt"))?;
        self.commit(plan, publish).await
    }
    async fn commit(&self, plan: Plan, publish: bool) -> Rpc<Operation> {
        let response = self.put(Mutation::Receipt { plan, publish }, false).await?;
        if response
            .get_ref()
            .record
            .as_ref()
            .is_some_and(|r| r.phase() == Phase::Rejected)
        {
            return Err(Status::failed_precondition(
                "revision changed, reservation consumed",
            ));
        }
        Ok(response)
    }
}

#[tonic::async_trait]
impl NativeMeta for Native {
    async fn begin_build(&self, r: Request<BuildManifest>) -> Rpc<BuildView> {
        authorize_internal(&r, &self.auth.client)?;
        // The command serializes the same manifest that will issue the grants.
        let manifest = Arc::new(Registration::new(r.into_inner()));
        let digest = manifest
            .digest()
            .ok_or_else(|| Status::invalid_argument("invalid or unordered manifest"))?;
        self.proposals.fetch_add(1, Ordering::Relaxed);
        let local = self.service.local()?;
        let (row, session) = self
            .update(Mutation::BeginBuild(manifest.clone()), |a| {
                let Answer::Build(row, session) = a else {
                    return Err(Status::internal("missing build decision"));
                };
                if row.digest != digest {
                    return Err(Status::internal("unexpected build digest"));
                }
                Ok((row, session))
            })
            .await?
            .into_inner();
        let files = if row.phase() == Phase::Pending {
            Arc::unwrap_or_clone(manifest).into_files()
        } else {
            Vec::new()
        };
        local.finish(self.build_view(row, session, files, false).await)
    }

    async fn commit_build(&self, r: Request<BuildCommit>) -> Rpc<BuildState> {
        authorize_internal(&r, &self.auth.client)?;
        let req = r.into_inner();
        if !(1..=MAX_BUILD_FILES).contains(&req.receipts.len()) {
            return Err(Status::invalid_argument("invalid build receipt count"));
        }
        // Authenticate outside Raft. All voters compare the resulting digest
        // and exact volume session against the committed manifest and gate.
        let members = self
            .proof_batches(Purpose::Receipt, req.receipts, |codec, proof| {
                let plan = codec
                    .verify(proof)
                    .ok_or_else(|| Status::permission_denied("invalid build receipt"))?;
                let s = plan
                    .session
                    .ok_or_else(|| Status::invalid_argument("missing session"))?;
                let row = plan
                    .record
                    .ok_or_else(|| Status::invalid_argument("missing member"))?;
                if row.phase() != Phase::BuildMember || row.issue != s.mount {
                    return Err(Status::failed_precondition("foreign build receipt"));
                }
                let p = row
                    .put
                    .ok_or_else(|| Status::invalid_argument("missing member identity"))?;
                if !valid_put(&p) || row.block_root != block_root(&p) {
                    return Err(Status::invalid_argument("invalid member digest"));
                }
                Ok((s, p))
            })
            .await?;
        let mut files = Vec::with_capacity(members.len());
        let mut common = None;
        for (session, put) in members {
            if common.as_ref().is_some_and(|prior| prior != &session) {
                return Err(Status::failed_precondition("foreign build receipt"));
            }
            common = Some(session);
            files.push(put);
        }
        let manifest = BuildManifest {
            spec: req.spec,
            files,
        };
        let digest = build_digest(&manifest)
            .ok_or_else(|| Status::invalid_argument("invalid or unordered build receipts"))?;
        let op = Mutation::CommitBuild {
            session: common.unwrap(),
            id: manifest.spec.unwrap().build_id,
            digest,
        };
        self.build_decision(op).await
    }

    async fn abort_build(&self, r: Request<BuildAbort>) -> Rpc<BuildState> {
        authorize_internal(&r, &self.auth.client)?;
        let req = r.into_inner();
        if !valid_id(&req.build_id) || req.digest.len() != 32 {
            return Err(Status::invalid_argument("invalid build abort"));
        }
        self.build_decision(Mutation::AbortBuild(req)).await
    }

    async fn get_build(&self, r: Request<OperationId>) -> Rpc<BuildState> {
        authorize_internal(&r, &self.auth.client)?;
        let id = r.into_inner().request_id;
        if !valid_id(&id) {
            return Err(Status::invalid_argument("invalid build ID"));
        }
        self.query(move |db, m| {
            build::state(db, &id, session(&m).map_err(internal)?.mount)
                .map_err(internal)?
                .ok_or_else(|| Status::not_found("unknown build"))
        })
        .await
    }

    async fn open_build(&self, r: Request<Key>) -> Rpc<BuildView> {
        authorize_internal(&r, &self.auth.client)?;
        let name = r.into_inner().key;
        if !(1..=1024).contains(&name.len()) {
            return Err(Status::invalid_argument("invalid build name"));
        }
        let local = self.service.local()?;
        let (row, session, files) = self
            .query(move |db, m| {
                if !m.online {
                    return Err(Status::failed_precondition("volume reconciling"));
                }
                let s = session(&m).map_err(internal)?;
                let row = build::head(db, &name, s.mount)
                    .map_err(internal)?
                    .ok_or_else(|| Status::not_found("no published build"))?;
                let files = build::files(db, &row).map_err(internal)?;
                Ok((row, s.clone(), files))
            })
            .await?
            .into_inner();
        local.finish(self.build_view(row, session, files, true).await)
    }

    async fn prepare_mount(&self, r: Request<Prepare>) -> Rpc<Mount> {
        authorize_internal(&r, &self.auth.admin)?;
        self.mount(Mutation::Prepare(r.into_inner())).await
    }
    async fn get_mount(&self, r: Request<Empty>) -> Rpc<Mount> {
        authorize_internal(&r, &self.auth.admin)?;
        self.query(|_, m| Ok(m)).await
    }
    async fn inventory(&self, r: Request<PageRequest>) -> Rpc<Page> {
        authorize_internal(&r, &self.auth.node)?;
        let req = r.into_inner();
        if !req.after.is_empty() && !valid_id(&req.after) {
            return Err(Status::invalid_argument("invalid cursor"));
        }
        self.query(move |db, m| {
            if m.online || req.mount.as_ref() != Some(&m) {
                return Err(Status::failed_precondition("expected current frozen mount"));
            }
            page(db, session(&m).map_err(internal)?.mount, &req.after).map_err(internal)
        })
        .await
    }
    async fn confirm_mount(&self, r: Request<Mount>) -> Rpc<Mount> {
        authorize_internal(&r, &self.auth.node)?;
        self.mount(Mutation::Confirm(r.into_inner())).await
    }
    async fn record_reclaim(&self, r: Request<RecordReclaimRequest>) -> Rpc<Mount> {
        authorize_internal(&r, &self.auth.node)?;
        self.mount(Mutation::Reclaim(r.into_inner())).await
    }
    async fn reserve_puts(&self, r: Request<Reservation>) -> Rpc<Grants> {
        authorize_internal(&r, &self.auth.client)?;
        let req = r.into_inner();
        if !valid_reservation(&req) {
            return Err(Status::invalid_argument(
                "expected 1 to 128 distinct nonzero UUIDs",
            ));
        }
        self.proposals.fetch_add(1, Ordering::Relaxed);
        self.update(Mutation::Reserve(req.clone()), |a| {
            let Answer::Reserved(s) = a else {
                return Err(Status::internal("expected reservation"));
            };
            let mut signer = Purpose::Reservation.batch(&self.auth.signing);
            let grants = req
                .request_ids
                .into_iter()
                .map(|id| {
                    signer.sign(Plan {
                        session: Some(s.clone()),
                        record: Some(reserved(id, s.mount)),
                    })
                })
                .collect();
            Ok(Grants { grants })
        })
        .await
    }
    async fn publish_reserved(&self, r: Request<Proof>) -> Rpc<Operation> {
        authorize_internal(&r, &self.auth.node)?;
        let plan = Purpose::Receipt
            .verify(&self.auth.signing, r.into_inner())
            .filter(|p| {
                p.record
                    .as_ref()
                    .is_some_and(|r| r.phase() == Phase::Reserved)
            })
            .ok_or_else(|| Status::permission_denied("expected reserved seal receipt"))?;
        self.commit(plan, true).await
    }
    async fn publish_reserved_batch(&self, r: Request<PublishReceipts>) -> Rpc<PublishResults> {
        authorize_internal(&r, &self.auth.node)?;
        let receipts = r.into_inner().receipts;
        if !(1..=open_proto::native::MAX_PUBLISH_BATCH).contains(&receipts.len()) {
            return Err(Status::invalid_argument("invalid receipt count"));
        }
        let mut verifier = Purpose::Receipt.batch(&self.auth.signing);
        // Join all independent decisions, including errors. Never short-circuit
        // or replace a rejected CAS with an error for the entire transport.
        let results = futures::future::join_all(receipts.into_iter().map(|proof| {
            let plan = verifier.verify(proof).filter(|p| {
                p.record
                    .as_ref()
                    .is_some_and(|r| r.phase() == Phase::Reserved)
            });
            async move {
                let result = match plan {
                    Some(plan) => self.commit(plan, true).await,
                    None => Err(Status::permission_denied("expected reserved seal receipt")),
                };
                match result {
                    Ok(op) => PublishResult {
                        record: op.into_inner().record,
                        ..Default::default()
                    },
                    Err(e) => PublishResult {
                        code: e.code() as i32,
                        message: e.message().into(),
                        record: None,
                    },
                }
            }
        }))
        .await;
        Ok(Response::new(PublishResults { results }))
    }

    async fn begin_put(&self, r: Request<Put>) -> Rpc<Operation> {
        authorize_internal(&r, &self.auth.client)?;
        let p = r.into_inner();
        if !valid_put(&p) {
            return Err(Status::invalid_argument("invalid object plan"));
        }
        self.put(Mutation::Begin(p), true).await
    }
    async fn register_receipt(&self, r: Request<Proof>) -> Rpc<Operation> {
        self.receipt(r, false).await
    }
    async fn complete_put(&self, r: Request<Proof>) -> Rpc<Operation> {
        self.receipt(r, true).await
    }
    async fn get_operation(&self, r: Request<OperationId>) -> Rpc<Operation> {
        authorize_internal(&r, &self.auth.client)?;
        let id = r.into_inner().request_id;
        if !valid_id(&id) {
            return Err(Status::invalid_argument("invalid request id"));
        }
        self.query(move |db, m| {
            let row = lookup(db, &id, session(&m).map_err(internal)?.mount)
                .map_err(internal)?
                .ok_or_else(|| Status::not_found("unknown operation"))?;
            if row.phase() == Phase::BuildMember {
                return Err(Status::failed_precondition("query the owning build"));
            }
            Ok(Operation {
                record: Some(row),
                write: None,
            })
        })
        .await
    }
    async fn open(&self, r: Request<Key>) -> Rpc<Proof> {
        authorize_internal(&r, &self.auth.client)?;
        let key = r.into_inner().key;
        self.query(move |db, m| {
            if !m.online {
                return Err(Status::failed_precondition("volume reconciling"));
            }
            let s = session(&m).map_err(internal)?;
            let row = head(db, &key, s.mount)
                .map_err(internal)?
                .ok_or_else(|| Status::not_found("no published version"))?;
            Ok(Purpose::Read.sign(
                &self.auth.signing,
                Plan {
                    session: Some(s.clone()),
                    record: Some(row),
                },
            ))
        })
        .await
    }
}
