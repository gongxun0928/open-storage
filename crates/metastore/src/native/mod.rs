//! Native P0: one bucket, one disk, one replicated group. All previous
//! versions remain protected. No object data or secrets in the Raft log.
mod build;
pub(crate) use build::{BuildHints, Registration};
mod group;
mod service;
pub(crate) use group::{LIMIT, apply_batch};
pub(crate) use service::Native;
pub use service::NativeAuth;

use crate::{
    backend::{ReadView, Records, decode, encode, fetch},
    tree::{Outcome, Reply},
    volume,
};
use open_proto::{
    native::{InventoryHash, PAGE, block_root, reserved, unbound, valid_put, valid_reservation},
    rpc::pb::{
        metastore::v1::{RecordReclaimRequest, VolumeSession},
        native::v1::*,
    },
};
use serde::{Deserialize, Serialize};
use std::io;

pub(crate) const GATE: &[u8] = b"native/v1/mount";
const OPS: &[u8] = b"native/v1/ops/";
const HEAD: &[u8] = b"native/v1/head/";

#[derive(Serialize, Deserialize)]
pub(crate) enum Mutation {
    Prepare(Prepare),
    Confirm(Mount),
    Reclaim(RecordReclaimRequest),
    Begin(Put),
    Receipt {
        plan: Plan,
        publish: bool,
    },
    Reserve(Reservation),
    BeginBuild(std::sync::Arc<Registration>),
    CommitBuild {
        session: VolumeSession,
        id: Vec<u8>,
        digest: Vec<u8>,
    },
    AbortBuild(BuildAbort),
}

#[derive(Serialize, Deserialize)]
pub(crate) enum Answer {
    Mount(Mount),
    Operation(Plan),
    Reserved(VolumeSession),
    Build(BuildState, VolumeSession),
}
fn ok(a: Answer) -> io::Result<Outcome> {
    Ok(Ok(Reply::Native(Box::new(a))))
}
fn reject(msg: &str) -> io::Result<Outcome> {
    Ok(Err(msg.into()))
}
fn session(m: &Mount) -> io::Result<&VolumeSession> {
    m.state
        .as_ref()
        .and_then(|s| s.session.as_ref())
        .ok_or_else(|| io::Error::other("missing mount session"))
}
fn gate(db: &dyn ReadView) -> io::Result<Option<Mount>> {
    let m = fetch::<Mount>(db, GATE)?;
    if let Some(m) = &m {
        let s = session(m)?;
        if m.inventory_hash.len() != 32
            || m.last_online > s.mount
            || m.online != (m.last_online == s.mount)
            || !volume::matches(db, m.state.as_ref().unwrap())?
        {
            return Err(io::Error::other("inconsistent native gate"));
        }
    }
    Ok(m)
}

fn checked(mut row: Record, id: &[u8], mount: u64) -> io::Result<Record> {
    let p = row
        .put
        .as_ref()
        .ok_or_else(|| io::Error::other("missing put"))?;
    let valid = match row.phase() {
        Phase::Reserved => unbound(&row),
        Phase::Pending
        | Phase::Registered
        | Phase::Published
        | Phase::Rejected
        | Phase::BuildMember => valid_put(p) && row.block_root == block_root(p),
        _ => false,
    };
    if !valid || p.request_id != id || row.issue == 0 || row.issue > mount {
        return Err(io::Error::other("invalid native record"));
    }
    // Advancing the epoch atomically cancels all unregistered plans. This
    // rule also applies after a crash before Confirm, without a bulk rewrite.
    if matches!(row.phase(), Phase::Pending | Phase::Reserved) && row.issue < mount {
        row.set_phase(Phase::Cancelled);
    }
    Ok(row)
}
fn lookup(db: &dyn ReadView, id: &[u8], mount: u64) -> io::Result<Option<Record>> {
    fetch(db, &[OPS, id].concat())?
        .map(|r| checked(r, id, mount))
        .transpose()
}
fn head(db: &dyn ReadView, name: &str, mount: u64) -> io::Result<Option<Record>> {
    let Some(id) = db.get(&[HEAD, name.as_bytes()].concat())? else {
        return Ok(None);
    };
    let row = lookup(db, &id, mount)?.ok_or_else(|| io::Error::other("dangling native head"))?;
    if row.phase() != Phase::Published || row.put.as_ref().unwrap().key != name {
        return Err(io::Error::other("invalid native head"));
    }
    Ok(Some(row))
}

fn page(db: &dyn ReadView, mount: u64, after: &[u8]) -> io::Result<Page> {
    let mut start = [OPS, after].concat();
    if !after.is_empty() {
        start.push(0);
    }
    let mut result = Page::default();
    for (key, value) in db.scan(&start, OPS, PAGE + 1)? {
        if result.records.len() == PAGE {
            result.next = result
                .records
                .last()
                .unwrap()
                .put
                .as_ref()
                .unwrap()
                .request_id
                .clone();
            break;
        }
        let mut row = checked(decode(&value)?, &key[OPS.len()..], mount)?;
        if row.phase() == Phase::BuildMember {
            build::project(db, &mut row, mount)?;
        }
        result.records.push(row);
    }
    Ok(result)
}

fn inventory_hash(db: &dyn ReadView, mount: u64) -> io::Result<Vec<u8>> {
    build::audit(db, mount)?;
    let mut hash = InventoryHash::default();
    let mut after = Vec::new();
    loop {
        let p = page(db, mount, &after)?;
        for row in &p.records {
            hash.push(row);
        }
        if p.next.is_empty() {
            return Ok(hash.finish());
        }
        after = p.next;
    }
}

fn persist(batch: &mut Records, m: Mount) -> io::Result<Outcome> {
    batch.insert(GATE.to_vec(), encode(&m)?);
    ok(Answer::Mount(m))
}

fn physical(
    db: &dyn ReadView,
    batch: &mut Records,
    prior: Option<Mount>,
    op: volume::Mutation,
    advance: bool,
) -> io::Result<Outcome> {
    let state = match volume::apply(db, batch, op)? {
        Ok(Reply::Volume(s)) => volume::response(s).into_inner(),
        Err(e) => return Ok(Err(e)),
        _ => return Err(io::Error::other("unexpected volume response")),
    };
    let mut m = prior.unwrap_or_default();
    m.state = Some(state);
    if advance {
        m.online = false;
        m.inventory_hash = inventory_hash(db, session(&m)?.mount)?;
    }
    persist(batch, m)
}

pub(crate) fn apply(db: &dyn ReadView, batch: &mut Records, op: Mutation) -> io::Result<Outcome> {
    let current = gate(db)?;
    if let Mutation::Prepare(request) = op {
        if request.previous != current {
            return reject("mount changed");
        }
        let mutation = if let Some(old) = &current {
            if session(old)?.volume != request.volume {
                return reject("different volume");
            }
            volume::Mutation::Advance(
                volume::state(old.state.clone().unwrap()).map_err(io::Error::other)?,
            )
        } else {
            let s = VolumeSession {
                volume: request.volume,
                incarnation: 1,
                mount: 1,
            };
            let Ok(s) = volume::session(s) else {
                return reject("invalid volume");
            };
            volume::Mutation::Register(s)
        };
        return physical(db, batch, current, mutation, true);
    }
    let Some(mut m) = current else {
        return reject("disk not registered");
    };
    let s = session(&m)?.clone();
    if let Mutation::Confirm(expected) = op {
        if expected.online {
            return reject("expected a frozen mount");
        }
        // A lost reply does not authorize a second opener of the same epoch.
        if m.online || expected != m {
            return reject("reconciliation evidence mismatch");
        }
        m.online = true;
        m.last_online = s.mount;
        return persist(batch, m);
    }
    if !m.online {
        return reject("volume reconciling");
    }
    if let Mutation::Reclaim(req) = op {
        let (Some(expected), Some(next)) = (req.expected, req.next) else {
            return reject("missing reclaim fields");
        };
        if expected.session.as_ref() != Some(&s) {
            return reject("foreign reclaim session");
        }
        let (Ok(old), Ok(next)) = (volume::state(expected), volume::point(next)) else {
            return reject("invalid witness");
        };
        return physical(
            db,
            batch,
            Some(m),
            volume::Mutation::Reclaim(old, next),
            false,
        );
    }
    apply_online(db, batch, s, op)
}

// Only point mutations may share the mount check within a log entry.
// The caller supplies a session read from the current state machine.
fn apply_online(
    db: &dyn ReadView,
    batch: &mut Records,
    s: VolumeSession,
    op: Mutation,
) -> io::Result<Outcome> {
    let row = match op {
        Mutation::BeginBuild(manifest) => {
            return build::begin(db, batch, s, std::sync::Arc::unwrap_or_clone(manifest));
        }
        Mutation::CommitBuild {
            session,
            id,
            digest,
        } => {
            if session != s {
                return reject("stale build receipts");
            }
            return build::decide(db, batch, s, id, digest, true);
        }
        Mutation::AbortBuild(req) => {
            return build::decide(db, batch, s, req.build_id, req.digest, false);
        }
        Mutation::Reserve(request) => {
            if !valid_reservation(&request) {
                return reject("invalid reservation");
            }
            // Validate the whole request before staging any writes. Only an
            // identical, still unbound slot in this mount may be reissued.
            let keys: Vec<_> = request
                .request_ids
                .iter()
                .map(|id| [OPS, id].concat())
                .collect();
            let current = db.multi_get(&keys)?;
            if current.len() != keys.len() {
                return Err(io::Error::other("incomplete reservation lookup"));
            }
            for (id, raw) in request.request_ids.iter().zip(current) {
                if let Some(bytes) = raw
                    && checked(decode(&bytes)?, id, s.mount)?.phase() != Phase::Reserved
                {
                    return reject("request ID already consumed");
                }
            }
            for (key, id) in keys.into_iter().zip(request.request_ids) {
                batch.insert(key, encode(&reserved(id, s.mount))?);
            }
            return ok(Answer::Reserved(s));
        }
        Mutation::Begin(put) => {
            if !valid_put(&put) {
                return reject("invalid put");
            }
            if let Some(row) = lookup(db, &put.request_id, s.mount)? {
                if row.phase() == Phase::BuildMember || row.put.as_ref() != Some(&put) {
                    return reject("request ID reused with different parameters");
                }
                row
            } else {
                if revision(db, &put.key, s.mount)? != put.expected_revision {
                    return reject("revision changed");
                }
                let key = [OPS, put.request_id.as_slice()].concat();
                let row = Record {
                    issue: s.mount,
                    phase: Phase::Pending as i32,
                    block_root: block_root(&put),
                    put: Some(put),
                };
                batch.insert(key, encode(&row)?);
                row
            }
        }
        Mutation::Receipt { plan, publish } => {
            if plan.session.as_ref() != Some(&s) {
                return reject("stale receipt");
            }
            let Some(given) = plan.record else {
                return reject("missing record");
            };
            let Some(p) = &given.put else {
                return reject("missing put");
            };
            if !valid_put(p)
                || given.block_root != block_root(p)
                || !matches!(
                    given.phase(),
                    Phase::Pending | Phase::Registered | Phase::Reserved
                )
            {
                return reject("invalid receipt");
            }
            let Some(mut row) = lookup(db, &p.request_id, s.mount)? else {
                return reject("unknown plan");
            };
            if given.phase() == Phase::Reserved {
                if !publish || given.issue != s.mount || row.issue != s.mount {
                    return reject("invalid reservation epoch or operation");
                }
                let key = [OPS, p.request_id.as_slice()].concat();
                match row.phase() {
                    Phase::Reserved => {
                        let matches = revision(db, &p.key, s.mount)? == p.expected_revision;
                        if matches {
                            batch.insert([HEAD, p.key.as_bytes()].concat(), p.request_id.clone());
                        }
                        row = given;
                        // A rejected CAS consumes the slot too. Otherwise a
                        // delayed duplicate could succeed at a later revision.
                        row.set_phase(if matches {
                            Phase::Published
                        } else {
                            Phase::Rejected
                        });
                        batch.insert(key, encode(&row)?);
                    }
                    Phase::Published | Phase::Rejected if row.put == given.put => {}
                    _ => return reject("reservation already consumed"),
                }
                return ok(Answer::Operation(Plan {
                    session: Some(s),
                    record: Some(row),
                }));
            }
            if row.put != given.put
                || row.issue != given.issue
                || row.block_root != given.block_root
                || matches!(
                    row.phase(),
                    Phase::Cancelled | Phase::Rejected | Phase::Reserved | Phase::BuildMember
                )
            {
                return reject("receipt does not match plan");
            }
            if row.phase() != Phase::Published {
                if publish {
                    if revision(db, &p.key, s.mount)? != p.expected_revision {
                        return reject("revision changed");
                    }
                    batch.insert([HEAD, p.key.as_bytes()].concat(), p.request_id.clone());
                    row.set_phase(Phase::Published);
                } else {
                    row.set_phase(Phase::Registered);
                }
                batch.insert([OPS, p.request_id.as_slice()].concat(), encode(&row)?);
            }
            row
        }
        Mutation::Prepare(_) | Mutation::Confirm(_) | Mutation::Reclaim(_) => unreachable!(),
    };
    ok(Answer::Operation(Plan {
        session: Some(s),
        record: Some(row),
    }))
}

fn revision(db: &dyn ReadView, key: &str, mount: u64) -> io::Result<u64> {
    Ok(head(db, key, mount)?.map_or(0, |row| row.put.unwrap().expected_revision + 1))
}
