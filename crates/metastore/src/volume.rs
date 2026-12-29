//! Per-device fencing and physical deletion evidence, outside the data volume.
//! An authorized controller must fence the previous device owner before AdvanceMount.
//! This does not grant the right to retire a logical allocation.
use crate::{
    backend::{ReadView, Records, encode, fetch},
    service::{Service, internal},
    tree::{Command, Outcome, Reply},
};
use open_proto::rpc::{
    authorize_internal,
    pb::metastore::v1::{self as pb, volume_control_server::VolumeControl},
};
use serde::{Deserialize, Serialize};
use std::io;
use tonic::{Request, Response, Status};

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct Identity {
    cluster: [u8; 16],
    disk: [u8; 16],
    generation: u64,
}

impl Identity {
    fn key(self) -> Vec<u8> {
        // The physical identity is stable across mounts. Store the
        // generation in the value so a different one cannot start a new chain.
        [b"volume/v1/".as_slice(), &self.cluster, &self.disk].concat()
    }
    fn valid(self) -> bool {
        self.cluster != [0; 16] && self.disk != [0; 16] && self.generation != 0
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Session {
    volume: Identity,
    incarnation: u64,
    mount: u64,
}

#[derive(Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Point {
    sequence: u64,
    digest: [u8; 32],
}

impl Point {
    fn valid(self) -> bool {
        (self.sequence == 0) == (self.digest == [0; 32])
    }
    fn follows(self, prior: Self) -> bool {
        self.valid() && prior.valid() && prior.sequence.checked_add(1) == Some(self.sequence)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct State {
    session: Session,
    reclaim: Point,
}

#[derive(Serialize, Deserialize)]
struct Stored {
    state: State,
    // Verify both sides of a duplicate CAS, including after a remount.
    previous: Option<Point>,
}

#[derive(Serialize, Deserialize)]
pub(crate) enum Mutation {
    Register(Session),
    Advance(State),
    Reclaim(State, Point),
}

fn load(db: &dyn ReadView, id: Identity) -> io::Result<Option<Stored>> {
    let row = fetch::<Stored>(db, &id.key())?;
    if let Some(row) = &row {
        let s = row.state.session;
        let valid = match row.previous {
            Some(prev) => row.state.reclaim.follows(prev),
            None => row.state.reclaim == Point::default(),
        };
        if !valid
            || !s.volume.valid()
            || s.mount == 0
            || s.incarnation == 0
            || s.volume.key() != id.key()
        {
            return Err(io::Error::other("invalid volume witness"));
        }
    }
    Ok(row)
}

// Only Apply chooses the winner. No time, external calls or node-local
// configuration participates in this decision. The enclosing commit includes last.
pub(crate) fn apply(db: &dyn ReadView, batch: &mut Records, op: Mutation) -> io::Result<Outcome> {
    let session = match op {
        Mutation::Register(s) => s,
        Mutation::Advance(s) | Mutation::Reclaim(s, _) => s.session,
    };
    let id = session.volume;
    if !id.valid() || session.mount == 0 || session.incarnation == 0 {
        return Ok(Err("invalid volume session".into()));
    }
    let current = load(db, id)?;
    let row = match (op, current) {
        (Mutation::Register(s), None) if s.mount == 1 => Stored {
            state: State {
                session: s,
                reclaim: Point::default(),
            },
            previous: None,
        },
        (Mutation::Register(_), _) => {
            return Ok(Err("registration requires a fresh disk and mount 1".into()));
        }
        (_, None) => return Ok(Err("unregistered volume".into())),
        (_, Some(row)) if row.state.session != session => {
            return Ok(Err("stale volume session".into()));
        }
        (Mutation::Advance(expected), Some(mut row)) => {
            let Some(mount) = session.mount.checked_add(1) else {
                return Ok(Err("mount epoch exhausted".into()));
            };
            if row.state != expected {
                return Ok(Err("reclaim point changed during takeover".into()));
            }
            row.state.session.mount = mount;
            row
        }
        (Mutation::Reclaim(expected, next), Some(mut row)) => {
            if !next.follows(expected.reclaim) {
                return Ok(Err("invalid next reclaim point".into()));
            }
            if row.state.reclaim == next && row.previous == Some(expected.reclaim) {
                return Ok(Ok(Reply::Volume(row.state)));
            }
            if row.state != expected {
                return Ok(Err("conflicting reclaim batch".into()));
            }
            row.previous = Some(expected.reclaim);
            row.state.reclaim = next;
            row
        }
    };
    batch.insert(id.key(), encode(&row)?);
    Ok(Ok(Reply::Volume(row.state)))
}

type Rpc = Result<Response<pb::VolumeState>, Status>;

fn required<T>(v: Option<T>) -> Result<T, Status> {
    v.ok_or_else(|| Status::invalid_argument("missing volume control field"))
}

fn identity(v: pb::VolumeIdentity) -> Result<Identity, Status> {
    let id = Identity {
        cluster: v
            .cluster
            .try_into()
            .map_err(|_| Status::invalid_argument("invalid cluster UUID length"))?,
        disk: v
            .disk
            .try_into()
            .map_err(|_| Status::invalid_argument("invalid disk UUID length"))?,
        generation: v.generation,
    };
    if !id.valid() {
        return Err(Status::invalid_argument("invalid volume identity"));
    }
    Ok(id)
}
pub(crate) fn session(s: pb::VolumeSession) -> Result<Session, Status> {
    if s.incarnation == 0 || s.mount == 0 {
        return Err(Status::invalid_argument("invalid volume epoch"));
    }
    Ok(Session {
        volume: identity(required(s.volume)?)?,
        incarnation: s.incarnation,
        mount: s.mount,
    })
}

pub(crate) fn point(p: pb::ReclaimPoint) -> Result<Point, Status> {
    let p = Point {
        sequence: p.sequence,
        digest: p
            .digest
            .try_into()
            .map_err(|_| Status::invalid_argument("invalid digest length"))?,
    };
    if !p.valid() {
        return Err(Status::invalid_argument("invalid reclaim point"));
    }
    Ok(p)
}

pub(crate) fn state(s: pb::VolumeState) -> Result<State, Status> {
    Ok(State {
        session: session(required(s.session)?)?,
        reclaim: point(required(s.reclaim)?)?,
    })
}

pub(crate) fn response(s: State) -> Response<pb::VolumeState> {
    let Session {
        volume,
        incarnation,
        mount,
    } = s.session;
    Response::new(pb::VolumeState {
        session: Some(pb::VolumeSession {
            volume: Some(pb::VolumeIdentity {
                cluster: volume.cluster.to_vec(),
                disk: volume.disk.to_vec(),
                generation: volume.generation,
            }),
            incarnation,
            mount,
        }),
        reclaim: Some(pb::ReclaimPoint {
            sequence: s.reclaim.sequence,
            digest: s.reclaim.digest.to_vec(),
        }),
    })
}

pub(crate) fn matches(db: &dyn ReadView, expected: &pb::VolumeState) -> io::Result<bool> {
    let s = state(expected.clone()).map_err(io::Error::other)?;
    Ok(load(db, s.session.volume)?.is_some_and(|r| r.state == s))
}

pub(crate) struct Control {
    pub service: std::sync::Arc<Service>,
    pub token: open_common::config::InternalToken,
}

impl Control {
    async fn volume_update(&self, op: Mutation) -> Rpc {
        let local = self.service.local()?;
        let result = local
            .write(Command::Volume(op))
            .await
            .and_then(|reply| match reply {
                Reply::Volume(s) => Ok(response(s)),
                _ => Err(Status::internal("unexpected volume control response")),
            });
        local.finish(result)
    }
}

#[tonic::async_trait]
impl VolumeControl for Control {
    async fn register_volume(&self, req: Request<pb::VolumeSession>) -> Rpc {
        authorize_internal(&req, &self.token)?;
        self.volume_update(Mutation::Register(session(req.into_inner())?))
            .await
    }

    async fn advance_mount(&self, req: Request<pb::VolumeState>) -> Rpc {
        authorize_internal(&req, &self.token)?;
        self.volume_update(Mutation::Advance(state(req.into_inner())?))
            .await
    }

    async fn record_reclaim(&self, req: Request<pb::RecordReclaimRequest>) -> Rpc {
        authorize_internal(&req, &self.token)?;
        let req = req.into_inner();
        self.volume_update(Mutation::Reclaim(
            state(required(req.expected)?)?,
            point(required(req.next)?)?,
        ))
        .await
    }

    async fn get_volume(&self, req: Request<pb::VolumeIdentity>) -> Rpc {
        authorize_internal(&req, &self.token)?;
        let id = identity(req.into_inner())?;
        let local = self.service.local()?;
        self.service.read().await?;
        let result = load(local.db.backend.as_ref(), id)
            .map_err(internal)
            .and_then(|row| {
                let row = row.ok_or_else(|| Status::not_found("unregistered volume"))?;
                if row.state.session.volume != id {
                    return Err(Status::failed_precondition("wrong disk generation"));
                }
                Ok(response(row.state))
            });
        local.finish(result)
    }
}
