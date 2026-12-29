use crate::Config;
use anyhow::{Context, Result, ensure};
use open_proto::{
    native::{InventoryHash, MAX_BODY, block_root, unbound, valid_id, valid_put},
    rpc::{
        internal_request,
        pb::{
            metastore::v1::VolumeSession,
            native::v1::{Mount, PageRequest, Phase, Record, native_meta_client::NativeMetaClient},
        },
    },
};
use open_volume::*;
use std::{collections::BTreeMap, path::Path, time::Duration};

fn session(s: &VolumeSession) -> Result<Session> {
    let v = s.volume.as_ref().context("no disk")?;
    Ok(Session {
        volume: VolumeId {
            cluster: Uuid::from_slice(&v.cluster)?,
            disk: Uuid::from_slice(&v.disk)?,
            generation: v.generation,
        },
        incarnation: s.incarnation,
        mount: s.mount,
    })
}

pub(super) fn content(s: Session, r: &Record) -> Result<Content> {
    let p = r.put.as_ref().context("missing object")?;
    ensure!(
        valid_put(p) && r.issue > 0 && r.issue <= s.mount && r.block_root == block_root(p),
        "invalid object"
    );
    let id = Uuid::from_slice(&p.request_id)?;
    Ok(Content {
        object: Object {
            allocation: Allocation {
                shard: 1,
                issue: r.issue,
                id,
            },
            upload: id,
            version: id,
            ordinal: 0,
            domain: s.volume.cluster,
            len: p.length,
            sha256: p.sha256.as_slice().try_into()?,
        },
        block_root: r.block_root.as_slice().try_into()?,
    })
}

#[derive(Default)]
struct Inventory {
    required: BTreeMap<Allocation, Content>,
    // None means a pre-authorized ID with no independently registered body.
    cancelled: BTreeMap<Allocation, Option<Content>>,
}
impl Inventory {
    fn open(
        self,
        root: &Path,
        s: Session,
        token: ReclaimToken,
        last_online: u64,
    ) -> Result<Volume> {
        if s.mount == 1 {
            ensure!(
                last_online == 0
                    && self.required.is_empty()
                    && self.cancelled.is_empty()
                    && token == ReclaimToken::default(),
                "nonempty new disk"
            );
            return Volume::format_log(root, s);
        }
        let disk = Volume::inspect(root, s.volume)?;
        ensure!(
            disk.torn_tail.is_none(),
            "torn tail needs independent authorization"
        );
        ensure!(
            disk.last_session.mount >= last_online && disk.last_session.mount < s.mount,
            "unexpected local epoch"
        );
        let mut expected = Manifest::empty(s.volume);
        expected.allocations = self.required;
        let mut cancel = BTreeMap::new();
        for (a, c) in self.cancelled {
            // The controller has irreversibly aborted the plan. Local evidence
            // can distinguish the two outcomes but never authorize a removal.
            if let Some(t) = disk.observed.terminal.get(&a) {
                ensure!(
                    t.action == Action::Cancel && t.intent == a.id,
                    "conflicting terminal record"
                );
                expected.terminal.insert(a, *t);
            } else {
                ensure!(a.issue >= last_online, "lost prior terminal record");
                let matches = |o: &Object| {
                    o.allocation == a
                        && o.version == a.id
                        && o.upload == a.id
                        && o.ordinal == 0
                        && o.domain == s.volume.cluster
                        && (1..=MAX_BODY).contains(&(o.len as usize))
                        && c.is_none_or(|expected| *o == expected.object)
                };
                ensure!(
                    disk.observed.allocations.get(&a).is_none_or(|old| {
                        matches(&old.object) && c.is_none_or(|expected| *old == expected)
                    }) && disk.reservations.get(&a).is_none_or(matches),
                    "cancel identity mismatch"
                );
                cancel.insert(a, a.id);
            }
        }
        Volume::open_log(
            root,
            Permit {
                session: s,
                expected,
                cancel,
            },
            token,
            None,
        )
    }
}

pub(super) type Meta = NativeMetaClient<tonic::transport::Channel>;
pub(super) async fn reconcile(config: &Config, m: Mount) -> Result<(Volume, VolumeSession, Meta)> {
    let state = m.state.as_ref().context("no mount state")?;
    let wire = state.session.clone().context("no volume session")?;
    let s = session(&wire)?;
    let p = state.reclaim.as_ref().context("no reclaim point")?;
    let token = ReclaimToken {
        sequence: p.sequence,
        digest: p.digest.as_slice().try_into()?,
    };
    ensure!(!m.online && m.last_online < s.mount, "mount must be frozen");
    let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{}", config.metastore))?
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(15));
    let mut meta = NativeMetaClient::new(endpoint.connect().await?);
    let mut inventory = Inventory::default();
    let mut hash = InventoryHash::default();
    let mut after = Vec::new();
    loop {
        let req = PageRequest {
            mount: Some(m.clone()),
            after: after.clone(),
        };
        let page = meta
            .inventory(internal_request(req, &config.node))
            .await?
            .into_inner();
        for r in page.records {
            let c = if unbound(&r) {
                None
            } else {
                Some(content(s, &r)?)
            };
            let a = Allocation {
                shard: 1,
                issue: r.issue,
                id: Uuid::from_slice(&r.put.as_ref().context("missing allocation")?.request_id)?,
            };
            ensure!(
                a.id.as_bytes().as_slice() > after.as_slice(),
                "unordered inventory"
            );
            after = a.id.as_bytes().to_vec();
            hash.push(&r);
            match r.phase() {
                Phase::Registered | Phase::Published => {
                    inventory
                        .required
                        .insert(a, c.context("missing required content")?);
                }
                Phase::Cancelled | Phase::Rejected if r.issue < s.mount => {
                    inventory.cancelled.insert(a, c);
                }
                _ => anyhow::bail!("unresolved recovery decision"),
            }
        }
        if page.next.is_empty() {
            break;
        }
        ensure!(
            valid_id(&page.next) && page.next == after,
            "invalid inventory cursor"
        );
    }
    ensure!(hash.finish() == m.inventory_hash, "incomplete inventory");
    let root = config.root.clone();
    let last_online = m.last_online;
    let v =
        tokio::task::spawn_blocking(move || inventory.open(&root, s, token, last_online)).await??;
    let reply = meta
        .confirm_mount(internal_request(m.clone(), &config.node))
        .await?
        .into_inner();
    let mut expected = m;
    expected.online = true;
    expected.last_online = s.mount;
    ensure!(reply == expected, "confirmation does not match local mount");
    Ok((v, wire, meta))
}
