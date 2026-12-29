//! Local administrative and client commands for the Native P0 services.
#[path = "native_ctl/build.rs"]
mod build;
use anyhow::{Context, Result, bail, ensure};
use open_common::config::InternalToken;
use open_proto::{
    native::MAX_BODY,
    rpc::{
        internal_request as auth,
        pb::{
            metastore::v1::VolumeIdentity,
            native::v1::{
                native_data_client::NativeDataClient, native_meta_client::NativeMetaClient, *,
            },
        },
    },
};
use prost::Message;
use sha2::{Digest, Sha256};
use std::{
    env,
    io::{Read, Write as _},
    net::SocketAddr,
};
use uuid::Uuid;

fn endpoint(addr: &str) -> Result<String> {
    let addr: SocketAddr = addr.parse()?;
    ensure!(addr.ip().is_loopback(), "loopback only");
    Ok(format!("http://{addr}"))
}

fn payload(key: String, revision: &str, uuid: &str) -> Result<(Put, Vec<u8>)> {
    let expected_revision = revision.parse::<u64>()?;
    let id = Uuid::parse_str(uuid)?;
    let mut data = Vec::new();
    std::io::stdin()
        .take(MAX_BODY as u64 + 1)
        .read_to_end(&mut data)?;
    ensure!(
        (1..=MAX_BODY).contains(&data.len()),
        "expected 1 byte to 2 MiB"
    );
    let p = Put {
        request_id: id.as_bytes().to_vec(),
        key,
        expected_revision,
        length: data.len() as u32,
        sha256: Sha256::digest(&data).to_vec(),
    };
    Ok((p, data))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut args = env::args().skip(1);
    let address = args
        .next()
        .context("supply service address followed by a command")?;
    let args: Vec<_> = args.collect();
    let arg = |idx: usize| args.get(idx).context("missing argument");
    let op = arg(0)?.as_str();
    if matches!(op, "put-reserved" | "seal-reserved") {
        // These commands use the first address as the data endpoint and
        // never open a MetaStore connection or need its client token.
        ensure!(args.len() == 5, "expected KEY REVISION UUID GRANTS_FILE");
        let (p, data) = payload(arg(1)?.clone(), arg(2)?, arg(3)?)?;
        let mut bytes = Vec::new();
        std::fs::File::open(arg(4)?)?
            .take(65537)
            .read_to_end(&mut bytes)?;
        ensure!(bytes.len() <= 65536, "oversized grants file");
        let grant = Grants::decode(bytes.as_slice())?
            .grants
            .into_iter()
            .find(|g| {
                g.plan
                    .as_ref()
                    .and_then(|plan| plan.record.as_ref())
                    .and_then(|r| r.put.as_ref())
                    .is_some_and(|slot| slot.request_id == p.request_id)
            })
            .context("no matching grant")?;
        let mut d = NativeDataClient::connect(endpoint(&address)?).await?;
        let req = ReservedWrite {
            grant: Some(grant),
            put: Some(p.clone()),
            data,
        };
        if op == "seal-reserved" {
            let receipt = d.seal_reserved(req).await?.into_inner();
            std::io::stdout().write_all(&receipt.encode_to_vec())?;
        } else {
            let rec = d
                .put_object(req)
                .await?
                .into_inner()
                .record
                .context("missing result")?;
            ensure!(
                rec.phase() == Phase::Published && rec.put.as_ref() == Some(&p),
                "unexpected result"
            );
            println!("published {} revision {}", arg(3)?, p.expected_revision + 1);
        }
        return Ok(());
    }
    let mut c = NativeMetaClient::connect(endpoint(&address)?).await?;
    if op.starts_with("build-") {
        return build::run(&mut c, &args).await;
    }
    match op {
        "reserve" => {
            let token = InternalToken(env::var("OS_NATIVE_CLIENT")?);
            let request_ids = args[1..]
                .iter()
                .map(|id| Uuid::parse_str(id).map(|u| u.as_bytes().to_vec()))
                .collect::<Result<Vec<_>, _>>()?;
            let grants = c
                .reserve_puts(auth(Reservation { request_ids }, &token))
                .await?
                .into_inner();
            std::io::stdout().write_all(&grants.encode_to_vec())?;
        }
        "complete" => {
            let token = InternalToken(env::var("OS_NATIVE_CLIENT")?);
            let mut bytes = Vec::new();
            std::io::stdin().take(4097).read_to_end(&mut bytes)?;
            ensure!(bytes.len() <= 4096, "oversized proof");
            let proof = Proof::decode(bytes.as_slice())?;
            let rec = c
                .complete_put(auth(proof, &token))
                .await?
                .into_inner()
                .record
                .context("missing result")?;
            ensure!(rec.phase() == Phase::Published, "unexpected result");
            println!("published");
        }
        "format" | "advance" | "mount" => {
            let key = InternalToken(env::var("OS_NATIVE_ADMIN")?);
            let mut previous = if op == "format" {
                None
            } else {
                Some(c.get_mount(auth(Empty {}, &key)).await?.into_inner())
            };
            let m = if op == "mount" {
                previous.take().unwrap()
            } else {
                let volume = if let Some(m) = &previous {
                    let s = m
                        .state
                        .as_ref()
                        .and_then(|s| s.session.as_ref())
                        .context("missing session")?;
                    ensure!(
                        args.len() == 2 && s.mount == arg(1)?.parse::<u64>()?,
                        "specify the prior mount epoch after fencing the old owner"
                    );
                    s.volume.clone()
                } else {
                    ensure!(args.len() == 1, "format takes no more arguments");
                    Some(VolumeIdentity {
                        cluster: Uuid::new_v4().as_bytes().to_vec(),
                        disk: Uuid::new_v4().as_bytes().to_vec(),
                        generation: 1,
                    })
                };
                c.prepare_mount(auth(Prepare { volume, previous }, &key))
                    .await?
                    .into_inner()
            };
            let s = m
                .state
                .as_ref()
                .and_then(|s| s.session.as_ref())
                .context("missing session")?;
            eprintln!("epoch={} online={}", s.mount, m.online);
            std::io::stdout().write_all(&m.encode_to_vec())?;
        }
        "status" => {
            let key = InternalToken(env::var("OS_NATIVE_CLIENT")?);
            let request_id = Uuid::parse_str(arg(1)?)?.as_bytes().to_vec();
            let row = c
                .get_operation(auth(OperationId { request_id }, &key))
                .await?
                .into_inner()
                .record
                .context("missing status")?;
            println!("{:?}", row.phase());
        }
        "put" | "get" => {
            let token = InternalToken(env::var("OS_NATIVE_CLIENT")?);
            let mut d = NativeDataClient::connect(endpoint(arg(1)?)?).await?;
            let key = arg(2)?.clone();
            if op == "get" {
                let grant = c.open(auth(Key { key }, &token)).await?.into_inner();
                let p = grant
                    .plan
                    .as_ref()
                    .and_then(|p| p.record.as_ref())
                    .and_then(|r| r.put.clone())
                    .context("missing read metadata")?;
                let bytes = d.read(grant).await?.into_inner().data;
                ensure!(
                    bytes.len() == p.length as usize && Sha256::digest(&bytes)[..] == p.sha256,
                    "read integrity mismatch"
                );
                std::io::stdout().write_all(&bytes)?;
            } else {
                let (p, data) = payload(key, arg(3)?, arg(4)?)?;
                let expected_revision = p.expected_revision;
                let id = Uuid::from_slice(&p.request_id)?;
                let plan = c.begin_put(auth(p, &token)).await?.into_inner();
                let result = if let Some(grant) = plan.write {
                    let receipt = d
                        .seal(Write {
                            grant: Some(grant),
                            data,
                        })
                        .await?
                        .into_inner();
                    c.complete_put(auth(receipt, &token))
                        .await?
                        .into_inner()
                        .record
                } else {
                    plan.record
                };
                ensure!(
                    result.context("missing status")?.phase() == Phase::Published,
                    "operation cancelled"
                );
                println!("published {id} revision {}", expected_revision + 1);
            }
        }
        _ => bail!(
            "expected format, advance, mount, put, get, status, reserve, put-reserved, seal-reserved or complete"
        ),
    }
    Ok(())
}
