//! Small-file build demo. Use a trusted, quiescent directory of regular files.
use super::*;
use futures::{StreamExt, TryStreamExt, stream};
use open_proto::native::{MAX_BUILD_BATCH, MAX_BUILD_FILES, build_digest};
use std::{fs, path::Path};

type Meta = NativeMetaClient<tonic::transport::Channel>;
type Data = NativeDataClient<tonic::transport::Channel>;

fn body(path: &Path) -> Result<Vec<u8>> {
    ensure!(
        fs::symlink_metadata(path)?.is_file(),
        "expected regular file {path:?}"
    );
    let mut data = Vec::new();
    fs::File::open(path)?
        .take(MAX_BODY as u64 + 1)
        .read_to_end(&mut data)?;
    ensure!(
        (1..=MAX_BODY).contains(&data.len()),
        "file outside 1 byte to 2 MiB: {path:?}"
    );
    Ok(data)
}

fn scan(root: &Path, spec: BuildSpec) -> Result<BuildManifest> {
    ensure!(fs::symlink_metadata(root)?.is_dir(), "expected a directory");
    let mut dirs = vec![root.to_owned()];
    let mut files = Vec::new();
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            if entry.file_type()?.is_dir() {
                dirs.push(path);
                continue;
            }
            ensure!(
                files.len() < MAX_BUILD_FILES,
                "build exceeds {MAX_BUILD_FILES} files"
            );
            let data = body(&path)?;
            let key = path
                .strip_prefix(root)?
                .to_str()
                .context("expected UTF-8 path")?
                .to_string();
            // Stable across a caller's explicit lookup/retry of this build.
            let request_id = Sha256::new()
                .chain_update(b"native-ctl/member/v1\0")
                .chain_update(&spec.build_id)
                .chain_update(key.as_bytes())
                .finalize()[..16]
                .to_vec();
            files.push(Put {
                key,
                request_id,
                expected_revision: 0,
                length: data.len() as u32,
                sha256: Sha256::digest(&data).to_vec(),
            });
        }
    }
    files.sort_unstable_by(|a, b| a.key.cmp(&b.key));
    Ok(BuildManifest {
        spec: Some(spec),
        files,
    })
}

fn file(proof: &Proof) -> Result<&Put> {
    proof
        .plan
        .as_ref()
        .and_then(|p| p.record.as_ref())
        .and_then(|r| r.put.as_ref())
        .context("missing build file")
}

// Bound resident payloads by both request count and bytes. The upload
// window fits within one node's 256 slots even for 32-member batches.
const UPLOAD_WINDOW: usize = 8;
const READ_WINDOW: usize = 16;

fn batches(files: &[Put], grants: Vec<Proof>) -> Result<Vec<(&[Put], Vec<Proof>)>> {
    ensure!(files.len() == grants.len(), "incomplete grants");
    let mut batches = Vec::new();
    let mut group = Vec::new();
    let mut start = 0;
    let mut bytes = 0;
    for (i, (p, grant)) in files.iter().zip(grants).enumerate() {
        ensure!(file(&grant)? == p, "grant differs from manifest");
        if group.len() == MAX_BUILD_BATCH || bytes + p.length as usize > MAX_BODY {
            batches.push((&files[start..i], std::mem::take(&mut group)));
            start = i;
            bytes = 0;
        }
        group.push(grant);
        bytes += p.length as usize;
    }
    if !group.is_empty() {
        batches.push((&files[start..], group));
    }
    Ok(batches)
}

fn load_batch(root: &Path, grants: Vec<Proof>) -> Result<BuildWrites> {
    let mut writes = Vec::with_capacity(grants.len());
    for grant in grants {
        let p = file(&grant)?;
        let data = body(&root.join(&p.key))?;
        ensure!(
            data.len() == p.length as usize && Sha256::digest(&data)[..] == p.sha256,
            "input changed during upload: {:?}",
            p.key
        );
        writes.push(Write {
            grant: Some(grant),
            data,
        });
    }
    Ok(BuildWrites { writes })
}

async fn stage(
    data: &Data,
    root: &Path,
    manifest: BuildManifest,
    grants: Vec<Proof>,
) -> Result<BuildCommit> {
    let mut receipts = Vec::with_capacity(grants.len());
    {
        // Buffered futures return in manifest order even when RPCs race.
        let mut uploads = stream::iter(batches(&manifest.files, grants)?)
            .map(|(files, grants)| {
                let mut d = data.clone();
                let root = root.to_owned();
                async move {
                    let req =
                        tokio::task::spawn_blocking(move || load_batch(&root, grants)).await??;
                    let reply = d.seal_build_batch(req).await?.into_inner().receipts;
                    ensure!(files.len() == reply.len(), "missing receipts");
                    for (p, proof) in files.iter().zip(&reply) {
                        ensure!(file(proof)? == p, "receipt differs from manifest");
                    }
                    Ok::<_, anyhow::Error>(reply)
                }
            })
            .buffered(UPLOAD_WINDOW);
        while let Some(group) = uploads.try_next().await? {
            receipts.extend(group);
        }
    }
    Ok(BuildCommit {
        spec: manifest.spec,
        receipts,
    })
}

async fn restore(data: &Data, root: &Path, files: &[Put], grants: Vec<Proof>) -> Result<()> {
    let groups = batches(files, grants)?;
    fs::create_dir(root)?;
    stream::iter(groups)
        .map(|(files, grants)| {
            let mut d = data.clone();
            async move {
                let bodies = match d
                    .read_batch(ReadGrants {
                        grants: grants.clone(),
                    })
                    .await
                {
                    Ok(reply) => reply.into_inner().bodies,
                    // A rolling upgrade may leave the data endpoint on Read only.
                    Err(e) if e.code() == tonic::Code::Unimplemented => {
                        let mut bodies = Vec::with_capacity(grants.len());
                        for grant in grants {
                            bodies.push(d.read(grant).await?.into_inner());
                        }
                        bodies
                    }
                    Err(e) => return Err(e.into()),
                };
                ensure!(files.len() == bodies.len(), "wrong read batch length");
                let root = root.to_owned();
                let files = files.to_vec();
                tokio::task::spawn_blocking(move || {
                    for (p, body) in files.iter().zip(bodies) {
                        check_body(p, &body.data)?;
                        let path = root.join(&p.key);
                        fs::create_dir_all(path.parent().context("missing parent")?)?;
                        fs::File::create_new(path)?.write_all(&body.data)?;
                    }
                    Ok::<_, anyhow::Error>(())
                })
                .await?
            }
        })
        .buffer_unordered(READ_WINDOW)
        .try_collect::<()>()
        .await
}

async fn commit(c: &mut Meta, token: &InternalToken, req: BuildCommit) -> Result<()> {
    let spec = req.spec.clone();
    let state = c.commit_build(auth(req, token)).await?.into_inner();
    ensure!(
        state.spec == spec && state.phase() == Phase::Published,
        "build result {:?}",
        state.phase()
    );
    println!("Published");
    Ok(())
}

async fn read_file(d: &mut Data, p: &Put, grant: Proof) -> Result<Vec<u8>> {
    let data = d.read(grant).await?.into_inner().data;
    check_body(p, &data)?;
    Ok(data)
}

fn check_body(p: &Put, data: &[u8]) -> Result<()> {
    ensure!(
        data.len() == p.length as usize && Sha256::digest(data)[..] == p.sha256,
        "read integrity mismatch: {:?}",
        p.key
    );
    Ok(())
}

pub(super) async fn run(c: &mut Meta, args: &[String]) -> Result<()> {
    let token = InternalToken(env::var("OS_NATIVE_CLIENT")?);
    match args[0].as_str() {
        "build-put" | "build-stage" => {
            ensure!(
                args.len() == 6,
                "expected DATA_ADDR NAME EXPECTED_REVISION BUILD_UUID DIRECTORY"
            );
            let root = Path::new(&args[5]);
            let spec = BuildSpec {
                build_id: Uuid::parse_str(&args[4])?.as_bytes().to_vec(),
                name: args[2].clone(),
                expected_revision: args[3].parse()?,
            };
            let manifest = scan(root, spec)?;
            let digest = build_digest(&manifest).context("invalid build manifest")?;
            let data = NativeDataClient::connect(endpoint(&args[1])?).await?;
            let view = c
                .begin_build(auth(manifest.clone(), &token))
                .await?
                .into_inner();
            let state = view.state.context("missing build decision")?;
            ensure!(state.digest == digest, "unexpected manifest");
            if state.phase() == Phase::Published && args[0] == "build-put" {
                println!("Published");
                return Ok(());
            }
            ensure!(
                state.phase() == Phase::Pending,
                "build result {:?}",
                state.phase()
            );
            let req = stage(&data, root, manifest, view.grants).await?;
            if args[0] == "build-stage" {
                std::io::stdout().write_all(&req.encode_to_vec())?;
            } else {
                commit(c, &token, req).await?;
            }
        }
        "build-commit" => {
            let mut bytes = Vec::new();
            std::io::stdin()
                .take((4 << 20) + 1)
                .read_to_end(&mut bytes)?;
            ensure!(bytes.len() <= 4 << 20, "oversized build commit");
            commit(c, &token, BuildCommit::decode(bytes.as_slice())?).await?;
        }
        "build-status" | "build-abort" => {
            ensure!(args.len() == 2, "expected BUILD_UUID");
            let id = Uuid::parse_str(&args[1])?.as_bytes().to_vec();
            let mut state = c
                .get_build(auth(
                    OperationId {
                        request_id: id.clone(),
                    },
                    &token,
                ))
                .await?
                .into_inner();
            if args[0] == "build-abort" && state.phase() == Phase::Pending {
                let req = BuildAbort {
                    build_id: id,
                    digest: state.digest,
                };
                state = c.abort_build(auth(req, &token)).await?.into_inner();
            }
            println!("{:?}", state.phase());
        }
        "build-get" | "build-list" | "build-restore" => {
            let list = args[0] == "build-list";
            ensure!(
                args.len() == if list { 2 } else { 4 },
                "expected build-list NAME or build-get DATA_ADDR NAME FILE"
            );
            let key = if list { &args[1] } else { &args[2] };
            let view = c
                .open_build(auth(Key { key: key.clone() }, &token))
                .await?
                .into_inner();
            let state = view.state.context("missing build decision")?;
            let files = view
                .grants
                .iter()
                .map(|g| file(g).cloned())
                .collect::<Result<Vec<_>>>()?;
            ensure!(
                state.phase() == Phase::Published
                    && files.len() == state.count as usize
                    && state.spec.as_ref().is_some_and(|s| s.name == *key),
                "unexpected build"
            );
            let manifest = BuildManifest {
                spec: state.spec,
                files,
            };
            ensure!(
                build_digest(&manifest) == Some(state.digest),
                "build digest mismatch"
            );
            if list {
                for entry in manifest.files {
                    println!("{}\t{:?}", entry.length, entry.key);
                }
            } else if args[0] == "build-restore" {
                let d = NativeDataClient::connect(endpoint(&args[1])?).await?;
                restore(&d, Path::new(&args[3]), &manifest.files, view.grants).await?;
            } else {
                let (p, grant) = manifest
                    .files
                    .into_iter()
                    .zip(view.grants)
                    .find(|(p, _)| p.key == args[3])
                    .context("unknown file")?;
                let mut d = NativeDataClient::connect(endpoint(&args[1])?).await?;
                std::io::stdout().write_all(&read_file(&mut d, &p, grant).await?)?;
            }
        }
        _ => bail!(
            "expected build-put, build-stage, build-commit, build-status, build-abort, build-get, build-restore or build-list"
        ),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_on_member_and_byte_limits_and_reject_changed_grants() {
        let files: Vec<_> = std::iter::repeat_n(1, MAX_BUILD_BATCH + 1)
            .chain([MAX_BODY - 1, 1])
            .enumerate()
            .map(|(index, length)| Put {
                key: format!("file-{index}"),
                length: length as u32,
                ..Default::default()
            })
            .collect();
        let mut grants: Vec<_> = files
            .iter()
            .map(|p| Proof {
                plan: Some(Plan {
                    record: Some(Record {
                        put: Some(p.clone()),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .collect();
        let groups = batches(&files, grants.clone()).unwrap();
        assert_eq!(
            groups.iter().map(|(_, g)| g.len()).collect::<Vec<_>>(),
            [32, 2, 1]
        );
        assert_eq!(
            groups.into_iter().flat_map(|(_, g)| g).collect::<Vec<_>>(),
            grants
        );
        grants.swap(0, 1);
        assert!(batches(&files, grants.clone()).is_err());
        grants.pop();
        assert!(batches(&files, grants).is_err());
    }
}
