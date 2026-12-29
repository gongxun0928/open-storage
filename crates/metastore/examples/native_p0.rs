//! End-to-end loopback probe. "seal" places BeginPut and CompletePut
//! outside the measured window. "put" includes both Raft commits.
//! Optional "slots" comparison includes every ReservePuts RPC in the timer.
use anyhow::{Context, Result, ensure};
use open_common::{MetaStoreConfig, config::InternalToken};
use open_metastore::{NativeAuth, start_native_pipelined};
use open_proto::rpc::{
    internal_request as auth,
    pb::{
        metastore::v1::VolumeIdentity,
        native::v1::{
            native_data_client::NativeDataClient, native_meta_client::NativeMetaClient, *,
        },
    },
};
use open_volume::Uuid;
use sha2::{Digest, Sha256};
use std::{path::Path, sync::Arc, time::Instant};
use tokio::{sync::Barrier, task::JoinSet};

fn input(i: usize) -> (Put, Vec<u8>) {
    let mut data = vec![(i % 251) as u8; 4096];
    data[..8].copy_from_slice(&(i as u64).to_le_bytes());
    (
        Put {
            key: format!("k-{i}"),
            request_id: (i as u128 + 1).to_be_bytes().to_vec(),
            expected_revision: 0,
            length: 4096,
            sha256: Sha256::digest(&data).to_vec(),
        },
        data,
    )
}

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Seal,
    Put,
    Split,
    One,
    Cold,
    Prefetch,
    Scale {
        channels: usize,
        window: usize,
        depth: usize,
        shard: Option<usize>,
    },
    Individual,
    Build,
    BatchedBuild,
}

impl Mode {
    fn name(self) -> &'static str {
        match self {
            Self::Seal => "seal",
            Self::Put => "put",
            Self::Split => "split32",
            Self::One => "one32",
            Self::Cold => "one1",
            Self::Scale { .. } => "unary",
            Self::Prefetch => "prefetch32",
            Self::Individual => "individual",
            Self::Build => "manifest",
            Self::BatchedBuild => "batch32",
        }
    }

    fn window(self) -> usize {
        match self {
            Self::Scale { window, .. } => window,
            Self::Split | Self::One | Self::Prefetch | Self::Individual => 32,
            Self::Cold => 1,
            _ => 0,
        }
    }
}

fn member_key(p: &Proof) -> &str {
    &p.plan
        .as_ref()
        .unwrap()
        .record
        .as_ref()
        .unwrap()
        .put
        .as_ref()
        .unwrap()
        .key
}

#[path = "native_p0/stream.rs"]
mod stream;

type Meta = NativeMetaClient<tonic::transport::Channel>;
type Data = NativeDataClient<tonic::transport::Channel>;
struct Fixture {
    h: open_metastore::MetaStoreHandle,
    n: open_datanode::Handle,
    c: Meta,
    d: Data,
    k: NativeAuth,
}

async fn setup(
    root: &Path,
    limit: usize,
    meta_limit: usize,
    writers: usize,
    depth: usize,
) -> Result<Fixture> {
    let listen = "127.0.0.1:0".parse()?;
    let mut cfg = MetaStoreConfig {
        listen_addr: listen,
        master_addr: String::new(),
        data_dir: root.join("raft"),
        ..Default::default()
    };
    cfg.raft.peers.insert(1, listen);
    let token = || InternalToken(Uuid::new_v4().to_string());
    let k = NativeAuth {
        node: token(),
        admin: token(),
        client: token(),
        signing: token(),
    };
    let h = start_native_pipelined(cfg, k.clone(), meta_limit, depth).await?;
    let mut c = NativeMetaClient::connect(format!("http://{}", h.addr())).await?;
    let disk = VolumeIdentity {
        cluster: Uuid::new_v4().as_bytes().to_vec(),
        disk: Uuid::new_v4().as_bytes().to_vec(),
        generation: 1,
    };
    let mount = c
        .prepare_mount(auth(
            Prepare {
                volume: Some(disk),
                previous: None,
            },
            &k.admin,
        ))
        .await?
        .into_inner();
    let n = open_datanode::start_with_writers(
        open_datanode::Config {
            listen,
            metastore: h.addr(),
            root: root.join("volume"),
            node: k.node.clone(),
            signing: k.signing.clone(),
            max_batch: limit,
        },
        mount,
        writers,
    )
    .await?;
    let d = NativeDataClient::connect(format!("http://{}", n.addr())).await?;
    Ok(Fixture { h, n, c, d, k })
}

async fn measure(
    root: &Path,
    round: usize,
    clients: usize,
    (limit, writers): (usize, usize),
    meta_limit: usize,
    mode: Mode,
    count: usize,
) -> Result<()> {
    let temp = tempfile::tempdir_in(root)?;
    let (depth, shard) = match mode {
        Mode::Scale { depth, shard, .. } => (depth, shard),
        _ => (1, None),
    };
    let offset = shard.unwrap_or(0) * count;
    let Fixture {
        h,
        n,
        mut c,
        mut d,
        k,
    } = setup(temp.path(), limit, meta_limit, writers, depth).await?;
    let window = mode.window();
    let start = Arc::new(Barrier::new(clients));
    let mut tasks = JoinSet::new();
    let build = matches!(mode, Mode::Build | Mode::BatchedBuild);
    let compare = build || mode == Mode::Individual;
    let mut work_by_lane: Vec<Vec<_>> = (0..clients).map(|_| Vec::new()).collect();
    let mut files = Vec::new();
    for i in 0..count {
        let (mut p, bytes) = input(offset + i);
        if compare {
            p.key = format!("deps/file-{i:06}");
        }
        files.push(p.clone());
        let grant = if mode == Mode::Seal {
            c.begin_put(auth(p.clone(), &k.client))
                .await?
                .into_inner()
                .write
        } else {
            None
        };
        work_by_lane[i % clients].push((p, bytes, grant));
    }
    let spec = BuildSpec {
        build_id: vec![0xff; 16],
        name: "build".into(),
        expected_revision: 0,
    };
    let whole_start = Instant::now();
    let mut digest = Vec::new();
    if build {
        let manifest = BuildManifest {
            spec: Some(spec.clone()),
            files: files.clone(),
        };
        digest = open_proto::native::build_digest(&manifest).context("invalid manifest")?;
        let view = c.begin_build(auth(manifest, &k.client)).await?.into_inner();
        let state = view.state.context("missing begin decision")?;
        ensure!(
            state.phase() == Phase::Pending && state.digest == digest && view.grants.len() == count
        );
        for (i, grant) in view.grants.into_iter().enumerate() {
            work_by_lane[i % clients][i / clients].2 = Some(grant);
        }
    }
    let allocation_end = Instant::now();
    let mut stubs = vec![(c.clone(), d.clone())];
    if let Mode::Scale { channels, .. } = mode {
        for _ in 1..channels {
            stubs.push((
                Meta::connect(format!("http://{}", h.addr())).await?,
                Data::connect(format!("http://{}", n.addr())).await?,
            ));
        }
    }
    if shard.is_some() {
        rendezvous("ready", "start")?;
    }
    for (i, work) in work_by_lane.into_iter().enumerate() {
        let (mut c, mut d) = stubs[i % stubs.len()].clone();
        let (key, start) = (k.client.clone(), start.clone());
        tasks.spawn(async move {
            let mut times = Vec::with_capacity(work.len());
            let mut pending = Vec::new();
            let mut pool = std::collections::VecDeque::new();
            let mut refill = JoinSet::new();
            let mut work = work.into_iter();
            start.wait().await;
            while let Some((put, data, grant)) = work.next() {
                let begin = Instant::now();
                let result = if mode == Mode::BatchedBuild {
                    let mut writes = vec![Write { grant, data }];
                    for (_, data, grant) in
                        work.by_ref().take(open_proto::native::MAX_BUILD_BATCH - 1)
                    {
                        writes.push(Write { grant, data });
                    }
                    let size = writes.len();
                    let result = d
                        .seal_build_batch(BuildWrites { writes })
                        .await?
                        .into_inner();
                    ensure!(result.receipts.len() == size);
                    pending.extend(result.receipts);
                    None
                } else if window > 0 {
                    if pool.is_empty() {
                        pool = if let Some(result) = refill.join_next().await {
                            result??
                        } else {
                            let request_ids = std::iter::once(put.request_id.clone())
                                .chain(
                                    work.as_slice()
                                        .iter()
                                        .take(window - 1)
                                        .map(|(p, _, _)| p.request_id.clone()),
                                )
                                .collect();
                            c.reserve_puts(auth(Reservation { request_ids }, &key))
                                .await?
                                .into_inner()
                                .grants
                                .into()
                        };
                        ensure!(pool.len() == window);
                    }
                    let req = ReservedWrite {
                        grant: pool.pop_front(),
                        put: Some(put),
                        data,
                    };
                    // At most one refill in flight. The benchmark knows the
                    // remaining demand, so no unused grants at sample end.
                    if matches!(mode, Mode::Prefetch | Mode::Individual | Mode::Scale { .. })
                        && pool.len() == 8
                        && work.len() > pool.len()
                    {
                        ensure!(refill.is_empty());
                        let request_ids = work
                            .as_slice()
                            .iter()
                            .skip(pool.len())
                            .take(window)
                            .map(|(p, _, _)| p.request_id.clone())
                            .collect();
                        let mut stub = c.clone();
                        let request = auth(Reservation { request_ids }, &key);
                        refill.spawn(async move {
                            let grants = stub.reserve_puts(request).await?.into_inner().grants;
                            Ok::<std::collections::VecDeque<_>, tonic::Status>(grants.into())
                        });
                    }
                    Some(if mode == Mode::Split {
                        let proof = d.seal_reserved(req).await?.into_inner();
                        c.complete_put(auth(proof, &key)).await?.into_inner()
                    } else {
                        d.put_object(req).await?.into_inner()
                    })
                } else if mode == Mode::Put {
                    let grant = c.begin_put(auth(put, &key)).await?.into_inner().write;
                    let proof = d.seal(Write { grant, data }).await?.into_inner();
                    Some(c.complete_put(auth(proof, &key)).await?.into_inner())
                } else {
                    pending.push(d.seal(Write { grant, data }).await?.into_inner());
                    None
                };
                if let Some(op) = result {
                    ensure!(op.record.context("missing result")?.phase() == Phase::Published);
                }
                times.push((begin, Instant::now()));
            }
            ensure!(refill.is_empty() && pool.is_empty());
            Ok::<_, anyhow::Error>((times, pending))
        });
    }
    drop(stubs);
    let mut times = Vec::new();
    let mut pending = Vec::new();
    while let Some(sample) = tasks.join_next().await {
        let (t, p) = sample??;
        times.extend(t);
        pending.extend(p);
    }
    let upload_end = Instant::now();
    if build {
        ensure!(pending.len() == count);
        pending.sort_unstable_by(|a, b| member_key(a).cmp(member_key(b)));
        let commit = BuildCommit {
            spec: Some(spec.clone()),
            receipts: std::mem::take(&mut pending),
        };
        let state = c.commit_build(auth(commit, &k.client)).await?.into_inner();
        ensure!(
            state.phase() == Phase::Published
                && state.digest == digest
                && state.count as usize == count
        );
    }
    let whole_end = Instant::now();
    let proposals = h.native_proposals();
    if build {
        ensure!(proposals == 2);
    } else if mode != Mode::Seal && (meta_limit == 1 || clients == 1) {
        let reservations = count.checked_div(window).unwrap_or(count);
        ensure!(proposals == (count + reservations) as u64);
    }
    let stats = n.stats();
    let calls = if mode == Mode::BatchedBuild {
        clients * (count / clients).div_ceil(open_proto::native::MAX_BUILD_BATCH)
    } else {
        count
    };
    ensure!(stats.successful_requests == count as u64 && times.len() == calls);
    ensure!(stats.successful_batches > 0 && stats.successful_batches <= count as u64);
    if (clients == 1 && mode != Mode::BatchedBuild) || limit == 1 {
        ensure!(stats.successful_batches == count as u64);
    }
    if shard.is_some() {
        // Keep every shard out of readback until all have acknowledged.
        rendezvous("published", "verify")?;
    }
    let begin = times.iter().map(|t| t.0).min().unwrap();
    let end = times.iter().map(|t| t.1).max().unwrap();
    let elapsed = (end - begin).as_nanos();
    let mut lat: Vec<_> = times.iter().map(|t| (t.1 - t.0).as_nanos()).collect();
    lat.sort_unstable();
    let pct = |p: usize| lat[(p * count).div_ceil(100) - 1];
    for r in pending {
        c.complete_put(auth(r, &k.client)).await?;
    }
    let mut reads = Vec::new().into_iter();
    if build {
        let view = c
            .open_build(auth(Key { key: spec.name }, &k.client))
            .await?
            .into_inner();
        ensure!(
            view.state.context("missing build")?.digest == digest && view.grants.len() == count
        );
        reads = view.grants.into_iter();
    }
    if matches!(mode, Mode::Scale { .. }) {
        use futures::{StreamExt, TryStreamExt};
        // Every object must be independently visible with its own key, UUID and data.
        futures::stream::iter(files.drain(..).enumerate())
            .map(|(i, p)| {
                let (mut c, mut d, token) = (c.clone(), d.clone(), k.client.clone());
                async move {
                    let proof = c
                        .open(auth(Key { key: p.key.clone() }, &token))
                        .await?
                        .into_inner();
                    ensure!(
                        proof
                            .plan
                            .as_ref()
                            .and_then(|plan| plan.record.as_ref())
                            .and_then(|r| r.put.as_ref())
                            == Some(&p)
                    );
                    ensure!(d.read(proof).await?.into_inner().data == input(offset + i).1);
                    Ok::<_, anyhow::Error>(())
                }
            })
            .buffer_unordered(16)
            .try_collect::<()>()
            .await?;
    }
    for (i, p) in files.into_iter().enumerate() {
        let (_, expected) = input(i);
        let grant = if build {
            let proof = reads.next().context("missing file")?;
            ensure!(
                proof
                    .plan
                    .as_ref()
                    .and_then(|p| p.record.as_ref())
                    .and_then(|r| r.put.as_ref())
                    == Some(&p)
            );
            proof
        } else {
            let key = p.key;
            c.open(auth(Key { key }, &k.client)).await?.into_inner()
        };
        ensure!(d.read(grant).await?.into_inner().data == expected);
    }
    drop((c, d));
    n.shutdown().await?;
    h.shutdown().await?;
    // Logical v3 file lengths after shutdown, including the segment headers.
    // Keep the directory walk out of both timing windows.
    let mut segment_bytes = 0u64;
    for dir in std::fs::read_dir(temp.path().join("volume/segments"))? {
        for entry in std::fs::read_dir(dir?.path())? {
            segment_bytes += entry?.metadata()?.len();
        }
    }
    if compare {
        let elapsed = (whole_end - whole_start).as_nanos();
        let begin = (allocation_end - whole_start).as_nanos();
        let commit = (whole_end - upload_end).as_nanos();
        println!(
            "{round},{},{clients},{limit},{meta_limit},{count},{},{proposals},{elapsed},{},{begin},{},{commit},{segment_bytes}",
            mode.name(),
            stats.successful_batches,
            count as f64 * 1e9 / elapsed as f64,
            (upload_end - allocation_end).as_nanos()
        );
        return Ok(());
    }
    let mode = mode.name();
    println!(
        "{round},{mode},{clients},{limit},{meta_limit},{count},{},{proposals},{elapsed},{},{},{},{},{segment_bytes}",
        stats.successful_batches,
        count as f64 * 1e9 / elapsed as f64,
        pct(50),
        pct(95),
        pct(99)
    );
    Ok(())
}

// Only the optional multi-process benchmark uses this coordinator.
fn rendezvous(state: &str, expected: &str) -> Result<()> {
    use std::io::Write;
    println!("{state}");
    std::io::stdout().flush()?;
    let mut input = String::new();
    std::io::stdin().read_line(&mut input)?;
    ensure!(input.trim() == expected, "benchmark coordinator stopped");
    Ok(())
}

fn main() -> Result<()> {
    let threads = if std::env::args_os().nth(3).as_deref() == Some("put-scale".as_ref()) {
        std::thread::available_parallelism()?.get().min(24)
    } else {
        6
    };
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()?
        .block_on(run())
}

async fn run() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let root = args.next().context("supply a scratch directory")?;
    let round: usize = args
        .next()
        .context("supply a round number")?
        .to_string_lossy()
        .parse()?;
    let suite = args.next().unwrap_or_default();
    if suite == "put-scale" {
        let mut number = || {
            args.next()
                .context(
                    "expected clients, count, data limit, meta limit, writers, channels, window",
                )?
                .to_string_lossy()
                .parse::<usize>()
                .map_err(anyhow::Error::from)
        };
        let (clients, count, limit, meta, writers, channels, window) = (
            number()?,
            number()?,
            number()?,
            number()?,
            number()?,
            number()?,
            number()?,
        );
        let depth = args
            .next()
            .map(|x| x.to_string_lossy().parse::<usize>())
            .transpose()?
            .unwrap_or(1);
        let shard = args
            .next()
            .map(|x| x.to_string_lossy().parse::<usize>())
            .transpose()?;
        ensure!(
            args.next().is_none()
                && shard.is_none_or(|s| s < 16)
                && (1..=256).contains(&clients)
                && (1..=clients).contains(&channels)
                && (16..=128).contains(&window)
                && (1..=1_048_576).contains(&count)
                && count.is_multiple_of(clients * window)
        );
        println!(
            "round,mode,clients,limit,meta_limit,count,batches,proposals,elapsed_ns,ops_s,p50_ns,p95_ns,p99_ns,segment_bytes"
        );
        return measure(
            Path::new(&root),
            round,
            clients,
            (limit, writers),
            meta,
            Mode::Scale {
                channels,
                window,
                depth,
                shard,
            },
            count,
        )
        .await;
    }
    if suite == "stream" {
        let mut number = || {
            args.next()
                .context("expected builds, concurrency, frame limit, writers")?
                .to_string_lossy()
                .parse::<usize>()
                .map_err(anyhow::Error::from)
        };
        let (builds, parallel, limit, writers) = (number()?, number()?, number()?, number()?);
        ensure!(args.next().is_none());
        return stream::measure(Path::new(&root), round, builds, parallel, limit, writers).await;
    }
    if suite == "p0-build" || suite == "p0-put" {
        let writers = args
            .next()
            .map(|v| v.to_string_lossy().parse::<usize>())
            .transpose()?
            .unwrap_or(1);
        ensure!(args.next().is_none() && (1..=6).contains(&round));
        let (mode, mut cases) = if suite == "p0-build" {
            println!(
                "round,mode,clients,limit,meta_limit,count,batches,proposals,elapsed_ns,files_s,begin_ns,upload_ns,commit_ns,segment_bytes"
            );
            (
                Mode::BatchedBuild,
                [(1, 8, 1024), (8, 8, 1024), (8, 32, 1024), (8, 32, 2048)],
            )
        } else {
            println!(
                "round,mode,clients,limit,meta_limit,count,batches,proposals,elapsed_ns,ops_s,p50_ns,p95_ns,p99_ns,segment_bytes"
            );
            (
                Mode::Prefetch,
                [(1, 1, 512), (8, 1, 2048), (8, 8, 2048), (32, 8, 16384)],
            )
        };
        cases.rotate_left((round - 1) % 4);
        for (clients, limit, count) in cases {
            measure(
                Path::new(&root),
                round,
                clients,
                (limit, writers),
                8,
                mode,
                count,
            )
            .await?;
        }
        return Ok(());
    }
    if suite == "build" {
        ensure!(args.next().is_none() && (1..=6).contains(&round));
        println!(
            "round,mode,clients,limit,meta_limit,count,batches,proposals,elapsed_ns,files_s,begin_ns,upload_ns,commit_ns,segment_bytes"
        );
        let mut cases = [
            (1, 1, 1024),
            (1, 8, 1024),
            (8, 1, 1024),
            (8, 8, 1024),
            (8, 8, 2048),
            (8, 8, 256),
        ];
        cases.rotate_left(round - 1);
        for (clients, limit, count) in cases {
            let mut modes = [Mode::Individual, Mode::Build, Mode::BatchedBuild];
            if round > 3 {
                modes.reverse();
            }
            modes.rotate_left((round - 1) % 3);
            for mode in modes {
                measure(Path::new(&root), round, clients, (limit, 1), 8, mode, count).await?;
            }
        }
        return Ok(());
    }
    let mut modes = match suite.to_str() {
        Some("") => vec![],
        Some("slots") => vec![Mode::Put, Mode::Cold, Mode::Split, Mode::One],
        Some("refill") => vec![Mode::One, Mode::Prefetch],
        _ => anyhow::bail!("expected slots, refill, build, p0-build, p0-put, stream or put-scale"),
    };
    ensure!(args.next().is_none() && (1..=if modes.is_empty() { 3 } else { 4 }).contains(&round));
    println!(
        "round,mode,clients,limit,meta_limit,count,batches,proposals,elapsed_ns,ops_s,p50_ns,p95_ns,p99_ns,segment_bytes"
    );
    if !modes.is_empty() {
        let count = modes.len();
        modes.rotate_left((round - 1) % count);
        let mut loads = [(1, 1024), (8, 2048)];
        loads.rotate_left((round - 1) % 2);
        for (clients, count) in loads {
            for &mode in &modes {
                measure(Path::new(&root), round, clients, (1, 1), 8, mode, count).await?;
            }
        }
        return Ok(());
    }
    let mut cases = [(true, 1), (false, 8), (true, 8), (false, 1)];
    cases.rotate_left(round - 1);
    let mut caps = [(1, 1), (8, 1), (1, 8), (8, 8)];
    caps.rotate_left(round - 1);
    for (full, clients) in cases {
        for (limit, meta_limit) in caps {
            if !full && meta_limit != 1 {
                continue;
            }
            let mode = if full { Mode::Put } else { Mode::Seal };
            let count = if clients == 1 { 128 } else { 512 };
            measure(
                Path::new(&root),
                round,
                clients,
                (limit, 1),
                meta_limit,
                mode,
                count,
            )
            .await?;
        }
    }
    Ok(())
}
