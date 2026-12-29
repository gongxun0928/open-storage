//! Independent manifests on a single group, node and volume. Measure from
//! first Begin (including digest) through the last successful Commit.
use super::*;
use futures::{StreamExt, TryStreamExt};
use open_proto::native::{MAX_BUILD_BATCH, build_digest};
use tokio::sync::Semaphore;
const FILES: usize = 1024;

fn prepare(i: usize) -> (BuildManifest, Vec<Vec<u8>>) {
    let (files, bodies) = (0..FILES)
        .map(|j| {
            let (mut put, data) = input(i * FILES + j);
            put.key = format!("deps/file-{j:06}");
            (put, data)
        })
        .unzip();
    let spec = BuildSpec {
        build_id: (u128::MAX - i as u128).to_be_bytes().to_vec(),
        name: format!("build-{i}"),
        expected_revision: 0,
    };
    (
        BuildManifest {
            spec: Some(spec),
            files,
        },
        bodies,
    )
}

async fn publish(
    mut c: Meta,
    d: Data,
    key: InternalToken,
    slots: Arc<Semaphore>,
    job: (BuildManifest, Vec<Vec<u8>>),
) -> Result<()> {
    let (m, bodies) = job;
    let digest = build_digest(&m).context("invalid manifest")?;
    let spec = m.spec.clone();
    let view = c.begin_build(auth(m, &key)).await?.into_inner();
    let state = view.state.context("missing begin decision")?;
    ensure!(
        state.phase() == Phase::Pending && state.digest == digest && view.grants.len() == FILES
    );
    let mut pairs = view.grants.into_iter().zip(bodies);
    let groups = std::iter::from_fn(move || {
        let writes: Vec<_> = pairs
            .by_ref()
            .take(MAX_BUILD_BATCH)
            .map(|(g, data)| Write {
                grant: Some(g),
                data,
            })
            .collect();
        (!writes.is_empty()).then_some(BuildWrites { writes })
    });
    let receipts: Vec<_> = futures::stream::iter(groups)
        .map(|req| {
            let mut d = d.clone();
            let slots = slots.clone();
            async move {
                let _slot = slots.acquire().await?;
                let reply = d.seal_build_batch(req).await?.into_inner().receipts;
                ensure!(reply.len() == MAX_BUILD_BATCH);
                Ok::<_, anyhow::Error>(reply)
            }
        })
        .buffered(8)
        .try_collect()
        .await?;
    let commit = BuildCommit {
        spec,
        receipts: receipts.into_iter().flatten().collect(),
    };
    let result = c.commit_build(auth(commit, &key)).await?.into_inner();
    ensure!(
        result.phase() == Phase::Published
            && result.count as usize == FILES
            && result.digest == digest
    );
    Ok(())
}

pub(super) async fn measure(
    root: &Path,
    round: usize,
    builds: usize,
    parallel: usize,
    limit: usize,
    writers: usize,
) -> Result<()> {
    // All bodies are precomputed outside the timer. Allow an explicit long
    // run (up to 8 GiB of input) without unbounded command-line allocation.
    ensure!((1..=2048).contains(&builds) && (1..=builds.min(16)).contains(&parallel));
    let temp = tempfile::tempdir_in(root)?;
    let Fixture { h, n, mut c, d, k } = setup(temp.path(), limit, 8, writers, 1).await?;
    let jobs: Vec<_> = (0..builds).map(prepare).collect();
    let slots = Arc::new(Semaphore::new(8));
    let start = Instant::now();
    let mut tasks = JoinSet::new();
    for job in jobs {
        if tasks.len() == parallel {
            tasks.join_next().await.unwrap()??;
        }
        tasks.spawn(publish(
            c.clone(),
            d.clone(),
            k.client.clone(),
            slots.clone(),
            job,
        ));
    }
    while let Some(result) = tasks.join_next().await {
        result??;
    }
    let elapsed = start.elapsed();
    let stats = n.stats();
    ensure!(
        h.native_proposals() == 2 * builds as u64
            && stats.successful_requests == (builds * FILES) as u64
    );
    for i in 0..builds {
        let (m, bodies) = prepare(i);
        let key = m.spec.as_ref().unwrap().name.clone();
        let view = c
            .open_build(auth(Key { key }, &k.client))
            .await?
            .into_inner();
        ensure!(
            view.grants.len() == FILES
                && Some(view.state.context("missing state")?.digest) == build_digest(&m)
        );
        futures::stream::iter(
            view.grants
                .chunks(MAX_BUILD_BATCH)
                .zip(bodies.chunks(MAX_BUILD_BATCH)),
        )
        .map(|(chunk, expected)| {
            let mut d = d.clone();
            async move {
                let reply = d
                    .read_batch(ReadGrants {
                        grants: chunk.to_vec(),
                    })
                    .await?
                    .into_inner();
                ensure!(reply.bodies.iter().map(|b| &b.data).eq(expected.iter()));
                Ok::<_, anyhow::Error>(())
            }
        })
        .buffer_unordered(16)
        .try_collect::<()>()
        .await?;
    }
    drop((c, d));
    n.shutdown().await?;
    h.shutdown().await?;
    println!("round,builds,parallel,limit,writers,count,batches,elapsed_ns,files_s");
    println!(
        "{round},{builds},{parallel},{limit},{writers},{},{},{},{}",
        builds * FILES,
        stats.successful_batches,
        elapsed.as_nanos(),
        (builds * FILES) as f64 / elapsed.as_secs_f64()
    );
    Ok(())
}
