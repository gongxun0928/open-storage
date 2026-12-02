//! The SDK against the in-memory cluster of `mock.rs`.

use std::{
    collections::HashSet,
    time::{Duration, Instant},
};

use bytes::Bytes;
use futures::StreamExt;
use open_common::{
    BlockIdx, ClientConfig, DEFAULT_BLOCK_SIZE, Error, FileVersion, InodeId, MountConfig, MountId,
    ROOT_INODE_ID, SlotTable as Placements, UfsCredentials, WorkerId,
};
use open_proto::frame::FrameStatus;

use crate::{
    BlockStream, CacheFileSystem, DirEntry, ImportStats, InodeAttr, InodeKind, MountInfo,
    mock::{MockMaster, MockMetaStore, MockWorker, dead_address},
};

/// The mount every file of these trees belongs to.
const MOUNT: MountId = 7;

/// `len` bytes that differ from their neighbours: byte `i` is
/// `(seed + 7 i) mod 251`. Two seeds never agree on a byte, so every byte
/// names its version.
fn pattern(seed: u8, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| ((u16::from(seed) + (i * 7) as u16) % 251) as u8)
        .collect()
}

/// `n` workers.
fn workers(n: usize) -> Vec<MockWorker> {
    (0..n).map(|_| MockWorker::new()).collect()
}

/// The first file inode (the root is 1 and `/ds` is 2) whose first `blocks`
/// blocks are placed as `wanted` says.
fn inode_placed(
    placements: &Placements,
    blocks: u32,
    wanted: impl Fn(&[WorkerId]) -> bool,
) -> InodeId {
    (3..)
        .find(|&inode| {
            wanted(
                &(0..blocks)
                    .map(|block| placements.get(inode, block).primary)
                    .collect::<Vec<_>>(),
            )
        })
        .unwrap()
}

/// `(file_version, block_idx)` of every request `worker` got, in order.
fn asked(worker: &MockWorker) -> Vec<(FileVersion, BlockIdx)> {
    worker
        .requests()
        .iter()
        .map(|request| (request.file_version, request.block_idx))
        .collect()
}

/// `(block_idx, offset_in_block, length)` of the requests `worker` got since
/// it had `seen` of them.
fn since(worker: &MockWorker, seen: usize) -> Vec<(BlockIdx, u32, u32)> {
    worker.requests()[seen..]
        .iter()
        .map(|request| (request.block_idx, request.offset_in_block, request.length))
        .collect()
}

/// The same over every worker, in block order.
fn asked_since(workers: &[MockWorker], seen: &[usize]) -> Vec<(BlockIdx, u32, u32)> {
    let mut spans: Vec<_> = workers
        .iter()
        .zip(seen)
        .flat_map(|(worker, &seen)| since(worker, seen))
        .collect();
    spans.sort_by_key(|span| span.0);
    spans
}

/// The `Refresh` calls of a shard, in order.
fn refreshes(store: &MockMetaStore) -> Vec<String> {
    store
        .calls()
        .into_iter()
        .filter(|call| call.starts_with("refresh "))
        .collect()
}

/// Reads `stream` to its end. Returns its pieces and the failure that ended
/// it early, if any.
async fn drain(stream: &mut BlockStream) -> (Vec<Bytes>, Option<Error>) {
    let mut pieces = Vec::new();
    while let Some(piece) = stream.next().await {
        match piece {
            Ok(piece) => pieces.push(piece),
            Err(error) => return (pieces, Some(error)),
        }
    }
    (pieces, None)
}

/// The next piece of `stream`.
async fn piece(stream: &mut BlockStream) -> Bytes {
    stream.next().await.expect("a piece").unwrap()
}

/// Which version each piece is a slice of, at its offset in the file:
/// `"old"`, `"new"`, or `"?"` for a piece that is neither.
fn versions_of(pieces: &[Bytes], old: &[u8], new: &[u8]) -> Vec<&'static str> {
    let mut at = 0;
    pieces
        .iter()
        .map(|piece| {
            let end = at + piece.len();
            let of_old = old.get(at..end) == Some(&piece[..]);
            let of_new = new.get(at..end) == Some(&piece[..]);
            at = end;
            match (of_old, of_new) {
                (true, false) => "old",
                (false, true) => "new",
                _ => "?",
            }
        })
        .collect()
}

/// Bytes of pieces that belong to another version than the first piece does.
fn mixed(pieces: &[Bytes], old: &[u8], new: &[u8]) -> usize {
    let versions = versions_of(pieces, old, new);
    pieces
        .iter()
        .zip(&versions)
        .filter(|(_, version)| **version != versions[0])
        .map(|(piece, _)| piece.len())
        .sum()
}

/// A mock cluster: a Master, MetaStore shards and workers, wired together.
struct Cluster {
    master: MockMaster,
    /// With several shards, the first serves the inodes up to 100 and the
    /// last one the rest.
    meta: Vec<MockMetaStore>,
    workers: Vec<MockWorker>,
    /// Data plane address of each worker.
    addresses: Vec<String>,
    config: ClientConfig,
}

impl Cluster {
    async fn start(shards: usize, workers: Vec<MockWorker>, slot_count: u32) -> Self {
        let master = MockMaster::new();
        let mut meta = Vec::new();
        let mut routes = Vec::new();
        for shard in 0..shards {
            let store = MockMetaStore::new();
            let (address, _server) = store.serve().await;
            let (start, end) = match shard {
                0 if shards > 1 => (0, 100),
                _ => (if shards > 1 { 101 } else { 0 }, u64::MAX),
            };
            meta.push(store);
            routes.push((start, end, address));
        }
        let mut addresses = Vec::new();
        for worker in &workers {
            addresses.push(worker.serve().await);
        }
        let placed: Vec<(WorkerId, &str)> = addresses
            .iter()
            .enumerate()
            .map(|(i, address)| (i as WorkerId + 1, address.as_str()))
            .collect();
        master.route(1, &routes);
        master.place(1, slot_count, &placed);
        let (master_addr, _server) = master.serve().await;
        Self {
            master,
            meta,
            workers,
            addresses,
            config: ClientConfig {
                master_addr,
                rpc_timeout_ms: 1_000,
                read_timeout_ms: 1_000,
            },
        }
    }

    /// A client connected to the cluster's Master.
    async fn connect(&self) -> CacheFileSystem {
        CacheFileSystem::connect(self.config.clone()).await.unwrap()
    }
}

// ---------------------------------------------------------------------------
// Metadata
// ---------------------------------------------------------------------------

#[tokio::test]
async fn resolves_paths_from_the_root_one_segment_at_a_time() {
    let cluster = Cluster::start(1, workers(1), 16).await;
    let store = &cluster.meta[0];
    let ds = store.dir(ROOT_INODE_ID, "ds");
    let a = store.dir(ds, "a");
    let f = store.file(a, "f.bin", MOUNT, "a/f.bin", 10, 4);
    let fs = cluster.connect().await;

    // `/` is the root directory itself, whatever its slashes.
    for path in ["/", "//", "///"] {
        let root = fs.stat(path).await.unwrap();
        assert_eq!(
            (root.inode_id, root.kind),
            (ROOT_INODE_ID, InodeKind::Directory),
            "{path}"
        );
        assert_eq!(fs.resolve_path(path).await.unwrap(), ROOT_INODE_ID);
    }

    // Any number of leading, trailing and repeated slashes names the entry.
    for path in ["/ds/a/f.bin", "ds/a/f.bin", "//ds//a/f.bin/"] {
        assert_eq!(fs.resolve_path(path).await.unwrap(), f, "{path}");
    }

    let file = fs.stat("/ds/a/f.bin").await.unwrap();
    assert_eq!(
        file,
        InodeAttr {
            inode_id: f,
            parent_id: a,
            name: "f.bin".into(),
            kind: InodeKind::File,
            mtime_ms: Some(1_700_000_000_000),
            mount_id: MOUNT,
            mount_rev: 1,
            ufs_rel_path: "a/f.bin".into(),
            file_version: 1,
            etag: format!("etag-{f}-1"),
            size: 10,
            block_size: 4,
        }
    );
    // The root is one GetAttr each time it is named, and never looked up.
    // Below it, three segments are root -> ds -> a -> f.bin: one Lookup each.
    let lookups = [
        format!("lookup {ROOT_INODE_ID} ds"),
        format!("lookup {ds} a"),
        format!("lookup {a} f.bin"),
    ];
    let mut expected = vec![format!("get_attr {ROOT_INODE_ID}"); 6];
    for _ in 0..4 {
        expected.extend(lookups.iter().cloned());
    }
    assert_eq!(store.calls(), expected);

    // By inode id, and one segment at a time.
    assert_eq!(fs.getattr(f).await.unwrap(), file);
    assert_eq!(fs.lookup(ROOT_INODE_ID, "ds").await.unwrap().inode_id, ds);

    assert!(matches!(
        fs.stat("/ds/missing").await,
        Err(Error::NotFound(_))
    ));
    // Nothing hangs below a file. The SDK says so itself: the MetaStore is not asked.
    assert_eq!(
        fs.stat("/ds/a/f.bin/x").await.unwrap_err().to_string(),
        "invalid argument: f.bin is not a directory"
    );
    assert_eq!(
        fs.readdir("/ds/a/f.bin").await.unwrap_err().to_string(),
        format!("invalid argument: /ds/a/f.bin is not a directory")
    );
    assert_eq!(
        fs.open("/ds/a").await.unwrap_err().to_string(),
        "invalid argument: /ds/a is not a file"
    );
    assert!(!store.calls().iter().any(|call| call.ends_with(" x")));
}

#[tokio::test]
async fn readdir_joins_every_page_of_a_directory() {
    let cluster = Cluster::start(1, workers(1), 16).await;
    let store = &cluster.meta[0];
    let ds = store.dir(ROOT_INODE_ID, "ds");
    // More entries than the three of a page: this takes three pages.
    let mut expected = Vec::new();
    for i in 0..7 {
        let name = format!("e{i}");
        let (inode_id, kind) = if i % 2 == 0 {
            (store.dir(ds, &name), InodeKind::Directory)
        } else {
            (store.file(ds, &name, MOUNT, "", 1, 4), InodeKind::File)
        };
        expected.push(DirEntry {
            inode_id,
            name,
            kind,
        });
    }
    let fs = cluster.connect().await;

    assert_eq!(fs.readdir("/ds").await.unwrap(), expected);
    assert_eq!(
        store.calls(),
        [
            format!("lookup {ROOT_INODE_ID} ds"),
            format!("read_dir {ds} limit=1000 token="),
            format!("read_dir {ds} limit=1000 token=3"),
            format!("read_dir {ds} limit=1000 token=6"),
        ]
    );

    // By inode id, the same directory and the same pages.
    assert_eq!(fs.read_dir(ds).await.unwrap(), expected);

    // An empty directory is one empty page.
    let empty = store.dir(ROOT_INODE_ID, "empty");
    assert_eq!(fs.readdir("/empty").await.unwrap(), Vec::<DirEntry>::new());
    assert_eq!(
        store.calls().last().unwrap(),
        &format!("read_dir {empty} limit=1000 token=")
    );
}

// ---------------------------------------------------------------------------
// Reads
// ---------------------------------------------------------------------------

#[tokio::test]
async fn an_empty_file_or_a_range_past_its_end_never_reaches_a_worker() {
    let cluster = Cluster::start(1, workers(1), 16).await;
    let store = &cluster.meta[0];
    let worker = &cluster.workers[0];
    let ds = store.dir(ROOT_INODE_ID, "ds");
    store.file(ds, "empty", MOUNT, "empty", 0, 4);
    store.file(ds, "ten", MOUNT, "ten", 10, 4);
    let fs = cluster.connect().await;

    // An empty file: nothing to read, so nothing is asked.
    assert_eq!(fs.read_all("/ds/empty").await.unwrap(), Bytes::new());
    let empty = fs.open("/ds/empty").await.unwrap();
    assert_eq!(empty.read_at(0, 100).await.unwrap(), Bytes::new());
    assert_eq!(empty.read_at(0, u64::MAX).await.unwrap(), Bytes::new());
    assert_eq!(
        drain(&mut empty.read_stream(0, 100)).await.0,
        Vec::<Bytes>::new()
    );

    // A range at or past the end of a file: the same.
    let ten = fs.open("/ds/ten").await.unwrap();
    assert_eq!(ten.read_at(10, 5).await.unwrap(), Bytes::new());
    assert_eq!(ten.read_at(11, u64::MAX).await.unwrap(), Bytes::new());
    assert_eq!(fs.read_range("/ds/ten", 10, 1).await.unwrap(), Bytes::new());
    assert_eq!(
        drain(&mut ten.read_stream(10, 5)).await.0,
        Vec::<Bytes>::new()
    );

    assert!(worker.requests().is_empty());
    assert_eq!(worker.connections(), 0);
}

#[tokio::test]
async fn a_read_is_split_into_blocks_each_served_by_its_primary_worker() {
    let (slot_count, block_size) = (64u32, 8u32);
    let cluster = Cluster::start(1, workers(3), slot_count).await;
    let store = &cluster.meta[0];
    let ds = store.dir(ROOT_INODE_ID, "ds");
    // The placement the Master hands out, and an inode whose five blocks sit
    // on all three workers.
    let placements = Placements::build(slot_count, &[1, 2, 3], 1).unwrap();
    let f = inode_placed(&placements, 5, |primaries| {
        primaries.iter().copied().collect::<HashSet<_>>() == HashSet::from([1, 2, 3])
    });
    store.reserve_inodes_up_to(f);
    let data = pattern(1, 40);
    assert_eq!(store.file(ds, "f.bin", MOUNT, "f.bin", 40, block_size), f);
    for worker in &cluster.workers {
        worker.hold(f, 1, &data);
    }
    let fs = cluster.connect().await;

    // The whole file: every block once, from the worker the slot table names.
    assert_eq!(fs.read_all("/ds/f.bin").await.unwrap()[..], data[..]);
    for (i, worker) in cluster.workers.iter().enumerate() {
        let expected: Vec<_> = (0..5u32)
            .filter(|&block| placements.get(f, block).primary as usize == i + 1)
            .map(|block| (block, 0, block_size))
            .collect();
        assert_eq!(since(worker, 0), expected, "worker {}", i + 1);
    }
    // Every request names what the file was opened with: the object, at its
    // version, under its mount.
    for request in cluster.workers.iter().flat_map(MockWorker::requests) {
        assert_eq!(
            (
                request.mount_id,
                request.mount_rev,
                request.inode_id,
                request.file_version,
                request.block_size,
                request.ufs_rel_path.as_str(),
                request.etag.as_str(),
            ),
            (
                MOUNT,
                1,
                f,
                1,
                block_size,
                "f.bin",
                format!("etag-{f}-1").as_str(),
            )
        );
    }

    // Ranges inside a block, across one boundary, across two, and at the tail.
    for (offset, len, expected) in [
        (0u64, 1u64, vec![(0, 0, 1)]),
        (7, 2, vec![(0, 7, 1), (1, 0, 1)]),
        (3, 11, vec![(0, 3, 5), (1, 0, 6)]),
        (3, 16, vec![(0, 3, 5), (1, 0, 8), (2, 0, 3)]),
        (16, 16, vec![(2, 0, 8), (3, 0, 8)]),
        (39, 1, vec![(4, 7, 1)]),
        (36, u64::MAX, vec![(4, 4, 4)]),
    ] {
        let seen: Vec<usize> = cluster
            .workers
            .iter()
            .map(|worker| worker.requests().len())
            .collect();
        let end = 40.min(offset.saturating_add(len));
        assert_eq!(
            fs.read_range("/ds/f.bin", offset, len).await.unwrap()[..],
            data[offset as usize..end as usize],
            "{offset}+{len}"
        );
        assert_eq!(
            asked_since(&cluster.workers, &seen),
            expected,
            "{offset}+{len}"
        );
    }

    // Every byte on its own.
    for offset in 0..40u64 {
        let byte = fs.read_range("/ds/f.bin", offset, 1).await.unwrap();
        assert_eq!(&byte[..], &data[offset as usize..offset as usize + 1]);
    }

    // All of that over one pooled connection per worker.
    for worker in &cluster.workers {
        assert_eq!(worker.connections(), 1);
    }
}

// ---------------------------------------------------------------------------
// One version per read
// ---------------------------------------------------------------------------

/// A file under `/ds` whose object was overwritten: the old and the new content.
struct Overwritten {
    inode: InodeId,
    old: Vec<u8>,
    new: Vec<u8>,
}

/// Creates that file in `store`, in blocks of 8 bytes. The worker holds both
/// versions; block `stale` of the old one answers `StaleVersion`, as a fetch
/// does once the object store holds another version.
fn overwrite(
    store: &MockMetaStore,
    worker: &MockWorker,
    ds: InodeId,
    name: &str,
    old_len: usize,
    new_len: usize,
    stale: BlockIdx,
) -> Overwritten {
    let (old, new) = (pattern(1, old_len), pattern(2, new_len));
    let inode = store.file(ds, name, MOUNT, name, old_len as u64, 8);
    worker.hold(inode, 1, &old);
    worker.hold(inode, 2, &new);
    worker.fail(inode, 1, stale, FrameStatus::StaleVersion);
    store.overwrite(inode, new_len as u64);
    Overwritten { inode, old, new }
}

#[tokio::test]
async fn a_stale_block_before_any_byte_is_out_starts_the_read_over_on_the_new_version() {
    let cluster = Cluster::start(1, workers(1), 16).await;
    let store = &cluster.meta[0];
    let worker = &cluster.workers[0];
    let ds = store.dir(ROOT_INODE_ID, "ds");
    // The object grows from two blocks to three while it is being read.
    let f = overwrite(store, worker, ds, "f.bin", 16, 20, 1);
    let fs = cluster.connect().await;
    // The handle is pinned to version 1 before anything is read.
    let file = fs.open("/ds/f.bin").await.unwrap();
    assert_eq!(
        (file.attr().file_version, file.attr().size),
        (1, f.old.len() as u64)
    );

    // Not a byte is out yet: the read runs again on version 2. All of it.
    let read = file.read_all().await.unwrap();
    let whole = std::slice::from_ref(&read);
    assert_eq!(versions_of(whole, &f.old, &f.new), ["new"]);
    assert_eq!(mixed(whole, &f.old, &f.new), 0);
    assert_eq!(read[..], f.new[..]);
    assert_eq!(asked(worker), [(1, 0), (1, 1), (2, 0), (2, 1), (2, 2)]);
    assert_eq!(
        refreshes(store),
        [format!("refresh {} expected=1", f.inode)]
    );
    // The failed answer left its connection at an unknown position: the
    // retry needed a new one.
    assert_eq!(worker.connections(), 2);
    // The handle stays pinned to the version it was opened at.
    assert_eq!(file.attr().file_version, 1);

    // So a range off the same handle is asked for at version 1 again and
    // starts over again: the range asked for, on version 2, cut at its end.
    assert_eq!(file.read_at(8, 16).await.unwrap()[..], f.new[8..20]);
    assert_eq!(asked(worker)[5..], [(1, 1), (2, 1), (2, 2)]);
    assert_eq!(
        refreshes(store),
        [
            format!("refresh {} expected=1", f.inode),
            format!("refresh {} expected=1", f.inode),
        ]
    );

    // An object that only shrank: the range ends earlier on the new version.
    let s = overwrite(store, worker, ds, "shrink", 16, 5, 0);
    assert_eq!(fs.read_all("/ds/shrink").await.unwrap()[..], s.new[..]);
    assert_eq!(asked(worker)[8..], [(1, 0), (2, 0)]);
}

#[tokio::test]
async fn a_stale_first_block_and_a_broken_off_answer_start_over_as_well() {
    let cluster = Cluster::start(1, workers(1), 16).await;
    let store = &cluster.meta[0];
    let worker = &cluster.workers[0];
    let ds = store.dir(ROOT_INODE_ID, "ds");
    let fs = cluster.connect().await;

    // Stale on the very first block.
    let f = overwrite(store, worker, ds, "f.bin", 16, 16, 0);
    assert_eq!(
        fs.read_range("/ds/f.bin", 4, 8).await.unwrap()[..],
        f.new[4..12]
    );
    assert_eq!(asked(worker), [(1, 0), (2, 0), (2, 1)]);

    // An answer that begins well and ends `StaleVersion` after one byte: the
    // byte is dropped with it.
    let g = overwrite(store, worker, ds, "g.bin", 16, 16, 1);
    worker.cut(g.inode, 1, 1);
    let read = fs.read_all("/ds/g.bin").await.unwrap();
    assert_eq!(
        versions_of(std::slice::from_ref(&read), &g.old, &g.new),
        ["new"]
    );
    assert_eq!(read[..], g.new[..]);
    assert_eq!(asked(worker)[3..], [(1, 0), (1, 1), (2, 0), (2, 1)]);
}

#[tokio::test]
async fn a_second_stale_answer_fails_the_read_after_exactly_one_refresh() {
    let cluster = Cluster::start(1, workers(1), 16).await;
    let store = &cluster.meta[0];
    let worker = &cluster.workers[0];
    let ds = store.dir(ROOT_INODE_ID, "ds");
    // The object moves on a second time, between the two versions.
    let k = overwrite(store, worker, ds, "k.bin", 16, 16, 1);
    worker.fail(k.inode, 2, 1, FrameStatus::StaleVersion);
    let fs = cluster.connect().await;

    let error = fs.read_all("/ds/k.bin").await.err().unwrap();
    assert!(matches!(error, Error::StaleVersion(_)), "{error}");
    // Version 1 for both blocks, then version 2 for both: never a third try.
    assert_eq!(asked(worker), [(1, 0), (1, 1), (2, 0), (2, 1)]);
    assert_eq!(
        refreshes(store),
        [format!("refresh {} expected=1", k.inode)]
    );
}

#[tokio::test]
async fn a_stream_stops_with_stale_once_a_piece_went_out() {
    let cluster = Cluster::start(1, workers(1), 16).await;
    let store = &cluster.meta[0];
    let worker = &cluster.workers[0];
    let ds = store.dir(ROOT_INODE_ID, "ds");
    let f = overwrite(store, worker, ds, "f.bin", 16, 16, 1);
    let file = cluster.connect().await.open("/ds/f.bin").await.unwrap();

    // Block 0 of the old version goes out. Block 1 is stale.
    let mut stream = file.read_stream(0, 16);
    let (pieces, error) = drain(&mut stream).await;
    assert!(matches!(error, Some(Error::StaleVersion(_))), "{error:?}");
    // Those bytes are the only ones: no refresh, no second try, no third piece.
    assert_eq!(pieces, [Bytes::copy_from_slice(&f.old[..8])]);
    assert_eq!(mixed(&pieces, &f.old, &f.new), 0);
    assert!(stream.next().await.is_none());
    assert_eq!(asked(worker), [(1, 0), (1, 1)]);
    assert!(refreshes(store).is_empty());

    // The rest of the file through the same handle is a new read: it starts
    // over on the new version, as nothing of that read went out.
    assert_eq!(file.read_at(8, 8).await.unwrap()[..], f.new[8..16]);
    assert_eq!(asked(worker)[2..], [(1, 1), (2, 1)]);
}

#[tokio::test]
async fn a_stream_on_a_stale_first_block_starts_over_on_the_new_version() {
    let cluster = Cluster::start(1, workers(1), 16).await;
    let store = &cluster.meta[0];
    let worker = &cluster.workers[0];
    let ds = store.dir(ROOT_INODE_ID, "ds");
    let fs = cluster.connect().await;

    // Nothing went out when block 0 is found stale: the stream starts over.
    let f = overwrite(store, worker, ds, "f.bin", 16, 16, 0);
    let (pieces, error) = drain(&mut fs.open("/ds/f.bin").await.unwrap().read_stream(0, 16)).await;
    assert!(error.is_none(), "{error:?}");
    assert_eq!(versions_of(&pieces, &f.old, &f.new), ["new", "new"]);
    assert_eq!(mixed(&pieces, &f.old, &f.new), 0);
    assert_eq!(asked(worker), [(1, 0), (2, 0), (2, 1)]);
    assert_eq!(
        refreshes(store),
        [format!("refresh {} expected=1", f.inode)]
    );

    // Stale again on the new version, before any piece: the error, after one refresh.
    let k = overwrite(store, worker, ds, "k.bin", 16, 16, 0);
    worker.fail(k.inode, 2, 0, FrameStatus::StaleVersion);
    let (pieces, error) = drain(&mut fs.open("/ds/k.bin").await.unwrap().read_stream(0, 16)).await;
    assert!(pieces.is_empty());
    assert!(matches!(error, Some(Error::StaleVersion(_))), "{error:?}");
    assert_eq!(asked(worker)[3..], [(1, 0), (2, 0)]);
    assert_eq!(refreshes(store).len(), 2);
}

#[tokio::test]
async fn a_stream_yields_one_piece_per_block_and_only_reads_what_is_asked_for() {
    let cluster = Cluster::start(1, workers(1), 16).await;
    let store = &cluster.meta[0];
    let worker = &cluster.workers[0];
    let ds = store.dir(ROOT_INODE_ID, "ds");
    let data = pattern(1, 20);
    let f = store.file(ds, "f.bin", MOUNT, "f.bin", 20, 8);
    worker.hold(f, 1, &data);
    let file = cluster.connect().await.open("/ds/f.bin").await.unwrap();

    // Block by block, and the next block is only read once its piece is asked for.
    let mut stream = file.read_stream(0, u64::MAX);
    assert_eq!(piece(&mut stream).await[..], data[..8]);
    assert_eq!(since(worker, 0), [(0, 0, 8)]);
    assert_eq!(piece(&mut stream).await[..], data[8..16]);
    assert_eq!(piece(&mut stream).await[..], data[16..20]);
    assert!(stream.next().await.is_none());
    assert_eq!(since(worker, 0), [(0, 0, 8), (1, 0, 8), (2, 0, 4)]);

    // Dropped after one piece: the rest is never read.
    let mut stream = file.read_stream(0, 20);
    assert_eq!(piece(&mut stream).await[..], data[..8]);
    drop(stream);
    assert_eq!(since(worker, 3), [(0, 0, 8)]);

    // A range across a block boundary: one piece per block it touches.
    let (pieces, error) = drain(&mut file.read_stream(3, 11)).await;
    assert!(error.is_none());
    assert_eq!(
        pieces,
        [
            Bytes::copy_from_slice(&data[3..8]),
            Bytes::copy_from_slice(&data[8..14])
        ]
    );
}

#[tokio::test]
async fn an_invalid_mount_comes_through_untouched() {
    let cluster = Cluster::start(1, workers(1), 16).await;
    let store = &cluster.meta[0];
    let worker = &cluster.workers[0];
    let ds = store.dir(ROOT_INODE_ID, "ds");
    let old = pattern(1, 16);
    let f = store.file(ds, "f.bin", MOUNT, "f.bin", 16, 8);
    worker.hold(f, 1, &old);
    worker.fail(f, 1, 0, FrameStatus::InvalidMount);
    let fs = cluster.connect().await;

    // Not a version problem: nothing is refreshed and nothing is tried twice.
    assert!(matches!(
        fs.read_all("/ds/f.bin").await,
        Err(Error::InvalidMount(_))
    ));
    assert_eq!(asked(worker), [(1, 0)]);
    assert!(refreshes(store).is_empty());
    let (pieces, error) = drain(&mut fs.open("/ds/f.bin").await.unwrap().read_stream(0, 16)).await;
    assert!(pieces.is_empty());
    assert!(matches!(error, Some(Error::InvalidMount(_))), "{error:?}");
    assert_eq!(asked(worker), [(1, 0), (1, 0)]);

    // The same when the mount is revoked after bytes went out, and for any other refusal.
    let g = store.file(ds, "g.bin", MOUNT, "g.bin", 16, 8);
    worker.hold(g, 1, &old);
    worker.fail(g, 1, 1, FrameStatus::InvalidMount);
    let (pieces, error) = drain(&mut fs.open("/ds/g.bin").await.unwrap().read_stream(0, 16)).await;
    assert_eq!(pieces, [Bytes::copy_from_slice(&old[..8])]);
    assert!(matches!(error, Some(Error::InvalidMount(_))), "{error:?}");
    let h = store.file(ds, "h.bin", MOUNT, "h.bin", 16, 8);
    worker.hold(h, 1, &old);
    worker.fail(h, 1, 0, FrameStatus::OutOfRange);
    assert!(matches!(
        fs.read_all("/ds/h.bin").await,
        Err(Error::OutOfRange(_))
    ));
    assert!(refreshes(store).is_empty());
}

// ---------------------------------------------------------------------------
// Cluster changes
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_worker_that_went_away_is_replaced_from_a_fresh_topology() {
    let cluster = Cluster::start(1, workers(2), 16).await;
    let store = &cluster.meta[0];
    let (gone, spare) = (&cluster.workers[0], &cluster.workers[1]);
    let ds = store.dir(ROOT_INODE_ID, "ds");
    // A file whose two blocks both sit on worker 1.
    let placements = Placements::build(16, &[1, 2], 1).unwrap();
    let f = inode_placed(&placements, 2, |primaries| primaries == [1, 1]);
    store.reserve_inodes_up_to(f);
    let data = pattern(1, 16);
    store.file(ds, "f.bin", MOUNT, "f.bin", 16, 8);
    for worker in &cluster.workers {
        worker.hold(f, 1, &data);
    }
    let fs = cluster.connect().await;
    assert_eq!(fs.read_all("/ds/f.bin").await.unwrap()[..], data[..]);
    assert_eq!((gone.requests().len(), spare.requests().len()), (2, 0));

    // Worker 1 is killed and the Master moves its slots to worker 2. The
    // pooled connection to worker 1 died with it.
    gone.stop();
    cluster
        .master
        .place(2, 16, &[(2, cluster.addresses[1].as_str())]);
    assert_eq!(fs.read_all("/ds/f.bin").await.unwrap()[..], data[..]);
    assert_eq!(spare.requests().len(), 2);
    assert_eq!(cluster.master.topology_calls(), 2);
    assert_eq!(fs.topology().slot_table().version(), 2);

    // Worker 2 goes too, with nobody to replace it: one refresh, one more
    // try, then the failure.
    spare.stop();
    assert!(matches!(fs.read_all("/ds/f.bin").await, Err(Error::Io(_))));
    assert_eq!(cluster.master.topology_calls(), 3);
    assert_eq!(spare.requests().len(), 2);
}

#[tokio::test]
async fn a_hung_worker_is_given_up_on_after_the_read_timeout() {
    let hung = MockWorker::silent();
    let cluster = Cluster::start(1, vec![hung.clone(), MockWorker::new()], 16).await;
    let config = ClientConfig {
        read_timeout_ms: 50,
        ..cluster.config.clone()
    };
    let store = &cluster.meta[0];
    let ds = store.dir(ROOT_INODE_ID, "ds");
    // A file whose two blocks both sit on the hung worker.
    let placements = Placements::build(16, &[1, 2], 1).unwrap();
    let f = inode_placed(&placements, 2, |primaries| primaries == [1, 1]);
    store.reserve_inodes_up_to(f);
    store.file(ds, "f.bin", MOUNT, "f.bin", 16, 8);
    let fs = CacheFileSystem::connect(config).await.unwrap();

    // The hung worker keeps its slots: the timeout is reported once it
    // passed, after the one repeat.
    let started = Instant::now();
    assert!(matches!(fs.read_all("/ds/f.bin").await, Err(Error::Io(_))));
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(hung.connections(), 2);
    assert_eq!(cluster.master.topology_calls(), 2);
}

#[tokio::test]
async fn readers_failing_on_one_worker_share_a_single_topology_reload() {
    let cluster = Cluster::start(1, vec![MockWorker::silent(), MockWorker::new()], 16).await;
    let config = ClientConfig {
        read_timeout_ms: 50,
        ..cluster.config.clone()
    };
    let store = &cluster.meta[0];
    let ds = store.dir(ROOT_INODE_ID, "ds");
    // A file whose two blocks both sit on the hung worker 1.
    let placements = Placements::build(16, &[1, 2], 1).unwrap();
    let f = inode_placed(&placements, 2, |primaries| primaries == [1, 1]);
    store.reserve_inodes_up_to(f);
    let data = pattern(1, 16);
    store.file(ds, "f.bin", MOUNT, "f.bin", 16, 8);
    cluster.workers[1].hold(f, 1, &data);
    let fs = CacheFileSystem::connect(config).await.unwrap();
    // Its slots moved on to worker 2. The readers only know the view from before.
    cluster
        .master
        .place(2, 16, &[(2, cluster.addresses[1].as_str())]);

    let mut readers = Vec::new();
    for _ in 0..16 {
        let fs = fs.clone();
        readers.push(tokio::spawn(async move { fs.read_all("/ds/f.bin").await }));
    }
    for reader in readers {
        assert_eq!(reader.await.unwrap().unwrap()[..], data[..]);
    }
    // Worker 2 served every block, and sixteen failures cost one `GetTopology`.
    assert_eq!(cluster.workers[1].requests().len(), 32);
    assert_eq!(cluster.master.topology_calls(), 2);
}

#[tokio::test]
async fn a_meta_store_that_stopped_answering_is_found_again_through_a_fresh_topology() {
    let cluster = Cluster::start(1, workers(1), 16).await;
    let store = &cluster.meta[0];
    let ds = store.dir(ROOT_INODE_ID, "ds");
    let f = store.file(ds, "f.bin", MOUNT, "f.bin", 1, 4);
    let fs = cluster.connect().await;
    assert_eq!(fs.stat("/ds/f.bin").await.unwrap().inode_id, f);

    // The shard answers nothing from now on, as one whose leader just moved.
    // Its range is re-routed to a successor holding the same tree.
    store.set_down();
    let successor = MockMetaStore::new();
    let ds2 = successor.dir(ROOT_INODE_ID, "ds");
    let f2 = successor.file(ds2, "f.bin", MOUNT, "f.bin", 1, 4);
    let (address, _server) = successor.serve().await;
    cluster.master.route(2, &[(0, u64::MAX, address)]);
    assert_eq!(fs.stat("/ds/f.bin").await.unwrap().inode_id, f2);
    assert_eq!(cluster.master.topology_calls(), 2);
    assert_eq!(
        successor.calls(),
        [
            format!("lookup {ROOT_INODE_ID} ds"),
            format!("lookup {ds2} f.bin"),
        ]
    );

    // The successor stops as well and the range is re-routed to nobody: one
    // refresh, one more try, then the failure.
    successor.set_down();
    cluster
        .master
        .route(3, &[(0, u64::MAX, dead_address().await)]);
    assert!(matches!(fs.stat("/ds/f.bin").await, Err(Error::Io(_))));
    assert_eq!(cluster.master.topology_calls(), 3);
}

#[tokio::test]
async fn every_call_goes_to_the_shard_serving_its_inode() {
    let cluster = Cluster::start(2, workers(1), 16).await;
    let (low, high) = (&cluster.meta[0], &cluster.meta[1]);
    // Inodes up to 100 live on the first shard, the rest on the second.
    let ds = low.dir(ROOT_INODE_ID, "ds");
    let f = low.file(ds, "f.bin", MOUNT, "f.bin", 1, 4);
    // A directory of the second shard, which the first shard knows too: its
    // parent is the root.
    low.dir_as(150, ROOT_INODE_ID, "big");
    high.dir_as(150, ROOT_INODE_ID, "big");
    high.reserve_inodes_up_to(101);
    let g = high.file(150, "g.bin", MOUNT, "g.bin", 1, 4);
    let fs = cluster.connect().await;

    assert_eq!(fs.stat("/ds/f.bin").await.unwrap().inode_id, f);
    assert_eq!(fs.stat("/big/g.bin").await.unwrap().inode_id, g);
    // A lookup goes to the shard of the directory it lists.
    assert_eq!(
        low.calls(),
        [
            format!("lookup {ROOT_INODE_ID} ds"),
            format!("lookup {ds} f.bin"),
            format!("lookup {ROOT_INODE_ID} big"),
        ]
    );
    assert_eq!(high.calls(), ["lookup 150 g.bin"]);

    // The same by inode id.
    assert_eq!(fs.getattr(f).await.unwrap().inode_id, f);
    assert_eq!(fs.getattr(150).await.unwrap().name, "big");
    assert_eq!(fs.read_dir(150).await.unwrap()[0].name, "g.bin");
    assert_eq!(fs.resolve_path("/").await.unwrap(), ROOT_INODE_ID);
    assert_eq!(
        low.calls()[3..],
        [format!("get_attr {f}"), format!("get_attr {ROOT_INODE_ID}")]
    );
    assert_eq!(
        high.calls()[1..],
        ["get_attr 150", "read_dir 150 limit=1000 token="]
    );
}

#[tokio::test]
async fn a_master_that_cannot_be_reached_fails_the_connect() {
    let config = ClientConfig {
        master_addr: dead_address().await,
        ..ClientConfig::default()
    };
    let error = CacheFileSystem::connect(config).await.err().unwrap();
    assert!(matches!(error, Error::Io(_)), "{error}");
    assert!(error.to_string().contains("master at"), "{error}");

    // An empty address is an argument error, not a connection failure.
    let config = ClientConfig {
        master_addr: String::new(),
        ..ClientConfig::default()
    };
    assert_eq!(
        CacheFileSystem::connect(config)
            .await
            .err()
            .unwrap()
            .to_string(),
        "invalid argument: master address `` is not valid: empty string"
    );
}

#[tokio::test]
async fn the_topology_is_reloaded_on_demand_and_slow_calls_time_out() {
    let cluster = Cluster::start(1, workers(1), 16).await;
    let store = &cluster.meta[0];
    let ds = store.dir(ROOT_INODE_ID, "ds");
    store.file(ds, "f.bin", MOUNT, "f.bin", 1, 4);
    let fs = cluster.connect().await;
    assert_eq!(fs.topology().slot_table().version(), 1);

    // On demand.
    cluster
        .master
        .place(2, 64, &[(1, cluster.addresses[0].as_str())]);
    assert_eq!(fs.topology().slot_table().version(), 1);
    fs.refresh_topology().await.unwrap();
    assert_eq!(fs.topology().slot_table().version(), 2);
    assert_eq!(fs.topology().slot_table().entries().len(), 64);
    assert_eq!(fs.topology().workers().count(), 1);
    assert_eq!(cluster.master.topology_calls(), 2);

    // A slow shard: a call gives up after the RPC timeout, and so does its one repeat.
    store.set_delay(Duration::from_secs(30));
    let config = ClientConfig {
        rpc_timeout_ms: 50,
        ..cluster.config.clone()
    };
    let fs = CacheFileSystem::connect(config).await.unwrap();
    let started = Instant::now();
    assert!(matches!(fs.stat("/ds/f.bin").await, Err(Error::Io(_))));
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(
        store
            .calls()
            .iter()
            .filter(|call| call.starts_with("lookup"))
            .count(),
        2
    );
}

// ---------------------------------------------------------------------------
// Mounts, imports, refreshes
// ---------------------------------------------------------------------------

#[tokio::test]
async fn mount_calls_reach_the_master_and_bring_no_credentials_back() {
    let cluster = Cluster::start(1, workers(1), 16).await;
    let fs = cluster.connect().await;
    let mount = MountConfig {
        endpoint: "https://s3.example.com".into(),
        region: "us-west-2".into(),
        bucket: "bucket".into(),
        prefix: "p/".into(),
        credentials: UfsCredentials::AccessKey {
            access_key_id: "AKIA_EXAMPLE".into(),
            secret_access_key: "s3cr3t".into(),
        },
        // 0 lets the Master pick its default.
        block_size: 0,
    };

    let ds = fs.create_mount("ds", &mount).await.unwrap();
    assert_eq!(
        ds,
        MountInfo {
            mount_id: 1,
            name: "ds".into(),
            endpoint: "https://s3.example.com".into(),
            region: "us-west-2".into(),
            bucket: "bucket".into(),
            prefix: "p/".into(),
            mount_rev: 1,
            block_size: DEFAULT_BLOCK_SIZE,
        }
    );
    // A taken name is an argument error.
    assert!(matches!(
        fs.create_mount("ds", &mount).await,
        Err(Error::InvalidArgument(_))
    ));

    let other = fs
        .create_mount(
            "other",
            &MountConfig {
                credentials: UfsCredentials::Anonymous,
                block_size: 64 * 1024,
                ..mount.clone()
            },
        )
        .await
        .unwrap();
    assert_eq!((other.mount_id, other.block_size), (2, 64 * 1024));
    assert_eq!(fs.list_mounts().await.unwrap(), [ds.clone(), other.clone()]);

    // Rotating credentials moves the mount on: workers refuse the old revision.
    let rotated = fs
        .update_mount_credentials(1, &UfsCredentials::Reference("vault://mounts/1".into()))
        .await
        .unwrap();
    assert_eq!((rotated.mount_id, rotated.mount_rev), (1, 2));

    fs.delete_mount(2).await.unwrap();
    assert!(matches!(fs.delete_mount(2).await, Err(Error::NotFound(_))));
    assert_eq!(
        fs.list_mounts().await.unwrap(),
        std::slice::from_ref(&rotated)
    );

    assert_eq!(
        cluster.master.calls(),
        [
            "create ds https://s3.example.com bucket/p/ region=us-west-2 block_size=0 access-key(AKIA_EXAMPLE)",
            "create ds https://s3.example.com bucket/p/ region=us-west-2 block_size=0 access-key(AKIA_EXAMPLE)",
            "create other https://s3.example.com bucket/p/ region=us-west-2 block_size=65536 anonymous",
            "list",
            "update 1 reference(vault://mounts/1)",
            "delete 2",
            "delete 2",
            "list",
        ]
    );
    // Nothing that came back holds the secret.
    assert!(!format!("{ds:?} {other:?} {rotated:?}").contains("s3cr3t"));
}

#[tokio::test]
async fn import_and_refresh_go_to_the_meta_store_with_the_arguments_given() {
    let cluster = Cluster::start(1, workers(1), 16).await;
    let store = &cluster.meta[0];
    let ds = store.dir(ROOT_INODE_ID, "ds");
    let f = store.file(ds, "f.bin", MOUNT, "f.bin", 16, 8);
    store.set_import_result(12, 3);
    let fs = cluster.connect().await;

    assert_eq!(
        fs.import(MOUNT, "train/part-0", false).await.unwrap(),
        ImportStats { files: 12, dirs: 3 }
    );
    assert_eq!(
        fs.import(MOUNT, "train", true).await.unwrap(),
        ImportStats { files: 12, dirs: 3 }
    );

    // An object that did not change keeps its version.
    let unchanged = fs.refresh(f, 1).await.unwrap();
    assert_eq!((unchanged.file_version, unchanged.size), (1, 16));
    // One that did moves on, for a caller holding the stored version.
    store.overwrite(f, 99);
    let refreshed = fs.refresh(f, 1).await.unwrap();
    assert_eq!(
        (
            refreshed.file_version,
            refreshed.size,
            refreshed.etag.as_str()
        ),
        (2, 99, format!("etag-{f}-2").as_str())
    );
    // A caller behind the stored version gets what is stored, not a newer
    // version still.
    store.overwrite(f, 123);
    assert_eq!(fs.refresh(f, 1).await.unwrap(), refreshed);
    assert_eq!(fs.refresh(f, 2).await.unwrap().size, 123);

    assert!(matches!(
        fs.refresh(9_999, 1).await,
        Err(Error::NotFound(_))
    ));
    assert_eq!(
        store.calls(),
        [
            "import 7 train/part-0 recursive=false".to_owned(),
            "import 7 train recursive=true".to_owned(),
            format!("refresh {f} expected=1"),
            format!("refresh {f} expected=1"),
            format!("refresh {f} expected=1"),
            format!("refresh {f} expected=2"),
            "refresh 9999 expected=1".to_owned(),
        ]
    );
}
