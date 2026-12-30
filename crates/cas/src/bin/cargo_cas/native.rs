//! A bundled Rust rlib already carries the native objects for downstream links.
//! Keep the original .a in the verified dependency snapshot. Only the sys crate
//! may need it again. Never give build.rs a shared path that it can overwrite.
use super::{Work, active, identity, policy_file, present, private, read, rocks, write};
use anyhow::{Context, Result, ensure};
use open_cas::{SnapshotFile, Store};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    env,
    fs::{self, File},
    io,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
};
const ARCHIVE: &str = "librocksdb.a";
const TICKET: &str = "native.json";
pub(super) const STORE: &str = "OPEN_CAS_NATIVE_STORE";

#[derive(Serialize, Deserialize)]
struct Ticket {
    snapshot: String,
    archive: PathBuf,
    original: SnapshotFile,
    rlib: PathBuf,
    bundled: SnapshotFile,
}

fn catalog(dir: &Path, name: &str) -> Result<PathBuf> {
    let root = dir.parent().unwrap().parent().unwrap();
    let digest = name
        .strip_prefix("deps-")
        .context("not a dependency snapshot")?;
    policy_file(root, digest)?;
    let base = root.join("native");
    private(&base)?;
    Ok(base.join(digest))
}

// GNU ar lists in archive order. Reject duplicate/ambiguous member names,
// unexpected layouts and thin archives. Hash all bytes, including boundaries.
fn objects(path: &Path, native: bool) -> Result<BTreeMap<String, blake3::Hash>> {
    let mut items = BTreeMap::new();
    rocks::members(path, |name, _, member| {
        ensure!(!native || name.ends_with(".o"), "not a native object");
        let hash = blake3::Hasher::new().update_reader(member)?.finalize();
        ensure!(
            items.insert(name.to_owned(), hash).is_none(),
            "ambiguous member"
        );
        Ok(())
    })?;
    ensure!(!items.is_empty(), "empty archive");
    Ok(items)
}

fn hash(path: &Path) -> Result<[u8; 32]> {
    Ok(blake3::Hasher::new()
        .update_reader(File::open(path)?)?
        .finalize()
        .into())
}

// Only called on first publication, under both the build and store locks.
pub(super) fn publish(db: &Store, name: &str, dir: &Path, out: &Path) -> Result<()> {
    ensure!(rocks::eligible(out), "unexpected RocksDB location");
    let target = dir.join("target");
    let rel = out.join(ARCHIVE);
    let path = target.join(&rel);
    ensure!(path.canonicalize()? == path, "unexpected archive link");
    let before = path.symlink_metadata()?;
    ensure!(
        before.is_file() && before.nlink() == 1,
        "archive already shared"
    );
    let mut files = db.files(name)?;
    let (_, original) = files
        .find(|(p, _)| *p == rel)
        .context("archive not cached")?;
    let mut libs = db.files(name)?.filter(|(p, _)| {
        active::eligible(p)
            && p.file_name()
                .and_then(|s| s.to_str())
                .is_some_and(|s| s.starts_with("liblibrocksdb_sys-") && s.ends_with(".rlib"))
    });
    let (rlib, bundled) = libs.next().context("no bundled RocksDB rlib")?;
    ensure!(libs.next().is_none(), "ambiguous RocksDB builds");
    let rpath = target.join(rlib);
    ensure!(
        hash(&rpath)? == bundled.id && hash(&path)? == original.id,
        "archive changed"
    );
    let native = objects(&path, true)?;
    let library = objects(&rpath, false)?;
    ensure!(
        native.iter().all(|(k, v)| library.get(k) == Some(v)),
        "native objects not bundled"
    );
    db.copy_file(name, &rel, &original, io::sink())?;
    let ticket = Ticket {
        snapshot: name.into(),
        archive: rel,
        original,
        rlib: rlib.to_owned(),
        bundled,
    };
    write(&catalog(dir, name)?, &ticket)?;
    write(&dir.join(TICKET), &ticket)?;
    let after = path.symlink_metadata()?;
    ensure!(
        before.ino() == after.ino()
            && before.dev() == after.dev()
            && before.ctime() == after.ctime()
            && before.ctime_nsec() == after.ctime_nsec(),
        "archive replaced"
    );
    fs::remove_file(path)?;
    eprintln!(
        "cargo-cas: native_bundled={} native_bytes={}",
        native.len(),
        before.len()
    );
    Ok(())
}

pub(super) fn seed(db: &Store, name: &str, dir: &Path) -> Result<Option<PathBuf>> {
    let catalog = catalog(dir, name)?;
    if !present(&catalog)? {
        return Ok(None);
    }
    let ticket: Ticket = read(&catalog)?;
    ensure!(
        ticket.snapshot == name
            && valid(&ticket.archive)
            && db
                .files(name)?
                .any(|(p, s)| p == ticket.archive && s == ticket.original)
            && db
                .files(name)?
                .any(|(p, s)| p == ticket.rlib && s == ticket.bundled),
        "native snapshot changed"
    );
    write(&dir.join(TICKET), &ticket)?;
    Ok(Some(ticket.archive))
}

fn valid(path: &Path) -> bool {
    path.file_name().is_some_and(|n| n == ARCHIVE) && path.parent().is_some_and(rocks::eligible)
}

pub(super) fn references(dir: &Path, name: &str) -> Result<bool> {
    let path = dir.join(TICKET);
    Ok(present(&path)? && read::<Ticket>(&path)?.snapshot == name)
}

pub(super) fn hydrate(store: &Path, dir: &Path, requested: Option<&Path>) -> Result<()> {
    let path = dir.join(TICKET);
    if !present(&path)? {
        return Ok(());
    }
    // Different rustc variants can share OUT_DIR. Do not take the parent
    // build lease (Cargo owns it). Recheck the ticket after serialization.
    let lock = File::options()
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join("native.lock"))?;
    lock.lock()?;
    if !present(&path)? {
        return Ok(());
    }
    let ticket: Ticket = read(&path)?;
    ensure!(valid(&ticket.archive), "invalid native ticket");
    let target = dir.join("target");
    let dest = target.join(&ticket.archive);
    let out = dest.parent().unwrap();
    if requested.is_some_and(|p| p != out) {
        return Ok(());
    }
    if present(out)? && !present(&dest)? {
        let work: Work = read(&dir.join("state.json"))?;
        ensure!(
            work.owned == Some(identity(&target)?) && out.canonicalize()? == out,
            "native target changed"
        );
        let db = Store::open(store, false)?;
        let mut tmp = tempfile::NamedTempFile::new_in(out)?;
        db.copy_file(
            &ticket.snapshot,
            &ticket.archive,
            &ticket.original,
            &mut tmp,
        )?;
        tmp.as_file()
            .set_permissions(fs::Permissions::from_mode(ticket.original.mode & 0o777))?;
        tmp.as_file().sync_all()?;
        tmp.persist_noclobber(&dest)?;
        File::open(out)?.sync_all()?;
        eprintln!("cargo-cas: native_restored=1");
    }
    // A completed rehydration or a new private build supersedes the ticket.
    fs::remove_file(path)?;
    Ok(())
}

fn needs_link(args: &[std::ffi::OsString]) -> bool {
    // With no --emit rustc defaults to link. Cargo normally uses --emit=...
    args.iter()
        .enumerate()
        .find_map(|(i, a)| {
            let flag = a.to_str()?;
            if flag == "--emit" {
                args.get(i + 1)?.to_str()
            } else {
                flag.strip_prefix("--emit=")
            }
        })
        .is_none_or(|emit| {
            emit.split(',')
                .any(|kind| kind == "link" || kind.starts_with("link="))
        })
}

pub(super) fn before_rustc(dir: &Path, args: &[std::ffi::OsString]) -> Result<()> {
    if args
        .windows(2)
        .any(|p| p[0] == "--crate-name" && p[1] == "librocksdb_sys")
        && needs_link(args)
        && let (Some(store), Some(out)) = (env::var_os(STORE), env::var_os("OUT_DIR"))
    {
        hydrate(Path::new(&store), dir, Some(Path::new(&out)))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;
    #[test]
    fn metadata_only_never_rehydrates() {
        assert!(!needs_link(&["--emit=dep-info,metadata".into()]));
        assert!(needs_link(&[
            "--emit".into(),
            "dep-info,metadata,link".into()
        ]));
        assert!(needs_link(&[]));
    }

    #[test]
    fn verify_native_objects_and_reject_ambiguous_names() {
        let tmp = tempfile::tempdir().unwrap();
        let obj = tmp.path().join("x.o");
        let archive = tmp.path().join("lib.a");
        let append = || {
            assert!(
                Command::new("ar")
                    .arg("qc")
                    .arg(&archive)
                    .arg(&obj)
                    .status()
                    .unwrap()
                    .success()
            )
        };
        fs::write(&obj, b"member bytes").unwrap();
        append();
        let members = objects(&archive, true).unwrap();
        assert_eq!(members["x.o"], blake3::hash(b"member bytes"));
        append();
        assert!(objects(&archive, true).is_err());
    }
    #[test]
    fn concurrent_restore_checks_identity_and_publishes_one_private_file() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let store = dir.join("store");
        let target = dir.join("target");
        let archive = PathBuf::from("debug/build/librocksdb-sys-0123456789abcdef/out/librocksdb.a");
        let dest = target.join(&archive);
        let out = dest.parent().unwrap();
        fs::create_dir_all(out).unwrap();
        fs::write(&dest, b"original archive").unwrap();
        Store::init(&store).unwrap();
        let mut db = Store::open(&store, true).unwrap();
        db.snapshot(
            "test",
            &target,
            &open_cas::Options {
                cdc: true,
                zstd: true,
            },
            true,
        )
        .unwrap();
        let (_, original) = db
            .files("test")
            .unwrap()
            .find(|(p, _)| *p == archive)
            .unwrap();
        drop(db);
        fs::remove_file(&dest).unwrap();
        let state = Work {
            parent: None,
            workspace: dir.to_owned(),
            policy: String::new(),
            used: 0,
            used_nanos: 0,
            pinned: false,
            owned: Some(identity(&target).unwrap()),
            successful: true,
            deps_ready: true,
            snapshot: None,
            logical_bytes: 0,
            retired: None,
        };
        write(&dir.join("state.json"), &state).unwrap();
        let mut ticket = Ticket {
            snapshot: "test".into(),
            archive,
            original,
            rlib: "unused".into(),
            bundled: original,
        };
        ticket.original.id[0] ^= 1;
        write(&dir.join(TICKET), &ticket).unwrap();
        assert!(hydrate(&store, dir, Some(out)).is_err());
        assert!(!dest.exists() && dir.join(TICKET).is_file());
        ticket.original = original;
        write(&dir.join(TICKET), &ticket).unwrap();
        hydrate(&store, dir, Some(dir)).unwrap();
        assert!(!dest.exists());
        let barrier = std::sync::Barrier::new(8);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    barrier.wait();
                    hydrate(&store, dir, Some(out)).unwrap();
                });
            }
        });
        assert_eq!(fs::read(&dest).unwrap(), b"original archive");
        assert_eq!(dest.metadata().unwrap().nlink(), 1);
        assert!(!dir.join(TICKET).exists());
    }
}
