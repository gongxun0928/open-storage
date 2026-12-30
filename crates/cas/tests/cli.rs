use std::{
    ffi::OsStr,
    fs,
    os::unix::{
        ffi::OsStrExt,
        fs::{MetadataExt, PermissionsExt, symlink},
    },
    path::Path,
    process::Command,
};

fn cli(dir: &Path) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_open-cas"));
    c.current_dir(dir).args(["--store", "store", "--jobs", "2"]);
    c
}
fn run(dir: &Path, args: &[&str]) -> String {
    let out = cli(dir).args(args).output().unwrap();
    assert!(
        out.status.success(),
        "{args:?} {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}
fn reject(dir: &Path, args: &[&str]) {
    let out = cli(dir).args(args).output().unwrap();
    assert_eq!(
        out.status.code(),
        Some(1),
        "{args:?} {}",
        String::from_utf8_lossy(&out.stderr)
    );
}
fn setup() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    run(dir.path(), &["init"]);
    fs::create_dir(dir.path().join("src")).unwrap();
    dir
}

#[test]
fn repeated_import_and_offline_repack_preserve_versions_and_inode_boundaries() {
    let temp = setup();
    let t = temp.path();
    fs::create_dir(t.join("src/empty")).unwrap();
    fs::write(t.join("src/zero"), []).unwrap();
    let file = t.join("src/a");
    let data = vec![b'A'; 200_000];
    fs::write(&file, &data).unwrap();
    fs::set_permissions(&file, fs::Permissions::from_mode(0o751)).unwrap();
    fs::hard_link(&file, t.join("src/linked")).unwrap();
    fs::write(t.join("src/copy"), &data).unwrap();
    let non_utf8 = OsStr::from_bytes(b"file-\xff");
    fs::write(t.join("src").join(non_utf8), &data).unwrap();
    symlink("../copy", t.join("src/empty/ref")).unwrap();
    let before = file.metadata().unwrap();
    assert!(run(t, &["snapshot", "z", "src"]).contains("added_pack_bytes=200000"));
    let id = blake3::hash(&data).to_string();
    assert_eq!(run(t, &["id", "z", "linked"]).trim(), id);
    assert!(run(t, &["snapshot", "a", "src", "--cdc"]).contains("added_pack_bytes=0\n"));
    fs::write(&file, b"new").unwrap();
    assert!(run(t, &["snapshot", "c", "src"]).contains("added_pack_bytes=3\n"));
    assert_eq!(run(t, &["list"]).lines().count(), 3);
    run(t, &["verify"]);
    run(t, &["repack", "new-store", "--cdc", "--zstd"]);
    assert!(t.join("new-store/a/data.pack").metadata().unwrap().len() < 1000);
    let out = Command::new(env!("CARGO_BIN_EXE_open-cas"))
        .current_dir(t)
        .args(["--store", "new-store", "restore", "z", "out"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let restored = t.join("out/a").metadata().unwrap();
    assert_eq!(restored.mode() & 0o777, 0o751);
    assert_eq!(restored.modified().unwrap(), before.modified().unwrap());
    assert_eq!(
        restored.ino(),
        t.join("out/linked").metadata().unwrap().ino()
    );
    assert_ne!(restored.ino(), t.join("out/copy").metadata().unwrap().ino());
    assert!(t.join("out/empty").is_dir());
    assert_eq!(fs::read(t.join("out/empty/ref")).unwrap(), data);
    assert_eq!(fs::read(t.join("out").join(non_utf8)).unwrap(), data);
    assert_eq!(fs::read(t.join("out/zero")).unwrap(), b"");
    fs::write(t.join("out/a"), b"independent").unwrap();
    assert_eq!(fs::read(t.join("out/copy")).unwrap(), data);
    run(t, &["restore", "c", "newer"]);
    assert_eq!(fs::read(t.join("newer/linked")).unwrap(), b"new");
    run(t, &["verify", "z"]);
}

#[test]
fn corruption_never_publishes_a_restore_or_a_repack() {
    let temp = setup();
    let t = temp.path();
    fs::write(t.join("src/data"), b"abc").unwrap();
    run(t, &["snapshot", "one", "src"]);
    run(t, &["snapshot", "two", "src"]);
    let pack = t.join("store/one/data.pack");
    fs::write(&pack, b"def").unwrap();
    for args in [
        &["verify", "two"][..],
        &["restore", "two", "out"],
        &["repack", "repacked", "--cdc"],
    ] {
        reject(t, args);
    }
    assert!(!t.join("out").exists() && !t.join("repacked").exists());
    fs::write(&pack, b"ab").unwrap();
    reject(t, &["verify"]);
    fs::write(&pack, b"abc").unwrap();
    fs::write(t.join("store/two/manifest"), [0; 50]).unwrap();
    reject(t, &["restore", "two", "out"]);
    assert!(!t.join("out").exists());
}

#[test]
fn disallow_overwrite_escapes_and_recursive_stores() {
    let temp = setup();
    let t = temp.path();
    reject(t, &["init"]);
    reject(t, &["snapshot", "../outside", "src"]);
    reject(t, &["snapshot", "nested", "."]);
    reject(t, &["snapshot", "nested", "store"]);
    symlink("../store", t.join("src/link")).unwrap();
    reject(t, &["snapshot", "s", "src"]);
    fs::remove_file(t.join("src/link")).unwrap();
    fs::create_dir(t.join("store/.stage-interrupted")).unwrap();
    run(t, &["snapshot", "s", "src"]);
    reject(t, &["snapshot", "s", "src"]);
    reject(t, &["restore", "s", "src"]);
    reject(t, &["restore", "s", "store/nested"]);
    reject(t, &["repack", "store"]);
    reject(t, &["verify", "missing"]);
}

#[test]
fn concurrent_processes_share_a_single_copy() {
    let temp = setup();
    let t = temp.path();
    fs::write(t.join("src/data"), [42; 10000]).unwrap();
    let children: Vec<_> = ["first", "second"]
        .map(|name| cli(t).args(["snapshot", name, "src"]).spawn().unwrap())
        .into();
    for mut child in children {
        assert!(child.wait().unwrap().success());
    }
    assert!(run(t, &["stats"]).contains("pack_bytes=10000\n"));
    run(t, &["verify"]);
}

#[test]
fn cdc_reuses_chunks_after_an_insertion_across_read_windows() {
    let temp = setup();
    let t = temp.path();
    let mut bytes = vec![0; (9 << 20) + 7];
    blake3::Hasher::new().finalize_xof().fill(&mut bytes);
    fs::write(t.join("src/large"), &bytes).unwrap();
    run(t, &["snapshot", "v1", "src", "--cdc"]);
    bytes.splice(11002..11002, [9; 4096]);
    fs::write(t.join("src/large"), &bytes).unwrap();
    run(t, &["snapshot", "v2", "src", "--cdc"]);
    assert!(t.join("store/v2/data.pack").metadata().unwrap().len() < 1 << 20);
    run(t, &["restore", "v2", "out"]);
    assert_eq!(fs::read(t.join("out/large")).unwrap(), bytes);
    assert_eq!(
        run(t, &["id", "v2", "large"]).trim(),
        blake3::hash(&bytes).to_string()
    );
}

#[test]
fn appended_history_reuses_prefix_and_shared_attachments() {
    let temp = setup();
    let t = temp.path();
    let mut log = Vec::new();
    for i in 0..50_000 {
        log.extend_from_slice(format!("{{\"event\":{i},\"text\":\"compile\"}}\n").as_bytes());
    }
    let history = t.join("src/session.jsonl");
    fs::write(&history, &log).unwrap();
    fs::write(t.join("src/image"), [42; 500_000]).unwrap();
    run(t, &["snapshot", "before", "src", "--cdc"]);
    let before_len = log.len();
    log.extend_from_slice(b"{\"event\":50000,\"text\":\"done\"}\n");
    fs::write(&history, &log).unwrap();
    fs::rename(t.join("src/image"), t.join("src/moved")).unwrap();
    run(t, &["snapshot", "after", "src", "--cdc"]);
    let added = t.join("store/after/data.pack").metadata().unwrap().len();
    assert!(added <= (256 << 10) + (log.len() - before_len) as u64);
    assert_eq!(
        run(t, &["id", "before", "image"]),
        run(t, &["id", "after", "moved"])
    );
    for (name, len) in [("before", before_len), ("after", log.len())] {
        run(t, &["restore", name, name]);
        assert_eq!(
            fs::read(t.join(name).join("session.jsonl")).unwrap(),
            &log[..len]
        );
    }
}

#[test]
fn incremental_checks_identity_ctime_and_directory_membership() {
    let temp = setup();
    let t = temp.path();
    let file = t.join("src/log");
    fs::write(&file, b"old").unwrap();
    let mtime = file.metadata().unwrap().modified().unwrap();
    fs::write(t.join("src/unchanged"), [1; 4096]).unwrap();
    assert!(run(t, &["snapshot", "base", "src"]).contains("hashed_bytes=4099"));
    assert!(
        run(t, &["snapshot", "hit", "src"])
            .contains("hashed_files=0 reused_files=2 hashed_bytes=0")
    );
    // Same length, same mtime. The change must still be detected.
    std::thread::sleep(std::time::Duration::from_millis(20));
    fs::write(&file, b"new").unwrap();
    fs::File::open(&file).unwrap().set_modified(mtime).unwrap();
    assert!(
        run(t, &["snapshot", "edit", "src"])
            .contains("hashed_files=1 reused_files=1 hashed_bytes=3")
    );
    assert_ne!(
        run(t, &["id", "base", "log"]),
        run(t, &["id", "edit", "log"])
    );
    assert!(run(t, &["snapshot", "full", "src", "--full"]).contains("hashed_bytes=4099"));
    fs::rename(file, t.join("src/newname")).unwrap();
    fs::remove_file(t.join("src/unchanged")).unwrap();
    run(t, &["snapshot", "moved", "src"]);
    run(t, &["restore", "moved", "out"]);
    assert_eq!(fs::read(t.join("out/newname")).unwrap(), b"new");
    assert!(!t.join("out/unchanged").exists() && !t.join("out/log").exists());
}

#[test]
fn gc_collects_only_unreferenced_data_and_preserves_shared_recipes() {
    let temp = setup();
    let t = temp.path();
    fs::write(t.join("src/shared"), [8; 2048]).unwrap();
    fs::write(t.join("src/old"), [1; 8192]).unwrap();
    run(t, &["snapshot", "one", "src"]);
    fs::remove_file(t.join("src/old")).unwrap();
    fs::write(t.join("src/new"), [3; 31]).unwrap();
    run(t, &["snapshot", "two", "src"]);
    run(t, &["delete", "one"]);
    reject(t, &["snapshot", "one", "src"]);
    reject(t, &["restore", "one", "out"]);
    reject(t, &["delete", "one"]);
    assert!(run(t, &["stats"]).contains("reclaimable_pack_bytes=8192"));
    run(t, &["verify", "two"]);
    run(t, &["gc"]);
    assert!(run(t, &["stats"]).contains("pack_bytes=2079\n"));
    run(t, &["restore", "two", "out"]);
    assert_eq!(fs::read(t.join("out/shared")).unwrap(), [8; 2048]);
    assert!(run(t, &["snapshot", "one", "src"]).contains("hashed_files=0"));
    run(t, &["delete", "two"]);
    run(t, &["gc", "--background"]);
    assert!(run(t, &["wait"]).contains("done gc"));
    run(t, &["verify", "one"]);
    run(t, &["delete", "one"]);
    run(t, &["gc"]);
    assert!(run(t, &["stats"]).contains("unique_files=0 unique_blocks=0"));
    run(t, &["snapshot", "fresh", "src"]);
    run(t, &["verify"]);
}

#[test]
fn background_compaction_preserves_ids_and_scan_stamps() {
    let temp = setup();
    let t = temp.path();
    let data = vec![b'A'; 2 << 20];
    fs::write(t.join("src/log"), &data).unwrap();
    run(t, &["snapshot", "first", "src"]);
    let id = run(t, &["id", "first", "log"]);
    run(t, &["compact", "--background"]);
    assert!(run(t, &["wait"]).contains("done compact"));
    assert!(
        t.join("store/.live/first/data.pack")
            .metadata()
            .unwrap()
            .len()
            < 1024
    );
    assert_eq!(run(t, &["id", "first", "log"]), id);
    assert!(run(t, &["snapshot", "second", "src"]).contains("hashed_bytes=0"));
    run(t, &["delete", "first"]);
    run(t, &["gc"]);
    run(t, &["restore", "second", "out"]);
    assert_eq!(fs::read(t.join("out/log")).unwrap(), data);
}

#[test]
fn failed_maintenance_never_replaces_the_current_generation() {
    let temp = setup();
    let t = temp.path();
    fs::write(t.join("src/a"), b"abc").unwrap();
    run(t, &["snapshot", "v1", "src"]);
    run(t, &["snapshot", "v2", "src"]);
    run(t, &["delete", "v1"]);
    let data = t.join("store/.deleted-v1/data.pack");
    fs::write(&data, b"bad").unwrap();
    reject(t, &["gc"]);
    run(t, &["compact", "--background"]);
    reject(t, &["wait"]);
    assert!(!t.join("store/.live").exists());
    fs::write(data, b"abc").unwrap();
    run(t, &["verify", "v2"]);
}
