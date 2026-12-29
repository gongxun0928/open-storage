use super::*;

#[test]
fn cached_active_reader_tracks_new_records_and_drops_before_unlink() -> Result<()> {
    let root = tempdir()?;
    let v = Volume::format(root.path(), ticket(1).session)?;
    let first = v.seal(ticket(1), b"abc")?;
    let old = v.pin(first)?;
    let held = Arc::downgrade(old.file.as_ref().unwrap());
    let mut next = ticket(2);
    next.object.sha256 = Sha256::digest(b"xyz").into();
    let second = v.seal(next, b"xyz")?;
    {
        let newer = v.pin(second)?;
        assert!(Arc::ptr_eq(
            old.file.as_ref().unwrap(),
            newer.file.as_ref().unwrap()
        ));
        assert_eq!(newer.read()?, b"xyz");
        assert_eq!(old.read()?, b"abc");
    }
    v.close_active()?;
    v.compact(&[1])?;
    assert!(v.reap()?.is_empty());
    assert_eq!(v.read(first)?, b"abc");
    assert_eq!(v.read(second)?, b"xyz");
    assert_eq!(old.read()?, b"abc");
    drop(old);
    assert!(held.upgrade().is_some());
    assert_eq!(v.reap()?, [1]);
    assert!(held.upgrade().is_none());
    v.scrub()
}

#[test]
fn eviction_cannot_revoke_a_pin_or_keep_an_unpinned_file_alive() -> Result<()> {
    let root = tempdir()?;
    let v = Volume::format(root.path(), ticket(1).session)?;
    let first = v.seal(ticket(1), b"abc")?;
    let pinned = v.pin(first)?;
    let held = Arc::downgrade(pinned.file.as_ref().unwrap());
    v.close_active()?;
    for id in 2..=129 {
        let r = v.seal(ticket(id), b"abc")?;
        v.close_active()?;
        assert_eq!(v.read(r)?, b"abc");
    }
    assert_eq!(pinned.read()?, b"abc");
    drop(pinned);
    assert!(held.upgrade().is_none());
    assert_eq!(v.read(first)?, b"abc");
    Ok(())
}

#[test]
fn cached_reader_cannot_hide_damage_or_disappearance() -> Result<()> {
    for damage in [
        "page",
        "record",
        "header_eof",
        "body_eof",
        "body",
        "missing",
        "replaced",
        "symlink",
    ] {
        let root = tempdir()?;
        let v = Volume::format(root.path(), ticket(1).session)?;
        let r = v.seal(ticket(1), b"abc")?;
        assert_eq!(v.read(r)?, b"abc");
        let path = segment(root.path(), 1);
        let file = fs::OpenOptions::new().write(true).open(&path)?;
        let record = format::PAGE as u64 + 64;
        match damage {
            "page" => file.write_all_at(b"!", 1024)?,
            "record" => file.write_all_at(b"!", record + 120)?,
            "header_eof" => file.set_len(record + 1)?,
            "body_eof" => file.set_len(record + 128 + 1)?,
            "body" => file.write_all_at(b"!", record + 128 + 2)?,
            "missing" => fs::remove_file(&path)?,
            "replaced" => {
                // Even an exact copy has a different inode.
                let other = root.path().join("other");
                fs::copy(&path, &other)?;
                fs::rename(other, &path)?;
            }
            "symlink" => {
                let parent = path.parent().unwrap();
                let other = root.path().join("moved");
                fs::rename(parent, &other)?;
                std::os::unix::fs::symlink(other, parent)?;
            }
            _ => unreachable!(),
        }
        assert!(v.read_range(r, 0..1).is_err(), "{damage}");
        assert!(v.is_fenced(), "{damage}");
        assert_eq!(v.segments()[0].pins, 0, "{damage}");
    }
    Ok(())
}

#[test]
fn digest_reuse_preserves_the_v2_manifest_at_block_boundaries() -> Result<()> {
    for n in [1, 1024, BLOCK - 1, BLOCK, BLOCK + 1, 2 * BLOCK] {
        let mut data = vec![42; n];
        data[n - 1] = 19;
        let mut obj = ticket(1).object;
        obj.len = n as u32;
        obj.sha256 = Sha256::digest(&data).into();
        let mut expected = Sha256::new()
            .chain_update(b"OVBLOCK1")
            .chain_update((n as u64).to_be_bytes())
            .chain_update((BLOCK as u32).to_be_bytes())
            .chain_update((n.div_ceil(BLOCK) as u32).to_be_bytes());
        for (i, block) in data.chunks(BLOCK).enumerate() {
            expected.update((i as u32).to_be_bytes());
            expected.update((block.len() as u32).to_be_bytes());
            expected.update(Sha256::digest(block));
        }
        let proof = Content::verify(obj, &data)?;
        assert_eq!(proof.block_root, Hash::from(expected.finalize()));
        data[n - 1] ^= 1;
        assert!(Content::verify(obj, &data).is_err());
    }
    Ok(())
}

#[test]
fn reopened_page_hash_is_the_original_seed_not_the_chain_tip() -> Result<()> {
    let root = tempdir()?;
    let t = ticket(1);
    let v = Volume::format(root.path(), t.session)?;
    v.seal(t, b"abc")?;
    v.close_active()?;
    drop(v);

    let v = Volume::open(root.path(), expected_mount(t)?)?;
    let mut page = [0; format::PAGE];
    let path = segment(root.path(), 1);
    fs::File::open(&path)?.read_exact_at(&mut page, 0)?;
    let hash = Hash::from(Sha256::digest(&page[..format::PAGE - 32]));
    {
        let c = v.catalog.read();
        let seg = &c.segments[&1];
        assert_eq!(seg.page_hash, hash);
        assert_ne!(seg.chain, hash);
    }
    let r = v.receipt(t.object.allocation)?;
    // Damage the header before this mount has opened its first cached reader.
    fs::OpenOptions::new()
        .write(true)
        .open(path)?
        .write_all_at(&[hash[0] ^ 1], (format::PAGE - 32) as u64)?;
    assert!(v.read(r).is_err());
    assert!(v.is_fenced());
    assert_eq!(v.segments()[0].pins, 0);
    Ok(())
}
