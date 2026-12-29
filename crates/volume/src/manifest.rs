//! Offline admission check for a torn MANIFEST tail. RocksDB 11.8.1 can
//! accept the complete prefix even with AbsoluteConsistency (a WAL option).
//! Scope: db/log_format.h and VersionSet::CreateManifestWriter's plain,
//! uncompressed, non-recycled log. RocksDB still checks CRCs and VersionEdits.
//! Never repair, truncate or choose a different descriptor here.
use anyhow::{Context, Result, bail, ensure};
use rustix::fs::{Mode, OFlags, openat};
use std::{fs::File, io::Read, path::Path};

const BLOCK: usize = 32768;
const HEADER: usize = 7;

fn regular(dir: &File, name: &str) -> Result<File> {
    let f: File = openat(
        dir,
        name,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK,
        Mode::empty(),
    )?
    .into();
    ensure!(f.metadata()?.is_file(), "expected a regular file");
    Ok(f)
}

pub(super) fn check(meta: &Path) -> Result<()> {
    let dir = File::open(meta)?;
    let mut current = String::new();
    regular(&dir, "CURRENT")?
        .take(64)
        .read_to_string(&mut current)?;
    let name = current.strip_suffix('\n').context("incomplete CURRENT")?;
    let number = name.strip_prefix("MANIFEST-").context("invalid CURRENT")?;
    ensure!(
        (1..=20).contains(&number.len()) && number.bytes().all(|b| b.is_ascii_digit()),
        "invalid MANIFEST number"
    );
    let f = regular(&dir, name)?;
    let size = f.metadata()?.len();
    framing(f, size)
}

fn framing(mut input: impl Read, mut remaining: u64) -> Result<()> {
    ensure!(remaining > 0, "empty MANIFEST");
    let mut buf = [0u8; BLOCK];
    let mut fragmented = false;
    while remaining > 0 {
        let n = remaining.min(BLOCK as u64) as usize;
        input.read_exact(&mut buf[..n])?;
        remaining -= n as u64;
        let mut bytes = &buf[..n];
        while !bytes.is_empty() {
            if bytes.len() < HEADER {
                // The writer pads only the last 1..6 bytes of a full block.
                ensure!(
                    n == BLOCK && bytes.iter().all(|&b| b == 0),
                    "torn MANIFEST header"
                );
                break;
            }
            let length = u16::from_le_bytes([bytes[4], bytes[5]]) as usize;
            let kind = bytes[6];
            bytes = bytes.get(HEADER + length..).context("torn MANIFEST body")?;
            fragmented = match (fragmented, kind) {
                (false, 1) | (true, 4) => false, // FULL or LAST
                (false, 2) | (true, 3) => true,  // FIRST or MIDDLE
                _ => bail!("invalid MANIFEST fragment sequence"),
            };
            if fragmented {
                ensure!(bytes.is_empty() && n == BLOCK, "short MANIFEST fragment");
            }
        }
    }
    ensure!(!fragmented, "missing MANIFEST continuation");
    Ok(())
}

#[test]
fn multi_block_descriptor_boundaries() -> Result<()> {
    fn record(kind: u8, n: usize) -> Vec<u8> {
        let mut b = vec![0; HEADER + n];
        b[4..6].copy_from_slice(&(n as u16).to_le_bytes());
        b[6] = kind;
        b
    }
    let mut data = record(1, BLOCK - HEADER - 3);
    data.extend([0; 3]);
    data.extend(record(2, BLOCK - HEADER));
    data.extend(record(3, BLOCK - HEADER));
    data.extend(record(4, 12));
    framing(&data[..], data.len() as u64)?;
    for len in [
        0,
        BLOCK - 1,
        2 * BLOCK,
        3 * BLOCK,
        3 * BLOCK + 2,
        data.len() - 1,
    ] {
        assert!(framing(&data[..len], len as u64).is_err());
    }
    data[BLOCK - 1] = 1;
    assert!(framing(&data[..], data.len() as u64).is_err());
    Ok(())
}
