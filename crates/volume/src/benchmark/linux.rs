use crate::Volume;
use anyhow::{Result, ensure};
use rustix::fs::{Advice, fadvise};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process::Command,
};

pub(super) fn copy(template: &Path, path: &Path) -> Result<()> {
    ensure!(!path.try_exists()? && template.join("VOLUME").is_file());
    // No reflink or hardlink sharing. All measurements mutate disposable copies.
    ensure!(
        Command::new("cp")
            .args(["-R", "--reflink=never", "--"])
            .arg(template)
            .arg(path)
            .status()?
            .success()
    );
    Ok(())
}

pub(super) fn segment(v: &Volume, id: u64) -> PathBuf {
    v.disk
        .root
        .join(format!("segments/{:02x}/{id:016x}.seg", id as u8))
}

pub(super) fn cache(v: &Volume, mode: &str) -> Result<Value> {
    if mode == "na" {
        return Ok(Value::Null);
    }
    let mut cmd = Command::new("fincore");
    cmd.args(["-n", "-b", "-o", "RES,SIZE", "--"]);
    for s in v.segments() {
        let path = segment(v, s.id);
        let mut f = File::open(&path)?;
        f.sync_all()?;
        match mode {
            "cold_start" => fadvise(&f, 0, None, Advice::DontNeed)?,
            "warm" => {
                std::io::copy(&mut f, &mut std::io::sink())?;
            }
            _ => anyhow::bail!("invalid cache mode"),
        }
        cmd.arg(path);
    }
    let output = cmd.output()?;
    ensure!(
        output.status.success(),
        "fincore failed: {:?}",
        output.stderr
    );
    let mut resident = 0;
    let mut total = 0;
    let mut n = 0;
    for line in std::str::from_utf8(&output.stdout)?.lines() {
        let row: Vec<_> = line
            .split_whitespace()
            .map(str::parse::<u64>)
            .collect::<Result<_, _>>()?;
        ensure!(row.len() == 2);
        resident += row[0];
        total += row[1];
        n += 1;
    }
    ensure!(n == v.segments().len() && total > 0);
    let valid = if mode == "warm" {
        resident * 100 >= total * 99
    } else {
        resident == 0
    };
    Ok(json!({"resident":resident,"total":total,"valid":valid}))
}

pub(super) fn space(v: &Volume) -> Result<Value> {
    let mut segments = std::collections::BTreeMap::new();
    for s in v.segments() {
        let m = fs::metadata(segment(v, s.id))?;
        segments.insert(s.id, [m.len(), m.blocks() * 512]);
    }
    let mut meta = 0;
    for e in fs::read_dir(v.disk.root.join("meta"))? {
        meta += e?.metadata()?.blocks() * 512;
    }
    Ok(json!({"segments":segments,"meta_allocated":meta,"available":v.disk.available()?}))
}

pub(super) fn fingerprint(v: &Volume) -> Result<String> {
    let mut h = Sha256::new();
    for entry in v.db.iterator(rocksdb::IteratorMode::Start) {
        let (k, val) = entry?;
        for bytes in [k, val] {
            h.update((bytes.len() as u64).to_be_bytes());
            h.update(bytes);
        }
    }
    Ok(format!("{:x}", h.finalize()))
}

pub(super) fn host(path: &Path) -> Result<Value> {
    let dev = fs::metadata(path)?.dev();
    let device = format!(
        "/sys/dev/block/{}:{}/stat",
        rustix::fs::major(dev),
        rustix::fs::minor(dev)
    );
    let raw = fs::read_to_string("/proc/self/stat")?;
    let fields: Vec<_> = raw.rsplit_once(')').unwrap().1.split_whitespace().collect();
    let ticks = fields[11].parse::<u64>()? + fields[12].parse::<u64>()?;
    let io = fs::read_to_string("/proc/self/io")?;
    let rss = fs::read_to_string("/proc/self/status")?
        .lines()
        .find(|l| l.starts_with("VmHWM:"))
        .unwrap_or("")
        .to_owned();
    Ok(json!({"cpu_ticks":ticks,"io":io,"peak_rss":rss,"disk":fs::read_to_string(device).ok()}))
}

// Different formats cannot share a physical template. Compare all logical
// decisions and the exact slot assignments, excluding format-specific offsets.
pub(super) fn logical_fingerprint(v: &Volume) -> Result<String> {
    let c = v.catalog.read();
    let mut h = Sha256::new();
    h.update(bincode::serialize(&(
        &c.header,
        c.manifest(),
        &c.pending,
        &c.job,
        &c.queue,
    ))?);
    for s in c.segments.values() {
        h.update(bincode::serialize(&(
            s.id,
            s.domain,
            s.state,
            s.dedicated,
            s.slots,
            s.live,
            s.live_bytes,
            &s.dead,
        ))?);
    }
    for (a, l) in &c.index {
        h.update(bincode::serialize(&(a, l.sid, l.slot, l.size))?);
    }
    Ok(format!("{:x}", h.finalize()))
}
