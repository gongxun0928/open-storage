//! One immutable ordered set of allocations and one decision per build.
//! Publication changes only the decision and the build head. The volume
//! inventory projects members through their owner's decision on remount.
use super::*;
use open_proto::native::{MAX_BUILD_FILES, build_digest, valid_id, valid_spec};

const STATE: &[u8] = b"native/v1/build/state/";
const CURRENT: &[u8] = b"native/v1/build/head/";
const FILES: &[u8] = b"native/v1/build/files/";
const OWNER: &[u8] = b"native/v1/build/owner/";

pub(super) fn member(put: Put, issue: u64) -> Record {
    Record {
        block_root: block_root(&put),
        put: Some(put),
        issue,
        phase: Phase::BuildMember as i32,
    }
}

pub(super) fn state(db: &dyn ReadView, id: &[u8], mount: u64) -> io::Result<Option<BuildState>> {
    let Some(mut row) = fetch::<BuildState>(db, &[STATE, id].concat())? else {
        return Ok(None);
    };
    if !row
        .spec
        .as_ref()
        .is_some_and(|s| valid_spec(s) && s.build_id == id)
        || row.issue == 0
        || row.issue > mount
        || row.digest.len() != 32
        || !(1..=MAX_BUILD_FILES).contains(&(row.count as usize))
        || !matches!(
            row.phase(),
            Phase::Pending | Phase::Published | Phase::Rejected | Phase::Cancelled
        )
    {
        return Err(io::Error::other("invalid build decision"));
    }
    if row.phase() == Phase::Pending && row.issue < mount {
        row.set_phase(Phase::Cancelled);
    }
    Ok(Some(row))
}

pub(super) fn head(db: &dyn ReadView, name: &str, mount: u64) -> io::Result<Option<BuildState>> {
    let Some(id) = db.get(&[CURRENT, name.as_bytes()].concat())? else {
        return Ok(None);
    };
    let row = state(db, &id, mount)?.ok_or_else(|| io::Error::other("dangling build head"))?;
    if row.phase() != Phase::Published || row.spec.as_ref().unwrap().name != name {
        return Err(io::Error::other("inconsistent build head"));
    }
    Ok(Some(row))
}

fn revision(db: &dyn ReadView, name: &str, mount: u64) -> io::Result<u64> {
    Ok(head(db, name, mount)?.map_or(0, |v| v.spec.unwrap().expected_revision + 1))
}

pub(super) fn begin(
    db: &dyn ReadView,
    batch: &mut Records,
    session: VolumeSession,
    manifest: BuildManifest,
) -> io::Result<Outcome> {
    let Some(digest) = build_digest(&manifest) else {
        return reject("invalid build manifest");
    };
    let spec = manifest.spec.unwrap();
    let id = spec.build_id.as_slice();
    if let Some(prior) = state(db, id, session.mount)? {
        if prior.digest != digest {
            return reject("build ID reused with different manifest");
        }
        return ok(Answer::Build(prior, session));
    }
    if revision(db, &spec.name, session.mount)? != spec.expected_revision {
        return reject("build revision changed");
    }
    let count = manifest.files.len() as u32;
    let mut ids = Vec::with_capacity(manifest.files.len() * 16);
    let keys: Vec<_> = manifest
        .files
        .iter()
        .map(|p| [OPS, &p.request_id].concat())
        .collect();
    let prior = db.multi_get(&keys)?;
    if prior.len() != keys.len() {
        return Err(io::Error::other("incomplete allocation lookup"));
    }
    for (file, existing) in manifest.files.iter().zip(prior) {
        if let Some(value) = existing {
            checked(decode(&value)?, &file.request_id, session.mount)?;
            return reject("build member allocation already consumed");
        }
        ids.extend_from_slice(&file.request_id);
    }
    // Install ownership and every member before issuing any write capabilities.
    for (file, key) in manifest.files.into_iter().zip(keys) {
        batch.insert([OWNER, &file.request_id].concat(), id.to_vec());
        batch.insert(key, encode(&member(file, session.mount))?);
    }
    batch.insert([FILES, id].concat(), ids);
    let decision = BuildState {
        count,
        digest,
        issue: session.mount,
        phase: Phase::Pending as i32,
        spec: Some(spec),
    };
    batch.insert(
        [STATE, decision.spec.as_ref().unwrap().build_id.as_slice()].concat(),
        encode(&decision)?,
    );
    ok(Answer::Build(decision, session))
}

pub(super) fn decide(
    db: &dyn ReadView,
    batch: &mut Records,
    session: VolumeSession,
    id: Vec<u8>,
    digest: Vec<u8>,
    publish: bool,
) -> io::Result<Outcome> {
    let Some(mut row) = state(db, &id, session.mount)? else {
        return reject("unknown build");
    };
    if !valid_id(&id) || row.digest != digest || row.issue != session.mount {
        return reject("stale build or manifest mismatch");
    }
    if row.phase() == Phase::Pending {
        let spec = row.spec.as_ref().unwrap();
        let phase = if !publish {
            Phase::Cancelled
        } else if revision(db, &spec.name, session.mount)? != spec.expected_revision {
            // Record a final failure even if a later request changes the head.
            Phase::Rejected
        } else {
            batch.insert([CURRENT, spec.name.as_bytes()].concat(), id.clone());
            Phase::Published
        };
        row.set_phase(phase);
        batch.insert([STATE, &id].concat(), encode(&row)?);
    }
    ok(Answer::Build(row, session))
}

pub(super) fn files(db: &dyn ReadView, row: &BuildState) -> io::Result<Vec<Put>> {
    let spec = row.spec.as_ref().unwrap();
    let ids = db
        .get(&[FILES, &spec.build_id].concat())?
        .ok_or_else(|| io::Error::other("missing build index"))?;
    if ids.len() != row.count as usize * 16 {
        return Err(io::Error::other("incomplete build index"));
    }
    let ids = ids.as_chunks::<16>().0;
    let mut keys = Vec::with_capacity(2 * ids.len());
    for id in ids {
        keys.push([OPS, id].concat());
        keys.push([OWNER, id].concat());
    }
    let values = db.multi_get(&keys)?;
    if values.len() != keys.len() {
        return Err(io::Error::other("incomplete build lookup"));
    }
    let mut files = Vec::with_capacity(ids.len());
    for (id, pair) in ids.iter().zip(values.as_chunks::<2>().0) {
        let bytes = pair[0]
            .as_deref()
            .ok_or_else(|| io::Error::other("missing build member"))?;
        let item = checked(decode(bytes)?, id, row.issue)?;
        if item.phase() != Phase::BuildMember
            || item.issue != row.issue
            || pair[1].as_ref() != Some(&spec.build_id)
        {
            return Err(io::Error::other("inconsistent build membership"));
        }
        files.push(item.put.unwrap());
    }
    let manifest = BuildManifest {
        spec: Some(spec.clone()),
        files,
    };
    if build_digest(&manifest).as_ref() != Some(&row.digest) {
        return Err(io::Error::other("build digest mismatch"));
    }
    Ok(manifest.files)
}

pub(super) fn project(db: &dyn ReadView, record: &mut Record, mount: u64) -> io::Result<()> {
    let id = &record.put.as_ref().unwrap().request_id;
    let owner = db
        .get(&[OWNER, id].concat())?
        .ok_or_else(|| io::Error::other("missing build owner"))?;
    let row =
        state(db, &owner, mount)?.ok_or_else(|| io::Error::other("missing build decision"))?;
    if record.issue != row.issue || row.phase() == Phase::Pending {
        return Err(io::Error::other("unresolved build at frozen mount"));
    }
    record.set_phase(row.phase());
    Ok(())
}

// Recovery already visits every allocation. Check the other direction as
// well, so loss of a member row cannot shrink the required inventory.
pub(super) fn audit(db: &dyn ReadView, mount: u64) -> io::Result<()> {
    let mut start = STATE.to_vec();
    loop {
        let rows = db.scan(&start, STATE, PAGE)?;
        if rows.is_empty() {
            return Ok(());
        }
        for key in rows.keys() {
            let row = state(db, &key[STATE.len()..], mount)?
                .ok_or_else(|| io::Error::other("lost build decision"))?;
            files(db, &row)?;
            start = key.clone();
            start.push(0);
        }
    }
}
