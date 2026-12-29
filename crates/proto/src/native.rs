//! Shared P0 wire invariants. Trusted local endpoints share a separate
//! signing key. A client never receives this key or the node credential.
use crate::rpc::pb::native::v1::{
    BuildManifest, BuildSpec, Phase, Plan, Proof, Put, Record, Reservation,
};
use open_common::config::InternalToken;
use prost::Message;
use ring::{digest, hmac};
use sha2::{Digest, Sha256};

pub const MAX_BODY: usize = 2 << 20;
pub const PAGE: usize = 128;
pub const MAX_RESERVE: usize = 128;
pub const MAX_PUBLISH_BATCH: usize = 32;

pub fn valid_reservation(r: &Reservation) -> bool {
    let mut unique = std::collections::BTreeSet::new();
    (1..=MAX_RESERVE).contains(&r.request_ids.len())
        && r.request_ids
            .iter()
            .all(|id| valid_id(id) && unique.insert(id))
}

pub fn reserved(id: Vec<u8>, issue: u64) -> Record {
    Record {
        put: Some(Put {
            request_id: id,
            ..Default::default()
        }),
        issue,
        phase: Phase::Reserved as i32,
        block_root: Vec::new(),
    }
}

/// Only an unused reservation (including its expired projection) has empty metadata.
pub fn unbound(row: &Record) -> bool {
    matches!(row.phase(), Phase::Reserved | Phase::Cancelled)
        && row.issue > 0
        && row.block_root.is_empty()
        && row.put.as_ref().is_some_and(|p| {
            valid_id(&p.request_id)
                && p.key.is_empty()
                && p.expected_revision == 0
                && p.length == 0
                && p.sha256.is_empty()
        })
}

pub fn valid_id(id: &[u8]) -> bool {
    id.len() == 16 && id != [0; 16]
}

pub fn valid_put(put: &Put) -> bool {
    valid_id(&put.request_id)
        && (1..=1024).contains(&put.key.len())
        && (1..=MAX_BODY).contains(&(put.length as usize))
        && put.sha256.len() == 32
        && put.expected_revision < u64::MAX
}

/// Single-block OVBLOCK1. Every P0 object fits in one 4 MiB verification block.
pub fn block_root(put: &Put) -> Vec<u8> {
    let mut h = digest::Context::new(&digest::SHA256);
    h.update(b"OVBLOCK1");
    h.update(&u64::from(put.length).to_be_bytes());
    h.update(&(4_u32 << 20).to_be_bytes());
    h.update(&1_u32.to_be_bytes());
    h.update(&0_u32.to_be_bytes());
    h.update(&put.length.to_be_bytes());
    h.update(&put.sha256);
    h.finish().as_ref().to_vec()
}

pub enum Purpose {
    Reservation,
    Write,
    Receipt,
    Read,
}

impl Purpose {
    pub fn batch(&self, key: &InternalToken) -> ProofBatch {
        let domain: &[u8] = match self {
            Self::Reservation => b"native-v1/reservation\0",
            Self::Write => b"native-v1/write\0",
            Self::Receipt => b"native-v1/receipt\0",
            Self::Read => b"native-v1/read\0",
        };
        ProofBatch {
            key: hmac::Key::new(hmac::HMAC_SHA256, key.0.as_bytes()),
            prefix_len: domain.len(),
            wire: domain.to_vec(),
        }
    }

    pub fn sign(&self, key: &InternalToken, plan: Plan) -> Proof {
        self.batch(key).sign(plan)
    }

    pub fn verify(&self, key: &InternalToken, proof: Proof) -> Option<Plan> {
        self.batch(key).verify(proof)
    }
}

/// Reuse only the initialized HMAC prefix and protobuf allocation. Each plan
/// still has its own full, independently verifiable native-v1 tag.
#[derive(Clone)]
pub struct ProofBatch {
    key: hmac::Key,
    prefix_len: usize,
    wire: Vec<u8>,
}

impl ProofBatch {
    fn encode(&mut self, plan: &Plan) {
        self.wire.truncate(self.prefix_len);
        plan.encode(&mut self.wire)
            .expect("growable protobuf buffer");
    }

    pub fn sign(&mut self, plan: Plan) -> Proof {
        self.encode(&plan);
        let tag = hmac::sign(&self.key, &self.wire).as_ref().to_vec();
        Proof {
            plan: Some(plan),
            tag,
        }
    }

    pub fn verify(&mut self, proof: Proof) -> Option<Plan> {
        let plan = proof.plan?;
        self.encode(&plan);
        hmac::verify(&self.key, &self.wire, &proof.tag).ok()?;
        Some(plan)
    }
}

/// Hash exactly the same ordered records across arbitrary page boundaries.
pub struct InventoryHash(Sha256);

impl Default for InventoryHash {
    fn default() -> Self {
        Self(Sha256::new().chain_update(b"native-v1/inventory\0"))
    }
}

impl InventoryHash {
    pub fn push(&mut self, row: &Record) {
        self.0.update(row.encode_length_delimited_to_vec());
    }
    pub fn finish(self) -> Vec<u8> {
        self.0.finalize().to_vec()
    }
}

/// Bounded so even proofs with 1 KiB paths fit a single default gRPC message.
pub const MAX_BUILD_FILES: usize = 2048;
pub const MAX_BUILD_BATCH: usize = 32;

pub fn valid_spec(s: &BuildSpec) -> bool {
    valid_id(&s.build_id) && (1..=1024).contains(&s.name.len()) && s.expected_revision < u64::MAX
}

/// A name represents a file relative to the build root. Names are canonical
/// UTF-8, with neither path aliases nor a file used as another file's parent.
pub fn build_digest(m: &BuildManifest) -> Option<Vec<u8>> {
    let spec = m.spec.as_ref()?;
    if !valid_spec(spec) || !(1..=MAX_BUILD_FILES).contains(&m.files.len()) {
        return None;
    }
    let mut ids = std::collections::HashSet::with_capacity(m.files.len());
    let mut names = std::collections::HashSet::with_capacity(m.files.len());
    let mut prev = "";
    let mut h = digest::Context::new(&digest::SHA256);
    h.update(b"open-native-build-v1\0");
    h.update(&spec.encode_length_delimited_to_vec());
    h.update(&(m.files.len() as u32).to_be_bytes());
    let mut wire = Vec::new();
    for p in &m.files {
        let path = p.key.as_str();
        if !valid_put(p)
            || p.expected_revision != 0
            || p.request_id == spec.build_id
            || !ids.insert(&p.request_id)
            || path <= prev
            || path.contains(['\0', '\\'])
            || path.split('/').any(|s| matches!(s, "" | "." | ".."))
            || path
                .match_indices('/')
                .any(|(i, _)| names.contains(&path[..i]))
        {
            return None;
        }
        names.insert(path);
        prev = path;
        wire.clear();
        p.encode_length_delimited(&mut wire)
            .expect("growable protobuf buffer");
        h.update(&wire);
    }
    Some(h.finish().as_ref().to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;
    use ::hmac::{Hmac, Mac};

    #[test]
    fn batch_proofs_match_independent_native_v1_messages() {
        let key = InternalToken("test signing material".repeat(2));
        let mut signer = Purpose::Receipt.batch(&key);
        let mut verifier = Purpose::Receipt.batch(&key);
        for n in [1024, 1, 128, 3] {
            let plan = Plan {
                record: Some(Record {
                    put: Some(Put {
                        key: "x".repeat(n),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            };
            let mut mac = Hmac::<Sha256>::new_from_slice(key.0.as_bytes()).unwrap();
            mac.update(b"native-v1/receipt\0");
            mac.update(&plan.encode_to_vec());
            let proof = signer.sign(plan.clone());
            assert_eq!(proof.tag, mac.finalize().into_bytes().to_vec());
            assert!(Purpose::Read.verify(&key, proof.clone()).is_none());
            let mut short = proof.clone();
            short.tag.pop();
            assert!(verifier.verify(short).is_none());
            assert_eq!(verifier.verify(proof), Some(plan));
        }
    }
}
