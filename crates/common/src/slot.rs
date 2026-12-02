//! Deterministic placement rules from `docs/architecture.md` §2:
//! cluster-level `SlotTable` routing and Worker-level multi-disk HRW selection.

use serde::{Deserialize, Serialize};
use xxhash_rust::xxh3::xxh3_64_with_seed;

use crate::error::{Error, Result};
use crate::types::{BlockIdx, BlockKey, DiskId, InodeId, SlotId, WorkerId};

/// XXH3-64 seed for slot routing (ASCII `"OPENSTOR"`).
pub const SLOT_HASH_SEED: u64 = 0x4F50_454E_5354_4F52;
/// XXH3-64 seed for disk selection (ASCII `"DISK_HRW"`).
pub const DISK_HRW_SEED: u64 = 0x4449_534B_5F48_5257;

/// Placement of one virtual slot.
///
/// `epoch` grows every time the placement changes. `prev_primary` is set only
/// while the slot migrates to a new primary, so that primary can pull blocks
/// from it in a single PeerSource hop.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotEntry {
    pub slot_id: SlotId,
    pub epoch: u64,
    pub primary: WorkerId,
    /// Replica workers, `primary` excluded.
    pub replicas: Vec<WorkerId>,
    pub prev_primary: Option<WorkerId>,
}

/// Assignment of `slot_count` virtual slots to workers.
///
/// `file_version` is deliberately not part of the routing key: every version
/// of a file is owned by the same workers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotTable {
    slot_count: u32,
    replication_factor: usize,
    entries: Vec<SlotEntry>,
}

/// `XXH3-64(SLOT_HASH_SEED, inode_id(8) || block_idx(4))`, both fields big-endian.
pub fn slot_hash(inode_id: InodeId, block_idx: BlockIdx) -> u64 {
    let mut key = [0u8; 12];
    key[..8].copy_from_slice(&inode_id.to_be_bytes());
    key[8..].copy_from_slice(&block_idx.to_be_bytes());
    xxh3_64_with_seed(&key, SLOT_HASH_SEED)
}

/// Virtual slot owning `(inode_id, block_idx)`.
///
/// # Panics
/// Panics if `slot_count` is zero.
pub fn slot_of(inode_id: InodeId, block_idx: BlockIdx, slot_count: u32) -> SlotId {
    (slot_hash(inode_id, block_idx) % slot_count as u64) as SlotId
}

/// HRW score of one disk for one block:
/// `XXH3-64(DISK_HRW_SEED, disk_id(16) || block_key(20))`.
pub fn disk_score(disk_id: &DiskId, block_key: &BlockKey) -> u64 {
    let mut input = [0u8; 36];
    input[..16].copy_from_slice(disk_id);
    input[16..].copy_from_slice(&block_key.to_be_bytes());
    xxh3_64_with_seed(&input, DISK_HRW_SEED)
}

/// Highest score wins; ties go to the lexicographically larger `disk_id`.
fn highest_scored_disk(disks: &[DiskId], score: impl Fn(&DiskId) -> u64) -> Option<DiskId> {
    disks
        .iter()
        .copied()
        .max_by_key(|disk| (score(disk), *disk))
}

/// Healthy disk owning `block_key`. Returns `None` when `disks` is empty.
pub fn pick_disk(disks: &[DiskId], block_key: &BlockKey) -> Option<DiskId> {
    highest_scored_disk(disks, |disk| disk_score(disk, block_key))
}

/// HRW score of one worker for one slot:
/// `XXH3-64(SLOT_HASH_SEED, slot_id(4) || worker_id(8))`.
fn worker_score(slot_id: SlotId, worker: WorkerId) -> u64 {
    let mut key = [0u8; 12];
    key[..4].copy_from_slice(&slot_id.to_be_bytes());
    key[4..].copy_from_slice(&worker.to_be_bytes());
    xxh3_64_with_seed(&key, SLOT_HASH_SEED)
}

impl SlotTable {
    /// Deterministically assign every slot to the `replication_factor`
    /// highest-scoring workers (at least one; fewer while fewer are live).
    ///
    /// The result does not depend on the order of `workers`.
    pub fn build(slot_count: u32, workers: &[WorkerId], replication_factor: usize) -> Result<Self> {
        if slot_count == 0 {
            return Err(Error::InvalidArgument("slot_count must be positive".into()));
        }
        if workers.is_empty() {
            return Err(Error::InvalidArgument(
                "worker set must not be empty".into(),
            ));
        }
        let copies = replication_factor.max(1).min(workers.len());
        let entries = (0..slot_count)
            .map(|slot_id| {
                let mut ranked: Vec<(u64, WorkerId)> = workers
                    .iter()
                    .map(|&worker| (worker_score(slot_id, worker), worker))
                    .collect();
                ranked.sort_unstable_by(|a, b| b.cmp(a));
                SlotEntry {
                    slot_id,
                    epoch: 0,
                    primary: ranked[0].1,
                    replicas: ranked[1..copies]
                        .iter()
                        .map(|&(_, worker)| worker)
                        .collect(),
                    prev_primary: None,
                }
            })
            .collect();
        Ok(Self {
            slot_count,
            replication_factor: replication_factor.max(1),
            entries,
        })
    }

    pub fn slot_count(&self) -> u32 {
        self.slot_count
    }

    /// Copies per slot the table aims for, primary included.
    pub fn replication_factor(&self) -> usize {
        self.replication_factor
    }

    pub fn entries(&self) -> &[SlotEntry] {
        &self.entries
    }

    pub fn slot(&self, slot_id: SlotId) -> &SlotEntry {
        &self.entries[slot_id as usize]
    }

    /// Slot owning `(inode_id, block_idx)`.
    pub fn get(&self, inode_id: InodeId, block_idx: BlockIdx) -> &SlotEntry {
        self.slot(slot_of(inode_id, block_idx, self.slot_count))
    }

    /// Re-assign slots after the live worker set changed.
    ///
    /// A slot whose placement changed gets `epoch + 1`; when its primary moved,
    /// `prev_primary` becomes the primary it had before. `prev_primary` values
    /// pointing at workers missing from `workers` are dropped. On error the
    /// table is left unchanged.
    pub fn rebalance(&mut self, workers: &[WorkerId]) -> Result<()> {
        let mut next = Self::build(self.slot_count, workers, self.replication_factor)?;
        for (new, old) in next.entries.iter_mut().zip(&self.entries) {
            let moved = new.primary != old.primary;
            if !moved && new.replicas == old.replicas {
                *new = old.clone();
            } else {
                new.epoch = old.epoch + 1;
                if moved {
                    new.prev_primary = Some(old.primary);
                }
            }
            if new
                .prev_primary
                .is_some_and(|prev| !workers.contains(&prev))
            {
                new.prev_primary = None;
            }
        }
        self.entries = next.entries;
        Ok(())
    }

    /// End the migration of `slot_id`: stop advertising its previous primary.
    pub fn clear_prev_primary(&mut self, slot_id: SlotId) {
        self.entries[slot_id as usize].prev_primary = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{BlockKey, DEFAULT_SLOT_COUNT};

    /// `(inode_id, block_idx, slot_hash, slot @ 4096, slot @ 16)`.
    const GOLDEN_SLOTS: [(InodeId, BlockIdx, u64, SlotId, SlotId); 9] = [
        (0, 0, 0xf27c_2675_a528_5524, 1316, 4),
        (0, 1, 0xc4fd_e9af_ee01_25b9, 1465, 9),
        (0, u32::MAX, 0x4c4a_638c_fe2f_8290, 656, 0),
        (1, 0, 0x6e0e_b466_af49_31cb, 459, 11),
        (1, 1, 0xd63b_138f_84ed_2223, 547, 3),
        (42, 7, 0xebdd_38b3_4cde_64fc, 1276, 12),
        (
            0x0123_4567_89ab_cdef,
            0x0102_0304,
            0x6dab_bb0b_7b72_1491,
            1169,
            1,
        ),
        (u64::MAX, 0, 0x6fe7_c3be_69c2_63aa, 938, 10),
        (u64::MAX, u32::MAX, 0x8a87_4956_3fe8_162f, 1583, 15),
    ];

    /// `GOLDEN_SLOTS` keys routed through `build(4096, [1, 2, 3, 4, 5], 3)`:
    /// `(inode_id, block_idx, primary, replicas)`.
    const GOLDEN_TABLE: [(InodeId, BlockIdx, WorkerId, [WorkerId; 2]); 9] = [
        (0, 0, 3, [2, 4]),
        (0, 1, 4, [2, 1]),
        (0, u32::MAX, 1, [4, 2]),
        (1, 0, 4, [5, 1]),
        (1, 1, 4, [1, 2]),
        (42, 7, 2, [5, 3]),
        (0x0123_4567_89ab_cdef, 0x0102_0304, 3, [2, 5]),
        (u64::MAX, 0, 2, [5, 3]),
        (u64::MAX, u32::MAX, 2, [4, 3]),
    ];

    /// Primary of each `GOLDEN_SLOTS` key in `build(4096, [7, 42], 1)`.
    const GOLDEN_SINGLE_PRIMARY: [WorkerId; 9] = [42, 42, 7, 7, 42, 42, 42, 7, 42];

    /// `build(16, [1, 2, 3], 2)`: `(primary, replicas)` per slot.
    const GOLDEN_TABLE_16: [(WorkerId, [WorkerId; 1]); 16] = [
        (2, [1]),
        (1, [3]),
        (2, [1]),
        (1, [2]),
        (2, [1]),
        (3, [1]),
        (2, [1]),
        (2, [3]),
        (3, [2]),
        (1, [3]),
        (1, [3]),
        (1, [2]),
        (1, [2]),
        (2, [3]),
        (1, [3]),
        (2, [1]),
    ];

    /// `build(16, [1, 2, 3], 2)` followed by `rebalance([1, 2, 3, 4])`:
    /// `(epoch, primary, replicas, prev_primary)` per slot.
    const GOLDEN_REBALANCE: [(u64, WorkerId, [WorkerId; 1], Option<WorkerId>); 16] = [
        (0, 2, [1], None),
        (0, 1, [3], None),
        (1, 2, [4], None),
        (1, 4, [1], Some(1)),
        (0, 2, [1], None),
        (0, 3, [1], None),
        (1, 4, [2], Some(2)),
        (0, 2, [3], None),
        (1, 4, [3], Some(3)),
        (1, 1, [4], None),
        (0, 1, [3], None),
        (1, 1, [4], None),
        (0, 1, [2], None),
        (0, 2, [3], None),
        (1, 4, [1], Some(1)),
        (1, 4, [2], Some(2)),
    ];

    const DISKS: [DiskId; 4] = [
        [1; 16],
        [2; 16],
        [3; 16],
        [
            0xde, 0xad, 0xbe, 0xef, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12,
        ],
    ];

    /// `(block key, disk_score of each DISKS entry, index of the disk that owns it)`.
    const GOLDEN_DISKS: [(BlockKey, [u64; 4], usize); 7] = [
        (
            BlockKey::new(0, 0, 0),
            [
                0x2333_20bf_a166_a8e4,
                0xc8c3_4d06_73e8_b6b7,
                0x83ba_e034_c7f4_385b,
                0xf15b_3ad2_1139_6d19,
            ],
            3,
        ),
        (
            BlockKey::new(1, 1, 0),
            [
                0x3767_e8b1_54cb_e2fd,
                0xaa0b_d6d6_69df_02b3,
                0x0bb2_a144_80d7_8020,
                0x36a9_af1b_acad_4914,
            ],
            1,
        ),
        (
            BlockKey::new(3, 4, 3),
            [
                0x0248_1d2a_34bc_4999,
                0xf39d_08c0_0270_2b10,
                0x7759_db7c_3219_f3c3,
                0x68ca_c616_4be3_696c,
            ],
            1,
        ),
        (
            BlockKey::new(2, 3, 2),
            [
                0x17c8_d293_9284_dc8b,
                0x60c8_f6fd_4de5_3e9a,
                0xe980_e819_1da0_f039,
                0x08c7_a155_0790_fb28,
            ],
            2,
        ),
        (
            BlockKey::new(7, 9, 13),
            [
                0xba87_7391_98e3_2cda,
                0xec98_f7bd_52ff_61a8,
                0x35ed_be7e_a429_f0e9,
                0xfb6f_bf10_0700_7ee3,
            ],
            3,
        ),
        (
            BlockKey::new(0x0123_4567_89ab_cdef, 0x0102_0304, 0x0506_0708),
            [
                0xd66d_6823_0f3e_637c,
                0xf3a9_1566_0390_3f22,
                0x6c79_8143_d214_f615,
                0x4849_f9a9_9a2e_d6e6,
            ],
            1,
        ),
        (
            BlockKey::new(u64::MAX, u64::MAX, u32::MAX),
            [
                0xe5ca_4837_a3c4_8daf,
                0x327d_b31a_b57e_cfcb,
                0xa42e_9b81_cda2_fe5d,
                0x0ac4_a97a_e9dc_a6a7,
            ],
            0,
        ),
    ];

    fn keys() -> impl Iterator<Item = (InodeId, BlockIdx)> {
        GOLDEN_SLOTS
            .iter()
            .map(|&(inode_id, block_idx, ..)| (inode_id, block_idx))
    }

    #[test]
    fn golden_slot_hashes() {
        for &(inode_id, block_idx, hash, wide, narrow) in &GOLDEN_SLOTS {
            assert_eq!(
                slot_hash(inode_id, block_idx),
                hash,
                "hash of ({inode_id}, {block_idx})"
            );
            assert_eq!(slot_of(inode_id, block_idx, 4096), wide);
            assert_eq!(slot_of(inode_id, block_idx, 16), narrow);
        }
    }

    #[test]
    fn every_slot_is_reachable() {
        let mut hits = vec![0usize; DEFAULT_SLOT_COUNT as usize];
        for i in 0..65_536u64 {
            let slot = slot_of(
                i.wrapping_mul(0x9E37_79B9_7F4A_7C15),
                (i % 1024) as u32,
                DEFAULT_SLOT_COUNT,
            );
            hits[slot as usize] += 1;
        }
        assert!(hits.iter().all(|&hits| hits > 0));
    }

    #[test]
    fn golden_table() {
        let table = SlotTable::build(4096, &[5, 1, 4, 2, 3], 3).unwrap();
        assert_eq!(table.slot_count(), 4096);
        assert_eq!(table.replication_factor(), 3);
        for ((inode_id, block_idx), &(_, _, primary, replicas)) in keys().zip(&GOLDEN_TABLE) {
            let entry = table.get(inode_id, block_idx);
            assert_eq!(
                entry.primary, primary,
                "primary of ({inode_id}, {block_idx})"
            );
            assert_eq!(
                entry.replicas, replicas,
                "replicas of ({inode_id}, {block_idx})"
            );
            assert_eq!(entry.slot_id, slot_of(inode_id, block_idx, 4096));
        }

        let table = SlotTable::build(4096, &[42, 7], 1).unwrap();
        for ((inode_id, block_idx), &primary) in keys().zip(&GOLDEN_SINGLE_PRIMARY) {
            let entry = table.get(inode_id, block_idx);
            assert_eq!(entry.primary, primary);
            assert!(entry.replicas.is_empty());
        }
    }

    #[test]
    fn golden_table_16_slots() {
        let table = SlotTable::build(16, &[1, 2, 3], 2).unwrap();
        for (entry, &(primary, replicas)) in table.entries().iter().zip(&GOLDEN_TABLE_16) {
            assert_eq!(
                (entry.primary, entry.replicas.as_slice()),
                (primary, &replicas[..]),
                "slot {}",
                entry.slot_id
            );
            assert_eq!(entry.epoch, 0);
            assert_eq!(entry.prev_primary, None);
        }
    }

    #[test]
    fn golden_rebalance_tracks_epoch_and_prev_primary() {
        let mut table = SlotTable::build(16, &[1, 2, 3], 2).unwrap();
        table.rebalance(&[1, 2, 3, 4]).unwrap();
        for (entry, &(epoch, primary, replicas, prev_primary)) in
            table.entries().iter().zip(&GOLDEN_REBALANCE)
        {
            assert_eq!(
                (
                    entry.epoch,
                    entry.primary,
                    entry.replicas.as_slice(),
                    entry.prev_primary
                ),
                (epoch, primary, &replicas[..], prev_primary),
                "slot {}",
                entry.slot_id
            );
        }
    }

    #[test]
    fn rebalance_is_idempotent_and_order_independent() {
        let mut table = SlotTable::build(16, &[1, 2, 3], 2).unwrap();
        table.rebalance(&[1, 2, 3, 4]).unwrap();
        let once = table.clone();
        table.rebalance(&[4, 3, 2, 1]).unwrap();
        assert_eq!(table, once);
    }

    #[test]
    fn rebalance_drops_prev_primary_of_dead_workers() {
        let mut table = SlotTable::build(16, &[1, 2, 3], 2).unwrap();
        table.rebalance(&[1, 2, 3, 4]).unwrap();
        table.rebalance(&[2, 3]).unwrap();

        // Placement now matches a table built from the survivors alone.
        let survivors = SlotTable::build(16, &[2, 3], 2).unwrap();
        for (entry, fresh) in table.entries().iter().zip(survivors.entries()) {
            let placement = (entry.primary, entry.replicas.as_slice());
            assert_eq!(placement, (fresh.primary, fresh.replicas.as_slice()));
            assert_eq!(entry.prev_primary, None, "slot {}", entry.slot_id);
        }
    }

    #[test]
    fn clear_prev_primary_ends_the_migration() {
        let mut table = SlotTable::build(16, &[1, 2, 3], 2).unwrap();
        table.rebalance(&[1, 2, 3, 4]).unwrap();
        assert_eq!(table.slot(3).prev_primary, Some(1));
        table.clear_prev_primary(3);
        // An unrelated rebalance does not resurrect it.
        table.rebalance(&[1, 2, 3, 5]).unwrap();
        assert_eq!(table.slot(3).prev_primary, None);
    }

    #[test]
    fn replicas_grow_back_with_the_worker_set() {
        let mut table = SlotTable::build(16, &[1, 2], 3).unwrap();
        assert_eq!(table.replication_factor(), 3);
        assert!(
            table
                .entries()
                .iter()
                .all(|entry| entry.replicas.len() == 1)
        );
        table.rebalance(&[1, 2, 3]).unwrap();
        assert!(
            table
                .entries()
                .iter()
                .all(|entry| entry.replicas.len() == 2)
        );
    }

    #[test]
    fn rebalance_failure_keeps_the_table() {
        let mut table = SlotTable::build(16, &[1, 2], 1).unwrap();
        let before = table.clone();
        assert!(matches!(
            table.rebalance(&[]),
            Err(Error::InvalidArgument(_))
        ));
        assert_eq!(table, before);
    }

    #[test]
    fn build_rejects_invalid_arguments() {
        assert!(matches!(
            SlotTable::build(0, &[1], 1),
            Err(Error::InvalidArgument(_))
        ));
        assert!(matches!(
            SlotTable::build(16, &[], 1),
            Err(Error::InvalidArgument(_))
        ));
    }

    #[test]
    fn golden_disk_selection() {
        for (key, scores, owner) in &GOLDEN_DISKS {
            let actual: Vec<u64> = DISKS.iter().map(|disk| disk_score(disk, key)).collect();
            assert_eq!(actual, scores, "scores of {key:?}");
            assert_eq!(
                pick_disk(&DISKS, key),
                Some(DISKS[*owner]),
                "owner of {key:?}"
            );
        }
    }

    #[test]
    fn disk_ties_go_to_the_larger_disk_id() {
        // Equal scores everywhere: the winner must not depend on the order.
        let mut shuffled = DISKS;
        shuffled.swap(0, 3);
        shuffled.swap(1, 2);
        assert_eq!(highest_scored_disk(&shuffled, |_| 7), Some(DISKS[3]));
    }

    #[test]
    fn disk_selection_is_order_independent() {
        let mut reversed = DISKS;
        reversed.reverse();
        let mut rotated = DISKS;
        rotated.rotate_left(2);
        for i in 0..4_096u64 {
            let key = BlockKey::new(i, i % 3, i as u32);
            assert_eq!(pick_disk(&reversed, &key), pick_disk(&DISKS, &key));
            assert_eq!(pick_disk(&rotated, &key), pick_disk(&DISKS, &key));
        }
    }

    #[test]
    fn losing_one_disk_moves_none_of_the_blocks_of_the_others() {
        let keys: Vec<BlockKey> = (0u64..8_192)
            .map(|i| BlockKey::new(i.wrapping_mul(0x9E37_79B9), i % 5, (i % 1_024) as u32))
            .collect();
        let mut checked = 0;
        for lost in &DISKS {
            let healthy: Vec<DiskId> = DISKS.iter().filter(|disk| *disk != lost).copied().collect();
            for key in &keys {
                let before = pick_disk(&DISKS, key).unwrap();
                if before == *lost {
                    continue;
                }
                assert_eq!(pick_disk(&healthy, key), Some(before));
                checked += 1;
            }
        }
        // Every key is checked against all three disks it does not live on.
        assert_eq!(checked, 3 * 8_192);
    }

    #[test]
    fn no_healthy_disk_means_no_owner() {
        assert_eq!(pick_disk(&[], &BlockKey::new(0, 0, 0)), None);
    }
}
