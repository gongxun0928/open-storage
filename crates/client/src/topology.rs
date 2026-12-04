//! The cluster view a client caches from the Master: which worker serves a
//! block and which MetaStore shard serves an inode.

use std::collections::BTreeMap;

use open_common::{BlockIdx, InodeId, SlotEntry, WorkerId, slot_of};

use crate::pb::master::v1 as master;

/// Every virtual slot with the worker that owns it, as the Master reports it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SlotTable {
    slot_count: u32,
    version: u64,
    /// One entry per slot, in `slot_id` order.
    entries: Vec<SlotEntry>,
}

impl SlotTable {
    /// Grows every time the table changes.
    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn entries(&self) -> &[SlotEntry] {
        &self.entries
    }

    /// The slot owning `(inode_id, block_idx)`; its `primary` serves the block.
    ///
    /// `None` while no worker is placed on the slot, for example before the
    /// first worker registered.
    pub fn route(&self, inode_id: InodeId, block_idx: BlockIdx) -> Option<&SlotEntry> {
        let slot = slot_of(inode_id, block_idx, self.slot_count.max(1));
        self.entries
            .get(slot as usize)
            .filter(|entry| entry.slot_id == slot)
    }
}

impl From<master::SlotTable> for SlotTable {
    fn from(table: master::SlotTable) -> Self {
        Self {
            slot_count: table.slot_count,
            version: table.version,
            entries: table.entries.into_iter().map(SlotEntry::from).collect(),
        }
    }
}

/// A live worker, as the Master reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerInfo {
    pub worker_id: WorkerId,
    /// Control-plane gRPC address.
    pub control_addr: String,
    /// Data-plane TCP address.
    pub data_addr: String,
}

/// The inode range one MetaStore shard serves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetaRoute {
    /// Both ends inclusive.
    pub inode_id_start: InodeId,
    pub inode_id_end: InodeId,
    /// Address of the shard.
    pub address: String,
    pub replica_addresses: Vec<String>,
}

impl MetaRoute {
    pub fn serves(&self, inode_id: InodeId) -> bool {
        self.inode_id_start <= inode_id && inode_id <= self.inode_id_end
    }
}

/// One `GetTopology` snapshot.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Topology {
    slot_table: SlotTable,
    workers: BTreeMap<WorkerId, WorkerInfo>,
    meta_routes: Vec<MetaRoute>,
}

impl Topology {
    pub fn slot_table(&self) -> &SlotTable {
        &self.slot_table
    }

    pub fn workers(&self) -> impl Iterator<Item = &WorkerInfo> {
        self.workers.values()
    }

    pub fn meta_routes(&self) -> &[MetaRoute] {
        &self.meta_routes
    }

    /// `data_addr` of the primary worker of the block `(inode_id, block_idx)`.
    pub fn block_location(&self, inode_id: InodeId, block_idx: BlockIdx) -> Option<&str> {
        self.slot_table
            .route(inode_id, block_idx)
            .and_then(|entry| self.workers.get(&entry.primary))
            .map(|worker| worker.data_addr.as_str())
    }

    /// Live data addresses in placement order, starting with the primary when online.
    pub fn block_locations(&self, inode_id: InodeId, block_idx: BlockIdx) -> Vec<&str> {
        let mut addresses = Vec::new();
        if let Some(entry) = self.slot_table.route(inode_id, block_idx) {
            for id in std::iter::once(&entry.primary).chain(&entry.replicas) {
                if let Some(worker) = self.workers.get(id)
                    && !addresses.contains(&worker.data_addr.as_str())
                {
                    addresses.push(worker.data_addr.as_str());
                }
            }
        }
        addresses
    }

    /// Address of the MetaStore shard serving `inode_id`.
    pub fn meta_store(&self, inode_id: InodeId) -> Option<&str> {
        self.meta_routes
            .iter()
            .find(|route| route.serves(inode_id))
            .map(|route| route.address.as_str())
    }

    pub(crate) fn names_worker(&self, data_addr: &str) -> bool {
        self.workers
            .values()
            .any(|worker| worker.data_addr == data_addr)
    }

    pub(crate) fn names_meta_store(&self, address: &str) -> bool {
        self.meta_routes.iter().any(|route| {
            route.address == address || route.replica_addresses.iter().any(|a| a == address)
        })
    }
}

impl From<master::GetTopologyResponse> for Topology {
    fn from(response: master::GetTopologyResponse) -> Self {
        Self {
            // A Master that sent no table has no worker to place slots on.
            slot_table: response
                .slot_table
                .map_or_else(SlotTable::default, SlotTable::from),
            workers: response
                .workers
                .into_iter()
                .map(|worker| {
                    (
                        worker.worker_id,
                        WorkerInfo {
                            worker_id: worker.worker_id,
                            control_addr: worker.control_addr,
                            data_addr: worker.data_addr,
                        },
                    )
                })
                .collect(),
            meta_routes: response
                .meta_routes
                .into_iter()
                .map(|route| MetaRoute {
                    inode_id_start: route.inode_id_start,
                    inode_id_end: route.inode_id_end,
                    address: route.address,
                    replica_addresses: route.replica_addresses,
                })
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use open_common::SlotTable as Placements;

    use super::*;

    /// The wire form of what the Master builds from `workers`.
    fn wire(slot_count: u32, workers: &[WorkerId], replicas: usize) -> master::SlotTable {
        master::SlotTable {
            slot_count,
            version: 7,
            full: true,
            entries: Placements::build(slot_count, workers, replicas)
                .unwrap()
                .entries()
                .iter()
                .cloned()
                .map(master::SlotEntry::from)
                .collect(),
        }
    }

    fn worker(worker_id: WorkerId, data_addr: &str) -> master::WorkerInfo {
        master::WorkerInfo {
            worker_id,
            control_addr: format!("control-{worker_id}"),
            data_addr: data_addr.to_owned(),
        }
    }

    fn route(inode_id_start: InodeId, inode_id_end: InodeId, address: &str) -> master::MetaRoute {
        master::MetaRoute {
            replica_addresses: Vec::new(),
            inode_id_start,
            inode_id_end,
            address: address.to_owned(),
        }
    }

    #[test]
    fn route_follows_the_master_placement() {
        // `build(16, [1, 2, 3], 2)` of the golden tables in `open-common`:
        // (1, 0) is slot 11, (0, 0) is slot 4 and (MAX, MAX) is slot 15.
        let table = SlotTable::from(wire(16, &[1, 2, 3], 2));
        assert_eq!(table.version(), 7);
        assert_eq!(
            table.route(1, 0),
            Some(&SlotEntry {
                slot_id: 11,
                epoch: 0,
                primary: 1,
                replicas: vec![2],
                prev_primary: None,
            })
        );
        assert_eq!(table.route(0, 0).map(|entry| entry.primary), Some(2));
        assert_eq!(
            table.route(u64::MAX, u32::MAX).map(|entry| &entry.replicas),
            Some(&vec![1])
        );
    }

    #[test]
    fn a_cluster_without_workers_routes_nowhere() {
        assert!(SlotTable::default().route(1, 0).is_none());
        // With a worker, every block has one, whatever the inode.
        assert!(
            SlotTable::from(wire(16, &[1], 1))
                .route(u64::MAX, u32::MAX)
                .is_some()
        );
    }

    #[test]
    fn topology_names_the_worker_and_the_shard() {
        let placements = Placements::build(16, &[1, 2], 1).unwrap();
        let topology = Topology::from(master::GetTopologyResponse {
            slot_table: Some(wire(16, &[1, 2], 1)),
            workers: vec![worker(1, "10.0.0.1:9201"), worker(2, "10.0.0.2:9201")],
            meta_routes: vec![route(0, 100, "a:9100"), route(101, u64::MAX, "b:9100")],
        });
        assert_eq!(
            topology
                .workers()
                .map(|worker| worker.data_addr.as_str())
                .collect::<Vec<_>>(),
            ["10.0.0.1:9201", "10.0.0.2:9201"]
        );
        for inode in [0, 1, 42, u64::MAX] {
            for block in [0, 1, u32::MAX] {
                let primary = placements.get(inode, block).primary;
                let expected = format!("10.0.0.{primary}:9201");
                assert_eq!(
                    topology.block_location(inode, block),
                    Some(expected.as_str())
                );
            }
        }
        // Both ends of a route belong to it.
        for (inode, address) in [
            (0, "a:9100"),
            (100, "a:9100"),
            (101, "b:9100"),
            (u64::MAX, "b:9100"),
        ] {
            assert_eq!(topology.meta_store(inode), Some(address), "inode {inode}");
        }

        // A slot whose primary is not a live worker has nobody to read from.
        let topology = Topology::from(master::GetTopologyResponse {
            workers: vec![worker(2, "10.0.0.2:9201")],
            ..Default::default()
        });
        let mut orphans = 0;
        for slot in wire(16, &[1, 2], 1).entries {
            if slot.primary == 1 {
                orphans += 1;
                assert_eq!(topology.block_location(0, slot.slot_id), None);
            }
        }
        assert!(orphans > 0);
        assert_eq!(topology.meta_store(1), None);
    }
}
