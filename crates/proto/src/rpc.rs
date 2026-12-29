//! Control-plane gRPC contract of `docs/architecture.md` §5.
//!
//! ```text
//! pb::master::v1     MountService · ClusterService · JobService   (master.proto)
//! pb::metastore::v1  MetaService                                (metastore.proto)
//! pb::worker::v1     WorkerControlService                        (worker.proto)
//! ```
//!
//! Each module holds the messages of its package together with the tonic
//! `<service>_client` and `<service>_server` modules.

use open_common::SlotEntry;
use subtle::ConstantTimeEq;

/// A cooperating Master waits out this interval after committing a mount mutation.
/// MetaStores count it from before sending SyncMounts, including network transit.
pub const MOUNT_LEASE: std::time::Duration = std::time::Duration::from_millis(100);
pub const MOUNT_LEASE_HEADER: &str = "x-open-mount-lease-100ms";

const INTERNAL_TOKEN_HEADER: &str = "x-open-internal-token-bin";

pub fn internal_request<T>(
    body: T,
    token: &open_common::config::InternalToken,
) -> tonic::Request<T> {
    let mut request = tonic::Request::new(body);
    let mut value = tonic::metadata::MetadataValue::from_bytes(token.0.as_bytes());
    value.set_sensitive(true);
    request
        .metadata_mut()
        .insert_bin(INTERNAL_TOKEN_HEADER, value);
    request
}

pub fn authorize_internal<T>(
    request: &tonic::Request<T>,
    token: &open_common::config::InternalToken,
) -> Result<(), tonic::Status> {
    let provided = request
        .metadata()
        .get_bin(INTERNAL_TOKEN_HEADER)
        .and_then(|value| value.to_bytes().ok());
    if !token.0.is_empty()
        && provided.is_some_and(|value| bool::from(token.0.as_bytes().ct_eq(value.as_ref())))
    {
        Ok(())
    } else {
        Err(tonic::Status::unauthenticated(
            "internal service token required",
        ))
    }
}

/// Generated protobuf and gRPC code. The Rust path mirrors the proto package:
/// `open.master.v1` becomes `pb::master::v1`.
pub mod pb {
    pub mod native {
        pub mod v1 {
            include!(concat!(env!("OUT_DIR"), "/open.native.v1.rs"));
        }
    }

    pub mod master {
        pub mod v1 {
            include!(concat!(env!("OUT_DIR"), "/open.master.v1.rs"));
        }
    }

    pub mod metastore {
        pub mod v1 {
            include!(concat!(env!("OUT_DIR"), "/open.metastore.v1.rs"));
        }
    }

    pub mod worker {
        pub mod v1 {
            include!(concat!(env!("OUT_DIR"), "/open.worker.v1.rs"));
        }
    }
}

impl From<SlotEntry> for pb::master::v1::SlotEntry {
    fn from(entry: SlotEntry) -> Self {
        Self {
            slot_id: entry.slot_id,
            epoch: entry.epoch,
            primary: entry.primary,
            replicas: entry.replicas,
            prev_primary: entry.prev_primary,
        }
    }
}

impl From<pb::master::v1::SlotEntry> for SlotEntry {
    fn from(entry: pb::master::v1::SlotEntry) -> Self {
        Self {
            slot_id: entry.slot_id,
            epoch: entry.epoch,
            primary: entry.primary,
            replicas: entry.replicas,
            prev_primary: entry.prev_primary,
        }
    }
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::pb::{master::v1 as master, metastore::v1 as metastore, worker::v1 as worker};
    use master::{JobKind, JobState, ufs_credentials::Kind};
    use open_common::SlotEntry as CommonSlotEntry;

    fn roundtrip<M: Message + Default + PartialEq + std::fmt::Debug>(message: M) {
        let bytes = message.encode_to_vec();
        assert_eq!(message.encoded_len(), bytes.len());
        assert_eq!(M::decode(bytes.as_slice()).unwrap(), message);
    }

    fn slot_entry(prev_primary: Option<u64>) -> master::SlotEntry {
        master::SlotEntry {
            slot_id: 5,
            epoch: 7,
            primary: 1,
            replicas: vec![10, 20],
            prev_primary,
        }
    }

    fn mount_info() -> master::MountInfo {
        master::MountInfo {
            mount_id: 3,
            name: "ds".into(),
            endpoint: "https://s3.example.com".into(),
            region: "us-west-2".into(),
            bucket: "bucket".into(),
            prefix: "p/".into(),
            credentials: Some(master::UfsCredentials {
                kind: Some(Kind::AccessKey(master::ufs_credentials::AccessKey {
                    access_key_id: "AK".into(),
                    secret_access_key: "SK".into(),
                })),
            }),
            mount_rev: 4,
            block_size: 4 * 1024 * 1024,
        }
    }

    fn cluster_view() -> master::ClusterView {
        master::ClusterView {
            slot_table: Some(master::SlotTable {
                slot_count: 4096,
                version: 11,
                full: false,
                entries: vec![slot_entry(Some(9)), slot_entry(None)],
            }),
            mount_table_rev: 4,
            mounts: vec![mount_info()],
            workers: vec![master::WorkerInfo {
                worker_id: 1,
                control_addr: "10.0.0.1:9200".into(),
                data_addr: "10.0.0.1:9201".into(),
            }],
            meta_routes: vec![master::MetaRoute {
                inode_id_start: 0,
                inode_id_end: u64::MAX,
                replicas: vec!["http://10.0.0.1:9100".into(), "http://10.0.0.2:9100".into()],
            }],
        }
    }

    fn block_meta() -> worker::BlockMeta {
        worker::BlockMeta {
            mount_id: 3,
            mount_rev: 4,
            inode_id: 1,
            file_version: 2,
            block_idx: 7,
            file_size: 32 * 1024 * 1024,
            block_size: 4 * 1024 * 1024,
            ufs_rel_path: "ds/part-7.bin".into(),
            etag: "etag-v2".into(),
        }
    }

    #[test]
    fn mount_messages_roundtrip() {
        roundtrip(mount_info());
        roundtrip(master::UfsCredentials {
            kind: Some(Kind::Reference("vault://mounts/3".into())),
        });
        roundtrip(master::UfsCredentials { kind: None });
        roundtrip(master::CreateMountRequest {
            name: "ds".into(),
            endpoint: "https://s3.example.com".into(),
            bucket: "bucket".into(),
            prefix: String::new(),
            credentials: None,
            block_size: 0,
            region: "us-west-2".into(),
        });
        roundtrip(master::ListMountsResponse {
            mounts: vec![mount_info(), mount_info()],
        });
        roundtrip(master::UpdateMountCredentialsRequest {
            mount_id: 3,
            credentials: None,
        });
    }

    #[test]
    fn cluster_messages_roundtrip() {
        roundtrip(cluster_view());
        roundtrip(master::RegisterWorkerRequest {
            worker_key: "rack-a".into(),
            control_addr: "10.0.0.1:9200".into(),
            data_addr: "10.0.0.1:9201".into(),
            disks: vec![master::DiskInfo {
                disk_id: vec![0xab; 16],
                path: "/nvme0/cache".into(),
                capacity_bytes: 1 << 40,
            }],
        });
        roundtrip(master::RegisterWorkerResponse {
            worker_id: 42,
            view: Some(cluster_view()),
        });
        roundtrip(master::HeartbeatRequest {
            worker_id: 42,
            disks: vec![master::DiskStatus {
                disk_id: vec![0xab; 16],
                used_bytes: 1 << 20,
                error: "io error".into(),
            }],
            known_slot_table_version: 11,
            known_mount_table_rev: 4,
        });
        roundtrip(master::GetTopologyResponse {
            slot_table: Some(master::SlotTable {
                slot_count: 16,
                version: 11,
                full: true,
                entries: vec![slot_entry(Some(9)), slot_entry(None)],
            }),
            workers: vec![master::WorkerInfo {
                worker_id: 1,
                control_addr: "10.0.0.1:9200".into(),
                data_addr: "10.0.0.1:9201".into(),
            }],
            meta_routes: vec![],
        });
    }

    #[test]
    fn job_messages_roundtrip() {
        roundtrip(master::SubmitJobRequest {
            kind: JobKind::Load as i32,
            mount_id: 3,
            target_path: "ds/train".into(),
            recursive: true,
            replicas: 2,
        });
        roundtrip(master::JobInfo {
            job_id: u64::MAX,
            kind: JobKind::Replicate as i32,
            mount_id: u32::MAX,
            target_path: "ds/train".into(),
            recursive: true,
            replicas: 3,
            state: JobState::Running as i32,
            error: String::new(),
            progress: Some(master::JobProgress {
                total_blocks: 100,
                done_blocks: 60,
                failed_blocks: 1,
                ..Default::default()
            }),
        });
        roundtrip(master::GetJobStatusRequest { job_id: u64::MAX });
    }

    #[test]
    fn empty_messages_have_no_payload() {
        assert!(master::DeleteMountResponse {}.encode_to_vec().is_empty());
        assert!(master::ListMountsRequest {}.encode_to_vec().is_empty());
        assert!(master::CancelJobResponse {}.encode_to_vec().is_empty());
        assert!(worker::SubmitTaskResponse {}.encode_to_vec().is_empty());
        assert!(worker::GetWorkerStatsRequest {}.encode_to_vec().is_empty());
    }

    #[test]
    fn metastore_messages_roundtrip() {
        roundtrip(metastore::InodeAttr {
            inode_id: u64::MAX,
            parent_id: 7,
            name: "part-7.bin".into(),
            kind: metastore::InodeType::File as i32,
            mtime_ms: 1_700_000_000_000,
            mount_id: 3,
            mount_rev: 4,
            ufs_rel_path: "ds/part-7.bin".into(),
            file_version: 2,
            etag: "etag-v2".into(),
            size: (1 << 40) + 1,
            block_size: 4 * 1024 * 1024,
        });
        roundtrip(metastore::ReadDirRequest {
            dir_id: 7,
            limit: 1000,
            page_token: "c20".into(),
            include_attrs: false,
        });
        roundtrip(metastore::ReadDirResponse {
            entries: vec![
                metastore::DirEntry {
                    inode_id: 8,
                    name: "a".into(),
                    kind: metastore::InodeType::Directory as i32,
                    attr: None,
                },
                metastore::DirEntry {
                    inode_id: 9,
                    name: "b".into(),
                    kind: metastore::InodeType::File as i32,
                    attr: None,
                },
            ],
            next_page_token: "c21".into(),
        });
        roundtrip(metastore::ImportRequest {
            mount_id: 3,
            ufs_rel_path: "ds".into(),
            recursive: true,
        });
        roundtrip(metastore::RefreshRequest {
            inode_id: u64::MAX,
            expected_version: u64::MAX,
        });
    }

    #[test]
    fn worker_messages_roundtrip() {
        roundtrip(worker::SubmitTaskRequest {
            job_id: u64::MAX,
            task_id: 1,
            kind: JobKind::Replicate as i32,
            blocks: vec![block_meta(), block_meta()],
            source_peer_hint: "10.0.0.1:9201".into(),
        });
        roundtrip(worker::WorkerStats {
            running_tasks: 2,
            cache_used_bytes: 1 << 30,
            disks: vec![master::DiskStatus {
                disk_id: vec![0xab; 16],
                used_bytes: 1 << 20,
                error: String::new(),
            }],
        });
    }

    #[test]
    fn golden_wire_bytes() {
        let entry = master::SlotEntry {
            slot_id: 1,
            epoch: 2,
            primary: 3,
            replicas: vec![4],
            prev_primary: Some(5),
        };
        assert_eq!(
            entry.encode_to_vec(),
            [
                0x08, 0x01, 0x10, 0x02, 0x18, 0x03, 0x22, 0x01, 0x04, 0x28, 0x05
            ]
        );

        let meta = worker::BlockMeta {
            inode_id: 1,
            file_version: 2,
            block_idx: 3,
            etag: "e".into(),
            ..Default::default()
        };
        assert_eq!(
            meta.encode_to_vec(),
            [0x18, 0x01, 0x20, 0x02, 0x28, 0x03, 0x42, 0x01, b'e']
        );

        let refresh = metastore::RefreshRequest {
            inode_id: 7,
            expected_version: 9,
        };
        assert_eq!(refresh.encode_to_vec(), [0x08, 0x07, 0x10, 0x09]);
    }

    #[test]
    fn proto3_default_values_are_not_encoded_except_explicit_presence() {
        let mut entry = slot_entry(None);
        entry.replicas.clear();
        entry.prev_primary = None;
        assert_eq!(entry.encode_to_vec(), [0x08, 0x05, 0x10, 0x07, 0x18, 0x01]);

        // Worker id 0 is a valid id: `Some(0)` must survive as presence.
        entry.prev_primary = Some(0);
        assert_eq!(
            entry.encode_to_vec(),
            [0x08, 0x05, 0x10, 0x07, 0x18, 0x01, 0x28, 0x00]
        );
        assert_eq!(
            master::SlotEntry::decode([0x28, 0x00].as_slice())
                .unwrap()
                .prev_primary,
            Some(0)
        );
    }

    #[test]
    fn enum_values_and_names() {
        let kinds = [
            (JobKind::Load, 1, "JOB_KIND_LOAD"),
            (JobKind::Free, 2, "JOB_KIND_FREE"),
            (JobKind::Replicate, 3, "JOB_KIND_REPLICATE"),
            (JobKind::Import, 4, "JOB_KIND_IMPORT"),
        ];
        for (kind, value, name) in kinds {
            assert_eq!(kind as i32, value);
            assert_eq!(kind.as_str_name(), name);
            assert_eq!(JobKind::try_from(value), Ok(kind));
        }
        assert_eq!(JobKind::Unspecified.as_str_name(), "JOB_KIND_UNSPECIFIED");

        let states = [
            (JobState::Pending, 1),
            (JobState::Running, 2),
            (JobState::Succeeded, 3),
            (JobState::Failed, 4),
            (JobState::Cancelled, 5),
        ];
        for (state, value) in states {
            assert_eq!(state as i32, value);
            assert_eq!(JobState::try_from(value), Ok(state));
        }
        assert_eq!(
            [
                metastore::InodeType::Unspecified as i32,
                metastore::InodeType::File as i32,
                metastore::InodeType::Directory as i32,
            ],
            [0, 1, 2]
        );
    }

    #[test]
    fn unknown_enum_value_is_not_silently_accepted() {
        let bytes = master::SubmitJobRequest {
            kind: 99,
            mount_id: 3,
            ..Default::default()
        }
        .encode_to_vec();
        let decoded = master::SubmitJobRequest::decode(bytes.as_slice()).unwrap();
        assert_eq!(decoded.kind, 99);
        assert_eq!(decoded.mount_id, 3);
        assert!(JobKind::try_from(decoded.kind).is_err());
    }

    #[test]
    fn slot_entry_roundtrips_between_common_and_proto() {
        for prev_primary in [None, Some(0), Some(9)] {
            let entry = CommonSlotEntry {
                slot_id: 5,
                epoch: 7,
                primary: 1,
                replicas: vec![10, 20],
                prev_primary,
            };
            let wire = master::SlotEntry::from(entry.clone());
            assert_eq!(CommonSlotEntry::from(wire.clone()), entry);
            let decoded = master::SlotEntry::decode(wire.encode_to_vec().as_slice()).unwrap();
            assert_eq!(CommonSlotEntry::from(decoded), entry);
        }
    }
}
