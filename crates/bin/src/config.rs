//! The config file, and how the command line completes it.

use std::{collections::BTreeMap, net::SocketAddr, path::Path};

use anyhow::{Context, anyhow};
use open_common::{MasterConfig, MetaStoreConfig, RaftConfig, WorkerConfig};
use serde::{Deserialize, Deserializer, de::DeserializeOwned};

#[cfg(all(
    feature = "role-master",
    feature = "role-metastore",
    feature = "role-worker"
))]
use open_common::DiskConfig;

#[cfg(all(
    feature = "role-master",
    feature = "role-metastore",
    feature = "role-worker"
))]
use crate::cli::AllInOneArgs;
#[cfg(feature = "role-master")]
use crate::cli::MasterArgs;
#[cfg(feature = "role-metastore")]
use crate::cli::MetastoreArgs;
#[cfg(feature = "role-worker")]
use crate::cli::WorkerArgs;

/// A cluster config file: a section per role, every one of them optional.
///
/// A role reads its own section and takes defaults for whatever is missing,
/// so one file can serve a whole deployment. A `raft` table is all or
/// nothing: once present it needs `node_id` and `peers`, with every voter's
/// id as a key.
///
/// ```toml
/// [master]
/// listen_addr = "10.0.0.1:9000"
/// data_dir = "/srv/master"
/// slot_count = 8192
/// replication_factor = 2
/// metastore_addrs = ["http://10.0.0.2:9100"]
///
/// [master.raft]
/// node_id = 1
/// peers = { 1 = "10.0.0.1:9001", 2 = "10.0.0.2:9001" }
///
/// [metastore]
/// listen_addr = "10.0.0.3:9100"
/// data_dir = "/srv/metastore"
/// backend = "rocksdb"
/// master_addr = "http://10.0.0.1:9000"
///
/// [worker]
/// data_addr = "10.0.0.4:9201"
/// control_addr = "10.0.0.4:9200"
/// master_addr = "http://10.0.0.1:9000"
/// disks = [{ path = "/nvme0/cache", capacity_bytes = 1099511627776 }]
/// ```
#[derive(Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ConfigFile {
    #[serde(deserialize_with = "role_section")]
    pub master: MasterConfig,
    #[serde(deserialize_with = "meta_store_section")]
    pub metastore: MetaStoreConfig,
    pub worker: WorkerConfig,
}

/// TOML keys are strings, and a voter's id is a number. So the `raft` table
/// is read apart from the rest of its section, and the ids parsed.
fn role_section<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: DeserializeOwned + RaftRole,
{
    let mut section = toml::Value::deserialize(deserializer)?;
    // `{:#}`: the whole chain, so that the message says what is wrong with the table.
    let raft =
        take_raft(&mut section).map_err(|error| serde::de::Error::custom(format!("{error:#}")))?;
    let mut config: T = section.try_into().map_err(serde::de::Error::custom)?;
    if let Some(raft) = raft {
        *config.raft_mut() = raft;
    }
    Ok(config)
}

fn meta_store_section<'de, D>(deserializer: D) -> Result<MetaStoreConfig, D::Error>
where
    D: Deserializer<'de>,
{
    role_section(deserializer)
}

/// A role whose node sits in a Raft group.
trait RaftRole: DeserializeOwned {
    fn raft_mut(&mut self) -> &mut RaftConfig;
}

impl RaftRole for MasterConfig {
    fn raft_mut(&mut self) -> &mut RaftConfig {
        &mut self.raft
    }
}

impl RaftRole for MetaStoreConfig {
    fn raft_mut(&mut self) -> &mut RaftConfig {
        &mut self.raft
    }
}

/// A `raft` table as the file writes it.
#[derive(Deserialize)]
struct RaftTable {
    node_id: u64,
    peers: BTreeMap<String, SocketAddr>,
}

/// Takes the `raft` table out of `section`, if it has one.
fn take_raft(section: &mut toml::Value) -> anyhow::Result<Option<RaftConfig>> {
    let Some(raft) = section
        .as_table_mut()
        .and_then(|table| table.remove("raft"))
    else {
        return Ok(None);
    };
    let raft: RaftTable = raft.try_into().context("in the `raft` table")?;
    let peers = raft
        .peers
        .into_iter()
        .map(|(id, address)| {
            let id = id.parse().with_context(|| format!("voter id `{id}`"))?;
            Ok((id, address))
        })
        .collect::<anyhow::Result<_>>()?;
    Ok(Some(RaftConfig {
        node_id: raft.node_id,
        peers,
    }))
}

impl ConfigFile {
    /// The config in the file at `path`; the defaults when there is none.
    ///
    /// Errors say what is wrong where, in one message: the command line
    /// prints them as they are.
    fn load(path: Option<&Path>) -> anyhow::Result<Self> {
        let Some(path) = path else {
            return Ok(Self::default());
        };
        let text = std::fs::read_to_string(path)
            .map_err(|error| anyhow!("cannot read config file {}: {error}", path.display()))?;
        Self::parse(&text)
            .map_err(|error| anyhow!("{} is not a config file: {error}", path.display()))
    }

    fn parse(text: &str) -> anyhow::Result<Self> {
        Ok(toml::from_str(text)?)
    }
}

/// The Master's config: the `[master]` section, under the command line.
#[cfg(feature = "role-master")]
pub fn master_config(args: MasterArgs) -> anyhow::Result<MasterConfig> {
    Ok(with_master_args(
        ConfigFile::load(args.config.config.as_deref())?.master,
        args,
    ))
}

/// Puts whatever the command line says over `config`. A flag left out keeps
/// the value `config` has; a repeatable one given replaces the list.
#[cfg(feature = "role-master")]
fn with_master_args(mut config: MasterConfig, args: MasterArgs) -> MasterConfig {
    config.http_addr = args.http_addr.or(config.http_addr);
    if let Some(listen) = args.listen {
        config.listen_addr = listen;
    }
    if let Some(data_dir) = args.data_dir {
        config.data_dir = data_dir;
    }
    if let Some(node_id) = args.raft_id {
        config.raft.node_id = node_id;
    }
    if !args.voter.is_empty() {
        config.raft.peers = args.voter.into_iter().collect();
    }
    if let Some(slot_count) = args.slot_count {
        config.slot_count = slot_count;
    }
    if let Some(replication_factor) = args.replication_factor {
        config.replication_factor = replication_factor;
    }
    if !args.metastore_addr.is_empty() {
        config.metastore_addrs = args.metastore_addr;
    }
    config
}

/// The MetaStore's config: the `[metastore]` section, under the command line.
#[cfg(feature = "role-metastore")]
pub fn metastore_config(args: MetastoreArgs) -> anyhow::Result<MetaStoreConfig> {
    Ok(with_metastore_args(
        ConfigFile::load(args.config.config.as_deref())?.metastore,
        args,
    ))
}

#[cfg(feature = "role-metastore")]
fn with_metastore_args(mut config: MetaStoreConfig, args: MetastoreArgs) -> MetaStoreConfig {
    if let Some(listen) = args.listen {
        config.listen_addr = listen;
    }
    if let Some(data_dir) = args.data_dir {
        config.data_dir = data_dir;
    }
    if let Some(node_id) = args.raft_id {
        config.raft.node_id = node_id;
    }
    if !args.voter.is_empty() {
        config.raft.peers = args.voter.into_iter().collect();
    }
    if let Some(master) = args.master {
        config.master_addr = master;
    }
    if let Some(backend) = args.backend {
        config.backend = backend.into();
    }
    config
}

/// The Worker's config: the `[worker]` section, under the command line.
#[cfg(feature = "role-worker")]
pub fn worker_config(args: WorkerArgs) -> anyhow::Result<WorkerConfig> {
    let config = with_worker_args(
        ConfigFile::load(args.config.config.as_deref())?.worker,
        args,
    );
    if config.disks.is_empty() {
        anyhow::bail!("a worker needs a cache disk: pass --disk PATH:CAPACITY_BYTES");
    }
    Ok(config)
}

#[cfg(feature = "role-worker")]
fn with_worker_args(mut config: WorkerConfig, args: WorkerArgs) -> WorkerConfig {
    if let Some(key) = args.worker_key {
        config.worker_key = key;
    }
    if let Some(data_addr) = args.data_addr {
        config.data_addr = data_addr;
    }
    if let Some(control_addr) = args.control_addr {
        config.control_addr = control_addr;
    }
    if let Some(master) = args.master {
        config.master_addr = master;
    }
    if !args.disk.is_empty() {
        config.disks = args.disk;
    }
    config
}

/// How `all-in-one` lays the roles out.
#[cfg(all(
    feature = "role-master",
    feature = "role-metastore",
    feature = "role-worker"
))]
#[derive(Debug, PartialEq, Eq)]
pub struct Layout {
    pub master: MasterConfig,
    pub metastore: MetaStoreConfig,
    pub workers: Vec<WorkerConfig>,
}

#[cfg(all(
    feature = "role-master",
    feature = "role-metastore",
    feature = "role-worker"
))]
impl Layout {
    /// One process standing in for a cluster: every role on localhost, each
    /// Raft group a single voter, one disk per worker, all state under
    /// `data_dir`.
    pub fn new(args: &AllInOneArgs) -> anyhow::Result<Self> {
        let master_addr = format!("http://{}", args.master_addr);
        Ok(Self {
            master: MasterConfig {
                http_addr: args.http_addr,
                listen_addr: args.master_addr,
                raft: single_voter(args.master_addr)?,
                data_dir: args.data_dir.join("master"),
                metastore_addrs: vec![format!("http://{}", args.metastore_addr)],
                ..MasterConfig::default()
            },
            metastore: MetaStoreConfig {
                listen_addr: args.metastore_addr,
                raft: single_voter(args.metastore_addr)?,
                data_dir: args.data_dir.join("metastore"),
                backend: args.backend.into(),
                master_addr: master_addr.clone(),
                ..MetaStoreConfig::default()
            },
            workers: (0..args.workers)
                .map(|i| WorkerConfig {
                    // Port 0: the system picks a free one, and the handle reports it.
                    data_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
                    control_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
                    master_addr: master_addr.clone(),
                    disks: vec![DiskConfig {
                        path: args.data_dir.join(format!("worker-{i}")).join("cache"),
                        capacity_bytes: args.disk_bytes,
                    }],
                    ..WorkerConfig::default()
                })
                .collect(),
        })
    }
}

/// This node alone as the only voter of a Raft group, listening one port
/// above the node's gRPC address.
#[cfg(all(
    feature = "role-master",
    feature = "role-metastore",
    feature = "role-worker"
))]
fn single_voter(addr: SocketAddr) -> anyhow::Result<RaftConfig> {
    if addr.port() == 0 {
        anyhow::bail!("{addr} must specify a non-zero port in all-in-one mode");
    }
    let raft_port = addr.port().checked_add(1).ok_or_else(|| {
        anyhow::anyhow!("{addr} leaves no port for Raft, which listens one port above")
    })?;
    Ok(RaftConfig {
        node_id: 1,
        peers: BTreeMap::from([(1, SocketAddr::new(addr.ip(), raft_port))]),
    })
}

#[cfg(all(
    test,
    feature = "role-master",
    feature = "role-metastore",
    feature = "role-worker"
))]
mod tests {
    use std::{collections::BTreeMap, net::SocketAddr, path::PathBuf};

    use clap::Args;
    fn addr(text: &str) -> SocketAddr {
        text.parse().unwrap()
    }
    use open_common::{DiskConfig, MetaBackend, RaftConfig};

    use super::*;
    use crate::cli::AllInOneArgs;

    /// A file that says something about every role.
    const FULL: &str = r#"
        [master]
        listen_addr = "10.0.0.1:9000"
        http_addr = "127.0.0.1:9002"
        http_mounts = ["ds"]
        http_token = "test-only"
        data_dir = "/srv/master"
        slot_count = 8192
        replication_factor = 2
        metastore_addrs = ["http://10.0.0.2:9100"]

        [master.raft]
        node_id = 3
        peers = { 1 = "10.0.0.1:9001", 3 = "10.0.0.3:9001" }

        [metastore]
        listen_addr = "10.0.0.3:9100"
        data_dir = "/srv/metastore"
        backend = "memory"
        inode_cache_bytes = 4294967296
        dentry_cache_bytes = 0
        master_addr = "http://10.0.0.1:9000"

        [metastore.raft]
        node_id = 1
        peers = { 1 = "10.0.0.3:9101" }

        [worker]
        data_addr = "10.0.0.4:9201"
        control_addr = "10.0.0.4:9200"
        master_addr = "http://10.0.0.1:9000"
        disks = [{ path = "/nvme0/cache", capacity_bytes = 1099511627776 }]
    "#;

    /// The role arguments of the command line `words`.
    fn role_args<T: Args>(words: &[&str]) -> T {
        let command = T::augment_args(clap::Command::new("role"));
        T::from_arg_matches(&command.get_matches_from(words)).unwrap()
    }

    #[test]
    fn a_file_that_says_everything_reads_back() {
        let config = ConfigFile::parse(FULL).unwrap();
        assert_eq!(config.master.listen_addr, addr("10.0.0.1:9000"));
        assert_eq!(config.master.data_dir, PathBuf::from("/srv/master"));
        assert_eq!(
            (config.master.slot_count, config.master.replication_factor),
            (8192, 2)
        );
        assert_eq!(config.master.metastore_addrs, ["http://10.0.0.2:9100"]);
        assert_eq!(config.master.raft.node_id, 3);
        // Voter ids are integers, though TOML keys are strings.
        assert_eq!(
            config.master.raft.peers,
            BTreeMap::from([(1, addr("10.0.0.1:9001")), (3, addr("10.0.0.3:9001"))])
        );

        assert_eq!(config.metastore.listen_addr, addr("10.0.0.3:9100"));
        assert_eq!(config.metastore.data_dir, PathBuf::from("/srv/metastore"));
        assert_eq!(config.metastore.backend, MetaBackend::Memory);
        assert_eq!(config.metastore.inode_cache_bytes, 1 << 32);
        assert_eq!(config.metastore.dentry_cache_bytes, 0);
        assert_eq!(config.metastore.master_addr, "http://10.0.0.1:9000");
        assert_eq!(
            config.metastore.raft,
            RaftConfig {
                node_id: 1,
                peers: BTreeMap::from([(1, addr("10.0.0.3:9101"))])
            }
        );

        assert_eq!(config.worker.data_addr, addr("10.0.0.4:9201"));
        assert_eq!(config.worker.control_addr, addr("10.0.0.4:9200"));
        assert_eq!(config.worker.master_addr, "http://10.0.0.1:9000");
        assert_eq!(
            config.worker.disks,
            [DiskConfig {
                path: PathBuf::from("/nvme0/cache"),
                capacity_bytes: 1099511627776
            }]
        );
    }

    #[test]
    fn whatever_is_left_out_takes_its_default() {
        assert_eq!(ConfigFile::parse("").unwrap(), ConfigFile::default());

        let config = ConfigFile::parse("[worker]\nheartbeat_interval_ms = 250").unwrap();
        assert_eq!(config.worker.heartbeat_interval_ms, 250);
        assert_eq!(
            (config.worker.data_addr, config.worker.disks.len()),
            (WorkerConfig::default().data_addr, 0)
        );
        assert_eq!(
            (config.master, config.metastore),
            (MasterConfig::default(), MetaStoreConfig::default())
        );

        // The defaults are one node of each on this machine.
        let defaults = ConfigFile::default();
        assert_eq!(defaults.master.listen_addr.port(), 9000);
        assert_eq!(defaults.metastore.listen_addr.port(), 9100);
        assert_eq!(defaults.metastore.backend, MetaBackend::RocksDb);
        assert_eq!(defaults.worker.master_addr, "http://127.0.0.1:9000");
    }

    #[test]
    fn worker_background_budget() {
        let default = ConfigFile::default().worker.background;
        assert_eq!((default.mib_per_sec, default.concurrency.get()), (64, 4));
        let config =
            ConfigFile::parse("[worker.background]\nmib_per_sec = 1\nconcurrency = 2").unwrap();
        let budget = config.worker.background;
        assert_eq!((budget.mib_per_sec, budget.concurrency.get()), (1, 2));
        assert!(ConfigFile::parse("[worker.background]\nconcurrency = 0").is_err());
    }

    #[test]
    fn what_is_not_understood_is_refused() {
        // A misspelt section would silently do nothing.
        let error = ConfigFile::parse("[mastre]\nbackend = \"memory\"").unwrap_err();
        assert!(
            error.to_string().contains("unknown field `mastre`"),
            "{error:#}"
        );

        assert!(ConfigFile::parse("[master").is_err());
        assert!(ConfigFile::parse("[worker]\nheartbeat_interval_ms = \"slow\"").is_err());

        let missing =
            ConfigFile::load(Some(Path::new("/nonexistent/open-store.toml"))).unwrap_err();
        assert!(
            missing
                .to_string()
                .contains("cannot read config file /nonexistent/open-store.toml"),
            "{missing:#}"
        );
    }

    #[test]
    fn flags_override_the_file_and_the_rest_of_it_stays() {
        let file = ConfigFile::parse(FULL).unwrap();

        let master = with_master_args(
            file.master.clone(),
            role_args(&[
                "master",
                "--listen",
                "127.0.0.1:19000",
                "--http-addr",
                "127.0.0.1:19002",
                "--voter",
                "1=127.0.0.1:19001",
                "--metastore-addr",
                "http://only:9100",
            ]),
        );
        assert_eq!(master.listen_addr, addr("127.0.0.1:19000"));
        assert_eq!(file.master.http_addr, Some(addr("127.0.0.1:9002")));
        assert_eq!(master.http_addr, Some(addr("127.0.0.1:19002")));
        assert_eq!(master.http_mounts, ["ds"]);
        assert!(!format!("{master:?}").contains("test-only"));
        assert_eq!(master.data_dir, PathBuf::from("/srv/master"));
        assert_eq!(master.raft.node_id, 3);
        // A list given on the command line replaces the one in the file.
        assert_eq!(
            master.raft.peers,
            BTreeMap::from([(1, addr("127.0.0.1:19001"))])
        );
        assert_eq!(master.metastore_addrs, ["http://only:9100"]);
        assert_eq!((master.slot_count, master.replication_factor), (8192, 2));
        // Nothing on the command line: the file as it is.
        assert_eq!(
            with_master_args(file.master.clone(), role_args(&["master"])),
            file.master
        );

        let metastore = with_metastore_args(
            file.metastore.clone(),
            role_args(&[
                "metastore",
                "--backend",
                "rocksdb",
                "--master",
                "http://other:9000",
                "--raft-id",
                "7",
            ]),
        );
        assert_eq!(metastore.backend, MetaBackend::RocksDb);
        assert_eq!(metastore.master_addr, "http://other:9000");
        assert_eq!(metastore.raft.node_id, 7);
        assert_eq!(metastore.listen_addr, addr("10.0.0.3:9100"));
        assert_eq!(metastore.data_dir, PathBuf::from("/srv/metastore"));
        assert_eq!(
            metastore.raft.peers,
            BTreeMap::from([(1, addr("10.0.0.3:9101"))])
        );

        let worker = with_worker_args(
            file.worker,
            role_args(&["worker", "--data-addr", "127.0.0.1:19201", "--disk", "/x:1"]),
        );
        assert_eq!(worker.data_addr, addr("127.0.0.1:19201"));
        assert_eq!(worker.control_addr, addr("10.0.0.4:9200"));
        assert_eq!(worker.master_addr, "http://10.0.0.1:9000");
        assert_eq!(
            worker.disks,
            [DiskConfig {
                path: PathBuf::from("/x"),
                capacity_bytes: 1
            }]
        );
        assert_eq!(
            worker.heartbeat_interval_ms,
            WorkerConfig::default().heartbeat_interval_ms
        );
    }

    #[test]
    fn a_raft_table_needs_both_fields_and_numeric_voter_ids() {
        let error = |raft: &str| {
            ConfigFile::parse(&format!("[metastore.raft]\n{raft}"))
                .unwrap_err()
                .to_string()
        };
        assert!(
            error("node_id = 1").contains("in the `raft` table: missing field `peers`"),
            "{}",
            error("node_id = 1")
        );
        assert!(
            error("peers = { 1 = \"10.0.0.3:9101\" }")
                .contains("in the `raft` table: missing field `node_id`")
        );
        assert!(
            error("node_id = 1\npeers = { one = \"10.0.0.3:9101\" }")
                .contains("voter id `one`: invalid digit found in string")
        );
        // A `raft` table with nothing in it is no Raft group either.
        assert!(
            error("").contains("in the `raft` table: missing field `node_id`"),
            "{}",
            error("")
        );
    }

    #[test]
    fn a_worker_without_a_disk_is_refused() {
        let error = worker_config(role_args(&["worker"])).unwrap_err();
        assert!(
            error.to_string().contains("a worker needs a cache disk"),
            "{error:#}"
        );
    }

    #[test]
    fn all_in_one_wires_the_roles_together() {
        let layout = Layout::new(&role_args::<AllInOneArgs>(&[
            "all-in-one",
            "--workers",
            "3",
            "--data-dir",
            "/tmp/aio",
            "--master-addr",
            "127.0.0.1:19000",
            "--metastore-addr",
            "127.0.0.1:19100",
            "--backend",
            "memory",
            "--disk-bytes",
            "123",
        ]))
        .unwrap();

        // The Master hands out the MetaStore's address, as it was told.
        assert_eq!(layout.master.listen_addr, addr("127.0.0.1:19000"));
        assert_eq!(
            layout.master.raft,
            RaftConfig {
                node_id: 1,
                peers: BTreeMap::from([(1, addr("127.0.0.1:19001"))])
            }
        );
        assert_eq!(layout.master.data_dir, PathBuf::from("/tmp/aio/master"));
        assert_eq!(layout.master.metastore_addrs, ["http://127.0.0.1:19100"]);
        assert_eq!(
            (layout.master.slot_count, layout.master.replication_factor),
            (4096, 1)
        );

        // The MetaStore follows that Master.
        assert_eq!(
            layout.metastore,
            MetaStoreConfig {
                listen_addr: addr("127.0.0.1:19100"),
                raft: RaftConfig {
                    node_id: 1,
                    peers: BTreeMap::from([(1, addr("127.0.0.1:19101"))])
                },
                data_dir: PathBuf::from("/tmp/aio/metastore"),
                backend: MetaBackend::Memory,
                master_addr: "http://127.0.0.1:19000".into(),
                ..MetaStoreConfig::default()
            }
        );

        // Every worker follows it too, on a port of its own, with a disk of its own.
        assert_eq!(layout.workers.len(), 3);
        for (i, worker) in layout.workers.iter().enumerate() {
            assert_eq!(worker.data_addr.port(), 0);
            assert_eq!(worker.control_addr.port(), 0);
            assert_eq!(worker.master_addr, "http://127.0.0.1:19000");
            assert_eq!(
                worker.disks,
                [DiskConfig {
                    path: PathBuf::from(format!("/tmp/aio/worker-{i}/cache")),
                    capacity_bytes: 123
                }]
            );
        }

        // The highest port leaves none for Raft.
        assert!(
            Layout::new(&role_args(&[
                "all-in-one",
                "--master-addr",
                "127.0.0.1:65535"
            ]))
            .is_err()
        );
    }
}
