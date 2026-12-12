//! The command line: what running a role takes, and what acting on a running
//! cluster takes.

use std::path::PathBuf;

use clap::{Args, Parser, Subcommand, ValueEnum};

#[cfg(any(
    feature = "role-master",
    feature = "role-metastore",
    feature = "role-worker",
    feature = "role-s3-gateway"
))]
use std::net::SocketAddr;

#[cfg(any(
    all(
        feature = "role-master",
        feature = "role-metastore",
        feature = "role-worker"
    ),
    feature = "role-s3-gateway"
))]
/// `127.0.0.1:port`, for defaults.
fn local(port: u16) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], port))
}

#[derive(Debug, Parser)]
#[command(
    name = "open-store",
    version,
    about = "Distributed read-only object storage cache layer"
)]
pub struct Cli {
    /// Events to log, from `error` (least) to `trace` (most).
    ///
    /// Without it `RUST_LOG` applies, and `info` when that is unset too.
    #[arg(long, global = true, value_name = "LEVEL", value_enum)]
    pub log_level: Option<LogLevel>,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum LogLevel {
    Error,
    Warn,
    Info,
    Debug,
    Trace,
}

impl std::fmt::Display for LogLevel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Error => "error",
            Self::Warn => "warn",
            Self::Info => "info",
            Self::Debug => "debug",
            Self::Trace => "trace",
        })
    }
}

/// What to do: run a role of the cluster, or act on a running one.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Run the Master: the mount registry and the cluster view.
    #[cfg(feature = "role-master")]
    Master(MasterArgs),

    /// Run a MetaStore: the directory tree and the file versions.
    #[cfg(feature = "role-metastore")]
    Metastore(MetastoreArgs),

    /// Run a Worker: serve cached blocks and fetch what is missing.
    #[cfg(feature = "role-worker")]
    Worker(WorkerArgs),

    #[cfg(all(feature = "role-client", not(feature = "role-worker")))]
    #[command(subcommand)]
    Worker(WorkerAction),

    /// Run a whole cluster in this process: a Master, a MetaStore and workers.
    #[cfg(all(
        feature = "role-master",
        feature = "role-metastore",
        feature = "role-worker"
    ))]
    AllInOne(AllInOneArgs),

    /// Mount the cluster read-only at a directory.
    #[cfg(feature = "role-fuse")]
    Fuse(FuseArgs),

    /// Serve the cluster as a read-only S3 endpoint.
    #[cfg(feature = "role-s3-gateway")]
    S3Gateway(S3GatewayArgs),

    /// Register, list and remove buckets.
    #[cfg(feature = "role-client")]
    Mount(MountArgs),

    /// Look at a file's object again, and move on to its new version if it changed.
    #[cfg(feature = "role-client")]
    Refresh(RefreshArgs),

    /// List a directory.
    #[cfg(feature = "role-client")]
    Ls(LsArgs),

    /// Show the attributes of a file or directory.
    #[cfg(feature = "role-client")]
    Stat(StatArgs),

    /// Write a file to stdout.
    #[cfg(feature = "role-client")]
    Cat(CatArgs),

    /// Hand work to the Master, and ask how it goes: jobs.
    #[cfg(feature = "role-client")]
    Job(JobArgs),

    /// Warm a path's blocks up before readers come: a `load` job.
    #[cfg(feature = "role-client")]
    Load(LoadArgs),

    /// Drop a path's cached blocks: a `free` job.
    #[cfg(feature = "role-client")]
    Free(FreeArgs),
}

/// Mount the cluster read-only at a directory.
#[cfg(feature = "role-fuse")]
#[derive(Debug, Args)]
pub struct FuseArgs {
    #[command(flatten)]
    pub cluster: MasterAddress,

    /// The directory to mount the cluster at.
    #[arg(long, value_name = "DIR")]
    pub mountpoint: PathBuf,

    /// How long the attributes of an entry may be cached, in milliseconds.
    #[arg(long, value_name = "MS")]
    pub attr_ttl_ms: Option<u64>,

    /// How long an entry itself may be cached, in milliseconds.
    #[arg(long, value_name = "MS")]
    pub entry_ttl_ms: Option<u64>,

    /// Let users other than the one mounting read from it too.
    #[arg(long)]
    pub allow_other: bool,

    /// Serve read-only file data through the kernel page cache with version isolation.
    #[arg(long)]
    pub cached_read: bool,
}

/// Serve the cluster as a read-only S3 endpoint.
#[cfg(feature = "role-s3-gateway")]
#[derive(Debug, Args)]
pub struct S3GatewayArgs {
    #[command(flatten)]
    pub cluster: MasterAddress,

    /// The address to listen on. Buckets are addressed path-style,
    /// `http://host:port/<bucket>/<key>`.
    #[arg(long, value_name = "ADDR", default_value_t = local(9300))]
    pub listen: SocketAddr,
}

#[cfg(feature = "role-client")]
#[derive(Debug, Subcommand)]
pub enum WorkerAction {
    List(client_args::MasterAddress),
    Remove {
        #[command(flatten)]
        cluster: client_args::MasterAddress,
        #[arg(long)]
        id: u64,
    },
}

/// Where the MetaStore keeps the directory tree.
#[cfg(feature = "role-metastore")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum Backend {
    /// The production default, kept on disk.
    #[value(name = "rocksdb")]
    RocksDb,
    /// In memory only, gone with the process. For tests.
    Memory,
}

#[cfg(feature = "role-metastore")]
impl From<Backend> for open_common::MetaBackend {
    fn from(backend: Backend) -> Self {
        match backend {
            Backend::RocksDb => Self::RocksDb,
            Backend::Memory => Self::Memory,
        }
    }
}

/// A `--config` file of a role: one TOML file with a section per role. The
/// role reads its own section; its flags override what the section says.
#[derive(Debug, Args)]
pub struct ConfigArg {
    /// Cluster config file to read this role's section from. The flags
    /// override it.
    #[arg(long, value_name = "FILE")]
    pub config: Option<PathBuf>,
}

/// Run the Master: the mount registry and the cluster view.
#[cfg(feature = "role-master")]
#[derive(Debug, Args)]
pub struct MasterArgs {
    /// Optional job HTTP API listener. Set OPEN_STORE_HTTP_TOKEN for bearer auth.
    #[arg(long, value_name = "ADDR")]
    pub http_addr: Option<SocketAddr>,

    #[command(flatten)]
    pub config: ConfigArg,

    /// Control-plane gRPC address to listen on.
    #[arg(long, value_name = "ADDR")]
    pub listen: Option<SocketAddr>,

    /// Directory for the Raft log and the snapshots.
    #[arg(long, value_name = "DIR")]
    pub data_dir: Option<PathBuf>,

    /// This node's id among the Raft voters.
    #[arg(long, value_name = "ID")]
    pub raft_id: Option<u64>,

    /// A Raft voter, this node included. Repeat for every voter.
    #[arg(long, value_name = "ID=ADDR", value_parser = parse_voter)]
    pub voter: Vec<(u64, SocketAddr)>,

    /// Virtual slots the cluster spreads its blocks over.
    #[arg(long)]
    pub slot_count: Option<u32>,

    /// Cache copies per slot, the primary included.
    #[arg(long)]
    pub replication_factor: Option<usize>,

    /// Comma-separated gRPC replica URLs for one MetaStore shard, primary first. Repeat for each shard.
    #[arg(long, value_name = "URL")]
    pub metastore_addr: Vec<String>,
}

#[cfg(any(feature = "role-master", feature = "role-metastore"))]
fn parse_voter(value: &str) -> Result<(u64, SocketAddr), String> {
    let (id, address) = value.split_once('=').ok_or("expected `id=address`")?;
    let id = id.parse().map_err(|_| format!("`{id}` is no voter id"))?;
    let address = address
        .parse()
        .map_err(|_| format!("`{address}` is no socket address"))?;
    Ok((id, address))
}

/// Run a MetaStore: the directory tree and the file versions.
#[cfg(feature = "role-metastore")]
#[derive(Debug, Args)]
pub struct MetastoreArgs {
    #[command(flatten)]
    pub config: ConfigArg,

    /// gRPC address to listen on.
    #[arg(long, value_name = "ADDR")]
    pub listen: Option<SocketAddr>,

    /// Directory for the Raft log, the snapshots and the directory tree.
    #[arg(long, value_name = "DIR")]
    pub data_dir: Option<PathBuf>,

    /// This node's id among the Raft voters.
    #[arg(long, value_name = "ID")]
    pub raft_id: Option<u64>,

    /// A Raft voter, this node included. Repeat for every voter.
    #[arg(long, value_name = "ID=ADDR", value_parser = parse_voter)]
    pub voter: Vec<(u64, SocketAddr)>,

    /// gRPC address of the Master to sync the mount table from.
    #[arg(long, value_name = "URL")]
    pub master: Option<String>,

    /// Where to keep the directory tree.
    #[arg(long, value_enum)]
    pub backend: Option<Backend>,
}

/// Run a Worker: serve cached blocks and fetch what is missing.
#[cfg(feature = "role-worker")]
#[derive(Debug, Args)]
pub struct WorkerArgs {
    #[arg(long)]
    pub worker_key: Option<String>,
    #[cfg(feature = "role-client")]
    #[command(subcommand)]
    pub action: Option<WorkerAction>,
    #[command(flatten)]
    pub config: ConfigArg,

    /// Data-plane TCP address, reachable from clients and peers.
    #[arg(long, value_name = "ADDR")]
    pub data_addr: Option<SocketAddr>,

    /// Control-plane gRPC address, reachable from the Master.
    #[arg(long, value_name = "ADDR")]
    pub control_addr: Option<SocketAddr>,

    /// gRPC address of the Master to register with.
    #[arg(long, value_name = "URL")]
    pub master: Option<String>,

    /// A cache disk. Repeat for every disk.
    #[arg(long, value_name = "PATH:CAPACITY_BYTES", value_parser = parse_disk)]
    pub disk: Vec<open_common::DiskConfig>,

    /// HTTP address to serve the worker's Prometheus metrics on (`/metrics`)
    /// and its liveness check (`/healthz`). Not served when left out.
    #[arg(long, value_name = "ADDR")]
    pub metrics_addr: Option<SocketAddr>,
}

#[cfg(feature = "role-worker")]
fn parse_disk(value: &str) -> Result<open_common::DiskConfig, String> {
    let (path, capacity) = value
        .rsplit_once(':')
        .ok_or("expected `path:capacity_bytes`")?;
    if path.is_empty() {
        return Err("expected `path:capacity_bytes`".into());
    }
    let capacity_bytes = capacity
        .parse()
        .map_err(|_| format!("`{capacity}` is no number of bytes"))?;
    Ok(open_common::DiskConfig {
        path: PathBuf::from(path),
        capacity_bytes,
    })
}

/// Run a whole cluster in this process: a Master, a MetaStore and workers.
#[cfg(all(
    feature = "role-master",
    feature = "role-metastore",
    feature = "role-worker"
))]
#[derive(Debug, Args)]
pub struct AllInOneArgs {
    /// Optional job HTTP API listener. Set OPEN_STORE_HTTP_TOKEN for bearer auth.
    #[arg(long, value_name = "ADDR")]
    pub http_addr: Option<SocketAddr>,

    /// Directory for everyone's state: `master/`, `metastore/` and `worker-N/` below it.
    #[arg(long, value_name = "DIR", default_value = "data")]
    pub data_dir: PathBuf,

    /// How many workers to run.
    #[arg(long, value_name = "N", default_value_t = 1, value_parser = clap::value_parser!(u64).range(1..))]
    pub workers: u64,

    /// gRPC address for the Master to listen on. Raft listens one port above.
    #[arg(long, value_name = "ADDR", default_value_t = local(9000))]
    pub master_addr: SocketAddr,

    /// gRPC address for the MetaStore to listen on. Raft listens one port above.
    #[arg(long, value_name = "ADDR", default_value_t = local(9100))]
    pub metastore_addr: SocketAddr,

    /// Where to keep the directory tree.
    #[arg(long, value_enum, default_value_t = Backend::RocksDb)]
    pub backend: Backend,

    /// Cache capacity of each worker's disk, in bytes.
    #[arg(long, value_name = "BYTES", default_value_t = 1 << 30)]
    pub disk_bytes: u64,

    /// HTTP address to serve the workers' Prometheus metrics on (`/metrics`),
    /// summed over the workers, and their liveness check (`/healthz`). Not
    /// served when left out.
    #[arg(long, value_name = "ADDR")]
    pub metrics_addr: Option<SocketAddr>,
}

#[cfg(feature = "role-client")]
mod client_args {
    use super::*;

    /// Every client command finds the cluster through its Master.
    #[derive(Debug, Args)]
    pub struct MasterAddress {
        /// gRPC address of the Master.
        #[arg(long, value_name = "URL", default_value = "http://127.0.0.1:9000")]
        pub master: String,
    }

    /// Register, list and remove buckets.
    #[derive(Debug, Args)]
    pub struct MountArgs {
        #[command(subcommand)]
        pub command: MountCommand,
    }

    #[derive(Debug, Subcommand)]
    pub enum MountCommand {
        /// Register a bucket. It shows up as the directory `/<name>` once imported.
        Create(MountCreateArgs),

        /// List the registered mounts.
        List(MountListArgs),

        /// Remove a mount. Its files can no longer be read.
        Delete(MountDeleteArgs),
    }

    /// Register a bucket.
    #[derive(Debug, Args)]
    pub struct MountCreateArgs {
        #[command(flatten)]
        pub cluster: MasterAddress,

        /// Name of the directory the mount shows up as.
        #[arg(long)]
        pub name: String,

        /// S3-compatible endpoint, for example `https://s3.us-west-2.amazonaws.com`.
        #[arg(long)]
        pub endpoint: String,

        /// Signing region of the bucket.
        #[arg(long)]
        pub region: String,

        /// Bucket of the object store.
        #[arg(long)]
        pub bucket: String,

        /// Key prefix every path of the mount is relative to.
        #[arg(long, default_value = "")]
        pub prefix: String,

        /// Access key of the bucket. Goes together with `--secret-key`;
        /// neither means a public bucket.
        #[arg(long, requires = "secret_key")]
        pub access_key: Option<String>,

        /// Secret key that goes with `--access-key`.
        #[arg(long, requires = "access_key")]
        pub secret_key: Option<String>,

        /// Block size of the files of this mount, in bytes.
        #[arg(long, default_value_t = open_common::DEFAULT_BLOCK_SIZE)]
        pub block_size: u32,
    }

    /// List the registered mounts.
    #[derive(Debug, Args)]
    pub struct MountListArgs {
        #[command(flatten)]
        pub cluster: MasterAddress,
    }

    /// Remove a mount.
    #[derive(Debug, Args)]
    pub struct MountDeleteArgs {
        #[command(flatten)]
        pub cluster: MasterAddress,

        /// The mount's id, as `mount list` shows.
        pub mount_id: u32,
    }

    #[derive(Debug, Args)]
    pub struct JobImportArgs {
        #[command(flatten)]
        pub cluster: MasterAddress,

        /// Absolute path including the mount name, e.g. /ds or /ds/train.
        pub path: String,
    }

    /// Look at a file's object again, and move on to its new version if it changed.
    #[derive(Debug, Args)]
    pub struct RefreshArgs {
        #[command(flatten)]
        pub cluster: MasterAddress,

        /// The file.
        #[arg(default_value = "/")]
        pub path: String,
    }

    /// List a directory.
    #[derive(Debug, Args)]
    pub struct LsArgs {
        #[command(flatten)]
        pub cluster: MasterAddress,

        #[arg(default_value = "/")]
        pub path: String,
    }

    /// Show the attributes of a file or directory.
    #[derive(Debug, Args)]
    pub struct StatArgs {
        #[command(flatten)]
        pub cluster: MasterAddress,

        #[arg(default_value = "/")]
        pub path: String,
    }

    /// Write a file to stdout.
    #[derive(Debug, Args)]
    pub struct CatArgs {
        #[command(flatten)]
        pub cluster: MasterAddress,

        #[arg(default_value = "/")]
        pub path: String,

        /// Byte offset to start at.
        #[arg(long)]
        pub offset: Option<u64>,

        /// How many bytes to write. To the end of the file if unset.
        #[arg(long)]
        pub len: Option<u64>,
    }

    /// Hand work to the Master, and ask how it goes.
    #[derive(Debug, Args)]
    pub struct JobArgs {
        #[command(subcommand)]
        pub command: JobCommand,
    }

    #[derive(Debug, Subcommand)]
    pub enum JobCommand {
        /// Queue a recursive metadata import and return the job ID immediately.
        Import(JobImportArgs),

        /// Hand the Master a job to run in the background.
        Submit(JobSubmitArgs),

        /// The state and the progress of a job.
        Status(JobStatusArgs),

        /// Stop a job. Already committed work is retained.
        Cancel(JobCancelArgs),
    }

    /// What a job does.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
    pub enum JobType {
        /// Bring a path's blocks in from the object store: warm up before readers come.
        Load,
        /// Drop a path's cached blocks.
        Free,
        /// Copy a path's cached blocks to the other workers of their slots.
        Replicate,
        /// Import metadata without fetching file data.
        Import,
    }

    #[cfg(feature = "role-client")]
    impl From<JobType> for open_client::JobKind {
        fn from(kind: JobType) -> Self {
            match kind {
                JobType::Load => Self::Load,
                JobType::Free => Self::Free,
                JobType::Replicate => Self::Replicate,
                JobType::Import => Self::Import,
            }
        }
    }

    /// Hand the Master a job.
    #[derive(Debug, Args)]
    pub struct JobSubmitArgs {
        #[command(flatten)]
        pub cluster: MasterAddress,

        /// What the job does.
        #[arg(long = "type", value_enum, value_name = "KIND")]
        pub kind: JobType,

        /// Mount ID for block jobs. Omit for import by absolute path.
        #[arg(long, required_if_eq_any = [("kind", "load"), ("kind","free"), ("kind","replicate")])]
        pub mount_id: Option<u32>,

        /// Absolute path for import, or a path relative to the given mount.
        #[arg(long)]
        pub path: String,

        /// Also cover everything below a directory.
        #[arg(long)]
        pub recursive: bool,

        /// Copies per block to end up with, the primary worker's included.
        /// A `replicate` job's; the Master's default if left out.
        #[arg(long)]
        pub replicas: Option<u32>,

        /// How many bytes per second each worker may fetch at most.
        /// No cap if left out.
        #[arg(long)]
        pub bandwidth_limit: Option<u64>,
    }

    #[derive(Debug, Args)]
    pub struct JobStatusArgs {
        #[command(flatten)]
        pub cluster: MasterAddress,

        /// The job's id, as handing it over reported.
        pub job_id: u64,
    }

    #[derive(Debug, Args)]
    pub struct JobCancelArgs {
        #[command(flatten)]
        pub cluster: MasterAddress,

        /// The job's id, as handing it over reported.
        pub job_id: u64,
    }

    /// The path a job covers, on one mount.
    #[derive(Debug, Args)]
    pub struct JobTarget {
        /// The mount's id, as `mount list` shows.
        pub mount_id: u32,

        /// Object, or directory, relative to the root of the mount.
        pub path: String,

        /// Also cover everything below a directory.
        #[arg(long)]
        pub recursive: bool,
    }

    /// A `load` job the short way: warm a path's blocks up.
    #[derive(Debug, Args)]
    pub struct LoadArgs {
        #[command(flatten)]
        pub cluster: MasterAddress,

        #[command(flatten)]
        pub target: JobTarget,

        /// Copies per block to end up with, the primary worker's included.
        /// The Master's default if left out.
        #[arg(long)]
        pub replicas: Option<u32>,

        /// How many bytes per second each worker may fetch at most.
        /// No cap if left out.
        #[arg(long)]
        pub bandwidth_limit: Option<u64>,
    }

    /// A `free` job the short way: drop a path's cached blocks.
    #[derive(Debug, Args)]
    pub struct FreeArgs {
        #[command(flatten)]
        pub cluster: MasterAddress,

        #[command(flatten)]
        pub target: JobTarget,
    }

    #[cfg(feature = "role-client")]
    impl JobSubmitArgs {
        /// The job the command line describes.
        pub fn spec(&self) -> open_client::JobSpec {
            let JobSubmitArgs {
                kind,
                mount_id,
                path,
                recursive,
                replicas,
                bandwidth_limit,
                ..
            } = self;
            open_client::JobSpec {
                kind: (*kind).into(),
                mount_id: mount_id.unwrap_or_default(),
                path: path.clone(),
                recursive: *recursive || (*kind == JobType::Import && mount_id.is_none()),
                // Left out is the Master's to decide: 0 for none given.
                replicas: replicas.unwrap_or(0),
                bandwidth_limit: bandwidth_limit.unwrap_or(0),
            }
        }
    }

    #[cfg(feature = "role-client")]
    impl LoadArgs {
        /// The job the command line describes.
        pub fn spec(&self) -> open_client::JobSpec {
            let LoadArgs {
                target:
                    JobTarget {
                        mount_id,
                        path,
                        recursive,
                    },
                replicas,
                bandwidth_limit,
                ..
            } = self;
            open_client::JobSpec {
                kind: open_client::JobKind::Load,
                mount_id: *mount_id,
                path: path.clone(),
                recursive: *recursive,
                replicas: replicas.unwrap_or(0),
                bandwidth_limit: bandwidth_limit.unwrap_or(0),
            }
        }
    }

    #[cfg(feature = "role-client")]
    impl FreeArgs {
        /// The job the command line describes.
        pub fn spec(&self) -> open_client::JobSpec {
            let FreeArgs {
                target:
                    JobTarget {
                        mount_id,
                        path,
                        recursive,
                    },
                ..
            } = self;
            open_client::JobSpec {
                kind: open_client::JobKind::Free,
                mount_id: *mount_id,
                path: path.clone(),
                recursive: *recursive,
                replicas: 0,
                bandwidth_limit: 0,
            }
        }
    }
}

#[cfg(feature = "role-client")]
pub use client_args::{
    CatArgs, FreeArgs, JobArgs, JobCommand, LoadArgs, LsArgs, MountArgs, MountCommand,
    MountCreateArgs, MountDeleteArgs, MountListArgs, RefreshArgs, StatArgs,
};

// The roles that serve readers take the Master's address as client commands do.
#[cfg(any(feature = "role-fuse", feature = "role-s3-gateway"))]
pub use client_args::MasterAddress;

// What only the tests below look into: the commands behind `job`.
#[cfg(all(
    test,
    feature = "role-master",
    feature = "role-metastore",
    feature = "role-worker",
    feature = "role-client"
))]
use client_args::{JobCancelArgs, JobImportArgs, JobStatusArgs, JobSubmitArgs};

#[cfg(all(
    test,
    feature = "role-master",
    feature = "role-metastore",
    feature = "role-worker",
    feature = "role-client"
))]
mod tests {
    use super::*;
    use clap::CommandFactory;
    fn addr(text: &str) -> SocketAddr {
        text.parse().unwrap()
    }

    /// Parses the command line `words` into the command it names.
    fn parse(words: &[&str]) -> Result<Command, clap::Error> {
        Cli::try_parse_from(std::iter::once("open-store").chain(words.iter().copied()))
            .map(|cli| cli.command)
    }

    #[test]
    fn the_command_line_is_well_formed() {
        Cli::command().debug_assert();
    }

    #[test]
    fn a_role_reads_a_config_file_and_takes_overrides() {
        let Command::Master(args) = parse(&[
            "master",
            "--config",
            "cluster.toml",
            "--listen",
            "127.0.0.1:19000",
            "--raft-id",
            "2",
            "--voter",
            "1=127.0.0.1:19001",
            "--voter",
            "2=127.0.0.1:19002",
            "--data-dir",
            "/srv/master",
            "--slot-count",
            "64",
            "--replication-factor",
            "3",
            "--metastore-addr",
            "http://a:9100",
            "--metastore-addr",
            "http://b:9100",
        ])
        .unwrap() else {
            panic!("expected a master command")
        };
        assert_eq!(args.config.config, Some(PathBuf::from("cluster.toml")));
        assert_eq!(args.listen, Some(addr("127.0.0.1:19000")));
        assert_eq!(args.raft_id, Some(2));
        assert_eq!(
            args.voter,
            [(1, addr("127.0.0.1:19001")), (2, addr("127.0.0.1:19002"))]
        );
        assert_eq!(args.data_dir, Some(PathBuf::from("/srv/master")));
        assert_eq!(
            (args.slot_count, args.replication_factor),
            (Some(64), Some(3))
        );
        assert_eq!(args.metastore_addr, ["http://a:9100", "http://b:9100"]);

        let Command::Metastore(args) = parse(&[
            "metastore",
            "--backend",
            "memory",
            "--listen",
            "127.0.0.1:19100",
            "--master",
            "http://127.0.0.1:19000",
        ])
        .unwrap() else {
            panic!("expected a metastore command")
        };
        assert_eq!(args.backend, Some(Backend::Memory));
        assert_eq!(args.listen, Some(addr("127.0.0.1:19100")));
        assert_eq!(args.master.as_deref(), Some("http://127.0.0.1:19000"));
        assert_eq!(
            (args.config.config, args.data_dir, args.raft_id),
            (None, None, None)
        );

        let Command::Worker(args) = parse(&[
            "worker",
            "--data-addr",
            "127.0.0.1:19201",
            "--control-addr",
            "127.0.0.1:19200",
            "--disk",
            "/nvme0/cache:1024",
            "--disk",
            "/nvme1/cache:4096",
            "--metrics-addr",
            "127.0.0.1:19400",
        ])
        .unwrap() else {
            panic!("expected a worker command")
        };
        assert_eq!(args.data_addr, Some(addr("127.0.0.1:19201")));
        assert_eq!(args.control_addr, Some(addr("127.0.0.1:19200")));
        assert_eq!(args.metrics_addr, Some(addr("127.0.0.1:19400")));
        let disks: Vec<(&PathBuf, u64)> = args
            .disk
            .iter()
            .map(|disk| (&disk.path, disk.capacity_bytes))
            .collect();
        assert_eq!(
            disks,
            [
                (&PathBuf::from("/nvme0/cache"), 1024),
                (&PathBuf::from("/nvme1/cache"), 4096)
            ]
        );
        // Without the flag nothing is served: what there was before it.
        let Command::Worker(args) = parse(&["worker", "--disk", "/nvme0/cache:1024"]).unwrap()
        else {
            panic!("expected a worker command")
        };
        assert_eq!(args.metrics_addr, None);
    }

    #[test]
    fn voters_disks_and_backends_must_be_well_formed() {
        for word in [
            "1",
            "=127.0.0.1:9001",
            "1=localhost:9001",
            "one=127.0.0.1:9001",
        ] {
            assert!(parse(&["master", "--voter", word]).is_err(), "{word}");
        }
        for word in ["/nvme0/cache", "/nvme0/cache:", ":1024", "/nvme0/cache:1k"] {
            assert!(parse(&["worker", "--disk", word]).is_err(), "{word}");
        }
        assert!(parse(&["metastore", "--backend", "sqlite"]).is_err());
        assert!(parse(&["worker", "--metrics-addr", "nowhere"]).is_err());
        assert!(parse(&["all-in-one", "--metrics-addr", "nowhere"]).is_err());
    }

    #[test]
    fn all_in_one_defaults_to_a_local_cluster() {
        let Command::AllInOne(args) = parse(&["all-in-one"]).unwrap() else {
            panic!("expected an all-in-one command")
        };
        assert_eq!(args.data_dir, PathBuf::from("data"));
        assert_eq!(args.workers, 1);
        assert_eq!(args.master_addr, addr("127.0.0.1:9000"));
        assert_eq!(args.metastore_addr, addr("127.0.0.1:9100"));
        assert_eq!(args.backend, Backend::RocksDb);
        assert_eq!(args.disk_bytes, 1 << 30);
        assert_eq!(args.metrics_addr, None);

        let Command::AllInOne(args) = parse(&[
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
            "--metrics-addr",
            "127.0.0.1:19400",
        ])
        .unwrap() else {
            panic!("expected an all-in-one command")
        };
        assert_eq!(args.metrics_addr, Some(addr("127.0.0.1:19400")));
        assert_eq!(
            (
                args.data_dir,
                args.workers,
                args.master_addr,
                args.metastore_addr,
                args.backend,
                args.disk_bytes,
            ),
            (
                PathBuf::from("/tmp/aio"),
                3,
                addr("127.0.0.1:19000"),
                addr("127.0.0.1:19100"),
                Backend::Memory,
                123,
            )
        );
        // A cluster without a worker serves nothing.
        assert!(parse(&["all-in-one", "--workers", "0"]).is_err());
    }

    #[test]
    fn client_commands_find_the_local_master_unless_told_otherwise() {
        for words in [
            vec!["ls"],
            vec!["ls", "--master", "http://127.0.0.1:9000"],
            vec!["ls", "/", "--master", "http://127.0.0.1:9000"],
        ] {
            let Command::Ls(args) = parse(&words).unwrap() else {
                panic!("expected an ls command")
            };
            assert_eq!(
                (args.cluster.master.as_str(), args.path.as_str()),
                ("http://127.0.0.1:9000", "/"),
                "{words:?}"
            );
        }
        for words in [
            vec!["ls", "/ds"],
            vec!["ls", "/ds", "--master", "http://10.0.0.1:9000"],
        ] {
            let Command::Ls(args) = parse(&words).unwrap() else {
                panic!("expected an ls command")
            };
            assert_eq!(args.path, "/ds", "{words:?}");
        }
        let Command::Ls(args) = parse(&["ls", "/ds", "--master", "http://10.0.0.1:9000"]).unwrap()
        else {
            panic!("expected an ls command")
        };
        assert_eq!(args.cluster.master, "http://10.0.0.1:9000");
    }

    #[test]
    fn a_mount_is_registered_with_or_without_keys() {
        let words = [
            "mount",
            "create",
            "--name",
            "ds",
            "--endpoint",
            "https://s3.example.com",
            "--region",
            "us-west-2",
            "--bucket",
            "b",
            "--prefix",
            "p/",
            "--access-key",
            "AK",
            "--secret-key",
            "SK",
        ];
        let Command::Mount(MountArgs {
            command:
                MountCommand::Create(MountCreateArgs {
                    cluster,
                    name,
                    endpoint,
                    region,
                    bucket,
                    prefix,
                    access_key,
                    secret_key,
                    block_size,
                }),
        }) = parse(&words).unwrap()
        else {
            panic!("expected a mount create command")
        };
        assert_eq!(cluster.master, "http://127.0.0.1:9000");
        assert_eq!(
            (
                name.as_str(),
                endpoint.as_str(),
                region.as_str(),
                bucket.as_str(),
                prefix.as_str()
            ),
            ("ds", "https://s3.example.com", "us-west-2", "b", "p/")
        );
        assert_eq!(
            (access_key.as_deref(), secret_key.as_deref()),
            (Some("AK"), Some("SK"))
        );
        assert_eq!(block_size, open_common::DEFAULT_BLOCK_SIZE);

        // No keys: a public bucket. The block size is the one given.
        let public: Vec<&str> = words
            .iter()
            .copied()
            .filter(|word| !word.starts_with("--access") && !word.starts_with("--secret"))
            .filter(|word| *word != "AK" && *word != "SK")
            .chain(["--block-size", "65536"])
            .collect();
        let Command::Mount(MountArgs {
            command:
                MountCommand::Create(MountCreateArgs {
                    access_key,
                    secret_key,
                    block_size,
                    ..
                }),
        }) = parse(&public).unwrap()
        else {
            panic!("expected a mount create command")
        };
        assert_eq!((access_key, secret_key), (None, None));
        assert_eq!(block_size, 65536);

        // One key without the other is no credentials.
        for (key, value) in [("--access-key", "AK"), ("--secret-key", "SK")] {
            let words = [
                "mount",
                "create",
                "--name",
                "ds",
                "--endpoint",
                "e",
                "--region",
                "r",
                "--bucket",
                "b",
                key,
                value,
            ];
            assert!(parse(&words).is_err(), "{key}");
        }

        let Command::Mount(MountArgs {
            command: MountCommand::List(MountListArgs { cluster }),
        }) = parse(&["mount", "list"]).unwrap()
        else {
            panic!("expected a mount list command")
        };
        assert_eq!(cluster.master, "http://127.0.0.1:9000");

        let Command::Mount(MountArgs {
            command: MountCommand::Delete(MountDeleteArgs { cluster, mount_id }),
        }) = parse(&["mount", "delete", "7"]).unwrap()
        else {
            panic!("expected a mount delete command")
        };
        assert_eq!(
            (cluster.master.as_str(), mount_id),
            ("http://127.0.0.1:9000", 7)
        );
    }

    #[test]
    fn every_client_command_takes_the_master_after_it() {
        const URL: &str = "http://10.0.0.1:9000";

        /// The Master address a client command was given.
        fn master(words: &[&str]) -> String {
            match parse(words).unwrap() {
                Command::Mount(MountArgs {
                    command: MountCommand::Create(MountCreateArgs { cluster, .. }),
                })
                | Command::Mount(MountArgs {
                    command: MountCommand::List(MountListArgs { cluster }),
                })
                | Command::Mount(MountArgs {
                    command: MountCommand::Delete(MountDeleteArgs { cluster, .. }),
                })
                | Command::Refresh(RefreshArgs { cluster, .. })
                | Command::Ls(LsArgs { cluster, .. })
                | Command::Stat(StatArgs { cluster, .. })
                | Command::Cat(CatArgs { cluster, .. })
                | Command::Job(JobArgs {
                    command:
                        JobCommand::Import(JobImportArgs { cluster, .. })
                        | JobCommand::Submit(JobSubmitArgs { cluster, .. })
                        | JobCommand::Status(JobStatusArgs { cluster, .. })
                        | JobCommand::Cancel(JobCancelArgs { cluster, .. }),
                })
                | Command::Load(LoadArgs { cluster, .. })
                | Command::Free(FreeArgs { cluster, .. }) => cluster.master,
                command => panic!("not a client command: {command:?}"),
            }
        }
        for words in [
            vec!["mount", "list", "--master", URL],
            vec!["mount", "delete", "--master", URL, "7"],
            vec![
                "mount",
                "create",
                "--master",
                URL,
                "--name",
                "ds",
                "--endpoint",
                "e",
                "--region",
                "r",
                "--bucket",
                "b",
            ],
            vec!["job", "import", "--master", URL, "/ds/a/b"],
            vec!["job", "import", "/ds/a/b", "--master", URL],
            vec!["refresh", "--master", URL],
            vec!["ls", "--master", URL],
            vec!["stat", "--master", URL],
            vec!["cat", "--master", URL],
            vec![
                "job",
                "submit",
                "--master",
                URL,
                "--type",
                "load",
                "--mount-id",
                "7",
                "--path",
                "train",
            ],
            vec![
                "job",
                "submit",
                "--type",
                "free",
                "--mount-id",
                "7",
                "--path",
                "train",
                "--master",
                URL,
            ],
            vec!["job", "status", "--master", URL, "3"],
            vec!["job", "status", "3", "--master", URL],
            vec!["job", "cancel", "--master", URL, "3"],
            vec!["job", "cancel", "3", "--master", URL],
            vec!["load", "--master", URL, "7", "train"],
            vec!["load", "7", "train", "--recursive", "--master", URL],
            vec!["free", "--master", URL, "7", "train"],
            vec!["free", "7", "train", "--recursive", "--master", URL],
        ] {
            assert_eq!(master(&words), URL, "{words:?}");
        }
    }

    #[test]
    fn a_job_is_handed_over_with_what_it_covers() {
        let Command::Job(JobArgs {
            command: JobCommand::Submit(args),
        }) = parse(&[
            "job",
            "submit",
            "--type",
            "replicate",
            "--mount-id",
            "7",
            "--path",
            "train/part-0",
            "--recursive",
            "--replicas",
            "3",
            "--bandwidth-limit",
            "1048576",
        ])
        .unwrap()
        else {
            panic!("expected a job submit command")
        };
        assert_eq!(args.cluster.master, "http://127.0.0.1:9000");
        assert_eq!(
            args.spec(),
            open_client::JobSpec {
                kind: open_client::JobKind::Replicate,
                mount_id: 7,
                path: "train/part-0".into(),
                recursive: true,
                replicas: 3,
                bandwidth_limit: 1_048_576,
            }
        );

        // What is left out is the Master's to decide: no recursion, the
        // default number of copies, no cap.
        let Command::Job(JobArgs {
            command: JobCommand::Submit(args),
        }) = parse(&[
            "job",
            "submit",
            "--type",
            "free",
            "--mount-id",
            "7",
            "--path",
            "a",
        ])
        .unwrap()
        else {
            panic!("expected a job submit command")
        };
        assert_eq!(
            args.spec(),
            open_client::JobSpec {
                kind: open_client::JobKind::Free,
                mount_id: 7,
                path: "a".into(),
                recursive: false,
                replicas: 0,
                bandwidth_limit: 0,
            }
        );

        // A job has an id once handed over: that is what is asked about.
        let Command::Job(JobArgs {
            command: JobCommand::Status(JobStatusArgs { cluster, job_id }),
        }) = parse(&["job", "status", "--master", "http://10.0.0.1:9000", "42"]).unwrap()
        else {
            panic!("expected a job status command")
        };
        assert_eq!(
            (cluster.master.as_str(), job_id),
            ("http://10.0.0.1:9000", 42)
        );
        let Command::Job(JobArgs {
            command: JobCommand::Cancel(JobCancelArgs { job_id, .. }),
        }) = parse(&["job", "cancel", "42"]).unwrap()
        else {
            panic!("expected a job cancel command")
        };
        assert_eq!(job_id, 42);

        // Each job kind goes over as itself.
        for (word, kind) in [
            ("load", open_client::JobKind::Load),
            ("free", open_client::JobKind::Free),
            ("replicate", open_client::JobKind::Replicate),
            ("import", open_client::JobKind::Import),
        ] {
            let Command::Job(JobArgs {
                command: JobCommand::Submit(args),
            }) = parse(&[
                "job",
                "submit",
                "--type",
                word,
                "--mount-id",
                "7",
                "--path",
                "p",
            ])
            .unwrap()
            else {
                panic!("expected a job submit command")
            };
            assert_eq!(args.spec().kind, kind, "{word}");
        }
        // A mount and a path are not optional, and neither is a kind known to the Master.
        for words in [
            vec!["job", "submit", "--mount-id", "7", "--path", "p"],
            vec!["job", "submit", "--type", "load", "--path", "p"],
            vec!["job", "submit", "--type", "load", "--mount-id", "7"],
            vec![
                "job",
                "submit",
                "--type",
                "warm",
                "--mount-id",
                "7",
                "--path",
                "p",
            ],
            vec!["job", "status"],
            vec!["job", "cancel", "x"],
        ] {
            assert!(parse(&words).is_err(), "{words:?}");
        }
    }

    #[test]
    fn load_and_free_are_the_short_way_to_a_job() {
        let Command::Load(args) = parse(&[
            "load",
            "--master",
            "http://10.0.0.1:9000",
            "7",
            "train",
            "--recursive",
            "--replicas",
            "2",
            "--bandwidth-limit",
            "4096",
        ])
        .unwrap() else {
            panic!("expected a load command")
        };
        assert_eq!(
            args.spec(),
            open_client::JobSpec {
                kind: open_client::JobKind::Load,
                mount_id: 7,
                path: "train".into(),
                recursive: true,
                replicas: 2,
                bandwidth_limit: 4096,
            }
        );

        let Command::Free(args) = parse(&["free", "7", "train/part-0", "--recursive"]).unwrap()
        else {
            panic!("expected a free command")
        };
        assert_eq!(
            args.spec(),
            open_client::JobSpec {
                kind: open_client::JobKind::Free,
                mount_id: 7,
                path: "train/part-0".into(),
                recursive: true,
                replicas: 0,
                bandwidth_limit: 0,
            }
        );

        // One file, not below anything, is what a path without `--recursive` is.
        let Command::Load(LoadArgs { target, .. }) = parse(&["load", "7", "a/b"]).unwrap() else {
            panic!("expected a load command")
        };
        assert_eq!(
            (target.mount_id, target.path.as_str(), target.recursive),
            (7, "a/b", false)
        );
        assert!(parse(&["load", "--recursive"]).is_err());
        assert!(parse(&["free", "7"]).is_err());
        // Dropping cached blocks copies nothing and fetches nothing: there is nothing to cap.
        assert!(parse(&["free", "7", "p", "--replicas", "2"]).is_err());
        assert!(parse(&["free", "7", "p", "--bandwidth-limit", "2"]).is_err());
    }

    #[cfg(all(feature = "role-fuse", feature = "role-s3-gateway"))]
    #[test]
    fn fuse_and_the_gateway_find_the_master_like_the_rest() {
        let Command::Fuse(args) = parse(&[
            "fuse",
            "--mountpoint",
            "/mnt/open",
            "--master",
            "http://10.0.0.1:9000",
            "--attr-ttl-ms",
            "2000",
            "--entry-ttl-ms",
            "3000",
            "--allow-other",
        ])
        .unwrap() else {
            panic!("expected a fuse command")
        };
        assert_eq!(args.mountpoint, PathBuf::from("/mnt/open"));
        assert_eq!(args.cluster.master, "http://10.0.0.1:9000");
        assert_eq!(
            (args.attr_ttl_ms, args.entry_ttl_ms),
            (Some(2000), Some(3000))
        );
        assert!(args.allow_other);

        // The Master is the local one unless said otherwise; the rest is what the mount makes of it.
        let Command::Fuse(args) = parse(&["fuse", "--mountpoint", "/mnt/open"]).unwrap() else {
            panic!("expected a fuse command")
        };
        assert_eq!(args.cluster.master, "http://127.0.0.1:9000");
        assert_eq!(
            (
                args.attr_ttl_ms,
                args.entry_ttl_ms,
                args.allow_other,
                args.cached_read
            ),
            (None, None, false, false)
        );
        // Nowhere to mount is nowhere to mount.
        assert!(parse(&["fuse"]).is_err());

        let Command::S3Gateway(args) = parse(&[
            "s3-gateway",
            "--listen",
            "0.0.0.0:9300",
            "--master",
            "http://10.0.0.1:9000",
        ])
        .unwrap() else {
            panic!("expected an s3-gateway command")
        };
        assert_eq!(
            (args.listen, args.cluster.master.as_str()),
            (addr("0.0.0.0:9300"), "http://10.0.0.1:9000")
        );
        let Command::S3Gateway(args) = parse(&["s3-gateway"]).unwrap() else {
            panic!("expected an s3-gateway command")
        };
        assert_eq!(
            (args.listen, args.cluster.master.as_str()),
            (addr("127.0.0.1:9300"), "http://127.0.0.1:9000")
        );
        assert!(parse(&["s3-gateway", "--listen", "nowhere"]).is_err());
    }

    #[test]
    fn paths_default_to_the_root_and_ranges_are_optional() {
        let Command::Job(JobArgs {
            command: JobCommand::Import(args),
        }) = parse(&["job", "import", "/ds/train"]).unwrap()
        else {
            panic!("expected an import job")
        };
        assert_eq!(args.path, "/ds/train");
        assert!(parse(&["job", "import"]).is_err());
        assert!(parse(&["job", "import", "7", "train"]).is_err());
        assert!(parse(&["import", "7", "train"]).is_err());
        let Command::Job(JobArgs {
            command: JobCommand::Submit(args),
        }) = parse(&["job", "submit", "--type", "import", "--path", "/ds/train"]).unwrap()
        else {
            panic!("expected a job submission")
        };
        assert_eq!(args.spec().mount_id, 0);
        assert!(args.spec().recursive);

        for words in [vec!["refresh"], vec!["refresh", "/ds/f"]] {
            let Command::Refresh(args) = parse(&words).unwrap() else {
                panic!("expected a refresh command")
            };
            assert_eq!(args.path, words.get(1).copied().unwrap_or("/"));
        }
        let Command::Stat(args) = parse(&["stat", "/ds"]).unwrap() else {
            panic!("expected a stat command")
        };
        assert_eq!(args.path, "/ds");

        let Command::Cat(args) = parse(&["cat", "/ds/f", "--offset", "3", "--len", "5"]).unwrap()
        else {
            panic!("expected a cat command")
        };
        assert_eq!(
            (args.path.as_str(), args.offset, args.len),
            ("/ds/f", Some(3), Some(5))
        );
        let Command::Cat(args) = parse(&["cat", "/"]).unwrap() else {
            panic!("expected a cat command")
        };
        assert_eq!(
            (args.path.as_str(), args.offset, args.len),
            ("/", None, None)
        );
    }

    #[test]
    fn the_log_level_is_accepted_before_and_after_the_command() {
        let level = |words: &[&str]| {
            Cli::try_parse_from(std::iter::once("open-store").chain(words.iter().copied()))
                .map(|cli| cli.log_level)
        };
        assert_eq!(
            level(&["--log-level", "debug", "ls"]).unwrap(),
            Some(LogLevel::Debug)
        );
        assert_eq!(
            level(&["ls", "--log-level", "trace"]).unwrap(),
            Some(LogLevel::Trace)
        );
        assert_eq!(level(&["ls"]).unwrap(), None);
        assert_eq!(
            LogLevel::Debug.to_string(),
            "debug",
            "the level names an `EnvFilter` directive"
        );
        assert!(level(&["--log-level", "loud", "ls"]).is_err());
    }
}

#[cfg(all(test, feature = "role-client"))]
#[test]
fn worker_admin_commands_parse() {
    for args in [
        vec!["worker", "list", "--master", "http://master"],
        vec!["worker", "remove", "--master", "http://master", "--id", "3"],
    ] {
        Cli::try_parse_from(std::iter::once("open-store").chain(args)).unwrap();
    }
}
