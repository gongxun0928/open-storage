//! `open-store`: one binary for every role of the cluster, and for acting on
//! a running cluster.

mod cli;
#[cfg(feature = "role-client")]
mod client;
#[cfg(any(
    feature = "role-master",
    feature = "role-metastore",
    feature = "role-worker"
))]
mod config;
#[cfg(any(
    feature = "role-master",
    feature = "role-metastore",
    feature = "role-worker",
    feature = "role-fuse",
    feature = "role-s3-gateway"
))]
mod server;

use clap::Parser;

use crate::cli::LogLevel;

#[tokio::main]
async fn main() -> std::process::ExitCode {
    let cli::Cli { log_level, command } = cli::Cli::parse();
    log(log_level);
    // One message, cause included. A chain would say everything twice: the
    // errors of the roles carry their cause in their own message.
    if let Err(error) = run(command).await {
        eprintln!("Error: {error}");
        return std::process::ExitCode::FAILURE;
    }
    std::process::ExitCode::SUCCESS
}

async fn run(command: cli::Command) -> anyhow::Result<()> {
    match command {
        #[cfg(feature = "role-master")]
        cli::Command::Master(args) => server::master(args).await,
        #[cfg(feature = "role-metastore")]
        cli::Command::Metastore(args) => server::metastore(args).await,
        #[cfg(feature = "role-worker")]
        cli::Command::Worker(mut args) => {
            #[cfg(feature = "role-client")]
            if let Some(action) = args.action.take() {
                return client::worker(action).await;
            }
            server::worker(args).await
        }
        #[cfg(all(feature = "role-client", not(feature = "role-worker")))]
        cli::Command::Worker(action) => client::worker(action).await,
        #[cfg(all(
            feature = "role-master",
            feature = "role-metastore",
            feature = "role-worker"
        ))]
        cli::Command::AllInOne(args) => server::all_in_one(args).await,
        #[cfg(feature = "role-fuse")]
        cli::Command::Fuse(args) => server::fuse(args).await,
        #[cfg(feature = "role-s3-gateway")]
        cli::Command::S3Gateway(args) => server::s3_gateway(args).await,
        #[cfg(feature = "role-client")]
        cli::Command::Mount(args) => client::mount(args).await,
        #[cfg(feature = "role-client")]
        cli::Command::Import(args) => client::import(args).await,
        #[cfg(feature = "role-client")]
        cli::Command::Refresh(args) => client::refresh(args).await,
        #[cfg(feature = "role-client")]
        cli::Command::Ls(args) => client::ls(args).await,
        #[cfg(feature = "role-client")]
        cli::Command::Stat(args) => client::stat(args).await,
        #[cfg(feature = "role-client")]
        cli::Command::Cat(args) => client::cat(args).await,
        #[cfg(feature = "role-client")]
        cli::Command::Job(args) => client::job(args).await,
        #[cfg(feature = "role-client")]
        cli::Command::Load(args) => client::submit(&args.cluster.master, args.spec()).await,
        #[cfg(feature = "role-client")]
        cli::Command::Free(args) => client::submit(&args.cluster.master, args.spec()).await,
    }
}

/// Logs go to stderr: through `level` when given, else through `RUST_LOG`,
/// else everything from `info` up.
fn log(level: Option<LogLevel>) {
    let filter = match level {
        Some(level) => tracing_subscriber::EnvFilter::new(level.to_string()),
        None => tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
    };
    tracing_subscriber::fmt().with_env_filter(filter).init();
}
