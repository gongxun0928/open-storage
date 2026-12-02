use clap::Parser;

#[derive(Debug, Parser)]
#[command(name = "open-store", about = "Distributed read-only object storage cache layer")]
struct Cli {
    #[arg(long, default_value = "info")]
    log_level: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _cli = Cli::parse();
    tracing_subscriber::fmt::init();
    tracing::info!("open-store M0 skeleton initialized");
    Ok(())
}
