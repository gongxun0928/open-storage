//! Experimental single-voter loopback launcher. No Master configuration.
use open_common::{MetaStoreConfig, config::InternalToken};
use open_metastore::{NativeAuth, start_native_pipelined};
use std::env;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = env::args().skip(1);
    let usage = "native-meta DATA_DIR RPC_ADDR RAFT_ADDR [BATCH_LIMIT [DEPTH]]";
    let mut cfg = MetaStoreConfig {
        data_dir: args.next().ok_or(usage)?.into(),
        listen_addr: args.next().ok_or(usage)?.parse()?,
        master_addr: String::new(),
        ..Default::default()
    };
    cfg.raft.peers.insert(1, args.next().ok_or(usage)?.parse()?);
    let cap = args.next().as_deref().unwrap_or("8").parse()?;
    let depth = args.next().as_deref().unwrap_or("1").parse()?;
    if args.next().is_some() {
        return Err(usage.into());
    }
    let auth = NativeAuth {
        admin: InternalToken(env::var("OS_NATIVE_ADMIN")?),
        node: InternalToken(env::var("OS_NATIVE_NODE")?),
        client: InternalToken(env::var("OS_NATIVE_CLIENT")?),
        signing: InternalToken(env::var("OS_NATIVE_SIGNING")?),
    };
    let h = start_native_pipelined(cfg, auth, cap, depth).await?;
    eprintln!("MetaStore listening on {}", h.addr());
    tokio::signal::ctrl_c().await?;
    h.shutdown().await?;
    Ok(())
}
