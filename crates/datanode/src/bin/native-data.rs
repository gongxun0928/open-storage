//! Mount evidence is supplied by the trusted administrator on stdin.
use anyhow::{Context, Result, ensure};
use open_common::config::InternalToken;
use open_datanode::{Config, start_with_writers};
use open_proto::rpc::pb::native::v1::Mount;
use prost::Message;
use std::{env, io::Read};

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = env::args().skip(1);
    let usage = "native-data VOLUME_DIR RPC_ADDR META_ADDR [BATCH_LIMIT [WRITERS]] < mount.pb";
    let config = Config {
        root: args.next().context(usage)?.into(),
        listen: args.next().context(usage)?.parse()?,
        metastore: args.next().context(usage)?.parse()?,
        max_batch: args.next().as_deref().unwrap_or("1").parse()?,
        node: InternalToken(env::var("OS_NATIVE_NODE")?),
        signing: InternalToken(env::var("OS_NATIVE_SIGNING")?),
    };
    let writers = args.next().as_deref().unwrap_or("1").parse()?;
    ensure!(args.next().is_none(), usage);
    let mut input = Vec::new();
    std::io::stdin().take(4097).read_to_end(&mut input)?;
    ensure!(input.len() <= 4096, "oversized mount record");
    let h = start_with_writers(config, Mount::decode(input.as_slice())?, writers).await?;
    eprintln!("DataNode listening on {}", h.addr());
    tokio::signal::ctrl_c().await?;
    h.shutdown().await
}
