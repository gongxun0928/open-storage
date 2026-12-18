use std::path::Path;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protos = [
        "proto/master.proto",
        "proto/metastore.proto",
        "proto/worker.proto",
    ];
    for proto in &protos {
        println!("cargo:rerun-if-changed={proto}");
    }
    tonic_build::configure()
        .type_attribute(".open.master.v1.MetaRoute", "#[derive(Eq)]")
        .type_attribute(".open.worker.v1.BlockMeta", "#[derive(Eq)]")
        .compile_protos(&protos, &[Path::new("proto")])?;
    Ok(())
}
