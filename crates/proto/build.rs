use std::path::Path;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protos = [
        "proto/master.proto",
        "proto/native.proto",
        "proto/metastore.proto",
        "proto/worker.proto",
    ];
    for proto in &protos {
        println!("cargo:rerun-if-changed={proto}");
    }
    tonic_build::configure()
        .type_attribute(".open.master.v1.MetaRoute", "#[derive(Eq)]")
        .type_attribute(".open.worker.v1.BlockMeta", "#[derive(Eq)]")
        .type_attribute(
            ".open.native.v1",
            "#[derive(serde::Serialize, serde::Deserialize)]",
        )
        .type_attribute(
            ".open.metastore.v1.VolumeIdentity",
            "#[derive(serde::Serialize, serde::Deserialize)]",
        )
        .type_attribute(
            ".open.metastore.v1.VolumeState",
            "#[derive(serde::Serialize, serde::Deserialize)]",
        )
        .type_attribute(
            ".open.metastore.v1.VolumeSession",
            "#[derive(serde::Serialize, serde::Deserialize)]",
        )
        .type_attribute(
            ".open.metastore.v1.ReclaimPoint",
            "#[derive(serde::Serialize, serde::Deserialize)]",
        )
        .type_attribute(
            ".open.metastore.v1.RecordReclaimRequest",
            "#[derive(serde::Serialize, serde::Deserialize)]",
        )
        .compile_protos(&protos, &[Path::new("proto")])?;
    Ok(())
}
