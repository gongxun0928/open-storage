//! The commands that act on a running cluster, through `open-client`.
//!
//! Tables come as tab separated lines with a header, and a single record as
//! `key<TAB>value` lines: both are read as easily by scripts as by people.

use open_client::{CacheFileSystem, InodeAttr, InodeKind, MountInfo, StreamExt};
use open_common::{ClientConfig, MountConfig, UfsCredentials};
use tokio::io::AsyncWriteExt;

use crate::cli::{
    CatArgs, ImportArgs, LsArgs, MountArgs, MountCommand, MountCreateArgs, MountDeleteArgs,
    MountListArgs, RefreshArgs, StatArgs,
};

/// A client finding the cluster through the Master at `addr`.
async fn connect(addr: &str) -> anyhow::Result<CacheFileSystem> {
    let config = ClientConfig {
        master_addr: addr.to_owned(),
        ..ClientConfig::default()
    };
    Ok(CacheFileSystem::connect(config).await?)
}

/// Writes `text` to stdout. A reader that closed the pipe is not a failure.
fn print(text: &str) -> anyhow::Result<()> {
    use std::io::Write;
    match std::io::stdout().lock().write_all(text.as_bytes()) {
        Err(error) if error.kind() != std::io::ErrorKind::BrokenPipe => Err(error.into()),
        _ => Ok(()),
    }
}

/// A `key<TAB>value` line.
fn field(key: &str, value: impl std::fmt::Display) -> String {
    format!("{key}\t{value}\n")
}

/// `before` when nothing changed, `before -> after` when it did.
fn change<T: PartialEq + std::fmt::Display>(before: T, after: T) -> String {
    if before == after {
        before.to_string()
    } else {
        format!("{before} -> {after}")
    }
}

fn kind(kind: InodeKind) -> &'static str {
    match kind {
        InodeKind::File => "file",
        InodeKind::Directory => "dir",
    }
}

/// The attributes of an entry, a field per line. The file fields, from `size`
/// on, are left out for a directory.
fn stat_fields(path: &str, attr: &InodeAttr) -> Vec<String> {
    let mut fields = vec![
        field("path", path),
        field("inode", attr.inode_id),
        field("kind", kind(attr.kind)),
        field("parent", attr.parent_id),
        field(
            "mtime_ms",
            attr.mtime_ms.map_or("-".to_owned(), |ms| ms.to_string()),
        ),
    ];
    if attr.kind == InodeKind::File {
        fields.extend([
            field("size", attr.size),
            field("block_size", attr.block_size),
            field("version", attr.file_version),
            field("etag", &attr.etag),
            field("mount_id", attr.mount_id),
            field("mount_rev", attr.mount_rev),
            field("ufs_rel_path", &attr.ufs_rel_path),
        ]);
    }
    fields
}

/// Mounts as a table: a header, then one line per mount.
fn mount_table(mounts: &[MountInfo]) -> String {
    let mut table = String::from("id\tname\trev\tblock_size\tendpoint\tbucket\tprefix\n");
    for mount in mounts {
        table.push_str(&format!(
            "{}\t{}\t{}\t{}\t{}\t{}\t{}\n",
            mount.mount_id,
            mount.name,
            mount.mount_rev,
            mount.block_size,
            mount.endpoint,
            mount.bucket,
            mount.prefix
        ));
    }
    table
}

/// Register, list and remove mounts.
pub async fn mount(args: MountArgs) -> anyhow::Result<()> {
    match args.command {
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
        }) => {
            let fs = connect(&cluster.master).await?;
            let credentials = match (access_key, secret_key) {
                (Some(access_key_id), Some(secret_access_key)) => UfsCredentials::AccessKey {
                    access_key_id,
                    secret_access_key,
                },
                _ => UfsCredentials::Anonymous,
            };
            let mount = fs
                .create_mount(
                    &name,
                    &MountConfig {
                        endpoint,
                        region,
                        bucket,
                        prefix,
                        credentials,
                        block_size,
                    },
                )
                .await?;
            print(&mount_table(std::slice::from_ref(&mount)))?;
        }
        MountCommand::List(MountListArgs { cluster }) => {
            let mounts = connect(&cluster.master).await?.list_mounts().await?;
            print(&mount_table(&mounts))?;
        }
        MountCommand::Delete(MountDeleteArgs { cluster, mount_id }) => {
            connect(&cluster.master)
                .await?
                .delete_mount(mount_id)
                .await?;
            print(&field("deleted", mount_id))?;
        }
    }
    Ok(())
}

/// Bring the objects of a mount into the namespace.
pub async fn import(args: ImportArgs) -> anyhow::Result<()> {
    let stats = connect(&args.cluster.master)
        .await?
        .import(args.mount_id, &args.ufs_rel_path, args.recursive)
        .await?;
    print(&field("imported_files", stats.files))?;
    print(&field("imported_dirs", stats.dirs))?;
    Ok(())
}

/// Look at a file's object again, and report what moved on.
pub async fn refresh(args: RefreshArgs) -> anyhow::Result<()> {
    let fs = connect(&args.cluster.master).await?;
    let before = fs.stat(&args.path).await?;
    if before.kind != InodeKind::File {
        anyhow::bail!(
            "{} is not a file: only a file has a version to refresh",
            args.path
        );
    }
    let after = fs.refresh(before.inode_id, before.file_version).await?;
    print(&field("path", args.path))?;
    print(&field(
        "version",
        change(before.file_version, after.file_version),
    ))?;
    print(&field("etag", change(&before.etag, &after.etag)))?;
    print(&field("size", change(before.size, after.size)))?;
    Ok(())
}

/// List a directory.
pub async fn ls(args: LsArgs) -> anyhow::Result<()> {
    let entries = connect(&args.cluster.master)
        .await?
        .readdir(&args.path)
        .await?;
    print("inode\tkind\tname\n")?;
    for entry in entries {
        print(&format!(
            "{}\t{}\t{}\n",
            entry.inode_id,
            kind(entry.kind),
            entry.name
        ))?;
    }
    Ok(())
}

/// Show the attributes of a file or directory.
pub async fn stat(args: StatArgs) -> anyhow::Result<()> {
    let attr = connect(&args.cluster.master)
        .await?
        .stat(&args.path)
        .await?;
    for line in stat_fields(&args.path, &attr) {
        print(&line)?;
    }
    Ok(())
}

/// Write a file, or a range of it, to stdout.
///
/// The file is streamed block by block. Should its object be overwritten
/// after bytes went out, the stream fails rather than splice the new version
/// on, and the output ends there.
pub async fn cat(args: CatArgs) -> anyhow::Result<()> {
    let file = connect(&args.cluster.master)
        .await?
        .open(&args.path)
        .await?;
    let mut stream = file.read_stream(args.offset.unwrap_or(0), args.len.unwrap_or(u64::MAX));
    let mut out = tokio::io::stdout();
    while let Some(piece) = stream.next().await {
        if let Err(error) = out.write_all(&piece?).await {
            return match error.kind() {
                std::io::ErrorKind::BrokenPipe => Ok(()),
                _ => Err(error.into()),
            };
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn attr(kind: InodeKind) -> InodeAttr {
        InodeAttr {
            inode_id: 4,
            parent_id: 3,
            name: "f.bin".into(),
            kind,
            mtime_ms: Some(1_700_000_000_000),
            mount_id: 7,
            mount_rev: 2,
            ufs_rel_path: "a/f.bin".into(),
            file_version: 5,
            etag: "e".into(),
            size: 40,
            block_size: 8,
        }
    }

    #[test]
    fn a_file_reports_its_version_and_a_directory_only_its_place() {
        assert_eq!(
            stat_fields("/ds/f.bin", &attr(InodeKind::File)).join(""),
            "path\t/ds/f.bin\n\
             inode\t4\n\
             kind\tfile\n\
             parent\t3\n\
             mtime_ms\t1700000000000\n\
             size\t40\n\
             block_size\t8\n\
             version\t5\n\
             etag\te\n\
             mount_id\t7\n\
             mount_rev\t2\n\
             ufs_rel_path\ta/f.bin\n"
        );
        assert_eq!(
            stat_fields("/ds", &attr(InodeKind::Directory)).join(""),
            "path\t/ds\n\
             inode\t4\n\
             kind\tdir\n\
             parent\t3\n\
             mtime_ms\t1700000000000\n"
        );
        // A time the MetaStore does not know.
        let mut unknown = attr(InodeKind::Directory);
        unknown.mtime_ms = None;
        assert!(stat_fields("/ds", &unknown).contains(&"mtime_ms\t-\n".to_owned()));
    }

    #[test]
    fn changes_and_mounts_read_as_lines() {
        assert_eq!(change(1, 1), "1");
        assert_eq!(change(1, 2), "1 -> 2");
        assert_eq!(change("old", "new"), "old -> new");

        let mounts = [MountInfo {
            mount_id: 1,
            name: "ds".into(),
            endpoint: "https://s3.example.com".into(),
            region: "us-west-2".into(),
            bucket: "bucket".into(),
            prefix: "p/".into(),
            mount_rev: 3,
            block_size: 4194304,
        }];
        assert_eq!(
            mount_table(&mounts),
            "id\tname\trev\tblock_size\tendpoint\tbucket\tprefix\n\
             1\tds\t3\t4194304\thttps://s3.example.com\tbucket\tp/\n"
        );
        assert_eq!(
            mount_table(&[]),
            "id\tname\trev\tblock_size\tendpoint\tbucket\tprefix\n"
        );
    }
}
