fn main() -> std::io::Result<()> {
    let path = std::env::args_os()
        .nth(1)
        .ok_or_else(|| std::io::Error::other("usage: mount_probe MOUNTPOINT"))?;
    open_fuse::mount_probe(path)
}
