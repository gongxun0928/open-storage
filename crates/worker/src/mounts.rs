use async_trait::async_trait;
use bytes::Bytes;
use open_common::{Error, Result, metrics::Metrics};
use open_fetch::{FetchBlockMeta, FetchSource, UfsSource};
use open_proto::rpc::pb::master::v1::{ClusterView, MountInfo, ufs_credentials::Kind};
use open_ufs::{ObjectStore, OpenDalUfs, S3Config};
use parking_lot::RwLock;
use std::{
    collections::HashMap,
    sync::{Arc, atomic::Ordering},
};
use tokio::sync::OnceCell;

pub type UfsFactory = Arc<dyn Fn(&MountInfo) -> Result<Arc<dyn ObjectStore>> + Send + Sync>;

pub(crate) fn s3(mount: &MountInfo) -> Result<Arc<dyn ObjectStore>> {
    let (ak, sk) = match mount.credentials.as_ref().and_then(|c| c.kind.as_ref()) {
        None => Default::default(),
        Some(Kind::AccessKey(k)) => (k.access_key_id.clone(), k.secret_access_key.clone()),
        Some(Kind::Reference(_)) => {
            return Err(Error::Unsupported(
                "credential reference needs a provider".into(),
            ));
        }
    };
    Ok(Arc::new(OpenDalUfs::s3(&S3Config {
        endpoint: mount.endpoint.clone(),
        region: mount.region.clone(),
        bucket: mount.bucket.clone(),
        prefix: mount.prefix.clone(),
        access_key_id: ak,
        secret_access_key: sk,
    })?))
}
struct Mount {
    info: MountInfo,
    store: OnceCell<UfsSource>,
}
pub(crate) struct Mounts {
    table: RwLock<HashMap<u32, Arc<Mount>>>,
    sizes: RwLock<HashMap<(u64, u64), u64>>,
    factory: UfsFactory,
    counted: Arc<Metrics>,
}
impl Mounts {
    pub fn new(factory: UfsFactory, counted: Arc<Metrics>) -> Self {
        Self {
            table: Default::default(),
            sizes: Default::default(),
            factory,
            counted,
        }
    }
    pub fn known_size(&self, inode_id: u64, file_version: u64) -> Option<u64> {
        self.sizes.read().get(&(inode_id, file_version)).copied()
    }
    // Foreground readahead also needs the EOF of files warmed by the Master.
    pub fn remember_size(&self, inode_id: u64, file_version: u64, size: u64) {
        let mut sizes = self.sizes.write();
        if sizes.len() >= 65_536 {
            sizes.clear();
        }
        sizes.insert((inode_id, file_version), size);
    }
    pub fn replace(&self, view: ClusterView) {
        let mut table = self.table.write();
        *table = view
            .mounts
            .into_iter()
            .map(|info| {
                let entry = table
                    .get(&info.mount_id)
                    .filter(|m| m.info.mount_rev == info.mount_rev)
                    .cloned();
                (
                    info.mount_id,
                    entry.unwrap_or_else(|| {
                        Arc::new(Mount {
                            info,
                            store: OnceCell::new(),
                        })
                    }),
                )
            })
            .collect();
    }
    fn lookup(&self, id: u32, rev: u64) -> Result<Arc<Mount>> {
        self.table
            .read()
            .get(&id)
            .filter(|m| m.info.mount_rev == rev)
            .cloned()
            .ok_or_else(|| Error::InvalidMount(format!("mount {id} revision {rev}")))
    }
    pub fn validate(&self, id: u32, rev: u64) -> Result<()> {
        self.lookup(id, rev).map(drop)
    }
    async fn source<'a>(&self, mount: &'a Mount) -> Result<&'a UfsSource> {
        mount
            .store
            .get_or_try_init(|| async {
                let store = (self.factory)(&mount.info)?;
                store.check_capabilities().await?;
                Ok(UfsSource::new(store))
            })
            .await
    }
}
#[async_trait]
impl FetchSource for Mounts {
    async fn file_size(&self, m: &FetchBlockMeta) -> Result<u64> {
        if let Some(size) = self.known_size(m.key.inode_id, m.key.file_version) {
            return Ok(size);
        }
        let mount = self.lookup(m.mount_id, m.mount_rev)?;
        let size = self.source(&mount).await?.file_size(m).await?;
        self.remember_size(m.key.inode_id, m.key.file_version, size);
        Ok(size)
    }
    async fn fetch(&self, m: &FetchBlockMeta) -> Result<Bytes> {
        let mount = self.lookup(m.mount_id, m.mount_rev)?;
        let data = self.source(&mount).await?.fetch(m).await?;
        self.counted
            .ufs_fetch_bytes
            .fetch_add(data.len() as u64, Ordering::Relaxed);
        Ok(data)
    }
}
