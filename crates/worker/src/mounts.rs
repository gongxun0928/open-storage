use async_trait::async_trait;
use bytes::Bytes;
use open_common::{Error, Result, metrics::Metrics};
use open_fetch::{FetchBlockMeta, FetchSource, SourceId, UfsSource};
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
    source_id: SourceId,
    store: OnceCell<UfsSource>,
}
pub(crate) struct Mounts {
    table: RwLock<HashMap<u32, Arc<Mount>>>,
    factory: UfsFactory,
    counted: Arc<Metrics>,
}
impl Mounts {
    pub fn new(factory: UfsFactory, counted: Arc<Metrics>) -> Self {
        Self {
            table: Default::default(),
            factory,
            counted,
        }
    }
    pub fn replace(&self, view: ClusterView) {
        let mut table = self.table.write();
        *table = view
            .mounts
            .into_iter()
            .map(|info| {
                let entry = table
                    .get(&info.mount_id)
                    .filter(|m| m.info == info)
                    .cloned();
                (
                    info.mount_id,
                    entry.unwrap_or_else(|| {
                        Arc::new(Mount {
                            source_id: SourceId::of(&info),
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
    pub fn source_id(&self, id: u32, rev: u64) -> Result<SourceId> {
        self.lookup(id, rev).map(|mount| mount.source_id)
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
    async fn fetch(&self, m: &FetchBlockMeta) -> Result<Bytes> {
        let mount = self.lookup(m.block().mount_id, m.block().mount_rev)?;
        if mount.source_id != m.source() {
            return Err(Error::InvalidMount(
                "mount source changed during fetch".into(),
            ));
        }
        let data = self.source(&mount).await?.fetch(m).await?;
        self.counted
            .ufs_fetch_bytes
            .fetch_add(data.len() as u64, Ordering::Relaxed);
        Ok(data)
    }
}
