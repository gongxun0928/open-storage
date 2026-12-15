use crate::{
    backend::{ReadView, child_key, fetch, inode_key},
    service::{Local, internal, status, valid},
    tree::*,
};
use open_common::ROOT_INODE_ID;
use open_proto::rpc::pb::{
    master::v1 as master,
    metastore::v1::{ImportPageResponse, ImportRequest},
};
use open_ufs::{ListEntry, ObjectStore};
use std::collections::BTreeSet;
use tonic::Status;

const IMPORT_BATCH: usize = 256;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ImportMode {
    Lazy,
    Direct,
    Recursive,
}

// A single batch view bounds the lifetime of resolved parent IDs. Never
// retain a database guard across a network call, a flush or a CAS retry.
struct ImportView<'a> {
    db: Box<dyn ReadView + 'a>,
    mount: &'a master::MountInfo,
    parent: Option<(String, Option<u64>)>,
}
impl ImportView<'_> {
    fn existing(&mut self, path: &str) -> std::io::Result<Option<Inode>> {
        let (dir, leaf) = path.rsplit_once('/').unwrap_or(("", path));
        let db = self.db.as_ref();
        let parent = match &self.parent {
            Some((cached, id)) if cached == dir => *id,
            _ => {
                let mut id = fetch(db, &child_key(ROOT_INODE_ID, &self.mount.name))?;
                for name in dir.split('/').filter(|s| !s.is_empty()) {
                    let Some(parent) = id else { break };
                    id = fetch(db, &child_key(parent, name))?;
                }
                self.parent = Some((dir.into(), id));
                id
            }
        };
        let Some(mut id) = parent else {
            return Ok(None);
        };
        if !leaf.is_empty() {
            let Some(child) = fetch(db, &child_key(id, leaf))? else {
                return Ok(None);
            };
            id = child;
        }
        Ok(fetch::<Inode>(db, &inode_key(id))?.filter(|n| n.mount == self.mount.mount_id))
    }
    // Prepare one atomic command. An index in heads marks a file whose
    // metadata must be fetched after this view is released.
    fn prepare(
        mut self,
        prefix: &str,
        mode: ImportMode,
        entries: &mut impl Iterator<Item = ListEntry>,
        batch: &mut Vec<ImportEntry>,
    ) -> Result<(u64, Vec<usize>), Status> {
        let m = self.mount;
        let mut heads = Vec::new();
        let mut files = 0;
        for entry in entries {
            let rel = entry
                .path
                .strip_prefix(prefix)
                .ok_or_else(|| Status::internal("invalid listing prefix"))?;
            if rel.is_empty() {
                continue;
            }
            let (path, file) = match (mode != ImportMode::Recursive, rel.split_once('/')) {
                (true, Some((first, _))) => (format!("{prefix}{first}"), false),
                _ if entry.path.ends_with('/') => {
                    (entry.path.trim_end_matches('/').to_owned(), false)
                }
                _ => (entry.path, true),
            };
            if path.is_empty() || !valid(&path) {
                return Err(Status::failed_precondition("invalid object name"));
            }
            files += u64::from(file);
            let existing = self.existing(&path).map_err(internal)?;
            if let Some(n) = &existing {
                if file != (n.version != 0) {
                    return Err(Status::failed_precondition("namespace conflict"));
                }
                if mode == ImportMode::Lazy || !file || entry.etag.as_ref() == Some(&n.etag) {
                    continue;
                }
            }
            let expected = existing.map_or(0, |n| n.version);
            let object = match (file, expected, entry.etag) {
                (false, _, _) => None,
                (true, 0, Some(etag)) => Some(Object {
                    etag,
                    size: entry.size,
                    mtime: entry.mtime_ms.unwrap_or_default(),
                }),
                _ => {
                    heads.push(batch.len());
                    None
                }
            };
            batch.push(ImportEntry {
                mount: m.mount_id,
                rev: m.mount_rev,
                name: m.name.clone(),
                block: m.block_size,
                path,
                expected,
                object,
            });
            if batch.len() == IMPORT_BATCH {
                break;
            }
        }

        Ok((files, heads))
    }
}

impl Local<'_> {
    async fn import_path(
        &self,
        m: &master::MountInfo,
        u: &dyn ObjectStore,
        path: &str,
        file: bool,
    ) -> Result<u64, Status> {
        let _guard = self.lock(m.mount_id, path).lock().await;
        self.read().await?;
        let expected = self
            .import_view(m)
            .existing(path)
            .map_err(internal)?
            .map_or(0, |n| n.version);
        let object = if file {
            Some(u.stat(path).await.map_err(status)?.into())
        } else {
            None
        };
        self.persist(m, path, expected, object).await
    }

    async fn flush_import(
        &self,
        mount: &master::MountInfo,
        store: &dyn ObjectStore,
        batch: &mut Vec<ImportEntry>,
        mode: ImportMode,
    ) -> Result<u64, Status> {
        let mut dirs = 0;
        while !batch.is_empty() {
            let error = match self.write(Command::ImportBatch(batch.clone())).await {
                Ok(Reply::Imported(n)) => {
                    batch.clear();
                    return Ok(dirs + n);
                }
                Ok(_) => unreachable!(),
                Err(e) if e.code() == tonic::Code::FailedPrecondition => e,
                Err(e) => return Err(e),
            };
            // An overlapping page or lookup can win the CAS. The whole batch
            // was rolled back. Drop resolved entries and retry the rest as a
            // batch, without issuing one HEAD and Raft write per sibling.
            let before = batch.len();
            let mut remaining = Vec::with_capacity(before);
            for entry in batch.drain(..) {
                let Some(n) = self
                    .import_view(mount)
                    .existing(&entry.path)
                    .map_err(internal)?
                else {
                    remaining.push(entry);
                    continue;
                };
                if (n.version != 0) != entry.object.is_some() {
                    return Err(error);
                }
                if let Some(o) = &entry.object {
                    if n.version == entry.expected {
                        remaining.push(entry);
                    } else if mode != ImportMode::Lazy && n.etag != o.etag {
                        dirs += self.import_path(mount, store, &entry.path, true).await?;
                    }
                }
            }
            if remaining.len() == before {
                return Err(error);
            }
            *batch = remaining;
        }
        Ok(dirs)
    }
    fn import_view<'a>(&'a self, mount: &'a master::MountInfo) -> ImportView<'a> {
        ImportView {
            db: self.db.backend.view(),
            mount,
            parent: None,
        }
    }

    // Both lazy discovery and explicit imports use the same batch/CAS write path.
    // Lazy discovery preserves known versions. Explicit import refreshes changes.
    pub(crate) async fn ingest(
        &self,
        m: &master::MountInfo,
        u: &dyn ObjectStore,
        prefix: &str,
        entries: Vec<ListEntry>,
        mode: ImportMode,
    ) -> Result<(u64, u64), Status> {
        let mut entries = entries.into_iter();
        let mut batch = Vec::with_capacity(IMPORT_BATCH);
        let (mut files, mut dirs) = (0, 0);
        loop {
            let (seen, heads) =
                self.import_view(m)
                    .prepare(prefix, mode, &mut entries, &mut batch)?;
            files += seen;
            if batch.is_empty() {
                break;
            }
            // HEAD may yield. The state machine rechecks expected versions.
            for i in heads {
                let item = &mut batch[i];
                item.object = Some(u.stat(&item.path).await.map_err(status)?.into());
            }
            dirs += self.flush_import(m, u, &mut batch, mode).await?;
        }
        Ok((files, dirs))
    }

    // The recursive listing is in key order. Only ancestors of its last key
    // can cross a page boundary. Reconstruct them from the previous token on
    // replay, keeping memory bounded by one page rather than the whole tree.
    pub(crate) async fn import_step(
        &self,
        r: &ImportRequest,
        after: &str,
    ) -> Result<(ImportPageResponse, u64), Status> {
        let path = r.ufs_rel_path.strip_suffix('/').unwrap_or(&r.ufs_rel_path);
        if !valid(path) {
            return Err(Status::invalid_argument("invalid relative path"));
        }
        let prefix = if path.is_empty() {
            String::new()
        } else {
            format!("{path}/")
        };
        if !after.is_empty() && !after.starts_with(&prefix) {
            return Err(Status::invalid_argument("invalid import cursor"));
        }
        let (m, u) = self.mount(r.mount_id).await?;
        if after.is_empty() && !path.is_empty() && !r.ufs_rel_path.ends_with('/') {
            match self.import_path(&m, u.as_ref(), path, true).await {
                Ok(dirs) => {
                    return Ok((
                        ImportPageResponse {
                            imported_files: 1,
                            ..Default::default()
                        },
                        dirs,
                    ));
                }
                Err(e) if e.code() == tonic::Code::NotFound => (),
                Err(e) => return Err(e),
            }
        }
        let token = (!after.is_empty()).then_some(after);
        let page = if r.recursive {
            u.list_import(&prefix, token).await
        } else {
            u.list_directory(&prefix, token).await
        }
        .map_err(status)?;
        let mut created = 0;
        if after.is_empty() {
            if page.entries.is_empty() && !path.is_empty() && !r.ufs_rel_path.ends_with('/') {
                return Err(Status::not_found("object or prefix missing"));
            }
            created += self.import_path(&m, u.as_ref(), path, false).await?;
        }
        let mut complete = BTreeSet::from([path.to_owned()]);
        if r.recursive {
            for key in std::iter::once(after).chain(page.entries.iter().map(|e| e.path.as_str())) {
                for (i, _) in key.match_indices('/') {
                    if i > path.len() {
                        complete.insert(key[..i].to_owned());
                    }
                }
            }
        }
        if let Some(last) = &page.next_token {
            if last.as_str() <= after || !last.starts_with(&prefix) {
                return Err(Status::internal("non-advancing import cursor"));
            }
            complete.remove(path);
            if r.recursive {
                for (i, _) in last.match_indices('/') {
                    complete.remove(&last[..i]);
                }
            }
        }
        let (files, dirs) = self
            .ingest(
                &m,
                u.as_ref(),
                &prefix,
                page.entries,
                if r.recursive {
                    ImportMode::Recursive
                } else {
                    ImportMode::Direct
                },
            )
            .await?;
        let completed_dirs = complete.len() as u64;
        let mut complete = complete.into_iter();
        while complete.len() > 0 {
            self.write(Command::Listed {
                mount: m.mount_id,
                paths: complete.by_ref().take(256).collect(),
            })
            .await?;
        }
        Ok((
            ImportPageResponse {
                imported_files: files,
                completed_dirs,
                next_page_token: page.next_token.unwrap_or_default(),
            },
            created + dirs,
        ))
    }
}
