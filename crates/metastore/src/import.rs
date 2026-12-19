use crate::{
    backend::{ReadView, child_key, fetch, inode_key},
    service::{Local, internal, status, valid},
    tree::*,
};
use futures::{StreamExt, TryStreamExt, stream};
use open_common::ROOT_INODE_ID;
use open_proto::rpc::pb::{
    master::v1 as master,
    metastore::v1::{ImportPageResponse, ImportRequest},
};
use open_ufs::{ListEntry, ListPage, ObjectStore};
use std::collections::BTreeSet;
use tonic::Status;

const IMPORT_BATCH: usize = 256;
pub(crate) const HEAD_CONCURRENCY: usize = 4;
// Stop a directory page after at most eight waves of fallback requests.
const PAGE_HEADS: usize = 8 * HEAD_CONCURRENCY;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ImportMode {
    Lazy,
    Explicit { recursive: bool, before: u64 },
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
        entries: &mut std::slice::IterMut<'_, ListEntry>,
        budget: usize,
        batch: &mut Vec<ImportEntry>,
    ) -> Result<(u64, Vec<usize>), Status> {
        let m = self.mount;
        let recursive = matches!(
            mode,
            ImportMode::Explicit {
                recursive: true,
                ..
            }
        );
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
            let (path, file) = match (!recursive, rel.split_once('/')) {
                (true, Some((first, _))) => (format!("{prefix}{first}"), false),
                _ if entry.path.ends_with('/') => {
                    (entry.path.trim_end_matches('/').to_owned(), false)
                }
                _ => (entry.path.clone(), true),
            };
            if path.is_empty() || !valid(&path) {
                return Err(Status::failed_precondition("invalid object name"));
            }
            files += u64::from(file);
            let mut tag = entry.etag.take().filter(|t| !t.is_empty());
            let expected = if let Some(n) = self.existing(&path).map_err(internal)? {
                if file != (n.version != 0) {
                    return Err(Status::failed_precondition("namespace conflict"));
                }
                let ImportMode::Explicit { before, .. } = mode else {
                    continue;
                };
                if !file || tag.as_ref() == Some(&n.etag) {
                    continue;
                }
                // ETags have no order. A publication since LIST started may
                // supersede this observation. The CAS covers later races.
                if n.published_at > before {
                    tag = None;
                }
                n.revision()
            } else {
                Revision::default()
            };
            let object = match (file, tag) {
                (false, _) => None,
                (true, Some(etag)) => Some(Object {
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
            if batch.len() == IMPORT_BATCH || heads.len() == budget {
                break;
            }
        }

        Ok((files, heads))
    }

    // A failed command published nothing. Drop resolved entries and recheck
    // only CAS losers. Uncontested siblings stay in the same atomic retry.
    fn recheck(
        mut self,
        batch: &mut Vec<ImportEntry>,
        mode: ImportMode,
        error: Status,
    ) -> Result<Vec<usize>, Status> {
        let mut heads = Vec::new();
        let before = batch.len();
        let mut remaining = Vec::with_capacity(before);
        for mut entry in batch.drain(..) {
            if let Some(n) = self.existing(&entry.path).map_err(internal)? {
                if (n.version != 0) != entry.object.is_some() {
                    return Err(error);
                }
                let Some(o) = &entry.object else { continue };
                if n.revision() != entry.expected {
                    if mode == ImportMode::Lazy || n.etag == o.etag {
                        continue;
                    }
                    entry.expected = n.revision();
                    heads.push(remaining.len());
                }
            }
            remaining.push(entry);
        }
        if heads.is_empty() && remaining.len() == before {
            return Err(error);
        }
        *batch = remaining;
        Ok(heads)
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
            .map(|n| n.revision())
            .unwrap_or_default();
        let object = if file {
            Some(self.import_stat(u, path).await?)
        } else {
            None
        };
        self.persist(m, path, expected, object).await
    }

    async fn import_stat(&self, store: &dyn ObjectStore, path: &str) -> Result<Object, Status> {
        let _permit = self
            .import_heads
            .acquire()
            .await
            .expect("semaphore never closed");
        let meta = store.stat(path).await.map_err(status)?;
        if meta.etag.is_empty() {
            return Err(Status::failed_precondition("missing object ETag"));
        }
        Ok(meta.into())
    }

    async fn resolve_heads(
        &self,
        store: &dyn ObjectStore,
        batch: &mut [ImportEntry],
        heads: Vec<usize>,
    ) -> Result<(), Status> {
        if heads.is_empty() {
            return Ok(());
        }
        let resolved: Vec<_> = stream::iter(heads)
            .map(|i| {
                let path = &batch[i].path;
                async move { self.import_stat(store, path).await.map(|meta| (i, meta)) }
            })
            .buffer_unordered(HEAD_CONCURRENCY)
            .try_collect()
            .await?;
        for (i, meta) in resolved {
            batch[i].object = Some(meta);
        }
        Ok(())
    }

    async fn flush_import(
        &self,
        mount: &master::MountInfo,
        store: &dyn ObjectStore,
        batch: &mut Vec<ImportEntry>,
        mode: ImportMode,
        budget: &mut usize,
    ) -> Result<u64, Status> {
        let mut retried = false;
        loop {
            let error = match self.write(Command::ImportBatch(batch.clone())).await {
                Ok(Reply::Imported(n)) => {
                    batch.clear();
                    return Ok(n);
                }
                Ok(_) => unreachable!(),
                Err(e) if e.code() == tonic::Code::FailedPrecondition => e,
                Err(e) => return Err(e),
            };
            let heads = self.import_view(mount).recheck(batch, mode, error)?;
            if batch.is_empty() {
                return Ok(0);
            }
            // Bound work under contention. The job can retry from its last
            // checkpoint without splitting a failed batch into point writes.
            if retried || heads.len() > *budget {
                return Err(Status::aborted("concurrent import"));
            }
            *budget -= heads.len();
            self.resolve_heads(store, batch, heads).await?;
            retried = true;
        }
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
        page: &mut ListPage,
        mode: ImportMode,
    ) -> Result<(u64, u64), Status> {
        let mut budget = if mode == ImportMode::Lazy {
            usize::MAX
        } else {
            PAGE_HEADS
        };
        let mut entries = page.entries.iter_mut();
        let mut batch = Vec::with_capacity(IMPORT_BATCH);
        let (mut files, mut dirs) = (0, 0);
        loop {
            let (seen, heads) =
                self.import_view(m)
                    .prepare(prefix, mode, &mut entries, budget, &mut batch)?;
            files += seen;
            if batch.is_empty() {
                break;
            }
            budget -= heads.len();
            self.resolve_heads(u, &mut batch, heads).await?;
            dirs += self
                .flush_import(m, u, &mut batch, mode, &mut budget)
                .await?;
            if budget == 0 && !entries.as_slice().is_empty() {
                // Only count and mark directories covered by this prefix.
                let left = entries.len();
                page.entries.truncate(page.entries.len() - left);
                page.next_token = Some(page.entries.last().unwrap().path.clone());
                break;
            }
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
        let before = fetch::<open_consensus::Id>(self.db.backend.as_ref(), b"last")
            .map_err(internal)?
            .map_or(0, |id| id.index);
        let mut page = if r.recursive {
            u.list_import(&prefix, token).await
        } else {
            u.list_directory(&prefix, token).await
        }
        .map_err(status)?;
        if let Some(last) = &page.next_token
            && (last.as_str() <= after || !last.starts_with(&prefix))
        {
            return Err(Status::internal("non-advancing import cursor"));
        }
        let mut created = 0;
        if after.is_empty() {
            if page.entries.is_empty() && !path.is_empty() && !r.ufs_rel_path.ends_with('/') {
                return Err(Status::not_found("object or prefix missing"));
            }
            created += self.import_path(&m, u.as_ref(), path, false).await?;
        }
        let mode = ImportMode::Explicit {
            recursive: r.recursive,
            before,
        };
        let (files, dirs) = self
            .ingest(&m, u.as_ref(), &prefix, &mut page, mode)
            .await?;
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
            complete.remove(path);
            if r.recursive {
                for (i, _) in last.match_indices('/') {
                    complete.remove(&last[..i]);
                }
            }
        }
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
