//! In-memory S3 stand-in: full ETag and `If-Match` semantics plus fault injection.

use std::{
    collections::{BTreeMap, hash_map::DefaultHasher},
    hash::Hasher,
    ops::Bound::{Excluded, Included, Unbounded},
    sync::{Mutex, MutexGuard},
    time::{SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use bytes::Bytes;
use open_common::{Error, Result};

use crate::{LIST_PAGE_SIZE, ListEntry, ListPage, ObjectMeta, ObjectStore};

struct Object {
    data: Vec<u8>,
    mtime_ms: i64,
}

#[derive(Default)]
struct State {
    objects: BTreeMap<String, Object>,
    /// Upcoming `range_read` calls that fail.
    read_failures: usize,
}

/// Thread-safe in-memory object store for tests. Share it as an `Arc<MockUfs>`
/// or an `Arc<dyn ObjectStore>`.
pub struct MockUfs {
    state: Mutex<State>,
    conditional_read: bool,
}

impl MockUfs {
    /// A store that enforces `If-Match`, like S3.
    pub fn new() -> Self {
        Self {
            state: Mutex::new(State::default()),
            conditional_read: true,
        }
    }

    /// A store whose backend cannot enforce `If-Match`, like a plain filesystem.
    pub fn without_conditional_read() -> Self {
        Self {
            conditional_read: false,
            ..Self::new()
        }
    }

    /// Write an object and return its ETag. Writing an existing path models
    /// an external writer overwriting the object.
    pub fn put(&self, path: &str, data: impl Into<Vec<u8>>) -> String {
        let data = data.into();
        let etag = content_etag(&data);
        self.lock().objects.insert(
            path.to_string(),
            Object {
                mtime_ms: now_ms(),
                data,
            },
        );
        etag
    }

    /// Make the next `count` `range_read` calls fail with a transient I/O error.
    pub fn inject_read_failures(&self, count: usize) {
        self.lock().read_failures += count;
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("MockUfs state poisoned")
    }
}

impl Default for MockUfs {
    fn default() -> Self {
        Self::new()
    }
}

/// Content-derived ETag, like S3 uses for single-part uploads.
pub(crate) fn content_etag(data: &[u8]) -> String {
    let mut hasher = DefaultHasher::new();
    hasher.write(data);
    format!("{:016x}", hasher.finish())
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|since| since.as_millis() as i64)
        .unwrap_or_default()
}

fn unsupported_conditional_read() -> Error {
    Error::Unsupported("backend cannot enforce If-Match".into())
}

#[async_trait]
impl ObjectStore for MockUfs {
    async fn stat(&self, path: &str) -> Result<ObjectMeta> {
        let state = self.lock();
        let object = state
            .objects
            .get(path)
            .ok_or_else(|| Error::NotFound(path.to_string()))?;
        Ok(ObjectMeta {
            size: object.data.len() as u64,
            etag: content_etag(&object.data),
            mtime_ms: Some(object.mtime_ms),
        })
    }

    async fn range_read(&self, path: &str, offset: u64, len: u64, if_match: &str) -> Result<Bytes> {
        if !self.conditional_read {
            return Err(unsupported_conditional_read());
        }
        let mut state = self.lock();
        if state.read_failures > 0 {
            state.read_failures -= 1;
            return Err(Error::Io(std::io::Error::other("injected read failure")));
        }
        let object = state
            .objects
            .get(path)
            .ok_or_else(|| Error::NotFound(path.to_string()))?;
        let etag = content_etag(&object.data);
        if if_match != etag {
            return Err(Error::StaleVersion(format!(
                "object {path} no longer matches etag {if_match}"
            )));
        }
        let size = object.data.len() as u64;
        let end = offset.saturating_add(len);
        if end > size {
            return Err(Error::OutOfRange(format!(
                "range {offset}..{end} is not inside {path} ({size} bytes)"
            )));
        }
        Ok(Bytes::copy_from_slice(
            &object.data[offset as usize..end as usize],
        ))
    }

    async fn list_prefix(&self, prefix: &str, page_token: Option<&str>) -> Result<ListPage> {
        let state = self.lock();
        // The token is the last key of the previous page.
        let bounds = match page_token {
            Some(token) => (Excluded(token), Unbounded),
            None => (Included(prefix), Unbounded),
        };
        let mut entries: Vec<ListEntry> = Vec::with_capacity(LIST_PAGE_SIZE);
        for (path, object) in state.objects.range::<str, _>(bounds) {
            if !path.starts_with(prefix) {
                break;
            }
            if entries.len() == LIST_PAGE_SIZE {
                return Ok(ListPage {
                    next_token: Some(entries.last().unwrap().path.clone()),
                    entries,
                });
            }
            entries.push(ListEntry {
                path: path.clone(),
                size: object.data.len() as u64,
                etag: Some(content_etag(&object.data)),
                mtime_ms: Some(object.mtime_ms),
            });
        }
        Ok(ListPage {
            entries,
            next_token: None,
        })
    }

    async fn list_directory(&self, prefix: &str, page_token: Option<&str>) -> Result<ListPage> {
        let dir_prefix = if prefix.is_empty() || prefix.ends_with('/') {
            prefix.to_string()
        } else {
            format!("{prefix}/")
        };
        let state = self.lock();
        let bounds = match page_token {
            Some(token) => (Excluded(token), Unbounded),
            None => (Included(dir_prefix.as_str()), Unbounded),
        };
        let mut entries: Vec<ListEntry> = Vec::with_capacity(LIST_PAGE_SIZE);
        let mut last_dir = String::new();
        for (path, object) in state.objects.range::<str, _>(bounds) {
            if !path.starts_with(&dir_prefix) {
                break;
            }
            let rel = &path[dir_prefix.len()..];
            if rel.is_empty() {
                continue;
            }
            let item = match rel.split_once('/') {
                Some((name, _)) => {
                    let sub_prefix = format!("{dir_prefix}{name}/");
                    if page_token.is_some_and(|t| sub_prefix.as_str() <= t)
                        || last_dir == sub_prefix
                    {
                        continue;
                    }
                    last_dir.clone_from(&sub_prefix);
                    ListEntry {
                        path: sub_prefix,
                        size: 0,
                        etag: None,
                        mtime_ms: None,
                    }
                }
                None => ListEntry {
                    path: path.clone(),
                    size: object.data.len() as u64,
                    etag: Some(content_etag(&object.data)),
                    mtime_ms: Some(object.mtime_ms),
                },
            };
            if entries.len() == LIST_PAGE_SIZE {
                return Ok(ListPage {
                    next_token: Some(entries.last().unwrap().path.clone()),
                    entries,
                });
            }
            entries.push(item);
        }
        Ok(ListPage {
            entries,
            next_token: None,
        })
    }

    async fn check_capabilities(&self) -> Result<()> {
        if self.conditional_read {
            Ok(())
        } else {
            Err(unsupported_conditional_read())
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    const DATA: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";

    fn bytes(data: &[u8]) -> Bytes {
        Bytes::copy_from_slice(data)
    }

    async fn read_all(ufs: &MockUfs, path: &str, if_match: &str) -> Result<Bytes> {
        let size = ufs.stat(path).await?.size;
        ufs.range_read(path, 0, size, if_match).await
    }

    /// Every page of a listing, in order.
    async fn list_pages(ufs: &MockUfs, prefix: &str) -> Vec<ListPage> {
        let mut pages = Vec::new();
        let mut token = None;
        loop {
            let page = ufs.list_prefix(prefix, token.as_deref()).await.unwrap();
            token = page.next_token.clone();
            pages.push(page);
            if token.is_none() {
                return pages;
            }
        }
    }

    async fn list_paths(ufs: &MockUfs, prefix: &str) -> Vec<String> {
        list_pages(ufs, prefix)
            .await
            .into_iter()
            .flat_map(|page| page.entries)
            .map(|entry| entry.path)
            .collect()
    }

    #[test]
    fn etag_tracks_content() {
        assert_eq!(content_etag(b"a"), content_etag(b"a"));
        assert_ne!(content_etag(b"a"), content_etag(b"b"));
        assert_ne!(content_etag(b"ab"), content_etag(b"a"));
        assert_eq!(content_etag(b"").len(), 16);
    }

    #[tokio::test]
    async fn stat_reports_size_etag_and_mtime() {
        let ufs = MockUfs::new();
        let etag = ufs.put("a/bin", DATA);
        let meta = ufs.stat("a/bin").await.unwrap();
        assert_eq!(
            meta,
            ObjectMeta {
                size: 36,
                etag,
                mtime_ms: Some(meta.mtime_ms.unwrap())
            }
        );
    }

    #[tokio::test]
    async fn stat_of_missing_object_is_not_found() {
        let ufs = MockUfs::new();
        assert!(matches!(ufs.stat("missing").await, Err(Error::NotFound(_))));
    }

    #[tokio::test]
    async fn range_read_with_matching_etag_returns_exact_range() {
        let ufs = MockUfs::new();
        let etag = ufs.put("a/bin", DATA);
        assert_eq!(
            ufs.range_read("a/bin", 0, 36, &etag).await.unwrap(),
            bytes(DATA)
        );
        assert_eq!(
            ufs.range_read("a/bin", 5, 10, &etag).await.unwrap(),
            bytes(&DATA[5..15])
        );
        assert_eq!(
            ufs.range_read("a/bin", 30, 6, &etag).await.unwrap(),
            bytes(&DATA[30..])
        );
        assert_eq!(
            ufs.range_read("a/bin", 10, 0, &etag).await.unwrap(),
            Bytes::new()
        );
    }

    #[tokio::test]
    async fn read_after_external_overwrite_is_stale_version() {
        let ufs = MockUfs::new();
        let etag_v1 = ufs.put("a/bin", b"version one");
        assert_eq!(
            read_all(&ufs, "a/bin", &etag_v1).await.unwrap(),
            bytes(b"version one")
        );

        let etag_v2 = ufs.put("a/bin", b"version two!");
        assert_ne!(etag_v1, etag_v2);
        assert!(matches!(
            read_all(&ufs, "a/bin", &etag_v1).await,
            Err(Error::StaleVersion(_))
        ));
        assert_eq!(
            read_all(&ufs, "a/bin", &etag_v2).await.unwrap(),
            bytes(b"version two!")
        );

        // Writing the same content again keeps the ETag: the old handle stays valid.
        assert_eq!(ufs.put("a/bin", b"version two!"), etag_v2);
        assert_eq!(
            read_all(&ufs, "a/bin", &etag_v2).await.unwrap(),
            bytes(b"version two!")
        );
    }

    #[tokio::test]
    async fn read_bounds_never_return_a_short_read() {
        let ufs = MockUfs::new();
        let etag = ufs.put("a/bin", DATA);
        assert_eq!(
            ufs.range_read("a/bin", 35, 1, &etag).await.unwrap(),
            bytes(b"z")
        );
        // Also for a range that merely crosses the end of the object.
        assert!(matches!(
            ufs.range_read("a/bin", 35, 2, &etag).await,
            Err(Error::OutOfRange(_))
        ));
        assert!(matches!(
            ufs.range_read("a/bin", 36, 1, &etag).await,
            Err(Error::OutOfRange(_))
        ));
        assert!(matches!(
            ufs.range_read("missing", 0, 1, &etag).await,
            Err(Error::NotFound(_))
        ));
        // Preconditions are checked before the range.
        assert!(matches!(
            ufs.range_read("a/bin", 36, 1, "stale").await,
            Err(Error::StaleVersion(_))
        ));
    }

    #[tokio::test]
    async fn injected_read_failures_are_transient() {
        let ufs = MockUfs::new();
        let etag = ufs.put("a/bin", DATA);
        ufs.inject_read_failures(2);
        assert!(matches!(
            ufs.range_read("a/bin", 0, 4, &etag).await,
            Err(Error::Io(_))
        ));
        assert!(matches!(
            ufs.range_read("a/bin", 0, 4, &etag).await,
            Err(Error::Io(_))
        ));
        assert_eq!(
            ufs.range_read("a/bin", 0, 4, &etag).await.unwrap(),
            bytes(b"0123")
        );
        assert_eq!(
            ufs.range_read("a/bin", 4, 4, &etag).await.unwrap(),
            bytes(b"4567")
        );
    }

    #[tokio::test]
    async fn backend_without_conditional_read_is_rejected() {
        let ufs = MockUfs::without_conditional_read();
        let etag = ufs.put("a/bin", DATA);
        assert!(matches!(
            ufs.check_capabilities().await,
            Err(Error::Unsupported(_))
        ));
        // Reads never fall back to ignoring the ETag.
        assert!(matches!(
            ufs.range_read("a/bin", 0, 4, &etag).await,
            Err(Error::Unsupported(_))
        ));
        assert_eq!(list_paths(&ufs, "a/").await, ["a/bin"]);
    }

    #[tokio::test]
    async fn conditional_read_backend_passes_capability_check() {
        assert!(MockUfs::new().check_capabilities().await.is_ok());
    }

    #[tokio::test]
    async fn list_prefix_pages_in_key_order() {
        let ufs = MockUfs::new();
        for i in 0..2500 {
            ufs.put(&format!("a/{i:05}"), [i as u8; 3]);
        }
        ufs.put("b/other", [1; 5]);
        ufs.put("c", []);

        let pages = list_pages(&ufs, "a/").await;
        let sizes: Vec<usize> = pages.iter().map(|page| page.entries.len()).collect();
        assert_eq!(sizes, [1000, 1000, 500]);
        assert!(pages[..2].iter().all(|page| page.next_token.is_some()));
        assert_eq!(pages[0].next_token.as_deref(), Some("a/00999"));
        assert_eq!(pages[1].next_token.as_deref(), Some("a/01999"));
        assert!(pages[2].next_token.is_none());

        let paths: Vec<&str> = pages
            .iter()
            .flat_map(|page| page.entries.iter().map(|entry| entry.path.as_str()))
            .collect();
        assert_eq!(paths.first(), Some(&"a/00000"));
        assert_eq!(paths.last(), Some(&"a/02499"));
        assert!(paths.windows(2).all(|pair| pair[0] < pair[1]));
    }

    #[tokio::test]
    async fn list_prefix_matches_keys_directory_markers_and_nothing() {
        let ufs = MockUfs::new();
        ufs.put("a/", []);
        ufs.put("a/x-1", b"one");
        ufs.put("a/x-10", b"ten");
        ufs.put("a/x-2", b"two");
        ufs.put("ab", b"not under a/");

        // A partial key is a prefix too.
        assert_eq!(list_paths(&ufs, "a/x-1").await, ["a/x-1", "a/x-10"]);
        assert_eq!(
            list_paths(&ufs, "a/").await,
            ["a/", "a/x-1", "a/x-10", "a/x-2"]
        );
        assert_eq!(
            list_paths(&ufs, "a").await,
            ["a/", "a/x-1", "a/x-10", "a/x-2", "ab"]
        );
        assert!(list_paths(&ufs, "zzz/").await.is_empty());

        let pages = list_pages(&ufs, "a/x-2").await;
        let [page] = pages.as_slice() else {
            panic!("expected exactly one page")
        };
        assert_eq!(page.next_token, None);
        let [entry] = page.entries.as_slice() else {
            panic!("expected exactly one entry")
        };
        assert_eq!(
            (entry.path.as_str(), entry.size, entry.etag.as_deref()),
            ("a/x-2", 3, Some(content_etag(b"two").as_str()))
        );
        assert!(entry.mtime_ms.is_some());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_writers_and_readers_never_mix_versions() {
        let ufs = Arc::new(MockUfs::new());
        ufs.put("obj", b"initial");
        let mut tasks = Vec::new();
        for task in 0..8u64 {
            let ufs = Arc::clone(&ufs);
            tasks.push(tokio::spawn(async move {
                for round in 0..300u64 {
                    // The version to read: the one just written for the
                    // writers, the one `stat` reported for the readers.
                    let (len, etag) = if task % 2 == 0 {
                        let data = format!("version-{task}-{round}");
                        (data.len() as u64, ufs.put("obj", data))
                    } else {
                        let meta = ufs.stat("obj").await.unwrap();
                        (meta.size, meta.etag)
                    };
                    match ufs.range_read("obj", 0, len, &etag).await {
                        // Whoever reads, the bytes are exactly the requested version.
                        Ok(read) => {
                            assert_eq!((read.len() as u64, content_etag(&read)), (len, etag))
                        }
                        // Only an overwrite in between may reject the read.
                        Err(Error::StaleVersion(_)) => {}
                        Err(error) => panic!("unexpected error: {error}"),
                    }
                }
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
    }

    #[tokio::test]
    async fn mock_is_usable_as_a_trait_object() {
        let mock = Arc::new(MockUfs::new());
        mock.put("a/bin", DATA);
        let store: Arc<dyn ObjectStore> = mock;
        let meta = store.stat("a/bin").await.unwrap();
        assert_eq!(meta.size, 36);
        assert_eq!(store.list_prefix("", None).await.unwrap().entries.len(), 1);
    }

    #[tokio::test]
    async fn list_directory_pages_mixed_files_and_subdirectories() {
        let ufs = MockUfs::new();
        ufs.put("p/", []);
        for i in 0..1200 {
            if i % 2 == 0 {
                ufs.put(&format!("p/d-{i:04}/child-0"), b"a");
                ufs.put(&format!("p/d-{i:04}/child-1"), b"b");
            } else {
                ufs.put(&format!("p/f-{i:04}"), b"c");
            }
        }
        let page1 = ufs.list_directory("p/", None).await.unwrap();
        assert_eq!(page1.entries.len(), LIST_PAGE_SIZE);
        assert!(page1.next_token.is_some());
        let page2 = ufs
            .list_directory("p/", page1.next_token.as_deref())
            .await
            .unwrap();
        assert_eq!(page2.entries.len(), 1200 - LIST_PAGE_SIZE);
        assert!(page2.next_token.is_none());
    }
}
