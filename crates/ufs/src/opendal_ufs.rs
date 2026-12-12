//! Production [`ObjectStore`] on top of OpenDAL.

use std::{fmt, path::Path};

use async_trait::async_trait;
use bytes::Bytes;
use futures::TryStreamExt;
use open_common::{Error, Result};
use opendal::{ErrorKind, Operator};
use serde::{Deserialize, Serialize};

use crate::{LIST_PAGE_SIZE, ListEntry, ListPage, ObjectMeta, ObjectStore};

/// Connection to an S3-compatible bucket.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct S3Config {
    /// For example `https://s3.us-west-2.amazonaws.com`.
    pub endpoint: String,
    /// Signing region, for example `us-west-2`; must not be empty.
    pub region: String,
    pub bucket: String,
    /// Key prefix every path is relative to; may be empty.
    pub prefix: String,
    /// Leave both empty for anonymous access to a public bucket.
    pub access_key_id: String,
    pub secret_access_key: String,
}

impl fmt::Debug for S3Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3Config")
            .field("endpoint", &self.endpoint)
            .field("region", &self.region)
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"***")
            .finish()
    }
}

/// [`ObjectStore`] backed by an OpenDAL operator.
///
/// Only an S3-compatible backend passes [`ObjectStore::check_capabilities`]:
/// the `memory` and `fs` services of OpenDAL 0.51 cannot enforce `If-Match`,
/// so on them every `stat` and `range_read` fails with
/// [`Error::Unsupported`] and only listing works.
pub struct OpenDalUfs {
    operator: Operator,
    /// What version-consistent reads need but this backend lacks.
    missing: Vec<&'static str>,
}

/// Map an OpenDAL error onto the shared error type.
fn map_error(error: opendal::Error) -> Error {
    match error.kind() {
        ErrorKind::NotFound => Error::NotFound(error.to_string()),
        // S3 answers 412 Precondition Failed: the object changed since `stat`.
        ErrorKind::ConditionNotMatch => Error::StaleVersion(error.to_string()),
        ErrorKind::Unsupported => Error::Unsupported(error.to_string()),
        ErrorKind::RangeNotSatisfied => Error::OutOfRange(error.to_string()),
        _ => Error::Io(error.into()),
    }
}

impl OpenDalUfs {
    /// Connect to an S3-compatible bucket.
    pub fn s3(config: &S3Config) -> Result<Self> {
        let builder = opendal::services::S3::default()
            .root(&config.prefix)
            .bucket(&config.bucket)
            .endpoint(&config.endpoint)
            .region(&config.region)
            .disable_config_load()
            .disable_ec2_metadata();
        let builder = if config.access_key_id.is_empty() {
            builder.allow_anonymous()
        } else {
            builder
                .access_key_id(&config.access_key_id)
                .secret_access_key(&config.secret_access_key)
        };
        Ok(Self::from_operator(
            Operator::new(builder).map_err(map_error)?.finish(),
        ))
    }

    /// Local directory, for tests.
    pub fn fs(root: impl AsRef<Path>) -> Result<Self> {
        Ok(Self::from_operator(
            Operator::new(opendal::services::Fs::default().root(&root.as_ref().to_string_lossy()))
                .map_err(map_error)?
                .finish(),
        ))
    }

    /// In-memory bucket, for tests.
    pub fn memory() -> Result<Self> {
        Ok(Self::from_operator(
            Operator::new(opendal::services::Memory::default())
                .map_err(map_error)?
                .finish(),
        ))
    }

    /// Wrap any OpenDAL operator.
    pub fn from_operator(operator: Operator) -> Self {
        let cap = operator.info().full_capability();
        let missing = [
            (cap.read, "read"),
            (cap.read_with_if_match, "conditional read (If-Match)"),
            (cap.stat, "stat"),
            (cap.stat_has_etag, "stat with ETag"),
            (cap.list, "list"),
            (cap.list_with_recursive, "recursive list"),
        ]
        .into_iter()
        .filter_map(|(has, name)| (!has).then_some(name))
        .collect();
        Self { operator, missing }
    }

    /// Reject the backend unless it can serve version-consistent reads.
    ///
    /// Guards every read: a backend that cannot enforce `If-Match` must never
    /// hand out bytes of an unknown version.
    fn require(&self) -> Result<()> {
        if self.missing.is_empty() {
            Ok(())
        } else {
            Err(Error::Unsupported(format!(
                "{} backend cannot serve mounts: no {}",
                self.operator.info().scheme(),
                self.missing.join(", ")
            )))
        }
    }

    async fn list_keys(
        &self,
        markers: bool,
        prefix: &str,
        page_token: Option<&str>,
    ) -> Result<ListPage> {
        // The token is the last key of the previous page.
        let start_after = page_token.unwrap_or_default();
        let mut lister = self.open_lister(prefix, page_token, true).await?;
        let mut entries: Vec<ListEntry> = Vec::with_capacity(LIST_PAGE_SIZE);
        while let Some(entry) = lister.try_next().await.map_err(map_error)? {
            // Backends that cannot seek still start at the beginning of the prefix.
            if entry.path() <= start_after {
                continue;
            }
            // Zero-byte "directory" objects are not files.
            if !markers && entry.metadata().is_dir() {
                continue;
            }
            let meta = entry.metadata();
            entries.push(ListEntry {
                path: entry.path().to_string(),
                size: meta.content_length(),
                etag: meta.etag().map(|etag| etag.trim_matches('"').to_string()),
                mtime_ms: meta.last_modified().map(|time| time.timestamp_millis()),
            });
            // A full page can be followed by an empty terminal page. Avoid
            // fetching and discarding an entire remote page as lookahead.
            if entries.len() == LIST_PAGE_SIZE {
                return Ok(ListPage {
                    next_token: Some(entries.last().unwrap().path.clone()),
                    entries,
                });
            }
        }
        Ok(ListPage {
            entries,
            next_token: None,
        })
    }

    async fn open_lister(
        &self,
        prefix: &str,
        page_token: Option<&str>,
        recursive: bool,
    ) -> Result<opendal::Lister> {
        let list = self
            .operator
            .lister_with(prefix)
            .recursive(recursive)
            .limit(LIST_PAGE_SIZE);
        match page_token {
            Some(token) if !recursive && token.ends_with('/') => {
                let after = format!("{token}\u{10ffff}\u{10ffff}\u{10ffff}\u{10ffff}");
                list.start_after(&after)
            }
            Some(token) => list.start_after(token),
            None => list,
        }
        .await
        .map_err(map_error)
    }
}

#[async_trait]
impl ObjectStore for OpenDalUfs {
    async fn stat(&self, path: &str) -> Result<ObjectMeta> {
        self.require()?;
        let meta = self.operator.stat(path).await.map_err(map_error)?;
        Ok(ObjectMeta {
            size: meta.content_length(),
            // OpenDAL keeps the quotes on ETags reported by S3.
            etag: meta
                .etag()
                .unwrap_or_default()
                .trim_matches('"')
                .to_string(),
            mtime_ms: meta.last_modified().map(|time| time.timestamp_millis()),
        })
    }

    async fn range_read(&self, path: &str, offset: u64, len: u64, if_match: &str) -> Result<Bytes> {
        self.require()?;
        let buffer = self
            .operator
            .read_with(path)
            .range(offset..offset + len)
            // HTTP entity-tags are quoted; OpenDAL forwards the header verbatim.
            .if_match(&format!("\"{if_match}\""))
            .await
            .map_err(map_error)?;
        Ok(buffer.to_bytes())
    }

    async fn list_prefix(&self, prefix: &str, page_token: Option<&str>) -> Result<ListPage> {
        self.list_keys(false, prefix, page_token).await
    }
    async fn list_import(&self, prefix: &str, page_token: Option<&str>) -> Result<ListPage> {
        self.list_keys(true, prefix, page_token).await
    }
    async fn has_prefix(&self, prefix: &str) -> Result<bool> {
        let mut lister = self
            .operator
            .lister_with(prefix)
            .recursive(true)
            .limit(1)
            .await
            .map_err(map_error)?;
        Ok(lister.try_next().await.map_err(map_error)?.is_some())
    }

    async fn list_directory(&self, prefix: &str, page_token: Option<&str>) -> Result<ListPage> {
        let dir_prefix = if prefix.is_empty() || prefix.ends_with('/') {
            prefix.to_string()
        } else {
            format!("{prefix}/")
        };
        let raw_token = page_token.unwrap_or_default();
        let mut lister = self.open_lister(&dir_prefix, page_token, false).await?;
        let mut entries = std::collections::BTreeMap::new();
        let mut saw_file_in_page = false;
        let mut dirs_past_k = 0usize;
        let mut truncated = false;
        let s3 = self.operator.info().scheme() == opendal::Scheme::S3;
        let mut received = 0;
        loop {
            // OpenDAL yields the prefixes before the files of each S3 response.
            // Drain buffered items for ordering, but don't wait on the next
            // response once we have a full page (including any marker).
            let next = if s3 && received >= LIST_PAGE_SIZE && !entries.is_empty() {
                use futures::FutureExt;
                let Some(next) = lister.try_next().now_or_never() else {
                    truncated = true;
                    break;
                };
                next
            } else {
                lister.try_next().await
            };
            let Some(entry) = next.map_err(map_error)? else {
                break;
            };
            received += 1;
            let raw_path = entry.path();
            if raw_path == "/" || raw_path == dir_prefix {
                continue;
            }
            let meta = entry.metadata();
            let is_dir = meta.is_dir();
            if saw_file_in_page && is_dir {
                if entries.len() > LIST_PAGE_SIZE {
                    break;
                }
                saw_file_in_page = false;
            }
            if !is_dir {
                saw_file_in_page = true;
            }
            let path = if is_dir && !raw_path.ends_with('/') {
                format!("{raw_path}/")
            } else {
                raw_path.to_string()
            };
            if path.as_str() <= raw_token {
                continue;
            }
            let item = if is_dir {
                ListEntry {
                    path: path.clone(),
                    size: 0,
                    etag: None,
                    mtime_ms: None,
                }
            } else {
                ListEntry {
                    path: path.clone(),
                    size: meta.content_length(),
                    etag: meta.etag().map(|etag| etag.trim_matches('"').to_string()),
                    mtime_ms: meta.last_modified().map(|time| time.timestamp_millis()),
                }
            };
            entries.insert(path.clone(), item);
            if entries.len() > LIST_PAGE_SIZE {
                let k_path = entries.keys().nth(LIST_PAGE_SIZE - 1).unwrap();
                if !is_dir && path.as_str() > k_path.as_str() {
                    break;
                }
                if is_dir && path.as_str() > k_path.as_str() {
                    dirs_past_k += 1;
                    if dirs_past_k > LIST_PAGE_SIZE {
                        break;
                    }
                } else {
                    dirs_past_k = 0;
                }
            }
        }
        let mut entries: Vec<ListEntry> = entries.into_values().collect();
        let next_token = (truncated || entries.len() > LIST_PAGE_SIZE).then(|| {
            entries.truncate(LIST_PAGE_SIZE);
            entries.last().unwrap().path.clone()
        });
        Ok(ListPage {
            entries,
            next_token,
        })
    }

    async fn check_capabilities(&self) -> Result<()> {
        self.require()
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, HashMap},
        net::SocketAddr,
        path::PathBuf,
        sync::{Arc, Mutex},
        time::{SystemTime, UNIX_EPOCH},
    };

    use opendal::ErrorKind;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    use super::*;
    use crate::mock::content_etag;

    const DATA: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    /// `Wed, 12 Oct 2022 17:50:00 GMT`, in milliseconds since the epoch.
    const MTIME_MS: i64 = 1_665_597_000_000;

    type Shared<T> = Arc<Mutex<T>>;

    fn bytes(data: &[u8]) -> Bytes {
        Bytes::copy_from_slice(data)
    }

    fn s3_config(endpoint: &str, prefix: &str) -> S3Config {
        S3Config {
            endpoint: endpoint.into(),
            region: "us-east-1".into(),
            bucket: "bucket".into(),
            prefix: prefix.into(),
            access_key_id: "test-key".into(),
            secret_access_key: "test-secret".into(),
        }
    }

    /// Temporary directory, removed on drop.
    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "open-ufs-test-{}",
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// Every entry of a listing, following the page tokens.
    async fn list_all(store: &OpenDalUfs, prefix: &str) -> Vec<ListEntry> {
        let mut entries = Vec::new();
        let mut token = None;
        for page in 0.. {
            assert!(page < 64, "listing does not terminate");
            let current = store.list_prefix(prefix, token.as_deref()).await.unwrap();
            entries.extend(current.entries);
            match current.next_token {
                Some(next) => token = Some(next),
                None => return entries,
            }
        }
        unreachable!()
    }

    #[test]
    fn opendal_errors_map_to_shared_errors() {
        let mapped = |kind| map_error(opendal::Error::new(kind, "detail"));
        assert!(matches!(mapped(ErrorKind::NotFound), Error::NotFound(_)));
        assert!(matches!(
            mapped(ErrorKind::ConditionNotMatch),
            Error::StaleVersion(_)
        ));
        assert!(matches!(
            mapped(ErrorKind::Unsupported),
            Error::Unsupported(_)
        ));
        assert!(matches!(
            mapped(ErrorKind::RangeNotSatisfied),
            Error::OutOfRange(_)
        ));
        for kind in [
            ErrorKind::Unexpected,
            ErrorKind::PermissionDenied,
            ErrorKind::RateLimited,
        ] {
            let Error::Io(error) = mapped(kind) else {
                panic!("{kind:?} must map to an I/O error")
            };
            assert!(error.to_string().contains("detail"), "{kind:?}");
        }
    }

    #[test]
    fn s3_config_debug_hides_the_secret() {
        let shown = format!("{:?}", s3_config("https://s3.example.com", ""));
        assert!(shown.contains("test-key") && !shown.contains("test-secret"));
    }

    #[tokio::test]
    async fn s3_backend_passes_the_capability_check() {
        let store = OpenDalUfs::s3(&s3_config("http://127.0.0.1:1", "")).unwrap();
        store.check_capabilities().await.unwrap();
    }

    #[tokio::test]
    async fn backends_without_conditional_read_are_rejected() {
        let memory = OpenDalUfs::memory().unwrap();
        for i in 0..1000 {
            memory
                .operator
                .write(&format!("a/{i:04}"), DATA)
                .await
                .unwrap();
        }
        let dir = TempDir::new();
        std::fs::write(dir.0.join("bin"), DATA).unwrap();
        let fs = OpenDalUfs::fs(&dir.0).unwrap();

        for store in [&memory, &fs] {
            let Err(Error::Unsupported(message)) = store.check_capabilities().await else {
                panic!("a backend without If-Match must be rejected")
            };
            assert!(message.contains("conditional read (If-Match)"), "{message}");
            assert!(matches!(
                store.stat("a/0000").await,
                Err(Error::Unsupported(_))
            ));
            assert!(matches!(
                store.range_read("a/0000", 0, 4, "etag").await,
                Err(Error::Unsupported(_))
            ));
        }

        // Listing needs no ETags and still works, pages included. The memory
        // service cannot seek, so the adapter skips to the page token itself.
        let paths: Vec<String> = list_all(&memory, "a/")
            .await
            .into_iter()
            .map(|entry| entry.path)
            .collect();
        assert_eq!(
            paths,
            (0..1000).map(|i| format!("a/{i:04}")).collect::<Vec<_>>()
        );
        // Neither reports sizes while listing.
        assert_eq!(
            list_all(&fs, "b").await,
            [ListEntry {
                path: "bin".into(),
                size: 0,
                etag: None,
                mtime_ms: None
            }]
        );
    }

    struct Reply {
        status: &'static str,
        headers: Vec<(&'static str, String)>,
        body: Vec<u8>,
    }

    /// Smallest HTTP/1.1 S3 endpoint that serves HEAD, ranged and conditional
    /// GET and ListObjectsV2, so tests run through the real OpenDAL S3 path.
    struct FakeS3 {
        addr: SocketAddr,
        objects: Shared<BTreeMap<String, Vec<u8>>>,
        /// `"<METHOD> <target>"` of every request received.
        requests: Shared<Vec<String>>,
    }

    impl FakeS3 {
        async fn start() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let objects: Shared<BTreeMap<String, Vec<u8>>> = Arc::default();
            let requests: Shared<Vec<String>> = Arc::default();
            let (server_objects, server_requests) = (Arc::clone(&objects), Arc::clone(&requests));
            tokio::spawn(async move {
                while let Ok((stream, _)) = listener.accept().await {
                    let (objects, requests) =
                        (Arc::clone(&server_objects), Arc::clone(&server_requests));
                    tokio::spawn(serve_connection(stream, objects, requests));
                }
            });
            Self {
                addr,
                objects,
                requests,
            }
        }

        /// External writer: creates or overwrites an object.
        fn put(&self, key: &str, data: &[u8]) {
            self.objects
                .lock()
                .unwrap()
                .insert(key.to_string(), data.to_vec());
        }

        fn config(&self, prefix: &str) -> S3Config {
            s3_config(&format!("http://{}", self.addr), prefix)
        }

        fn requests(&self) -> Vec<String> {
            self.requests.lock().unwrap().clone()
        }
    }

    /// ETags go over the wire quoted, as S3 sends them.
    fn quoted_etag(data: &[u8]) -> String {
        format!("\"{}\"", content_etag(data))
    }

    /// Percent-decode one URI component.
    fn percent_decode(value: &str) -> String {
        let bytes = value.as_bytes();
        let mut decoded = Vec::with_capacity(bytes.len());
        let mut at = 0;
        while at < bytes.len() {
            if bytes[at] == b'%' {
                decoded.push(u8::from_str_radix(&value[at + 1..at + 3], 16).unwrap());
                at += 3;
            } else {
                decoded.push(bytes[at]);
                at += 1;
            }
        }
        String::from_utf8(decoded).unwrap()
    }

    async fn serve_connection(
        mut stream: TcpStream,
        objects: Shared<BTreeMap<String, Vec<u8>>>,
        requests: Shared<Vec<String>>,
    ) -> std::io::Result<()> {
        let (mut reader, mut writer) = stream.split();
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            let head_end = loop {
                if let Some(at) = buf.windows(4).position(|window| window == b"\r\n\r\n") {
                    break at + 4;
                }
                let n = reader.read(&mut chunk).await?;
                if n == 0 {
                    return Ok(());
                }
                buf.extend_from_slice(&chunk[..n]);
            };
            let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
            buf.drain(..head_end);

            let reply = handle(&head, &objects, &requests);
            // A HEAD response carries the length of the object but no body.
            let body = if head.starts_with("HEAD") {
                &[][..]
            } else {
                &reply.body[..]
            };
            let mut response = format!("HTTP/1.1 {}\r\nConnection: keep-alive\r\n", reply.status);
            for (name, value) in &reply.headers {
                response.push_str(&format!("{name}: {value}\r\n"));
            }
            response.push_str(&format!("Content-Length: {}\r\n\r\n", reply.body.len()));
            writer.write_all(response.as_bytes()).await?;
            writer.write_all(body).await?;
        }
    }

    fn error(status: &'static str, code: &str) -> Reply {
        Reply {
            status,
            headers: Vec::new(),
            body: format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>{code}</Code></Error>"
            )
            .into_bytes(),
        }
    }

    fn handle(
        head: &str,
        objects: &Shared<BTreeMap<String, Vec<u8>>>,
        requests: &Shared<Vec<String>>,
    ) -> Reply {
        let mut lines = head.split("\r\n");
        let mut request_line = lines.next().unwrap().split(' ');
        let (method, target) = (request_line.next().unwrap(), request_line.next().unwrap());
        let headers: HashMap<String, &str> = lines
            .filter_map(|line| line.split_once(':'))
            .map(|(name, value)| (name.to_ascii_lowercase(), value.trim()))
            .collect();
        requests.lock().unwrap().push(format!("{method} {target}"));

        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        let query: HashMap<String, String> = query
            .split('&')
            .filter_map(|pair| pair.split_once('='))
            .map(|(name, value)| (name.to_string(), percent_decode(value)))
            .collect();
        let key = percent_decode(path.strip_prefix("/bucket/").unwrap_or(""));

        if method == "GET" && query.contains_key("list-type") {
            return list_objects(&query, objects);
        }
        let objects = objects.lock().unwrap();
        let Some(data) = objects.get(&key) else {
            return error("404 Not Found", "NoSuchKey");
        };
        if method == "HEAD" {
            return Reply {
                status: "200 OK",
                headers: vec![
                    ("ETag", quoted_etag(data)),
                    ("Last-Modified", "Wed, 12 Oct 2022 17:50:00 GMT".into()),
                ],
                body: data.clone(),
            };
        }
        assert_eq!(method, "GET", "unexpected request: {head}");
        // Preconditions are checked before the range, as S3 does.
        if headers
            .get("if-match")
            .is_some_and(|if_match| *if_match != quoted_etag(data))
        {
            return error("412 Precondition Failed", "PreconditionFailed");
        }
        let size = data.len();
        let (status, start, end) = match headers.get("range") {
            None => ("200 OK", 0, size),
            Some(range) => {
                let (start, end) = range
                    .strip_prefix("bytes=")
                    .unwrap()
                    .split_once('-')
                    .unwrap();
                let start: usize = start.parse().unwrap();
                let end = match end.is_empty() {
                    true => size,
                    false => end.parse::<usize>().unwrap() + 1,
                };
                if start >= size {
                    return error("416 Invalid Range", "InvalidRange");
                }
                ("206 Partial Content", start, end.min(size))
            }
        };
        let mut reply_headers = vec![("ETag", quoted_etag(data))];
        if status != "200 OK" {
            reply_headers.push(("Content-Range", format!("bytes {start}-{}/{size}", end - 1)));
        }
        Reply {
            status,
            headers: reply_headers,
            body: data[start..end].to_vec(),
        }
    }

    fn list_objects(
        query: &HashMap<String, String>,
        objects: &Shared<BTreeMap<String, Vec<u8>>>,
    ) -> Reply {
        let objects = objects.lock().unwrap();
        let prefix = query.get("prefix").map(String::as_str).unwrap_or("");
        let delimiter = query.get("delimiter").map(String::as_str).unwrap_or("");
        let after = query
            .get("start-after")
            .or_else(|| query.get("continuation-token"));
        let limit: usize = query
            .get("max-keys")
            .and_then(|limit| limit.parse().ok())
            .unwrap_or(1000);

        enum Item<'a> {
            Object(&'a String),
            Prefix(String),
        }
        impl Item<'_> {
            fn name(&self) -> &str {
                match self {
                    Self::Object(k) => k.as_str(),
                    Self::Prefix(p) => p.as_str(),
                }
            }
        }

        let mut items: Vec<Item<'_>> = Vec::new();
        let mut seen_prefixes = std::collections::BTreeSet::new();
        for key in objects.keys().filter(|key| {
            key.starts_with(prefix) && after.is_none_or(|after| key.as_str() > after.as_str())
        }) {
            if !delimiter.is_empty() && key.as_str() != prefix {
                let rel = &key[prefix.len()..];
                if let Some((dir, _)) = rel.split_once(delimiter) {
                    let cp = format!("{prefix}{dir}{delimiter}");
                    if seen_prefixes.insert(cp.clone()) {
                        items.push(Item::Prefix(cp));
                    }
                    continue;
                }
            }
            if !delimiter.is_empty() && key.as_str() == prefix {
                continue;
            }
            items.push(Item::Object(key));
        }
        items.sort_by(|a, b| a.name().cmp(b.name()));
        let truncated = items.len() > limit;
        items.truncate(limit);

        let mut body = String::from("<ListBucketResult>");
        body.push_str(&format!("<IsTruncated>{truncated}</IsTruncated>"));
        if truncated {
            body.push_str(&format!(
                "<NextContinuationToken>{}</NextContinuationToken>",
                items.last().unwrap().name()
            ));
        }
        for item in &items {
            if let Item::Object(key) = item {
                body.push_str(&format!(
                    "<Contents><Key>{key}</Key><Size>{}</Size><ETag>{}</ETag>\
                     <LastModified>2022-10-12T17:50:00.000Z</LastModified></Contents>",
                    objects[*key].len(),
                    quoted_etag(&objects[*key])
                ));
            }
        }
        for item in &items {
            if let Item::Prefix(cp) = item {
                body.push_str(&format!(
                    "<CommonPrefixes><Prefix>{cp}</Prefix></CommonPrefixes>"
                ));
            }
        }
        body.push_str("</ListBucketResult>");
        Reply {
            status: "200 OK",
            headers: Vec::new(),
            body: body.into_bytes(),
        }
    }

    #[tokio::test]
    async fn s3_stat_and_conditional_reads() {
        let s3 = FakeS3::start().await;
        s3.put("ds/a.bin", DATA);
        let store = OpenDalUfs::s3(&s3.config("")).unwrap();
        store.check_capabilities().await.unwrap();

        let meta = store.stat("ds/a.bin").await.unwrap();
        assert_eq!(
            meta,
            ObjectMeta {
                size: 36,
                etag: content_etag(DATA),
                mtime_ms: Some(MTIME_MS)
            }
        );
        assert_eq!(
            store
                .range_read("ds/a.bin", 5, 10, &meta.etag)
                .await
                .unwrap(),
            bytes(&DATA[5..15])
        );
        assert_eq!(
            store
                .range_read("ds/a.bin", 30, 6, &meta.etag)
                .await
                .unwrap(),
            bytes(&DATA[30..])
        );

        // External overwrite: the old version must not be readable any more.
        let overwritten = b"shorter now";
        s3.put("ds/a.bin", overwritten);
        assert!(matches!(
            store.range_read("ds/a.bin", 5, 10, &meta.etag).await,
            Err(Error::StaleVersion(_))
        ));
        let fresh = store.stat("ds/a.bin").await.unwrap();
        assert_eq!(
            fresh,
            ObjectMeta {
                size: 11,
                etag: content_etag(overwritten),
                mtime_ms: Some(MTIME_MS)
            }
        );
        assert_eq!(
            store
                .range_read("ds/a.bin", 0, 11, &fresh.etag)
                .await
                .unwrap(),
            bytes(overwritten)
        );
        assert_eq!(
            store
                .range_read("ds/a.bin", 10, 1, &fresh.etag)
                .await
                .unwrap(),
            bytes(b"w")
        );

        assert!(matches!(
            store.stat("ds/missing").await,
            Err(Error::NotFound(_))
        ));
        assert!(matches!(
            store.range_read("ds/missing", 0, 1, &fresh.etag).await,
            Err(Error::NotFound(_))
        ));
        // Never a short read: the backend rejects a range past the end, and
        // OpenDAL refuses the short body of a range that crosses it.
        assert!(matches!(
            store.range_read("ds/a.bin", 11, 1, &fresh.etag).await,
            Err(Error::Io(_) | Error::OutOfRange(_))
        ));
        assert!(matches!(
            store.range_read("ds/a.bin", 10, 2, &fresh.etag).await,
            Err(Error::Io(_) | Error::OutOfRange(_))
        ));
    }

    #[tokio::test]
    async fn s3_list_prefix_pages_and_filters() {
        let s3 = FakeS3::start().await;
        for i in 0..2500 {
            s3.put(&format!("ds/train/{i:05}.bin"), &[i as u8; 2]);
        }
        s3.put("ds/train/", b"");
        s3.put("ds/val/0.bin", b"val");
        let store = OpenDalUfs::s3(&s3.config("")).unwrap();

        let first = store.list_prefix("ds/train/", None).await.unwrap();
        assert_eq!(first.entries.len(), 1000);
        assert_eq!(first.next_token.as_deref(), Some("ds/train/00999.bin"));
        assert_eq!(
            first.entries[0],
            ListEntry {
                path: "ds/train/00000.bin".into(),
                size: 2,
                etag: Some(content_etag(&[0; 2])),
                mtime_ms: Some(MTIME_MS),
            }
        );
        let second = store
            .list_prefix("ds/train/", first.next_token.as_deref())
            .await
            .unwrap();
        assert_eq!(
            (second.entries.len(), second.next_token.as_deref()),
            (1000, Some("ds/train/01999.bin"))
        );
        assert_eq!(second.entries[0].path, "ds/train/01000.bin");
        let third = store
            .list_prefix("ds/train/", second.next_token.as_deref())
            .await
            .unwrap();
        assert_eq!((third.entries.len(), third.next_token.clone()), (500, None));
        assert_eq!(third.entries[499].path, "ds/train/02499.bin");

        // A partial key is a prefix too.
        let partial = list_all(&store, "ds/train/0000").await;
        let paths: Vec<&str> = partial.iter().map(|entry| entry.path.as_str()).collect();
        assert_eq!(
            paths,
            (0..10)
                .map(|i| format!("ds/train/{i:05}.bin"))
                .collect::<Vec<_>>()
        );
        assert!(list_all(&store, "ds/none/").await.is_empty());

        // A mount prefix makes paths relative to it.
        let rooted = OpenDalUfs::s3(&s3.config("ds/")).unwrap();
        let relative: Vec<ListEntry> = partial
            .iter()
            .cloned()
            .map(|mut entry| {
                entry.path = entry.path.strip_prefix("ds/").unwrap().to_string();
                entry
            })
            .collect();
        assert_eq!(list_all(&rooted, "train/0000").await, relative);

        // 4 for the full listing (the directory marker costs one extra request),
        // then 1 each for the partial prefix, the empty prefix and the rooted one.
        let lists = s3
            .requests()
            .iter()
            .filter(|request| request.contains("list-type=2"))
            .count();
        assert_eq!(lists, 7);
        s3.put("ds/empty/", b"");
        let page = store.list_import("ds/", None).await.unwrap();
        assert_eq!(page.entries[0].path, "ds/empty/");
        assert_eq!(page.entries[1].path, "ds/train/");
        assert_eq!(page.entries.len(), 1000);
        assert!(store.has_prefix("ds/empty/").await.unwrap());
        assert!(!store.has_prefix("ds/absent/").await.unwrap());
    }

    #[tokio::test]
    async fn s3_list_directory_uses_delimiter_and_pages_direct_children_only() {
        let s3 = FakeS3::start().await;
        s3.put("p/", b"");
        s3.put("p/a/", b"");
        for sub in ["a", "b", "c"] {
            for i in 0..2000 {
                s3.put(&format!("p/{sub}/{i:05}.bin"), b"x");
            }
        }
        s3.put("p/root.bin", b"root");
        let store = OpenDalUfs::s3(&s3.config("")).unwrap();

        let page = store.list_directory("p/", None).await.unwrap();
        assert_eq!(page.next_token, None);
        let paths: Vec<&str> = page.entries.iter().map(|e| e.path.as_str()).collect();
        assert_eq!(paths, ["p/a/", "p/b/", "p/c/", "p/root.bin"]);
        assert_eq!(page.entries[3].size, 4);

        let lists_before = s3
            .requests()
            .iter()
            .filter(|r| r.contains("list-type=2"))
            .count();
        assert_eq!(lists_before, 1);

        for i in 0..2500 {
            if i % 50 == 25 {
                s3.put(&format!("mix/item-{i:04}"), b"f");
            } else {
                s3.put(&format!("mix/item-{i:04}/leaf.bin"), b"d");
            }
        }
        let mut all = Vec::new();
        let mut token = None;
        let mut pages = 0;
        loop {
            let p = store
                .list_directory("mix/", token.as_deref())
                .await
                .unwrap();
            pages += 1;
            if pages == 1 {
                assert_eq!(p.entries.len(), 1000);
                assert_eq!(
                    s3.requests()
                        .iter()
                        .filter(|r| r.contains("list-type=2"))
                        .count(),
                    lists_before + 1
                );
            }
            all.extend(p.entries.into_iter().map(|e| e.path));
            token = p.next_token;
            if token.is_none() {
                break;
            }
        }
        assert_eq!(pages, 3);
        assert_eq!(all.len(), 2500);
        assert!(all.windows(2).all(|w| w[0] < w[1]));

        let memory = OpenDalUfs::memory().unwrap();
        for i in 0..1500 {
            if i % 40 == 10 {
                memory
                    .operator
                    .write(&format!("m/item-{i:04}"), b"f".as_slice())
                    .await
                    .unwrap();
            } else {
                memory
                    .operator
                    .write(&format!("m/item-{i:04}/leaf"), b"d".as_slice())
                    .await
                    .unwrap();
            }
        }
        let mut mem_all = Vec::new();
        let mut mem_token = None;
        loop {
            let p = memory
                .list_directory("m/", mem_token.as_deref())
                .await
                .unwrap();
            mem_all.extend(p.entries.into_iter().map(|e| e.path));
            mem_token = p.next_token;
            if mem_token.is_none() {
                break;
            }
        }
        assert_eq!(mem_all.len(), 1500);
        assert!(mem_all.windows(2).all(|w| w[0] < w[1]));
    }
}
