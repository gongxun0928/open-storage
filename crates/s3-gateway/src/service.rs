//! The S3 API over a `CacheFileSystem`: a bucket is a mount, and a key is the
//! path below the mount's directory.

use std::{
    fmt::Write as _,
    pin::Pin,
    sync::{Mutex, PoisonError},
    task::{Context, Poll, ready},
    time::{Duration, SystemTime},
};

use async_trait::async_trait;
use bytes::Bytes;
use futures::{Stream, StreamExt, future::join_all};
use http::{HeaderMap, HeaderValue, header};
use open_client::{BlockStream, CacheFileSystem, InodeAttr, InodeKind, OpenFile};
use open_common::{Error, ROOT_INODE_ID};
use s3s::{
    S3, S3Error, S3ErrorCode, S3Request, S3Response, S3Result, StdError,
    dto::{
        Bucket, CommonPrefix, ETag, ETagCondition, GetObjectInput, GetObjectOutput,
        HeadBucketInput, HeadBucketOutput, HeadObjectInput, HeadObjectOutput, ListBucketsInput,
        ListBucketsOutput, ListObjectsV2Input, ListObjectsV2Output, Object, ObjectStorageClass,
        Range, StorageClass, StreamingBlob, Timestamp,
    },
    s3_error,
    stream::{ByteStream, RemainingLength},
};

use crate::listing::{Bound, Listing};

/// The most items one page of a listing holds, which is also what a listing
/// asks for by default.
const MAX_KEYS: usize = 1000;

/// What every object is, as far as this cache knows: one stream of bytes.
const OCTET_STREAM: &str = "application/octet-stream";

/// The cluster as an S3 service.
pub(crate) struct Gateway {
    pub fs: CacheFileSystem,
}

impl Gateway {
    /// The bucket `name`: the directory of that name below the root.
    async fn bucket(&self, name: &str) -> S3Result<InodeAttr> {
        match self.fs.lookup(ROOT_INODE_ID, name).await {
            Ok(attr) if attr.kind == InodeKind::Directory => Ok(attr),
            Ok(_) | Err(Error::NotFound(_)) => Err(s3_error!(NoSuchBucket)),
            Err(error) => Err(internal(error)),
        }
    }

    /// The object at `key` below the bucket directory `bucket`.
    ///
    /// A key names one entry after the other. An empty name names nothing,
    /// and a file has nothing below it, so a key that runs into either is the
    /// key of no object.
    async fn object(&self, bucket: &str, key: &str) -> S3Result<OpenFile> {
        if bucket.contains('/') || bucket.is_empty() {
            return Err(s3_error!(NoSuchBucket));
        }
        if key.split('/').any(str::is_empty) {
            self.bucket(bucket).await?;
            return Err(s3_error!(NoSuchKey));
        }
        let attr = match self.fs.stat(&format!("{bucket}/{key}")).await {
            Ok(attr) => attr,
            Err(Error::NotFound(_)) => {
                self.bucket(bucket).await?;
                return Err(s3_error!(NoSuchKey));
            }
            Err(Error::InvalidArgument(message)) if message.ends_with(" is not a directory") => {
                return Err(s3_error!(NoSuchKey));
            }
            Err(e) => return Err(internal(e)),
        };
        if attr.kind != InodeKind::File {
            return Err(s3_error!(NoSuchKey));
        }
        self.fs.open_attr(attr).map_err(internal)
    }
}

#[async_trait]
impl S3 for Gateway {
    /// Every mount is a bucket.
    async fn list_buckets(
        &self,
        _req: S3Request<ListBucketsInput>,
    ) -> S3Result<S3Response<ListBucketsOutput>> {
        let mounts = self.fs.list_mounts().await.map_err(internal)?;
        // A mount has no time of its own. The date a listing shows for a
        // bucket is when its directory changed last; that is what `aws s3 ls`
        // prints, and it fails on a bucket without one.
        let paths: Vec<String> = mounts
            .iter()
            .map(|mount| format!("/{}", mount.name))
            .collect();
        let dirs = join_all(paths.iter().map(|path| self.fs.stat(path))).await;
        let buckets = mounts
            .into_iter()
            .zip(dirs)
            .map(|(mount, dir)| Bucket {
                name: Some(mount.name),
                creation_date: Some(
                    dir.ok()
                        .and_then(|dir| last_modified(dir.mtime_ms))
                        .unwrap_or_default(),
                ),
                ..Default::default()
            })
            .collect();
        Ok(S3Response::new(ListBucketsOutput {
            buckets: Some(buckets),
            ..Default::default()
        }))
    }

    /// Whether the bucket is there: what clients ask before they use it.
    async fn head_bucket(
        &self,
        req: S3Request<HeadBucketInput>,
    ) -> S3Result<S3Response<HeadBucketOutput>> {
        self.bucket(&req.input.bucket).await?;
        Ok(S3Response::new(HeadBucketOutput::default()))
    }

    /// One page of the keys below a prefix, in key order; a delimiter rolls
    /// the keys it is found in up into common prefixes.
    async fn list_objects_v2(
        &self,
        req: S3Request<ListObjectsV2Input>,
    ) -> S3Result<S3Response<ListObjectsV2Output>> {
        let ListObjectsV2Input {
            bucket,
            continuation_token,
            delimiter,
            encoding_type,
            max_keys,
            prefix,
            start_after,
            ..
        } = req.input;
        // A continuation token says where an earlier page of this listing
        // stopped. Without one, `start-after` is any key to leave out, with
        // everything before it.
        let bound = match continuation_token
            .as_deref()
            .filter(|token| !token.is_empty())
        {
            Some(token) => Some(bound_of(token)?),
            None => start_after
                .as_deref()
                .filter(|key| !key.is_empty())
                .map(|key| Bound::After(key.to_owned())),
        };
        let max_keys = match max_keys {
            None => MAX_KEYS,
            Some(asked) if asked >= 0 => (asked as usize).min(MAX_KEYS),
            Some(_) => {
                return Err(s3_error!(
                    InvalidArgument,
                    "max-keys must be a non-negative integer"
                ));
            }
        };
        let listing = Listing {
            prefix: prefix.as_deref().unwrap_or(""),
            delimiter: delimiter.as_deref().unwrap_or(""),
            max_keys,
        };
        let bucket_dir = self.bucket(&bucket).await?;
        let page = listing
            .page(&self.fs, bucket_dir, bound)
            .await
            .map_err(internal)?;

        // Under `encoding-type=url` the keys come back encoded, as the
        // client asked, and the answer says so.
        let url = encoding_type
            .as_ref()
            .is_some_and(|kind| kind.as_str() == "url");
        let encode = |text: &str| {
            if url {
                url_encode(text)
            } else {
                text.to_owned()
            }
        };
        let contents: Vec<_> = page
            .objects
            .into_iter()
            .map(|(key, attr)| Object {
                key: Some(encode(&key)),
                last_modified: last_modified(attr.mtime_ms),
                e_tag: Some(ETag::Strong(attr.etag)),
                size: Some(attr.size as i64),
                storage_class: Some(ObjectStorageClass::from_static(
                    ObjectStorageClass::STANDARD,
                )),
                ..Default::default()
            })
            .collect();
        let common_prefixes: Vec<_> = page
            .prefixes
            .iter()
            .map(|prefix| CommonPrefix {
                prefix: Some(encode(prefix)),
            })
            .collect();
        Ok(S3Response::new(ListObjectsV2Output {
            name: Some(bucket),
            prefix: Some(encode(prefix.as_deref().unwrap_or(""))),
            delimiter: delimiter.as_deref().map(encode),
            max_keys: Some(max_keys as i32),
            key_count: Some((contents.len() + common_prefixes.len()) as i32),
            continuation_token,
            next_continuation_token: page.next.as_ref().map(token),
            is_truncated: Some(page.next.is_some()),
            contents: (!contents.is_empty()).then_some(contents),
            common_prefixes: (!common_prefixes.is_empty()).then_some(common_prefixes),
            encoding_type: encoding_type.filter(|_| url),
            start_after: start_after.as_deref().map(encode),
            ..Default::default()
        }))
    }

    /// What an object is, without its bytes.
    async fn head_object(
        &self,
        req: S3Request<HeadObjectInput>,
    ) -> S3Result<S3Response<HeadObjectOutput>> {
        let HeadObjectInput {
            bucket,
            key,
            if_match,
            if_none_match,
            ..
        } = req.input;
        let file = self.object(&bucket, &key).await?;
        let attr = file.attr();
        check_conditions(if_match, if_none_match, &attr.etag)?;
        let output = HeadObjectOutput {
            accept_ranges: Some("bytes".into()),
            content_length: Some(attr.size as i64),
            content_type: Some(OCTET_STREAM.into()),
            e_tag: Some(ETag::Strong(attr.etag.clone())),
            last_modified: last_modified(attr.mtime_ms),
            storage_class: Some(StorageClass::from_static(StorageClass::STANDARD)),
            ..Default::default()
        };
        Ok(S3Response::new(output))
    }

    /// An object's bytes, from the start or from where a range says.
    ///
    /// The answer describes one version of the object: its `ETag` and its
    /// length are those of the version its bytes belong to. The first piece
    /// is read before the answer starts, which settles that version. Should
    /// the object move on after that, the answer ends there, short of its
    /// `Content-Length`: it never goes on with bytes of another version.
    async fn get_object(
        &self,
        req: S3Request<GetObjectInput>,
    ) -> S3Result<S3Response<GetObjectOutput>> {
        let GetObjectInput {
            bucket,
            key,
            if_match,
            if_none_match,
            range,
            ..
        } = req.input;
        let mut file = self.object(&bucket, &key).await?;
        let mut refreshed = false;
        let (offset, len, first, rest) = loop {
            let attr = file.attr();
            check_conditions(if_match.clone(), if_none_match.clone(), &attr.etag)?;
            let (offset, len) = match &range {
                None => (0, attr.size),
                Some(range) => byte_range(range, attr.size)?,
            };
            let len = len.min(attr.size - offset);
            let mut rest = file.settled_stream(offset, len);
            match rest.next().await.transpose() {
                Err(Error::StaleVersion(_)) if !refreshed => {
                    let version = self
                        .fs
                        .refresh(attr.inode_id, attr.file_version)
                        .await
                        .map_err(internal)?;
                    file = self.fs.open_attr(version).map_err(internal)?;
                    refreshed = true;
                }
                result => break (offset, len, result.map_err(internal)?, rest),
            }
        };
        let version = file.attr();
        let body = BodyStream {
            object: format!("s3://{bucket}/{key}"),
            first,
            rest: Mutex::new(rest),
            remaining: len,
        };
        Ok(S3Response::new(GetObjectOutput {
            body: Some(StreamingBlob::new(body)),
            accept_ranges: Some("bytes".into()),
            content_length: Some(len as i64),
            content_range: range.map(|_| content_range(offset, len, version.size)),
            content_type: Some(OCTET_STREAM.into()),
            e_tag: Some(ETag::Strong(version.etag.clone())),
            last_modified: last_modified(version.mtime_ms),
            storage_class: Some(StorageClass::from_static(StorageClass::STANDARD)),
            ..Default::default()
        }))
    }
}

/// The body of a `GetObject` answer: the pieces of an `OpenFile` stream, behind
/// the lock `s3s` needs to share them, with a count of the bytes still to
/// come. The count is what hyper frames the answer by: it has to be right
/// from the first piece on, or the answer is cut to what it says.
struct BodyStream {
    /// The object, for the log line when its stream is cut short.
    object: String,
    /// The piece the answer was started with.
    first: Option<Bytes>,
    rest: Mutex<BlockStream>,
    /// Bytes the body still yields: all of them at first, the first piece
    /// included, and fewer as they go out.
    remaining: u64,
}

impl Stream for BodyStream {
    type Item = Result<Bytes, StdError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if let Some(first) = this.first.take() {
            this.remaining -= first.len() as u64;
            return Poll::Ready(Some(Ok(first)));
        }
        let mut rest = this.rest.lock().unwrap_or_else(PoisonError::into_inner);
        match ready!(rest.as_mut().poll_next(cx)) {
            Some(Ok(piece)) => {
                this.remaining -= piece.len() as u64;
                Poll::Ready(Some(Ok(piece)))
            }
            // The client keeps what went out, and sees the connection close
            // short of `Content-Length`: past the headers that is the only
            // way to say so.
            Some(Err(error)) => {
                tracing::warn!(
                    object = %this.object,
                    %error,
                    remaining = this.remaining,
                    "an object was cut short while it was being sent"
                );
                Poll::Ready(Some(Err(error.into())))
            }
            None => Poll::Ready(None),
        }
    }
}

impl ByteStream for BodyStream {
    fn remaining_length(&self) -> RemainingLength {
        RemainingLength::new_exact(usize::try_from(self.remaining).unwrap_or(usize::MAX))
    }
}

/// A failure of the cluster behind the gateway, as the client gets to see it.
fn internal(error: Error) -> S3Error {
    tracing::warn!(%error, "the cluster did not answer a request");
    match error {
        // The mount is gone, so the bucket is.
        Error::InvalidMount(_) => s3_error!(NoSuchBucket),
        // The object moved on again while it was being opened. Asking once
        // more gets the newest version.
        Error::StaleVersion(_) => s3_error!(
            error,
            InternalError,
            "The object changed while it was being opened; ask for it again"
        ),
        error => s3_error!(error, InternalError),
    }
}

/// Checks `If-Match` and `If-None-Match` against the ETag of an object.
fn check_conditions(
    if_match: Option<ETagCondition>,
    if_none_match: Option<ETagCondition>,
    etag: &str,
) -> S3Result<()> {
    // `If-Match` compares strongly, as RFC 9110 has it: a weak ETag never matches.
    if if_match.is_some_and(|condition| {
        !condition.is_any()
            && condition
                .as_etag()
                .is_none_or(|wanted| wanted.as_strong() != Some(etag))
    }) {
        return Err(s3_error!(PreconditionFailed));
    }
    if if_none_match.is_some_and(|condition| {
        condition.is_any()
            || condition
                .as_etag()
                .is_none_or(|wanted| wanted.value() == etag)
    }) {
        // The one thing a `304` says about the object is which version it is.
        let mut headers = HeaderMap::new();
        if let Ok(value) = ETag::Strong(etag.to_owned()).to_http_header() {
            headers.insert(header::ETAG, value);
        }
        let mut error = S3Error::new(S3ErrorCode::NotModified);
        error.set_headers(headers);
        return Err(error);
    }
    Ok(())
}

/// What a `Range` header asks of an object of `size` bytes, as it was
/// opened: where the bytes start, and how many there are at most. The end is
/// the object's, whichever version ends up answering.
fn byte_range(range: &Range, size: u64) -> S3Result<(u64, u64)> {
    match *range {
        Range::Int { first, last: None } if first < size => Ok((first, u64::MAX)),
        Range::Int {
            first,
            last: Some(last),
        } if first < size && first <= last => Ok((first, last.min(size - 1) - first + 1)),
        Range::Suffix { length } if length > 0 && size > 0 => {
            let len = length.min(size);
            Ok((size - len, len))
        }
        // A range that starts past the object, or a suffix there is none of.
        _ => Err(invalid_range(size)),
    }
}

/// S3's answer to a range that is not in the object: the error, and what
/// there is of the object.
fn invalid_range(size: u64) -> S3Error {
    let mut error = s3_error!(InvalidRange, "The requested range is not satisfiable");
    let mut headers = HeaderMap::new();
    if let Ok(value) = HeaderValue::from_str(&format!("bytes */{size}")) {
        headers.insert(header::CONTENT_RANGE, value);
    }
    error.set_headers(headers);
    error
}

/// The `Content-Range` of an answer with `len` bytes from `offset` of an
/// object of `size` bytes.
fn content_range(offset: u64, len: u64, size: u64) -> String {
    format!("bytes {offset}-{}/{size}", offset + len - 1)
}

/// A time of the MetaStore, in milliseconds since the epoch, as S3 reports
/// times.
fn last_modified(mtime_ms: Option<i64>) -> Option<Timestamp> {
    let ms = mtime_ms?;
    let time = if ms >= 0 {
        SystemTime::UNIX_EPOCH.checked_add(Duration::from_millis(ms as u64))
    } else {
        SystemTime::UNIX_EPOCH.checked_sub(Duration::from_millis(ms.unsigned_abs()))
    };
    Some(Timestamp::from(time.unwrap_or(SystemTime::UNIX_EPOCH)))
}

/// How a continuation token spells the place a page stopped at: a `k` before
/// the key of an object, a `p` before a common prefix.
fn token(bound: &Bound) -> String {
    match bound {
        Bound::After(key) => format!("k{key}"),
        Bound::Prefix(prefix) => format!("p{prefix}"),
    }
}

/// The place a continuation token of this gateway spells.
fn bound_of(token: &str) -> S3Result<Bound> {
    match token.split_at(1) {
        ("k", key) => Ok(Bound::After(key.to_owned())),
        ("p", prefix) => Ok(Bound::Prefix(prefix.to_owned())),
        _ => Err(s3_error!(
            InvalidArgument,
            "The continuation token was not handed out by this gateway"
        )),
    }
}

/// The encoding S3 answers in under `encoding-type=url`: every byte but the
/// unreserved ones of RFC 3986 as `%XX`.
fn url_encode(text: &str) -> String {
    let mut encoded = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(byte as char);
        } else {
            let _ = write!(encoded, "%{byte:02X}");
        }
    }
    encoded
}
