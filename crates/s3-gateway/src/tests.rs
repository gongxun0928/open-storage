//! The gateway over HTTP, against the in-memory cluster of `open-client`.

use std::net::SocketAddr;

use open_client::mock::{Cluster, FrameStatus, MockMetaStore, MockWorker};
use open_common::{ClientConfig, InodeId, MountId, ROOT_INODE_ID};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

use crate::{S3GatewayConfig, S3GatewayHandle, start};
/// The mount every file of these trees belongs to.
const MOUNT: MountId = 7;

/// `len` bytes that differ from their neighbours: byte `i` is
/// `(seed + 7 i) mod 251`. Two seeds never agree on a byte, so every byte
/// names its version.
fn pattern(seed: u8, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| ((u16::from(seed) + (i * 7) as u16) % 251) as u8)
        .collect()
}

/// `(file_version, block_idx)` of every request `worker` got, in order.
fn asked(worker: &MockWorker) -> Vec<(u64, u32)> {
    worker
        .requests()
        .iter()
        .map(|request| (request.block.file_version, request.block.block_idx))
        .collect()
}

/// `(block_idx, offset_in_block, length)` of the requests `worker` got since
/// it had `seen` of them.
fn since(worker: &MockWorker, seen: usize) -> Vec<(u32, u32, u32)> {
    worker.requests()[seen..]
        .iter()
        .map(|request| {
            (
                request.block.block_idx,
                request.offset_in_block,
                request.length,
            )
        })
        .collect()
}

/// What the gateway shows an ETag as: in double quotes.
fn quoted(etag: &str) -> String {
    format!("\"{etag}\"")
}

/// `strs`, each as an owned string: to compare a listing with.
fn strs(items: &[&str]) -> Vec<String> {
    items.iter().map(|item| (*item).to_owned()).collect()
}

/// What the gateway answered.
#[derive(Debug)]
struct Answer {
    status: u16,
    /// Header names in lower case.
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    /// How many bytes of body the answer announced, when it said.
    announced: Option<usize>,
    /// Whether the body is whole: as long as it was announced to be.
    whole: bool,
}

impl Answer {
    /// A header's value.
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(seen, _)| seen == name)
            .map(|(_, value)| value.as_str())
    }

    /// The body as text.
    fn text(&self) -> String {
        String::from_utf8(self.body.clone()).expect("a text body")
    }

    /// Splits a raw answer up. `head_only` is for a `HEAD`, which tells of a
    /// body it does not send.
    fn parse(raw: &[u8], head_only: bool) -> Self {
        let end = raw
            .windows(b"\r\n\r\n".len())
            .position(|window| window == b"\r\n\r\n")
            .expect("a header block");
        let head = std::str::from_utf8(&raw[..end]).expect("header text");
        let mut lines = head.split("\r\n");
        let status: u16 = lines
            .next()
            .expect("a status line")
            .split(' ')
            .nth(1)
            .expect("a status code")
            .parse()
            .expect("a number for the status");
        let headers: Vec<(String, String)> = lines
            .filter_map(|line| line.split_once(':'))
            .map(|(name, value)| (name.to_ascii_lowercase(), value.trim().to_owned()))
            .collect();
        let chunked = headers.iter().any(|(name, _)| name == "transfer-encoding");
        let (mut body, mut whole) = if chunked {
            unchunk(&raw[end + 4..])
        } else {
            (raw[end + 4..].to_vec(), true)
        };
        let announced = headers
            .iter()
            .find(|(name, _)| name == "content-length")
            .and_then(|(_, value)| value.parse::<usize>().ok());
        // Such an answer tells of a body it does not send: its length is no
        // measure of what came.
        let bodyless = head_only || matches!(status, 204 | 304);
        if bodyless {
            body.clear();
        } else if let Some(announced) = announced {
            whole &= body.len() >= announced;
        }
        Self {
            status,
            headers,
            body,
            announced,
            whole,
        }
    }
}

/// The bytes of a chunked body, and whether its last chunk came in.
fn unchunk(mut rest: &[u8]) -> (Vec<u8>, bool) {
    let mut body = Vec::new();
    loop {
        let Some(end) = rest.windows(2).position(|window| window == b"\r\n") else {
            return (body, false);
        };
        let line = std::str::from_utf8(&rest[..end]).expect("chunk size text");
        let Ok(size) = usize::from_str_radix(line.split(';').next().unwrap_or("").trim(), 16)
        else {
            return (body, false);
        };
        rest = &rest[end + 2..];
        if size == 0 {
            return (body, true);
        }
        let got = size.min(rest.len());
        body.extend_from_slice(&rest[..got]);
        if got < size {
            return (body, false);
        }
        rest = &rest[size..];
        // Past the end of line after the chunk: it is missing when the answer was cut.
        if rest.len() < 2 {
            return (body, false);
        }
        rest = &rest[2..];
    }
}

/// Sends one request as raw HTTP and reads the answer to the end of the
/// connection. Nothing is answered on the client's behalf, so a body that is
/// cut short is seen as one.
async fn request(addr: SocketAddr, method: &str, target: &str, headers: &[(&str, &str)]) -> Answer {
    const CRLF: &str = "\r\n";
    let mut stream = TcpStream::connect(addr).await.expect("the gateway listens");
    let mut text =
        format!("{method} {target} HTTP/1.1{CRLF}host: {addr}{CRLF}connection: close{CRLF}");
    for (name, value) in headers {
        text.push_str(&format!("{name}: {value}{CRLF}"));
    }
    text.push_str(CRLF);
    stream
        .write_all(text.as_bytes())
        .await
        .expect("the request goes out");
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .await
        .expect("the answer comes in");
    assert!(
        !raw.is_empty(),
        "the gateway closed the connection without answering {method} {target}"
    );
    Answer::parse(&raw, method == "HEAD")
}

/// A `GET`, read to the end.
async fn get(addr: SocketAddr, target: &str, headers: &[(&str, &str)]) -> Answer {
    request(addr, "GET", target, headers).await
}

/// The text of every `<name>...</name>` element of `xml`, with its XML
/// entities undone.
fn elements(xml: &str, name: &str) -> Vec<String> {
    let open = format!("<{name}>");
    let close = format!("</{name}>");
    xml.match_indices(open.as_str())
        .map(|(at, found)| {
            let from = at + found.len();
            let to = xml[from..]
                .find(close.as_str())
                .map_or(xml.len(), |at| from + at);
            xml[from..to]
                .replace("&lt;", "<")
                .replace("&gt;", ">")
                .replace("&quot;", "\"")
                .replace("&apos;", "'")
                .replace("&amp;", "&")
        })
        .collect()
}

/// The inside of every `<block>...</block>` element of `xml`.
fn blocks(xml: &str, block: &str) -> Vec<String> {
    let open = format!("<{block}>");
    let close = format!("</{block}>");
    xml.match_indices(open.as_str())
        .filter_map(|(at, found)| {
            let from = at + found.len();
            xml[from..]
                .find(close.as_str())
                .map(|to| xml[from..from + to].to_owned())
        })
        .collect()
}

/// What a `ListObjectsV2` answer says it listed.
#[derive(Debug, PartialEq, Eq)]
struct Listed {
    keys: Vec<String>,
    prefixes: Vec<String>,
    count: String,
    truncated: bool,
    /// The token to go on with, there being more to list.
    next: Option<String>,
    /// The token the request gave, as the answer echoes it.
    given: Vec<String>,
}

fn listed(answer: &Answer) -> Listed {
    let text = answer.text();
    Listed {
        keys: elements(&text, "Key"),
        prefixes: blocks(&text, "CommonPrefixes")
            .iter()
            .flat_map(|block| elements(block, "Prefix"))
            .collect(),
        count: elements(&text, "KeyCount").swap_remove(0),
        truncated: elements(&text, "IsTruncated").swap_remove(0) == "true",
        next: elements(&text, "NextContinuationToken").into_iter().next(),
        given: elements(&text, "ContinuationToken"),
    }
}

/// The `ListObjectsV2` answer for the query made of `pairs`, each value as
/// it goes into a query string.
async fn listing(addr: SocketAddr, pairs: &[(&str, &str)]) -> Listed {
    let mut query = String::from("list-type=2");
    for (name, value) in pairs {
        query.push_str(&format!("&{name}={value}"));
    }
    let answer = get(addr, &format!("/ds?{query}"), &[]).await;
    assert_eq!(answer.status, 200, "{}", answer.text());
    listed(&answer)
}

/// A cluster with an S3 gateway in front of it: a mock cluster, a mount
/// called `ds` below the root, and the gateway serving it.
struct Fronted {
    cluster: Cluster,
    gateway: S3GatewayHandle,
    /// The mount's directory, where the trees hang.
    ds: InodeId,
}

impl Fronted {
    async fn start() -> Self {
        let cluster = Cluster::start(1, vec![MockWorker::new()], 16).await;
        cluster.master.mount("ds");
        let ds = cluster.meta[0].dir(ROOT_INODE_ID, "ds");
        let gateway = start(S3GatewayConfig {
            listen_addr: "127.0.0.1:0".parse().expect("a local address"),
            client: ClientConfig {
                master_addr: cluster.config.master_addr.clone(),
                rpc_timeout_ms: 1_000,
                read_timeout_ms: 1_000,
            },
        })
        .await
        .expect("the gateway starts");
        Self {
            cluster,
            gateway,
            ds,
        }
    }

    fn addr(&self) -> SocketAddr {
        self.gateway.addr()
    }
}

/// Puts a file below `parent` that the worker serves with `content`.
fn file(
    store: &MockMetaStore,
    worker: &MockWorker,
    parent: InodeId,
    name: &str,
    content: &[u8],
) -> InodeId {
    let inode = store.file(parent, name, MOUNT, "", content.len() as u64, 8);
    worker.hold(inode, 1, content);
    inode
}

/// The tree the listing tests read. In key order, with the size of each object:
///
/// ```text
/// README(5)  a-b(4)  a.b(3)  a/x(2)  a/z/y(1)  ab(6)  b/1(7)
/// ```
///
/// Its names sort close to one another, which is where key order and name
/// order part ways: `a-b` and `a.b` come before everything below `a/`, and
/// `ab` after it. Returns the inode of `README`.
fn tree(store: &MockMetaStore, ds: InodeId) -> InodeId {
    let a = store.dir(ds, "a");
    let z = store.dir(a, "z");
    let b = store.dir(ds, "b");
    store.file(z, "y", MOUNT, "", 1, 8);
    store.file(b, "1", MOUNT, "", 7, 8);
    store.file(a, "x", MOUNT, "", 2, 8);
    store.file(ds, "ab", MOUNT, "", 6, 8);
    store.file(ds, "a.b", MOUNT, "", 3, 8);
    store.file(ds, "a-b", MOUNT, "", 4, 8);
    store.file(ds, "README", MOUNT, "", 5, 8)
}

// ---------------------------------------------------------------------------
// Buckets
// ---------------------------------------------------------------------------

#[tokio::test]
async fn every_mount_is_a_bucket() {
    let fronted = Fronted::start().await;
    fronted.cluster.master.mount("My_Data");
    fronted.cluster.meta[0].dir(ROOT_INODE_ID, "My_Data");
    // A mount nothing was imported into has no directory yet.
    fronted.cluster.master.mount("never");

    let answer = get(fronted.addr(), "/", &[]).await;
    assert_eq!((answer.status, answer.whole), (200, true));
    assert_eq!(answer.header("content-type"), Some("application/xml"));
    let text = answer.text();
    // In the order of the Master's registry, by id.
    assert_eq!(elements(&text, "Name"), ["ds", "My_Data", "never"]);
    // A mount has no time of its own: the date is its directory's, when that
    // changed last. Without a directory there is none, and the epoch stands in.
    assert_eq!(
        elements(&text, "CreationDate"),
        [
            "2023-11-14T22:13:20.000Z",
            "2023-11-14T22:13:20.000Z",
            "1970-01-01T00:00:00.000Z",
        ]
    );
    assert_eq!(text.matches("<Bucket>").count(), 3);
}

#[tokio::test]
async fn a_bucket_that_is_no_mount_or_was_never_imported_is_not_found() {
    let fronted = Fronted::start().await;
    fronted.cluster.master.mount("empty");
    let addr = fronted.addr();

    assert_eq!(request(addr, "HEAD", "/ds", &[]).await.status, 200);
    // A mount nothing was imported into has no directory, and a name that
    // never was a mount has none either.
    for bucket in ["empty", "nope"] {
        let target = format!("/{bucket}");
        assert_eq!(
            request(addr, "HEAD", &target, &[]).await.status,
            404,
            "{bucket}"
        );
        let answer = get(addr, &format!("{target}?list-type=2"), &[]).await;
        assert_eq!(
            (answer.status, elements(&answer.text(), "Code")),
            (404, strs(&["NoSuchBucket"])),
            "{bucket}"
        );
        let object = format!("{target}/key");
        assert_eq!(request(addr, "HEAD", &object, &[]).await.status, 404);
        let answer = get(addr, &object, &[]).await;
        assert_eq!(elements(&answer.text(), "Code"), ["NoSuchBucket"]);
    }

    // Mount names are not held to the rules AWS has for bucket names.
    fronted.cluster.master.mount("My_Data");
    fronted.cluster.meta[0].dir(ROOT_INODE_ID, "My_Data");
    assert_eq!(request(addr, "HEAD", "/My_Data", &[]).await.status, 200);
    assert_eq!(get(addr, "/My_Data?list-type=2", &[]).await.status, 200);
}

// ---------------------------------------------------------------------------
// Listings
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_listing_walks_the_tree_in_key_order() {
    let fronted = Fronted::start().await;
    let readme = tree(&fronted.cluster.meta[0], fronted.ds);
    let addr = fronted.addr();

    // Everything below the bucket.
    let answer = get(addr, "/ds?list-type=2", &[]).await;
    let page = listed(&answer);
    assert_eq!(page.count, "7");
    assert!(!page.truncated);
    assert_eq!((page.next, page.given), (None, Vec::<String>::new()));
    assert_eq!(
        page.keys,
        strs(&["README", "a-b", "a.b", "a/x", "a/z/y", "ab", "b/1"])
    );
    let text = answer.text();
    // Each object with what the MetaStore knows about it.
    assert_eq!(
        elements(&text, "Size"),
        strs(&["5", "4", "3", "2", "1", "6", "7"])
    );
    let etags = elements(&text, "ETag");
    assert_eq!(etags[0], quoted(&format!("etag-{readme}-1")));
    assert!(
        etags
            .iter()
            .all(|etag| etag.starts_with('"') && etag.ends_with('"'))
    );
    assert_eq!(
        elements(&text, "LastModified"),
        strs(&["2023-11-14T22:13:20.000Z"; 7])
    );
    assert_eq!(elements(&text, "Name"), ["ds"]);
    assert_eq!(elements(&text, "MaxKeys"), ["1000"]);
    // The directories on the way are no objects.
    assert_eq!(elements(&text, "StorageClass"), strs(&["STANDARD"; 7]));
    assert_eq!(elements(&text, "Prefix"), [""]);

    // One page of entries per directory on the way: the MetaStore allows
    // three entries per page here, and the bucket's five take two.
    let reads = fronted.cluster.meta[0]
        .calls()
        .iter()
        .filter(|call| call.starts_with("read_dir"))
        .count();
    assert_eq!(reads, 2 + 1 + 1 + 1);

    // A delimiter rolls everything below a directory up into one prefix.
    let page = listing(addr, &[("delimiter", "%2F")]).await;
    assert_eq!(page.keys, strs(&["README", "a-b", "a.b", "ab"]));
    assert_eq!(page.prefixes, strs(&["a/", "b/"]));
    assert_eq!(page.count, "6");
    assert!(!page.truncated);
    let text = get(addr, "/ds?list-type=2&delimiter=%2F", &[]).await.text();
    assert_eq!(elements(&text, "Delimiter"), ["/"]);

    // Any delimiter, wherever it is first found below the prefix.
    let page = listing(addr, &[("delimiter", "-")]).await;
    assert_eq!(
        page.keys,
        strs(&["README", "a.b", "a/x", "a/z/y", "ab", "b/1"])
    );
    assert_eq!(page.prefixes, strs(&["a-"]));
    let page = listing(addr, &[("delimiter", "a")]).await;
    assert_eq!(page.keys, strs(&["README", "b/1"]));
    assert_eq!(page.prefixes, strs(&["a"]));
    let page = listing(addr, &[("delimiter", "b%2F")]).await;
    assert_eq!(
        page.keys,
        strs(&["README", "a-b", "a.b", "a/x", "a/z/y", "ab"])
    );
    assert_eq!(page.prefixes, strs(&["b/"]));
}

#[tokio::test]
async fn a_prefix_selects_part_of_the_bucket() {
    let fronted = Fronted::start().await;
    tree(&fronted.cluster.meta[0], fronted.ds);
    let addr = fronted.addr();

    for (prefix, delimiter, keys, prefixes) in [
        // A prefix may end in the middle of a name, or be the key of an object.
        ("a", "", vec!["a-b", "a.b", "a/x", "a/z/y", "ab"], vec![]),
        ("a", "%2F", vec!["a-b", "a.b", "ab"], vec!["a/"]),
        ("a%2F", "", vec!["a/x", "a/z/y"], vec![]),
        ("a%2F", "%2F", vec!["a/x"], vec!["a/z/"]),
        ("a%2F", "-", vec!["a/x", "a/z/y"], vec![]),
        ("a-b", "", vec!["a-b"], vec![]),
        ("a-", "", vec!["a-b"], vec![]),
        ("a.b", "", vec!["a.b"], vec![]),
        ("a%2Fx", "", vec!["a/x"], vec![]),
        ("a%2Fx", "%2F", vec!["a/x"], vec![]),
        ("a%2Fz", "", vec!["a/z/y"], vec![]),
        ("a%2Fz", "%2F", vec![], vec!["a/z/"]),
        ("a%2Fz%2Fy", "", vec!["a/z/y"], vec![]),
        ("b%2F1", "%2F", vec!["b/1"], vec![]),
    ] {
        let page = listing(addr, &[("prefix", prefix), ("delimiter", delimiter)]).await;
        assert_eq!(
            (page.keys, page.prefixes, page.count.as_str()),
            (
                strs(&keys),
                strs(&prefixes),
                (keys.len() + prefixes.len()).to_string().as_str()
            ),
            "prefix {prefix:?} delimiter {delimiter:?}"
        );
        let text = get(addr, &format!("/ds?list-type=2&prefix={prefix}"), &[])
            .await
            .text();
        assert_eq!(elements(&text, "Prefix"), [prefix.replace("%2F", "/")]);
    }

    // A prefix with an empty name in it names nothing, as one below a file,
    // or one nothing starts with.
    let nothing = Listed {
        keys: Vec::new(),
        prefixes: Vec::new(),
        count: "0".into(),
        truncated: false,
        next: None,
        given: Vec::new(),
    };
    for (prefix, delimiter) in [
        ("a%2Fx%2F", "%2F"),
        ("a%2Fx%2F", ""),
        ("%2Fa", ""),
        ("a%2F%2Fx", ""),
        ("zz", ""),
        ("b%2F1%2F", ""),
        ("READMEx", ""),
    ] {
        assert_eq!(
            listing(addr, &[("prefix", prefix), ("delimiter", delimiter)]).await,
            nothing,
            "prefix {prefix:?}"
        );
    }
}

#[tokio::test]
async fn a_listing_pages_by_max_keys_and_picks_up_at_its_token() {
    let fronted = Fronted::start().await;
    tree(&fronted.cluster.meta[0], fronted.ds);
    let addr = fronted.addr();

    // Two at a time, with the delimiter: an object and a prefix each count.
    let mut token = String::new();
    let mut pages = Vec::new();
    loop {
        // The first page gives no token; each after that gives the one before it.
        let mut query = vec![("delimiter", "%2F"), ("max-keys", "2")];
        if !token.is_empty() {
            query.push(("continuation-token", token.as_str()));
        }
        let page = listing(addr, &query).await;
        assert_eq!(page.count, "2");
        // The answer echoes the token it was given; the first page gives none.
        let echoed = if token.is_empty() {
            Vec::new()
        } else {
            strs(&[token.as_str()])
        };
        assert_eq!(page.given, echoed);
        let more = page.truncated;
        pages.push(page);
        if !more {
            break;
        }
        token = pages
            .last()
            .and_then(|page| page.next.clone())
            .expect("a token to go on with");
        assert!(pages.len() < 5, "the listing does not end");
    }
    assert_eq!(pages.len(), 3);
    assert_eq!(pages[0].keys, strs(&["README", "a-b"]));
    assert_eq!(pages[0].prefixes, strs(&["a/"])[1..]);
    assert_eq!(pages[0].next.as_deref(), Some("ka-b"));
    assert_eq!(pages[1].keys, strs(&["a.b"]));
    assert_eq!(pages[1].prefixes, strs(&["a/"]));
    // The token after a common prefix takes that prefix as listed for good:
    // no later page rolls up into it a second time.
    assert_eq!(pages[1].next.as_deref(), Some("pa/"));
    assert_eq!(pages[2].keys, strs(&["ab"]));
    assert_eq!(pages[2].prefixes, strs(&["b/"]));
    assert!(!pages[2].truncated);
    assert_eq!(pages[2].next, None);

    // `start-after` is any key: everything up to it is left out, as an
    // earlier page of this listing had reported it. It need not be a key.
    let page = listing(addr, &[("delimiter", "%2F"), ("start-after", "a.b")]).await;
    assert_eq!(
        (page.keys, page.prefixes),
        (strs(&["ab"]), strs(&["a/", "b/"]))
    );
    let page = listing(addr, &[("delimiter", "%2F"), ("start-after", "a-b!")]).await;
    assert_eq!(
        (page.keys, page.prefixes),
        (strs(&["a.b", "ab"]), strs(&["a/", "b/"]))
    );
    // A token says where this listing is; `start-after` goes for nothing then.
    let page = listing(
        addr,
        &[
            ("delimiter", "%2F"),
            ("start-after", "zz"),
            ("continuation-token", "ka-b"),
        ],
    )
    .await;
    assert_eq!(
        (page.keys, page.prefixes),
        (strs(&["a.b", "ab"]), strs(&["a/", "b/"]))
    );

    // `max-keys` caps a page. `0` lists nothing, and says that is all.
    let page = listing(addr, &[("max-keys", "0")]).await;
    assert_eq!((page.count.as_str(), page.truncated), ("0", false));
    // More than a page holds is a full page, said to be that size.
    let text = get(addr, "/ds?list-type=2&max-keys=5000", &[]).await.text();
    assert_eq!(elements(&text, "MaxKeys"), ["1000"]);
    assert_eq!(elements(&text, "KeyCount"), ["7"]);
    // A negative count is no count.
    let answer = get(addr, "/ds?list-type=2&max-keys=-1", &[]).await;
    assert_eq!(
        (answer.status, elements(&answer.text(), "Code")),
        (400, strs(&["InvalidArgument"]))
    );
    // A token from somewhere else is no place to continue from.
    let answer = get(addr, "/ds?list-type=2&continuation-token=x", &[]).await;
    assert_eq!(
        (answer.status, elements(&answer.text(), "Code")),
        (400, strs(&["InvalidArgument"]))
    );
}

#[tokio::test]
async fn a_listing_goes_on_where_it_stopped_instead_of_reading_on_from_the_start() {
    let fronted = Fronted::start().await;
    let store = &fronted.cluster.meta[0];
    // A flat bucket of 300 objects, which the MetaStore hands out three
    // entries per page.
    for i in 0..300 {
        store.file(fronted.ds, &format!("part-{i:03}"), MOUNT, "", 1, 8);
    }
    let addr = fronted.addr();

    let mut token = String::new();
    let mut keys = Vec::new();
    let mut calls = 0;
    let mut pages = 0;
    loop {
        let seen = store.calls().len();
        let mut query = vec![("max-keys", "5")];
        if !token.is_empty() {
            query.push(("continuation-token", token.as_str()));
        }
        let page = listing(addr, &query).await;
        calls += store.calls().len() - seen;
        keys.extend(page.keys);
        pages += 1;
        match page.next {
            Some(next) => token = next,
            None => break,
        }
    }
    let all: Vec<String> = (0..300).map(|i| format!("part-{i:03}")).collect();
    assert_eq!(keys, all);
    assert_eq!(pages, 60);
    // A page costs the bucket's lookup, its five objects' lookups, and at
    // most four pages of entries: where it starts is right before the name
    // it goes on from, never the first entry of the bucket. Reading every
    // page from the start would take some three thousand calls.
    assert!(
        calls <= pages * (1 + 5 + 4),
        "{calls} calls for {pages} pages"
    );
}

#[tokio::test]
async fn keys_are_url_encoded_when_the_client_asks_for_them() {
    let fronted = Fronted::start().await;
    let worker = &fronted.cluster.workers[0];
    let store = &fronted.cluster.meta[0];
    file(store, worker, fronted.ds, "with space+&special.txt", b"x");
    let data = store.dir(fronted.ds, "数据");
    file(store, worker, data, "parquet 文件.bin", b"y");
    let addr = fronted.addr();

    // By default the key comes as it is, its XML entities undone by the client.
    let text = get(addr, "/ds?list-type=2", &[]).await.text();
    assert_eq!(
        elements(&text, "Key"),
        ["with space+&special.txt", "数据/parquet 文件.bin"]
    );
    assert!(elements(&text, "EncodingType").is_empty());
    // Under `encoding-type=url` the key, a common prefix, the delimiter and
    // a `start-after` come percent-encoded, and the answer says so.
    let text = get(
        addr,
        "/ds?list-type=2&encoding-type=url&delimiter=%2F&start-after=with%20space",
        &[],
    )
    .await
    .text();
    assert_eq!(elements(&text, "Key"), ["with%20space%2B%26special.txt"]);
    assert_eq!(
        blocks(&text, "CommonPrefixes"),
        ["<Prefix>%E6%95%B0%E6%8D%AE%2F</Prefix>"]
    );
    assert_eq!(elements(&text, "EncodingType"), ["url"]);
    assert_eq!(elements(&text, "Delimiter"), ["%2F"]);
    assert_eq!(elements(&text, "StartAfter"), ["with%20space"]);

    // However it is listed, the object is asked for by its encoded name.
    let answer = get(addr, "/ds/with%20space%2B%26special.txt", &[]).await;
    assert_eq!(
        (answer.status, answer.body[..].to_vec()),
        (200, b"x".to_vec())
    );
    let answer = get(
        addr,
        "/ds/%E6%95%B0%E6%8D%AE/parquet%20%E6%96%87%E4%BB%B6.bin",
        &[],
    )
    .await;
    assert_eq!(
        (answer.status, answer.body[..].to_vec()),
        (200, b"y".to_vec())
    );
}

// ---------------------------------------------------------------------------
// Objects
// ---------------------------------------------------------------------------

#[tokio::test]
async fn an_object_is_described_without_its_bytes() {
    let fronted = Fronted::start().await;
    let worker = &fronted.cluster.workers[0];
    let data = pattern(1, 20);
    let f = file(&fronted.cluster.meta[0], worker, fronted.ds, "f.bin", &data);
    let addr = fronted.addr();
    let etag = quoted(&format!("etag-{f}-1"));

    let answer = request(addr, "HEAD", "/ds/f.bin", &[]).await;
    assert_eq!(answer.status, 200);
    assert!(answer.body.is_empty() && answer.whole);
    assert_eq!(answer.header("content-length"), Some("20"));
    assert_eq!(answer.header("etag"), Some(etag.as_str()));
    assert_eq!(
        answer.header("last-modified"),
        Some("Tue, 14 Nov 2023 22:13:20 GMT")
    );
    assert_eq!(answer.header("accept-ranges"), Some("bytes"));
    assert_eq!(
        answer.header("content-type"),
        Some("application/octet-stream")
    );

    // A `HEAD` tells of the whole object: a range is a `GET`'s, and none is
    // read for this.
    let answer = request(addr, "HEAD", "/ds/f.bin", &[("range", "bytes=3-7")]).await;
    assert_eq!(
        (
            answer.status,
            answer.header("content-length"),
            answer.header("content-range"),
        ),
        (200, Some("20"), None)
    );
    // Not a byte was read for any of that.
    assert!(worker.requests().is_empty());

    // No such object: a name that is not there, a directory, an empty name in
    // the key, or something below a file.
    fronted.cluster.meta[0].dir(fronted.ds, "a");
    for target in [
        "/ds/missing",
        "/ds/missing/x",
        "/ds/a",
        "/ds//f.bin",
        "/ds/f.bin/x",
        "/ds/f.bin/",
    ] {
        assert_eq!(
            request(addr, "HEAD", target, &[]).await.status,
            404,
            "{target}"
        );
    }
    let answer = get(addr, "/ds/missing", &[]).await;
    assert_eq!(
        (answer.status, elements(&answer.text(), "Code")),
        (404, strs(&["NoSuchKey"]))
    );
    let answer = get(addr, "/ds/f.bin/x", &[]).await;
    assert_eq!(elements(&answer.text(), "Code"), ["NoSuchKey"]);
    // A key too long for S3 is said so before it is looked for.
    let long = format!("/ds/{}", "k".repeat(1025));
    assert_eq!(get(addr, &long, &[]).await.status, 400);
    assert!(worker.requests().is_empty());
}

#[tokio::test]
async fn an_object_comes_out_whole_across_its_blocks() {
    let fronted = Fronted::start().await;
    let worker = &fronted.cluster.workers[0];
    let data = pattern(1, 20);
    let f = file(&fronted.cluster.meta[0], worker, fronted.ds, "f.bin", &data);
    let answer = get(fronted.addr(), "/ds/f.bin", &[]).await;

    assert_eq!(answer.status, 200);
    assert_eq!(answer.header("content-length"), Some("20"));
    assert_eq!(answer.header("content-range"), None);
    assert_eq!(
        answer.header("etag"),
        Some(quoted(&format!("etag-{f}-1")).as_str())
    );
    assert_eq!(
        answer.header("last-modified"),
        Some("Tue, 14 Nov 2023 22:13:20 GMT")
    );
    assert_eq!(answer.header("accept-ranges"), Some("bytes"));
    assert_eq!(
        answer.header("content-type"),
        Some("application/octet-stream")
    );
    assert_eq!((&answer.body[..], answer.whole), (&data[..], true));
    // Every block once, in order.
    assert_eq!(asked(worker), [(1, 0), (1, 1), (1, 2)]);
}

#[tokio::test]
async fn a_range_gets_part_of_an_object_and_one_past_its_end_is_refused() {
    let fronted = Fronted::start().await;
    let worker = &fronted.cluster.workers[0];
    let data = pattern(1, 20);
    file(&fronted.cluster.meta[0], worker, fronted.ds, "f.bin", &data);
    let addr = fronted.addr();
    let len = data.len();

    for (range, from, to, reads) in [
        ("bytes=0-3", 0, 4, vec![(0, 0, 4)]),
        ("bytes=3-7", 3, 8, vec![(0, 3, 5)]),
        ("bytes=17-", 17, 20, vec![(2, 1, 3)]),
        ("bytes=-4", 16, 20, vec![(2, 0, 4)]),
        ("bytes=19-19", 19, 20, vec![(2, 3, 1)]),
        // Longer than there is: up to the end.
        ("bytes=5-100", 5, 20, vec![(0, 5, 3), (1, 0, 8), (2, 0, 4)]),
    ] {
        let seen = worker.requests().len();
        let answer = get(addr, "/ds/f.bin", &[("range", range)]).await;
        let content_range = format!("bytes {from}-{}/{len}", to - 1);
        assert_eq!(answer.status, 206, "{range}");
        assert_eq!(
            answer.header("content-range"),
            Some(content_range.as_str()),
            "{range}"
        );
        assert_eq!(
            answer.header("content-length"),
            Some((to - from).to_string().as_str()),
            "{range}"
        );
        assert_eq!(answer.body, data[from..to], "{range}");
        assert!(answer.whole, "{range}");
        // Only what the range needs is read.
        assert_eq!(since(worker, seen), reads, "{range}");
    }

    // Past the end of the object, or nothing at all: refused, with what there
    // is of the object.
    let seen = worker.requests().len();
    for range in ["bytes=20-", "bytes=20-25", "bytes=-0"] {
        let answer = get(addr, "/ds/f.bin", &[("range", range)]).await;
        assert_eq!(answer.status, 416, "{range}");
        assert_eq!(
            answer.header("content-range"),
            Some("bytes */20"),
            "{range}"
        );
        assert_eq!(
            elements(&answer.text(), "Code"),
            strs(&["InvalidRange"]),
            "{range}"
        );
        assert!(answer.whole, "{range}");
    }
    assert!(since(worker, seen).is_empty());
}

#[tokio::test]
async fn an_empty_object_is_an_empty_answer() {
    let fronted = Fronted::start().await;
    let worker = &fronted.cluster.workers[0];
    let e = file(&fronted.cluster.meta[0], worker, fronted.ds, "empty", b"");
    let addr = fronted.addr();

    let answer = get(addr, "/ds/empty", &[]).await;
    assert_eq!(answer.status, 200);
    assert_eq!(answer.header("content-length"), Some("0"));
    assert_eq!(
        answer.header("etag"),
        Some(quoted(&format!("etag-{e}-1")).as_str())
    );
    assert!(answer.body.is_empty() && answer.whole);
    assert_eq!(request(addr, "HEAD", "/ds/empty", &[]).await.status, 200);
    // No range is in an empty object.
    for range in ["bytes=0-0", "bytes=-1"] {
        let answer = get(addr, "/ds/empty", &[("range", range)]).await;
        assert_eq!(
            (answer.status, answer.header("content-range")),
            (416, Some("bytes */0")),
            "{range}"
        );
    }
    // It is listed like any object.
    assert_eq!(listing(addr, &[]).await.keys, ["empty"]);
    assert!(worker.requests().is_empty());
}

#[tokio::test]
async fn a_conditional_get_answers_412_and_304() {
    let fronted = Fronted::start().await;
    let worker = &fronted.cluster.workers[0];
    let f = file(
        &fronted.cluster.meta[0],
        worker,
        fronted.ds,
        "f.bin",
        &pattern(1, 20),
    );
    let addr = fronted.addr();
    let etag = format!("etag-{f}-1");

    // `If-Match`: served while it holds, `412` when it does not. It takes a
    // strong ETag: a weak one never matches, `*` always does.
    let served = get(addr, "/ds/f.bin", &[("if-match", &quoted(&etag))]).await;
    assert_eq!((served.status, served.whole), (200, true));
    assert_eq!(
        get(addr, "/ds/f.bin", &[("if-match", "*")]).await.status,
        200
    );
    for condition in [quoted("other"), format!("W/{}", quoted(&etag))] {
        let answer = get(addr, "/ds/f.bin", &[("if-match", &condition)]).await;
        assert_eq!(answer.status, 412, "{condition}");
        assert_eq!(elements(&answer.text(), "Code"), ["PreconditionFailed"]);
    }
    // `If-None-Match`: the object's ETag, weak or strong, or `*` makes a
    // `304`, which names the ETag and sends nothing else.
    for condition in [
        quoted(&etag),
        format!("W/{}", quoted(&etag)),
        "*".to_owned(),
    ] {
        let answer = get(addr, "/ds/f.bin", &[("if-none-match", &condition)]).await;
        assert_eq!(answer.status, 304, "{condition}");
        assert!(answer.body.is_empty(), "{condition}");
        assert_eq!(
            answer.header("etag"),
            Some(quoted(&etag).as_str()),
            "{condition}"
        );
    }
    assert_eq!(
        get(addr, "/ds/f.bin", &[("if-none-match", &quoted("other"))])
            .await
            .status,
        200
    );
    // The same on a `HEAD`, and `If-Match` is looked at first.
    assert_eq!(
        request(
            addr,
            "HEAD",
            "/ds/f.bin",
            &[("if-none-match", &quoted(&etag))]
        )
        .await
        .status,
        304
    );
    assert_eq!(
        request(addr, "HEAD", "/ds/f.bin", &[("if-match", &quoted("other"))])
            .await
            .status,
        412
    );
    // Only what was served was read: the three whole objects.
    assert_eq!(asked(worker).len(), 3 * 3);
}

// ---------------------------------------------------------------------------
// One version per answer
// ---------------------------------------------------------------------------

#[tokio::test]
async fn an_object_overwritten_while_it_is_sent_is_cut_short() {
    let fronted = Fronted::start().await;
    let store = &fronted.cluster.meta[0];
    let worker = &fronted.cluster.workers[0];
    // The object was overwritten since the MetaStore looked at it: the
    // second block of the old version answers stale, as a fetch does once the
    // object store holds another version.
    let (old, new) = (pattern(1, 24), pattern(2, 24));
    let f = store.file(fronted.ds, "f.bin", MOUNT, "f.bin", 24, 8);
    worker.hold(f, 1, &old);
    worker.hold(f, 2, &new);
    worker.fail(f, 1, 1, FrameStatus::StaleVersion);
    store.overwrite(f, 24);

    // The answer started on the old version, and keeps to it: what went out
    // is that version's first block, and the connection closes short of the
    // announced length. Not a byte of the new version follows.
    let answer = get(fronted.addr(), "/ds/f.bin", &[]).await;
    assert_eq!(answer.status, 200);
    assert_eq!(answer.header("content-length"), Some("24"));
    assert_eq!(
        answer.header("etag"),
        Some(quoted(&format!("etag-{f}-1")).as_str())
    );
    assert_eq!(answer.announced, Some(24));
    assert_eq!(answer.body, old[..8]);
    assert!(!answer.whole);
    // Nothing was refreshed, nothing was tried twice: blocks 0 and 1 of the
    // old version, and that is all.
    assert_eq!(asked(worker), [(1, 0), (1, 1)]);
}

#[tokio::test]
async fn an_overwrite_requires_explicit_refresh_before_serving_new_ranges() {
    let fronted = Fronted::start().await;
    let store = &fronted.cluster.meta[0];
    let worker = &fronted.cluster.workers[0];
    let addr = fronted.addr();

    let fs = fronted.cluster.connect().await;
    let (old, new) = (pattern(1, 16), pattern(2, 24));
    let g = store.file(fronted.ds, "g.bin", MOUNT, "g.bin", 16, 8);
    worker.hold(g, 1, &old);
    worker.hold(g, 2, &new);
    worker.fail(g, 1, 0, FrameStatus::StaleVersion);
    store.overwrite(g, 24);
    assert_eq!(get(addr, "/ds/g.bin", &[]).await.status, 500);
    assert_eq!(fs.stat("/ds/g.bin").await.unwrap().file_version, 1);
    fs.refresh(g, 1).await.unwrap();
    let answer = get(addr, "/ds/g.bin", &[]).await;
    assert_eq!(answer.status, 200);
    assert_eq!(answer.header("content-length"), Some("24"));
    assert_eq!(
        answer.header("etag"),
        Some(quoted(&format!("etag-{g}-2")).as_str())
    );
    assert_eq!((&answer.body[..], answer.whole), (&new[..], true));
    assert_eq!(asked(worker), [(1, 0), (2, 0), (2, 1), (2, 2)]);

    // A range off the old version, of an object that shrank: as much as the
    // new version holds, or `416` where it holds nothing. Both blocks of the
    // old version answer stale, whichever the range starts with.
    let (old, short) = (pattern(1, 16), pattern(2, 5));
    let s = store.file(fronted.ds, "s.bin", MOUNT, "s.bin", 16, 8);
    worker.hold(s, 1, &old);
    worker.hold(s, 2, &short);
    worker.fail(s, 1, 0, FrameStatus::StaleVersion);
    worker.fail(s, 1, 1, FrameStatus::StaleVersion);
    store.overwrite(s, 5);
    assert_eq!(get(addr, "/ds/s.bin", &[]).await.status, 500);
    assert_eq!(fs.stat("/ds/s.bin").await.unwrap().file_version, 1);
    fs.refresh(s, 1).await.unwrap();
    let answer = get(addr, "/ds/s.bin", &[("range", "bytes=0-15")]).await;
    assert_eq!(answer.status, 206, "{}", answer.text());
    assert_eq!(answer.header("content-range"), Some("bytes 0-4/5"));
    assert_eq!(
        answer.header("etag"),
        Some(quoted(&format!("etag-{s}-2")).as_str())
    );
    assert_eq!(answer.body, short[..5]);
    assert!(answer.whole);
    let answer = get(addr, "/ds/s.bin", &[("range", "bytes=8-15")]).await;
    assert_eq!(answer.status, 416);
    assert_eq!(answer.header("content-range"), Some("bytes */5"));

    for (name, size, header, expected, start) in [
        ("grow", 24, "bytes=-4", "bytes 20-23/24", 20),
        ("shrink", 5, "bytes=-8", "bytes 0-4/5", 0),
        ("explicit", 5, "bytes=3-12", "bytes 3-4/5", 3),
    ] {
        let id = store.file(fronted.ds, name, MOUNT, name, 16, 8);
        let data = pattern(3, size);
        worker.hold(id, 2, &data);
        for block in 0..2 {
            worker.fail(id, 1, block, FrameStatus::StaleVersion);
        }
        store.overwrite(id, size as u64);
        assert_eq!(
            get(addr, &format!("/ds/{name}"), &[("range", header)])
                .await
                .status,
            500
        );
        fs.refresh(id, 1).await.unwrap();
        let answer = get(addr, &format!("/ds/{name}"), &[("range", header)]).await;
        assert_eq!(answer.status, 206);
        assert_eq!(answer.header("content-range"), Some(expected));
        assert_eq!(
            answer.header("content-length"),
            Some((size - start).to_string().as_str())
        );
        assert_eq!(
            answer.header("etag"),
            Some(quoted(&format!("etag-{id}-2")).as_str())
        );
        assert_eq!(answer.body, data[start..]);
    }

    // A conflict before headers returns an error.
    let k = store.file(fronted.ds, "k.bin", MOUNT, "k.bin", 16, 8);
    worker.hold(k, 1, &pattern(1, 16));
    worker.hold(k, 2, &pattern(2, 16));
    worker.fail(k, 1, 0, FrameStatus::StaleVersion);
    worker.fail(k, 2, 0, FrameStatus::StaleVersion);
    store.overwrite(k, 16);
    let answer = get(addr, "/ds/k.bin", &[]).await;
    assert_eq!(answer.status, 500);
    assert_eq!(elements(&answer.text(), "Code"), ["InternalError"]);
    assert!(
        answer.text().contains("published object version"),
        "{}",
        answer.text()
    );
}

// ---------------------------------------------------------------------------
// Read-only
// ---------------------------------------------------------------------------

#[tokio::test]
async fn whatever_would_write_is_refused() {
    let fronted = Fronted::start().await;
    tree(&fronted.cluster.meta[0], fronted.ds);
    let addr = fronted.addr();

    for (method, target) in [
        ("PUT", "/ds/new"),
        ("PUT", "/ds/README"),
        ("POST", "/ds/new"),
        ("DELETE", "/ds/README"),
        ("POST", "/ds?delete"),
        ("POST", "/ds"),
        ("PUT", "/ds/acl"),
        ("DELETE", "/ds"),
    ] {
        let answer = request(addr, method, target, &[("content-length", "0")]).await;
        assert_eq!(answer.status, 403, "{method} {target}");
        let text = answer.text();
        assert_eq!(
            elements(&text, "Code"),
            ["AccessDenied"],
            "{method} {target}"
        );
        assert!(text.contains("read-only"), "{method} {target}: {text}");
        assert!(answer.whole, "{method} {target}");
    }
    // Nothing gave: the bucket lists as before, and no block was asked for.
    assert_eq!(listing(addr, &[("delimiter", "%2F")]).await.count, "6");
    assert!(fronted.cluster.workers[0].requests().is_empty());
}

#[tokio::test]
async fn what_the_gateway_does_not_serve_is_not_implemented() {
    let fronted = Fronted::start().await;
    tree(&fronted.cluster.meta[0], fronted.ds);
    let addr = fronted.addr();

    for target in [
        "/ds?acl",
        "/ds?tagging",
        "/ds?versions",
        "/ds?location",
        "/ds?uploads",
        "/ds/README?tagging",
    ] {
        let answer = get(addr, target, &[]).await;
        assert_eq!(answer.status, 501, "{target}");
    }
    // Without `list-type=2` it is the first listing S3 had, which is not
    // served either.
    let answer = get(addr, "/ds", &[]).await;
    assert_eq!(
        (answer.status, elements(&answer.text(), "Code")),
        (501, strs(&["NotImplemented"]))
    );
    // Whatever else a listing asks for, it is answered.
    assert_eq!(
        get(addr, "/ds?list-type=2&fetch-owner=true", &[])
            .await
            .status,
        200
    );
}

/// Reads one answer off a connection the gateway keeps open: its headers,
/// then as many bytes as they announce.
async fn read_one(stream: &mut TcpStream) -> Vec<u8> {
    let mut raw = Vec::new();
    loop {
        let mut byte = [0];
        stream
            .read_exact(&mut byte)
            .await
            .expect("the answer comes in");
        raw.push(byte[0]);
        if raw.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    let head = String::from_utf8(raw.clone()).expect("header text");
    let len: usize = head
        .lines()
        .find_map(|line| line.strip_prefix("content-length: "))
        .expect("a length is announced")
        .parse()
        .expect("a number");
    let mut body = vec![0; len];
    stream
        .read_exact(&mut body)
        .await
        .expect("the body comes in");
    raw.extend(body);
    raw
}

#[tokio::test]
async fn a_gateway_stops_and_drops_what_it_still_holds_open() {
    let fronted = Fronted::start().await;
    let worker = &fronted.cluster.workers[0];
    let data = pattern(1, 8);
    file(&fronted.cluster.meta[0], worker, fronted.ds, "f.bin", &data);
    let addr = fronted.addr();
    assert_eq!(get(addr, "/ds/f.bin", &[]).await.body, data);

    // A connection the gateway keeps open for a next request does not outlive
    // it: the gateway closes it from its side, sending nothing more.
    let mut idle = TcpStream::connect(addr).await.expect("the gateway listens");
    idle.write_all(b"GET /ds/f.bin HTTP/1.1\r\nhost: gateway\r\n\r\n")
        .await
        .expect("the request goes out");
    assert!(read_one(&mut idle).await.ends_with(&data));
    let mut rest = Vec::new();
    let (read, stopped) = tokio::join!(idle.read_to_end(&mut rest), fronted.gateway.shutdown());
    read.expect("the gateway closes the connection");
    stopped.expect("the gateway stops cleanly");
    assert!(rest.is_empty());

    // The port is closed with it.
    assert!(TcpStream::connect(addr).await.is_err());
}

#[tokio::test]
async fn a_port_is_picked_when_none_is_given() {
    let cluster = Cluster::start(1, vec![MockWorker::new()], 16).await;
    cluster.master.mount("ds");
    cluster.meta[0].dir(ROOT_INODE_ID, "ds");
    let gateway = start(S3GatewayConfig {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        client: ClientConfig {
            master_addr: cluster.config.master_addr.clone(),
            rpc_timeout_ms: 1_000,
            read_timeout_ms: 1_000,
        },
    })
    .await
    .unwrap();
    assert_ne!(gateway.addr().port(), 0);
    let answer = request(gateway.addr(), "HEAD", "/ds", &[]).await;
    assert_eq!(answer.status, 200);
    gateway.shutdown().await.unwrap();
}

#[tokio::test]
async fn short_lived_connections_are_reaped_and_do_not_accumulate() {
    let fronted = Fronted::start().await;
    let addr = fronted.addr();

    for _ in 0..64 {
        let answer = request(addr, "HEAD", "/ds", &[("connection", "close")]).await;
        assert_eq!(answer.status, 200);
    }

    // Give the accept loop a brief moment to reap the final closed connection.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    while fronted.gateway.tracked_tasks() > 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(fronted.gateway.tracked_tasks(), 0);
    fronted.gateway.shutdown().await.unwrap();
}
