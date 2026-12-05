//! What a running worker reports about itself: `/metrics` for Prometheus and
//! `/healthz` for a liveness probe, on an HTTP listener of their own.

use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use open_common::{Result, metrics::Metrics};
use open_fetch::P0FetchEngine;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};

use crate::store::ShardedFoyerStore;

/// The Prometheus text format, as the content type of an answer says it.
const PROMETHEUS: &str = "text/plain; version=0.0.4; charset=utf-8";
const PLAIN: &str = "text/plain; charset=utf-8";
/// The most of a request head that is read before the connection is dropped.
const MAX_HEAD: usize = 8 << 10;

/// Reads the counters and gauges of a running worker.
///
/// Cheap to clone: every clone reads the same worker.
#[derive(Clone)]
pub struct WorkerMetrics {
    /// What the worker counts as it goes.
    counted: Arc<Metrics>,
    /// The fetch engine, which keeps the statistics of the reads.
    engine: P0FetchEngine,
    /// The disk cache, which knows the state of its disks.
    disks: Arc<ShardedFoyerStore>,
}

impl WorkerMetrics {
    pub(crate) fn new(
        counted: Arc<Metrics>,
        engine: P0FetchEngine,
        disks: Arc<ShardedFoyerStore>,
    ) -> Self {
        Self {
            counted,
            engine,
            disks,
        }
    }

    /// The worker's counters and gauges as they are now.
    pub fn snapshot(&self) -> Metrics {
        let load = |value: &AtomicU64| value.load(Ordering::Relaxed);
        let stats = self.engine.stats();
        let (mut healthy, mut unhealthy) = (0, 0);
        for disk in self.disks.status() {
            if disk.error.is_empty() {
                healthy += 1;
            } else {
                unhealthy += 1;
            }
        }
        let (capacity, allocated) = self.disks.healthy_capacity_and_allocated();
        Metrics {
            cache_hits: load(&stats.verified_hit).into(),
            cache_misses: (load(&stats.peer_hit) + load(&stats.ufs_fetch)).into(),
            peer_fetch_bytes: load(&self.counted.peer_fetch_bytes).into(),
            ufs_fetch_bytes: load(&self.counted.ufs_fetch_bytes).into(),
            peer_priority_bytes: [
                load(&stats.peer_bytes_by_priority[0]).into(),
                load(&stats.peer_bytes_by_priority[1]).into(),
                load(&stats.peer_bytes_by_priority[2]).into(),
            ],
            ufs_priority_bytes: [
                load(&stats.ufs_bytes_by_priority[0]).into(),
                load(&stats.ufs_bytes_by_priority[1]).into(),
                load(&stats.ufs_bytes_by_priority[2]).into(),
            ],
            singleflight_dedup: load(&stats.singleflight_dedup).into(),
            cache_write_failed: load(&stats.cache_write_failed).into(),
            stale_version: load(&self.counted.stale_version).into(),
            healthy_disks: healthy.into(),
            unhealthy_disks: unhealthy.into(),
            cache_capacity_bytes: capacity.into(),
            cache_allocated_bytes: allocated.into(),
            read_block_latency: self.counted.read_block_latency.clone(),
            peer_fetch_latency: stats.peer_fetch_latency.clone(),
            ufs_fetch_latency: stats.ufs_fetch_latency.clone(),
            foreground_waiters: load(&stats.foreground_waiters).into(),
            priority_promotions: load(&stats.priority_promotions).into(),
        }
    }
}

/// A `/metrics` and `/healthz` endpoint. It stops when dropped.
pub struct MetricsServer {
    addr: SocketAddr,
    task: JoinHandle<()>,
}

impl MetricsServer {
    /// Serves on `addr` the counters and gauges of `sources`, summed.
    pub async fn start(addr: SocketAddr, sources: Vec<WorkerMetrics>) -> Result<Self> {
        let listener = TcpListener::bind(addr).await?;
        let addr = listener.local_addr()?;
        let sources: Arc<[WorkerMetrics]> = sources.into();
        let task = tokio::spawn(async move {
            if let Err(error) = serve(listener, sources).await {
                tracing::error!(%error, "the metrics endpoint stopped");
            }
        });
        Ok(Self { addr, task })
    }

    /// Where the endpoint listens: with the port the system picked when the
    /// address asked for 0.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }
}

impl Drop for MetricsServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn serve(listener: TcpListener, sources: Arc<[WorkerMetrics]>) -> Result<()> {
    loop {
        let (stream, _) = listener.accept().await?;
        let sources = sources.clone();
        // How one scrape went is nobody else's business: the client is gone
        // when it went wrong.
        tokio::spawn(async move {
            let _ = answer(stream, &sources).await;
        });
    }
}

/// Answers one request, then closes the connection.
async fn answer(mut stream: TcpStream, sources: &[WorkerMetrics]) -> std::io::Result<()> {
    let mut head = Vec::new();
    let mut chunk = [0; 1024];
    // A GET carries no body, so its request ends with the head.
    while !head.windows(4).any(|window| window == b"\r\n\r\n") {
        let n = stream.read(&mut chunk).await?;
        if n == 0 || head.len() + n > MAX_HEAD {
            return Ok(());
        }
        head.extend_from_slice(&chunk[..n]);
    }
    // The request line: `GET /metrics HTTP/1.1`.
    let line = String::from_utf8_lossy(head.split(|b| *b == b'\n').next().unwrap_or_default());
    let mut words = line.split_whitespace();
    let path = match (words.next(), words.next()) {
        (Some("GET"), Some(target)) => target.split('?').next(),
        _ => None,
    };
    let (status, content_type, body) = match path {
        Some("/metrics") => ("200 OK", PROMETHEUS, render(sources)),
        Some("/healthz") => ("200 OK", PLAIN, "ok\n".to_owned()),
        _ => ("404 Not Found", PLAIN, "not found\n".to_owned()),
    };
    let response = format!(
        "HTTP/1.1 {status}\r\n\
         Content-Type: {content_type}\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\
         \r\n\
         {body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await
}

/// The Prometheus text of `sources`, their counters and gauges summed.
fn render(sources: &[WorkerMetrics]) -> String {
    let total = Metrics::default();
    for source in sources {
        total.add(&source.snapshot());
    }
    total.render_prometheus()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `METHOD target` on `addr`: the status, the headers, and the body.
    async fn request(
        addr: SocketAddr,
        method: &str,
        target: &str,
    ) -> (String, Vec<String>, String) {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(format!("{method} {target} HTTP/1.1\r\nHost: metrics\r\n\r\n").as_bytes())
            .await
            .unwrap();
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await.unwrap();
        let text = String::from_utf8(raw).unwrap();
        let (head, body) = text.split_once("\r\n\r\n").unwrap();
        let mut lines = head.lines();
        let status = lines.next().unwrap().strip_prefix("HTTP/1.1 ").unwrap();
        (
            status.to_owned(),
            lines.map(str::to_owned).collect(),
            body.to_owned(),
        )
    }

    async fn start() -> MetricsServer {
        MetricsServer::start("127.0.0.1:0".parse().unwrap(), Vec::new())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn a_scrape_and_a_probe_answer_and_nothing_else_does() {
        let server = start().await;
        let (status, headers, body) = request(server.addr(), "GET", "/metrics").await;
        assert_eq!(status, "200 OK");
        assert!(
            headers.contains(&format!("Content-Type: {PROMETHEUS}")),
            "{headers:?}"
        );
        assert_eq!(body, Metrics::default().render_prometheus());

        let (status, headers, body) = request(server.addr(), "GET", "/healthz").await;
        assert_eq!(status, "200 OK");
        assert_eq!(
            headers,
            [
                "Content-Type: text/plain; charset=utf-8".to_owned(),
                "Content-Length: 3".to_owned(),
                "Connection: close".to_owned(),
            ]
        );
        assert_eq!(body, "ok\n");

        // Only a GET of one of the two paths is answered: not the root, not
        // a look-alike, and not another method.
        for (method, target) in [
            ("GET", "/"),
            ("GET", "/metricsx"),
            ("GET", "/http://elsewhere/metrics"),
            ("POST", "/metrics"),
            ("HEAD", "/healthz"),
        ] {
            let (status, _, body) = request(server.addr(), method, target).await;
            assert_eq!(
                (status.as_str(), body.as_str()),
                ("404 Not Found", "not found\n"),
                "{method} {target}"
            );
        }
        // A scrape may add a query string.
        assert_eq!(
            request(server.addr(), "GET", "/metrics?collect=open_store")
                .await
                .0,
            "200 OK"
        );
    }

    #[tokio::test]
    async fn a_request_without_an_end_closes_without_an_answer() {
        let server = start().await;
        // A head that never ends, one that is too long, and nothing at all.
        for bytes in [
            "GET /metrics HTTP/1.1\r\nHost: x\r\n".to_owned(),
            format!(
                "GET /metrics HTTP/1.1\r\nX: {}\r\n\r\n",
                "a".repeat(MAX_HEAD)
            ),
            String::new(),
        ] {
            let mut stream = TcpStream::connect(server.addr()).await.unwrap();
            stream.write_all(bytes.as_bytes()).await.unwrap();
            stream.shutdown().await.unwrap();
            let mut answer = Vec::new();
            stream.read_to_end(&mut answer).await.unwrap();
            assert!(answer.is_empty(), "{}", String::from_utf8_lossy(&answer));
        }
        // The listener is still there for the next well-formed request.
        assert_eq!(request(server.addr(), "GET", "/healthz").await.2, "ok\n");
    }

    #[tokio::test]
    async fn dropping_the_server_closes_its_listener() {
        let server = start().await;
        let addr = server.addr();
        drop(server);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while TcpStream::connect(addr).await.is_ok() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
}
