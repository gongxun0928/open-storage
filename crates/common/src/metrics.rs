//! The metrics of the cache data path: counters, gauges and histograms that any
//! thread updates without a lock, exported via `prometheus-client` in the
//! standard Prometheus text format (`text/plain; version=0.0.4`).

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use prometheus_client::{
    collector::Collector,
    encoding::{
        DescriptorEncoder, EncodeLabelSet, EncodeLabelValue, EncodeMetric, MetricEncoder,
        NoLabelSet,
    },
    metrics::{MetricType, counter::ConstCounter, exemplar::Exemplar, gauge::ConstGauge},
    registry::Registry,
};

pub const HISTOGRAM_BOUNDS_MS: [u64; 10] = [1, 5, 10, 25, 50, 100, 250, 500, 1000, 5000];
pub const HISTOGRAM_BOUNDS_SECS: [f64; 10] = [
    0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 5.0,
];

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq, EncodeLabelValue)]
#[allow(non_camel_case_types)]
pub enum FetchSourceLabel {
    peer,
    ufs,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq, EncodeLabelValue)]
#[allow(non_camel_case_types)]
pub enum FetchPriorityLabel {
    p0,
    p1,
    p2,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct SourceLabels {
    pub source: FetchSourceLabel,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct SourcePriorityLabels {
    pub source: FetchSourceLabel,
    pub priority: FetchPriorityLabel,
}

/// Lock-free fixed-bucket latency histogram backed by atomics and encoded via
/// [`prometheus_client`]'s [`MetricEncoder::encode_histogram`].
#[derive(Debug, Default)]
pub struct Histogram {
    pub buckets: [AtomicU64; 11],
    pub sum_us: AtomicU64,
}

impl Clone for Histogram {
    fn clone(&self) -> Self {
        Self {
            buckets: std::array::from_fn(|i| AtomicU64::new(self.buckets[i].load(Ordering::Relaxed))),
            sum_us: AtomicU64::new(self.sum_us.load(Ordering::Relaxed)),
        }
    }
}

impl Histogram {
    pub fn observe(&self, elapsed: Duration) {
        let us = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
        self.observe_us(us);
    }

    pub fn observe_ms(&self, ms: u64) {
        self.observe_us(ms.saturating_mul(1_000));
    }

    pub fn observe_us(&self, us: u64) {
        let ms = us / 1_000;
        let idx = HISTOGRAM_BOUNDS_MS.partition_point(|&bound| bound < ms);
        self.buckets[idx].fetch_add(1, Ordering::Relaxed);
        self.sum_us.fetch_add(us, Ordering::Relaxed);
    }

    pub fn add(&self, other: &Self) {
        for (mine, theirs) in self.buckets.iter().zip(&other.buckets) {
            mine.fetch_add(theirs.load(Ordering::Relaxed), Ordering::Relaxed);
        }
        self.sum_us
            .fetch_add(other.sum_us.load(Ordering::Relaxed), Ordering::Relaxed);
    }

    pub fn count(&self) -> u64 {
        self.buckets.iter().map(|b| b.load(Ordering::Relaxed)).sum()
    }

    fn encode_into(&self, mut encoder: MetricEncoder<'_>) -> std::fmt::Result {
        let mut pairs = [(0.0, 0u64); 11];
        let mut count = 0u64;
        for (i, &bound) in HISTOGRAM_BOUNDS_SECS.iter().enumerate() {
            let c = self.buckets[i].load(Ordering::Relaxed);
            count += c;
            pairs[i] = (bound, c);
        }
        let inf = self.buckets[10].load(Ordering::Relaxed);
        count += inf;
        pairs[10] = (f64::INFINITY, inf);
        let sum = self.sum_us.load(Ordering::Relaxed) as f64 / 1_000_000.0;
        encoder.encode_histogram::<NoLabelSet>(sum, count, &pairs, None)
    }
}

impl EncodeMetric for Histogram {
    fn encode(&self, encoder: MetricEncoder<'_>) -> std::fmt::Result {
        self.encode_into(encoder)
    }

    fn metric_type(&self) -> MetricType {
        MetricType::Histogram
    }
}

/// Counters and gauges of the cache data path.
///
/// Every value is an atomic: a counter grows with
/// [`fetch_add`](AtomicU64::fetch_add), a gauge is replaced with
/// [`store`](AtomicU64::store), and a read sees whatever was written last.
/// [`Metrics::render_prometheus`] exports all of them, those still at zero
/// included.
#[derive(Debug, Default)]
pub struct Metrics {
    /// Blocks a read found in the local disk cache.
    pub cache_hits: AtomicU64,
    /// Blocks a read did not find cached and so fetched, from a peer or from
    /// UFS: one per fetch, however many readers shared it.
    pub cache_misses: AtomicU64,
    /// Bytes of the fetched blocks that came from another worker.
    pub peer_fetch_bytes: AtomicU64,
    /// Bytes of the fetched blocks that came from UFS.
    pub ufs_fetch_bytes: AtomicU64,
    /// Bytes of the fetched blocks that came from another worker, by `[p0, p1, p2]`.
    pub peer_priority_bytes: [AtomicU64; 3],
    /// Bytes of the fetched blocks that came from UFS, by `[p0, p1, p2]`.
    pub ufs_priority_bytes: [AtomicU64; 3],
    /// Reads that joined a fetch another read had started, instead of
    /// starting one of their own.
    pub singleflight_dedup: AtomicU64,
    /// Fetched blocks that could not be written to the disk cache. The reads
    /// still got their bytes.
    pub cache_write_failed: AtomicU64,
    /// Reads refused because the object had changed since its version was
    /// recorded: UFS answered `412 Precondition Failed`.
    pub stale_version: AtomicU64,
    /// Cache disks serving blocks.
    pub healthy_disks: AtomicU64,
    /// Cache disks that are not: offline, or never opened.
    pub unhealthy_disks: AtomicU64,
    /// Total configured capacity in bytes of healthy cache disks.
    pub cache_capacity_bytes: AtomicU64,
    /// Bytes allocated on healthy cache disks.
    pub cache_allocated_bytes: AtomicU64,
    /// End-to-end latency of worker `ReadBlock` requests.
    pub read_block_latency: Histogram,
    /// Latency of fetching a block from a peer worker.
    pub peer_fetch_latency: Histogram,
    /// Latency of fetching a block from UFS.
    pub ufs_fetch_latency: Histogram,
    /// Foreground reads currently waiting for a concurrency slot.
    pub foreground_waiters: AtomicU64,
    /// Times a background flight was promoted by a foreground reader.
    pub priority_promotions: AtomicU64,
}

impl Metrics {
    /// Adds every value of `other` to this one: the sum that reports several
    /// workers as one.
    pub fn add(&self, other: &Self) {
        for (mine, theirs) in [
            (&self.cache_hits, &other.cache_hits),
            (&self.cache_misses, &other.cache_misses),
            (&self.peer_fetch_bytes, &other.peer_fetch_bytes),
            (&self.ufs_fetch_bytes, &other.ufs_fetch_bytes),
            (
                &self.peer_priority_bytes[0],
                &other.peer_priority_bytes[0],
            ),
            (
                &self.peer_priority_bytes[1],
                &other.peer_priority_bytes[1],
            ),
            (
                &self.peer_priority_bytes[2],
                &other.peer_priority_bytes[2],
            ),
            (&self.ufs_priority_bytes[0], &other.ufs_priority_bytes[0]),
            (&self.ufs_priority_bytes[1], &other.ufs_priority_bytes[1]),
            (&self.ufs_priority_bytes[2], &other.ufs_priority_bytes[2]),
            (&self.singleflight_dedup, &other.singleflight_dedup),
            (&self.cache_write_failed, &other.cache_write_failed),
            (&self.stale_version, &other.stale_version),
            (&self.healthy_disks, &other.healthy_disks),
            (&self.unhealthy_disks, &other.unhealthy_disks),
            (&self.cache_capacity_bytes, &other.cache_capacity_bytes),
            (&self.cache_allocated_bytes, &other.cache_allocated_bytes),
            (&self.foreground_waiters, &other.foreground_waiters),
            (&self.priority_promotions, &other.priority_promotions),
        ] {
            mine.fetch_add(theirs.load(Ordering::Relaxed), Ordering::Relaxed);
        }
        self.read_block_latency.add(&other.read_block_latency);
        self.peer_fetch_latency.add(&other.peer_fetch_latency);
        self.ufs_fetch_latency.add(&other.ufs_fetch_latency);
    }

    /// The metrics in the Prometheus text format (`text/plain; version=0.0.4`),
    /// encoded via [`prometheus_client::encoding::prometheus_text::encode`].
    pub fn render_prometheus(&self) -> String {
        #[derive(Debug)]
        struct SnapshotCollector(Metrics);

        impl Collector for SnapshotCollector {
            fn encode(&self, mut encoder: DescriptorEncoder<'_>) -> std::fmt::Result {
                let m = &self.0;
                let value = |field: &AtomicU64| field.load(Ordering::Relaxed);

                ConstCounter::new(value(&m.cache_hits)).encode(encoder.encode_descriptor(
                    "open_store_cache_hits",
                    "Blocks a read found in the local disk cache.",
                    None,
                    MetricType::Counter,
                )?)?;
                ConstCounter::new(value(&m.cache_misses)).encode(encoder.encode_descriptor(
                    "open_store_cache_misses",
                    "Blocks fetched from a peer or from UFS because they were not cached: one per fetch, however many readers shared it.",
                    None,
                    MetricType::Counter,
                )?)?;

                {
                    let mut fam = encoder.encode_descriptor(
                        "open_store_fetch_bytes",
                        "Bytes of the fetched blocks, by where they came from.",
                        None,
                        MetricType::Counter,
                    )?;
                    for (source, v) in [
                        (FetchSourceLabel::peer, value(&m.peer_fetch_bytes)),
                        (FetchSourceLabel::ufs, value(&m.ufs_fetch_bytes)),
                    ] {
                        fam.encode_family(&SourceLabels { source })?
                            .encode_counter::<NoLabelSet, _, f64>(
                                &v,
                                None::<&Exemplar<NoLabelSet, f64>>,
                            )?;
                    }
                }

                {
                    let mut fam = encoder.encode_descriptor(
                        "open_store_fetch_priority_bytes",
                        "Bytes of the fetched blocks, by source and priority.",
                        None,
                        MetricType::Counter,
                    )?;
                    let priorities = [
                        FetchPriorityLabel::p0,
                        FetchPriorityLabel::p1,
                        FetchPriorityLabel::p2,
                    ];
                    for (source, arr) in [
                        (FetchSourceLabel::peer, &m.peer_priority_bytes),
                        (FetchSourceLabel::ufs, &m.ufs_priority_bytes),
                    ] {
                        for (priority, cell) in priorities.into_iter().zip(arr) {
                            let v = value(cell);
                            fam.encode_family(&SourcePriorityLabels { source, priority })?
                                .encode_counter::<NoLabelSet, _, f64>(
                                    &v,
                                    None::<&Exemplar<NoLabelSet, f64>>,
                                )?;
                        }
                    }
                }

                ConstCounter::new(value(&m.singleflight_dedup)).encode(
                    encoder.encode_descriptor(
                        "open_store_singleflight_dedup",
                        "Reads that joined a fetch another read had started.",
                        None,
                        MetricType::Counter,
                    )?,
                )?;
                ConstCounter::new(value(&m.cache_write_failed)).encode(
                    encoder.encode_descriptor(
                        "open_store_cache_write_failed",
                        "Fetched blocks that could not be written to the disk cache.",
                        None,
                        MetricType::Counter,
                    )?,
                )?;
                ConstCounter::new(value(&m.stale_version)).encode(encoder.encode_descriptor(
                    "open_store_stale_version",
                    "Reads refused because the object changed since its version was recorded.",
                    None,
                    MetricType::Counter,
                )?)?;
                ConstGauge::new(value(&m.healthy_disks) as i64).encode(
                    encoder.encode_descriptor(
                        "open_store_worker_healthy_disks",
                        "Cache disks serving blocks.",
                        None,
                        MetricType::Gauge,
                    )?,
                )?;
                ConstGauge::new(value(&m.unhealthy_disks) as i64).encode(
                    encoder.encode_descriptor(
                        "open_store_worker_unhealthy_disks",
                        "Cache disks that serve no blocks: offline, or never opened.",
                        None,
                        MetricType::Gauge,
                    )?,
                )?;
                ConstGauge::new(value(&m.cache_capacity_bytes) as i64).encode(
                    encoder.encode_descriptor(
                        "open_store_worker_cache_capacity_bytes",
                        "Configured capacity in bytes of healthy cache disks.",
                        None,
                        MetricType::Gauge,
                    )?,
                )?;
                ConstGauge::new(value(&m.cache_allocated_bytes) as i64).encode(
                    encoder.encode_descriptor(
                        "open_store_worker_cache_allocated_bytes",
                        "Bytes allocated on healthy cache disks.",
                        None,
                        MetricType::Gauge,
                    )?,
                )?;
                ConstGauge::new(value(&m.foreground_waiters) as i64).encode(
                    encoder.encode_descriptor(
                        "open_store_fetch_foreground_waiters",
                        "Foreground reads waiting for a concurrency slot.",
                        None,
                        MetricType::Gauge,
                    )?,
                )?;
                ConstCounter::new(value(&m.priority_promotions)).encode(
                    encoder.encode_descriptor(
                        "open_store_fetch_priority_promotions",
                        "Background fetches promoted to foreground priority.",
                        None,
                        MetricType::Counter,
                    )?,
                )?;

                m.read_block_latency.encode(encoder.encode_descriptor(
                    "open_store_worker_read_block_seconds",
                    "End-to-end duration of worker ReadBlock requests in seconds.",
                    None,
                    MetricType::Histogram,
                )?)?;

                {
                    let mut fam = encoder.encode_descriptor(
                        "open_store_fetch_source_seconds",
                        "Duration of block fetches by source in seconds.",
                        None,
                        MetricType::Histogram,
                    )?;
                    for (source, hist) in [
                        (FetchSourceLabel::peer, &m.peer_fetch_latency),
                        (FetchSourceLabel::ufs, &m.ufs_fetch_latency),
                    ] {
                        hist.encode_into(fam.encode_family(&SourceLabels { source })?)?;
                    }
                }
                Ok(())
            }
        }

        let snapshot = Metrics::default();
        snapshot.add(self);
        let mut registry = Registry::default();
        registry.register_collector(Box::new(SnapshotCollector(snapshot)));
        let mut out = String::new();
        prometheus_client::encoding::prometheus_text::encode(&mut out, &registry)
            .expect("prometheus text encoding into String cannot fail");
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn filled() -> Metrics {
        let m = Metrics {
            cache_hits: 7.into(),
            cache_misses: 3.into(),
            peer_fetch_bytes: 11.into(),
            ufs_fetch_bytes: 13.into(),
            peer_priority_bytes: [6.into(), 3.into(), 2.into()],
            ufs_priority_bytes: [8.into(), 4.into(), 1.into()],
            singleflight_dedup: 2.into(),
            cache_write_failed: 1.into(),
            stale_version: 5.into(),
            healthy_disks: 4.into(),
            unhealthy_disks: 1.into(),
            cache_capacity_bytes: 1024.into(),
            cache_allocated_bytes: 256.into(),
            foreground_waiters: 3.into(),
            priority_promotions: 2.into(),
            ..Default::default()
        };
        m.read_block_latency.observe_ms(7);
        m.peer_fetch_latency.observe_ms(2);
        m.ufs_fetch_latency.observe_ms(40);
        m
    }

    #[test]
    fn counters_accumulate_from_many_threads() {
        let metrics = Metrics::default();
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    for _ in 0..1000 {
                        metrics.cache_hits.fetch_add(1, Ordering::Relaxed);
                        metrics.ufs_fetch_bytes.fetch_add(4096, Ordering::Relaxed);
                    }
                });
            }
        });
        assert_eq!(metrics.cache_hits.load(Ordering::Relaxed), 8000);
        assert_eq!(metrics.ufs_fetch_bytes.load(Ordering::Relaxed), 8000 * 4096);
        // The counters nobody touched are still at zero.
        assert_eq!(metrics.cache_misses.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn the_values_of_several_workers_sum() {
        let total = filled();
        total.add(&filled());
        let text = total.render_prometheus();
        assert!(text.contains("open_store_cache_hits_total 14\n"), "{text}");
        assert!(text.contains("open_store_fetch_bytes_total{source=\"ufs\"} 26\n"));
        assert!(text.contains("open_store_worker_healthy_disks 8\n"));
        assert!(text.contains("open_store_stale_version_total 10\n"));
    }

    /// One metric family as a Prometheus text states it.
    #[derive(Default)]
    struct Family<'a> {
        help: &'a str,
        kind: &'a str,
        /// `(labels, value)` per series.
        samples: Vec<(&'a str, f64)>,
    }

    /// The metric families of `text`, checked as the exposition format has
    /// them.
    fn parse(text: &str) -> BTreeMap<&str, Family<'_>> {
        // A metric or label name: a letter or underscore, then letters,
        // digits and underscores.
        let is_name = |name: &str| {
            let mut chars = name.chars();
            chars
                .next()
                .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
                && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
        };
        let mut families: BTreeMap<&str, Family> = BTreeMap::new();
        // The metric whose samples follow: the one the last `# TYPE` line named.
        let mut current = None;
        for line in text.lines() {
            if line == "# EOF" {
                continue;
            }
            if let Some((name, help)) = line
                .strip_prefix("# HELP ")
                .and_then(|rest| rest.split_once(' '))
            {
                assert!(is_name(name) && !help.is_empty(), "{line}");
                assert!(
                    families.insert(name, Family::default()).is_none(),
                    "two HELP lines for {name}"
                );
                families.get_mut(name).unwrap().help = help;
                current = None;
            } else if let Some((name, kind)) = line
                .strip_prefix("# TYPE ")
                .and_then(|rest| rest.split_once(' '))
            {
                let family = families
                    .get_mut(name)
                    .unwrap_or_else(|| panic!("TYPE before HELP: {line}"));
                assert!(family.kind.is_empty(), "two TYPE lines for {name}");
                assert!(matches!(kind, "counter" | "gauge" | "histogram"), "{line}");
                family.kind = kind;
                current = Some(name);
            } else {
                let (sample, value) = line
                    .rsplit_once(' ')
                    .unwrap_or_else(|| panic!("no sample: {line}"));
                let value: f64 = value
                    .parse()
                    .unwrap_or_else(|_| panic!("no number: {line}"));
                let (name, labels) = sample.split_once('{').map_or((sample, ""), |(name, rest)| {
                    (name, rest.trim_end_matches('}'))
                });
                let family_name = current.unwrap_or("");
                let matches_family = name == family_name
                    || (families.get(family_name).is_some_and(|f| f.kind == "histogram")
                        && (name.strip_suffix("_bucket") == Some(family_name)
                            || name.strip_suffix("_sum") == Some(family_name)
                            || name.strip_suffix("_count") == Some(family_name)));
                assert!(matches_family, "a sample outside its family: {line}");
                for (key, value) in labels.split(',').filter_map(|pair| pair.split_once('=')) {
                    assert!(
                        is_name(key) && value.starts_with('"') && value.ends_with('"'),
                        "{line}"
                    );
                }
                families
                    .get_mut(family_name)
                    .unwrap()
                    .samples
                    .push((labels, value));
            }
        }
        assert!(text.ends_with('\n'), "the text ends with a newline");
        for (name, family) in &families {
            assert!(
                !family.kind.is_empty() && !family.samples.is_empty(),
                "{name} is incomplete"
            );
        }
        families
    }

    #[test]
    fn the_text_is_well_formed_prometheus() {
        let text = filled().render_prometheus();
        let families = parse(&text);
        assert_eq!(
            families.keys().copied().collect::<Vec<_>>(),
            [
                "open_store_cache_hits_total",
                "open_store_cache_misses_total",
                "open_store_cache_write_failed_total",
                "open_store_fetch_bytes_total",
                "open_store_fetch_foreground_waiters",
                "open_store_fetch_priority_bytes_total",
                "open_store_fetch_priority_promotions_total",
                "open_store_fetch_source_seconds",
                "open_store_singleflight_dedup_total",
                "open_store_stale_version_total",
                "open_store_worker_cache_allocated_bytes",
                "open_store_worker_cache_capacity_bytes",
                "open_store_worker_healthy_disks",
                "open_store_worker_read_block_seconds",
                "open_store_worker_unhealthy_disks",
            ]
        );
        let family = |name: &str| &families[name];
        assert_eq!(
            family("open_store_cache_hits_total").help,
            "Blocks a read found in the local disk cache."
        );
        assert_eq!(family("open_store_cache_hits_total").kind, "counter");
        assert_eq!(family("open_store_cache_hits_total").samples, [("", 7.0)]);
        assert_eq!(family("open_store_cache_misses_total").samples, [("", 3.0)]);
        assert_eq!(
            family("open_store_singleflight_dedup_total").samples,
            [("", 2.0)]
        );
        assert_eq!(
            family("open_store_cache_write_failed_total").samples,
            [("", 1.0)]
        );
        assert_eq!(family("open_store_stale_version_total").samples, [("", 5.0)]);
        assert_eq!(
            family("open_store_fetch_bytes_total").samples,
            [("source=\"peer\"", 11.0), ("source=\"ufs\"", 13.0)]
        );
        assert_eq!(
            family("open_store_fetch_priority_bytes_total").samples,
            [
                ("source=\"peer\",priority=\"p0\"", 6.0),
                ("source=\"peer\",priority=\"p1\"", 3.0),
                ("source=\"peer\",priority=\"p2\"", 2.0),
                ("source=\"ufs\",priority=\"p0\"", 8.0),
                ("source=\"ufs\",priority=\"p1\"", 4.0),
                ("source=\"ufs\",priority=\"p2\"", 1.0),
            ]
        );
        assert_eq!(family("open_store_worker_healthy_disks").kind, "gauge");
        assert_eq!(family("open_store_worker_healthy_disks").samples, [("", 4.0)]);
        assert_eq!(family("open_store_worker_unhealthy_disks").kind, "gauge");
        assert_eq!(
            family("open_store_worker_unhealthy_disks").samples,
            [("", 1.0)]
        );
        assert_eq!(
            family("open_store_worker_cache_capacity_bytes").samples,
            [("", 1024.0)]
        );
        assert_eq!(
            family("open_store_worker_cache_allocated_bytes").samples,
            [("", 256.0)]
        );
        assert_eq!(
            family("open_store_fetch_foreground_waiters").samples,
            [("", 3.0)]
        );
        assert_eq!(
            family("open_store_fetch_priority_promotions_total").samples,
            [("", 2.0)]
        );
        assert_eq!(
            family("open_store_worker_read_block_seconds").kind,
            "histogram"
        );
        assert!(
            family("open_store_worker_read_block_seconds")
                .samples
                .contains(&("le=\"0.01\"", 1.0))
        );
        assert!(
            family("open_store_worker_read_block_seconds")
                .samples
                .contains(&("le=\"+Inf\"", 1.0))
        );
    }

    #[test]
    fn a_fresh_registry_is_all_zero_and_still_complete() {
        let text = Metrics::default().render_prometheus();
        let families = parse(&text);
        assert_eq!(families.len(), 15);
        for (name, family) in families {
            assert!(
                family.samples.iter().all(|(_, value)| *value == 0.0),
                "{name}"
            );
        }
    }
}
