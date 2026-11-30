pub mod admin;
pub mod assignment;
pub mod call_stats;
pub mod ffi;
pub mod group_lag_cache;
pub mod keyed_cache;
pub mod publish;
pub mod registry;
pub mod sampler;
pub mod single_flight;
pub mod snapshot;

use crate::config::ClusterConfig;
use crate::message::schema_registry::SchemaRegistry;
use rdkafka::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaResult;
use serde::Serialize;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

pub const ADMIN_TIMEOUT: Duration = Duration::from_secs(10);
/// Wide enough for an idle connection to be rebuilt first (TCP + TLS + SASL
/// over the WAN), which a 2s budget was not: the remote clusters then missed
/// about one probe in 300 while perfectly healthy (measured 2026-11-05).
pub const HEALTH_TIMEOUT: Duration = Duration::from_secs(5);
/// A watermark this old is useless to every caller, so it is not worth
/// remembering: the head has moved on.
pub const WATERMARK_HORIZON_MS: i64 = 60_000;

/// A detail page nobody has opened for this long is forgotten.
pub const DETAIL_HORIZON_MS: i64 = 600_000;
/// Just under the detail pages' 10s poll.
pub const DETAIL_TTL_MS: i64 = 8_000;

/// How long one read may spend draining a client's tally queue. A time budget
/// rather than a count: a queue left unread for hours holds thousands of
/// tallies, and a count cap made a read return hours-old counts while looking
/// perfectly healthy — several reads were needed before the numbers meant
/// anything. `sampled_at` still discloses whatever staleness is left.
const MAX_TALLY_DRAIN: std::time::Duration = std::time::Duration::from_millis(50);

/// Deliberately SHORT next to the other snapshots: health is the cheapest
/// call we make (one DescribeCluster) and the one users most need current, so
/// this window only exists to collapse simultaneous polls from several tabs —
/// never to delay noticing that a cluster went down.
pub const HEALTH_TTL_MS: i64 = 2_000;

/// Consecutive health-check failures before probing whether a freshly built
/// client can reach the cluster the resident one cannot.
pub const RECOVERY_THRESHOLD: u32 = 2;

pub fn build_client_config(cfg: &ClusterConfig) -> ClientConfig {
    let mut cc = ClientConfig::new();
    cc.set("bootstrap.servers", &cfg.bootstrap);
    cc.set("allow.auto.create.topics", "false");
    cc.set("socket.keepalive.enable", "true");
    if cfg.broker_call_stats_ms > 0 {
        cc.set(
            "statistics.interval.ms",
            cfg.broker_call_stats_ms.to_string(),
        );
    }
    match &cfg.sasl {
        None => {
            cc.set("security.protocol", "plaintext");
        }
        Some(s) => {
            cc.set(
                "security.protocol",
                if s.tls { "sasl_ssl" } else { "sasl_plaintext" },
            );
            cc.set("sasl.mechanism", s.mechanism.name());
            cc.set("sasl.username", &s.username);
            cc.set("sasl.password", &s.password);
        }
    }
    cc
}

pub struct ClusterHandle {
    pub name: String,
    pub config: ClusterConfig,
    pub sampler: Arc<sampler::SamplerStore>,
    /// One throughput sample per topic at a time, and one lag refresh per
    /// (topic, group) at a time: concurrent pollers wait for the in-flight
    /// refresh instead of duplicating it (owner design 2026-08-19).
    pub sampler_flight: single_flight::SingleFlight<String>,
    /// One group's lag rows across every topic it reads — ONE entry per group,
    /// serving every view: the consumers list sums it, a topic's tab filters
    /// it, the group's page shows it whole (owner ruling 2026-08-20). The
    /// stored value is a commits/heads PAIR sampled together, so a cached row
    /// is old but never wrong. Freshness is the reader's policy — see
    /// `group_lag_cache::commits_ttl`.
    pub group_lag: keyed_cache::KeyedCache<String, Arc<group_lag_cache::LagSnapshot>>,
    pub commits_flight: single_flight::SingleFlight<String>,
    /// Deliberately NOT behind an `Arc`, unlike the caches above: the value is
    /// eight bytes, so a pointer plus an allocation would cost more than the
    /// copy it saves.
    /// Every partition's high watermark, shared by the four call sites that
    /// need one (partitions tab, messages window, throughput sampling, lag).
    /// Each reader brings its own freshness policy — see `admin::Watermarks`.
    pub watermarks: keyed_cache::KeyedCache<(String, i32), i64>,
    /// Whole-response snapshots shared by every tab for a few seconds, so tab
    /// count stops multiplying broker calls (owner design 2026-08-19).
    pub topics_snapshot: snapshot::SnapshotCache<Arc<admin::TopicList>>,
    pub overview_snapshot: snapshot::SnapshotCache<Arc<admin::Overview>>,
    pub groups_snapshot: snapshot::SnapshotCache<Arc<admin::GroupRoster>>,
    pub health_snapshot: snapshot::SnapshotCache<ClusterHealth>,
    pub snapshot_flight: single_flight::SingleFlight<&'static str>,
    /// Per-entity answers: one topic's partitions+config, one group's detail.
    /// Keyed, because a single slot would serve one topic's data under
    /// another's name (owner ruling 2026-08-20).
    pub topic_detail_cache: keyed_cache::KeyedCache<String, Arc<admin::TopicDetail>>,
    pub group_detail_cache: keyed_cache::KeyedCache<String, Arc<admin::GroupDetail>>,
    pub detail_flight: Arc<single_flight::SingleFlight<(&'static str, String)>>,
    /// One group as its coordinator describes it: state, protocol, members and
    /// the partitions each owns. Costs a request per group, so it is read for
    /// the rows on screen only — and shared, so the list, a topic's activity
    /// tab and the group's own page never ask twice.
    pub group_description: keyed_cache::KeyedCache<String, Arc<ffi::GroupDescription>>,
    pub describe_flight: single_flight::SingleFlight<String>,
    pub schema_registry: Option<Arc<SchemaRegistry>>,
    consumer: RwLock<Arc<BaseConsumer<call_stats::StatsContext>>>,
    /// What librdkafka counted itself sending, per broker and per API. Empty
    /// unless a stats interval is configured.
    pub call_stats: Arc<call_stats::CallStats>,
    pub read_pool: Arc<crate::kafka::ReadPool>,
    /// Test-only tallies of the per-group broker reads this handle made. On
    /// the handle rather than in a global, so concurrent tests sharing a
    /// broker cannot read each other's traffic.
    #[doc(hidden)]
    pub offset_fetches: std::sync::Mutex<std::collections::HashMap<(String, String), u64>>,
    #[doc(hidden)]
    pub watermark_fetches: std::sync::Mutex<std::collections::HashMap<(String, String), u64>>,
    pub(crate) health_failures: AtomicU32,
    pub(crate) probe_in_flight: AtomicBool,
}

impl std::fmt::Debug for ClusterHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterHandle")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Serialize, PartialEq, Clone)]
#[serde(rename_all = "lowercase")]
pub enum HealthStatus {
    Healthy,
    Unreachable,
}

#[derive(Debug, Serialize, Clone)]
pub struct ClusterHealth {
    pub status: HealthStatus,
    pub broker_count: Option<usize>,
    pub error: Option<String>,
    /// Carried by the same DescribeCluster that answers the health question,
    /// so the overview can show it without a call of its own. Not part of the
    /// clusters list payload.
    #[serde(skip)]
    pub authorized_operations: Option<Vec<String>>,
}

impl ClusterHealth {
    fn unreachable(error: String) -> Self {
        ClusterHealth {
            status: HealthStatus::Unreachable,
            broker_count: None,
            error: Some(error),
            authorized_operations: None,
        }
    }
}

impl ClusterHandle {
    pub fn connect(config: ClusterConfig) -> KafkaResult<Self> {
        let cc = build_client_config(&config);
        let call_stats = Arc::new(call_stats::CallStats::default());
        let consumer: BaseConsumer<_> = cc.create_with_context(call_stats::StatsContext::new(
            call_stats.clone(),
            call_stats::CONSUMER,
        ))?;
        let schema_registry = config
            .schema_registry
            .as_ref()
            .map(|sr| Arc::new(SchemaRegistry::new(&sr.url)));
        let read_pool = crate::kafka::ReadPool::new(config.clone(), call_stats.clone());
        Ok(Self {
            name: config.name.clone(),
            config,
            sampler: Arc::new(sampler::SamplerStore::new()),
            sampler_flight: single_flight::SingleFlight::new(),
            group_lag: keyed_cache::KeyedCache::new(group_lag_cache::EVICT_AGE_MS),
            commits_flight: single_flight::SingleFlight::new(),
            watermarks: keyed_cache::KeyedCache::new(WATERMARK_HORIZON_MS),
            topics_snapshot: snapshot::SnapshotCache::new(),
            overview_snapshot: snapshot::SnapshotCache::new(),
            groups_snapshot: snapshot::SnapshotCache::new(),
            health_snapshot: snapshot::SnapshotCache::new(),
            snapshot_flight: single_flight::SingleFlight::new(),
            topic_detail_cache: keyed_cache::KeyedCache::new(DETAIL_HORIZON_MS),
            group_detail_cache: keyed_cache::KeyedCache::new(DETAIL_HORIZON_MS),
            group_description: keyed_cache::KeyedCache::new(DETAIL_HORIZON_MS),
            describe_flight: single_flight::SingleFlight::new(),
            detail_flight: Arc::new(single_flight::SingleFlight::new()),
            schema_registry,
            consumer: RwLock::new(Arc::new(consumer)),
            call_stats,
            read_pool,
            offset_fetches: std::sync::Mutex::new(std::collections::HashMap::new()),
            watermark_fetches: std::sync::Mutex::new(std::collections::HashMap::new()),
            health_failures: AtomicU32::new(0),
            probe_in_flight: AtomicBool::new(false),
        })
    }

    /// How many times this handle read a group's committed offsets under
    /// `scope` (`"*"` cluster-wide, or a topic name). Test hook.
    #[doc(hidden)]
    pub fn offset_fetch_count(&self, scope: &str, group: &str) -> u64 {
        admin::count_of(&self.offset_fetches, scope, group)
    }

    /// How many times this handle read `topic`'s watermarks for `caller`.
    /// Test hook.
    #[doc(hidden)]
    pub fn watermark_fetch_count(&self, caller: &str, topic: &str) -> u64 {
        admin::count_of(&self.watermark_fetches, caller, topic)
    }

    /// Delivers any tally librdkafka has queued for the resident consumer.
    /// Worth calling only when a report is about to be read — nothing polls
    /// on a timer, so an idle Arne does no work here at all.
    ///
    /// There is one resident client and every call goes through it, so this
    /// tally is the whole picture — see `call_stats`' own note.
    ///
    /// Safe against message reads: the resident consumer never holds an
    /// assignment (`message::fetch`/`tail` build their own), so this can
    /// consume nothing.
    pub fn serve_client_events(&self) {
        let consumer = self.consumer();
        // One poll consumes ONE queued event, and tallies queue up between
        // reads — polling once would read the client's oldest, not its latest.
        // Drain until a poll delivers no further tally, bounded so a long-idle
        // queue cannot turn one request into unbounded work.
        let mut seen = self.call_stats.recorded();
        let until = std::time::Instant::now() + MAX_TALLY_DRAIN;
        loop {
            let _ = consumer.poll(std::time::Duration::ZERO);
            let now = self.call_stats.recorded();
            if now == seen || std::time::Instant::now() >= until {
                break;
            }
            seen = now;
        }
    }

    pub fn consumer(&self) -> Arc<BaseConsumer<call_stats::StatsContext>> {
        self.consumer
            .read()
            .expect("consumer lock poisoned")
            .clone()
    }

    fn swap_clients(&self, consumer: BaseConsumer<call_stats::StatsContext>) {
        // The counts belong to the outgoing clients and restart at zero.
        self.call_stats.client_replaced();
        let old = std::mem::replace(
            &mut *self.consumer.write().expect("consumer lock poisoned"),
            Arc::new(consumer),
        );
        // Dropped here, after the lock is released: rd_kafka_destroy can
        // stall, and it must never run while readers block on the lock.
        drop(old);
    }

    /// Test hook: rebuild the resident client pair against a different
    /// bootstrap while `self.config` keeps the real one — simulates a stale
    /// resident client over a healthy path (the wedge this module heals).
    #[doc(hidden)]
    pub fn replace_clients_with_bootstrap(&self, bootstrap: &str) -> KafkaResult<()> {
        let mut cfg = self.config.clone();
        cfg.bootstrap = bootstrap.to_string();
        let cc = build_client_config(&cfg);
        let consumer: BaseConsumer<_> = cc.create_with_context(call_stats::StatsContext::new(
            self.call_stats.clone(),
            call_stats::CONSUMER,
        ))?;
        self.swap_clients(consumer);
        Ok(())
    }

    /// DescribeCluster, not metadata (owner ruling 2026-08-19): the nav polls
    /// this for every cluster every 10s, and `fetch_metadata(None)` answers
    /// "is it up, how many brokers" by shipping every partition of every
    /// topic — megabytes on a large cluster, for a dot and a number.
    ///
    /// Stale-while-revalidate (owner ruling 2026-08-25): a known reading —
    /// however stale — is served instantly WITH its sample time, and a stale
    /// one triggers the refresh BEHIND the response instead of in front of
    /// it. Before this, one dead cluster's probe (2s timeout, plus the
    /// self-heal's second attempt) held every healthy cluster's status
    /// hostage for ~4s on every sidebar poll. Only the first request after
    /// boot, when nothing is known yet, still waits for a probe — "no
    /// answer yet" is the one thing we refuse to fabricate. Refresh stays
    /// demand-driven: nothing polls a cluster nobody is asking about.
    pub async fn health(self: &Arc<Self>) -> (ClusterHealth, i64) {
        if let Some((health, as_of)) = self.health_snapshot.any_with_ts() {
            if crate::util::now_ms() - as_of >= HEALTH_TTL_MS {
                self.refresh_health_in_background();
            }
            return (health, as_of);
        }
        let this = self.clone();
        // Shared across tabs: the nav polls every cluster every 10s from every
        // open tab, and the answer is identical for all of them.
        let res = tokio::task::spawn_blocking(move || {
            snapshot::cached_or_refresh(
                &this.health_snapshot,
                &this.snapshot_flight,
                "health",
                HEALTH_TTL_MS,
                || Ok(this.health_blocking()),
            )
        })
        .await;
        let health = match res {
            Ok(Ok(health)) => health,
            Ok(Err(e)) => ClusterHealth {
                status: HealthStatus::Unreachable,
                broker_count: None,
                error: Some(e.message),
                authorized_operations: None,
            },
            Err(e) => ClusterHealth {
                status: HealthStatus::Unreachable,
                broker_count: None,
                error: Some(e.to_string()),
                authorized_operations: None,
            },
        };
        // The cache stamped the probe when it stored it; a probe that never
        // reached the cache (the error arms above) is stamped as of now.
        let as_of = self
            .health_snapshot
            .any_with_ts()
            .map(|(_, at)| at)
            .unwrap_or_else(crate::util::now_ms);
        (health, as_of)
    }

    /// One background probe, deduplicated by the same single-flight the
    /// inline path uses: however many stale readers pile up in one poll
    /// cycle, the brokers see one DescribeCluster.
    fn refresh_health_in_background(self: &Arc<Self>) {
        let this = self.clone();
        tokio::spawn(async move {
            let _ = tokio::task::spawn_blocking(move || {
                snapshot::cached_or_refresh(
                    &this.health_snapshot,
                    &this.snapshot_flight,
                    "health",
                    HEALTH_TTL_MS,
                    || Ok(this.health_blocking()),
                )
            })
            .await;
        });
    }

    /// Infallible by design: "unreachable" IS the answer, and the snapshot
    /// above caches that answer like any other.
    ///
    /// Public as a test hook so the self-heal mechanism can be exercised
    /// probe-by-probe, below the shared snapshot.
    #[doc(hidden)]
    pub fn health_blocking(&self) -> ClusterHealth {
        self.probe_health(HEALTH_TIMEOUT)
    }

    /// The budget is a parameter so a test against a dead endpoint, which
    /// always waits the whole of it, can keep the suite fast.
    #[doc(hidden)]
    pub fn probe_health(&self, timeout: Duration) -> ClusterHealth {
        match ffi::describe_cluster_blocking(self, timeout) {
            Ok(described) => {
                self.reset_shared_failures();
                ClusterHealth {
                    status: HealthStatus::Healthy,
                    broker_count: Some(described.brokers.len()),
                    error: None,
                    authorized_operations: described.authorized_operations,
                }
            }
            Err(e) => {
                tracing::warn!(cluster = %self.name, error = %e.message, "health probe missed");
                let misses = self.record_shared_failure();
                // One miss after a healthy reading is a slow round trip until
                // proven otherwise: the reading stands, with the miss on it.
                if misses < RECOVERY_THRESHOLD {
                    let last_good = self
                        .health_snapshot
                        .any_with_ts()
                        .filter(|(last, _)| last.status == HealthStatus::Healthy);
                    return match last_good {
                        Some((last, _)) => ClusterHealth {
                            error: Some(format!("last probe missed: {}", e.message)),
                            ..last
                        },
                        None => self.paint_unreachable(e.message),
                    };
                }
                match self.try_recover(timeout) {
                    // A fresh client reached the cluster the resident one could not.
                    Some(brokers) => ClusterHealth {
                        status: HealthStatus::Healthy,
                        broker_count: Some(brokers),
                        error: None,
                        authorized_operations: None,
                    },
                    None => self.paint_unreachable(e.message),
                }
            }
        }
    }

    /// The one line an operator greps for: the misses are logged one by one,
    /// this is the moment they add up to a red dot.
    fn paint_unreachable(&self, message: String) -> ClusterHealth {
        tracing::warn!(cluster = %self.name, error = %message, "cluster unreachable");
        ClusterHealth::unreachable(message)
    }

    /// Record one failed shared-client operation; returns the new consecutive
    /// count. Saturating: wraparound would silently skip a recovery cycle,
    /// saturation just keeps probing at every subsequent check.
    pub(crate) fn record_shared_failure(&self) -> u32 {
        self.health_failures
            .update(Ordering::SeqCst, Ordering::SeqCst, |n| n.saturating_add(1))
            .saturating_add(1)
    }

    pub(crate) fn reset_shared_failures(&self) {
        self.health_failures.store(0, Ordering::SeqCst);
    }

    /// The resident client keeps failing; find out whether the path itself is
    /// dead or only the client is. Build a fresh pair from config, probe it, and
    /// swap it in ONLY on a successful probe — so recovery can never mask a real
    /// outage. Single-flight; runs on the blocking pool (caller is inside
    /// spawn_blocking). Returns the fresh broker count when it healed.
    fn try_recover(&self, timeout: Duration) -> Option<usize> {
        if self
            .probe_in_flight
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return None;
        }
        // Guarantees the flag is released on every exit path, including an
        // unwinding panic inside the closure below (e.g. a poisoned lock in
        // `swap_clients`) — without it, a panic here would latch
        // `probe_in_flight` at `true` forever, silently disabling self-heal.
        let _guard = ProbeGuard(&self.probe_in_flight);
        let cc = build_client_config(&self.config);
        let consumer: BaseConsumer<call_stats::StatsContext> = cc
            .create_with_context(call_stats::StatsContext::new(
                self.call_stats.clone(),
                call_stats::CONSUMER,
            ))
            .ok()?;
        let brokers = consumer.fetch_metadata(None, timeout).ok()?.brokers().len();
        self.swap_clients(consumer);
        self.health_failures.store(0, Ordering::SeqCst);
        tracing::warn!(cluster = %self.name, "stale kafka connection replaced with a fresh one");
        Some(brokers)
    }
}

/// Releases `probe_in_flight` when dropped — on a normal return, an early
/// `?` bailout, or an unwinding panic alike, so a single-flight probe can
/// never be left permanently latched.
struct ProbeGuard<'a>(&'a AtomicBool);

impl Drop for ProbeGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{ClusterConfig, SaslConfig, SaslMechanism};

    fn base(name: &str) -> ClusterConfig {
        ClusterConfig {
            name: name.into(),
            bootstrap: "b:9092".into(),
            sasl: None,
            schema_registry: None,
            actions: Default::default(),
            broker_call_stats_ms: 0,
        }
    }

    fn base_with_bootstrap(bootstrap: &str) -> ClusterConfig {
        ClusterConfig {
            name: "a".into(),
            bootstrap: bootstrap.into(),
            sasl: None,
            schema_registry: None,
            actions: Default::default(),
            broker_call_stats_ms: 0,
        }
    }

    #[test]
    fn plaintext_when_no_sasl() {
        let cc = build_client_config(&base("a"));
        assert_eq!(cc.get("bootstrap.servers"), Some("b:9092"));
        assert_eq!(cc.get("security.protocol"), Some("plaintext"));
        assert_eq!(cc.get("allow.auto.create.topics"), Some("false"));
    }

    #[test]
    fn sasl_scram_over_tls() {
        let mut cfg = base("a");
        cfg.sasl = Some(SaslConfig {
            mechanism: SaslMechanism::ScramSha512,
            username: "u".into(),
            password: "p".into(),
            tls: true,
        });
        let cc = build_client_config(&cfg);
        assert_eq!(cc.get("security.protocol"), Some("sasl_ssl"));
        assert_eq!(cc.get("sasl.mechanism"), Some("SCRAM-SHA-512"));
        assert_eq!(cc.get("sasl.username"), Some("u"));
        assert_eq!(cc.get("sasl.password"), Some("p"));
    }

    #[test]
    fn sasl_plain_without_tls() {
        let mut cfg = base("a");
        cfg.sasl = Some(SaslConfig {
            mechanism: SaslMechanism::Plain,
            username: "u".into(),
            password: "p".into(),
            tls: false,
        });
        let cc = build_client_config(&cfg);
        assert_eq!(cc.get("security.protocol"), Some("sasl_plaintext"));
        assert_eq!(cc.get("sasl.mechanism"), Some("PLAIN"));
    }

    #[test]
    fn keepalive_enabled_on_every_client() {
        let cc = build_client_config(&base("a"));
        assert_eq!(cc.get("socket.keepalive.enable"), Some("true"));
    }

    #[test]
    fn swap_replaces_client_identity() {
        let handle = ClusterHandle::connect(base("a")).expect("lazy create");
        let before = handle.consumer();
        handle
            .replace_clients_with_bootstrap("127.0.0.1:1")
            .expect("lazy create");
        let after = handle.consumer();
        assert!(
            !Arc::ptr_eq(&before, &after),
            "swap must install a new client"
        );
        // the old Arc is still usable by in-flight work
        let _still_alive: &BaseConsumer<call_stats::StatsContext> = &before;
    }

    #[test]
    fn concurrent_probe_is_single_flight() {
        let handle = ClusterHandle::connect(base("a")).expect("lazy create");
        handle
            .probe_in_flight
            .store(true, std::sync::atomic::Ordering::SeqCst);
        // a probe already in flight => try_recover declines immediately
        assert_eq!(handle.try_recover(Duration::from_millis(300)), None);
    }

    /// Owner ruling 2026-08-25: `/api/clusters` must never block behind a
    /// probe when it already knows an answer — a dead cluster's 4s probe was
    /// holding every healthy cluster's status hostage. A cached reading,
    /// however stale, is served instantly WITH its own age (`as_of`); the
    /// refresh happens behind the response, not in front of it.
    #[tokio::test]
    async fn stale_health_snapshot_answers_instantly_and_carries_its_age() {
        let handle =
            Arc::new(ClusterHandle::connect(base_with_bootstrap("127.0.0.1:1")).expect("lazy"));
        let seeded = ClusterHealth {
            status: HealthStatus::Healthy,
            broker_count: Some(3),
            error: None,
            authorized_operations: None,
        };
        let seeded_at = crate::util::now_ms() - 60_000; // long stale
        handle.health_snapshot.put(seeded.clone(), seeded_at);

        let t0 = std::time::Instant::now();
        let (health, as_of) = handle.health().await;
        assert!(
            t0.elapsed() < std::time::Duration::from_millis(500),
            "a cached reading must be served without waiting for a probe: took {:?}",
            t0.elapsed()
        );
        assert_eq!(health.status, HealthStatus::Healthy);
        assert_eq!(health.broker_count, Some(3));
        assert_eq!(
            as_of, seeded_at,
            "the reading states its own sample time, never a fresher one"
        );
    }

    #[test]
    fn failed_probe_releases_guard_and_keeps_resident_client() {
        // config points at a dead endpoint: probe must fail, not swap
        let handle =
            ClusterHandle::connect(base_with_bootstrap("127.0.0.1:1")).expect("lazy create");
        let before = handle.consumer();
        assert_eq!(
            handle.try_recover(Duration::from_millis(300)),
            None,
            "probe against a dead endpoint must not heal"
        );
        assert!(
            !handle
                .probe_in_flight
                .load(std::sync::atomic::Ordering::SeqCst),
            "guard must be released after a failed probe"
        );
        assert!(
            Arc::ptr_eq(&before, &handle.consumer()),
            "failed probe must not swap the resident client"
        );
    }

    #[test]
    fn failure_counter_saturates_instead_of_wrapping() {
        let handle = ClusterHandle::connect(base("a")).expect("lazy create");
        handle
            .health_failures
            .store(u32::MAX, std::sync::atomic::Ordering::SeqCst);
        // would panic (debug) or wrap to 0 (release) with a plain fetch_add + 1
        assert_eq!(handle.record_shared_failure(), u32::MAX);
        handle.reset_shared_failures();
        assert_eq!(handle.record_shared_failure(), 1);
    }

    #[test]
    fn concurrent_failures_each_get_their_own_count() {
        let handle = ClusterHandle::connect(base("a")).expect("lazy create");
        let recorders = 8;
        let failures_per_recorder = 500;
        let mut counts: Vec<u32> = std::thread::scope(|scope| {
            let running: Vec<_> = (0..recorders)
                .map(|_| {
                    scope.spawn(|| {
                        (0..failures_per_recorder)
                            .map(|_| handle.record_shared_failure())
                            .collect::<Vec<u32>>()
                    })
                })
                .collect();
            running
                .into_iter()
                .flat_map(|recorder| recorder.join().expect("recorder finished"))
                .collect()
        });
        counts.sort_unstable();
        let every_count_once: Vec<u32> = (1..=recorders * failures_per_recorder).collect();
        assert_eq!(counts, every_count_once);
    }

    /// Owner ruling 2026-11-04: one missed probe must not paint a cluster red
    /// that answered a moment ago — the dot was flashing on single slow round
    /// trips. The last healthy reading stands, with the miss stated on it.
    #[test]
    fn a_first_missed_probe_keeps_the_last_healthy_reading_and_says_so() {
        let handle =
            ClusterHandle::connect(base_with_bootstrap("127.0.0.1:1")).expect("lazy create");
        handle.health_snapshot.put(
            ClusterHealth {
                status: HealthStatus::Healthy,
                broker_count: Some(3),
                error: None,
                authorized_operations: None,
            },
            crate::util::now_ms(),
        );
        let health = handle.probe_health(Duration::from_millis(300));
        assert_eq!(health.status, HealthStatus::Healthy);
        assert_eq!(health.broker_count, Some(3));
        let error = health.error.expect("the miss is stated, never hidden");
        assert!(error.starts_with("last probe missed: "), "{error}");
        assert_eq!(
            handle
                .health_failures
                .load(std::sync::atomic::Ordering::SeqCst),
            1
        );
    }

    /// The second consecutive miss is the real signal: reconnect is tried and,
    /// failing that, the cluster is unreachable — a 20s reaction, not 10s.
    #[test]
    fn a_second_missed_probe_is_unreachable() {
        let handle =
            ClusterHandle::connect(base_with_bootstrap("127.0.0.1:1")).expect("lazy create");
        handle.health_snapshot.put(
            ClusterHealth {
                status: HealthStatus::Healthy,
                broker_count: Some(3),
                error: None,
                authorized_operations: None,
            },
            crate::util::now_ms(),
        );
        handle.record_shared_failure();
        let health = handle.probe_health(Duration::from_millis(300));
        assert_eq!(health.status, HealthStatus::Unreachable);
        assert_eq!(health.broker_count, None);
    }

    #[test]
    fn shared_failures_probe_only_at_threshold() {
        // config points at a dead endpoint: probes can never heal, so the only
        // observable difference between "no probe" and "failed probe" is time —
        // and the counter/identity assertions below.
        let handle =
            ClusterHandle::connect(base_with_bootstrap("127.0.0.1:1")).expect("lazy create");
        let before = handle.consumer();
        // below threshold: counted, no heal
        assert_eq!(handle.record_shared_failure(), 1);
        // at threshold: probe runs (bounded by HEALTH_TIMEOUT), fails against the
        // dead endpoint, stays honest — no swap, guard released
        assert_eq!(handle.record_shared_failure(), RECOVERY_THRESHOLD);
        assert_eq!(handle.try_recover(Duration::from_millis(300)), None);
        assert!(
            !handle
                .probe_in_flight
                .load(std::sync::atomic::Ordering::SeqCst)
        );
        assert!(Arc::ptr_eq(&before, &handle.consumer()));
    }

    /// Owner ruling 2026-11-05: the remote clusters miss a 2s probe about once
    /// in 300 polls, nearly always "waiting for controller: timed out" — a
    /// connection closed for idleness being rebuilt (TCP + TLS + SASL over the
    /// WAN) before the request can go out. The budget must cover that
    /// handshake, or an idle cluster looks sick.
    #[test]
    fn the_health_probe_budget_covers_a_wan_reconnect_handshake() {
        assert!(
            HEALTH_TIMEOUT >= Duration::from_secs(5),
            "a 2s budget painted idle-but-healthy clusters red: {HEALTH_TIMEOUT:?}"
        );
    }

    /// The log only ever said "probe missed"; the reds had to be inferred from
    /// the gaps between misses. The moment a cluster is painted unreachable is
    /// the one line an operator greps for, so it is stated with its reason.
    #[test]
    fn painting_a_cluster_unreachable_is_logged_with_its_reason() {
        let handle =
            ClusterHandle::connect(base_with_bootstrap("127.0.0.1:1")).expect("lazy create");
        handle.health_snapshot.put(
            ClusterHealth {
                status: HealthStatus::Healthy,
                broker_count: Some(3),
                error: None,
                authorized_operations: None,
            },
            crate::util::now_ms(),
        );
        handle.record_shared_failure();
        let log = capture_log(|| handle.probe_health(Duration::from_millis(300)));
        let painted: Vec<&str> = log
            .lines()
            .filter(|l| l.contains("cluster unreachable"))
            .collect();
        assert_eq!(painted.len(), 1, "exactly one red line:\n{log}");
        assert!(painted[0].contains("cluster=a"), "{}", painted[0]);
        assert!(
            painted[0].contains("error=describe cluster"),
            "{}",
            painted[0]
        );
    }

    /// Everything the closure logs, rendered as the binary would render it.
    ///
    /// One global subscriber for the whole test binary, writing to a sink the
    /// capturing thread owns. A scoped subscriber cannot do this job under a
    /// parallel suite: tracing caches each call site's interest the first
    /// time any thread hits it, and a thread without the scoped subscriber
    /// caches "never" — which then sticks for the thread that has it.
    fn capture_log<T>(f: impl FnOnce() -> T) -> String {
        thread_local! {
            static SINK: std::cell::RefCell<Option<Arc<std::sync::Mutex<Vec<u8>>>>> =
                const { std::cell::RefCell::new(None) };
        }
        struct ThreadSink;
        impl std::io::Write for ThreadSink {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                SINK.with(|sink| {
                    if let Some(bytes) = sink.borrow().as_ref() {
                        bytes.lock().unwrap().extend_from_slice(buf);
                    }
                });
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        static INSTALL: std::sync::Once = std::sync::Once::new();
        INSTALL.call_once(|| {
            tracing::subscriber::set_global_default(
                tracing_subscriber::fmt()
                    .with_ansi(false)
                    .with_writer(|| ThreadSink)
                    .finish(),
            )
            .expect("the test binary installs exactly one subscriber");
        });
        let bytes = Arc::new(std::sync::Mutex::new(Vec::new()));
        SINK.with(|sink| *sink.borrow_mut() = Some(bytes.clone()));
        f();
        SINK.with(|sink| *sink.borrow_mut() = None);
        let bytes = bytes.lock().unwrap();
        String::from_utf8_lossy(&bytes).into_owned()
    }
}
