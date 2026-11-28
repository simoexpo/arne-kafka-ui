use super::range::PartitionRange;
use super::schema_registry::SchemaRegistry;
use super::{HeaderOut, MessageOut, decode};
use crate::cluster::{ADMIN_TIMEOUT, ClusterHandle, build_client_config, ffi, throwaway_group_id};
use crate::config::ClusterConfig;
use crate::error::ApiError;
use rdkafka::Offset;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::{BorrowedMessage, Headers, Message};
use rdkafka::topic_partition_list::TopicPartitionList;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

/// Per-topic count of real (non-trivial) `fetch_ranges_blocking` calls —
/// i.e. calls that actually built a `BaseConsumer`, not the early-return for
/// an already-empty range set. Read only by tests: a client-disconnect
/// integration test proves a cancelled scan stops minting fresh consumers
/// rather than spinning forever (the "no zombie scans" guarantee). Scoped
/// per-topic (not a single global count) so it stays meaningful even when
/// other tests' fetches run concurrently against the shared test broker.
/// One counter bump per broker round trip is noise next to the round trip
/// itself, so this compiles unconditionally.
static FETCH_CALLS: OnceLock<Mutex<HashMap<String, u64>>> = OnceLock::new();

fn record_fetch_call(topic: &str) {
    let calls = FETCH_CALLS.get_or_init(|| Mutex::new(HashMap::new()));
    *calls.lock().unwrap().entry(topic.to_string()).or_insert(0) += 1;
}

pub fn fetch_call_count(topic: &str) -> u64 {
    FETCH_CALLS
        .get()
        .and_then(|m| m.lock().unwrap().get(topic).copied())
        .unwrap_or(0)
}

/// Per-topic count of `BaseConsumer` builds for message fetching — distinct
/// from `FETCH_CALLS` (broker round trips): one page makes a fetch call per
/// chunk but must pay the consumer's connection/TLS/SASL setup only once.
/// Read only by tests.
static CONSUMER_MINTS: OnceLock<Mutex<HashMap<String, u64>>> = OnceLock::new();

fn record_consumer_mint(topic: &str) {
    let mints = CONSUMER_MINTS.get_or_init(|| Mutex::new(HashMap::new()));
    *mints.lock().unwrap().entry(topic.to_string()).or_insert(0) += 1;
}

pub fn consumer_mint_count(topic: &str) -> u64 {
    CONSUMER_MINTS
        .get()
        .and_then(|m| m.lock().unwrap().get(topic).copied())
        .unwrap_or(0)
}

/// Hard wall-clock bound on one `fetch_ranges_blocking` call — unrelated to
/// `cluster::ADMIN_TIMEOUT` (same value today, coincidentally); this one
/// bounds a single poll loop's real time, not one Kafka admin RPC.
const FETCH_DEADLINE: Duration = Duration::from_secs(10);

#[derive(Debug)]
pub struct RawRecord {
    pub partition: i32,
    pub offset: i64,
    pub timestamp_ms: Option<i64>,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub headers: Vec<(String, Vec<u8>)>,
}

impl RawRecord {
    /// Builds a `RawRecord` from a borrowed rdkafka message — the one place
    /// that maps headers/timestamp/key/value, shared by every poll loop that
    /// reads real messages (this module's own scan loop below, and
    /// `tail::run_consumer_blocking`).
    pub fn from_borrowed(msg: &BorrowedMessage) -> Self {
        let headers = msg
            .headers()
            .map(|hs| {
                hs.iter()
                    .map(|h| (h.key.to_string(), h.value.unwrap_or_default().to_vec()))
                    .collect()
            })
            .unwrap_or_default();
        RawRecord {
            partition: msg.partition(),
            offset: msg.offset(),
            timestamp_ms: msg.timestamp().to_millis(),
            key: msg.key().map(<[u8]>::to_vec),
            value: msg.payload().map(<[u8]>::to_vec),
            headers,
        }
    }
}

/// Fetches fresh per-partition low/high watermarks for `topic`. The single
/// implementation of "ask Kafka for a topic's current bounds", shared by
/// every caller that needs them, so no call site can drift into its own
/// copy. `api::messages` calls it once per timeline request and hands the
/// result to `message::timeline::run_page`, which never re-reads it
/// mid-page.
pub fn watermarks_blocking(
    handle: &ClusterHandle,
    topic: &str,
) -> Result<Vec<(i32, i64, i64)>, ApiError> {
    let md = handle
        .consumer()
        .fetch_metadata(Some(topic), ADMIN_TIMEOUT)
        .map_err(|e| crate::error::from_kafka(&handle.name, "fetch metadata", &e))?;
    let t = md
        .topics()
        .iter()
        .find(|t| t.name() == topic && !t.partitions().is_empty())
        .ok_or_else(|| ApiError::topic_not_found(&handle.name, topic))?;
    // Two batched ListOffsets for the topic instead of a round trip per
    // partition (the messages tab pays this on every window fetch).
    let wanted: Vec<(String, i32)> = t
        .partitions()
        .iter()
        .map(|p| (topic.to_string(), p.id()))
        .collect();
    let lo = ffi::offsets_by_partition(handle, &wanted, ffi::OffsetSpec::Earliest, ADMIN_TIMEOUT)?;
    // A scan decides whether a partition is exhausted by comparing against the
    // head, so this caller cannot accept a cached one — a stale value would
    // change what it does, not merely what it shows. It still populates the
    // shared cache for readers that can.
    let mut heads = crate::cluster::admin::Watermarks::always_fresh(handle, "messages");
    heads.ensure(&wanted)?;
    let hi: std::collections::HashMap<i32, i64> = wanted
        .iter()
        .filter_map(|(t, p)| heads.get(t, *p).map(|v| (*p, v)))
        .collect();
    let mut wm = Vec::new();
    for p in t.partitions() {
        // A partition whose own entry failed is skipped rather than reported
        // with a bogus range: the window would silently mis-scan it.
        if let (Some(&lo), Some(&hi)) = (lo.get(&p.id()), hi.get(&p.id())) {
            wm.push((p.id(), lo, hi));
        }
    }
    Ok(wm)
}

/// Result of a bounded Kafka fetch: the records actually delivered, plus
/// which requested partitions were scanned to *completion* — i.e. the poll
/// loop reached that partition's target offset or `PartitionEOF`, as
/// opposed to stopping early because of this function's own deadline or
/// `cap`.
///
/// The distinction matters because Kafka topics legitimately have offset
/// holes that carry no message at all — transaction control records (a
/// committed transaction's own commit marker consumes a real offset,
/// typically the last one before the partition's high watermark),
/// aborted-transaction ranges, and compacted tombstones. A partition marked
/// complete had its *entire* requested range scanned, so any offsets in
/// that range absent from `records` are confirmed, legitimate holes — never
/// data that might still be sitting behind a slow poll. A partition *not*
/// marked complete stopped for an unknown reason (deadline, `cap`,
/// cancellation) and its gaps cannot be trusted the same way. `run_page`'s
/// short-read guard and its cursor advance both hinge on this flag.
#[derive(Debug)]
pub struct FetchOutcome {
    pub records: Vec<RawRecord>,
    pub complete: HashSet<i32>,
    /// The last transient broker error the poll loop saw, if any — so a
    /// deadline that expires after repeated errors can NAME them instead of
    /// reporting a bare timeout as if the cluster had simply been quiet.
    pub last_error: Option<String>,
}

/// A poll error no amount of waiting will fix, with its product-voice
/// message; `None` for anything genuinely transient (the deadline bounds
/// those, as before). Fatal means: retrying inside this fetch cannot
/// succeed, so the honest move is to stop immediately and say why —
/// swallowing an ACL refusal until the deadline expires reported "the
/// cluster didn't return new records" for a topic Kafka refused outright.
fn fatal_fetch_error(err: &rdkafka::error::KafkaError) -> Option<String> {
    use rdkafka::error::RDKafkaErrorCode as C;
    match err.rdkafka_error_code() {
        Some(C::TopicAuthorizationFailed) => {
            Some("Kafka refused to read this topic — authorization failed".into())
        }
        Some(C::GroupAuthorizationFailed) => {
            Some("Kafka refused this read — group authorization failed".into())
        }
        Some(C::ClusterAuthorizationFailed) => {
            Some("Kafka refused this read — cluster authorization failed".into())
        }
        Some(C::UnknownTopicOrPartition) | Some(C::UnknownTopic) | Some(C::UnknownPartition) => {
            Some("this topic no longer exists on the cluster".into())
        }
        _ => None,
    }
}

/// Scans the requested half-open `[start, end)` offset ranges, one poll
/// loop over a throwaway consumer assigned to all of them at once, and
/// returns what it delivered plus which partitions it finished (see
/// `FetchOutcome`).
///
/// Four independent bounds stop the loop, and only the first is about
/// having the data: every requested range is done; `FETCH_DEADLINE` wall
/// clock elapsed; `cap` records collected; or `cancelled` is set (a client
/// disconnect — honoring it here is what stops an in-flight scan instead of
/// leaving a zombie poll loop running). Stopping for any reason other than
/// finishing a partition's range simply leaves that partition out of
/// `complete`; it is never an error, and the caller decides what an
/// incomplete partition means.
pub fn fetch_ranges_blocking(
    cfg: &ClusterConfig,
    topic: &str,
    ranges: &[PartitionRange],
    cap: usize,
    cancelled: &AtomicBool,
) -> Result<FetchOutcome, ApiError> {
    FetchSession::new(cfg, topic)?.fetch_ranges(topic, ranges, cap, cancelled, &mut |_| {})
}

/// One fetch consumer, reusable across many `fetch_ranges` calls. A page's
/// scan is many chunks; the consumer's connection/TLS/SASL setup is
/// milliseconds on a LAN but seconds over a WAN, so it is paid ONCE here —
/// at session creation — and every chunk after the first rides the warm
/// connections. `assign` replaces the assignment (and purges the previous
/// one's queues) on each call, so consecutive windows never bleed into each
/// other; the per-record window guard below is the belt to that braces.
pub struct FetchSession {
    consumer: BaseConsumer,
    cluster: String,
    topic: String,
}

impl FetchSession {
    pub fn new(cfg: &ClusterConfig, topic: &str) -> Result<Self, ApiError> {
        record_consumer_mint(topic);
        let consumer: BaseConsumer = build_client_config(cfg)
            .set("group.id", throwaway_group_id("fetch"))
            .set("enable.auto.commit", "false")
            .set("enable.partition.eof", "true")
            // Every fetch here follows a successful metadata/watermark step,
            // so the topic exists — librdkafka's default 30s grace that
            // MASKS unknown-topic errors (waiting for metadata propagation)
            // only converts a crisp refusal into silence. 0 = surface it.
            .set("topic.metadata.propagation.max.ms", "0")
            .create()
            .map_err(|e| crate::error::from_kafka(&cfg.name, "create fetch consumer", &e))?;
        Ok(Self {
            consumer,
            cluster: cfg.name.clone(),
            topic: topic.to_string(),
        })
    }

    /// One bounded scan over `ranges` — see the free function's doc comment
    /// for the four stop conditions and completeness semantics; they are
    /// unchanged. `on_fetched` is called with the cumulative record count
    /// after every delivered record, so a caller can narrate a long fetch
    /// while it is still on the wire (the caller owns any throttling).
    pub fn fetch_ranges(
        &self,
        topic: &str,
        ranges: &[PartitionRange],
        cap: usize,
        cancelled: &AtomicBool,
        on_fetched: &mut dyn FnMut(u64),
    ) -> Result<FetchOutcome, ApiError> {
        // A partition whose requested range is already empty (start >= end —
        // e.g. an offset beyond the high watermark) has nothing to fetch and
        // is trivially complete: there's no ambiguity about what's in an
        // empty range.
        let trivially_complete: HashSet<i32> = ranges
            .iter()
            .filter(|r| r.start >= r.end)
            .map(|r| r.partition)
            .collect();
        // Ranges with start >= end have nothing to fetch — drop them before
        // assigning so the poll loop's `done` map only tracks partitions
        // that can actually terminate.
        let ranges: Vec<PartitionRange> =
            ranges.iter().filter(|r| r.start < r.end).cloned().collect();
        if ranges.is_empty() {
            return Ok(FetchOutcome {
                records: Vec::new(),
                complete: trivially_complete,
                last_error: None,
            });
        }
        record_fetch_call(topic);
        let mut tpl = TopicPartitionList::new();
        for r in &ranges {
            tpl.add_partition_offset(topic, r.partition, Offset::Offset(r.start))
                .map_err(|e| {
                    crate::error::from_kafka(&self.cluster, "assign partition offsets", &e)
                })?;
        }
        self.consumer
            .assign(&tpl)
            .map_err(|e| crate::error::from_kafka(&self.cluster, "assign partitions", &e))?;

        let starts: HashMap<i32, i64> = ranges.iter().map(|r| (r.partition, r.start)).collect();
        let targets: HashMap<i32, i64> = ranges.iter().map(|r| (r.partition, r.end)).collect();
        let mut done: HashMap<i32, bool> = ranges.iter().map(|r| (r.partition, false)).collect();
        let mut out = Vec::new();
        let mut last_error: Option<String> = None;
        let deadline = Instant::now() + FETCH_DEADLINE;

        while done.values().any(|d| !d)
            && Instant::now() < deadline
            && out.len() < cap
            // Honor the caller's cancellation flag, so a client-disconnect
            // (CancelOnDrop) actually stops an in-flight timeline scan
            // instead of only ever being read by whoever built the `Arc`
            // and nothing else.
            && !cancelled.load(Ordering::SeqCst)
        {
            match self.consumer.poll(Duration::from_millis(200)) {
                Some(Ok(msg)) => {
                    let p = msg.partition();
                    // Belt to `assign`'s queue purge: a record below this
                    // call's own window can only be a leftover from an
                    // earlier assignment — drop it, never deliver or let it
                    // steer completion.
                    if msg.offset() < starts[&p] {
                        continue;
                    }
                    let end = targets[&p];
                    if msg.offset() >= end {
                        done.insert(p, true);
                        continue;
                    }
                    let offset = msg.offset();
                    out.push(RawRecord::from_borrowed(&msg));
                    on_fetched(out.len() as u64);
                    if offset + 1 >= end {
                        done.insert(p, true);
                    }
                }
                Some(Err(rdkafka::error::KafkaError::PartitionEOF(p))) => {
                    done.insert(p, true);
                }
                Some(Err(e)) => {
                    if let Some(message) = fatal_fetch_error(&e) {
                        return Err(ApiError::broker_refused(&self.cluster, message));
                    }
                    last_error = Some(e.to_string()); // transient; deadline bounds us
                }
                None => {}
            }
        }
        let mut complete: HashSet<i32> = done
            .into_iter()
            .filter(|&(_, d)| d)
            .map(|(p, _)| p)
            .collect();
        complete.extend(trivially_complete);
        Ok(FetchOutcome {
            records: out,
            complete,
            last_error,
        })
    }
}

/// Fetches exactly one record at `(partition, offset)` — a bounded,
/// single-record read. This is how a forward offset-anchor jump resolves
/// the anchored message's own timestamp, so every OTHER partition can align
/// at that same moment (see `timeline::Anchor::OffsetForwardAligned`).
/// Deliberately built on `fetch_ranges_blocking`, so it inherits the same
/// consumer discipline every other fetch here has — throwaway consumer,
/// same internal deadline — rather than being a special unbounded path.
/// Returns `None` if there's no message at that exact position (already
/// past the high watermark, or the offset lands on a hole — a
/// compacted/tombstoned record).
pub fn fetch_one_record_blocking(
    cfg: &ClusterConfig,
    topic: &str,
    partition: i32,
    offset: i64,
) -> Result<Option<RawRecord>, ApiError> {
    let cancelled = AtomicBool::new(false);
    let range = PartitionRange {
        partition,
        start: offset,
        end: offset + 1,
    };
    let outcome = fetch_ranges_blocking(cfg, topic, std::slice::from_ref(&range), 1, &cancelled)?;
    Ok(outcome.records.into_iter().next())
}

/// Decodes exactly one record — the shared decode step both the batch API
/// below and a caller that must decode-then-test one record at a time (the
/// timeline engine's filtered merge, tail's per-message stream) build on.
pub async fn to_one_message_out(r: RawRecord, sr: Option<&SchemaRegistry>) -> MessageOut {
    MessageOut {
        partition: r.partition,
        offset: r.offset,
        timestamp_ms: r.timestamp_ms,
        key: decode::decode_payload(r.key.as_deref(), sr).await,
        value: decode::decode_payload(r.value.as_deref(), sr).await,
        headers: r
            .headers
            .into_iter()
            .map(|(key, v)| HeaderOut {
                key,
                value: String::from_utf8_lossy(&v).into_owned(),
            })
            .collect(),
    }
}

/// Warm sessions between pages (prefetch ruling 2026-08-25, option 1): a
/// reader scrolling back issues page after page against the same topic, and
/// each used to pay the consumer's connection setup again. A finished page
/// checks its session in here; the next page for the same (cluster, topic)
/// checks it out instead of minting. Strictly bounded, strictly demand-
/// driven: one pooled session per (cluster, topic), held at most
/// `POOL_TTL` beyond its last use — the expiry task below actively drops
/// it, so an abandoned tab leaves no idle consumer doing periodic metadata
/// refreshes against brokers nobody is looking at.
const POOL_TTL: Duration = Duration::from_secs(30);

struct PooledSession {
    session: FetchSession,
    generation: u64,
}

static FETCH_POOL: OnceLock<Mutex<HashMap<(String, String), PooledSession>>> = OnceLock::new();
static POOL_GENERATION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn pool() -> &'static Mutex<HashMap<(String, String), PooledSession>> {
    FETCH_POOL.get_or_init(|| Mutex::new(HashMap::new()))
}

/// A session for one page: the pooled one when a recent page warmed it,
/// a fresh mint otherwise.
pub fn checkout_session(cfg: &ClusterConfig, topic: &str) -> Result<FetchSession, ApiError> {
    let key = (cfg.name.clone(), topic.to_string());
    if let Some(pooled) = pool()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&key)
    {
        return Ok(pooled.session);
    }
    FetchSession::new(cfg, topic)
}

/// Returns a page's session to the pool for the next page to reuse. Only a
/// page that ended NORMALLY should check in — a session that saw an error
/// is dropped by simply not calling this. The assignment is cleared first
/// so a pooled session fetches nothing while it waits.
pub fn checkin_session(session: FetchSession) {
    let _ = session.consumer.unassign();
    let key = (session.cluster.clone(), session.topic.clone());
    let generation = POOL_GENERATION.fetch_add(1, Ordering::SeqCst) + 1;
    pool().lock().unwrap_or_else(|e| e.into_inner()).insert(
        key.clone(),
        PooledSession {
            session,
            generation,
        },
    );
    // Active expiry — lazy eviction would let the last session of a closed
    // tab live forever, holding connections and refreshing metadata for
    // nobody. The generation guard keeps an expiry from reaping a NEWER
    // session that reused the key after this one was checked out.
    tokio::spawn(async move {
        tokio::time::sleep(POOL_TTL).await;
        let mut guard = pool().lock().unwrap_or_else(|e| e.into_inner());
        if guard.get(&key).is_some_and(|p| p.generation == generation) {
            guard.remove(&key);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use rdkafka::error::{KafkaError, RDKafkaErrorCode};

    /// A poll error no amount of waiting will fix must be named, in product
    /// voice, instead of being swallowed until the deadline blames a timeout
    /// (owner ruling 2026-08-25: an ACL-refused topic reported "the cluster
    /// didn't return new records within the fetch deadline" — a lie).
    #[test]
    fn authorization_refusals_and_vanished_topics_are_fatal_and_named() {
        let auth = KafkaError::MessageConsumption(RDKafkaErrorCode::TopicAuthorizationFailed);
        assert_eq!(
            fatal_fetch_error(&auth).as_deref(),
            Some("Kafka refused to read this topic — authorization failed")
        );
        let gone = KafkaError::MessageConsumption(RDKafkaErrorCode::UnknownTopicOrPartition);
        assert_eq!(
            fatal_fetch_error(&gone).as_deref(),
            Some("this topic no longer exists on the cluster")
        );
        let cluster = KafkaError::MessageConsumption(RDKafkaErrorCode::ClusterAuthorizationFailed);
        assert_eq!(
            fatal_fetch_error(&cluster).as_deref(),
            Some("Kafka refused this read — cluster authorization failed")
        );
    }

    /// Anything else stays transient: the deadline bounds it, exactly as
    /// before. PartitionEOF never reaches the classifier (the poll loop
    /// handles it first), but it must be non-fatal here regardless.
    #[test]
    fn transient_errors_are_not_fatal() {
        for e in [
            KafkaError::MessageConsumption(RDKafkaErrorCode::OperationTimedOut),
            KafkaError::MessageConsumption(RDKafkaErrorCode::BrokerTransportFailure),
            KafkaError::PartitionEOF(3),
        ] {
            assert_eq!(fatal_fetch_error(&e), None, "{e}");
        }
    }
}
