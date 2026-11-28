use super::range::PartitionRange;
use super::schema_registry::SchemaRegistry;
use super::timeline::leftovers::Leftovers;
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

/// How long a fetch may wait for its FIRST record before giving up. A
/// consumer is built per fetch, so this covers a connection handshake and a
/// metadata round trip as well as the broker's own latency — counting all of
/// that against the delivery window made chunks stall for reasons that had
/// nothing to do with what the link can carry, and each stall then halved
/// the window and paid for another consumer (measured: a scan that read 44
/// records in 160s).
const FIRST_RECORD_ALLOWANCE: Duration = Duration::from_secs(20);

/// Bound on repositioning a live assignment — local bookkeeping plus, at
/// worst, one metadata wait; never a data round trip.
const SEEK_TIMEOUT: Duration = Duration::from_secs(5);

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
    // The two offset reads are independent — one round trip each — and this
    // path runs on EVERY timeline page: measured over a 165ms link, a page's
    // three sequential admin round trips cost 0.50s, and this removes one of
    // them. Each admin call owns its own librdkafka queue (see
    // `ffi::AdminCall::new`), so concurrent calls cannot cross results.
    //
    // A scan decides whether a partition is exhausted by comparing against
    // the head, so the head cannot come from a cache — a stale value would
    // change what the scan DOES, not merely what it shows. `always_fresh`
    // keeps that guarantee while still populating the shared cache for
    // readers that can accept an older value.
    type Heads = std::collections::HashMap<i32, i64>;
    let (lo, hi) = std::thread::scope(|scope| {
        let earliest = scope.spawn(|| {
            ffi::offsets_by_partition(handle, &wanted, ffi::OffsetSpec::Earliest, ADMIN_TIMEOUT)
        });
        let latest = scope.spawn(|| -> Result<Heads, ApiError> {
            let mut heads = crate::cluster::admin::Watermarks::always_fresh(handle, "messages");
            heads.ensure(&wanted)?;
            Ok(wanted
                .iter()
                .filter_map(|(t, p)| heads.get(t, *p).map(|v| (*p, v)))
                .collect())
        });
        let joined = |r: std::thread::Result<Result<_, ApiError>>| match r {
            Ok(inner) => inner,
            Err(_) => Err(ApiError::kafka(
                &handle.name,
                "reading topic bounds panicked",
            )),
        };
        (joined(earliest.join()), joined(latest.join()))
    });
    let (lo, hi) = (lo?, hi?);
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

/// The topic bounds a BACKWARD page resuming from a cursor actually needs,
/// in one round trip instead of three.
///
/// Such a page is walking away from the head, and the head is the only thing
/// the other two calls (topic metadata, latest offsets) establish:
///
/// * the partitions come from the cursor — they are the ones this scan is
///   walking, and a partition created since cannot hold anything OLDER than
///   the cursor, so a backward page could not show it anyway;
/// * the low watermark is load-bearing (it bounds every window and is what
///   "reached the start of the topic" means), so it is read fresh;
/// * the high watermark is used only to clamp a position, and a cursor
///   position is by construction at or below the head — so a bound just
///   above it clamps nothing, and leaves no window able to claim it reaches
///   the head (which is what licenses an end-of-partition event to end a
///   scan — see `fetch_ranges`).
pub fn back_cursor_bounds_blocking(
    handle: &ClusterHandle,
    topic: &str,
    positions: &[(i32, i64)],
) -> Result<Vec<(i32, i64, i64)>, ApiError> {
    let wanted: Vec<(String, i32)> = positions
        .iter()
        .map(|&(p, _)| (topic.to_string(), p))
        .collect();
    let lo = ffi::offsets_by_partition(handle, &wanted, ffi::OffsetSpec::Earliest, ADMIN_TIMEOUT)?;
    Ok(positions
        .iter()
        .filter_map(|&(p, pos)| lo.get(&p).map(|&lo| (p, lo, pos + 1)))
        .collect())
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
    // A caller with no watermark knowledge cannot say which windows reach
    // the head, so no EOF is treated as completion evidence here.
    FetchSession::new(cfg, topic)?.fetch_ranges(
        topic,
        ranges,
        cap,
        &HashSet::new(),
        cancelled,
        &mut |_| {},
    )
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
        // Partitions whose requested window reaches the partition's head.
        // ONLY for these does a `PartitionEOF` prove the window was scanned
        // to completion — see the poll loop below.
        reaches_head: &HashSet<i32>,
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
        // Drop the previous assignment BEFORE taking the new one. This
        // session is reused across chunks and topics, and consecutive chunks
        // re-assign the SAME partitions at DIFFERENT offsets — for which
        // librdkafka does not purge the queued records, because from its
        // point of view the partition never left the assignment. Those stale
        // records sit above the new window, and a record above the window
        // used to mark that partition "scanned to completion", which made
        // the engine treat its real records as confirmed holes and skip
        // them. Removing every partition first forces the purge (owner
        // ruling 2026-08-28: never skip a message).
        let _ = self.consumer.unassign();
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
        // Re-assigning a partition this consumer ALREADY holds does not
        // reposition it: librdkafka sees the partition as still assigned, so
        // it keeps the old fetch position and the records (and the
        // end-of-partition events) already queued for it. `seek` is the
        // operation that actually moves a live assignment, and it purges
        // that partition's queue as it goes — without it, a reused session
        // served a window from the previous window's leftovers, or sat out
        // the fetch deadline delivering nothing at all
        // (owner ruling 2026-08-28: never skip a message).
        for r in &ranges {
            self.consumer
                .seek(topic, r.partition, Offset::Offset(r.start), SEEK_TIMEOUT)
                .map_err(|e| crate::error::from_kafka(&self.cluster, "seek to window", &e))?;
        }

        let starts: HashMap<i32, i64> = ranges.iter().map(|r| (r.partition, r.start)).collect();
        let targets: HashMap<i32, i64> = ranges.iter().map(|r| (r.partition, r.end)).collect();
        let mut done: HashMap<i32, bool> = ranges.iter().map(|r| (r.partition, false)).collect();
        let mut out = Vec::new();
        let mut last_error: Option<String> = None;
        // The deadline bounds DELIVERY, not connection: a consumer is built
        // per fetch (the only discipline that never skips records), and on a
        // WAN its handshake can eat most of a fixed window. Counting that as
        // delivery made every chunk look slower than the link really is, so
        // the engine kept shrinking its windows and a scan collapsed into
        // hundreds of tiny fetches (measured 2026-08-28: 251s for 155
        // records). The clock therefore restarts when the first record
        // lands: a fetch is bounded by setup plus one full delivery window.
        let mut deadline = Instant::now() + FIRST_RECORD_ALLOWANCE;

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
                    // One pooled consumer serves every topic in a cluster,
                    // so a record from the topic it served last must never
                    // reach this topic's caller. `assign` purges the queues
                    // it replaces, which should make this impossible — this
                    // is the belt to that braces, and it is the guard that
                    // keeps the view honest if librdkafka ever queues a
                    // record across an assignment change.
                    if msg.topic() != topic {
                        continue;
                    }
                    let p = msg.partition();
                    // Belt to `assign`'s queue purge: a record below this
                    // call's own window can only be a leftover from an
                    // earlier assignment — drop it, never deliver or let it
                    // steer completion.
                    if !starts.contains_key(&p) || msg.offset() < starts[&p] {
                        continue;
                    }
                    let end = targets[&p];
                    if msg.offset() >= end {
                        done.insert(p, true);
                        continue;
                    }
                    let offset = msg.offset();
                    out.push(RawRecord::from_borrowed(&msg));
                    if out.len() == 1 {
                        // Delivery has started: give it a full window.
                        deadline = Instant::now() + FETCH_DEADLINE;
                    }
                    on_fetched(out.len() as u64);
                    if offset + 1 >= end {
                        done.insert(p, true);
                    }
                }
                Some(Err(rdkafka::error::KafkaError::PartitionEOF(p))) => {
                    // "You have reached the end of this partition" only says
                    // anything about a window that runs to the end of it. For
                    // a window in the middle of the log the event cannot be
                    // about this window at all: it is left over from an
                    // earlier assignment on this reused consumer. Honouring
                    // it there marked a window complete having delivered
                    // nothing, so the engine took its real records for
                    // confirmed holes and the reader never saw them
                    // (owner ruling 2026-08-28: never skip a message).
                    if reaches_head.contains(&p) {
                        done.insert(p, true);
                    }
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

/// What a finished page leaves behind for the next one. DATA ONLY — never
/// a Kafka client (owner ruling 2026-08-28, after reuse cost real data):
/// a consumer re-assigned to the same partitions at new offsets keeps the
/// previous window's queued records and end-of-partition events, because
/// librdkafka sees the partition as never having left the assignment. A
/// window could then be reported fully scanned having delivered nothing,
/// and the engine took its real records for confirmed holes. Every fetch
/// therefore builds its own consumer, exactly as it did before that
/// optimisation; what carries between pages is memory, which cannot lie
/// about what a broker sent. Held at most `POOL_TTL` beyond its last use.
const POOL_TTL: Duration = Duration::from_secs(300);

struct PooledSession {
    warm: WarmPage,
    generation: u64,
}

/// What one page learned that the next page for the same topic can use
/// straight away: the records it fetched but never showed, and the
/// per-partition span this link was observed to sustain inside the fetch
/// deadline. Both are pure accelerators — a page given `WarmPage::cold()`
/// behaves identically, only slower.
pub struct WarmPage {
    /// The topic this state was learned on. A cluster-wide session hops
    /// between topics, and NONE of this state is transferable: records
    /// belong to one topic's offsets, and a sustainable span depends on
    /// that topic's record sizes. Checkout drops it on a mismatch rather
    /// than reinterpreting it.
    pub topic: String,
    /// See `timeline::leftovers`.
    pub leftovers: Option<Leftovers>,
    /// See `timeline::engine`'s `reduced_span`.
    pub span_ceiling: Option<u64>,
}

impl WarmPage {
    pub fn cold(topic: &str) -> Self {
        WarmPage {
            topic: topic.to_string(),
            leftovers: None,
            span_ceiling: None,
        }
    }
}

static FETCH_POOL: OnceLock<Mutex<HashMap<String, PooledSession>>> = OnceLock::new();
static POOL_GENERATION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn pool() -> &'static Mutex<HashMap<String, PooledSession>> {
    FETCH_POOL.get_or_init(|| Mutex::new(HashMap::new()))
}

/// A session for one page: the pooled one when a recent page warmed it —
/// along with whatever records that page left behind — a fresh mint
/// otherwise.
pub fn checkout_warm(cluster: &str, topic: &str) -> WarmPage {
    pool()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(cluster)
        .filter(|pooled| pooled.warm.topic == topic)
        .map(|pooled| pooled.warm)
        .unwrap_or_else(|| WarmPage::cold(topic))
}

/// Leaves a finished page's carried records for the next page on the same
/// topic. Only a page that ended NORMALLY should check in.
pub fn checkin_warm(cluster: &str, warm: WarmPage) {
    let key = cluster.to_string();
    let generation = POOL_GENERATION.fetch_add(1, Ordering::SeqCst) + 1;
    pool()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(key.clone(), PooledSession { warm, generation });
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

/// How many connected-but-unused fetch consumers to keep ready per cluster,
/// and how long an unused one may wait.
///
/// A consumer is used for exactly ONE fetch — reuse is what silently skipped
/// messages (see the pool comment above) — so a scan pays a consumer build
/// per chunk. Building one is cheap locally and seconds over a WAN, which
/// made scans four times slower than they were when a consumer was (unsafely)
/// reused. A spare is therefore built and CONNECTED ahead of time, off the
/// critical path, while the previous chunk is still fetching: the handshake
/// still happens per fetch, it just no longer happens while a reader waits.
///
/// Scale cost: one Metadata request per spare built, and at most
/// `SPARE_TARGET` idle connections per cluster somebody is actively reading
/// — never for a cluster nobody has asked about, and dropped after
/// `SPARE_TTL` of nobody asking again.
const SPARE_TARGET: usize = 1;
const SPARE_TTL: Duration = Duration::from_secs(60);
/// Bound on warming one spare: a connect plus one Metadata round trip.
const WARM_TIMEOUT: Duration = Duration::from_secs(10);

struct Spare {
    session: FetchSession,
    made_at: i64,
}

static SPARES: OnceLock<Mutex<HashMap<String, Vec<Spare>>>> = OnceLock::new();
static REPLENISHING: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();

fn spares() -> &'static Mutex<HashMap<String, Vec<Spare>>> {
    SPARES.get_or_init(|| Mutex::new(HashMap::new()))
}

fn replenishing() -> &'static Mutex<HashSet<String>> {
    REPLENISHING.get_or_init(|| Mutex::new(HashSet::new()))
}

/// The consumer for one fetch: a ready, already-connected spare when one is
/// waiting, otherwise built here and now. Used once either way.
pub fn take_consumer(cfg: &ClusterConfig, topic: &str) -> Result<FetchSession, ApiError> {
    let ready = {
        let mut guard = spares().lock().unwrap_or_else(|e| e.into_inner());
        let stack = guard.entry(cfg.name.clone()).or_default();
        let now = crate::util::now_ms();
        stack.retain(|s| now - s.made_at < SPARE_TTL.as_millis() as i64);
        stack.pop().map(|s| s.session)
    };
    // Replenish for the NEXT fetch while this one is on the wire.
    replenish_spares(cfg, topic);
    match ready {
        Some(session) => Ok(session),
        None => FetchSession::new(cfg, topic),
    }
}

/// Builds and connects one spare in the background, up to `SPARE_TARGET`.
fn replenish_spares(cfg: &ClusterConfig, topic: &str) {
    {
        let guard = spares().lock().unwrap_or_else(|e| e.into_inner());
        if guard
            .get(&cfg.name)
            .is_some_and(|s| s.len() >= SPARE_TARGET)
        {
            return;
        }
    }
    // One build at a time per cluster. Without this, a reader paging faster
    // than a handshake takes starts a fresh connect on every page —
    // background work competing with the very fetch it exists to help.
    if !replenishing()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(cfg.name.clone())
    {
        return;
    }
    let cluster = cfg.name.clone();
    let cfg = cfg.clone();
    let topic = topic.to_string();
    tokio::task::spawn_blocking(move || {
        let built = FetchSession::new(&cfg, &topic).inspect(|session| {
            // Pay the connect and the metadata round trip HERE, off the path
            // a reader waits on. Failure is not an error: a spare is only
            // ever an accelerator, and a caller that finds none builds its
            // own.
            let _ = session.consumer.fetch_metadata(Some(&topic), WARM_TIMEOUT);
        });
        if let Ok(session) = built {
            let mut guard = spares().lock().unwrap_or_else(|e| e.into_inner());
            let stack = guard.entry(cfg.name.clone()).or_default();
            if stack.len() < SPARE_TARGET {
                stack.push(Spare {
                    session,
                    made_at: crate::util::now_ms(),
                });
            }
        }
        replenishing()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&cfg.name);
    });
    // Idle clusters keep nothing: a spare nobody claimed is dropped.
    tokio::spawn(async move {
        tokio::time::sleep(SPARE_TTL).await;
        let mut guard = spares().lock().unwrap_or_else(|e| e.into_inner());
        let now = crate::util::now_ms();
        if let Some(stack) = guard.get_mut(&cluster) {
            stack.retain(|s| now - s.made_at < SPARE_TTL.as_millis() as i64);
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
