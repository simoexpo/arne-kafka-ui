use super::schema_registry::SchemaRegistry;
use super::timeline::leftovers::Leftovers;
use super::timeline::stall_limit::StallLimit;
use super::{HeaderOut, MessageOut, decode};
use crate::cluster::{ADMIN_TIMEOUT, ClusterHandle, ffi};
use crate::error::ApiError;
use rdkafka::consumer::Consumer;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

pub use crate::kafka::fetch::fetch_call_count;

#[derive(Debug)]
pub struct RawRecord {
    pub partition: i32,
    pub offset: i64,
    pub timestamp_ms: Option<i64>,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub headers: Vec<(String, Vec<u8>)>,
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
    pub wire_bytes_per_decoded_record: Option<u64>,
    pub took: std::time::Duration,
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
    pub wire_bytes_per_decoded_record: Option<u64>,
    pub chunk_records: Option<u64>,
    pub stall_limit: StallLimit,
}

impl WarmPage {
    pub fn cold(topic: &str) -> Self {
        WarmPage {
            topic: topic.to_string(),
            leftovers: None,
            span_ceiling: None,
            wire_bytes_per_decoded_record: None,
            chunk_records: None,
            stall_limit: StallLimit::none(),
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
