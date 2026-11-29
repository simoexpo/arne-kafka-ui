use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

use crate::cluster::ClusterHandle;
use crate::error::ApiError;
use crate::message::MessageOut;
use crate::message::fetch::{self, RawRecord};
use crate::message::filter::{self, Filter};
use crate::message::range::{self, PartitionRange};
use futures_util::future::BoxFuture;

use super::cursor::{Cursor, Direction};
use super::event::TimelineEvent;
use super::leftovers;
use super::merge::{chunk_display_order, merge_prefers};
use super::stall_limit::{MAX_CHUNK_RECORDS, Stall, StallLimit};
use super::window::{
    adjacent_offset, at_edge, cap_windows_to_budget, clamp_positions, page_windows,
};

/// A chunk made genuinely no progress only when nothing was taken, the scan
/// wasn't cancelled, and some window was left incomplete by
/// `fetch_ranges_blocking`'s own deadline/cap — never when every window was
/// merely complete-and-holes (a confirmed-empty range is not an error) or
/// the scan was cancelled (a client disconnect is not a broker anomaly).
fn page_made_no_progress(
    taken_is_empty: bool,
    any_incomplete_window: bool,
    cancelled: bool,
) -> bool {
    taken_is_empty && any_incomplete_window && !cancelled
}

/// The user-visible text for a stalled chunk. This is OUR OWN read
/// deadline giving up (`fetch_ranges_blocking`'s wall-clock cap,
/// `FETCH_DEADLINE` — see `fetch.rs`) leaving a window incomplete, not the
/// broker going silent — attributing that to Kafka would blame it for a
/// limit this service itself imposes. Product voice: still no
/// "page"/"window"/"chunk" internals on the wire.
fn no_progress_message() -> &'static str {
    "the cluster didn't return new records within the fetch deadline"
}

/// A deadline that expired after the broker kept ERRORING is a different
/// story from one that expired in silence — when the fetch loop saw errors,
/// the last one is named here instead of hidden behind a bare timeout
/// (owner ruling 2026-08-25: never blame a timeout for a refusal).
fn no_progress_error(cluster: &str, last_broker_error: Option<&str>) -> ApiError {
    let message = match last_broker_error {
        Some(e) => format!(
            "{} — the broker kept answering with: {e}",
            no_progress_message()
        ),
        None => no_progress_message().to_string(),
    };
    ApiError::fetch_deadline(cluster, message)
}

/// Small on purpose: a dense filter fills its page from the first chunk, so
/// its first matches are not kept waiting behind a large fetch.
const FIRST_CHUNK_RECORDS: u64 = 2_000;

const CHUNK_DECODED_BYTES_CEILING: u64 = 32 * 1024 * 1024;
/// A chunk fetched in under a quarter of the delivery window can double and
/// still land in under half of it, well clear of a stall.
const FAST_CHUNK: Duration =
    Duration::from_millis(crate::kafka::fetch::FETCH_DEADLINE.as_millis() as u64 / 4);

fn whole_chunk_fetch_time(
    fetch_took: Duration,
    offsets_fetched: u64,
    offsets_in_chunk: u64,
) -> Option<Duration> {
    (offsets_fetched > 0)
        .then(|| fetch_took.mul_f64(offsets_in_chunk as f64 / offsets_fetched as f64))
}

fn grown_chunk_records(
    chunk_records: u64,
    estimated_whole_chunk_time: Option<Duration>,
    decoded_record_bytes: Option<u64>,
    largest_chunk_allowed: u64,
) -> u64 {
    let records_within_the_byte_ceiling = decoded_record_bytes.map_or(u64::MAX, |bytes| {
        (CHUNK_DECODED_BYTES_CEILING / bytes.max(1)).max(1)
    });
    let grown = if estimated_whole_chunk_time.is_some_and(|took| took < FAST_CHUNK) {
        chunk_records.saturating_mul(2)
    } else {
        chunk_records
    };
    grown
        .min(MAX_CHUNK_RECORDS)
        .min(records_within_the_byte_ceiling)
        .min(largest_chunk_allowed)
}

fn chunk_records_after_a_stall(chunk_records: u64) -> u64 {
    let never_raised_by_a_stall = chunk_records.min(FIRST_CHUNK_RECORDS);
    (chunk_records / 2).max(never_raised_by_a_stall)
}

fn decoded_bytes_per_record(records: &[RawRecord]) -> Option<u64> {
    let decoded_bytes: usize = records
        .iter()
        .map(|record| {
            record.key.as_ref().map_or(0, Vec::len) + record.value.as_ref().map_or(0, Vec::len)
        })
        .sum();
    (!records.is_empty()).then(|| (decoded_bytes / records.len()) as u64)
}

fn stall_recovery_limit(chunk_records: u64) -> u64 {
    chunk_records.max(FIRST_CHUNK_RECORDS)
}

fn scan_span(chunk_records: u64, active_partitions: u64) -> u64 {
    (chunk_records / active_partitions.max(1)).max(1)
}

/// The span to retry a stalled chunk with, or `None` at the floor.
///
/// A chunk stalls when the fetch deadline cut delivery short and left every
/// window untrusted — for `Back` (the common direction) that is guaranteed
/// whenever a window does not complete, because the window's
/// position-adjacent offset is its NEWEST and a Kafka fetch delivers
/// low-to-high, so the one record that would make a partial window
/// trustworthy is the last to arrive. Asking again for the same oversized
/// window would stall identically; asking for what the link demonstrably
/// delivers inside the deadline succeeds — and since a `Back` window is
/// anchored at the position (`[pos - span, pos)`), a smaller span is
/// exactly the slice adjacent to the reader's position, which is both
/// trustworthy and the part they asked to see.
///
/// `delivered / windows` is the per-partition rate the link just
/// demonstrated; three quarters of it leaves room for the next chunk's
/// records being larger than the last's. Halving guarantees the retry loop
/// converges even when the measurement is not usable.
///
/// Reduction is measured against the span the stalled chunk ACTUALLY used,
/// never against the page's running ceiling: the ceiling starts unbounded,
/// so reducing it could hand back a number larger than the span that just
/// failed, leaving the next attempt identical and the one after that out of
/// room — a page that errored where it should have crawled. The floor is
/// one record per partition, because a slow answer beats a wrong one; the
/// error is left for a link that cannot deliver even that.
fn reduced_span(span_used: u64, delivered: u64, windows: usize) -> Option<u64> {
    if span_used <= 1 {
        return None;
    }
    let measured = delivered / windows.max(1) as u64 * 3 / 4;
    let next = measured.min(span_used / 2).max(1);
    (next < span_used).then_some(next)
}

/// The span to try after a chunk that went WELL — the other half of
/// `reduced_span`, and the half that was missing.
///
/// A stall halves the span, and a link that hiccups once used to leave the
/// page crawling for the rest of its life: measured on a real link, a scan
/// collapsed to one record per partition per fetch and never recovered,
/// reading 44 records in 160 seconds. A chunk that filled its window inside
/// the deadline is evidence the link can take more, so the ceiling doubles
/// back up, never past the chunk the scan currently asks for, which is all
/// an unstalled page asks for anyway.
fn grown_span(span_ceiling: u64, span_used: u64, delivered: u64, chunk_records: u64) -> u64 {
    // "Filled its window": the fetch delivered essentially everything the
    // chunk asked for, so the deadline is not what stopped it.
    let filled = delivered + delivered / 4 >= span_used;
    if !filled {
        return span_ceiling;
    }
    span_ceiling.saturating_mul(2).min(chunk_records)
}

/// How often (in records popped) a mid-chunk `progress` event goes out —
/// see `mid_chunk_progress`.
const PROGRESS_INTERVAL: u64 = 2_000;

/// The `scanned` value due on a mid-chunk `Progress` emission, every
/// `PROGRESS_INTERVAL` records popped in the current chunk: `total_scanned`
/// (every earlier chunk's already-committed charge) plus how far *this*
/// chunk has gotten so far; `None` in between. `records_popped_this_chunk`
/// must be a running count for the whole chunk (reset only when a new
/// chunk starts), or consecutive emissions within one chunk would report
/// the same number — a progress bar that freezes mid-chunk.
fn mid_chunk_progress(total_scanned: u64, records_popped_this_chunk: u64) -> Option<u64> {
    (records_popped_this_chunk > 0 && records_popped_this_chunk.is_multiple_of(PROGRESS_INTERVAL))
        .then_some(total_scanned + records_popped_this_chunk)
}

/// Progress flows from two producers with different bases — the fetch loop
/// (records received so far) and the merge loop (records popped plus prior
/// chunks' offset-based charge) — and the two counts legitimately disagree
/// (untrusted partial streams are truncated before merging, budget charges
/// count holes). Every emission funnels through one page-scoped gauge so a
/// reader never sees the scanned number go backwards.
///
/// `gauge_advance`: the throttled paths — report `candidate` only if it
/// raises the maximum, `None` otherwise (nothing new to say).
fn gauge_advance(last: &AtomicU64, candidate: u64) -> Option<u64> {
    let prev = last.fetch_max(candidate, Ordering::SeqCst);
    (candidate > prev).then_some(candidate)
}

/// `gauge_settle`: a chunk's closing emission — always answers (it carries
/// the fresh match count) with the monotone maximum of what's been shown.
fn gauge_settle(last: &AtomicU64, candidate: u64) -> u64 {
    last.fetch_max(candidate, Ordering::SeqCst).max(candidate)
}

/// How often the fetch loop's own progress reaches the client while a chunk
/// is still on the wire — the cadence of "the scan is alive" during the
/// silent part of a chunk, not a data-freshness knob.
const FETCH_PROGRESS_INTERVAL: Duration = Duration::from_millis(400);

/// One page request's parameters, bundled so `run_page` takes a single named
/// struct instead of a long positional argument list. `handle` and `topic`
/// stay separate arguments to `run_page` (identify *which* cluster/topic;
/// everything here is *how* to page it).
pub struct PageRequest {
    pub positions: Vec<(i32, i64)>,
    pub watermarks: Vec<(i32, i64, i64)>,
    pub direction: Direction,
    pub limit: usize,
    pub filter: Option<Filter>,
    pub budget: u64,
    pub starts_a_new_scan: bool,
}

/// The record span this chunk may request per partition. An unfiltered
/// page asks what `offsets_asked_of_each_partition` says, which is `limit`
/// on its very first chunk (so an ordinary "give me the latest 100" costs
/// one small fetch instead of a whole chunk's worth of records on the off
/// chance a hole is nearby). A filtered scan asks its share of
/// `chunk_records`. Either is capped to its share of the remaining budget,
/// split only among partitions still active in `direction` (a partition
/// already at its edge contributes no window and must not dilute everyone
/// else's share).
fn chunk_span(
    filter: &Option<Filter>,
    offsets_asked_of_an_unfiltered_page: u64,
    remaining_budget: u64,
    active_partitions: u64,
    // What this link has been observed to deliver inside the fetch deadline
    // (see `reduced_span`) — unbounded until a chunk stalls and measures it,
    // then whatever the measurement said, for the rest of the page and any
    // page that reuses the warm session on the same topic.
    span_ceiling: u64,
    chunk_records: u64,
) -> u64 {
    let per_partition_share = (remaining_budget / active_partitions.max(1)).max(1);
    let base_span = if filter.is_none() {
        // Every partition is asked for the page's whole count, not its
        // share of it: real waste on a wide topic, but asking for less was
        // measured on a real link (2026-08-28) and lost. With a consumer
        // built per fetch, the only discipline that never skips records,
        // chunk COUNT dominates, and a second chunk costs far more than
        // the records it saves. The over-fetch is softened by keeping what
        // a page does not show (see `timeline::leftovers`).
        offsets_asked_of_an_unfiltered_page.max(1)
    } else {
        scan_span(chunk_records, active_partitions)
    };
    base_span.min(per_partition_share).min(span_ceiling).max(1)
}

/// Offsets are not records: transaction markers and compaction leave
/// offsets that hold nothing, so a page asks for as many offsets per row
/// as it has had to scan so far.
fn offsets_expected_to_hold(rows_needed: u64, offsets_scanned: u64, rows_found: u64) -> u64 {
    if offsets_scanned <= rows_found {
        return rows_needed;
    }
    rows_needed
        .saturating_mul(offsets_scanned)
        .div_ceil(rows_found.max(1))
}

/// A whole page's worth, because asking only for the rows still needed
/// comes back short wherever the empty offsets run denser than the page
/// has seen so far. What that reads beyond those rows is only worth
/// reading if the next page can be served from it.
fn offsets_asked_of_each_partition(
    for_the_whole_page: u64,
    for_the_rows_needed: u64,
    active_partitions: u64,
) -> u64 {
    let kept_for_the_next_page = leftovers::LEFTOVER_CAP as u64 / active_partitions.max(1);
    for_the_whole_page
        .min(kept_for_the_next_page)
        .max(for_the_rows_needed)
}

/// A partition served from memory that runs dry ends the chunk early and
/// costs another fetch, so one holding few records joins the fetch the
/// chunk makes anyway. Its even share of the rows still needed is too
/// little, since rows fall unevenly; all of them is too much on a wide
/// topic, where every partition would be fetched again.
fn fewest_kept_records_served_beside_a_fetch(rows_needed: u64, active_partitions: u64) -> usize {
    const TIMES_ITS_EVEN_SHARE: u64 = 3;
    let even_share = rows_needed.div_ceil(active_partitions.max(1));
    even_share
        .saturating_mul(TIMES_ITS_EVEN_SHARE)
        .min(rows_needed) as usize
}

/// Partitions with ground left to cover in `direction` — the ones that will
/// contribute a window this chunk, and so the only ones entitled to a share
/// of the remaining budget.
fn active_partitions(
    positions: &[(i32, i64)],
    watermarks: &[(i32, i64, i64)],
    direction: Direction,
) -> u64 {
    positions
        .iter()
        .filter(|&&(p, pos)| {
            watermarks
                .iter()
                .find(|(wp, _, _)| *wp == p)
                .is_some_and(|&(_, lo, hi)| !at_edge(pos, lo, hi, direction))
        })
        .count() as u64
}

/// This chunk's windows: `span`-sized per still-active partition, then
/// capped as a *set* to `remaining_budget` outright — belt-and-braces
/// against `chunk_span`'s own `.max(1)` floor letting several partitions'
/// floored spans add up to more than what's actually left (see
/// `cap_windows_to_budget`'s doc comment). An empty result means no
/// partition has anything left in `direction`: the true topic edge,
/// independent of the budget.
fn plan_chunk_windows(
    positions: &[(i32, i64)],
    watermarks: &[(i32, i64, i64)],
    direction: Direction,
    span: u64,
    remaining_budget: u64,
) -> Vec<PartitionRange> {
    let windows = page_windows(positions, watermarks, direction, span);
    cap_windows_to_budget(windows, remaining_budget)
}

/// Runs one chunk's blocking Kafka scan over `windows` on the blocking
/// pool. `run_page`'s own `cancelled` flag (set by `CancelOnDrop` on client
/// disconnect) reaches the blocking scan loop, so a dropped SSE stream
/// stops the in-flight Kafka poll loop instead of only ever toggling a flag
/// nothing reads. A `spawn_blocking` join failure surfaces as an `ApiError`
/// like any other fetch failure.
/// Where one chunk's records come from. The real implementation is a warm,
/// pooled `FetchSession` talking to Kafka; a test can script outcomes —
/// including the partial, incomplete windows a real broker only produces
/// under load — and drive the chunk loop deterministically, which is how
/// `page_loop`'s never-skip / never-repeat invariants are exercised without
/// a broker at all.
pub(crate) trait ChunkSource: Send + Sync + 'static {
    fn fetch<'a>(
        &'a self,
        topic: &'a str,
        windows: &'a [PartitionRange],
        cap: usize,
        wire_bytes_per_decoded_record: Option<u64>,
        cancelled: &'a AtomicBool,
        on_fetched: &'a mut (dyn FnMut(u64) + Send),
    ) -> BoxFuture<'a, Result<fetch::FetchOutcome, ApiError>>;
}

/// The real source: a consumer per fetch, taken from the ready spares when
/// one is waiting (see `fetch::take_consumer`). One fetch per consumer is
/// the discipline that keeps the view honest; the spares keep it from
/// costing a handshake while a reader waits.
pub(crate) struct KafkaChunkSource {
    pub pool: Arc<crate::kafka::ReadPool>,
    pub cluster: String,
}

impl ChunkSource for KafkaChunkSource {
    fn fetch<'a>(
        &'a self,
        topic: &'a str,
        windows: &'a [PartitionRange],
        cap: usize,
        wire_bytes_per_decoded_record: Option<u64>,
        cancelled: &'a AtomicBool,
        on_fetched: &'a mut (dyn FnMut(u64) + Send),
    ) -> BoxFuture<'a, Result<fetch::FetchOutcome, ApiError>> {
        Box::pin(crate::kafka::fetch::fetch_windows(
            &self.pool,
            crate::kafka::fetch::WindowsRequest {
                cluster: &self.cluster,
                topic,
                windows,
                cap,
                wire_bytes_per_decoded_record,
            },
            cancelled,
            on_fetched,
        ))
    }
}

async fn scan_chunk(
    source: &Arc<dyn ChunkSource>,
    topic: &str,
    windows: Vec<PartitionRange>,
    wire_bytes_per_decoded_record: Option<u64>,
    cancelled: &Arc<AtomicBool>,
    live: LiveProgress,
) -> Result<(fetch::FetchOutcome, Vec<PartitionRange>), ApiError> {
    let cap = range::total(&windows) as usize;
    let mut last_emit = Instant::now();
    let mut on_fetched = |fetched: u64| {
        if last_emit.elapsed() < FETCH_PROGRESS_INTERVAL {
            return;
        }
        last_emit = Instant::now();
        if let Some(scanned) = gauge_advance(&live.gauge, live.base_scanned + fetched) {
            let _ = live.tx.try_send(TimelineEvent::Progress {
                scanned,
                matches: live.base_matches,
                budget: live.budget,
            });
        }
    };
    let outcome = source
        .fetch(
            topic,
            &windows,
            cap,
            wire_bytes_per_decoded_record,
            cancelled,
            &mut on_fetched,
        )
        .await?;
    Ok((outcome, windows))
}

/// What the fetch loop needs to narrate a chunk while it's in flight: the
/// page's event channel, its monotonic gauge, and the totals committed
/// before this chunk started (the fetch adds its own running count on top).
struct LiveProgress {
    tx: mpsc::Sender<TimelineEvent>,
    gauge: Arc<AtomicU64>,
    base_scanned: u64,
    base_matches: u64,
    budget: u64,
}

/// Builds each partition's adjacent-first, trust-gated record stream from
/// one chunk's raw fetch. Adjacent-first: nearest-to-position first (`Back`
/// descending by offset — the position is the window's exclusive upper
/// bound — `Forward` ascending), so that the merge below, which always pops
/// from the front, can only ever consume a *contiguous prefix* of a
/// partition's window, walked strictly outward from the position.
/// Trust-gated: a **complete** partition's records are trusted as-is, holes
/// and all — the whole range was scanned, so a gap is a confirmed hole
/// (transaction markers, compacted tombstones), not suspicious. An
/// **incomplete** partition's hole is indistinguishable from data that
/// simply hasn't arrived, so its window is trusted only if its records
/// include the position-adjacent offset (`adjacent_offset`); otherwise the
/// entire window is discarded for this chunk. Streams and completeness are
/// indexed in parallel with `windows` (a plain `Vec`, not a partition-keyed
/// map, so the merge loop never needs a lookup-then-`.expect()` chain).
fn select_partition_streams(
    records: Vec<RawRecord>,
    windows: &[PartitionRange],
    complete: &HashSet<i32>,
    direction: Direction,
) -> (Vec<VecDeque<RawRecord>>, Vec<bool>) {
    // Group by partition, ascending by offset (their natural fetch order —
    // `fetch_ranges_blocking` scans low-to-high regardless of `direction`;
    // sorting explicitly here is a cheap defensive guarantee, not a
    // load-bearing assumption).
    let mut by_partition: HashMap<i32, Vec<RawRecord>> = HashMap::new();
    for r in records {
        by_partition.entry(r.partition).or_default().push(r);
    }
    for v in by_partition.values_mut() {
        v.sort_by_key(|r| r.offset);
    }

    let is_complete: Vec<bool> = windows
        .iter()
        .map(|w| complete.contains(&w.partition))
        .collect();
    let mut streams: Vec<VecDeque<RawRecord>> = Vec::with_capacity(windows.len());
    for (w, &partition_complete) in windows.iter().zip(&is_complete) {
        let fetched = by_partition.remove(&w.partition).unwrap_or_default();
        let trust_as_is = partition_complete
            || fetched
                .iter()
                .any(|r| r.offset == adjacent_offset(w, direction));
        let ordered: VecDeque<RawRecord> = if trust_as_is {
            match direction {
                Direction::Back => fetched.into_iter().rev().collect(),
                Direction::Forward => fetched.into_iter().collect(),
            }
        } else {
            VecDeque::new()
        };
        streams.push(ordered);
    }
    (streams, is_complete)
}

/// One chunk's k-way merge outcome: decoded `matches` (already ≤ the
/// remaining `limit`, loss-free and overlap-free by construction), and each
/// partition's extreme offset actually taken (`None` if nothing was), which
/// `advance_positions` turns into the next cursor.
struct ChunkTaken {
    matches: Vec<MessageOut>,
    taken_min: Vec<Option<i64>>,
    taken_max: Vec<Option<i64>>,
    any_taken: bool,
}

/// Whether a stream running dry means "this partition is genuinely finished
/// in this direction" rather than "this chunk simply did not fetch deep
/// enough". The k-way merge below can only order records it HOLDS: if a
/// partition's stream empties while that partition still has unscanned
/// ground, the merge cannot know whether its next record outranks the other
/// streams' heads, and continuing would emit an older record ahead of a
/// newer one — a wrong view (proved by
/// `a_wide_topic_whose_newest_records_cluster_in_one_partition_still_pages_exactly`).
/// Only a COMPLETE window that reached the partition's own watermark edge
/// licenses the merge to keep going without it.
fn drained_to_partition_edge(
    window: &PartitionRange,
    watermarks: &[(i32, i64, i64)],
    direction: Direction,
    complete: bool,
) -> bool {
    complete
        && watermarks
            .iter()
            .find(|(p, _, _)| *p == window.partition)
            .is_some_and(|&(_, lo, hi)| match direction {
                Direction::Back => window.start <= lo,
                Direction::Forward => window.end >= hi,
            })
}

/// `merge_chunk_records`'s parameters, bundled so the function takes one
/// named struct instead of a long positional list (the same rationale as
/// `PageRequest`): everything here is the page's running state at the
/// start of this chunk, not per-record state.
struct MergeChunkArgs<'a> {
    direction: Direction,
    filter: &'a Option<Filter>,
    handle: &'a ClusterHandle,
    limit_u64: u64,
    total_matches: u64,
    total_scanned: u64,
    budget: u64,
    gauge: &'a AtomicU64,
    /// Per stream, in `windows` order: may the merge keep going once this
    /// stream is empty? See `drained_to_partition_edge`.
    may_run_out: &'a [bool],
}

/// Repeatedly takes the head record `merge_prefers` picks across every
/// still-nonempty stream — best timestamp for the direction, ties broken by
/// partition then offset, see `merge_prefers`'s own doc comment — decoding
/// and filtering it immediately, so the stopping condition can depend on
/// the filter's verdict rather than waiting for a whole batch to decode.
/// Every popped record advances that partition's taken-offset bookkeeping
/// whether it matched or not; only matches are kept for emission. Sends a
/// mid-chunk `Progress` event every `PROGRESS_INTERVAL` records so a scan
/// hunting a sparse filter match doesn't go quiet for the length of a whole
/// chunk. Returns `None` the moment a send fails — the client is gone, and
/// the caller must stop scanning right there rather than continue against a
/// stream nobody is reading.
async fn merge_chunk_records(
    streams: &mut [VecDeque<RawRecord>],
    args: MergeChunkArgs<'_>,
    tx: &mpsc::Sender<TimelineEvent>,
) -> Option<ChunkTaken> {
    let MergeChunkArgs {
        direction,
        filter,
        handle,
        limit_u64,
        total_matches,
        total_scanned,
        budget,
        gauge,
        may_run_out,
    } = args;
    let mut taken_min: Vec<Option<i64>> = vec![None; streams.len()];
    let mut taken_max: Vec<Option<i64>> = vec![None; streams.len()];
    let mut any_taken = false;
    let mut chunk_matches: Vec<MessageOut> = Vec::new();
    let mut records_popped_this_chunk: u64 = 0;

    loop {
        if total_matches + chunk_matches.len() as u64 >= limit_u64 {
            break;
        }
        // Order can only be guaranteed while every unfinished partition is
        // still represented: an empty stream whose partition has unscanned
        // ground left ends this chunk, and the next one fetches deeper from
        // exactly where this one stopped (see `drained_to_partition_edge`).
        if streams
            .iter()
            .zip(may_run_out)
            .any(|(stream, &may)| stream.is_empty() && !may)
        {
            break;
        }
        let mut best: Option<(usize, &RawRecord)> = None;
        for (i, stream) in streams.iter().enumerate() {
            let Some(candidate) = stream.front() else {
                continue;
            };
            best = match best {
                None => Some((i, candidate)),
                Some((bi, current_best)) => {
                    if merge_prefers(direction, candidate, current_best) {
                        Some((i, candidate))
                    } else {
                        Some((bi, current_best))
                    }
                }
            };
        }
        let Some((i, _)) = best else { break };
        let rec = streams[i]
            .pop_front()
            .expect("index i was just selected from a non-empty front() above");
        let offset = rec.offset;
        taken_min[i] = Some(taken_min[i].map_or(offset, |m| m.min(offset)));
        taken_max[i] = Some(taken_max[i].map_or(offset, |m| m.max(offset)));
        any_taken = true;

        let decoded = fetch::to_one_message_out(rec, handle.schema_registry.as_deref()).await;
        let is_match = filter.as_ref().is_none_or(|f| filter::matches(f, &decoded));
        if is_match {
            chunk_matches.push(decoded);
        }

        records_popped_this_chunk += 1;
        if let Some(scanned) = mid_chunk_progress(total_scanned, records_popped_this_chunk)
            .and_then(|c| gauge_advance(gauge, c))
            && tx
                .send(TimelineEvent::Progress {
                    scanned,
                    matches: total_matches + chunk_matches.len() as u64,
                    budget,
                })
                .await
                .is_err()
        {
            return None;
        }
    }

    Some(ChunkTaken {
        matches: chunk_matches,
        taken_min,
        taken_max,
        any_taken,
    })
}

/// Offset-exact cursor advance per partition — never a record count, which
/// would break on holes: "4 records taken" can span 5 offsets, landing the
/// cursor 1 short of where the scan really got and re-serving already-taken
/// records next page. A **complete** partition whose stream ended this
/// chunk fully drained jumps straight to the window boundary (`w.start` for
/// `Back`, `w.end` for `Forward`): completeness confirms the entire range
/// is accounted for, including any trailing hole past the last real
/// record. A complete partition that still has records left in its stream
/// (the merge hit the match target first) must NOT take that shortcut, or
/// it would skip pending data. Otherwise, a partition with records taken
/// this chunk advances to `min(taken)` for `Back` (the position is an
/// exclusive upper bound) or `max(taken) + 1` for `Forward` (an inclusive
/// lower bound). A partition with nothing taken and not complete-and-
/// drained keeps its old position — the safe default, whether it lost
/// every merge comparison or was incomplete (unknown state).
fn advance_positions(
    cur_positions: &[(i32, i64)],
    windows: &[PartitionRange],
    is_complete: &[bool],
    streams: &[VecDeque<RawRecord>],
    taken_min: &[Option<i64>],
    taken_max: &[Option<i64>],
    direction: Direction,
) -> Vec<(i32, i64)> {
    cur_positions
        .iter()
        .map(|&(p, pos)| {
            let Some(i) = windows.iter().position(|w| w.partition == p) else {
                return (p, pos);
            };
            let w = &windows[i];
            if is_complete[i] && streams[i].is_empty() {
                return (
                    p,
                    match direction {
                        Direction::Back => w.start,
                        Direction::Forward => w.end,
                    },
                );
            }
            match direction {
                Direction::Back => match taken_min[i] {
                    Some(min_offset) => (p, min_offset),
                    None => (p, pos),
                },
                Direction::Forward => match taken_max[i] {
                    Some(max_offset) => (p, max_offset + 1),
                    None => (p, pos),
                },
            }
        })
        .collect()
}

/// Budget charge for one chunk: the exact offset span each partition's
/// position advanced — holes included — never matches or delivered
/// records, so a chunk whose window is all holes still spends budget
/// proportional to the ground it covered (otherwise an unfiltered page
/// could cross an unbounded hole region for free).
fn charge_budget(old_positions: &[(i32, i64)], new_positions: &[(i32, i64)]) -> u64 {
    old_positions
        .iter()
        .zip(new_positions)
        .map(|(&(_, old), &(_, new))| old.abs_diff(new))
        .sum()
}

/// A page is exhausted only once every tracked partition has truly reached
/// its low/high watermark edge in `direction` — the sole end-of-data
/// signal; hitting `limit` or spending the budget ends the page with a
/// resume cursor instead.
fn all_partitions_at_edge(
    positions: &[(i32, i64)],
    watermarks: &[(i32, i64, i64)],
    direction: Direction,
) -> bool {
    positions.iter().all(|&(p, pos)| {
        watermarks
            .iter()
            .find(|(wp, _, _)| *wp == p)
            .is_some_and(|&(_, lo, hi)| at_edge(pos, lo, hi, direction))
    })
}

/// Sends one chunk's matches in display order (the out-of-order
/// policy: offset order within a partition always, timestamp order across
/// partitions — see `chunk_display_order`), then the chunk's own `Progress`
/// event. Returns `false` the moment a send fails, so the caller stops
/// scanning immediately rather than continuing against a stream nobody is
/// reading.
async fn emit_chunk(
    tx: &mpsc::Sender<TimelineEvent>,
    matches: Vec<MessageOut>,
    direction: Direction,
    total_scanned: u64,
    total_matches: u64,
    budget: u64,
    gauge: &AtomicU64,
) -> bool {
    for m in chunk_display_order(matches, direction) {
        if tx.send(TimelineEvent::Match(Box::new(m))).await.is_err() {
            return false;
        }
    }
    tx.send(TimelineEvent::Progress {
        scanned: gauge_settle(gauge, total_scanned),
        matches: total_matches,
        budget,
    })
    .await
    .is_ok()
}

/// Runs one timeline page — filtered or not, `filter: None` behaving as
/// match-everything (the design's "filter-off = match-all, same code
/// path"). Scans and decodes windows of `topic` starting from `positions`,
/// emitting `TimelineEvent`s over an mpsc channel until `limit` matches are
/// found, the topic edge is truly reached, or the per-request scan
/// `budget` is spent. `watermarks` and `positions` are resolved by the
/// caller (`api::messages`); nothing here re-reads them mid-page.
///
/// A page is a loop of chunks, each built from `chunk_span` (how much to
/// request), `plan_chunk_windows` (where), `scan_chunk` (the Kafka round
/// trip), `select_partition_streams` (which fetched records can be
/// trusted), `merge_chunk_records` (the k-way merge, decode, and filter),
/// `advance_positions` + `charge_budget` (committing the chunk), and
/// `emit_chunk` (sending it) — read in that order for the full mechanics of
/// one chunk. Only `all_partitions_at_edge` ends the page with
/// `exhausted: true` and no cursor, the sole end-of-data signal; the other
/// two loop exits (`limit` reached, budget spent) end with
/// `exhausted: false` and a resume cursor, and may legitimately carry ZERO
/// matches (budget spent crossing holes or non-matching records) — an
/// empty page is never a silent stop.
///
/// Failures never leave the page half-reported: a fetch error, a
/// `spawn_blocking` join failure, or `page_made_no_progress` all go out as
/// a terminal `TimelineEvent::Error` and end the stream *without* a
/// `page_end`, so a client can tell "this page finished" from "this page
/// broke". A client disconnect ends the task silently instead — there is
/// nobody left to tell.
pub fn run_page(
    handle: Arc<ClusterHandle>,
    topic: String,
    req: PageRequest,
) -> (mpsc::Receiver<TimelineEvent>, Arc<AtomicBool>) {
    let (tx, rx) = mpsc::channel::<TimelineEvent>(256);
    let cancelled = Arc::new(AtomicBool::new(false));
    let cancel = cancelled.clone();

    tokio::spawn(async move {
        // One fetch consumer for the WHOLE page: its connection/TLS/SASL
        // setup is milliseconds locally but seconds over a WAN, and a scan
        // is many chunks — paying it per chunk is what made real-cluster
        // pages crawl (owner ruling 2026-08-25).
        let warm = fetch::checkout_warm(&handle.name, &topic);
        let source: Arc<dyn ChunkSource> = Arc::new(KafkaChunkSource {
            pool: handle.read_pool.clone(),
            cluster: handle.name.clone(),
        });
        let cluster = handle.name.clone();
        let ending = page_loop(tx, cancelled, handle, topic, req, source, warm).await;
        // A page that ran to its end leaves its unshown records for the
        // reader's next page; error paths inside the loop return `None` and
        // leave nothing behind.
        if let Some(warm) = ending {
            fetch::checkin_warm(&cluster, warm);
        }
    });

    (rx, cancel)
}

/// The chunk loop itself, over any `ChunkSource`. Separated from `run_page`
/// so its page-to-page invariants — never skip a record, never repeat one,
/// never claim exhaustion early — can be driven deterministically from a
/// scripted source in tests, including the partial and out-of-order fetch
/// outcomes a real broker only produces under load.
///
/// Returns the state worth carrying to the reader's next page, or `None`
/// when the page ended in an error or a client disconnect.
async fn page_loop(
    tx: mpsc::Sender<TimelineEvent>,
    cancelled: Arc<AtomicBool>,
    handle: Arc<ClusterHandle>,
    topic: String,
    req: PageRequest,
    source: Arc<dyn ChunkSource>,
    warm: fetch::WarmPage,
) -> Option<fetch::WarmPage> {
    let PageRequest {
        positions,
        watermarks,
        direction,
        limit,
        filter,
        budget,
        starts_a_new_scan,
    } = req;
    // Harden the caller's positions before anything else sees them —
    // they may come from a client-minted cursor (see the doc comment on
    // `clamp_positions`).
    let mut cur_positions = clamp_positions(&positions, &watermarks);
    let limit_u64 = limit as u64;
    let budget = budget.max(1);

    let mut carried = warm.leftovers;
    // A page inherits what an earlier page learned about this link, so
    // only the first stalled chunk on a cold session pays the deadline
    // to discover it.
    let mut span_ceiling = warm.span_ceiling.unwrap_or(u64::MAX);
    let mut wire_bytes_per_decoded_record = warm.wire_bytes_per_decoded_record;
    let (mut chunk_records, mut stall_limit) = if starts_a_new_scan {
        (FIRST_CHUNK_RECORDS, StallLimit::none())
    } else {
        (
            warm.chunk_records.unwrap_or(FIRST_CHUNK_RECORDS),
            warm.stall_limit,
        )
    };
    // The page's one monotonic progress gauge (see `gauge_advance`).
    let gauge = Arc::new(AtomicU64::new(0));

    let mut total_matches: u64 = 0;
    let mut total_scanned: u64 = 0;
    let mut exhausted = false;

    'chunks: loop {
        if total_matches >= limit_u64 || total_scanned >= budget {
            break;
        }
        // Stop on client disconnect (`CancelOnDrop` sets this flag). A
        // cancelled fetch always reports zero progress (see
        // `page_made_no_progress`'s cancellation carve-out), so
        // positions, budget, and `exhausted` all stay frozen — without
        // this check the loop would spin forever, issuing a fresh fetch
        // every pass. No zombie scans.
        if cancelled.load(Ordering::SeqCst) {
            return None;
        }

        let remaining_budget = budget - total_scanned;
        let active = active_partitions(&cur_positions, &watermarks, direction);
        let rows_needed = limit_u64.saturating_sub(total_matches);
        let span = chunk_span(
            &filter,
            offsets_asked_of_each_partition(
                offsets_expected_to_hold(limit_u64, total_scanned, total_matches),
                offsets_expected_to_hold(rows_needed, total_scanned, total_matches),
                active,
            ),
            remaining_budget,
            active,
            span_ceiling,
            chunk_records,
        );
        let ran_at_the_scan_target = filter.is_some() && span == scan_span(chunk_records, active);
        let windows = plan_chunk_windows(
            &cur_positions,
            &watermarks,
            direction,
            span,
            remaining_budget,
        );
        if windows.is_empty() {
            exhausted = true;
            break;
        }

        // What a previous page already fetched for exactly these
        // windows is served from memory; only the rest goes to Kafka.
        let fewest_kept_records_served = if filter.is_none() {
            fewest_kept_records_served_beside_a_fetch(rows_needed, active)
        } else {
            0
        };
        let served = match carried.take() {
            Some(l) => l.serve(direction, &windows, fewest_kept_records_served),
            None => leftovers::Served::nothing(&windows),
        };
        let offsets_in_chunk = range::total(&windows);
        let offsets_fetched = range::total(&served.to_fetch);
        let live = LiveProgress {
            tx: tx.clone(),
            gauge: gauge.clone(),
            base_scanned: total_scanned,
            base_matches: total_matches,
            budget,
        };
        let (outcome, windows) = match scan_chunk(
            &source,
            &topic,
            served.to_fetch,
            wire_bytes_per_decoded_record,
            &cancelled,
            live,
        )
        .await
        {
            Ok((outcome, fetched_windows)) => {
                let mut records = outcome.records;
                records.extend(served.records);
                let mut complete = outcome.complete;
                complete.extend(served.windows.iter().map(|w| w.partition));
                let mut windows = fetched_windows;
                windows.extend(served.windows);
                (
                    fetch::FetchOutcome {
                        records,
                        complete,
                        last_error: outcome.last_error,
                        wire_bytes_per_decoded_record: outcome.wire_bytes_per_decoded_record,
                        took: outcome.took,
                    },
                    windows,
                )
            }
            Err(e) => {
                let _ = tx.send(e.into()).await;
                return None;
            }
        };

        let fetch_took = outcome.took;
        wire_bytes_per_decoded_record = outcome.wire_bytes_per_decoded_record;
        let decoded_record_bytes = decoded_bytes_per_record(&outcome.records);
        let chunk_broker_error = outcome.last_error.clone();
        let delivered = outcome.records.len() as u64;
        let fetched_windows = windows.len();
        let (mut streams, is_complete) =
            select_partition_streams(outcome.records, &windows, &outcome.complete, direction);

        let may_run_out: Vec<bool> = windows
            .iter()
            .zip(&is_complete)
            .map(|(w, &complete)| drained_to_partition_edge(w, &watermarks, direction, complete))
            .collect();
        let merge_args = MergeChunkArgs {
            direction,
            filter: &filter,
            handle: &handle,
            limit_u64,
            total_matches,
            total_scanned,
            budget,
            gauge: &gauge,
            may_run_out: &may_run_out,
        };
        let Some(taken) = merge_chunk_records(&mut streams, merge_args, &tx).await else {
            return None; // client gone mid-chunk
        };

        let new_positions = advance_positions(
            &cur_positions,
            &windows,
            &is_complete,
            &streams,
            &taken.taken_min,
            &taken.taken_max,
            direction,
        );
        // Whatever this chunk fetched but did not take rides the pooled
        // session to the page that will ask for exactly that region.
        carried = leftovers::collect(direction, &windows, &is_complete, streams, &new_positions);

        // Progress guarantee, checked before committing this chunk's
        // results, so a stalled chunk never reaches the normal page_end
        // path.
        let any_incomplete_window = is_complete.iter().any(|&c| !c);
        if page_made_no_progress(
            !taken.any_taken,
            any_incomplete_window,
            cancelled.load(Ordering::SeqCst),
        ) {
            // The deadline cut delivery short, so nothing here can be
            // trusted yet — but that is a measurement of the link, not
            // an anomaly: retry this same chunk asking only for what it
            // just delivered (see `reduced_span`). Positions and the budget
            // stay put; the span comes down, and so does the scan's chunk
            // when this one ran at the scan target.
            if let Some(next) = reduced_span(span, delivered, fetched_windows) {
                span_ceiling = next;
                if ran_at_the_scan_target {
                    let chunk_records_that_stalled = chunk_records;
                    chunk_records = chunk_records_after_a_stall(chunk_records_that_stalled);
                    stall_limit = stall_limit.after_a_stall(Stall {
                        chunk_records_that_stalled,
                        chunk_records_from_now_on: chunk_records,
                    });
                }
                continue 'chunks;
            }
            // Truthful about WHOSE deadline this is (see
            // `no_progress_message`'s own doc comment) — never blames
            // Kafka for our own `fetch_ranges_blocking` cap.
            let _ = tx
                .send(no_progress_error(&handle.name, chunk_broker_error.as_deref()).into())
                .await;
            return None;
        }

        // This chunk did not stall, so let the ceiling recover from any
        // earlier stall (see `grown_span`).
        let recovery_limit = stall_recovery_limit(chunk_records);
        if span_ceiling < recovery_limit {
            span_ceiling = grown_span(span_ceiling, span, delivered, recovery_limit);
        }
        if ran_at_the_scan_target {
            let estimated_whole_chunk_time =
                whole_chunk_fetch_time(fetch_took, offsets_fetched, offsets_in_chunk);
            let fetched_from_the_broker = estimated_whole_chunk_time.is_some();
            if fetched_from_the_broker {
                stall_limit = stall_limit.after_a_clean_chunk(chunk_records);
            }
            chunk_records = grown_chunk_records(
                chunk_records,
                estimated_whole_chunk_time,
                decoded_record_bytes,
                stall_limit.largest_chunk_allowed,
            );
        }
        total_scanned += charge_budget(&cur_positions, &new_positions);
        total_matches += taken.matches.len() as u64;
        exhausted = all_partitions_at_edge(&new_positions, &watermarks, direction);
        cur_positions = new_positions;

        if !emit_chunk(
            &tx,
            taken.matches,
            direction,
            total_scanned,
            total_matches,
            budget,
            &gauge,
        )
        .await
        {
            return None;
        }

        if exhausted {
            break 'chunks;
        }
    }

    let cursor = if exhausted {
        None
    } else {
        Some(
            Cursor {
                direction,
                positions: cur_positions,
            }
            .encode(),
        )
    };
    let _ = tx.send(TimelineEvent::PageEnd { cursor, exhausted }).await;
    // A page that ran to its end leaves a healthy, warm session — and its
    // unshown records — for the reader's next page; error paths above
    // simply drop theirs.
    Some(fetch::WarmPage {
        topic,
        leftovers: carried,
        span_ceiling: Some(span_ceiling),
        wire_bytes_per_decoded_record,
        chunk_records: Some(chunk_records),
        stall_limit,
    })
}

#[cfg(test)]
#[path = "engine_tests.rs"]
mod tests;
