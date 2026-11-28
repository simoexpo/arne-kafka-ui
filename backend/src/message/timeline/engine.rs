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

use super::cursor::{Cursor, Direction};
use super::event::TimelineEvent;
use super::leftovers;
use super::merge::{chunk_display_order, merge_prefers};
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

/// How many RECORDS one scan iteration ("chunk") asks for in total, split
/// across the partitions it is still scanning — not a span per partition
/// (owner ruling 2026-08-28, from measurement on a real link): the cost of
/// a chunk is the records it moves, so a per-partition span made a chunk
/// 30× heavier on a 30-partition topic than on a 2-partition one, and every
/// such chunk stalled out its fetch deadline before adapting. Sized so one
/// chunk lands inside a delivery window on a WAN link (~300 rec/s measured
/// over a 10s window). Bigger was tried and lost: a chunk the link cannot
/// deliver stalls, is measured, and is retried smaller (see `reduced_span`),
/// and each retry pays its own connection — so overshooting costs more than
/// the boundary it saves.
const CHUNK_RECORDS: u64 = 2_000;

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
/// back up — never past `CHUNK_RECORDS`, which is all an unstalled page asks
/// for anyway.
fn grown_span(span_ceiling: u64, span_used: u64, delivered: u64) -> u64 {
    // "Filled its window": the fetch delivered essentially everything the
    // chunk asked for, so the deadline is not what stopped it.
    let filled = delivered + delivered / 4 >= span_used;
    if !filled {
        return span_ceiling;
    }
    span_ceiling.saturating_mul(2).min(CHUNK_RECORDS)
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
}

/// The record span this chunk may request per partition: `limit` for an
/// unfiltered page's very first chunk (so an ordinary "give me the latest
/// 100" costs one small fetch instead of a whole chunk's worth of records
/// on the off chance a hole is nearby), otherwise this chunk's share of
/// `CHUNK_RECORDS` — capped to its share of the remaining budget, split
/// only among partitions still active in `direction` (a partition already
/// at its edge contributes no window and must not dilute everyone
/// else's share).
fn chunk_span(
    filter: &Option<Filter>,
    rows_needed: u64,
    remaining_budget: u64,
    active_partitions: u64,
    // What this link has been observed to deliver inside the fetch deadline
    // (see `reduced_span`) — unbounded until a chunk stalls and measures it,
    // then whatever the measurement said, for the rest of the page and any
    // page that reuses the warm session on the same topic.
    span_ceiling: u64,
) -> u64 {
    let per_partition_share = (remaining_budget / active_partitions.max(1)).max(1);
    let base_span = if filter.is_none() {
        // The page's whole count, from every partition. It fetches
        // `rows × partitions` records to show `rows`, which is real waste on
        // a wide topic — but it is also the depth at which the k-way merge
        // below can always order what it holds, so a page is ONE chunk and
        // one connection. Asking for less was measured on a real link
        // (2026-08-28) and lost: with a consumer built per fetch — the only
        // discipline that never skips records — chunk COUNT dominates, and a
        // second chunk costs far more than the records it saves. The
        // over-fetch is softened by keeping what a page does not show (see
        // `timeline::leftovers`).
        rows_needed.max(1)
    } else {
        (CHUNK_RECORDS / active_partitions.max(1)).max(1)
    };
    base_span.min(per_partition_share).min(span_ceiling).max(1)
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
    fn fetch(
        &self,
        topic: &str,
        windows: &[PartitionRange],
        cap: usize,
        reaches_head: &HashSet<i32>,
        cancelled: &AtomicBool,
        on_fetched: &mut dyn FnMut(u64),
    ) -> Result<fetch::FetchOutcome, ApiError>;
}

/// The real source: a consumer per fetch, taken from the ready spares when
/// one is waiting (see `fetch::take_consumer`). One fetch per consumer is
/// the discipline that keeps the view honest; the spares keep it from
/// costing a handshake while a reader waits.
pub(crate) struct KafkaChunkSource {
    pub cfg: crate::config::ClusterConfig,
}

impl ChunkSource for KafkaChunkSource {
    fn fetch(
        &self,
        topic: &str,
        windows: &[PartitionRange],
        cap: usize,
        reaches_head: &HashSet<i32>,
        cancelled: &AtomicBool,
        on_fetched: &mut dyn FnMut(u64),
    ) -> Result<fetch::FetchOutcome, ApiError> {
        fetch::take_consumer(&self.cfg, topic)?.fetch_ranges(
            topic,
            windows,
            cap,
            reaches_head,
            cancelled,
            on_fetched,
        )
    }
}

async fn scan_chunk(
    source: &Arc<dyn ChunkSource>,
    topic: &str,
    windows: Vec<PartitionRange>,
    reaches_head: HashSet<i32>,
    cancelled: &Arc<AtomicBool>,
    live: LiveProgress,
) -> Result<(fetch::FetchOutcome, Vec<PartitionRange>), ApiError> {
    let topic = topic.to_string();
    let task_windows = windows.clone();
    let task_cancelled = cancelled.clone();
    let source = source.clone();
    let outcome = tokio::task::spawn_blocking(move || -> Result<fetch::FetchOutcome, ApiError> {
        let cap = range::total(&task_windows) as usize;
        // The fetch's own live progress: while the chunk is still on the
        // wire, report records received so far (through the page gauge,
        // so it can never contradict the merge's own numbers), at most
        // once per FETCH_PROGRESS_INTERVAL. A send failure is ignored
        // here — the chunk loop's cancellation check owns "client gone".
        let mut last_emit = Instant::now();
        let mut on_fetched = |fetched: u64| {
            if last_emit.elapsed() < FETCH_PROGRESS_INTERVAL {
                return;
            }
            last_emit = Instant::now();
            if let Some(scanned) = gauge_advance(&live.gauge, live.base_scanned + fetched) {
                let _ = live.tx.blocking_send(TimelineEvent::Progress {
                    scanned,
                    matches: live.base_matches,
                    budget: live.budget,
                });
            }
        };
        source.fetch(
            &topic,
            &task_windows,
            cap,
            &reaches_head,
            &task_cancelled,
            &mut on_fetched,
        )
    })
    .await
    .unwrap_or_else(|join_err| Err(ApiError::task_join(join_err)))?;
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
            cfg: handle.config.clone(),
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
        // this check the loop would spin forever, minting a fresh
        // `BaseConsumer` every pass. No zombie scans.
        if cancelled.load(Ordering::SeqCst) {
            return None;
        }

        let remaining_budget = budget - total_scanned;
        let span = chunk_span(
            &filter,
            limit_u64.saturating_sub(total_matches),
            remaining_budget,
            active_partitions(&cur_positions, &watermarks, direction),
            span_ceiling,
        );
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
        let served = match carried.take() {
            Some(l) => l.serve(direction, &windows),
            None => leftovers::Served::nothing(&windows),
        };
        let live = LiveProgress {
            tx: tx.clone(),
            gauge: gauge.clone(),
            base_scanned: total_scanned,
            base_matches: total_matches,
            budget,
        };
        // A window that runs to the partition's head is the only place
        // a `PartitionEOF` can legitimately end the scan (see the poll
        // loop in `fetch`).
        let reaches_head: HashSet<i32> = served
            .to_fetch
            .iter()
            .filter(|w| {
                watermarks
                    .iter()
                    .find(|(p, _, _)| *p == w.partition)
                    .is_some_and(|&(_, _, hi)| w.end >= hi)
            })
            .map(|w| w.partition)
            .collect();
        let (outcome, windows) = match scan_chunk(
            &source,
            &topic,
            served.to_fetch,
            reaches_head,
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
                    },
                    windows,
                )
            }
            Err(e) => {
                let _ = tx.send(e.into()).await;
                return None;
            }
        };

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
            // just delivered (see `reduced_span`). Positions, budget and
            // and the budget all stay put; only the span comes down.
            if let Some(next) = reduced_span(span, delivered, fetched_windows) {
                span_ceiling = next;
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
        if span_ceiling < CHUNK_RECORDS {
            span_ceiling = grown_span(span_ceiling, span, delivered);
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
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::atomic::AtomicUsize;

    /// An in-memory topic and a fetch that behaves like the real one:
    /// delivers a window's records in ASCENDING offset order (as Kafka
    /// does), honours `cap`, and — when told to — cuts a window short and
    /// leaves it out of `complete`, which is exactly what the fetch deadline
    /// does on a loaded or slow link. That last part is the state a live
    /// broker only produces under load, and the reason page-to-page bugs
    /// used to be irreproducible.
    struct ScriptedSource {
        by_partition: HashMap<i32, Vec<(i64, i64)>>, // offset, timestamp
        /// Records one fetch may deliver before its deadline expires; 0 for
        /// an unbounded link. Windows past that budget come back short and
        /// are NOT marked complete — exactly what the fetch deadline does.
        deliver_cap: usize,
        calls: AtomicUsize,
    }

    impl ScriptedSource {
        /// `n` records round-robined across `partitions`, timestamps
        /// strictly increasing with the record index so the expected global
        /// order is unambiguous.
        fn round_robin(
            n: i64,
            partitions: i32,
            deliver_cap: usize,
        ) -> (Self, Vec<(i32, i64, i64)>) {
            let mut by_partition: HashMap<i32, Vec<(i64, i64)>> = HashMap::new();
            let mut next_offset: HashMap<i32, i64> = HashMap::new();
            for i in 0..n {
                let p = (i % partitions as i64) as i32;
                let offset = next_offset.entry(p).or_insert(0);
                by_partition
                    .entry(p)
                    .or_default()
                    .push((*offset, 1_000 + i));
                // Every fourth offset is a hole — transaction markers and
                // compacted tombstones leave exactly this shape, and the
                // window arithmetic has to survive it.
                *offset += if i % 4 == 0 { 2 } else { 1 };
            }
            let watermarks = (0..partitions).map(|p| (p, 0, next_offset[&p])).collect();
            (
                Self {
                    by_partition,
                    deliver_cap,
                    calls: AtomicUsize::new(0),
                },
                watermarks,
            )
        }

        fn value(partition: i32, offset: i64) -> String {
            format!("p{partition}-o{offset}")
        }
    }

    impl ChunkSource for ScriptedSource {
        fn fetch(
            &self,
            _topic: &str,
            windows: &[PartitionRange],
            cap: usize,
            _reaches_head: &HashSet<i32>,
            _cancelled: &AtomicBool,
            on_fetched: &mut dyn FnMut(u64),
        ) -> Result<fetch::FetchOutcome, ApiError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let mut budget = if self.deliver_cap == 0 {
                usize::MAX
            } else {
                self.deliver_cap
            };
            let mut records = Vec::new();
            let mut complete = HashSet::new();
            for w in windows {
                let in_window: Vec<(i64, i64)> = self.by_partition[&w.partition]
                    .iter()
                    .copied()
                    .filter(|(o, _)| *o >= w.start && *o < w.end)
                    .collect();
                // A window is delivered LOW offset first (as Kafka does), so
                // a short delivery is missing exactly the offset a `Back`
                // page needs in order to trust it.
                let take = in_window.len().min(budget);
                budget -= take;
                let whole = take == in_window.len();
                for (offset, ts) in in_window.into_iter().take(take) {
                    records.push(RawRecord {
                        partition: w.partition,
                        offset,
                        timestamp_ms: Some(ts),
                        key: None,
                        value: Some(Self::value(w.partition, offset).into_bytes()),
                        headers: Vec::new(),
                    });
                }
                if whole {
                    complete.insert(w.partition);
                }
            }
            records.truncate(cap);
            on_fetched(records.len() as u64);
            Ok(fetch::FetchOutcome {
                records,
                complete,
                last_error: None,
            })
        }
    }

    fn test_handle() -> Arc<ClusterHandle> {
        Arc::new(
            ClusterHandle::connect(crate::config::ClusterConfig {
                name: "scripted".into(),
                bootstrap: "127.0.0.1:1".into(),
                broker_call_stats_ms: 0,
                sasl: None,
                schema_registry: None,
            })
            .expect("a lazy client, never connected in these tests"),
        )
    }

    /// Walks a whole topic page by page through `page_loop`, following each
    /// page's own resume cursor exactly as the API does, and returns every
    /// value it emitted in order.
    async fn walk_pages(
        source: Arc<dyn ChunkSource>,
        watermarks: Vec<(i32, i64, i64)>,
        limit: usize,
    ) -> Vec<String> {
        let handle = test_handle();
        let mut positions: Vec<(i32, i64)> = watermarks.iter().map(|&(p, _, hi)| (p, hi)).collect();
        let mut seen = Vec::new();
        // Pages inherit the previous page's carried state through the pooled
        // session — its unshown records and its learned span. Modelling that
        // matters: it is the difference between the loop as unit-tested and
        // the loop as it actually runs.
        let mut warm = fetch::WarmPage::cold("scripted-topic");
        for _ in 0..200 {
            let (tx, mut rx) = mpsc::channel::<TimelineEvent>(256);
            let req = PageRequest {
                positions: positions.clone(),
                watermarks: watermarks.clone(),
                direction: Direction::Back,
                limit,
                filter: None,
                budget: 1_000_000,
            };
            let ended = page_loop(
                tx,
                Arc::new(AtomicBool::new(false)),
                handle.clone(),
                "scripted-topic".into(),
                req,
                source.clone(),
                warm,
            )
            .await;
            let Some(carried) = ended else {
                panic!("the page must not error");
            };
            warm = carried;
            let mut cursor = None;
            let mut exhausted = false;
            while let Ok(event) = rx.try_recv() {
                match event {
                    TimelineEvent::Match(m) => {
                        seen.push(m.value.as_ref().map(|v| v.text.clone()).unwrap_or_default());
                    }
                    TimelineEvent::PageEnd {
                        cursor: c,
                        exhausted: e,
                    } => {
                        cursor = c;
                        exhausted = e;
                    }
                    _ => {}
                }
            }
            if exhausted {
                return seen;
            }
            let cursor = cursor.expect("a page that is not exhausted must resume");
            positions = Cursor::decode(&cursor).expect("our own cursor").positions;
        }
        panic!("the walk never reached the end of the topic");
    }

    /// THE invariant, driven deterministically (owner ruling 2026-08-28:
    /// "we can't skip messages or duplicate them in the view"). Every page
    /// size, every partition count, and — crucially — with the fetch cut
    /// short on a schedule, which is what a loaded broker does and what made
    /// this class of bug irreproducible before this seam existed.
    #[tokio::test]
    async fn a_paged_walk_yields_every_record_exactly_once_even_when_fetches_come_up_short() {
        for partitions in [1, 3, 6] {
            for limit in [1, 7, 40] {
                for deliver_cap in [0, 9, 23] {
                    let (source, watermarks) =
                        ScriptedSource::round_robin(120, partitions, deliver_cap);
                    let expected: Vec<String> = {
                        let mut all: Vec<(i64, i32, i64)> = source
                            .by_partition
                            .iter()
                            .flat_map(|(p, recs)| recs.iter().map(move |&(o, ts)| (ts, *p, o)))
                            .collect();
                        all.sort_by(|a, b| b.cmp(a)); // newest first
                        all.into_iter()
                            .map(|(_, p, o)| ScriptedSource::value(p, o))
                            .collect()
                    };
                    let seen = walk_pages(Arc::new(source), watermarks, limit).await;
                    let unique: HashSet<&String> = seen.iter().collect();
                    assert_eq!(
                        unique.len(),
                        seen.len(),
                        "duplicates with partitions={partitions} limit={limit} deliver_cap={deliver_cap}"
                    );
                    assert_eq!(
                        seen, expected,
                        "skips or reordering with partitions={partitions} limit={limit} deliver_cap={deliver_cap}"
                    );
                }
            }
        }
    }

    /// Progress now flows from two producers with different bases — the
    /// fetch loop (records received so far) and the merge loop (records
    /// popped plus prior chunks' offset-based charge). The two counts can
    /// disagree (untrusted partial streams get truncated before merging), so
    /// every emission funnels through one monotonic gauge: a reader must
    /// never see the scanned number go backwards.
    #[test]
    fn progress_gauge_only_reports_strictly_increasing_values() {
        let last = AtomicU64::new(0);
        assert_eq!(gauge_advance(&last, 2_000), Some(2_000));
        assert_eq!(gauge_advance(&last, 2_000), None, "repeat is suppressed");
        assert_eq!(
            gauge_advance(&last, 1_500),
            None,
            "regression is suppressed"
        );
        assert_eq!(gauge_advance(&last, 2_001), Some(2_001));
    }

    /// A chunk's closing progress always emits (it carries the fresh match
    /// count), but its scanned value is clamped to the gauge's maximum so a
    /// truncated merge can't publish a smaller number than the fetch loop
    /// already reported.
    #[test]
    fn progress_gauge_settle_never_goes_backwards_but_always_answers() {
        let last = AtomicU64::new(0);
        assert_eq!(gauge_advance(&last, 5_000), Some(5_000));
        assert_eq!(
            gauge_settle(&last, 4_200),
            5_000,
            "clamped up to what was already shown"
        );
        assert_eq!(gauge_settle(&last, 6_000), 6_000);
        assert_eq!(gauge_advance(&last, 5_500), None, "settle raised the floor");
    }

    /// Two mid-chunk progress emissions in the SAME chunk must report
    /// strictly increasing `scanned` values. The trap this pins: a counter
    /// reset to 0 after each emission makes both emits report
    /// `total_scanned + 2000` — an identical number, i.e. a progress bar
    /// that visibly freezes mid-chunk.
    #[test]
    fn mid_chunk_progress_fires_every_2000_and_never_repeats_within_a_chunk() {
        assert_eq!(mid_chunk_progress(0, 1_999), None);
        let first = mid_chunk_progress(0, 2_000);
        assert_eq!(first, Some(2_000));
        assert_eq!(mid_chunk_progress(0, 3_999), None);
        let second = mid_chunk_progress(0, 4_000);
        assert_eq!(second, Some(4_000));
        assert_ne!(
            first, second,
            "consecutive mid-chunk emissions in one chunk must not repeat the same scanned value"
        );
    }

    #[test]
    fn mid_chunk_progress_scanned_includes_every_earlier_chunks_charge() {
        // `total_scanned` (prior chunks' real, offset-based charge) plus how
        // far this chunk has gotten so far — not just this chunk's count.
        assert_eq!(mid_chunk_progress(10_000, 2_000), Some(12_000));
    }

    /// A chunk asks for a fixed number of RECORDS, split across the
    /// partitions it is scanning — not a fixed span per partition (owner
    /// ruling 2026-08-28, from measurement). The old per-partition span
    /// meant one chunk asked for 30× more on a 30-partition topic than on a
    /// 2-partition one, which on a real link could not be delivered inside
    /// the fetch deadline: every such chunk stalled, measured itself, and
    /// retried — paying a full deadline to learn what arithmetic already
    /// knew.
    #[test]
    fn a_chunk_asks_for_the_same_record_count_however_many_partitions() {
        let big_budget = 1_000_000;
        // A filtered chunk: its size is the scan's, not the page's.
        let filter = Some(filter::Filter::parse("contains", "x", None, None).unwrap());
        let per = |partitions: u64| chunk_span(&filter, 100, big_budget, partitions, u64::MAX);
        assert_eq!(per(1), CHUNK_RECORDS);
        assert_eq!(per(2) * 2, CHUNK_RECORDS);
        assert_eq!(per(20) * 20, CHUNK_RECORDS);
        // Never below one record per partition, however wide the topic.
        assert_eq!(per(CHUNK_RECORDS * 4), 1);
    }

    /// A measured ceiling still wins over the default.
    #[test]
    fn chunk_span_still_respects_the_measured_ceiling() {
        assert_eq!(
            chunk_span(&None, 100, 1_000_000, 2, 37),
            37,
            "a measured ceiling caps the span"
        );
    }

    /// An unfiltered chunk asks every partition for the rows it still
    /// needs. That is `rows × partitions` records fetched to show `rows` —
    /// deliberate: it is the depth at which the merge can order what it
    /// holds, so the page completes in ONE fetch, and with a consumer built
    /// per fetch (the only discipline that never skips records) a second
    /// fetch costs far more than the records it would save.
    #[test]
    fn an_unfiltered_chunk_asks_each_partition_for_the_rows_still_needed() {
        let span =
            |partitions: u64, rows: u64| chunk_span(&None, rows, 1_000_000, partitions, u64::MAX);
        assert_eq!(span(30, 100), 100, "depth does not shrink with width");
        assert_eq!(span(1, 100), 100);
        assert_eq!(span(6, 25), 25);
    }

    /// A stalled chunk is a MEASUREMENT, not an anomaly: the link delivered
    /// `delivered` records inside the fetch deadline, so the retry asks for
    /// a span that size (less a margin) instead of erroring. Owner report
    /// 2026-08-27: a filtered scan on a ~180 rec/s link asked for ~1,966
    /// records per partition, got 1,021 in 10s, and every window was
    /// discarded as untrusted (a `Back` window's position-adjacent offset
    /// arrives LAST) — reported to the user as a bare "fetch deadline".
    #[test]
    fn a_stalled_chunk_retries_with_the_span_the_link_actually_delivered() {
        // 1021 records across 2 windows ⇒ ~510 per partition, ×3/4 margin.
        assert_eq!(reduced_span(5_000, 1_021, 2), Some(382));
    }

    #[test]
    fn a_stalled_chunk_that_delivered_nothing_makes_one_last_minimal_attempt() {
        assert_eq!(reduced_span(4_000, 0, 2), Some(1));
    }

    /// The retry loop must converge even when the measurement is useless
    /// (more delivered than asked for, yet nothing trustworthy): every
    /// retry at least halves the span.
    #[test]
    fn a_stalled_chunk_always_at_least_halves_the_span() {
        assert_eq!(reduced_span(100, 10_000, 1), Some(50));
        assert_eq!(reduced_span(4_000, 10_000, 1), Some(2_000));
    }

    /// A stalled span must be able to recover, or one hiccup leaves the page
    /// crawling for good (measured: a scan collapsed to one record per
    /// partition per fetch and read 44 records in 160s).
    #[test]
    fn a_chunk_that_filled_its_window_lets_the_span_recover() {
        // Delivered essentially everything asked for ⇒ the link can take more.
        assert_eq!(grown_span(100, 100, 100), 200);
        assert_eq!(
            grown_span(100, 100, 85),
            200,
            "close enough counts as filled"
        );
        // Came up short ⇒ hold where we are, do not push a struggling link.
        assert_eq!(grown_span(100, 100, 40), 100);
        // Never past what an unstalled page would ask for anyway.
        assert_eq!(
            grown_span(CHUNK_RECORDS, CHUNK_RECORDS, CHUNK_RECORDS),
            CHUNK_RECORDS
        );
    }

    /// A slow link should crawl, not fail: adaptation keeps going down to a
    /// single record per partition, and only a link that cannot deliver even
    /// that gets the error.
    #[test]
    fn a_stalled_chunk_keeps_adapting_down_to_one_record_before_giving_up() {
        assert_eq!(reduced_span(7, 0, 3), Some(1), "a small span still adapts");
        assert_eq!(reduced_span(2, 0, 1), Some(1));
        assert_eq!(
            reduced_span(1, 0, 1),
            None,
            "one record and still nothing: that is an error"
        );
    }

    /// Nothing taken, a genuinely incomplete (short-read) window, not
    /// cancelled ⇒ a real "no progress" condition that must surface as an
    /// error.
    #[test]
    fn page_made_no_progress_true_when_nothing_taken_and_a_window_is_incomplete() {
        assert!(page_made_no_progress(true, true, false));
    }

    #[test]
    fn page_made_no_progress_false_when_something_was_taken() {
        assert!(!page_made_no_progress(false, true, false));
    }

    /// The case that keeps healthy topics quiet: nothing taken, but every
    /// window was scanned to *completion* — e.g. a chunk whose only content
    /// was legitimate holes (transaction control records, compaction).
    /// That's confirmed, not suspicious, and must never be an error.
    #[test]
    fn page_made_no_progress_false_when_every_window_is_complete() {
        assert!(!page_made_no_progress(true, false, false));
    }

    #[test]
    fn page_made_no_progress_false_when_cancelled() {
        // A client disconnect mid-scan can legitimately leave nothing taken;
        // that's not a broker anomaly and must not be reported as one.
        assert!(!page_made_no_progress(true, true, true));
    }

    /// `page_made_no_progress` trips on OUR OWN `fetch_ranges_blocking`
    /// deadline/cap leaving a window incomplete — the broker itself may be
    /// perfectly healthy. The message must own that, never blame Kafka for
    /// going silent.
    #[test]
    fn no_progress_message_blames_our_own_deadline_not_kafka() {
        let msg = no_progress_message();
        assert_eq!(
            msg,
            "the cluster didn't return new records within the fetch deadline"
        );
        assert!(
            !msg.to_lowercase().contains("kafka"),
            "must not attribute a stall under our own deadline to Kafka going quiet: {msg:?}"
        );
    }

    /// The message owns our deadline — the wire CODE must too. `kafka_error`
    /// and `kafka_timeout` both render under the frontend's "Kafka
    /// unreachable" headline (`describeError`), which would sit directly
    /// above a message saying the deadline was ours: contradictory. A stall
    /// gets its own code, which the frontend renders headline-free.
    #[test]
    fn no_progress_error_code_never_renders_as_kafka_unreachable() {
        let err = no_progress_error("prod", None);
        assert_eq!(err.code, "fetch_deadline");
        assert_eq!(err.message, no_progress_message());
        assert_eq!(err.cluster.as_deref(), Some("prod"));
        assert!(err.retriable, "a stalled fetch is worth retrying");
    }

    /// A deadline that expired while the broker kept ERRORING names the
    /// error — a bare timeout would hide a refusal behind our own cap
    /// (owner ruling 2026-08-25).
    #[test]
    fn no_progress_error_names_the_broker_error_it_kept_seeing() {
        let err = no_progress_error(
            "prod",
            Some("Message consumption error: NotLeaderForPartition"),
        );
        assert_eq!(err.code, "fetch_deadline");
        assert!(
            err.message.contains("NotLeaderForPartition"),
            "the repeated broker error must be named: {}",
            err.message
        );
        assert!(err.message.contains(no_progress_message()));
    }
}
