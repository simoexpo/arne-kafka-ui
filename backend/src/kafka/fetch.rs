use super::error::ReadError;
use super::pool::{OffsetSpec, PartitionReader};
use crate::error::ApiError;
use crate::message::fetch::{FetchOutcome, RawRecord};
use crate::message::range::PartitionRange;
use std::sync::atomic::{AtomicBool, Ordering};
use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

pub const FETCH_DEADLINE: Duration = Duration::from_secs(10);
pub const FIRST_RECORD_ALLOWANCE: Duration = Duration::from_secs(20);
pub const MAX_BYTES: i32 = 4 * 1024 * 1024;
pub const MAX_WAIT_MS: i32 = 500;
const ERROR_BACKOFF: Duration = Duration::from_millis(500);

static FETCH_CALLS: OnceLock<Mutex<HashMap<String, u64>>> = OnceLock::new();

fn record_fetch_call(topic: &str) {
    let calls = FETCH_CALLS.get_or_init(|| Mutex::new(HashMap::new()));
    *calls
        .lock()
        .unwrap()
        .entry(topic.to_string())
        .or_insert(0) += 1;
}

pub fn fetch_call_count(topic: &str) -> u64 {
    FETCH_CALLS
        .get()
        .and_then(|m| m.lock().unwrap().get(topic).copied())
        .unwrap_or(0)
}

struct Cursor {
    partition: i32,
    next: i64,
    end: i64,
    complete: bool,
}

pub async fn fetch_windows(
    reader: &dyn PartitionReader,
    cluster: &str,
    topic: &str,
    ranges: &[PartitionRange],
    cap: usize,
    cancelled: &AtomicBool,
    on_fetched: &mut (dyn FnMut(u64) + Send),
) -> Result<FetchOutcome, ApiError> {
    fetch_windows_within(
        reader,
        cluster,
        topic,
        ranges,
        cap,
        cancelled,
        on_fetched,
        FIRST_RECORD_ALLOWANCE,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn fetch_windows_within(
    reader: &dyn PartitionReader,
    cluster: &str,
    topic: &str,
    ranges: &[PartitionRange],
    cap: usize,
    cancelled: &AtomicBool,
    on_fetched: &mut (dyn FnMut(u64) + Send),
    first_record_allowance: Duration,
) -> Result<FetchOutcome, ApiError> {
    let mut complete: HashSet<i32> = ranges
        .iter()
        .filter(|r| r.start >= r.end)
        .map(|r| r.partition)
        .collect();
    let mut cursors: Vec<Cursor> = ranges
        .iter()
        .filter(|r| r.start < r.end)
        .map(|r| Cursor {
            partition: r.partition,
            next: r.start,
            end: r.end,
            complete: false,
        })
        .collect();
    if !cursors.is_empty() {
        record_fetch_call(topic);
    }
    let mut out: Vec<RawRecord> = Vec::new();
    let mut last_error: Option<String> = None;
    let mut deadline = Instant::now() + first_record_allowance;

    while cursors.iter().any(|c| !c.complete)
        && Instant::now() < deadline
        && out.len() < cap
        && !cancelled.load(Ordering::SeqCst)
    {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let round: Vec<(i32, i64)> = cursors
            .iter()
            .filter(|c| !c.complete)
            .map(|c| (c.partition, c.next))
            .collect();
        let results = futures_util::future::join_all(round.iter().map(|&(p, next)| async move {
            (
                p,
                tokio::time::timeout(
                    remaining,
                    reader.fetch(topic, p, next, MAX_BYTES, MAX_WAIT_MS),
                )
                .await,
            )
        }))
        .await;

        let delivered_before = out.len();
        let mut errored = false;
        for (p, result) in results {
            let cursor = cursors
                .iter_mut()
                .find(|c| c.partition == p)
                .expect("a cursor per fetched partition");
            match result {
                Err(_) => {}
                Ok(Err(e)) if e.is_fatal_for_fetch() => {
                    return Err(e.into_api(cluster, "read records"));
                }
                Ok(Err(ReadError::Protocol(kafka_protocol::ResponseError::OffsetOutOfRange))) => {
                    let bounds = reader
                        .offsets(topic, &[(p, OffsetSpec::Earliest), (p, OffsetSpec::Latest)])
                        .await
                        .map_err(|e| e.into_api(cluster, "read partition bounds"))?;
                    let lo = bounds.first().map(|b| b.1).unwrap_or(cursor.next);
                    let hi = bounds.get(1).map(|b| b.1).unwrap_or(cursor.next);
                    if cursor.next < lo {
                        cursor.next = lo;
                    }
                    if cursor.next >= hi || cursor.next >= cursor.end {
                        cursor.complete = true;
                    }
                }
                Ok(Err(e)) => {
                    if last_error.is_none() {
                        tracing::warn!(cluster, topic, partition = p, error = %e, "fetch failed, retrying");
                    }
                    last_error = Some(e.to_string());
                    errored = true;
                }
                Ok(Ok(fetched)) => {
                    let mut delivered_any = false;
                    for mut record in fetched.records {
                        if record.offset < cursor.next {
                            continue;
                        }
                        if record.offset >= cursor.end {
                            cursor.complete = true;
                            break;
                        }
                        if out.len() >= cap {
                            break;
                        }
                        record.partition = p;
                        cursor.next = record.offset + 1;
                        delivered_any = true;
                        out.push(record);
                        if out.len() == 1 {
                            deadline = Instant::now() + FETCH_DEADLINE;
                        }
                        on_fetched(out.len() as u64);
                    }
                    if cursor.next >= cursor.end
                        || (!delivered_any && fetched.last_stable_offset >= cursor.end)
                    {
                        cursor.complete = true;
                    }
                }
            }
        }
        if out.len() == delivered_before {
            if errored {
                let pause = ERROR_BACKOFF.min(deadline.saturating_duration_since(Instant::now()));
                tokio::time::sleep(pause).await;
            } else {
                tokio::task::yield_now().await;
            }
        }
    }

    complete.extend(cursors.iter().filter(|c| c.complete).map(|c| c.partition));
    Ok(FetchOutcome {
        records: out,
        complete,
        last_error,
    })
}

pub async fn fetch_one(
    reader: &dyn PartitionReader,
    cluster: &str,
    topic: &str,
    partition: i32,
    offset: i64,
) -> Result<Option<RawRecord>, ApiError> {
    let range = PartitionRange {
        partition,
        start: offset,
        end: offset + 1,
    };
    let cancelled = AtomicBool::new(false);
    let outcome = fetch_windows(
        reader,
        cluster,
        topic,
        std::slice::from_ref(&range),
        1,
        &cancelled,
        &mut |_| {},
    )
    .await?;
    Ok(outcome.records.into_iter().find(|r| r.offset == offset))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kafka::pool::PartitionFetch;
    use futures_util::future::BoxFuture;
    use std::collections::{HashMap, VecDeque};
    use std::sync::Mutex;

    struct Scripted {
        responses: Mutex<HashMap<i32, VecDeque<Result<PartitionFetch, ReadError>>>>,
        bounds: HashMap<i32, (i64, i64)>,
        calls: Mutex<Vec<(i32, i64)>>,
        max_waits: Mutex<Vec<i32>>,
        max_bytes: Mutex<Vec<i32>>,
    }

    impl Scripted {
        fn new() -> Self {
            Scripted {
                responses: Mutex::new(HashMap::new()),
                bounds: HashMap::new(),
                calls: Mutex::new(vec![]),
                max_waits: Mutex::new(vec![]),
                max_bytes: Mutex::new(vec![]),
            }
        }

        fn push(&self, partition: i32, r: Result<PartitionFetch, ReadError>) {
            self.responses
                .lock()
                .unwrap()
                .entry(partition)
                .or_default()
                .push_back(r);
        }

        fn calls(&self) -> Vec<(i32, i64)> {
            self.calls.lock().unwrap().clone()
        }
    }

    fn records(partition: i32, offsets: &[i64]) -> Vec<RawRecord> {
        offsets
            .iter()
            .map(|&o| RawRecord {
                partition,
                offset: o,
                timestamp_ms: Some(o),
                key: None,
                value: Some(format!("v{o}").into_bytes()),
                headers: vec![],
            })
            .collect()
    }

    fn response(partition: i32, offsets: &[i64], hw: i64, lso: i64, log_start: i64) -> PartitionFetch {
        PartitionFetch {
            partition,
            records: records(partition, offsets),
            high_watermark: hw,
            last_stable_offset: lso,
            log_start_offset: log_start,
        }
    }

    impl PartitionReader for Scripted {
        fn fetch<'a>(
            &'a self,
            _topic: &'a str,
            partition: i32,
            offset: i64,
            max_bytes: i32,
            max_wait_ms: i32,
        ) -> BoxFuture<'a, Result<PartitionFetch, ReadError>> {
            self.calls.lock().unwrap().push((partition, offset));
            self.max_waits.lock().unwrap().push(max_wait_ms);
            self.max_bytes.lock().unwrap().push(max_bytes);
            let next = self
                .responses
                .lock()
                .unwrap()
                .get_mut(&partition)
                .and_then(|q| q.pop_front());
            Box::pin(async move { next.unwrap_or_else(|| Ok(response(partition, &[], 0, 0, 0))) })
        }

        fn offsets<'a>(
            &'a self,
            _topic: &'a str,
            wanted: &'a [(i32, OffsetSpec)],
        ) -> BoxFuture<'a, Result<Vec<(i32, i64)>, ReadError>> {
            let out = wanted
                .iter()
                .map(|(p, spec)| {
                    let (lo, hi) = self.bounds[p];
                    let at = match spec {
                        OffsetSpec::Earliest => lo,
                        OffsetSpec::Latest => hi,
                        OffsetSpec::Timestamp(_) => lo,
                    };
                    (*p, at)
                })
                .collect();
            Box::pin(async move { Ok(out) })
        }
    }

    fn window(partition: i32, start: i64, end: i64) -> PartitionRange {
        PartitionRange { partition, start, end }
    }

    fn offsets_of(out: &FetchOutcome) -> Vec<i64> {
        out.records.iter().map(|x| x.offset).collect()
    }

    async fn run(reader: &Scripted, windows: &[PartitionRange], cap: usize) -> FetchOutcome {
        let cancelled = AtomicBool::new(false);
        fetch_windows(reader, "test", "t", windows, cap, &cancelled, &mut |_| {})
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn a_window_delivered_up_to_its_end_is_complete() {
        let r = Scripted::new();
        r.push(0, Ok(response(0, &[10, 11, 12], 13, 13, 0)));
        let out = run(&r, &[window(0, 10, 13)], usize::MAX).await;
        assert_eq!(offsets_of(&out), vec![10, 11, 12]);
        assert!(out.complete.contains(&0));
        assert_eq!(r.calls().len(), 1, "no fetch past the window end");
    }

    #[tokio::test]
    async fn records_at_or_past_the_window_end_are_not_delivered() {
        let r = Scripted::new();
        r.push(0, Ok(response(0, &[10, 11, 12, 13, 14], 15, 15, 0)));
        let out = run(&r, &[window(0, 10, 13)], usize::MAX).await;
        assert_eq!(offsets_of(&out), vec![10, 11, 12]);
        assert!(out.complete.contains(&0));
    }

    #[tokio::test]
    async fn a_short_response_continues_from_the_last_offset_plus_one() {
        let r = Scripted::new();
        r.push(0, Ok(response(0, &[10, 11], 20, 20, 0)));
        r.push(0, Ok(response(0, &[12, 13], 20, 20, 0)));
        let out = run(&r, &[window(0, 10, 14)], usize::MAX).await;
        assert_eq!(out.records.len(), 4);
        assert_eq!(r.calls(), vec![(0, 10), (0, 12)]);
        assert!(out.complete.contains(&0));
    }

    #[tokio::test]
    async fn an_empty_response_with_the_stable_offset_past_the_end_means_the_rest_is_holes() {
        let r = Scripted::new();
        r.push(0, Ok(response(0, &[10], 20, 20, 0)));
        r.push(0, Ok(response(0, &[], 20, 20, 0)));
        let out = run(&r, &[window(0, 10, 14)], usize::MAX).await;
        assert_eq!(out.records.len(), 1);
        assert!(out.complete.contains(&0));
    }

    #[tokio::test]
    async fn an_empty_response_with_an_open_transaction_below_the_end_stays_incomplete() {
        let r = Scripted::new();
        r.push(0, Ok(response(0, &[], 14, 12, 0)));
        let cancelled = AtomicBool::new(false);
        let out = fetch_windows_within(
            &r,
            "test",
            "t",
            &[window(0, 10, 14)],
            usize::MAX,
            &cancelled,
            &mut |_| {},
            Duration::from_millis(200),
        )
        .await
        .unwrap();
        assert!(out.records.is_empty());
        assert!(!out.complete.contains(&0));
    }

    #[tokio::test]
    async fn a_failing_partition_is_retried_with_a_backoff_not_a_storm() {
        let r = Scripted::new();
        for _ in 0..1000 {
            r.push(0, Err(ReadError::Transport("broker down".into())));
        }
        let cancelled = AtomicBool::new(false);
        let out = fetch_windows_within(
            &r,
            "test",
            "t",
            &[window(0, 0, 10)],
            usize::MAX,
            &cancelled,
            &mut |_| {},
            Duration::from_millis(600),
        )
        .await
        .unwrap();
        let calls = r.calls().len();
        assert!(calls <= 4, "{calls} fetches in 600ms is a storm");
        assert_eq!(out.last_error.as_deref(), Some("broker down"));
    }

    #[tokio::test]
    async fn every_fetch_long_polls_at_the_broker_instead_of_spinning() {
        let r = Scripted::new();
        r.push(0, Ok(response(0, &[0], 1, 1, 0)));
        run(&r, &[window(0, 0, 1)], usize::MAX).await;
        assert_eq!(r.max_waits.lock().unwrap().as_slice(), &[MAX_WAIT_MS]);
    }

    #[tokio::test]
    async fn a_round_trip_may_carry_a_real_batch_and_a_large_message_stays_readable() {
        let r = Scripted::new();
        r.push(0, Ok(response(0, &[0], 1, 1, 0)));
        run(&r, &[window(0, 0, 1)], usize::MAX).await;
        let asked = r.max_bytes.lock().unwrap()[0];
        assert!(asked >= 4 * 1024 * 1024, "{asked}");
    }

    #[tokio::test]
    async fn offset_out_of_range_below_retention_resumes_at_the_new_earliest() {
        let mut r = Scripted::new();
        r.bounds.insert(0, (12, 20));
        r.push(0, Err(ReadError::Protocol(kafka_protocol::ResponseError::OffsetOutOfRange)));
        r.push(0, Ok(response(0, &[12, 13], 20, 20, 12)));
        let out = run(&r, &[window(0, 10, 14)], usize::MAX).await;
        assert_eq!(offsets_of(&out), vec![12, 13]);
        assert!(out.complete.contains(&0));
        assert_eq!(r.calls(), vec![(0, 10), (0, 12)]);
    }

    #[tokio::test]
    async fn offset_out_of_range_past_the_head_is_complete_with_nothing() {
        let mut r = Scripted::new();
        r.bounds.insert(0, (0, 10));
        r.push(0, Err(ReadError::Protocol(kafka_protocol::ResponseError::OffsetOutOfRange)));
        let out = run(&r, &[window(0, 10, 14)], usize::MAX).await;
        assert!(out.records.is_empty());
        assert!(out.complete.contains(&0));
    }

    #[tokio::test]
    async fn the_cap_stops_delivery_and_leaves_the_window_incomplete() {
        let r = Scripted::new();
        r.push(0, Ok(response(0, &[0, 1, 2, 3, 4], 10, 10, 0)));
        let out = run(&r, &[window(0, 0, 10)], 3).await;
        assert_eq!(out.records.len(), 3);
        assert!(!out.complete.contains(&0));
    }

    #[tokio::test]
    async fn cancellation_stops_before_the_next_fetch() {
        let r = Scripted::new();
        r.push(0, Ok(response(0, &[0, 1], 10, 10, 0)));
        r.push(0, Ok(response(0, &[2, 3], 10, 10, 0)));
        let cancelled = AtomicBool::new(false);
        let mut n = 0;
        let out = fetch_windows(&r, "test", "t", &[window(0, 0, 4)], usize::MAX, &cancelled, &mut |_| {
            n += 1;
            if n == 2 {
                cancelled.store(true, Ordering::SeqCst);
            }
        })
        .await
        .unwrap();
        assert_eq!(out.records.len(), 2);
        assert!(!out.complete.contains(&0));
        assert_eq!(r.calls().len(), 1);
    }

    #[tokio::test]
    async fn a_refusal_is_fatal_and_named_in_product_voice() {
        let r = Scripted::new();
        r.push(0, Err(ReadError::Protocol(kafka_protocol::ResponseError::TopicAuthorizationFailed)));
        let cancelled = AtomicBool::new(false);
        let err = fetch_windows(&r, "test", "t", &[window(0, 0, 4)], usize::MAX, &cancelled, &mut |_| {})
            .await
            .unwrap_err();
        assert_eq!(err.code, "broker_refused");
        assert_eq!(err.message, "Kafka refused to read this topic — authorization failed");
    }

    #[tokio::test]
    async fn a_transient_error_is_remembered_not_fatal() {
        let r = Scripted::new();
        r.push(0, Err(ReadError::Transport("connection reset".into())));
        r.push(0, Ok(response(0, &[0, 1], 2, 2, 0)));
        let out = run(&r, &[window(0, 0, 2)], usize::MAX).await;
        assert_eq!(out.records.len(), 2);
        assert_eq!(out.last_error.as_deref(), Some("connection reset"));
    }

    #[tokio::test]
    async fn progress_is_cumulative_across_partitions_and_strictly_increasing() {
        let r = Scripted::new();
        r.push(0, Ok(response(0, &[0, 1], 2, 2, 0)));
        r.push(1, Ok(response(1, &[0, 1, 2], 3, 3, 0)));
        let cancelled = AtomicBool::new(false);
        let mut seen = Vec::new();
        fetch_windows(&r, "test", "t", &[window(0, 0, 2), window(1, 0, 3)], usize::MAX, &cancelled, &mut |n| {
            seen.push(n)
        })
        .await
        .unwrap();
        assert_eq!(*seen.last().unwrap(), 5);
        assert!(seen.windows(2).all(|w| w[0] < w[1]));
    }

    #[tokio::test]
    async fn empty_windows_are_trivially_complete_and_cost_no_fetch() {
        let r = Scripted::new();
        let out = run(&r, &[window(0, 5, 5), window(1, 7, 3)], usize::MAX).await;
        assert!(out.complete.contains(&0) && out.complete.contains(&1));
        assert!(r.calls().is_empty());
    }

    #[tokio::test]
    async fn windows_with_nothing_to_fetch_count_no_fetch_call() {
        let r = Scripted::new();
        let topic = "fetch-count-topic-empty";
        let cancelled = AtomicBool::new(false);
        let before = fetch_call_count(topic);
        fetch_windows(&r, "test", topic, &[window(0, 5, 5)], usize::MAX, &cancelled, &mut |_| {})
            .await
            .unwrap();
        assert_eq!(fetch_call_count(topic), before, "nothing went to the broker");
        r.push(0, Ok(response(0, &[5], 6, 6, 0)));
        fetch_windows(&r, "test", topic, &[window(0, 5, 6)], usize::MAX, &cancelled, &mut |_| {})
            .await
            .unwrap();
        assert_eq!(fetch_call_count(topic), before + 1);
    }

    #[tokio::test]
    async fn fetch_one_returns_the_record_at_exactly_that_offset_or_none_for_a_hole() {
        let r = Scripted::new();
        r.push(0, Ok(response(0, &[7], 8, 8, 0)));
        assert_eq!(fetch_one(&r, "test", "t", 0, 7).await.unwrap().map(|x| x.offset), Some(7));
        let r = Scripted::new();
        r.push(0, Ok(response(0, &[8], 9, 9, 0)));
        assert_eq!(fetch_one(&r, "test", "t", 0, 7).await.unwrap().map(|x| x.offset), None);
    }
}
