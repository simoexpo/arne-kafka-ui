use super::error::ReadError;
use super::pool::{OffsetSpec, PartitionFetch, PartitionReader};
use crate::error::ApiError;
use crate::message::fetch::{FetchOutcome, RawRecord};
use crate::message::range::PartitionRange;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

pub const FETCH_DEADLINE: Duration = Duration::from_secs(10);
pub const FIRST_RECORD_ALLOWANCE: Duration = Duration::from_secs(20);
pub const MAX_BYTES: i32 = 4 * 1024 * 1024;
const SIZED_FETCH_FLOOR_BYTES: i32 = 64 * 1024;
pub const MAX_WAIT_MS: i32 = 500;
const ERROR_BACKOFF: Duration = Duration::from_millis(500);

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

fn window_max_bytes(remaining_offsets: i64, wire_bytes_per_decoded_record: Option<u64>) -> i32 {
    let Some(wire_bytes_per_decoded_record) = wire_bytes_per_decoded_record else {
        return MAX_BYTES;
    };
    let window_bytes =
        (remaining_offsets.max(1) as u64).saturating_mul(wire_bytes_per_decoded_record);
    let with_margin = window_bytes.saturating_add(window_bytes / 4);
    with_margin.clamp(SIZED_FETCH_FLOOR_BYTES as u64, MAX_BYTES as u64) as i32
}

struct Cursor {
    partition: i32,
    next: i64,
    end: i64,
    complete: bool,
    last_response_decoded_nothing: bool,
}

pub struct WindowsRequest<'a> {
    pub cluster: &'a str,
    pub topic: &'a str,
    pub windows: &'a [PartitionRange],
    pub cap: usize,
    pub wire_bytes_per_decoded_record: Option<u64>,
}

pub async fn fetch_windows(
    reader: &dyn PartitionReader,
    request: WindowsRequest<'_>,
    cancelled: &AtomicBool,
    on_fetched: &mut (dyn FnMut(u64) + Send),
) -> Result<FetchOutcome, ApiError> {
    fetch_windows_within(
        reader,
        request,
        cancelled,
        on_fetched,
        FIRST_RECORD_ALLOWANCE,
    )
    .await
}

fn wire_bytes_per_decoded_record(fetched: &PartitionFetch) -> Option<u64> {
    let decoded = fetched.records.len();
    (decoded > 0).then(|| (fetched.wire_bytes / decoded).max(1) as u64)
}

async fn fetch_windows_within(
    reader: &dyn PartitionReader,
    request: WindowsRequest<'_>,
    cancelled: &AtomicBool,
    on_fetched: &mut (dyn FnMut(u64) + Send),
    first_record_allowance: Duration,
) -> Result<FetchOutcome, ApiError> {
    let WindowsRequest {
        cluster,
        topic,
        windows: ranges,
        cap,
        wire_bytes_per_decoded_record: known_wire_bytes_per_decoded_record,
    } = request;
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
            last_response_decoded_nothing: false,
        })
        .collect();
    if !cursors.is_empty() {
        record_fetch_call(topic);
    }
    let started = Instant::now();
    let mut out: Vec<RawRecord> = Vec::new();
    let mut wire_bytes_per_decoded_record = known_wire_bytes_per_decoded_record;
    let mut last_error: Option<String> = None;
    let mut deadline = Instant::now() + first_record_allowance;

    while cursors.iter().any(|c| !c.complete)
        && Instant::now() < deadline
        && out.len() < cap
        && !cancelled.load(Ordering::SeqCst)
    {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let round: Vec<(i32, i64, i32)> = cursors
            .iter()
            .filter(|c| !c.complete)
            .map(|c| {
                let max_bytes = if c.last_response_decoded_nothing {
                    MAX_BYTES
                } else {
                    window_max_bytes(c.end - c.next, wire_bytes_per_decoded_record)
                };
                (c.partition, c.next, max_bytes)
            })
            .collect();
        let results =
            futures_util::future::join_all(round.iter().map(|&(p, next, max_bytes)| async move {
                (
                    p,
                    max_bytes,
                    tokio::time::timeout(
                        remaining,
                        reader.fetch(topic, p, next, max_bytes, MAX_WAIT_MS),
                    )
                    .await,
                )
            }))
            .await;

        let delivered_before = out.len();
        let mut errored = false;
        for (p, asked_bytes, result) in results {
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
                    wire_bytes_per_decoded_record = self::wire_bytes_per_decoded_record(&fetched)
                        .or(wire_bytes_per_decoded_record);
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
                    let nothing_left_to_deliver = !delivered_any
                        && asked_bytes == MAX_BYTES
                        && fetched.last_stable_offset >= cursor.end;
                    if cursor.next >= cursor.end || nothing_left_to_deliver {
                        cursor.complete = true;
                    }
                    cursor.last_response_decoded_nothing = !delivered_any;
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
        wire_bytes_per_decoded_record,
        took: started.elapsed(),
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
        WindowsRequest {
            cluster,
            topic,
            windows: std::slice::from_ref(&range),
            cap: 1,
            wire_bytes_per_decoded_record: None,
        },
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

    fn response(
        partition: i32,
        offsets: &[i64],
        hw: i64,
        lso: i64,
        log_start: i64,
    ) -> PartitionFetch {
        PartitionFetch {
            partition,
            records: records(partition, offsets),
            wire_bytes: 0,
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
        PartitionRange {
            partition,
            start,
            end,
        }
    }

    fn offsets_of(out: &FetchOutcome) -> Vec<i64> {
        out.records.iter().map(|x| x.offset).collect()
    }

    async fn run(reader: &Scripted, windows: &[PartitionRange], cap: usize) -> FetchOutcome {
        let cancelled = AtomicBool::new(false);
        fetch_windows(
            reader,
            WindowsRequest {
                cluster: "test",
                topic: "t",
                windows,
                cap,
                wire_bytes_per_decoded_record: None,
            },
            &cancelled,
            &mut |_| {},
        )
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
        let empty_answer_to_the_sized_ask = response(0, &[], 20, 20, 0);
        let empty_answer_to_the_full_ask = response(0, &[], 20, 20, 0);
        r.push(0, Ok(empty_answer_to_the_sized_ask));
        r.push(0, Ok(empty_answer_to_the_full_ask));
        let out = run(&r, &[window(0, 10, 14)], usize::MAX).await;
        assert_eq!(out.records.len(), 1);
        assert!(out.complete.contains(&0));
        assert_eq!(r.calls().len(), 3);
    }

    #[tokio::test]
    async fn an_empty_response_with_an_open_transaction_below_the_end_stays_incomplete() {
        let r = Scripted::new();
        r.push(0, Ok(response(0, &[], 14, 12, 0)));
        let cancelled = AtomicBool::new(false);
        let out = fetch_windows_within(
            &r,
            WindowsRequest {
                cluster: "test",
                topic: "t",
                windows: &[window(0, 10, 14)],
                cap: usize::MAX,
                wire_bytes_per_decoded_record: None,
            },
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
            WindowsRequest {
                cluster: "test",
                topic: "t",
                windows: &[window(0, 0, 10)],
                cap: usize::MAX,
                wire_bytes_per_decoded_record: None,
            },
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

    fn sized_response(partition: i32, offsets: &[i64], wire_bytes: usize) -> PartitionFetch {
        PartitionFetch {
            wire_bytes,
            ..response(partition, offsets, 100, 100, 0)
        }
    }

    async fn run_knowing_wire_bytes_per_decoded_record(
        reader: &Scripted,
        windows: &[PartitionRange],
        wire_bytes_per_decoded_record: Option<u64>,
    ) -> FetchOutcome {
        let cancelled = AtomicBool::new(false);
        fetch_windows(
            reader,
            WindowsRequest {
                cluster: "test",
                topic: "t",
                windows,
                cap: usize::MAX,
                wire_bytes_per_decoded_record,
            },
            &cancelled,
            &mut |_| {},
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_fetch_with_a_known_record_size_asks_for_its_window_plus_a_quarter() {
        let r = Scripted::new();
        let first_and_one_past_the_window_end = [0, 100];
        r.push(
            0,
            Ok(sized_response(0, &first_and_one_past_the_window_end, 2_000)),
        );

        run_knowing_wire_bytes_per_decoded_record(&r, &[window(0, 0, 100)], Some(1_000)).await;

        assert_eq!(r.max_bytes.lock().unwrap()[0], 125_000);
    }

    #[tokio::test]
    async fn a_window_larger_than_one_round_trip_still_asks_for_the_ceiling_only() {
        let r = Scripted::new();
        let first_and_one_past_the_window_end = [0, 1_000_000];
        r.push(
            0,
            Ok(sized_response(0, &first_and_one_past_the_window_end, 2_000)),
        );

        run_knowing_wire_bytes_per_decoded_record(&r, &[window(0, 0, 1_000_000)], Some(1_000))
            .await;

        assert_eq!(r.max_bytes.lock().unwrap()[0], MAX_BYTES);
    }

    #[tokio::test]
    async fn a_sized_fetch_never_asks_for_less_than_the_floor() {
        let r = Scripted::new();
        let first_and_one_past_the_window_end = [0, 10];
        r.push(
            0,
            Ok(sized_response(0, &first_and_one_past_the_window_end, 200)),
        );

        run_knowing_wire_bytes_per_decoded_record(&r, &[window(0, 0, 10)], Some(100)).await;

        assert_eq!(r.max_bytes.lock().unwrap()[0], 64 * 1024);
    }

    #[tokio::test]
    async fn the_next_round_is_sized_from_what_the_last_response_showed() {
        let r = Scripted::new();
        r.push(0, Ok(sized_response(0, &[0, 1], 40_000)));
        r.push(0, Ok(sized_response(0, &[2, 3, 4, 5, 6, 7, 8, 9], 160_000)));

        run_knowing_wire_bytes_per_decoded_record(&r, &[window(0, 0, 10)], Some(10_000)).await;

        let asked = r.max_bytes.lock().unwrap().clone();
        assert_eq!(asked, vec![125_000, 200_000]);
    }

    #[tokio::test]
    async fn a_sized_fetch_that_decodes_nothing_is_asked_again_in_full_before_the_window_is_called_done()
     {
        let r = Scripted::new();
        let nothing_decoded_though_the_stable_offset_is_past_the_window =
            response(0, &[], 100, 100, 0);
        r.push(
            0,
            Ok(nothing_decoded_though_the_stable_offset_is_past_the_window),
        );
        r.push(0, Ok(sized_response(0, &[0, 1, 2], 3_000)));

        let out =
            run_knowing_wire_bytes_per_decoded_record(&r, &[window(0, 0, 3)], Some(100_000)).await;

        assert_eq!(offsets_of(&out), vec![0, 1, 2]);
        assert!(out.complete.contains(&0));
        assert_eq!(
            r.max_bytes.lock().unwrap().clone(),
            vec![375_000, MAX_BYTES]
        );
    }

    #[tokio::test]
    async fn the_outcome_reports_the_record_size_it_observed() {
        let r = Scripted::new();
        r.push(0, Ok(sized_response(0, &[0, 1], 4_000)));

        let out = run_knowing_wire_bytes_per_decoded_record(&r, &[window(0, 0, 2)], None).await;

        assert_eq!(out.wire_bytes_per_decoded_record, Some(2_000));
    }

    #[tokio::test]
    async fn a_fetch_that_delivered_nothing_keeps_the_record_size_it_was_given() {
        let r = Scripted::new();
        let empty_answer_to_the_sized_ask = sized_response(0, &[], 0);
        let empty_answer_to_the_full_ask = sized_response(0, &[], 0);
        r.push(0, Ok(empty_answer_to_the_sized_ask));
        r.push(0, Ok(empty_answer_to_the_full_ask));

        let out =
            run_knowing_wire_bytes_per_decoded_record(&r, &[window(0, 0, 2)], Some(700)).await;

        assert_eq!(out.wire_bytes_per_decoded_record, Some(700));
    }

    #[tokio::test]
    async fn offset_out_of_range_below_retention_resumes_at_the_new_earliest() {
        let mut r = Scripted::new();
        r.bounds.insert(0, (12, 20));
        r.push(
            0,
            Err(ReadError::Protocol(
                kafka_protocol::ResponseError::OffsetOutOfRange,
            )),
        );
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
        r.push(
            0,
            Err(ReadError::Protocol(
                kafka_protocol::ResponseError::OffsetOutOfRange,
            )),
        );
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
        let out = fetch_windows(
            &r,
            WindowsRequest {
                cluster: "test",
                topic: "t",
                windows: &[window(0, 0, 4)],
                cap: usize::MAX,
                wire_bytes_per_decoded_record: None,
            },
            &cancelled,
            &mut |_| {
                n += 1;
                if n == 2 {
                    cancelled.store(true, Ordering::SeqCst);
                }
            },
        )
        .await
        .unwrap();
        assert_eq!(out.records.len(), 2);
        assert!(!out.complete.contains(&0));
        assert_eq!(r.calls().len(), 1);
    }

    #[tokio::test]
    async fn a_refusal_is_fatal_and_named_in_product_voice() {
        let r = Scripted::new();
        r.push(
            0,
            Err(ReadError::Protocol(
                kafka_protocol::ResponseError::TopicAuthorizationFailed,
            )),
        );
        let cancelled = AtomicBool::new(false);
        let err = fetch_windows(
            &r,
            WindowsRequest {
                cluster: "test",
                topic: "t",
                windows: &[window(0, 0, 4)],
                cap: usize::MAX,
                wire_bytes_per_decoded_record: None,
            },
            &cancelled,
            &mut |_| {},
        )
        .await
        .unwrap_err();
        assert_eq!(err.code, "broker_refused");
        assert_eq!(
            err.message,
            "Kafka refused to read this topic — authorization failed"
        );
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
        fetch_windows(
            &r,
            WindowsRequest {
                cluster: "test",
                topic: "t",
                windows: &[window(0, 0, 2), window(1, 0, 3)],
                cap: usize::MAX,
                wire_bytes_per_decoded_record: None,
            },
            &cancelled,
            &mut |n| seen.push(n),
        )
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
        fetch_windows(
            &r,
            WindowsRequest {
                cluster: "test",
                topic,
                windows: &[window(0, 5, 5)],
                cap: usize::MAX,
                wire_bytes_per_decoded_record: None,
            },
            &cancelled,
            &mut |_| {},
        )
        .await
        .unwrap();
        assert_eq!(
            fetch_call_count(topic),
            before,
            "nothing went to the broker"
        );
        r.push(0, Ok(response(0, &[5], 6, 6, 0)));
        fetch_windows(
            &r,
            WindowsRequest {
                cluster: "test",
                topic,
                windows: &[window(0, 5, 6)],
                cap: usize::MAX,
                wire_bytes_per_decoded_record: None,
            },
            &cancelled,
            &mut |_| {},
        )
        .await
        .unwrap();
        assert_eq!(fetch_call_count(topic), before + 1);
    }

    #[tokio::test]
    async fn fetch_one_returns_the_record_at_exactly_that_offset_or_none_for_a_hole() {
        let r = Scripted::new();
        r.push(0, Ok(response(0, &[7], 8, 8, 0)));
        assert_eq!(
            fetch_one(&r, "test", "t", 0, 7)
                .await
                .unwrap()
                .map(|x| x.offset),
            Some(7)
        );
        let r = Scripted::new();
        r.push(0, Ok(response(0, &[8], 9, 9, 0)));
        assert_eq!(
            fetch_one(&r, "test", "t", 0, 7)
                .await
                .unwrap()
                .map(|x| x.offset),
            None
        );
    }
}
