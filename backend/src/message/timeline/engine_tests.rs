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
    observed_wire_bytes_per_decoded_record: Option<u64>,
    wire_bytes_per_decoded_record_given: std::sync::Mutex<Vec<Option<u64>>>,
    offsets_asked_per_fetch: std::sync::Mutex<Vec<u64>>,
    value_padding_bytes: usize,
    deliver_cap_per_fetch: std::sync::Mutex<VecDeque<usize>>,
    every_fetch_takes: Duration,
    fetch_takes_per_fetch: std::sync::Mutex<VecDeque<Duration>>,
}

impl ScriptedSource {
    /// `n` records round-robined across `partitions`, timestamps
    /// strictly increasing with the record index so the expected global
    /// order is unambiguous.
    fn round_robin(n: i64, partitions: i32, deliver_cap: usize) -> (Self, Vec<(i32, i64, i64)>) {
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
                observed_wire_bytes_per_decoded_record: None,
                wire_bytes_per_decoded_record_given: std::sync::Mutex::new(Vec::new()),
                offsets_asked_per_fetch: std::sync::Mutex::new(Vec::new()),
                value_padding_bytes: 0,
                deliver_cap_per_fetch: std::sync::Mutex::new(VecDeque::new()),
                every_fetch_takes: Duration::ZERO,
                fetch_takes_per_fetch: std::sync::Mutex::new(VecDeque::new()),
            },
            watermarks,
        )
    }

    fn with_two_empty_offsets_after_every_record(
        n: i64,
        partitions: i32,
    ) -> (Self, Vec<(i32, i64, i64)>) {
        let (mut source, _) = Self::round_robin(n, partitions, 0);
        for records in source.by_partition.values_mut() {
            for (index, record) in records.iter_mut().enumerate() {
                record.0 = index as i64 * 3;
            }
        }
        let watermarks = (0..partitions)
            .map(|p| (p, 0, source.by_partition[&p].len() as i64 * 3))
            .collect();
        (source, watermarks)
    }

    fn with_empty_offsets_in_uneven_runs(n: usize) -> (Self, Vec<(i32, i64, i64)>) {
        const PARTITION_OF_EACH_RECORD: [i32; 24] = [
            1, 1, 2, 2, 0, 0, 0, 2, 2, 2, 2, 1, 1, 1, 1, 1, 0, 2, 0, 1, 1, 0, 1, 1,
        ];
        const EMPTY_OFFSETS_BELOW_EACH_RECORD: [i64; 12] = [1, 0, 2, 5, 0, 1, 17, 0, 1, 3, 1, 8];
        const RECORDS_IN_THE_DENSE_HEAD: usize = 25;
        let (mut source, _) = Self::round_robin(1, 1, 0);
        source.by_partition.clear();
        let head_offset = 100_000;
        let mut next_offset_down =
            HashMap::from([(0, head_offset), (1, head_offset), (2, head_offset)]);
        let mut records_of = HashMap::from([(0, 0usize), (1, 0), (2, 0)]);
        for newest_first in 0..n {
            let partition = PARTITION_OF_EACH_RECORD[newest_first % PARTITION_OF_EACH_RECORD.len()];
            let nth_in_partition = records_of[&partition];
            let offset = next_offset_down[&partition] - 1;
            let timestamp = 1_000_000 - newest_first as i64;
            source
                .by_partition
                .entry(partition)
                .or_default()
                .insert(0, (offset, timestamp));
            let empty_below = if nth_in_partition < RECORDS_IN_THE_DENSE_HEAD {
                0
            } else {
                EMPTY_OFFSETS_BELOW_EACH_RECORD[(nth_in_partition + partition as usize)
                    % EMPTY_OFFSETS_BELOW_EACH_RECORD.len()]
            };
            next_offset_down.insert(partition, offset - empty_below);
            records_of.insert(partition, nth_in_partition + 1);
        }
        let watermarks = (0..3)
            .map(|p| (p, source.by_partition[&p][0].0, head_offset))
            .collect();
        (source, watermarks)
    }

    /// The first page ends exactly as the sparse partition's fetched
    /// records run out, so that partition keeps nothing for the next page.
    fn of_dense_partitions_and_a_sparse_one(
        page_size: i64,
        dense_partitions: i32,
        kept_on_the_first_dense_partition: i64,
    ) -> (Self, Vec<(i32, i64, i64)>) {
        let offsets_at_the_top_the_older_sparse_records_stay_clear_of = 40;
        assert!(
            kept_on_the_first_dense_partition <= page_size
                && page_size <= offsets_at_the_top_the_older_sparse_records_stay_clear_of
        );
        let (mut source, _) = Self::round_robin(1, 1, 0);
        let sparse_partition = dense_partitions;
        let rows_of_the_first_dense_partition = page_size - kept_on_the_first_dense_partition;
        let rows_of_the_sparse_partition = kept_on_the_first_dense_partition;
        let first_dense: Vec<(i64, i64)> = (900..1_000)
            .map(|offset| {
                (
                    offset,
                    if offset >= 1_000 - rows_of_the_first_dense_partition {
                        9_500 + offset
                    } else {
                        5_000 + offset
                    },
                )
            })
            .collect();
        let mut sparse: Vec<(i64, i64)> = (900..1_000
            - offsets_at_the_top_the_older_sparse_records_stay_clear_of)
            .step_by(3)
            .map(|offset| (offset, offset))
            .collect();
        sparse.extend(
            (1_000 - rows_of_the_sparse_partition..1_000).map(|offset| (offset, 9_000 + offset)),
        );
        source.by_partition = HashMap::from([(0, first_dense), (sparse_partition, sparse)]);
        for other_dense in 1..dense_partitions {
            source.by_partition.insert(
                other_dense,
                (900..1_000)
                    .map(|offset| (offset, 2_000 + offset))
                    .collect(),
            );
        }
        (
            source,
            (0..=dense_partitions).map(|p| (p, 900, 1_000)).collect(),
        )
    }

    fn with_one_partition_far_sparser_than_the_others(
        partitions: i32,
    ) -> (Self, Vec<(i32, i64, i64)>) {
        let (mut source, mut watermarks) =
            Self::with_two_empty_offsets_after_every_record(200 * partitions as i64, partitions);
        let sparse = source.by_partition.get_mut(&0).unwrap();
        for (index, record) in sparse.iter_mut().enumerate() {
            record.0 = index as i64 * 30;
        }
        watermarks[0] = (0, 0, sparse.len() as i64 * 30);
        (source, watermarks)
    }

    fn values_newest_first(&self) -> Vec<String> {
        let mut newest_first: Vec<(i64, i32, i64)> = self
            .by_partition
            .iter()
            .flat_map(|(p, records)| {
                records
                    .iter()
                    .map(move |&(offset, timestamp)| (timestamp, *p, offset))
            })
            .collect();
        newest_first.sort_by(|a, b| b.cmp(a));
        newest_first
            .into_iter()
            .map(|(_, p, offset)| Self::value(p, offset))
            .collect()
    }

    fn value(partition: i32, offset: i64) -> String {
        format!("p{partition}-o{offset}")
    }
}

impl ChunkSource for ScriptedSource {
    fn fetch<'a>(
        &'a self,
        _topic: &'a str,
        windows: &'a [PartitionRange],
        cap: usize,
        wire_bytes_per_decoded_record: Option<u64>,
        _cancelled: &'a AtomicBool,
        on_fetched: &'a mut (dyn FnMut(u64) + Send),
    ) -> BoxFuture<'a, Result<fetch::FetchOutcome, ApiError>> {
        self.wire_bytes_per_decoded_record_given
            .lock()
            .unwrap()
            .push(wire_bytes_per_decoded_record);
        self.offsets_asked_per_fetch
            .lock()
            .unwrap()
            .push(range::total(windows));
        Box::pin(async move { self.fetch_sync(windows, cap, on_fetched) })
    }
}

impl ScriptedSource {
    fn padded_value(&self, partition: i32, offset: i64) -> Vec<u8> {
        let mut value = Self::value(partition, offset).into_bytes();
        value.resize(value.len() + self.value_padding_bytes, b'.');
        value
    }

    fn fetch_sync(
        &self,
        windows: &[PartitionRange],
        cap: usize,
        on_fetched: &mut (dyn FnMut(u64) + Send),
    ) -> Result<fetch::FetchOutcome, ApiError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let deliver_cap = self
            .deliver_cap_per_fetch
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(self.deliver_cap);
        let mut budget = if deliver_cap == 0 {
            usize::MAX
        } else {
            deliver_cap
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
                    value: Some(self.padded_value(w.partition, offset)),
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
            wire_bytes_per_decoded_record: self.observed_wire_bytes_per_decoded_record,
            took: self
                .fetch_takes_per_fetch
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(self.every_fetch_takes),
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
            actions: Default::default(),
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
            starts_a_new_scan: true,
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
                let expected = source.values_newest_first();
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

struct ScriptedPage {
    limit: usize,
    filter: Option<Filter>,
    budget: u64,
    starts_a_new_scan: bool,
}

impl ScriptedPage {
    fn unfiltered(limit: usize) -> Self {
        ScriptedPage {
            limit,
            filter: None,
            budget: 1_000_000,
            starts_a_new_scan: true,
        }
    }

    fn scan_matching_nothing(budget: u64, starts_a_new_scan: bool) -> Self {
        ScriptedPage {
            limit: 100,
            filter: Some(Filter::parse("contains", "matches-no-record", None, None).unwrap()),
            budget,
            starts_a_new_scan,
        }
    }
}

async fn one_page_back_from_the_head(
    source: Arc<ScriptedSource>,
    watermarks: &[(i32, i64, i64)],
    page: ScriptedPage,
    warm: fetch::WarmPage,
) -> fetch::WarmPage {
    one_page_back(source, watermarks, head_of(watermarks), page, warm)
        .await
        .0
}

fn head_of(watermarks: &[(i32, i64, i64)]) -> Vec<(i32, i64)> {
    watermarks.iter().map(|&(p, _, hi)| (p, hi)).collect()
}

async fn one_page_back(
    source: Arc<ScriptedSource>,
    watermarks: &[(i32, i64, i64)],
    positions: Vec<(i32, i64)>,
    page: ScriptedPage,
    warm: fetch::WarmPage,
) -> (fetch::WarmPage, Vec<(i32, i64)>, usize) {
    let (tx, mut rx) = mpsc::channel::<TimelineEvent>(256);
    let what_the_page_delivered = tokio::spawn(async move {
        let mut ended_on = Vec::new();
        let mut rows = 0;
        while let Some(event) = rx.recv().await {
            match event {
                TimelineEvent::Match(_) => rows += 1,
                TimelineEvent::PageEnd {
                    cursor: Some(cursor),
                    ..
                } => {
                    ended_on = Cursor::decode(&cursor).expect("our own cursor").positions;
                }
                _ => {}
            }
        }
        (ended_on, rows)
    });
    let req = PageRequest {
        positions,
        watermarks: watermarks.to_vec(),
        direction: Direction::Back,
        limit: page.limit,
        filter: page.filter,
        budget: page.budget,
        starts_a_new_scan: page.starts_a_new_scan,
    };
    let warm = page_loop(
        tx,
        Arc::new(AtomicBool::new(false)),
        test_handle(),
        "scripted-topic".into(),
        req,
        source,
        warm,
    )
    .await
    .expect("the page must not error");
    let (positions_the_page_ended_on, rows) = what_the_page_delivered.await.unwrap();
    (warm, positions_the_page_ended_on, rows)
}

fn cold() -> fetch::WarmPage {
    fetch::WarmPage::cold("scripted-topic")
}

#[tokio::test]
async fn an_unfiltered_page_over_a_topic_with_empty_offsets_takes_a_few_fetches_not_one_per_row() {
    let (source, watermarks) = ScriptedSource::with_two_empty_offsets_after_every_record(3_000, 3);
    let source = Arc::new(source);

    one_page_back_from_the_head(
        source.clone(),
        &watermarks,
        ScriptedPage::unfiltered(100),
        cold(),
    )
    .await;

    assert!(
        source.calls.load(Ordering::SeqCst) <= 3,
        "fetches: {}, offsets asked per fetch: {:?}",
        source.calls.load(Ordering::SeqCst),
        source.offsets_asked_per_fetch.lock().unwrap()
    );
}

#[tokio::test]
async fn the_next_page_over_a_topic_with_empty_offsets_takes_a_few_fetches_too() {
    let (source, watermarks) = ScriptedSource::with_two_empty_offsets_after_every_record(3_000, 3);
    let source = Arc::new(source);
    let (warm, where_the_first_page_ended, _) = one_page_back(
        source.clone(),
        &watermarks,
        head_of(&watermarks),
        ScriptedPage::unfiltered(100),
        cold(),
    )
    .await;
    let fetches_of_the_first_page = source.calls.load(Ordering::SeqCst);

    one_page_back(
        source.clone(),
        &watermarks,
        where_the_first_page_ended,
        ScriptedPage::unfiltered(100),
        warm,
    )
    .await;

    let fetches_of_the_next_page = source.calls.load(Ordering::SeqCst) - fetches_of_the_first_page;
    assert!(
        fetches_of_the_next_page <= 3,
        "fetches: {fetches_of_the_next_page}, offsets asked per fetch: {:?}",
        source.offsets_asked_per_fetch.lock().unwrap()
    );
}

#[tokio::test]
async fn a_paged_walk_over_uneven_empty_offsets_yields_every_record_exactly_once() {
    for limit in [7, 40, 100] {
        let (source, watermarks) = ScriptedSource::with_empty_offsets_in_uneven_runs(700);
        let expected = source.values_newest_first();

        let seen = walk_pages(Arc::new(source), watermarks, limit).await;

        assert_eq!(seen, expected, "limit={limit}");
    }
}

async fn offsets_asked_by_the_first_fetch_of_the_second_page(
    page_size: usize,
    dense_partitions: i32,
    kept_on_the_first_dense_partition: i64,
) -> u64 {
    let (source, watermarks) = ScriptedSource::of_dense_partitions_and_a_sparse_one(
        page_size as i64,
        dense_partitions,
        kept_on_the_first_dense_partition,
    );
    let source = Arc::new(source);
    let (warm, where_the_first_page_ended, _) = one_page_back(
        source.clone(),
        &watermarks,
        head_of(&watermarks),
        ScriptedPage::unfiltered(page_size),
        cold(),
    )
    .await;
    let fetches_of_the_first_page = source.calls.load(Ordering::SeqCst);
    assert_eq!(fetches_of_the_first_page, 1);

    one_page_back(
        source.clone(),
        &watermarks,
        where_the_first_page_ended,
        ScriptedPage::unfiltered(page_size),
        warm,
    )
    .await;

    let asked = source.offsets_asked_per_fetch.lock().unwrap();
    asked[fetches_of_the_first_page]
}

#[tokio::test]
async fn a_new_page_over_two_partitions_fetches_again_the_one_whose_kept_records_cannot_hold_the_page()
 {
    let page_size = 10;
    let both_partitions = 2 * page_size as u64;
    assert_eq!(
        offsets_asked_by_the_first_fetch_of_the_second_page(page_size, 1, 4).await,
        both_partitions
    );
}

#[tokio::test]
async fn a_new_page_over_six_partitions_serves_from_memory_one_holding_three_times_its_share_of_the_page()
 {
    let page_size = 12;
    let the_sparse_partition_alone = page_size as u64;
    assert_eq!(
        offsets_asked_by_the_first_fetch_of_the_second_page(page_size, 5, 6).await,
        the_sparse_partition_alone
    );
}

#[tokio::test]
async fn a_new_page_over_six_partitions_fetches_again_one_holding_less_than_three_times_its_share()
{
    let page_size = 12;
    let the_sparse_partition_and_the_thin_one = 2 * page_size as u64;
    assert_eq!(
        offsets_asked_by_the_first_fetch_of_the_second_page(page_size, 5, 5).await,
        the_sparse_partition_and_the_thin_one
    );
}

#[tokio::test]
async fn a_page_whose_rows_all_sit_on_a_partition_served_from_memory_takes_three_fetches() {
    let page_size = 12;
    let (source, watermarks) =
        ScriptedSource::of_dense_partitions_and_a_sparse_one(page_size as i64, 5, 6);
    let source = Arc::new(source);
    let (warm, where_the_first_page_ended, _) = one_page_back(
        source.clone(),
        &watermarks,
        head_of(&watermarks),
        ScriptedPage::unfiltered(page_size),
        cold(),
    )
    .await;
    let fetches_of_the_first_page = source.calls.load(Ordering::SeqCst);

    let (_, _, rows) = one_page_back(
        source.clone(),
        &watermarks,
        where_the_first_page_ended,
        ScriptedPage::unfiltered(page_size),
        warm,
    )
    .await;

    assert_eq!(rows, page_size);
    assert_eq!(
        source.calls.load(Ordering::SeqCst) - fetches_of_the_first_page,
        3,
        "offsets asked per fetch of the second page: {:?}",
        &source.offsets_asked_per_fetch.lock().unwrap()[fetches_of_the_first_page..]
    );
}

#[tokio::test]
async fn a_paged_walk_over_many_partitions_with_a_sparse_one_yields_every_record_exactly_once() {
    for limit in [40, 100] {
        let (source, watermarks) =
            ScriptedSource::with_one_partition_far_sparser_than_the_others(20);
        let expected = source.values_newest_first();

        let seen = walk_pages(Arc::new(source), watermarks, limit).await;

        assert_eq!(seen, expected, "limit={limit}");
    }
}

#[test]
fn up_to_three_partitions_a_served_partition_must_hold_all_the_rows_still_needed() {
    assert_eq!(fewest_kept_records_served_beside_a_fetch(18, 1), 18);
    assert_eq!(fewest_kept_records_served_beside_a_fetch(18, 2), 18);
    assert_eq!(fewest_kept_records_served_beside_a_fetch(18, 3), 18);
}

#[test]
fn from_four_partitions_a_served_partition_may_hold_fewer_than_the_rows_still_needed() {
    assert_eq!(fewest_kept_records_served_beside_a_fetch(18, 4), 15);
}

#[test]
fn over_many_partitions_a_served_partition_must_hold_three_times_its_share_of_the_rows_still_needed()
 {
    assert_eq!(fewest_kept_records_served_beside_a_fetch(100, 12), 27);
}

#[tokio::test]
async fn a_follow_up_fetch_over_many_partitions_asks_a_partition_only_its_part_of_what_is_kept_for_the_next_page()
 {
    let partitions = 20;
    let (source, watermarks) =
        ScriptedSource::with_one_partition_far_sparser_than_the_others(partitions);
    let source = Arc::new(source);

    one_page_back_from_the_head(
        source.clone(),
        &watermarks,
        ScriptedPage::unfiltered(100),
        cold(),
    )
    .await;

    let asked = source.offsets_asked_per_fetch.lock().unwrap();
    let the_sparse_partition_alone = leftovers::LEFTOVER_CAP as u64 / partitions as u64;
    assert_eq!(asked[1], the_sparse_partition_alone, "{asked:?}");
}

#[test]
fn a_follow_up_fetch_asks_each_partition_for_a_whole_page_when_the_surplus_can_be_kept() {
    assert_eq!(offsets_asked_of_each_partition(300, 6, 3), 300);
}

#[test]
fn a_follow_up_fetch_over_many_partitions_asks_only_what_can_be_kept_for_the_next_page() {
    assert_eq!(offsets_asked_of_each_partition(300, 3, 50), 100);
}

#[test]
fn a_follow_up_fetch_never_asks_for_less_than_the_rows_still_needed() {
    assert_eq!(offsets_asked_of_each_partition(300, 150, 50), 150);
}

#[tokio::test]
async fn every_page_over_a_topic_with_uneven_empty_offsets_takes_two_fetches_at_most() {
    let (source, watermarks) = ScriptedSource::with_empty_offsets_in_uneven_runs(3_000);
    let source = Arc::new(source);
    let mut warm = cold();
    let mut positions = head_of(&watermarks);
    let mut fetches_per_page = Vec::new();
    let mut rows_per_page = Vec::new();

    for _ in 0..6 {
        let fetches_before = source.calls.load(Ordering::SeqCst);
        let rows;
        (warm, positions, rows) = one_page_back(
            source.clone(),
            &watermarks,
            positions,
            ScriptedPage::unfiltered(100),
            warm,
        )
        .await;
        fetches_per_page.push(source.calls.load(Ordering::SeqCst) - fetches_before);
        rows_per_page.push(rows);
    }

    assert_eq!(rows_per_page, vec![100; 6]);

    assert!(
        fetches_per_page.iter().all(|&fetches| fetches <= 2),
        "fetches per page: {fetches_per_page:?}, offsets asked per fetch: {:?}",
        source.offsets_asked_per_fetch.lock().unwrap()
    );
}

#[test]
fn a_page_that_has_seen_no_empty_offsets_asks_for_the_rows_still_needed() {
    assert_eq!(offsets_expected_to_hold(20, 80, 80), 20);
    assert_eq!(offsets_expected_to_hold(100, 0, 0), 100);
}

#[test]
fn a_page_that_scanned_three_offsets_per_row_asks_for_three_offsets_per_row_still_needed() {
    assert_eq!(offsets_expected_to_hold(20, 240, 80), 60);
}

#[test]
fn a_page_that_found_no_row_yet_asks_for_as_many_offsets_per_row_as_it_scanned() {
    assert_eq!(offsets_expected_to_hold(100, 50, 0), 5_000);
}

#[test]
fn a_stalled_span_recovers_to_the_first_chunk_size_even_when_the_scan_target_shrank_below_it() {
    let target_shrunk_by_one_mebibyte_records = 32;

    assert_eq!(
        stall_recovery_limit(target_shrunk_by_one_mebibyte_records),
        FIRST_CHUNK_RECORDS
    );
}

#[test]
fn a_stalled_span_recovers_up_to_a_scan_target_that_grew() {
    assert_eq!(stall_recovery_limit(16_000), 16_000);
}

#[test]
fn a_stall_halves_a_grown_scan_target() {
    assert_eq!(chunk_records_after_a_stall(8_000), 4_000);
}

#[test]
fn a_stall_never_takes_the_scan_target_below_the_first_chunk_size() {
    assert_eq!(chunk_records_after_a_stall(3_000), FIRST_CHUNK_RECORDS);
    assert_eq!(
        chunk_records_after_a_stall(FIRST_CHUNK_RECORDS),
        FIRST_CHUNK_RECORDS
    );
}

#[test]
fn a_stall_leaves_alone_a_scan_target_large_records_already_shrank() {
    assert_eq!(chunk_records_after_a_stall(32), 32);
}

#[tokio::test]
async fn after_a_stall_the_scan_climbs_back_to_half_the_chunk_that_stalled_not_to_all_of_it() {
    let records_one_fetch_can_deliver = 5_000;
    let (source, watermarks) =
        ScriptedSource::round_robin(30_000, 1, records_one_fetch_can_deliver);
    let source = Arc::new(source);

    one_page_back_from_the_head(
        source.clone(),
        &watermarks,
        ScriptedPage::scan_matching_nothing(1_000_000, true),
        cold(),
    )
    .await;

    let asked = source.offsets_asked_per_fetch.lock().unwrap().clone();
    let grown_then_stalled_at_8000_then_retried_then_recovered =
        [2_000, 4_000, 8_000, 3_750, 4_000];
    assert_eq!(
        asked[..5],
        grown_then_stalled_at_8000_then_retried_then_recovered
    );
}

#[tokio::test]
async fn a_scan_chunk_served_from_a_previous_pages_leftovers_does_not_double_the_next_one() {
    let (source, watermarks) = ScriptedSource::round_robin(20_000, 3, 0);
    let source = Arc::new(source);
    let (warm_with_leftovers, where_the_browse_page_ended, _) = one_page_back(
        source.clone(),
        &watermarks,
        head_of(&watermarks),
        ScriptedPage::unfiltered(100),
        cold(),
    )
    .await;
    assert!(warm_with_leftovers.leftovers.is_some());
    source.offsets_asked_per_fetch.lock().unwrap().clear();

    one_page_back(
        source.clone(),
        &watermarks,
        where_the_browse_page_ended,
        ScriptedPage::scan_matching_nothing(1_000_000, false),
        warm_with_leftovers,
    )
    .await;

    let asked = source.offsets_asked_per_fetch.lock().unwrap().clone();
    let nothing_for_the_leftover_chunk_then_one_partitions_share_of_a_first_chunk = [0, 666];
    assert_eq!(
        asked[..2],
        nothing_for_the_leftover_chunk_then_one_partitions_share_of_a_first_chunk
    );
}

#[tokio::test]
async fn a_whole_chunk_fetched_in_a_second_doubles_the_next_one() {
    let (mut source, watermarks) = ScriptedSource::round_robin(20_000, 1, 0);
    source.every_fetch_takes = Duration::from_secs(1);
    let source = Arc::new(source);

    one_page_back_from_the_head(
        source.clone(),
        &watermarks,
        ScriptedPage::scan_matching_nothing(1_000_000, true),
        cold(),
    )
    .await;

    assert_eq!(
        source.offsets_asked_per_fetch.lock().unwrap()[..2],
        [2_000, 4_000]
    );
}

#[tokio::test]
async fn a_chunk_two_thirds_served_from_leftovers_counts_its_one_second_fetch_as_three() {
    let (mut source, watermarks) = ScriptedSource::round_robin(20_000, 3, 0);
    source.every_fetch_takes = Duration::from_secs(1);
    let source = Arc::new(source);
    let (warm_with_leftovers, where_the_browse_page_ended, _) = one_page_back(
        source.clone(),
        &watermarks,
        head_of(&watermarks),
        ScriptedPage::unfiltered(100),
        cold(),
    )
    .await;
    source.offsets_asked_per_fetch.lock().unwrap().clear();

    one_page_back(
        source.clone(),
        &watermarks,
        where_the_browse_page_ended,
        ScriptedPage::scan_matching_nothing(1_000_000, false),
        warm_with_leftovers,
    )
    .await;

    let asked = source.offsets_asked_per_fetch.lock().unwrap().clone();
    let leftovers_only_then_one_partition_fetched_then_still_the_first_size = [0, 666, 666];
    assert_eq!(
        asked[..3],
        leftovers_only_then_one_partition_fetched_then_still_the_first_size
    );
}

#[tokio::test]
async fn a_scan_over_large_records_grows_only_to_the_decoded_byte_ceiling() {
    let (mut source, watermarks) = ScriptedSource::round_robin(6_000, 1, 0);
    source.value_padding_bytes = 16 * 1024;
    let source = Arc::new(source);

    one_page_back_from_the_head(
        source.clone(),
        &watermarks,
        ScriptedPage::scan_matching_nothing(1_000_000, true),
        cold(),
    )
    .await;

    let asked = source.offsets_asked_per_fetch.lock().unwrap().clone();
    let records_of_sixteen_kibibytes_within_the_ceiling = 2_040..=2_048;
    assert_eq!(asked[0], 2_000);
    assert!(
        records_of_sixteen_kibibytes_within_the_ceiling.contains(&asked[1]),
        "asked {} records",
        asked[1]
    );
}

fn record_of(key_bytes: usize, value_bytes: usize) -> RawRecord {
    RawRecord {
        partition: 0,
        offset: 0,
        timestamp_ms: None,
        key: Some(vec![0; key_bytes]),
        value: Some(vec![0; value_bytes]),
        headers: Vec::new(),
    }
}

#[test]
fn the_decoded_size_of_a_record_is_its_key_and_value_averaged_over_the_chunk() {
    let records = [record_of(10, 90), record_of(10, 290)];

    assert_eq!(decoded_bytes_per_record(&records), Some(200));
}

#[test]
fn a_chunk_with_no_records_has_no_decoded_size() {
    assert_eq!(decoded_bytes_per_record(&[]), None);
}

#[test]
fn a_chunk_fetched_whole_took_as_long_as_its_fetch() {
    let took = Duration::from_secs(1);

    assert_eq!(whole_chunk_fetch_time(took, 4_000, 4_000), Some(took));
}

#[test]
fn a_chunk_half_served_from_leftovers_would_have_taken_twice_its_fetch() {
    let took = Duration::from_secs(1);

    assert_eq!(
        whole_chunk_fetch_time(took, 2_000, 4_000),
        Some(Duration::from_secs(2))
    );
}

#[test]
fn a_chunk_that_fetched_nothing_says_nothing_about_the_link() {
    assert_eq!(whole_chunk_fetch_time(Duration::ZERO, 0, 4_000), None);
}

#[test]
fn a_chunk_that_says_nothing_about_the_link_does_not_grow_the_next_one() {
    assert_eq!(
        grown_chunk_records(2_000, None, None, MAX_CHUNK_RECORDS),
        2_000
    );
}

#[test]
fn a_chunk_never_grows_past_the_record_ceiling_however_small_its_records() {
    let fast = Some(Duration::ZERO);
    let twenty_byte_records = Some(20);

    assert_eq!(
        grown_chunk_records(MAX_CHUNK_RECORDS, fast, twenty_byte_records, u64::MAX),
        MAX_CHUNK_RECORDS
    );
}

#[test]
fn a_chunk_never_grows_past_the_largest_one_the_scan_allows() {
    let fast = Some(Duration::ZERO);
    let half_of_the_chunk_that_stalled = 4_000;

    assert_eq!(
        grown_chunk_records(4_000, fast, None, half_of_the_chunk_that_stalled),
        4_000
    );
}

#[tokio::test]
async fn a_new_scan_stops_doubling_at_the_record_ceiling() {
    let (source, watermarks) = ScriptedSource::round_robin(200_000, 1, 0);
    let source = Arc::new(source);

    one_page_back_from_the_head(
        source.clone(),
        &watermarks,
        ScriptedPage::scan_matching_nothing(1_000_000, true),
        cold(),
    )
    .await;

    let asked = source.offsets_asked_per_fetch.lock().unwrap().clone();
    assert_eq!(
        asked[..7],
        [
            2_000,
            4_000,
            8_000,
            16_000,
            32_000,
            MAX_CHUNK_RECORDS,
            MAX_CHUNK_RECORDS
        ]
    );
}

#[tokio::test]
async fn a_chunk_served_only_from_leftovers_is_not_counted_as_a_clean_chunk() {
    let (source, watermarks) = ScriptedSource::round_robin(20_000, 3, 0);
    let source = Arc::new(source);
    let (mut warm_with_leftovers, where_the_browse_page_ended, _) = one_page_back(
        source.clone(),
        &watermarks,
        head_of(&watermarks),
        ScriptedPage::unfiltered(100),
        cold(),
    )
    .await;
    let two_clean_chunks_short_of_a_larger_one = StallLimit::none()
        .after_a_stall(Stall {
            chunk_records_that_stalled: FIRST_CHUNK_RECORDS,
            chunk_records_from_now_on: FIRST_CHUNK_RECORDS,
        })
        .after_a_clean_chunk(FIRST_CHUNK_RECORDS)
        .after_a_clean_chunk(FIRST_CHUNK_RECORDS);
    warm_with_leftovers.stall_limit = two_clean_chunks_short_of_a_larger_one;
    source.offsets_asked_per_fetch.lock().unwrap().clear();

    one_page_back(
        source.clone(),
        &watermarks,
        where_the_browse_page_ended,
        ScriptedPage::scan_matching_nothing(1_000_000, false),
        warm_with_leftovers,
    )
    .await;

    let asked = source.offsets_asked_per_fetch.lock().unwrap().clone();
    let leftovers_only_then_two_fetched_chunks_still_at_the_first_size = [0, 666, 666];
    assert_eq!(
        asked[..3],
        leftovers_only_then_two_fetched_chunks_still_at_the_first_size
    );
}

#[tokio::test]
async fn a_second_stall_on_the_way_down_does_not_lengthen_the_wait() {
    let records_a_struggling_fetch_delivers = 5_000;
    let (source, watermarks) =
        ScriptedSource::round_robin(120_000, 1, records_a_struggling_fetch_delivers);
    let unbounded = 0;
    *source.deliver_cap_per_fetch.lock().unwrap() = [
        unbounded,
        unbounded,
        unbounded,
        records_a_struggling_fetch_delivers,
        unbounded,
        unbounded,
    ]
    .into();
    let source = Arc::new(source);

    one_page_back_from_the_head(
        source.clone(),
        &watermarks,
        ScriptedPage::scan_matching_nothing(1_000_000, true),
        cold(),
    )
    .await;

    let asked = source.offsets_asked_per_fetch.lock().unwrap().clone();
    let grows_then_stalls_at_16000 = [2_000, 4_000, 8_000, 16_000];
    let recovers_then_stalls_again_at_8000 = [3_750, 7_500, 8_000];
    let retry_then_four_clean_chunks_and_one_while_the_span_catches_up =
        [3_750, 4_000, 4_000, 4_000, 4_000, 4_000];
    assert_eq!(asked[..4], grows_then_stalls_at_16000);
    assert_eq!(asked[4..7], recovers_then_stalls_again_at_8000);
    assert_eq!(
        asked[7..13],
        retry_then_four_clean_chunks_and_one_while_the_span_catches_up
    );
    assert_eq!(asked[13], 8_000);
}

#[tokio::test]
async fn a_slow_chunk_at_the_raise_does_not_pass_for_the_larger_chunk_holding() {
    let records_one_fetch_can_deliver = 5_000;
    let (source, watermarks) =
        ScriptedSource::round_robin(140_000, 1, records_one_fetch_can_deliver);
    let instant = Duration::ZERO;
    let too_slow_to_grow = Duration::from_secs(3);
    let the_fourth_clean_chunk_is_slow = [
        instant,
        instant,
        instant,
        instant,
        instant,
        instant,
        instant,
        too_slow_to_grow,
    ];
    *source.fetch_takes_per_fetch.lock().unwrap() = the_fourth_clean_chunk_is_slow.into();
    let source = Arc::new(source);

    one_page_back_from_the_head(
        source.clone(),
        &watermarks,
        ScriptedPage::scan_matching_nothing(1_000_000, true),
        cold(),
    )
    .await;

    let asked = source.offsets_asked_per_fetch.lock().unwrap().clone();
    let the_larger_chunk_stalls_and_is_retried = [8_000, 3_750];
    let eight_clean_chunks_and_one_while_the_stalled_span_catches_up = [4_000; 9];
    assert_eq!(asked[10..12], the_larger_chunk_stalls_and_is_retried);
    assert_eq!(
        asked[12..21],
        eight_clean_chunks_and_one_while_the_stalled_span_catches_up
    );
    assert_eq!(asked[21], 8_000);
}

#[tokio::test]
async fn a_stall_before_the_larger_chunk_ran_does_not_lengthen_the_wait() {
    let (source, watermarks) = ScriptedSource::round_robin(140_000, 1, 0);
    let unbounded = 0;
    let stalls_the_8000_chunk = 5_000;
    let stalls_a_4000_chunk = 1_000;
    *source.deliver_cap_per_fetch.lock().unwrap() = [
        unbounded,
        unbounded,
        stalls_the_8000_chunk,
        unbounded,
        unbounded,
        unbounded,
        unbounded,
        unbounded,
        stalls_a_4000_chunk,
    ]
    .into();
    let instant = Duration::ZERO;
    let too_slow_to_grow = Duration::from_secs(3);
    let the_chunk_that_raises_the_limit_is_slow = [
        instant,
        instant,
        instant,
        instant,
        instant,
        instant,
        instant,
        too_slow_to_grow,
    ];
    *source.fetch_takes_per_fetch.lock().unwrap() = the_chunk_that_raises_the_limit_is_slow.into();
    let source = Arc::new(source);

    one_page_back_from_the_head(
        source.clone(),
        &watermarks,
        ScriptedPage::scan_matching_nothing(1_000_000, true),
        cold(),
    )
    .await;

    let asked = source.offsets_asked_per_fetch.lock().unwrap().clone();
    let a_4000_chunk_stalls_and_its_span_recovers = [4_000, 750, 1_500];
    let four_clean_chunks_and_one_while_the_stalled_span_catches_up = [2_000; 5];
    assert_eq!(asked[8..11], a_4000_chunk_stalls_and_its_span_recovers);
    assert_eq!(
        asked[11..16],
        four_clean_chunks_and_one_while_the_stalled_span_catches_up
    );
    assert_eq!(asked[16], 4_000);
}

#[tokio::test]
async fn a_second_stall_at_the_same_size_makes_the_scan_wait_twice_as_long() {
    let records_one_fetch_can_deliver = 5_000;
    let (source, watermarks) =
        ScriptedSource::round_robin(120_000, 1, records_one_fetch_can_deliver);
    let source = Arc::new(source);

    one_page_back_from_the_head(
        source.clone(),
        &watermarks,
        ScriptedPage::scan_matching_nothing(1_000_000, true),
        cold(),
    )
    .await;

    let asked = source.offsets_asked_per_fetch.lock().unwrap().clone();
    let second_stall_and_its_retry = [8_000, 3_750];
    let eight_clean_chunks_and_one_while_the_stalled_span_catches_up = [4_000; 9];
    assert_eq!(asked[9..11], second_stall_and_its_retry);
    assert_eq!(
        asked[11..20],
        eight_clean_chunks_and_one_while_the_stalled_span_catches_up
    );
    assert_eq!(asked[20], 8_000);
}

#[tokio::test]
async fn after_four_clean_chunks_a_scan_tries_the_chunk_that_stalled_again() {
    let records_one_fetch_can_deliver = 5_000;
    let (source, watermarks) =
        ScriptedSource::round_robin(60_000, 1, records_one_fetch_can_deliver);
    let source = Arc::new(source);

    one_page_back_from_the_head(
        source.clone(),
        &watermarks,
        ScriptedPage::scan_matching_nothing(1_000_000, true),
        cold(),
    )
    .await;

    let asked = source.offsets_asked_per_fetch.lock().unwrap().clone();
    let stall_and_retry = [2_000, 4_000, 8_000, 3_750];
    let four_clean_chunks = [4_000, 4_000, 4_000, 4_000];
    let one_more_while_the_stalled_span_catches_up_then_the_larger_one = [4_000, 8_000];
    assert_eq!(asked[..4], stall_and_retry);
    assert_eq!(asked[4..8], four_clean_chunks);
    assert_eq!(
        asked[8..10],
        one_more_while_the_stalled_span_catches_up_then_the_larger_one
    );
}

#[tokio::test]
async fn one_hiccup_on_the_first_chunk_does_not_pin_the_scan_at_its_first_size() {
    let (source, watermarks) = ScriptedSource::round_robin(60_000, 1, 0);
    let stalls_the_first_chunk = 1_000;
    *source.deliver_cap_per_fetch.lock().unwrap() = [stalls_the_first_chunk].into();
    let source = Arc::new(source);

    one_page_back_from_the_head(
        source.clone(),
        &watermarks,
        ScriptedPage::scan_matching_nothing(1_000_000, true),
        cold(),
    )
    .await;

    let asked = source.offsets_asked_per_fetch.lock().unwrap().clone();
    let stall_then_the_span_recovers = [2_000, 750, 1_500];
    let four_clean_chunks = [2_000, 2_000, 2_000, 2_000];
    let one_more_while_the_stalled_span_catches_up_then_growth = [2_000, 4_000];
    assert_eq!(asked[..3], stall_then_the_span_recovers);
    assert_eq!(asked[3..7], four_clean_chunks);
    assert_eq!(
        asked[7..9],
        one_more_while_the_stalled_span_catches_up_then_growth
    );
}

#[tokio::test]
async fn a_scan_does_not_grow_straight_back_to_the_chunk_that_stalled() {
    let records_one_fetch_can_deliver = 5_000;
    let (source, watermarks) =
        ScriptedSource::round_robin(40_000, 1, records_one_fetch_can_deliver);
    let source = Arc::new(source);

    one_page_back_from_the_head(
        source.clone(),
        &watermarks,
        ScriptedPage::scan_matching_nothing(1_000_000, true),
        cold(),
    )
    .await;

    let asked = source.offsets_asked_per_fetch.lock().unwrap().clone();
    let stalled_at_8000_then_stays_at_half_of_it =
        [2_000, 4_000, 8_000, 3_750, 4_000, 4_000, 4_000];
    assert_eq!(asked[..7], stalled_at_8000_then_stays_at_half_of_it);
}

#[tokio::test]
async fn a_stalled_retry_below_the_scan_target_leaves_the_target_alone() {
    let (source, watermarks) = ScriptedSource::round_robin(40_000, 1, 0);
    let unbounded = 0;
    let stalls_the_8000_chunk = 5_000;
    let stalls_its_3750_retry = 1_000;
    *source.deliver_cap_per_fetch.lock().unwrap() = [
        unbounded,
        unbounded,
        stalls_the_8000_chunk,
        stalls_its_3750_retry,
    ]
    .into();
    let source = Arc::new(source);

    one_page_back_from_the_head(
        source.clone(),
        &watermarks,
        ScriptedPage::scan_matching_nothing(1_000_000, true),
        cold(),
    )
    .await;

    let asked = source.offsets_asked_per_fetch.lock().unwrap().clone();
    let the_span_recovers_to_the_4000_target_the_first_stall_left =
        [2_000, 4_000, 8_000, 3_750, 750, 1_500, 3_000, 4_000];
    assert_eq!(
        asked[..8],
        the_span_recovers_to_the_4000_target_the_first_stall_left
    );
}

#[tokio::test]
async fn a_page_continuing_a_scan_keeps_the_stall_limit_and_its_clean_chunk_count() {
    let records_one_fetch_can_deliver = 5_000;
    let (source, watermarks) =
        ScriptedSource::round_robin(40_000, 1, records_one_fetch_can_deliver);
    let source = Arc::new(source);
    let budget_that_ends_the_page_soon_after_the_stall = 14_000;
    let warm = one_page_back_from_the_head(
        source.clone(),
        &watermarks,
        ScriptedPage::scan_matching_nothing(budget_that_ends_the_page_soon_after_the_stall, true),
        cold(),
    )
    .await;
    source.offsets_asked_per_fetch.lock().unwrap().clear();

    one_page_back_from_the_head(
        source.clone(),
        &watermarks,
        ScriptedPage::scan_matching_nothing(1_000_000, false),
        warm,
    )
    .await;

    let asked = source.offsets_asked_per_fetch.lock().unwrap().clone();
    let three_more_clean_chunks_complete_the_four = [4_000, 4_000, 4_000];
    let one_more_while_the_stalled_span_catches_up_then_the_larger_one = [4_000, 8_000];
    assert_eq!(asked[..3], three_more_clean_chunks_complete_the_four);
    assert_eq!(
        asked[3..5],
        one_more_while_the_stalled_span_catches_up_then_the_larger_one
    );
}

#[test]
fn a_fast_chunk_doubles_the_next_one() {
    let fast = FAST_CHUNK - Duration::from_millis(1);

    assert_eq!(
        grown_chunk_records(2_000, Some(fast), None, MAX_CHUNK_RECORDS),
        4_000
    );
}

#[test]
fn a_chunk_that_was_not_fast_keeps_the_next_one_the_same_size() {
    assert_eq!(
        grown_chunk_records(2_000, Some(FAST_CHUNK), None, MAX_CHUNK_RECORDS),
        2_000
    );
}

#[test]
fn a_chunk_never_grows_past_the_byte_ceiling_for_its_record_size() {
    let fast = Duration::ZERO;
    let thirteen_kilobyte_records = Some(13_000);

    assert_eq!(
        grown_chunk_records(
            16_000,
            Some(fast),
            thirteen_kilobyte_records,
            MAX_CHUNK_RECORDS
        ),
        CHUNK_DECODED_BYTES_CEILING / 13_000
    );
}

#[test]
fn a_chunk_shrinks_to_the_byte_ceiling_when_records_turn_out_large() {
    let one_mebibyte_records = Some(1024 * 1024);

    assert_eq!(
        grown_chunk_records(
            2_000,
            Some(FAST_CHUNK),
            one_mebibyte_records,
            MAX_CHUNK_RECORDS
        ),
        32
    );
}

#[tokio::test]
async fn a_filtered_scan_doubles_its_chunk_after_each_fast_one() {
    let (source, watermarks) = ScriptedSource::round_robin(20_000, 1, 0);
    let source = Arc::new(source);

    one_page_back_from_the_head(
        source.clone(),
        &watermarks,
        ScriptedPage::scan_matching_nothing(1_000_000, true),
        cold(),
    )
    .await;

    let asked = source.offsets_asked_per_fetch.lock().unwrap().clone();
    assert_eq!(asked[..3], [2_000, 4_000, 8_000]);
}

#[tokio::test]
async fn a_chunk_cut_short_by_the_budget_does_not_grow_the_next_one() {
    let (source, watermarks) = ScriptedSource::round_robin(20_000, 1, 0);
    let budget_for_one_full_chunk_and_half_of_the_next = 3_000;

    let warm = one_page_back_from_the_head(
        Arc::new(source),
        &watermarks,
        ScriptedPage::scan_matching_nothing(budget_for_one_full_chunk_and_half_of_the_next, true),
        cold(),
    )
    .await;

    assert_eq!(warm.chunk_records, Some(4_000));
}

#[tokio::test]
async fn a_page_continuing_a_scan_starts_at_the_chunk_the_scan_had_grown_to() {
    let (source, watermarks) = ScriptedSource::round_robin(20_000, 1, 0);
    let source = Arc::new(source);
    let budget_for_two_full_chunks = 6_000;
    let warm = one_page_back_from_the_head(
        source.clone(),
        &watermarks,
        ScriptedPage::scan_matching_nothing(budget_for_two_full_chunks, true),
        cold(),
    )
    .await;
    source.offsets_asked_per_fetch.lock().unwrap().clear();

    one_page_back_from_the_head(
        source.clone(),
        &watermarks,
        ScriptedPage::scan_matching_nothing(1_000_000, false),
        warm,
    )
    .await;

    assert_eq!(source.offsets_asked_per_fetch.lock().unwrap()[0], 8_000);
}

#[tokio::test]
async fn a_new_scan_starts_small_again_whatever_an_earlier_scan_had_grown_to() {
    let (source, watermarks) = ScriptedSource::round_robin(20_000, 1, 0);
    let source = Arc::new(source);
    let warm = one_page_back_from_the_head(
        source.clone(),
        &watermarks,
        ScriptedPage::scan_matching_nothing(6_000, true),
        cold(),
    )
    .await;
    source.offsets_asked_per_fetch.lock().unwrap().clear();

    one_page_back_from_the_head(
        source.clone(),
        &watermarks,
        ScriptedPage::scan_matching_nothing(1_000_000, true),
        warm,
    )
    .await;

    assert_eq!(source.offsets_asked_per_fetch.lock().unwrap()[0], 2_000);
}

#[tokio::test]
async fn a_chunk_is_told_the_record_size_the_previous_chunk_observed() {
    let fetch_delivers_fewer_than_a_page_so_the_chunk_is_retried = 9;
    let (mut source, watermarks) = ScriptedSource::round_robin(
        120,
        1,
        fetch_delivers_fewer_than_a_page_so_the_chunk_is_retried,
    );
    source.observed_wire_bytes_per_decoded_record = Some(900);
    let source = Arc::new(source);

    one_page_back_from_the_head(
        source.clone(),
        &watermarks,
        ScriptedPage::unfiltered(40),
        cold(),
    )
    .await;

    let given = source
        .wire_bytes_per_decoded_record_given
        .lock()
        .unwrap()
        .clone();
    assert_eq!(given[..2], [None, Some(900)]);
}

#[tokio::test]
async fn a_page_leaves_the_record_size_it_observed_to_the_next_page() {
    let (mut source, watermarks) = ScriptedSource::round_robin(120, 1, 0);
    source.observed_wire_bytes_per_decoded_record = Some(900);
    let source = Arc::new(source);

    let warm = one_page_back_from_the_head(
        source.clone(),
        &watermarks,
        ScriptedPage::unfiltered(7),
        cold(),
    )
    .await;
    assert_eq!(warm.wire_bytes_per_decoded_record, Some(900));
    source
        .wire_bytes_per_decoded_record_given
        .lock()
        .unwrap()
        .clear();
    one_page_back_from_the_head(
        source.clone(),
        &watermarks,
        ScriptedPage::unfiltered(7),
        warm,
    )
    .await;

    let given_to_the_next_page = source
        .wire_bytes_per_decoded_record_given
        .lock()
        .unwrap()
        .clone();
    assert_eq!(given_to_the_next_page[0], Some(900));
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
    let per = |partitions: u64| {
        chunk_span(
            &filter,
            100,
            big_budget,
            partitions,
            u64::MAX,
            FIRST_CHUNK_RECORDS,
        )
    };
    assert_eq!(per(1), FIRST_CHUNK_RECORDS);
    assert_eq!(per(2) * 2, FIRST_CHUNK_RECORDS);
    assert_eq!(per(20) * 20, FIRST_CHUNK_RECORDS);
    // Never below one record per partition, however wide the topic.
    assert_eq!(per(FIRST_CHUNK_RECORDS * 4), 1);
}

/// A measured ceiling still wins over the default.
#[test]
fn chunk_span_still_respects_the_measured_ceiling() {
    assert_eq!(
        chunk_span(&None, 100, 1_000_000, 2, 37, FIRST_CHUNK_RECORDS),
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
    let span = |partitions: u64, rows: u64| {
        chunk_span(
            &None,
            rows,
            1_000_000,
            partitions,
            u64::MAX,
            FIRST_CHUNK_RECORDS,
        )
    };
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
    assert_eq!(grown_span(100, 100, 100, FIRST_CHUNK_RECORDS), 200);
    assert_eq!(
        grown_span(100, 100, 85, FIRST_CHUNK_RECORDS),
        200,
        "close enough counts as filled"
    );
    // Came up short ⇒ hold where we are, do not push a struggling link.
    assert_eq!(grown_span(100, 100, 40, FIRST_CHUNK_RECORDS), 100);
    // Never past what an unstalled page would ask for anyway.
    assert_eq!(
        grown_span(
            FIRST_CHUNK_RECORDS,
            FIRST_CHUNK_RECORDS,
            FIRST_CHUNK_RECORDS,
            FIRST_CHUNK_RECORDS
        ),
        FIRST_CHUNK_RECORDS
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
