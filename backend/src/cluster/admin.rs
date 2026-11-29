use super::group_lag_cache::{CommittedOffset, LagSnapshot, commits_ttl, lag_rows, partitions_of};
use super::keyed_cache::Stamped;
use super::{ADMIN_TIMEOUT, ClusterHandle, ffi, single_flight, snapshot};
use crate::error::{self, ApiError};
use crate::util::now_ms;
use rdkafka::consumer::Consumer;
use serde::Serialize;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;

#[derive(Debug, Serialize, Clone)]
pub struct TopicSummary {
    pub name: String,
    pub partitions: i32,
    pub replication_factor: i32,
    /// The WORST partition's in-sync replica count — equal to
    /// `replication_factor` means every partition is fully replicated
    /// (owner ruling 2026-08-18). No message counts here: estimates cost
    /// one watermark round trip per partition; real sizes arrive when
    /// librdkafka ships DescribeLogDirs (confluentinc/librdkafka#5333).
    pub isr: i32,
    pub internal: bool,
}

/// Kafka's own internals are `__`-prefixed; `_schemas` (the schema
/// registry's storage topic) is formally a regular topic but effectively
/// internal (owner ruling 2026-08-17) — it hides with the rest. Other
/// single-underscore names are user topics.
fn is_internal_topic(name: &str) -> bool {
    name.starts_with("__") || name == "_schemas"
}

/// Kafka Streams' bookkeeping (owner ruling 2026-11-04) hides with Kafka's
/// own: changelog, repartition and foreign-key-join topics. A `-changelog`
/// suffix alone proves nothing — anyone can name a topic that way — so a
/// topic counts only with Streams' fingerprint on it: the auto-generated
/// operator name (`…-KSTREAM-<OP>-<10 digits>-…`), or its application id,
/// which is the application's consumer group, as a whole prefix segment.
/// A user-named store of an application whose group is gone stays visible:
/// that is a leftover, and leftovers are for seeing.
fn is_streams_internal_topic(name: &str, groups: &std::collections::HashSet<&str>) -> bool {
    let streams_suffix = name.ends_with("-changelog")
        || name.ends_with("-repartition")
        || (name.ends_with("-topic")
            && (name.contains("-SUBSCRIPTION-REGISTRATION-")
                || name.contains("-SUBSCRIPTION-RESPONSE-")));
    streams_suffix
        && (has_operator_fingerprint(name)
            || groups.iter().any(|g| {
                name.len() > g.len() && name.starts_with(g) && name.as_bytes()[g.len()] == b'-'
            }))
}

fn has_operator_fingerprint(name: &str) -> bool {
    let Some((stem, _suffix)) = name.rsplit_once('-') else {
        return false;
    };
    let Some((head, index)) = stem.rsplit_once('-') else {
        return false;
    };
    index.len() == 10
        && index.bytes().all(|b| b.is_ascii_digit())
        && (head.contains("-KSTREAM-") || head.contains("-KTABLE-"))
}

#[derive(Debug, Serialize, Clone)]
pub struct TopicList {
    pub topics: Vec<TopicSummary>,
    pub as_of: i64,
}

/// One metadata call, shared by every tab for `TOPICS_TTL_MS` (just under the
/// page's 30s poll, so a lone tab still refreshes every poll).
pub const TOPICS_TTL_MS: i64 = 25_000;

pub async fn list_topics(handle: Arc<ClusterHandle>) -> Result<Arc<TopicList>, ApiError> {
    tokio::task::spawn_blocking(move || {
        snapshot::cached_or_refresh(
            &handle.topics_snapshot,
            &handle.snapshot_flight,
            "topics",
            TOPICS_TTL_MS,
            || list_topics_blocking(&handle).map(Arc::new),
        )
    })
    .await
    .map_err(ApiError::task_join)?
}

fn list_topics_blocking(handle: &ClusterHandle) -> Result<TopicList, ApiError> {
    {
        let md = handle
            .consumer()
            .fetch_metadata(None, ADMIN_TIMEOUT)
            .map_err(|e| error::from_kafka(&handle.name, "fetch metadata", &e))?;
        // Who exists, for the Streams rule: the same roster the consumers
        // page reads, so it costs nothing while that is warm. Its failure
        // only narrows the rule to the fingerprint — never blanks the list.
        let roster = group_roster_cached(handle, GROUPS_TTL_MS).ok();
        let groups: std::collections::HashSet<&str> = roster
            .iter()
            .flat_map(|r| r.groups.iter().map(|g| g.group_id.as_str()))
            .collect();
        let mut topics = Vec::new();
        for t in md.topics() {
            topics.push(TopicSummary {
                name: t.name().to_string(),
                partitions: t.partitions().len() as i32,
                replication_factor: t
                    .partitions()
                    .first()
                    .map(|p| p.replicas().len())
                    .unwrap_or(0) as i32,
                isr: t
                    .partitions()
                    .iter()
                    .map(|p| p.isr().len())
                    .min()
                    .unwrap_or(0) as i32,
                internal: is_internal_topic(t.name())
                    || is_streams_internal_topic(t.name(), &groups),
            });
        }
        topics.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(TopicList {
            topics,
            as_of: now_ms(),
        })
    }
}

#[derive(Debug, Serialize, Clone)]
pub struct PartitionInfo {
    pub id: i32,
    pub leader: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
    pub start_offset: i64,
    pub end_offset: i64,
}

#[derive(Debug, Serialize, Clone)]
pub struct ConfigEntryOut {
    pub name: String,
    pub value: Option<String>,
    pub is_default: bool,
}

#[derive(Debug, Serialize, Clone)]
pub struct TopicDetail {
    pub name: String,
    pub partitions: Vec<PartitionInfo>,
    pub configs: Vec<ConfigEntryOut>,
    /// What the configured key may do on this topic (`null` when the broker
    /// reports nothing — no authorizer — which is unknown, never nothing).
    pub authorized_operations: Option<Vec<String>>,
    pub as_of: i64,
}

/// Cached per topic, shared by every tab looking at that topic (owner ruling
/// 2026-08-20): the backend answers from memory and reaches the broker only
/// when it has nothing fresh, so broker load follows our refresh policy
/// rather than how many people have Arne open.
pub async fn topic_detail(
    handle: Arc<ClusterHandle>,
    topic: String,
) -> Result<Arc<TopicDetail>, ApiError> {
    if let Some(fresh) = handle
        .topic_detail_cache
        .fresh(&topic, super::DETAIL_TTL_MS, now_ms())
    {
        return Ok(fresh);
    }
    // The guard is HELD across the fetch below: acquiring it and letting it
    // drop with the acquiring closure would release the key before any work
    // began.
    let flight = {
        let flights = handle.detail_flight.clone();
        let topic = topic.clone();
        tokio::task::spawn_blocking(move || {
            flights.begin_or_wait_owned(("topic", topic), single_flight::MAX_WAIT)
        })
        .await
        .map_err(ApiError::task_join)?
    };
    // Another request just fetched this one (or is still fetching): read what
    // it produced rather than asking the broker again.
    // Another request just fetched this one (or is still fetching): read what
    // it produced rather than asking the broker again.
    if let (None, Some(value)) = (
        &flight,
        handle.topic_detail_cache.get(&topic).map(|e| e.value),
    ) {
        return Ok(value);
    }
    let fresh = Arc::new(topic_detail_uncached(handle.clone(), topic.clone()).await?);
    handle
        .topic_detail_cache
        .insert(topic, fresh.clone(), now_ms());
    drop(flight);
    Ok(fresh)
}

async fn topic_detail_uncached(
    handle: Arc<ClusterHandle>,
    topic: String,
) -> Result<TopicDetail, ApiError> {
    // Configs and partitions/offsets both go through the one resident client.
    let cfg_handle = handle.clone();
    let cfg_topic = topic.clone();
    let configs_fut = async move {
        tokio::task::spawn_blocking(move || {
            let mut out: Vec<ConfigEntryOut> =
                super::ffi::describe_topic_config_blocking(&cfg_handle, &cfg_topic, ADMIN_TIMEOUT)?
                    .into_iter()
                    .map(|e| ConfigEntryOut {
                        name: e.name,
                        value: e.value,
                        is_default: e.is_default,
                    })
                    .collect();
            out.sort_by(|a, b| a.name.cmp(&b.name));
            Ok::<_, ApiError>(out)
        })
        .await
        .map_err(ApiError::task_join)?
    };

    let part_handle = handle.clone();
    let part_topic = topic.clone();
    let partitions_fut = tokio::task::spawn_blocking(move || {
        let described = ffi::describe_topic_blocking(&part_handle, &part_topic, ADMIN_TIMEOUT)?;
        // Two batched ListOffsets calls for the whole topic, not a sequential
        // watermark round trip per partition: a 1000-partition topic used to
        // cost 1000 round trips on every 10s poll of this tab.
        let wanted: Vec<(String, i32)> = described
            .partitions
            .iter()
            .map(|p| (part_topic.clone(), p.id))
            .collect();
        let starts = ffi::offsets_by_partition(
            &part_handle,
            &wanted,
            ffi::OffsetSpec::Earliest,
            ADMIN_TIMEOUT,
        )?;
        // High watermarks come from the shared cache at this page's own
        // cadence; low watermarks move only with retention, so they are not
        // worth caching separately.
        let mut heads = Watermarks::labelled(&part_handle, super::DETAIL_TTL_MS, "detail");
        let heads_at = heads.ensure(&wanted)?;
        let ends: std::collections::HashMap<i32, i64> = wanted
            .iter()
            .filter_map(|(t, p)| heads.get(t, *p).map(|hi| (*p, hi)))
            .collect();
        let partitions = described
            .partitions
            .iter()
            .map(|p| PartitionInfo {
                id: p.id,
                leader: p.leader,
                replicas: p.replicas.clone(),
                isr: p.isr.clone(),
                start_offset: starts.get(&p.id).copied().unwrap_or(-1),
                end_offset: ends.get(&p.id).copied().unwrap_or(-1),
            })
            .collect();
        Ok::<_, ApiError>((partitions, heads_at, described.authorized_operations))
    });

    let (configs, partitions) = tokio::join!(configs_fut, partitions_fut);
    // partition errors (incl. topic_not_found) take precedence over config errors
    let (partitions, heads_at, authorized_operations) =
        partitions.map_err(ApiError::task_join)??;
    let configs = configs?;
    // No fresher than the heads it shows.
    Ok(TopicDetail {
        name: topic,
        partitions,
        configs,
        authorized_operations,
        as_of: heads_at.min(now_ms()),
    })
}

#[derive(Debug, Serialize, Clone)]
pub struct PartitionLag {
    pub topic: String,
    pub partition: i32,
    pub committed_offset: i64,
    pub end_offset: i64,
    pub lag: i64,
}

#[derive(Debug, Serialize, Clone)]
pub struct GroupSummary {
    pub group_id: String,
    pub state: String,
    pub protocol_type: String,
    /// `Classic`, `Consumer` (KIP-848), or `Unknown` on brokers whose
    /// ListGroups is too old to say.
    pub group_type: String,
    /// `null` when the group's membership is unknowable from the calls this
    /// view makes: the classic describe cannot see a KIP-848 group's members,
    /// and counting them costs a request per group.
    pub member_count: Option<usize>,
}

/// One group's cluster-wide lag, asked for by name. `total_lag` is `null`
/// when the group has committed nothing anywhere (so it has no position to
/// be behind) or when its lookup failed — `error` then says why.
#[derive(Debug, Serialize, Clone)]
pub struct GroupLagEntry {
    pub group_id: String,
    /// The sum of the partitions that were read — a lower bound, not a total,
    /// whenever `unreadable_partitions` is non-zero.
    pub total_lag: Option<i64>,
    pub unreadable_partitions: usize,
    /// Present only for groups the cluster-wide list cannot count: a KIP-848
    /// group's members come from its coordinator, one request per group, so
    /// they are read for the rows on screen and nowhere else. `null` for every
    /// other group — the list already knows those.
    pub member_count: Option<usize>,
    pub error: Option<String>,
}

#[derive(Debug, Serialize, Clone)]
pub struct GroupLagBatch {
    pub groups: Vec<GroupLagEntry>,
    pub as_of: i64,
}

#[derive(Debug, Serialize, Clone)]
pub struct GroupList {
    pub groups: Vec<GroupSummary>,
    pub as_of: i64,
}

#[derive(Debug, Serialize, Clone)]
pub struct MemberInfo {
    pub member_id: String,
    pub client_id: String,
    pub client_host: String,
    /// What the coordinator actually gave this member, decoded from the
    /// assignment blob the describe response already carries. `None` — never
    /// an empty list — when the blob did not decode: a member whose ownership
    /// is unknown must not read as a member that owns nothing.
    pub assigned: Option<Vec<MemberAssignment>>,
}

#[derive(Debug, Serialize, Clone)]
pub struct MemberAssignment {
    pub topic: String,
    pub partitions: Vec<i32>,
}

#[derive(Debug, Serialize, Clone)]
pub struct GroupDetail {
    pub group_id: String,
    pub state: String,
    /// `CLASSIC` or `CONSUMER` (KIP-848): which rebalance protocol this group
    /// speaks. Worth stating, because what a group can report about itself
    /// depends on it.
    pub group_type: String,
    /// The assignor the members negotiated (`range`, `cooperative-sticky`, …).
    /// Empty when the group holds no members to negotiate one.
    pub assignment_strategy: String,
    pub members: Vec<MemberInfo>,
    /// What the configured key may do on this group (`null` when the broker
    /// reports nothing, or the coordinator no longer knows the group).
    pub authorized_operations: Option<Vec<String>>,
    pub partitions: Vec<PartitionLag>,
    /// How many partitions this group has committed on whose head could not be
    /// read. They are absent from `partitions`, so a total computed from those
    /// rows alone would under-report — the page states "undetermined" instead.
    pub unreadable_partitions: usize,
    pub as_of: i64,
}

/// Per-`(caller, topic)` count of real (cache-miss) watermark batches. Keyed
/// by CALLER because four different paths now fill the shared watermark cache
/// (lag, the partitions tab, the messages window, throughput sampling) — an
/// unlabelled counter would let a test that opens the messages tab silently
/// break a lag assertion on the same topic. Read only by tests. Compiles
/// unconditionally — see `GROUP_METADATA_FETCHES`.
fn record_group_watermark_fetch(handle: &ClusterHandle, label: &str, topic: &str) {
    bump(&handle.watermark_fetches, label, topic);
}

/// Bounds a counter's keyspace, which is `topics viewed × groups` — a
/// long-lived process on a large cluster would otherwise accumulate entries
/// forever for numbers only tests read. Far above any test's cardinality,
/// so assertions stay exact.
const MAX_TRACKED_GROUP_FETCHES: usize = 4096;

/// Per-`(scope, group)` count of group-offset INSPECTIONS — one bump per
/// sample, whether its `committed_offsets` succeeds, errors, or takes several
/// coordinator retries. Scope is the calling view (`"*"` for the whole-cluster
/// group list/detail), so a topic-scoped assertion is not moved by a
/// cluster-wide read. Read only by tests: proves the activity tab's cache and
/// its moved-away filter suppress per-group fetches.
fn record_group_offset_fetch(handle: &ClusterHandle, scope: &str, group: &str) {
    bump(&handle.offset_fetches, scope, group);
}

/// Counts live on the HANDLE, not in a global: every test drives its own
/// handle against the shared broker, and one test's activity tab inspects
/// every group in the roster — including groups another test owns. A global
/// tally made those assertions read each other's traffic.
fn bump(counts: &Mutex<HashMap<(String, String), u64>>, scope: &str, subject: &str) {
    let mut counts = counts.lock().expect("fetch counts lock poisoned");
    let key = (scope.to_string(), subject.to_string());
    let room = counts.len() < MAX_TRACKED_GROUP_FETCHES;
    match counts.get_mut(&key) {
        Some(n) => *n += 1,
        None if room => {
            counts.insert(key, 1);
        }
        None => {}
    }
}

pub fn count_of(counts: &Mutex<HashMap<(String, String), u64>>, scope: &str, subject: &str) -> u64 {
    counts
        .lock()
        .expect("fetch counts lock poisoned")
        .get(&(scope.to_string(), subject.to_string()))
        .copied()
        .unwrap_or(0)
}

struct HeadsWanted {
    fresh: Vec<((String, i32), i64)>,
    missing: Vec<(String, i32)>,
    oldest_fresh_sample: Option<i64>,
}

/// A cached head answers only while younger than the caller's TTL; a TTL
/// of zero accepts no age at all, so every head is fetched.
fn fresh_and_missing_heads(
    wanted: &[(String, i32)],
    cached: impl Fn(&(String, i32)) -> Option<Stamped<i64>>,
    ttl_ms: i64,
    now: i64,
) -> HeadsWanted {
    let mut heads = HeadsWanted {
        fresh: Vec::new(),
        missing: Vec::new(),
        oldest_fresh_sample: None,
    };
    for key in wanted {
        match cached(key) {
            Some(entry) if ttl_ms > 0 && now - entry.sampled_at < ttl_ms => {
                heads.fresh.push((key.clone(), entry.value));
                heads.oldest_fresh_sample = Some(
                    heads
                        .oldest_fresh_sample
                        .map_or(entry.sampled_at, |oldest: i64| oldest.min(entry.sampled_at)),
                );
            }
            _ => heads.missing.push(key.clone()),
        }
    }
    heads
}

fn oldest_sample_backing(
    oldest_fresh_sample: Option<i64>,
    fetched_at: Option<i64>,
    now: i64,
) -> i64 {
    [oldest_fresh_sample, fetched_at]
        .into_iter()
        .flatten()
        .min()
        .unwrap_or(now)
}

/// A view over the cluster's shared watermark cache, scoped to one request.
///
/// High watermarks are the fastest-moving thing we read, and four call sites
/// need them — the partitions tab, the messages window, throughput sampling
/// and lag — so they live in ONE cache on the handle (owner ruling
/// 2026-08-20) rather than being refetched per request. Each caller brings
/// its own freshness policy: `ttl_ms` is how old a value may be for THIS
/// purpose. Whatever isn't fresh enough is fetched in a single batched
/// ListOffsets, and every fetch populates the shared cache for everyone else.
///
/// `ensure` reports how old the values it served are, because lag computed
/// against a cached watermark is only as current as that watermark: callers
/// stamp the PAIR with the older of their two sides, never the flattering one.
pub struct Watermarks<'a> {
    handle: &'a ClusterHandle,
    ttl_ms: i64,
    label: &'static str,
    /// Only what THIS request validated: a shared-cache entry that passed the
    /// caller's TTL, or a value just fetched. Reading the shared cache
    /// directly would hand back a value whose refresh FAILED — per-partition
    /// errors are reported per entry, not per batch — and callers rely on a
    /// failed partition being ABSENT so they can skip it instead of scanning,
    /// summing or displaying a stale head.
    validated: HashMap<(String, i32), i64>,
}

impl<'a> Watermarks<'a> {
    pub fn new(handle: &'a ClusterHandle, ttl_ms: i64) -> Self {
        Self::labelled(handle, ttl_ms, "lag")
    }

    pub fn labelled(handle: &'a ClusterHandle, ttl_ms: i64, label: &'static str) -> Self {
        Self {
            handle,
            ttl_ms,
            label,
            validated: HashMap::new(),
        }
    }

    /// A caller that must see the current head (a bounded scan deciding
    /// whether a partition is exhausted, a rate sample measuring a delta)
    /// cannot accept ANY age: a stale watermark would change its behaviour,
    /// not just its display.
    pub fn always_fresh(handle: &'a ClusterHandle, label: &'static str) -> Self {
        Self::labelled(handle, 0, label)
    }

    /// Returns when the OLDEST value backing `wanted` was sampled — the
    /// caller's honest lower bound for anything it computes from them.
    pub fn ensure(&mut self, wanted: &[(String, i32)]) -> Result<i64, ApiError> {
        let now = now_ms();
        let HeadsWanted {
            fresh,
            missing,
            oldest_fresh_sample,
        } = fresh_and_missing_heads(
            wanted,
            |key| self.handle.watermarks.get(key),
            self.ttl_ms,
            now,
        );
        self.validated.extend(fresh);
        if missing.is_empty() {
            return Ok(oldest_sample_backing(oldest_fresh_sample, None, now));
        }
        for topic in missing
            .iter()
            .map(|(t, _)| t.as_str())
            .collect::<std::collections::BTreeSet<_>>()
        {
            record_group_watermark_fetch(self.handle, self.label, topic);
        }
        let fetched_at = now_ms();
        // A partition whose own entry carried an error is deliberately NOT
        // recorded: absent means "unknown", which every caller handles.
        let fetched: Vec<((String, i32), i64)> = ffi::list_offsets_blocking(
            self.handle,
            &missing,
            ffi::OffsetSpec::Latest,
            ADMIN_TIMEOUT,
        )?
        .into_iter()
        .filter(|p| p.error.is_none())
        .map(|p| ((p.topic, p.partition), p.offset))
        .collect();
        for (key, offset) in &fetched {
            self.validated.insert(key.clone(), *offset);
        }
        // One lock, one sweep — not one per partition.
        self.handle.watermarks.insert_many(fetched, fetched_at);
        Ok(oldest_sample_backing(
            oldest_fresh_sample,
            Some(fetched_at),
            now,
        ))
    }

    pub fn get(&self, topic: &str, partition: i32) -> Option<i64> {
        self.validated.get(&(topic.to_string(), partition)).copied()
    }
}

/// Committed offsets fetched WITHOUT joining the group: ListConsumerGroupOffsets
/// is an admin read on the shared client, so it can never trigger a rebalance
/// of the real group and costs no connection of its own (it replaced a
/// throwaway consumer built per group — owner-approved 2026-08-19).
/// `partitions` and `watermark_cache` are the caller's request-scoped,
/// cross-group state, so the metadata lookup and each partition's watermark
/// are paid once per request, not once per group.
/// Every partition this group has committed on, in ONE request (librdkafka's
/// NULL-partitions mode). Never narrowed to a topic: one answer serves the
/// consumers list, every topic's tab and the group's own page, each of which
/// filters it for itself.
/// A group's lag rows, read-through: served from the shared cache when younger
/// than `ttl_ms`, otherwise sampled and stored for every other view. A
/// concurrent asker waits for the sample already running instead of starting
/// its own — but if that sample outlasts the wait AND nothing is cached, the
/// waiter samples too: a page that renders nothing is worse than a duplicated
/// read on an already-struggling cluster.
///
/// The stored value is a PAIR — commits and the heads they were measured
/// against, sampled together — so a cached row is old but never wrong. Public
/// as a test hook: reuse must be asserted with an explicit window, not by
/// racing two HTTP requests against a production TTL.
#[doc(hidden)]
pub fn group_lag_cached(
    handle: &ClusterHandle,
    group: &str,
    ttl_ms: Option<i64>,
    now: i64,
) -> Result<Stamped<Arc<LagSnapshot>>, ApiError> {
    let cached = handle.group_lag.get(&group.to_string());
    // `None` means this group must not be read at all — only served if we
    // happen to know it already.
    let Some(ttl_ms) = ttl_ms else {
        return cached.ok_or_else(|| {
            ApiError::kafka(&handle.name, format!("{group} is not read from this view"))
        });
    };
    if let Some(entry) = cached.filter(|e| now - e.sampled_at < ttl_ms) {
        return Ok(entry);
    }
    match handle
        .commits_flight
        .begin_or_wait(group.to_string(), single_flight::MAX_WAIT)
    {
        // Someone else is reading this group right now: take their answer
        // rather than asking the broker the same question again. If their read
        // is still running, do it ourselves — liveness beats perfect
        // deduplication on a path that only runs when something is slow.
        None => match handle.group_lag.get(&group.to_string()) {
            Some(entry) => Ok(entry),
            None => sample_group_lag(handle, group),
        },
        Some(_flight) => sample_group_lag(handle, group),
    }
}

/// Every partition this group has committed on, in ONE request (librdkafka's
/// NULL-partitions mode, verified by spike 2026-08-20). Never narrowed to a
/// topic: one answer serves the consumers list, every topic's tab and the
/// group's own page.
fn fetch_group_commits(
    handle: &ClusterHandle,
    group: &str,
) -> Result<Vec<CommittedOffset>, ApiError> {
    record_group_offset_fetch(handle, CLUSTER_WIDE, group);
    // NotCoordinator/CoordinatorNotAvailable/CoordinatorLoadInProgress are
    // transient by protocol contract: the coordinator is moving or still
    // loading. Retry briefly instead of surfacing a 502 for a healthy cluster.
    let mut attempt = 0u32;
    let committed = loop {
        match ffi::committed_offsets_blocking(handle, group, None, ADMIN_TIMEOUT) {
            Ok(c) => break c,
            Err(e) if attempt < 4 && e.retriable && is_coordinator_hiccup(&e.message) => {
                attempt += 1;
                std::thread::sleep(std::time::Duration::from_millis(100 * u64::from(attempt)));
            }
            Err(e) => return Err(e),
        }
    };
    Ok(committed
        .into_iter()
        .map(|((topic, partition), offset)| CommittedOffset {
            topic,
            partition,
            offset,
        })
        .collect())
}

/// The coordinator moving or still loading its state reads as a failure but
/// isn't one — the three conditions worth a brief retry.
fn is_coordinator_hiccup(message: &str) -> bool {
    [
        "NOT_COORDINATOR",
        "COORDINATOR_NOT_AVAILABLE",
        "COORDINATOR_LOAD_IN_PROGRESS",
        "Not coordinator",
        "Coordinator not available",
        "Coordinator load in progress",
    ]
    .iter()
    .any(|needle| message.contains(needle))
}

/// Reads a group's commits and then, immediately, the heads for exactly those
/// partitions — and stores the pair.
///
/// The heads are read FRESH rather than taken from the shared cache, even
/// though that costs a call: a cached head is older than the commits we just
/// read, and `committed > end` cannot happen in Kafka, so showing it would be
/// visibly incoherent. Reading heads just after the commits errs the only
/// harmless way — by at most the microseconds between the two calls.
fn sample_group_lag(
    handle: &ClusterHandle,
    group: &str,
) -> Result<Stamped<Arc<LagSnapshot>>, ApiError> {
    let commits = fetch_group_commits(handle, group)?;
    let wanted = partitions_of(&commits, None);
    let mut heads = Watermarks::always_fresh(handle, "lag");
    heads.ensure(&wanted)?;
    let snapshot = lag_rows(&commits, |t, p| heads.get(t, p));
    // Stamped on COMPLETION: the reads above can spend a second in coordinator
    // retries, and an entry born older than its own TTL would never serve a
    // hit — every poll would re-read every group.
    let sampled_at = now_ms();
    let snapshot = Arc::new(snapshot);
    handle
        .group_lag
        .insert(group.to_string(), snapshot.clone(), sampled_at);
    Ok(Stamped {
        value: snapshot,
        sampled_at,
    })
}

/// One group as its coordinator describes it, shared and age-tiered like the
/// lag entries beside it. Every view that needs a KIP-848 group's members or
/// assignments comes through here, so a group visible in the list, in a
/// topic's activity tab and on its own page costs one describe, not three.
pub fn group_description_cached(
    handle: &ClusterHandle,
    group: &str,
    ttl_ms: i64,
    now: i64,
) -> Result<Stamped<Arc<super::ffi::GroupDescription>>, ApiError> {
    if let Some(entry) = handle
        .group_description
        .get(&group.to_string())
        .filter(|e| now - e.sampled_at < ttl_ms)
    {
        return Ok(entry);
    }
    match handle
        .describe_flight
        .begin_or_wait(group.to_string(), single_flight::MAX_WAIT)
    {
        // Another request is describing this group: take its answer rather
        // than asking the coordinator the same question twice. Still running
        // after the wait — do it ourselves; liveness beats deduplication.
        None => match handle.group_description.get(&group.to_string()) {
            Some(entry) => Ok(entry),
            None => describe_group(handle, group),
        },
        Some(_flight) => describe_group(handle, group),
    }
}

fn describe_group(
    handle: &ClusterHandle,
    group: &str,
) -> Result<Stamped<Arc<super::ffi::GroupDescription>>, ApiError> {
    let described = super::ffi::describe_consumer_group_blocking(handle, group, ADMIN_TIMEOUT)?
        .ok_or_else(|| ApiError::group_not_found(&handle.name, group))?;
    let sampled_at = now_ms();
    let described = Arc::new(described);
    handle
        .group_description
        .insert(group.to_string(), described.clone(), sampled_at);
    Ok(Stamped {
        value: described,
        sampled_at,
    })
}

/// A group whose protocol type is anything other than a consumer group's uses
/// Kafka's membership machinery for coordination only (Schema Registry's "sr",
/// Connect's "connect") and never commits offsets worth showing. An EMPTY
/// protocol type stays visible: that's a consumer group with no active
/// members, exactly the lagging-dead-consumer case the page exists to surface
/// (owner ruling 2026-08-17).
fn is_consumer_group_protocol(protocol_type: &str) -> bool {
    protocol_type == "consumer" || protocol_type.is_empty()
}

pub async fn topic_names(handle: Arc<ClusterHandle>) -> Result<Vec<String>, ApiError> {
    tokio::task::spawn_blocking(move || {
        let md = handle
            .consumer()
            .fetch_metadata(None, ADMIN_TIMEOUT)
            .map_err(|e| error::from_kafka(&handle.name, "fetch metadata", &e))?;
        Ok(md.topics().iter().map(|t| t.name().to_string()).collect())
    })
    .await
    .map_err(ApiError::task_join)?
}

/// Just under the consumers page's 10s poll.
pub const GROUPS_TTL_MS: i64 = 8_000;

/// One group as the coordinator describes it, including each live member's
/// assigned topics. The assignments are why this is cached rather than
/// re-fetched per view: a topic's tab needs them to tell a current consumer
/// from one that moved away, and they arrive in the same call the consumers
/// list already makes (owner ruling 2026-08-20).
#[derive(Clone)]
pub struct GroupMembership {
    pub group_id: String,
    pub state: String,
    pub protocol_type: String,
    /// From the modern listing: `Classic`, `Consumer`, or `Unknown`.
    pub group_type: String,
    /// `None` for a group the classic describe cannot see into — a KIP-848
    /// group, whose members it reports as zero.
    pub member_count: Option<usize>,
    /// One entry per live member: `Some(topics)` when its assignment decoded,
    /// `None` when it did not — which callers must treat as "could be anything".
    pub member_topics: Vec<Option<Vec<String>>>,
}

/// Every consumer group on the cluster, described once and shared by every
/// view that needs to know who exists.
#[derive(Clone)]
pub struct GroupRoster {
    pub groups: Vec<GroupMembership>,
    pub as_of: i64,
}

/// The roster, read-through: one group-list call per window, shared by the
/// consumers list and every topic's tab.
///
/// Public as a test hook — sharing must be asserted with an explicit window,
/// not by racing requests against a production TTL.
#[doc(hidden)]
pub fn group_roster_cached(
    handle: &ClusterHandle,
    ttl_ms: i64,
) -> Result<Arc<GroupRoster>, ApiError> {
    snapshot::cached_or_refresh(
        &handle.groups_snapshot,
        &handle.snapshot_flight,
        "groups",
        ttl_ms,
        || fetch_group_roster(handle).map(Arc::new),
    )
}

fn fetch_group_roster(handle: &ClusterHandle) -> Result<GroupRoster, ApiError> {
    // Two views of the same set, each with what the other cannot give:
    //  - the modern listing knows every group's real state and protocol, for
    //    the classic and the KIP-848 protocol alike (one fan-out, no describe);
    //  - the legacy list carries members and their assignments, batched per
    //    broker, but its DescribeGroups half is blind to KIP-848 groups and
    //    calls them `Dead` with nobody in them.
    // The listing ENRICHES, it does not gate: if it fails, the list and every
    // topic's activity tab still answer from the legacy call — degraded to the
    // classic view of state, never blank (a broken part must not take the page
    // down). Its own failure is not silent to us: `describe` still reports.
    let listings =
        super::ffi::list_consumer_groups_blocking(handle, ADMIN_TIMEOUT).unwrap_or_default();
    let listed: std::collections::HashMap<&str, &super::ffi::GroupListing> =
        listings.iter().map(|l| (l.group_id.as_str(), l)).collect();
    let gl = handle
        .consumer()
        .fetch_group_list(None, ADMIN_TIMEOUT)
        .map_err(|e| error::from_kafka(&handle.name, "list groups", &e))?;
    let mut groups: Vec<GroupMembership> = gl
        .groups()
        .iter()
        .filter(|g| is_consumer_group_protocol(g.protocol_type()))
        .map(|g| {
            let (state, group_type) =
                resolved_state_and_type(listed.get(g.name()).copied(), g.state());
            // A KIP-848 group's members are absent from the legacy describe,
            // so its count here is a phantom zero and must not be stated.
            let countable_here = !needs_coordinator_describe(&group_type);
            GroupMembership {
                group_id: g.name().to_string(),
                state,
                protocol_type: g.protocol_type().to_string(),
                group_type,
                member_count: countable_here.then(|| g.members().len()),
                member_topics: g
                    .members()
                    .iter()
                    .map(|m| m.assignment().and_then(super::assignment::assigned_topics))
                    .collect(),
            }
        })
        .collect();
    groups.sort_by(|a, b| a.group_id.cmp(&b.group_id));
    Ok(GroupRoster {
        groups,
        as_of: now_ms(),
    })
}

/// librdkafka's name for the KIP-848 rebalance protocol, and for a state it
/// could not map — that protocol has states (`Assigning`, `Reconciling`) which
/// librdkafka's enum has no room for yet.
const CONSUMER_PROTOCOL: &str = "Consumer";
const UNKNOWN_STATE: &str = "Unknown";

/// What to believe about one group's state and protocol. The listing knows
/// both for the classic and the KIP-848 protocol; the legacy describe is the
/// fallback for a broker too old to answer the listing, for a listing that
/// failed, and for the states librdkafka cannot yet name.
fn resolved_state_and_type(
    listing: Option<&super::ffi::GroupListing>,
    legacy_state: &str,
) -> (String, String) {
    let state = listing
        .map(|l| l.state.clone())
        .filter(|s| s != UNKNOWN_STATE)
        .unwrap_or_else(|| legacy_state.to_string());
    (
        state,
        listing.map(|l| l.group_type.clone()).unwrap_or_default(),
    )
}

/// Whether this group's members have to be read from its coordinator, one
/// request per group. True ONLY for a group known to speak the KIP-848
/// protocol, whose members and assignments the batched legacy describe cannot
/// see. A classic group — or any group on a broker too old to name the
/// protocol, where that describe is all there is and works — must never take
/// this path: it would be a request per group for data we already hold.
fn needs_coordinator_describe(group_type: &str) -> bool {
    group_type == CONSUMER_PROTOCOL
}

pub async fn list_groups(handle: Arc<ClusterHandle>) -> Result<Arc<GroupList>, ApiError> {
    tokio::task::spawn_blocking(move || {
        let roster = group_roster_cached(&handle, GROUPS_TTL_MS)?;
        Ok(Arc::new(GroupList {
            groups: roster
                .groups
                .iter()
                .map(|g| GroupSummary {
                    group_id: g.group_id.clone(),
                    state: g.state.clone(),
                    protocol_type: g.protocol_type.clone(),
                    group_type: g.group_type.clone(),
                    member_count: g.member_count,
                })
                .collect(),
            // The roster's own sample time, not this request's.
            as_of: roster.as_of,
        }))
    })
    .await
    .map_err(ApiError::task_join)?
}

/// Cluster-wide lag for the named groups only — what a paginated consumers
/// list asks for, one page at a time. Reads the shared per-group entry, so a
/// group already sampled for its own page or a topic's tab costs nothing here.
pub async fn groups_lag(
    handle: Arc<ClusterHandle>,
    groups: Vec<String>,
) -> Result<GroupLagBatch, ApiError> {
    tokio::task::spawn_blocking(move || {
        use super::group_lag_cache::LIVE_TTL_MS;
        let now = now_ms();
        // Which of these the cluster-wide list could not count. Read from the
        // shared roster, so this costs nothing.
        let uncountable: std::collections::HashSet<String> =
            group_roster_cached(&handle, GROUPS_TTL_MS)
                .map(|r| {
                    r.groups
                        .iter()
                        .filter(|g| g.member_count.is_none())
                        .map(|g| g.group_id.clone())
                        .collect()
                })
                .unwrap_or_default();
        let mut out = Vec::with_capacity(groups.len());
        // The batch is only as fresh as the oldest entry it serves — a cached
        // row must not be presented under a "just now" stamp.
        let mut oldest_served: Option<i64> = None;
        for group in groups {
            // Every row here is displayed, so this view always wants the fast tier.
            // One describe for a row whose members the list could not count.
            // A failure here is not this row's headline — the lag still shows.
            let member_count = uncountable
                .contains(&group)
                .then(|| {
                    group_description_cached(&handle, &group, LIVE_TTL_MS, now)
                        .ok()
                        .map(|d| d.value.members.len())
                })
                .flatten();
            match group_lag_cached(&handle, &group, Some(LIVE_TTL_MS), now) {
                Ok(entry) => {
                    oldest_served = Some(
                        oldest_served.map_or(entry.sampled_at, |o: i64| o.min(entry.sampled_at)),
                    );
                    out.push(GroupLagEntry {
                        group_id: group,
                        total_lag: entry.value.statable_total(),
                        unreadable_partitions: entry.value.unknown.len(),
                        member_count,
                        error: None,
                    });
                }
                Err(e) => out.push(GroupLagEntry {
                    group_id: group,
                    total_lag: None,
                    unreadable_partitions: 0,
                    member_count,
                    error: Some(lag_error_reason(&e)),
                }),
            }
        }
        Ok(GroupLagBatch {
            groups: out,
            as_of: oldest_served.unwrap_or(now),
        })
    })
    .await
    .map_err(ApiError::task_join)?
}

/// How old a watermark may be when it is being paired with a freshly fetched
/// committed offset to make a lag number. Kept short deliberately: lag is a
/// SUBTRACTION between two samples, so a stale watermark does not make the
/// answer old, it makes it wrong — a number that was never true at any
/// instant. The pair's reported age is the older of the two sides.
pub const LAG_WATERMARK_TTL_MS: i64 = 2_000;

/// Label for the whole-cluster scope in the test call counter. A group's
/// commits are read once for every view, so every read carries this label.
const CLUSTER_WIDE: &str = "*";

pub async fn group_detail(
    handle: Arc<ClusterHandle>,
    group: String,
) -> Result<Arc<GroupDetail>, ApiError> {
    if let Some(fresh) = handle
        .group_detail_cache
        .fresh(&group, super::DETAIL_TTL_MS, now_ms())
    {
        return Ok(fresh);
    }
    // The guard is HELD across the fetch below: acquiring it and letting it
    // drop with the acquiring closure would release the key before any work
    // began.
    let flight = {
        let flights = handle.detail_flight.clone();
        let group = group.clone();
        tokio::task::spawn_blocking(move || {
            flights.begin_or_wait_owned(("group", group), single_flight::MAX_WAIT)
        })
        .await
        .map_err(ApiError::task_join)?
    };
    // Another request just fetched this one (or is still fetching): read what
    // it produced rather than asking the broker again.
    if let (None, Some(value)) = (
        &flight,
        handle.group_detail_cache.get(&group).map(|e| e.value),
    ) {
        return Ok(value);
    }
    let fresh = Arc::new(group_detail_uncached(handle.clone(), group.clone()).await?);
    handle
        .group_detail_cache
        .insert(group, fresh.clone(), now_ms());
    drop(flight);
    Ok(fresh)
}

async fn group_detail_uncached(
    handle: Arc<ClusterHandle>,
    group: String,
) -> Result<GroupDetail, ApiError> {
    tokio::task::spawn_blocking(move || {
        // The coordinator, not every broker: see `describe_consumer_group_blocking`.
        // Shared with the list and the activity tab, so opening a group's page
        // after seeing it there costs nothing.
        let described =
            match group_description_cached(&handle, &group, super::DETAIL_TTL_MS, now_ms()) {
                Ok(d) => Some(d.value),
                Err(e) if e.code == "group_not_found" => None,
                Err(e) => return Err(e),
            };
        // A group the coordinator calls Dead is gone; its offsets may linger.
        let described = described.filter(|d| d.state != "Dead");
        // The same shared entry the consumers list uses, so opening a group's
        // page after seeing it in the list costs nothing. Errors keep their own
        // ApiError, so a broker timeout still reports as a timeout.
        let entry = group_lag_cached(
            &handle,
            &group,
            Some(super::group_lag_cache::LIVE_TTL_MS),
            now_ms(),
        )?;
        // The snapshot is shared, so this view copies just the rows it renders.
        let (partitions, pair_at) = (entry.value.rows.clone(), entry.sampled_at);
        let unreadable_partitions = entry.value.unknown.len();
        // A group with no coordinator entry AND no committed offsets does not exist.
        let described = match (described, partitions.is_empty()) {
            (Some(d), _) => Some(d),
            (None, false) => None, // empty/expired group that still has offsets
            (None, true) => return Err(ApiError::group_not_found(&handle.name, &group)),
        };
        Ok(GroupDetail {
            group_id: group.clone(),
            authorized_operations: described
                .as_ref()
                .and_then(|d| d.authorized_operations.clone()),
            state: described
                .as_ref()
                .map(|d| d.state.clone())
                .unwrap_or_else(|| "Empty".into()),
            group_type: described
                .as_ref()
                .map(|d| d.group_type.clone())
                .unwrap_or_default(),
            assignment_strategy: described
                .as_ref()
                .map(|d| d.assignor.clone())
                .unwrap_or_default(),
            members: described
                .map(|d| {
                    d.members
                        .iter()
                        .map(|m| MemberInfo {
                            member_id: m.member_id.clone(),
                            client_id: m.client_id.clone(),
                            client_host: m.host.clone(),
                            assigned: m.assigned.as_ref().map(|a| group_by_topic(a.clone())),
                        })
                        .collect()
                })
                .unwrap_or_default(),
            partitions,
            unreadable_partitions,
            // as fresh as the older of the two samples behind the lag
            as_of: pair_at,
        })
    })
    .await
    .map_err(ApiError::task_join)?
}

/// The coordinator lists a member's partitions flat; the wire groups them by
/// topic, which is how the page reads them.
fn group_by_topic(assigned: Vec<(String, i32)>) -> Vec<MemberAssignment> {
    let mut out: Vec<MemberAssignment> = Vec::new();
    for (topic, partition) in assigned {
        match out.iter_mut().find(|a| a.topic == topic) {
            Some(entry) => entry.partitions.push(partition),
            None => out.push(MemberAssignment {
                topic,
                partitions: vec![partition],
            }),
        }
    }
    for a in &mut out {
        a.partitions.sort_unstable();
    }
    out.sort_by(|a, b| a.topic.cmp(&b.topic));
    out
}

#[derive(Debug, Serialize)]
pub struct TopicGroupLag {
    pub group_id: String,
    pub state: String,
    /// `null` when this group's position on the topic isn't determinable: it
    /// holds an assignment but hasn't committed yet (where it reads is
    /// decided by `auto.offset.reset` or an explicit seek, not by us), or its
    /// offset lookup failed — `error` then carries the reason. Never 0 as a
    /// stand-in for "we don't know" (owner ruling 2026-08-19). A lower bound,
    /// not a total, when `unreadable_partitions` is non-zero.
    pub total_lag: Option<i64>,
    /// Partitions of THIS topic the group commits on whose head could not be
    /// read. Trouble on its other topics is not this tab's business.
    pub unreadable_partitions: usize,
    pub partitions: Vec<PartitionLag>,
    /// Always present on the wire, `null` when there is nothing to report.
    pub error: Option<String>,
}

/// A group whose offset lookup failed while we did not know whether it
/// consumes this topic at all. Listing it would invent a consumer; dropping
/// it would hide a gap — so it is disclosed on its own.
#[derive(Debug, Serialize)]
pub struct UncheckedGroup {
    pub group_id: String,
    pub error: String,
}

enum Inspection {
    Listed(TopicGroupLag),
    Unchecked(UncheckedGroup),
    Skipped,
}

/// The reason text shown next to one group's blank lag. Drops the internal
/// operation name `from_kafka` interpolates — the UI's own sentence already
/// says what failed.
fn lag_error_reason(err: &ApiError) -> String {
    [
        "fetch committed offsets: ",
        "fetch watermarks: ",
        "fetch metadata: ",
    ]
    .iter()
    .find_map(|p| err.message.strip_prefix(p))
    .unwrap_or(&err.message)
    .to_string()
}

fn inspection_of(
    group_id: &str,
    state: &str,
    class: &super::group_lag_cache::Classification,
    lag: Result<Vec<PartitionLag>, String>,
    unreadable_here: usize,
) -> Inspection {
    use super::group_lag_cache::Classification;
    let row = |total_lag, partitions, error| {
        Inspection::Listed(TopicGroupLag {
            group_id: group_id.to_string(),
            state: state.to_string(),
            total_lag,
            unreadable_partitions: unreadable_here,
            partitions,
            error,
        })
    };
    match (class, lag) {
        (Classification::MovedAway, _) => Inspection::Skipped,
        (Classification::AssignedToTopic, Ok(partitions)) if partitions.is_empty() => {
            row(None, partitions, None)
        }
        // No rows and nothing unread here means it holds no offsets on this
        // topic at all — not a consumer of it. Unread partitions ARE offsets
        // it holds, so that group stays listed with the count instead.
        (_, Ok(partitions)) if partitions.is_empty() && unreadable_here == 0 => Inspection::Skipped,
        (_, Ok(partitions)) => {
            let total = (!partitions.is_empty()).then(|| partitions.iter().map(|p| p.lag).sum());
            row(total, partitions, None)
        }
        (Classification::AssignedToTopic, Err(e)) => row(None, Vec::new(), Some(e)),
        (Classification::MustInspect, Err(e)) => Inspection::Unchecked(UncheckedGroup {
            group_id: group_id.to_string(),
            error: e,
        }),
    }
}

#[derive(Debug, Serialize)]
pub struct TopicConsumers {
    pub topic: String,
    pub groups: Vec<TopicGroupLag>,
    pub unchecked: Vec<UncheckedGroup>,
    pub as_of: i64,
    pub roster_as_of: i64,
    pub not_running_groups_on_cluster: usize,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum GroupsAsked {
    All,
    Running,
    NotRunning,
}

pub fn groups_asked_from(param: Option<&str>) -> Result<GroupsAsked, ApiError> {
    match param {
        None => Ok(GroupsAsked::All),
        Some("running") => Ok(GroupsAsked::Running),
        Some("not_running") => Ok(GroupsAsked::NotRunning),
        Some(other) => Err(ApiError::bad_request(format!(
            "groups must be running or not_running, not {other}"
        ))),
    }
}

fn is_running(state: &str) -> bool {
    !matches!(state, "Empty" | "Dead")
}

fn is_asked(asked: GroupsAsked, state: &str) -> bool {
    match asked {
        GroupsAsked::All => true,
        GroupsAsked::Running => is_running(state),
        GroupsAsked::NotRunning => !is_running(state),
    }
}

const GROUPS_INSPECTED_AT_A_TIME: usize = 8;

fn inspection_for_topic(
    handle: &ClusterHandle,
    topic: &str,
    g: &GroupMembership,
    now: i64,
) -> (Inspection, Option<i64>) {
    use super::group_lag_cache::{Classification, classify};
    // The tier is a property of THIS read: a group that shows nothing
    // on this topic is worth re-reading once a minute, even though the
    // same shared entry may be serving another view at 8s.
    // Probed without cloning the group's rows: this only asks whether
    // the topic appears at all.
    let shows_rows_here = handle
        .group_lag
        .with(&g.group_id, |snapshot| snapshot.covers(topic))
        .unwrap_or(false);
    let describe_ttl = if shows_rows_here {
        super::group_lag_cache::LIVE_TTL_MS
    } else {
        super::group_lag_cache::IDLE_TTL_MS
    };
    // A KIP-848 group ships no assignment blob, so the roster cannot
    // say where it is. Asking its coordinator costs the same one
    // request the fail-open OffsetFetch would have cost, and answers
    // the question instead of guessing.
    let assignments = match needs_coordinator_describe(&g.group_type) {
        false => g.member_topics.clone(),
        true => match group_description_cached(handle, &g.group_id, describe_ttl, now) {
            Ok(d) => d
                .value
                .members
                .iter()
                .map(|m| {
                    m.assigned
                        .as_ref()
                        .map(|a| a.iter().map(|(t, _)| t.clone()).collect())
                })
                .collect(),
            // Undescribable: fall back to the blob, which for this
            // protocol is empty and so fails open into an inspection.
            Err(_) => g.member_topics.clone(),
        },
    };
    let class = classify(&assignments, topic);
    if class == Classification::MovedAway {
        return (Inspection::Skipped, None);
    }
    let ttl = commits_ttl(&class, shows_rows_here);
    let outcome = group_lag_cached(handle, &g.group_id, ttl, now);
    let pair_at = outcome.as_ref().ok().map(|e| e.sampled_at);
    // Trouble on another topic is none of this tab's business; only a
    // gap in THIS topic's partitions makes its total unstateable.
    let missing_here = outcome
        .as_ref()
        .ok()
        .map_or(0, |e| e.value.unreadable_on(topic));
    let narrowed = outcome
        .map(|e| e.value.narrowed(Some(topic)))
        .map_err(|e| lag_error_reason(&e));
    let inspection = inspection_of(&g.group_id, &g.state, &class, narrowed, missing_here);
    (inspection, pair_at)
}

/// Owner design 2026-08-19. One group-list call classifies every group via
/// its members' assignment blobs; only a topic's current consumers and the
/// unfilterable groups (empty or undecodable — fail open) are OffsetFetched,
/// and even those through the handle's age-tiered cache
/// (`group_lag_cache`), so repeated polls refresh only what's due. A live
/// group fully assigned to other topics is skipped outright: its residual
/// offsets on this topic stay visible on the group's own detail page until
/// Kafka expires them, but it is no longer a consumer of this topic.
pub async fn topic_consumers(
    handle: Arc<ClusterHandle>,
    topic: String,
    asked: GroupsAsked,
) -> Result<TopicConsumers, ApiError> {
    tokio::task::spawn_blocking(move || {
        let now = now_ms();
        // The SAME roster the consumers list reads: who exists, and what each
        // live member is assigned to. One group-list call per window now serves
        // every tab and every topic (owner ruling 2026-08-20) — the cost being
        // that classification is as old as the roster.
        let roster = group_roster_cached(&handle, GROUPS_TTL_MS)?;
        let groups_asked: Vec<&GroupMembership> = roster
            .groups
            .iter()
            .filter(|g| is_asked(asked, &g.state))
            .collect();
        let not_running_groups_on_cluster = roster
            .groups
            .iter()
            .filter(|g| !is_running(&g.state))
            .count();
        let mut groups = Vec::new();
        let mut unchecked = Vec::new();
        let mut oldest_served: Option<i64> = None;
        let inspections =
            crate::util::map_several_at_a_time(GROUPS_INSPECTED_AT_A_TIME, &groups_asked, |g| {
                inspection_for_topic(&handle, &topic, g, now)
            });
        for (inspection, pair_at) in inspections {
            match inspection {
                Inspection::Listed(row) => {
                    // Every listed row rests on a real sample, including one
                    // that says "assigned but nothing committed yet".
                    if let Some(at) = pair_at {
                        oldest_served = Some(oldest_served.map_or(at, |o: i64| o.min(at)));
                    }
                    groups.push(row);
                }
                Inspection::Unchecked(u) => unchecked.push(u),
                Inspection::Skipped => {}
            }
        }
        groups.sort_by(|a, b| a.group_id.cmp(&b.group_id));
        unchecked.sort_by(|a, b| a.group_id.cmp(&b.group_id));
        // With nothing rendered, the honest stamp is when we learned who
        // exists — not the moment of the request.
        Ok(TopicConsumers {
            topic,
            groups,
            unchecked,
            as_of: oldest_served.unwrap_or(roster.as_of),
            roster_as_of: roster.as_of,
            not_running_groups_on_cluster,
        })
    })
    .await
    .map_err(ApiError::task_join)?
}

#[derive(Debug, Serialize, Clone)]
pub struct BrokerInfo {
    pub id: i32,
    pub host: String,
    pub port: i32,
}

#[derive(Debug, Serialize, Clone)]
pub struct TopicPartitions {
    pub name: String,
    pub partitions: usize,
}

#[derive(Debug, Serialize, Clone)]
pub struct Overview {
    /// The address Arne was configured with — distinct from `brokers`, which
    /// is what the cluster reports once reached.
    pub bootstrap: String,
    pub access: KeyAccess,
    pub brokers: Vec<BrokerInfo>,
    pub controller_id: Option<i32>, // librdkafka metadata does not expose the controller; null in v1
    pub topic_count: usize,
    pub partition_count: usize,
    pub under_replicated_partitions: usize,
    pub top_topics: Vec<TopicPartitions>,
    pub as_of: i64,
}

/// What the configured credentials may do on the cluster: the SASL username
/// Arne connects with (`None` on a plaintext cluster) and the cluster-level
/// operations the broker's authorizer grants it (`None` when the broker
/// reports none — no authorizer — which is "unknown", never "nothing").
#[derive(Debug, Serialize, Clone, PartialEq)]
pub struct KeyAccess {
    pub username: Option<String>,
    pub operations: Option<Vec<String>>,
}

impl KeyAccess {
    pub fn of(config: &crate::config::ClusterConfig, health: &super::ClusterHealth) -> Self {
        KeyAccess {
            username: config.sasl.as_ref().map(|s| s.username.clone()),
            operations: health.authorized_operations.clone(),
        }
    }
}

/// Ranked by partition count — the only size-ish signal the overview's one
/// metadata call already carries. Message estimates cost O(partitions)
/// watermark calls and real sizes need DescribeLogDirs, which librdkafka
/// lacks (confluentinc/librdkafka#5333).
fn top_topics_by_partitions<'a>(
    topics: impl IntoIterator<Item = (&'a str, usize)>,
) -> Vec<TopicPartitions> {
    let mut out: Vec<TopicPartitions> = topics
        .into_iter()
        .filter(|(name, _)| !is_internal_topic(name))
        .map(|(name, partitions)| TopicPartitions {
            name: name.to_string(),
            partitions,
        })
        .collect();
    out.sort_by(|a, b| {
        b.partitions
            .cmp(&a.partitions)
            .then_with(|| a.name.cmp(&b.name))
    });
    out.truncate(10);
    out
}

/// Just under the overview's 10s poll.
pub const OVERVIEW_TTL_MS: i64 = 8_000;

pub async fn overview(handle: Arc<ClusterHandle>) -> Result<Arc<Overview>, ApiError> {
    tokio::task::spawn_blocking(move || {
        snapshot::cached_or_refresh(
            &handle.overview_snapshot,
            &handle.snapshot_flight,
            "overview",
            OVERVIEW_TTL_MS,
            || overview_blocking(&handle).map(Arc::new),
        )
    })
    .await
    .map_err(ApiError::task_join)?
}

fn overview_blocking(handle: &ClusterHandle) -> Result<Overview, ApiError> {
    {
        // The health probe's DescribeCluster carries the authorized
        // operations; shared through its snapshot, so an overview costs no
        // call of its own when the clusters list just refreshed.
        let health = snapshot::cached_or_refresh(
            &handle.health_snapshot,
            &handle.snapshot_flight,
            "health",
            super::HEALTH_TTL_MS,
            || Ok(handle.health_blocking()),
        )?;
        let access = KeyAccess::of(&handle.config, &health);
        let md = handle
            .consumer()
            .fetch_metadata(None, ADMIN_TIMEOUT)
            .map_err(|e| error::from_kafka(&handle.name, "fetch metadata", &e))?;
        let brokers = md
            .brokers()
            .iter()
            .map(|b| BrokerInfo {
                id: b.id(),
                host: b.host().to_string(),
                port: b.port(),
            })
            .collect();
        let mut partition_count = 0;
        let mut urp = 0;
        for t in md.topics() {
            partition_count += t.partitions().len();
            urp += t
                .partitions()
                .iter()
                .filter(|p| p.isr().len() < p.replicas().len())
                .count();
        }
        Ok(Overview {
            bootstrap: handle.config.bootstrap.clone(),
            access,
            brokers,
            controller_id: None,
            topic_count: md.topics().len(),
            partition_count,
            under_replicated_partitions: urp,
            top_topics: top_topics_by_partitions(
                md.topics().iter().map(|t| (t.name(), t.partitions().len())),
            ),
            as_of: now_ms(),
        })
    }
}

/// Where a reset moves a group's committed offsets to.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ResetTarget {
    /// Where the group is now: no move, the starting point for a reset
    /// whose targets the user then edits partition by partition.
    Committed,
    Earliest,
    Latest,
    /// The same offset on every partition, clamped into each partition's
    /// current range — what `kafka-consumer-groups --to-offset` does.
    Offset(i64),
    /// The first message at or after this instant; a partition with nothing
    /// that late moves to its end.
    Timestamp(i64),
}

#[derive(Debug, Serialize, Clone, PartialEq)]
pub struct ResetRow {
    pub topic: String,
    pub partition: i32,
    pub committed: i64,
    pub target: i64,
}

/// What a reset WOULD do, partition by partition, and why it cannot be done
/// right now (`blocked`) — the cluster never opted in, or the group still has
/// members. Costs one ListConsumerGroupOffsets, one or two ListOffsets, and
/// one DescribeConsumerGroups when the cluster allows resets.
#[derive(Debug, Serialize)]
pub struct ResetPreview {
    pub group_id: String,
    pub rows: Vec<ResetRow>,
    pub blocked: Option<String>,
    pub as_of: i64,
}

pub async fn reset_preview(
    handle: Arc<ClusterHandle>,
    group: String,
    target: ResetTarget,
    topic: Option<String>,
) -> Result<ResetPreview, ApiError> {
    tokio::task::spawn_blocking(move || {
        let committed = ffi::committed_offsets_blocking(&handle, &group, None, ADMIN_TIMEOUT)?;
        if committed.is_empty() {
            return Err(ApiError::group_not_found(&handle.name, &group));
        }
        let mut partitions: Vec<(String, i32, i64)> = committed
            .into_iter()
            .filter(|((t, _), _)| topic.as_ref().is_none_or(|wanted| wanted == t))
            .map(|((t, p), o)| (t, p, o))
            .collect();
        if partitions.is_empty() {
            return Err(ApiError::bad_request(format!(
                "group '{group}' has no committed offsets on topic '{}'",
                topic.unwrap_or_default()
            )));
        }
        partitions.sort();
        let wanted: Vec<(String, i32)> =
            partitions.iter().map(|(t, p, _)| (t.clone(), *p)).collect();
        let targets = match target {
            ResetTarget::Committed => partitions
                .iter()
                .map(|(t, p, o)| ((t.clone(), *p), *o))
                .collect(),
            moved => reset_targets(&handle, &wanted, moved)?,
        };
        let rows = partitions
            .into_iter()
            .map(|(topic, partition, committed)| {
                let target = *targets.get(&(topic.clone(), partition)).ok_or_else(|| {
                    ApiError::kafka(
                        &handle.name,
                        format!("could not read the offsets of {topic}/{partition}"),
                    )
                })?;
                Ok(ResetRow {
                    topic,
                    partition,
                    committed,
                    target,
                })
            })
            .collect::<Result<Vec<_>, ApiError>>()?;
        let blocked = reset_blocker(&handle, &group)?.map(|e| e.message);
        Ok(ResetPreview {
            group_id: group,
            rows,
            blocked,
            as_of: now_ms(),
        })
    })
    .await
    .map_err(ApiError::task_join)?
}

type OffsetsByPartition = HashMap<(String, i32), i64>;

fn offsets_for(
    handle: &ClusterHandle,
    wanted: &[(String, i32)],
    spec: ffi::OffsetSpec,
) -> Result<OffsetsByPartition, ApiError> {
    Ok(
        ffi::list_offsets_blocking(handle, wanted, spec, ADMIN_TIMEOUT)?
            .into_iter()
            .filter(|p| p.error.is_none())
            .map(|p| ((p.topic, p.partition), p.offset))
            .collect(),
    )
}

fn reset_targets(
    handle: &ClusterHandle,
    wanted: &[(String, i32)],
    target: ResetTarget,
) -> Result<OffsetsByPartition, ApiError> {
    Ok(match target {
        ResetTarget::Committed => HashMap::new(),
        ResetTarget::Earliest => offsets_for(handle, wanted, ffi::OffsetSpec::Earliest)?,
        ResetTarget::Latest => offsets_for(handle, wanted, ffi::OffsetSpec::Latest)?,
        ResetTarget::Offset(offset) => {
            let lo = offsets_for(handle, wanted, ffi::OffsetSpec::Earliest)?;
            let hi = offsets_for(handle, wanted, ffi::OffsetSpec::Latest)?;
            lo.into_iter()
                .filter_map(|(key, lo)| hi.get(&key).map(|&hi| (key, offset.clamp(lo, hi))))
                .collect()
        }
        ResetTarget::Timestamp(ts) => {
            let at = offsets_for(handle, wanted, ffi::OffsetSpec::Timestamp(ts))?;
            let hi = offsets_for(handle, wanted, ffi::OffsetSpec::Latest)?;
            at.into_iter()
                .filter_map(|(key, at)| hi.get(&key).map(|&hi| (key, if at < 0 { hi } else { at })))
                .collect()
        }
    })
}

/// Why a reset cannot happen now, or `None` when it can. The group is
/// described FRESH, never from cache: a member that joined a second ago is
/// exactly what this must catch.
fn reset_blocker(handle: &ClusterHandle, group: &str) -> Result<Option<ApiError>, ApiError> {
    if !handle.config.actions.reset_offsets {
        return Ok(Some(ApiError::action_disabled(
            &handle.name,
            "resetting offsets",
            "reset_offsets",
        )));
    }
    let members = ffi::describe_consumer_group_blocking(handle, group, ADMIN_TIMEOUT)?
        .map_or(0, |d| d.members.len());
    Ok((members > 0).then(|| ApiError::group_active(&handle.name, group, members)))
}

/// Moves the group's committed offsets to exactly the positions given — the
/// ones a preview showed — and forgets every cached reading of the group, so
/// the next page load states the new truth. One DescribeConsumerGroups and
/// one AlterConsumerGroupOffsets.
pub async fn reset_offsets(
    handle: Arc<ClusterHandle>,
    group: String,
    offsets: Vec<(String, i32, i64)>,
) -> Result<Vec<(String, i32, i64)>, ApiError> {
    tokio::task::spawn_blocking(move || {
        if offsets.is_empty() {
            return Err(ApiError::bad_request("nothing to reset: no offsets given"));
        }
        if let Some(blocker) = reset_blocker(&handle, &group)? {
            return Err(blocker);
        }
        ffi::alter_consumer_group_offsets_blocking(&handle, &group, &offsets, ADMIN_TIMEOUT)?;
        tracing::info!(
            cluster = %handle.name,
            group = %group,
            partitions = offsets.len(),
            "reset consumer group offsets"
        );
        handle.group_lag.remove(&group);
        handle.group_detail_cache.remove(&group);
        handle.group_description.remove(&group);
        Ok(offsets)
    })
    .await
    .map_err(ApiError::task_join)?
}

#[cfg(test)]
mod tests {
    use super::super::group_lag_cache::Classification;
    use super::super::{ClusterHealth, HealthStatus};
    use super::*;

    #[test]
    fn the_half_asked_is_read_from_the_request_and_all_groups_when_unsaid() {
        assert_eq!(groups_asked_from(None).unwrap(), GroupsAsked::All);
        assert_eq!(
            groups_asked_from(Some("running")).unwrap(),
            GroupsAsked::Running
        );
        assert_eq!(
            groups_asked_from(Some("not_running")).unwrap(),
            GroupsAsked::NotRunning
        );
        assert_eq!(
            groups_asked_from(Some("sleeping")).unwrap_err().code,
            "bad_request"
        );
    }

    #[test]
    fn a_group_with_no_members_is_not_running_and_every_other_state_is() {
        for stopped in ["Empty", "Dead"] {
            assert!(is_asked(GroupsAsked::NotRunning, stopped), "{stopped}");
            assert!(!is_asked(GroupsAsked::Running, stopped), "{stopped}");
            assert!(is_asked(GroupsAsked::All, stopped), "{stopped}");
        }
        for live in [
            "Stable",
            "PreparingRebalance",
            "CompletingRebalance",
            "Unknown",
        ] {
            assert!(is_asked(GroupsAsked::Running, live), "{live}");
            assert!(!is_asked(GroupsAsked::NotRunning, live), "{live}");
            assert!(is_asked(GroupsAsked::All, live), "{live}");
        }
    }

    fn head(topic: &str, partition: i32) -> (String, i32) {
        (topic.to_string(), partition)
    }

    fn cached_heads(
        entries: &[((String, i32), i64, i64)],
    ) -> impl Fn(&(String, i32)) -> Option<Stamped<i64>> + '_ {
        move |key| {
            entries
                .iter()
                .find(|(k, _, _)| k == key)
                .map(|&(_, value, sampled_at)| Stamped { value, sampled_at })
        }
    }

    #[test]
    fn a_cached_head_younger_than_the_ttl_is_served_and_an_older_one_is_fetched() {
        let wanted = [head("orders", 0), head("orders", 1)];
        let cache = [
            (head("orders", 0), 500, 9_000),
            (head("orders", 1), 700, 1_000),
        ];

        let sorted = fresh_and_missing_heads(&wanted, cached_heads(&cache), 5_000, 10_000);

        assert_eq!(sorted.fresh, vec![(head("orders", 0), 500)]);
        assert_eq!(sorted.missing, vec![head("orders", 1)]);
    }

    #[test]
    fn a_head_sampled_exactly_one_ttl_ago_is_fetched_again() {
        let wanted = [head("orders", 0)];
        let cache = [(head("orders", 0), 500, 5_000)];

        let sorted = fresh_and_missing_heads(&wanted, cached_heads(&cache), 5_000, 10_000);

        assert_eq!(sorted.missing, vec![head("orders", 0)]);
    }

    #[test]
    fn a_head_never_cached_is_fetched() {
        let sorted =
            fresh_and_missing_heads(&[head("orders", 0)], cached_heads(&[]), 5_000, 10_000);

        assert!(sorted.fresh.is_empty());
        assert_eq!(sorted.missing, vec![head("orders", 0)]);
        assert_eq!(sorted.oldest_fresh_sample, None);
    }

    #[test]
    fn a_caller_that_accepts_no_age_gets_every_head_fetched_however_young_the_cache() {
        let wanted = [head("orders", 0)];
        let cache = [(head("orders", 0), 500, 9_999)];

        let sorted = fresh_and_missing_heads(&wanted, cached_heads(&cache), 0, 10_000);

        assert_eq!(sorted.missing, vec![head("orders", 0)]);
    }

    #[test]
    fn the_oldest_sample_among_the_served_heads_is_reported() {
        let wanted = [head("orders", 0), head("orders", 1)];
        let cache = [
            (head("orders", 0), 500, 9_000),
            (head("orders", 1), 700, 8_000),
        ];

        let sorted = fresh_and_missing_heads(&wanted, cached_heads(&cache), 5_000, 10_000);

        assert_eq!(sorted.oldest_fresh_sample, Some(8_000));
    }

    #[test]
    fn values_are_only_as_old_as_the_oldest_of_cache_and_fetch() {
        assert_eq!(
            oldest_sample_backing(Some(8_000), Some(10_000), 10_500),
            8_000
        );
        assert_eq!(oldest_sample_backing(None, Some(10_000), 10_500), 10_000);
        assert_eq!(oldest_sample_backing(Some(8_000), None, 10_500), 8_000);
        assert_eq!(oldest_sample_backing(None, None, 10_500), 10_500);
    }

    /// Owner ruling 2026-11-04: Kafka Streams' bookkeeping topics hide with
    /// Kafka's own. A suffix alone is not proof, so a topic counts only when
    /// Streams' fingerprint is on it: either its auto-generated operator
    /// name, or the application id (= its consumer group) as prefix. A
    /// leftover of an application whose group is gone stays visible —
    /// that is exactly when someone should see it.
    #[test]
    fn streams_internal_topics_need_the_operator_fingerprint_or_the_application_group() {
        let groups: std::collections::HashSet<&str> = ["shop-stream", "crm"].into_iter().collect();
        // auto-generated operator names, group or not
        assert!(is_streams_internal_topic(
            "x-KSTREAM-REDUCE-STATE-STORE-0000000003-changelog",
            &groups
        ));
        assert!(is_streams_internal_topic(
            "x-KTABLE-SUPPRESS-STATE-STORE-0000000006-changelog",
            &groups
        ));
        assert!(is_streams_internal_topic(
            "x-KSTREAM-KEY-SELECT-0000000012-repartition",
            &groups
        ));
        assert!(is_streams_internal_topic(
            "x-KTABLE-FK-JOIN-SUBSCRIPTION-REGISTRATION-0000000005-topic",
            &groups
        ));
        assert!(is_streams_internal_topic(
            "x-KTABLE-FK-JOIN-SUBSCRIPTION-RESPONSE-0000000009-topic",
            &groups
        ));
        // user-named stores: only with the application's group present
        assert!(is_streams_internal_topic(
            "shop-stream-billing-changelog",
            &groups
        ));
        assert!(is_streams_internal_topic(
            "shop-stream-billing-repartition",
            &groups
        ));
        assert!(!is_streams_internal_topic(
            "product-stream-billing-changelog",
            &groups
        ));
        // the group must be a whole prefix segment, and the suffix is required
        assert!(!is_streams_internal_topic(
            "crmabc-store-changelog",
            &groups
        ));
        assert!(!is_streams_internal_topic("crm-invoices", &groups));
        assert!(!is_streams_internal_topic(
            "crm-KSTREAM-AGGREGATE-STATE-STORE-0000000001",
            &groups
        ));
        // a human topic that merely ends like one
        assert!(!is_streams_internal_topic("orders-changelog", &groups));
        assert!(!is_streams_internal_topic("x-KSTREAM-changelog", &groups));
    }

    fn sasl_cluster(username: &str) -> crate::config::ClusterConfig {
        crate::config::ClusterConfig {
            name: "a".into(),
            bootstrap: "127.0.0.1:1".into(),
            sasl: Some(crate::config::SaslConfig {
                mechanism: crate::config::SaslMechanism::Plain,
                username: username.into(),
                password: "x".into(),
                tls: true,
            }),
            schema_registry: None,
            actions: Default::default(),
            broker_call_stats_ms: 0,
        }
    }

    #[test]
    fn key_access_names_the_sasl_user_and_passes_the_reported_operations_through() {
        let health = ClusterHealth {
            status: HealthStatus::Healthy,
            broker_count: Some(1),
            error: None,
            authorized_operations: Some(vec!["DESCRIBE".into(), "ALTER".into()]),
        };
        assert_eq!(
            KeyAccess::of(&sasl_cluster("svc-key"), &health),
            KeyAccess {
                username: Some("svc-key".into()),
                operations: Some(vec!["DESCRIBE".into(), "ALTER".into()]),
            }
        );
    }

    #[test]
    fn key_access_is_unknown_not_empty_when_the_broker_reports_no_operations() {
        let mut cfg = sasl_cluster("svc-key");
        cfg.sasl = None;
        let health = ClusterHealth {
            status: HealthStatus::Healthy,
            broker_count: Some(1),
            error: None,
            authorized_operations: None,
        };
        assert_eq!(
            KeyAccess::of(&cfg, &health),
            KeyAccess {
                username: None,
                operations: None,
            }
        );
    }

    /// Owner ruling 2026-08-17: groups that use Kafka's membership protocol
    /// only for coordination (schema registry's "sr", Connect's "connect")
    /// never commit offsets — they hide from the consumers page entirely.
    /// An EMPTY protocol type stays visible: that's a consumer group with
    /// no active members, exactly the lagging-dead-consumer case the page
    /// exists to surface.
    #[test]
    fn coordination_only_groups_are_not_consumer_groups() {
        assert!(is_consumer_group_protocol("consumer"));
        assert!(is_consumer_group_protocol(""));
        assert!(!is_consumer_group_protocol("sr"));
        assert!(!is_consumer_group_protocol("connect"));
    }

    /// Owner rulings 2026-08-19: a group holding an assignment for the topic
    /// is listed even with no committed offsets — it IS consuming, we just
    /// cannot know its position (auto.offset.reset, an explicit seek) until it
    /// commits, so its lag reads as undetermined rather than zero. And one
    /// group's failed offset lookup must never blank the whole tab: a group we
    /// know consumes the topic keeps its row with the reason attached, while a
    /// group whose relationship to the topic is unknown is disclosed
    /// separately instead of being listed or silently dropped.
    #[test]
    fn assigned_group_without_commits_is_listed_with_undetermined_lag() {
        let ins = inspection_of(
            "g",
            "Stable",
            &Classification::AssignedToTopic,
            Ok(vec![]),
            0,
        );
        let Inspection::Listed(row) = ins else {
            panic!("must be listed")
        };
        assert_eq!(row.total_lag, None);
        assert!(row.partitions.is_empty());
        assert_eq!(row.error, None);
    }

    #[test]
    fn assigned_group_with_commits_reports_summed_lag() {
        let ins = inspection_of(
            "g",
            "Stable",
            &Classification::AssignedToTopic,
            Ok(vec![lag(3), lag(4)]),
            0,
        );
        let Inspection::Listed(row) = ins else {
            panic!("must be listed")
        };
        assert_eq!(row.total_lag, Some(7));
        assert_eq!(row.partitions.len(), 2);
    }

    #[test]
    fn inspected_group_without_offsets_here_is_not_a_consumer_of_this_topic() {
        assert!(matches!(
            inspection_of("g", "Empty", &Classification::MustInspect, Ok(vec![]), 0),
            Inspection::Skipped
        ));
    }

    #[test]
    fn inspected_group_with_offsets_here_is_listed() {
        let ins = inspection_of(
            "g",
            "Empty",
            &Classification::MustInspect,
            Ok(vec![lag(5)]),
            0,
        );
        let Inspection::Listed(row) = ins else {
            panic!("must be listed")
        };
        assert_eq!(row.total_lag, Some(5));
    }

    // Owner ruling 2026-08-20: the same lower-bound rule as every other lag
    // total — the rows we read prove a floor, and the count says the real
    // number is higher.
    /// The listing is an enrichment, not a dependency: when it is absent —
    /// it failed, or the broker is too old to answer it — the roster must
    /// still serve what the legacy call knows rather than blanking the page.
    #[test]
    fn a_missing_listing_falls_back_to_what_the_legacy_call_said() {
        assert_eq!(
            resolved_state_and_type(None, "Stable"),
            ("Stable".to_string(), String::new()),
            "no listing: legacy state stands and no protocol is claimed"
        );
    }

    #[test]
    fn a_listing_overrides_the_legacy_state_and_names_the_protocol() {
        let listing = super::super::ffi::GroupListing {
            group_id: "g".into(),
            state: "Stable".into(),
            group_type: "Consumer".into(),
        };
        assert_eq!(
            resolved_state_and_type(Some(&listing), "Dead"),
            ("Stable".to_string(), "Consumer".to_string()),
            "the coordinator's word beats the classic describe's `Dead`"
        );
    }

    /// librdkafka has no enum value for the KIP-848 rebalance states, so a
    /// group mid-reconciliation arrives as `Unknown`. That is not an answer:
    /// the legacy state, stale as it may be, says more than nothing.
    #[test]
    fn an_unknown_listing_state_keeps_the_legacy_one() {
        let listing = super::super::ffi::GroupListing {
            group_id: "g".into(),
            state: "Unknown".into(),
            group_type: "Consumer".into(),
        };
        assert_eq!(
            resolved_state_and_type(Some(&listing), "Stable"),
            ("Stable".to_string(), "Consumer".to_string())
        );
    }

    /// Only a group we KNOW speaks the new protocol needs its coordinator
    /// asked. Everything else — classic, or a broker too old to name the
    /// protocol — is fully described by the batched legacy call, and asking
    /// per group there would be one request per group for nothing.
    #[test]
    fn only_a_known_new_protocol_group_needs_its_coordinator_asked() {
        assert!(needs_coordinator_describe("Consumer"));
        assert!(!needs_coordinator_describe("Classic"));
        assert!(
            !needs_coordinator_describe("Unknown"),
            "a pre-4.0 broker must not cost a describe per group"
        );
        assert!(
            !needs_coordinator_describe(""),
            "nor must a broker that says nothing at all"
        );
    }

    #[test]
    fn a_partial_topic_total_is_stated_as_a_bound_not_withheld() {
        let ins = inspection_of(
            "g",
            "Stable",
            &Classification::AssignedToTopic,
            Ok(vec![lag(3), lag(4)]),
            1,
        );
        let Inspection::Listed(row) = ins else {
            panic!("must be listed")
        };
        assert_eq!(row.total_lag, Some(7));
        assert_eq!(row.unreadable_partitions, 1);
        assert_eq!(
            row.error, None,
            "an unread partition is not an error, it is a bound"
        );
    }

    // It committed here, so it consumes this topic: dropping it because every
    // one of those partitions failed to read would hide a real consumer.
    #[test]
    fn a_group_whose_every_partition_here_is_unreadable_is_still_listed() {
        let ins = inspection_of("g", "Empty", &Classification::MustInspect, Ok(vec![]), 2);
        let Inspection::Listed(row) = ins else {
            panic!("a consumer of this topic stays listed")
        };
        assert_eq!(row.total_lag, None);
        assert_eq!(row.unreadable_partitions, 2);
    }

    #[test]
    fn a_known_consumers_failed_lookup_keeps_its_row_and_says_why() {
        let ins = inspection_of(
            "g",
            "Stable",
            &Classification::AssignedToTopic,
            Err("Broker: Not coordinator".into()),
            0,
        );
        let Inspection::Listed(row) = ins else {
            panic!("a known consumer stays listed")
        };
        assert_eq!(row.total_lag, None);
        assert_eq!(row.error.as_deref(), Some("Broker: Not coordinator"));
    }

    #[test]
    fn an_unknown_groups_failed_lookup_is_disclosed_not_listed() {
        let ins = inspection_of(
            "g",
            "Empty",
            &Classification::MustInspect,
            Err("Broker: Not coordinator".into()),
            0,
        );
        let Inspection::Unchecked(u) = ins else {
            panic!("must be disclosed as unchecked")
        };
        assert_eq!(u.group_id, "g");
        assert_eq!(u.error, "Broker: Not coordinator");
    }

    /// The UI sentence already says what failed; the internal operation name
    /// `from_kafka` interpolates must not show up inside the reason.
    #[test]
    fn lag_error_reason_drops_the_internal_operation_name() {
        let err = ApiError::kafka("c", "fetch committed offsets: Broker: Not coordinator");
        assert_eq!(lag_error_reason(&err), "Broker: Not coordinator");
        let plain = ApiError::kafka("c", "everything is on fire");
        assert_eq!(lag_error_reason(&plain), "everything is on fire");
    }

    fn lag(l: i64) -> PartitionLag {
        PartitionLag {
            topic: "t".into(),
            partition: 0,
            committed_offset: 1,
            end_offset: 1 + l,
            lag: l,
        }
    }

    /// Owner ruling 2026-08-18: the overview's top-topics table ranks by
    /// partition count (free from the one metadata call) instead of message
    /// estimates (O(partitions) watermark calls) — revisit when librdkafka
    /// ships DescribeLogDirs (confluentinc/librdkafka#5333) and real sizes
    /// become available.
    #[test]
    fn top_topics_ranked_by_partitions_internal_excluded_capped_at_ten() {
        let mut input: Vec<(String, usize)> =
            (0..12).map(|i| (format!("t-{i:02}"), i + 1)).collect();
        input.push(("__consumer_offsets".into(), 50));
        input.push(("_schemas".into(), 50));
        input.push(("t-tie".into(), 12));
        let top = top_topics_by_partitions(input.iter().map(|(n, p)| (n.as_str(), *p)));
        assert_eq!(top.len(), 10);
        assert_eq!(top[0].name, "t-11");
        assert_eq!(top[0].partitions, 12);
        assert_eq!(top[1].name, "t-tie"); // tie broken by name, after t-11
        assert!(
            top.iter()
                .all(|t| !t.name.starts_with("__") && t.name != "_schemas")
        );
    }

    /// Owner ruling 2026-08-17: `_schemas` (the schema registry's storage
    /// topic) is formally not internal but effectively is — it hides with
    /// the `__`-prefixed ones. Other single-underscore names stay visible.
    #[test]
    fn schema_registry_storage_topic_counts_as_internal() {
        assert!(is_internal_topic("__consumer_offsets"));
        assert!(is_internal_topic("_schemas"));
        assert!(!is_internal_topic("_my_topic"));
        assert!(!is_internal_topic("demo-orders"));
    }
}
