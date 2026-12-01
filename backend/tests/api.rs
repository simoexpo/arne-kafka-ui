mod support;

use arne::api::app;
use arne::cluster::{ClusterHandle, HealthStatus};
use arne::config::Limits;
use axum::http::StatusCode;
use serde_json::json;
use std::sync::Arc;
use support::*;
use tower::ServiceExt;

#[tokio::test]
async fn clusters_endpoint_reports_health_per_cluster() {
    let bootstrap = start_kafka().await;
    // second cluster points at a closed port → must show unreachable without breaking the healthy one
    let state = state_for(&bootstrap, vec![cluster_cfg("dead", "localhost:1")]);
    let (status, body) = get_json(app(state), "/api/clusters").await;
    assert_eq!(status, 200);
    let clusters = body["clusters"].as_array().unwrap();
    assert_eq!(clusters.len(), 2);
    assert_eq!(clusters[0]["name"], "test");
    assert_eq!(clusters[0]["status"], "healthy");
    assert!(clusters[0]["broker_count"].as_u64().unwrap() >= 1);
    assert_eq!(clusters[1]["name"], "dead");
    assert_eq!(clusters[1]["status"], "unreachable");
    assert!(clusters[1]["error"].is_string());
    // Every reading states when it was sampled (owner ruling 2026-08-25:
    // the endpoint may serve a cached reading, so its age must be visible).
    assert!(clusters[0]["as_of"].as_i64().unwrap() > 0);
    assert!(clusters[1]["as_of"].as_i64().unwrap() > 0);
    // The build identifies itself with `git describe` output baked in at build
    // time. A build that was not given one (this test binary, a bare `cargo
    // run`) says null — never an invented version.
    assert!(body["version"].is_null());
}

/// Stale-while-revalidate, end to end: a stale cached reading is served
/// instantly (with its own age), and the background refresh has landed by a
/// later poll — the sidebar's next tick sees the truth without any request
/// ever having waited on a probe.
#[tokio::test]
async fn clusters_endpoint_serves_stale_instantly_and_refreshes_behind_it() {
    use arne::cluster::{ClusterHealth, HealthStatus};

    let bootstrap = start_kafka().await;
    let state = state_for(&bootstrap, vec![]);
    // Seed a long-stale WRONG reading on a healthy cluster: the endpoint
    // must serve it as-is (honestly aged), not block to correct it inline.
    let handle = state.registry.get("test").unwrap();
    let seeded_at = 1_000_000; // absurdly old
    handle.health_snapshot.put(
        ClusterHealth {
            status: HealthStatus::Unreachable,
            broker_count: None,
            error: Some("seeded".into()),
            authorized_operations: None,
        },
        seeded_at,
    );

    let app1 = app(state.clone());
    let t0 = std::time::Instant::now();
    let (status, body) = get_json(app1, "/api/clusters").await;
    assert_eq!(status, 200);
    assert!(
        t0.elapsed() < std::time::Duration::from_millis(500),
        "stale reading must be served without probing inline: took {:?}",
        t0.elapsed()
    );
    assert_eq!(
        body["clusters"][0]["status"], "unreachable",
        "the stale reading, served as-is"
    );
    assert_eq!(
        body["clusters"][0]["as_of"].as_i64().unwrap(),
        seeded_at,
        "aged honestly"
    );

    // The background refresh corrects it — visible to a later poll.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let (_, body) = get_json(app(state.clone()), "/api/clusters").await;
        if body["clusters"][0]["status"] == "healthy" {
            assert!(body["clusters"][0]["as_of"].as_i64().unwrap() > seeded_at);
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "background refresh never landed"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// Two unreachable clusters: sequential health checks cost ~2x HEALTH_TIMEOUT,
/// parallel ~1x. The bound sits between the two (a failure bound, not a
/// green-path sleep) — proves `/api/clusters` fans health checks out instead
/// of awaiting them one at a time.
#[tokio::test]
async fn clusters_health_checks_run_in_parallel() {
    let state = state_for("127.0.0.1:1", vec![cluster_cfg("dead-2", "127.0.0.1:2")]);
    let started = std::time::Instant::now();
    let (status, body) = get_json(app(state), "/api/clusters").await;
    let elapsed = started.elapsed();
    assert_eq!(status, StatusCode::OK);
    let clusters = body["clusters"].as_array().unwrap();
    assert_eq!(clusters.len(), 2);
    assert!(clusters.iter().all(|c| c["status"] == "unreachable"));
    assert!(
        elapsed < std::time::Duration::from_millis(8_000),
        "health checks must fan out in parallel, took {elapsed:?}"
    );
}

/// Owner ruling 2026-08-18: the topics inventory is a single metadata call —
/// no message estimates (they cost one watermark round trip per partition;
/// counts return as real sizes when librdkafka ships DescribeLogDirs,
/// confluentinc/librdkafka#5333). ISR is the worst partition's in-sync
/// replica count: equal to RF means healthy.
#[tokio::test]
async fn topics_inventory_lists_topic_with_isr_and_no_estimates() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "inv-topic", 3).await;
    let state = state_for(&bootstrap, vec![]);
    let (status, body) = get_json(app(state), "/api/clusters/test/topics").await;
    assert_eq!(status, 200);
    let topics = body["topics"].as_array().unwrap();
    let t = topics
        .iter()
        .find(|t| t["name"] == "inv-topic")
        .expect("topic listed");
    assert_eq!(t["partitions"], 3);
    assert_eq!(t["replication_factor"], 1);
    assert_eq!(t["isr"], 1);
    assert_eq!(t["internal"], false);
    assert!(
        t.get("message_estimate").is_none(),
        "estimates are gone from the inventory"
    );
    assert!(body["as_of"].as_i64().unwrap() > 0);
}

#[tokio::test]
async fn topics_inventory_lists_internal_topics() {
    let bootstrap = start_kafka().await;
    // force __consumer_offsets into existence via a real committed offset,
    // rather than relying on another test having already created it
    create_topic(&bootstrap, "inv-internal-topic", 1).await;
    produce(&bootstrap, "inv-internal-topic", 1).await;
    consume_and_commit(&bootstrap, "inv-internal-topic", "inv-internal-group", 1).await;
    let state = state_for(&bootstrap, vec![]);
    let (status, body) = get_json(app(state), "/api/clusters/test/topics").await;
    assert_eq!(status, 200);
    let topics = body["topics"].as_array().unwrap();
    let t = topics
        .iter()
        .find(|t| t["name"] == "__consumer_offsets")
        .expect("__consumer_offsets topic listed");
    assert_eq!(t["internal"], true);
}

#[tokio::test]
async fn topic_detail_shows_partitions_offsets_and_configs() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "detail-topic", 2).await;
    produce(&bootstrap, "detail-topic", 5).await;
    let state = state_for(&bootstrap, vec![]);
    let (status, body) = get_json(app(state), "/api/clusters/test/topics/detail-topic").await;
    assert_eq!(status, 200);
    assert_eq!(body["name"], "detail-topic");
    let parts = body["partitions"].as_array().unwrap();
    assert_eq!(parts.len(), 2);
    let total: i64 = parts
        .iter()
        .map(|p| p["end_offset"].as_i64().unwrap() - p["start_offset"].as_i64().unwrap())
        .sum();
    assert_eq!(total, 5);
    assert!(parts[0]["leader"].as_i64().is_some());
    assert!(!parts[0]["isr"].as_array().unwrap().is_empty());
    let configs = body["configs"].as_array().unwrap();
    assert!(
        configs.iter().any(|c| c["name"] == "retention.ms"),
        "expected retention.ms in configs"
    );
    let retention = configs
        .iter()
        .find(|c| c["name"] == "retention.ms")
        .unwrap();
    assert!(
        retention["value"].is_string(),
        "a config carries its value: {retention}"
    );
    assert!(
        retention["is_default"].is_boolean(),
        "and whether it is the broker default: {retention}"
    );
}

#[tokio::test]
async fn topic_detail_reports_what_the_key_may_do_on_the_topic() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "acl-topic", 1).await;
    let state = state_for(&bootstrap, vec![]);
    let (status, body) = get_json(app(state), "/api/clusters/test/topics/acl-topic").await;
    assert_eq!(status, 200);
    let ops: Vec<&str> = body["authorized_operations"]
        .as_array()
        .unwrap_or_else(|| panic!("operations reported by the broker's authorizer: {body}"))
        .iter()
        .map(|o| o.as_str().unwrap())
        .collect();
    assert!(ops.contains(&"READ"), "a super user may read: {ops:?}");
    assert!(ops.contains(&"WRITE"), "a super user may write: {ops:?}");
}

/// Regression: `describe_configs` inside `topic_detail` must carry the same
/// explicit ADMIN_TIMEOUT as every other Kafka call. Without it, librdkafka's
/// default request timeout (~60s) applies, so a dead broker makes this
/// endpoint stall far longer than any other admin call and far longer than
/// the frontend's own 15s timeout — which then misreports "backend
/// unreachable" instead of a Kafka-side timeout/error.
#[tokio::test]
async fn topic_detail_on_dead_cluster_fails_fast() {
    let bootstrap = start_kafka().await;
    let state = state_for(&bootstrap, vec![cluster_cfg("dead", "localhost:1")]);
    let start = std::time::Instant::now();
    let (status, body) = get_json(app(state), "/api/clusters/dead/topics/some-topic").await;
    let elapsed = start.elapsed();
    assert!(
        elapsed < std::time::Duration::from_millis(15_000),
        "topic_detail on a dead cluster must fail within the same ADMIN_TIMEOUT bound as \
         other admin calls (< 15s), took {elapsed:?}: body={body}"
    );
    assert!(
        status == StatusCode::BAD_GATEWAY || status == StatusCode::GATEWAY_TIMEOUT,
        "expected 502 or 504, got {status}: body={body}"
    );
    assert!(
        body["code"] == "kafka_error" || body["code"] == "kafka_timeout",
        "expected kafka_error or kafka_timeout, got: {body}"
    );
}

#[tokio::test]
async fn unknown_topic_detail_is_404() {
    let bootstrap = start_kafka().await;
    let state = state_for(&bootstrap, vec![]);
    let (status, body) = get_json(app(state), "/api/clusters/test/topics/ghost-topic").await;
    assert_eq!(status, 404);
    assert_eq!(body["code"], "topic_not_found");
}

/// The legacy group-list path reports a KIP-848 group as `Dead` with no
/// members while it is Stable and consuming — a live group rendered as dead.
/// The coordinator-side describe is the only thing that tells the truth, so
/// this pins the case the binding exists for.
#[tokio::test]
async fn group_detail_reports_what_the_key_may_do_on_the_group() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "acl-group-topic", 1).await;
    produce(&bootstrap, "acl-group-topic", 3).await;
    let _live = spawn_live_consumer(&bootstrap, "acl-group-topic", "acl-group");
    let state = state_for(&bootstrap, vec![]);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let body = loop {
        let (_, body) = get_json(app(state.clone()), "/api/clusters/test/groups/acl-group").await;
        if body["state"] == "Stable" {
            break body;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "acl-group never became stable: {body}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    };
    let ops: Vec<&str> = body["authorized_operations"]
        .as_array()
        .unwrap_or_else(|| panic!("operations reported by the broker's authorizer: {body}"))
        .iter()
        .map(|o| o.as_str().unwrap())
        .collect();
    assert!(
        ops.contains(&"READ"),
        "a super user may read the group: {ops:?}"
    );
    assert!(
        ops.contains(&"DESCRIBE"),
        "a super user may describe the group: {ops:?}"
    );
}

#[tokio::test]
async fn group_detail_tells_the_truth_about_a_new_protocol_group() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "next-topic", 1).await;
    produce(&bootstrap, "next-topic", 5).await;
    let _live = spawn_live_next_protocol_consumer(&bootstrap, "next-topic", "next-group");
    let state = state_for(&bootstrap, vec![]);

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let body = loop {
        let (_, body) = get_json(app(state.clone()), "/api/clusters/test/groups/next-group").await;
        if body["state"] == "Stable" && !body["members"].as_array().is_none_or(|m| m.is_empty()) {
            break body;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "next-group never reported as a stable consumer: {body}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    };

    assert_eq!(
        body["group_type"], "Consumer",
        "the group speaks the KIP-848 protocol: {body}"
    );

    // The count the list cannot take from the roster is fetched for the rows
    // on screen only — the same page-scoped batch that carries their lag.
    let (_, page) = get_json(
        app(state.clone()),
        "/api/clusters/test/group-lag?groups=next-group",
    )
    .await;
    let row = &page["groups"][0];
    assert_eq!(
        row["member_count"], 1,
        "the visible row learns its member count: {page}"
    );

    // The LIST must agree with the detail page. The legacy describe reports
    // these groups as Dead with no members, so the list reads its state from
    // the modern listing instead of asserting something it cannot know.
    let (_, list) = get_json(app(state.clone()), "/api/clusters/test/groups").await;
    let listed = list["groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["group_id"] == "next-group")
        .unwrap_or_else(|| panic!("the group is listed: {list}"));
    assert_eq!(
        listed["state"], "Stable",
        "the list agrees with the coordinator: {listed}"
    );
    assert_eq!(
        listed["group_type"], "Consumer",
        "and names the protocol: {listed}"
    );
    let member = &body["members"][0];
    assert!(
        !member["client_id"].as_str().unwrap_or("").is_empty(),
        "member has a client id: {body}"
    );
    // The blob is empty on this protocol: only the coordinator knows this.
    let assigned = member["assigned"].as_array().expect("assignment stated");
    assert_eq!(
        assigned[0]["topic"], "next-topic",
        "the member owns the topic it consumes: {body}"
    );
    assert_eq!(
        assigned[0]["partitions"],
        serde_json::json!([0]),
        "owning the only partition: {body}"
    );
}

/// The activity tab classifies groups from their member assignments. A
/// KIP-848 group carries no assignment blob, so without a coordinator-side
/// describe it is unclassifiable: the tab has to fail open, OffsetFetch it,
/// and then shows it as a consumer of a topic it left. This pins both halves —
/// it must vanish from the old topic, and cost no offset read to establish it.
#[tokio::test]
async fn a_new_protocol_group_that_moved_topics_leaves_its_old_tab() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "kn-a", 1).await;
    create_topic(&bootstrap, "kn-b", 1).await;
    produce(&bootstrap, "kn-a", 4).await;
    produce(&bootstrap, "kn-b", 4).await;
    // history: committed on kn-a, then gone
    {
        let _past = spawn_live_next_protocol_consumer(&bootstrap, "kn-a", "kn-mv");
        let state = state_for(&bootstrap, vec![]);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            let (_, body) = get_json(app(state.clone()), "/api/clusters/test/groups/kn-mv").await;
            if body["partitions"]
                .as_array()
                .is_some_and(|ps| ps.iter().any(|p| p["topic"] == "kn-a"))
            {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "kn-mv never committed on kn-a: {body}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }
    }
    // present: the same group consumes kn-b only
    let _live = spawn_live_next_protocol_consumer(&bootstrap, "kn-b", "kn-mv");
    let state = state_for(&bootstrap, vec![]);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let (_, body) = get_json(app(state.clone()), "/api/clusters/test/groups/kn-mv").await;
        let on_b = body["members"].as_array().is_some_and(|ms| {
            ms.iter().any(|m| {
                m["assigned"]
                    .as_array()
                    .is_some_and(|a| a.iter().any(|t| t["topic"] == "kn-b"))
            })
        });
        if on_b {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "kn-mv never took kn-b: {body}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }

    let before = handle_of(&state).offset_fetch_count("*", "kn-mv");
    let (status, body) = get_json(
        app(state.clone()),
        "/api/clusters/test/topics/kn-a/consumers",
    )
    .await;
    assert_eq!(status, 200);
    assert!(
        !body["groups"]
            .as_array()
            .unwrap()
            .iter()
            .any(|g| g["group_id"] == "kn-mv"),
        "a group assigned elsewhere must not appear on its old topic: {body}"
    );
    assert!(
        body["unchecked"].as_array().unwrap().is_empty(),
        "and it is not 'unchecked' either — the coordinator said where it is: {body}"
    );
    assert_eq!(
        handle_of(&state).offset_fetch_count("*", "kn-mv"),
        before,
        "classifying it must cost no offset read"
    );

    // and it IS a consumer of the topic it moved to
    let (_, body) = get_json(app(state), "/api/clusters/test/topics/kn-b/consumers").await;
    assert!(
        body["groups"]
            .as_array()
            .unwrap()
            .iter()
            .any(|g| g["group_id"] == "kn-mv"),
        "it consumes kn-b: {body}"
    );
}

/// librdkafka counts every request it sends, per broker and per API. Exposing
/// those counts turns this project's cost claims into assertions: this one
/// pins that a group's page describes its coordinator instead of asking every
/// broker for the whole group list, which is what it used to do.
#[tokio::test]
async fn a_group_page_asks_its_coordinator_and_never_enumerates_the_brokers() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "bc-topic", 1).await;
    produce(&bootstrap, "bc-topic", 3).await;
    consume_and_commit(&bootstrap, "bc-topic", "bc-group", 2).await;
    let state = state_with_call_stats(&bootstrap);

    let before = broker_calls(&state).await;
    let (status, _) = get_json(app(state.clone()), "/api/clusters/test/groups/bc-group").await;
    assert_eq!(status, 200);
    let delta = calls_since(&state, &before).await;

    assert_eq!(
        delta.get("ListGroups").copied().unwrap_or(0),
        0,
        "no per-broker group-list fan-out for one group's page: {delta:?}"
    );
    // Every call Arne makes is on one observable client, so the describe it
    // DID send is counted too — the page's whole cost, not half of it.
    assert!(
        delta.get("ConsumerGroupDescribe").copied().unwrap_or(0)
            + delta.get("DescribeGroups").copied().unwrap_or(0)
            >= 1,
        "the coordinator describe is accounted for: {delta:?}"
    );
    assert!(
        delta.get("OffsetFetch").copied().unwrap_or(0) >= 1,
        "and so are the committed offsets behind its lag: {delta:?}"
    );

    // Positive control: an absence proves nothing if the instrument reads
    // nothing. The LIST does enumerate — that is its job — and the same tally
    // sees it, so the assertions above are about this page, not about a dead
    // counter. This also pins the list's shape: one enumeration and one
    // describe per broker, and no per-group describe.
    let before = broker_calls(&state).await;
    let (status, _) = get_json(app(state.clone()), "/api/clusters/test/groups").await;
    assert_eq!(status, 200);
    let delta = calls_since(&state, &before).await;
    assert!(
        delta.get("ListGroups").copied().unwrap_or(0) >= 1,
        "the list enumerates: {delta:?}"
    );
    assert!(
        delta.get("DescribeGroups").copied().unwrap_or(0) >= 1,
        "and describes in one batch: {delta:?}"
    );
}

/// A topic list is `O(topics)` of highly repetitive JSON — the one response
/// whose SIZE grows with the cluster. It is compressed on the wire when the
/// caller accepts it; a big cluster's ~1MB payload is mostly field names.
#[tokio::test]
async fn large_json_responses_are_compressed_but_streams_are_not() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "gz-topic", 3).await;
    let state = state_for(&bootstrap, vec![]);

    let plain = get_bytes(app(state.clone()), "/api/clusters/test/topics", None).await;
    let (headers, gzipped) = get_with_headers(
        app(state.clone()),
        "/api/clusters/test/topics",
        Some("gzip"),
    )
    .await;
    assert_eq!(
        headers.get("content-encoding").map(|v| v.to_str().unwrap()),
        Some("gzip"),
        "the topic list is compressed for a caller that accepts it"
    );
    assert!(
        gzipped.len() < plain.len(),
        "and it is actually smaller: {} vs {} bytes",
        gzipped.len(),
        plain.len()
    );

    // A live stream must NOT be compressed: an encoder buffers, and a tail
    // that arrives in batches minutes late is not a live tail.
    let (headers, _) = get_with_headers(
        app(state),
        "/api/clusters/test/topics/gz-topic/tail",
        Some("gzip"),
    )
    .await;
    assert!(
        headers.get("content-encoding").is_none(),
        "an event stream stays uncompressed: {headers:?}"
    );
}

/// The caching design's central promise, asserted against what librdkafka
/// says it sent rather than against a reading of the code: a second look
/// inside the freshness window costs the brokers NOTHING, however many
/// viewers or tabs ask, and views that share a snapshot share its cost.
///
/// Until the call counters existed this could only be checked by hand — any
/// wall-clock assertion raced the shared test broker.
#[tokio::test]
async fn a_second_look_inside_the_window_costs_the_brokers_nothing() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "tier-topic", 1).await;
    produce(&bootstrap, "tier-topic", 3).await;
    consume_and_commit(&bootstrap, "tier-topic", "tier-group", 2).await;
    let state = state_with_call_stats(&bootstrap);

    // Cold: the topic list must actually ask — for the topics, and for the
    // group roster its Streams-internal rule reads.
    let before = broker_calls(&state).await;
    get_json(app(state.clone()), "/api/clusters/test/topics").await;
    let cold = calls_since(&state, &before).await;
    assert!(
        cold.get("Metadata").copied().unwrap_or(0) >= 1,
        "a cold topic list asks: {cold:?}"
    );
    assert!(
        cold.get("ListGroups").copied().unwrap_or(0) >= 1,
        "a cold topic list reads the roster once: {cold:?}"
    );

    // Warm: five more viewers of the same page, still inside the window.
    let before = broker_calls(&state).await;
    for _ in 0..5 {
        get_json(app(state.clone()), "/api/clusters/test/topics").await;
    }
    let warm = calls_since(&state, &before).await;
    assert!(warm.is_empty(), "five more viewers cost nothing: {warm:?}");

    // The topic list, the consumers list and a topic's activity tab read
    // ONE roster: the consumers list rides the one the topic list warmed.
    let before = broker_calls(&state).await;
    get_json(app(state.clone()), "/api/clusters/test/groups").await;
    let listed = calls_since(&state, &before).await;
    assert_eq!(
        listed.get("ListGroups").copied().unwrap_or(0),
        0,
        "the group list shares the roster the topic list read: {listed:?}"
    );

    let before = broker_calls(&state).await;
    get_json(
        app(state.clone()),
        "/api/clusters/test/topics/tier-topic/consumers",
    )
    .await;
    let tab = calls_since(&state, &before).await;
    assert_eq!(
        tab.get("ListGroups").copied().unwrap_or(0),
        0,
        "the activity tab rode the list's roster: {tab:?}"
    );
    assert_eq!(
        tab.get("DescribeGroups").copied().unwrap_or(0),
        0,
        "and its describe too: {tab:?}"
    );

    // A group's own page rides the lag the tab just sampled.
    let before = broker_calls(&state).await;
    get_json(app(state.clone()), "/api/clusters/test/groups/tier-group").await;
    let page = calls_since(&state, &before).await;
    assert_eq!(
        page.get("OffsetFetch").copied().unwrap_or(0),
        0,
        "the group page rode the tab's committed offsets: {page:?}"
    );
}

#[tokio::test]
async fn groups_list_and_detail_report_lag() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "lag-topic", 1).await;
    produce(&bootstrap, "lag-topic", 10).await;
    consume_and_commit(&bootstrap, "lag-topic", "lag-group", 4).await;
    let state = state_for(&bootstrap, vec![]);

    let (status, body) = get_json(app(state.clone()), "/api/clusters/test/groups").await;
    assert_eq!(status, 200);
    body["groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["group_id"] == "lag-group")
        .expect("group listed");
    // lag comes from the scoped endpoint now, for the rows a viewer can see
    let (status, body) = get_json(
        app(state.clone()),
        "/api/clusters/test/group-lag?groups=lag-group",
    )
    .await;
    assert_eq!(status, 200);
    let g = body["groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["group_id"] == "lag-group")
        .expect("lag reported");
    assert_eq!(g["total_lag"], 6); // 10 produced - 4 committed

    let (status, body) = get_json(app(state), "/api/clusters/test/groups/lag-group").await;
    assert_eq!(status, 200);
    assert_eq!(body["group_id"], "lag-group");
    // a healthy group hides nothing, so its total is stateable
    assert_eq!(
        body["unreadable_partitions"], 0,
        "every partition's head was read: {body}"
    );
    let parts = body["partitions"].as_array().unwrap();
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0]["topic"], "lag-topic");
    assert_eq!(parts[0]["committed_offset"], 4);
    assert_eq!(parts[0]["end_offset"], 10);
    assert_eq!(parts[0]["lag"], 6);
}

#[tokio::test]
async fn topic_consumers_lists_groups_reading_the_topic() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "tc-topic", 1).await;
    create_topic(&bootstrap, "tc-other", 1).await;
    produce(&bootstrap, "tc-topic", 6).await;
    produce(&bootstrap, "tc-other", 3).await;
    consume_and_commit(&bootstrap, "tc-topic", "tc-group", 6).await;
    consume_and_commit(&bootstrap, "tc-other", "tc-other-group", 3).await;
    let state = state_for(&bootstrap, vec![]);
    let (status, body) = get_json(app(state), "/api/clusters/test/topics/tc-topic/consumers").await;
    assert_eq!(status, 200);
    let groups = body["groups"].as_array().unwrap();
    assert!(groups.iter().any(|g| g["group_id"] == "tc-group"));
    assert!(
        !groups.iter().any(|g| g["group_id"] == "tc-other-group"),
        "unrelated group must not appear"
    );
    let g = groups.iter().find(|g| g["group_id"] == "tc-group").unwrap();
    assert_eq!(g["total_lag"], 0);
}

/// Two groups reading one topic both appear, each with its own lag — the
/// per-group sampling must not make them shadow each other.
#[tokio::test]
async fn topic_consumers_lists_every_group_reading_the_topic() {
    let bootstrap = start_kafka().await;
    let topic = "fanin-topic";
    create_topic(&bootstrap, topic, 1).await;
    produce(&bootstrap, topic, 10).await;
    consume_and_commit(&bootstrap, topic, "fanin-group-a", 3).await;
    consume_and_commit(&bootstrap, topic, "fanin-group-b", 5).await;
    let state = state_for(&bootstrap, vec![]);

    let (status, body) = get_json(
        app(state),
        &format!("/api/clusters/test/topics/{topic}/consumers"),
    )
    .await;
    assert_eq!(status, 200);
    let groups = body["groups"].as_array().unwrap();
    assert!(groups.iter().any(|g| g["group_id"] == "fanin-group-a"));
    assert!(groups.iter().any(|g| g["group_id"] == "fanin-group-b"));

    // This path needs no topic metadata at all any more: a group's lag comes
    // from the partitions IT committed on.
    //
    // Watermark fan-in is no longer a per-request guarantee: each group's lag
    // is a commits/heads pair sampled together, so groups share heads only
    // through the shared cache's 2s window. Usually that is still one batch per
    // request, but it is timing-dependent by construction — the sharing itself
    // is pinned deterministically in
    // `watermarks_are_shared_across_requests_not_refetched`.
}

#[tokio::test]
async fn topic_consumers_answers_running_and_stopped_groups_separately() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "split-topic", 1).await;
    produce(&bootstrap, "split-topic", 6).await;
    consume_and_commit(&bootstrap, "split-topic", "split-stopped", 2).await;
    let _live = spawn_live_consumer(&bootstrap, "split-topic", "split-live");
    let state = state_for(&bootstrap, vec![]);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        let (_, body) = get_json(app(state.clone()), "/api/clusters/test/groups/split-live").await;
        if body["state"] == "Stable" {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "live consumer never joined"
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    let ids = |body: &serde_json::Value| -> Vec<String> {
        body["groups"]
            .as_array()
            .unwrap()
            .iter()
            .map(|g| g["group_id"].as_str().unwrap().to_string())
            .collect()
    };

    let (status, running) = get_json(
        app(state.clone()),
        "/api/clusters/test/topics/split-topic/consumers?groups=running",
    )
    .await;

    assert_eq!(status, 200);
    assert!(ids(&running).contains(&"split-live".to_string()));
    assert!(!ids(&running).contains(&"split-stopped".to_string()));
    assert!(running["not_running_groups_on_cluster"].as_u64().unwrap() >= 1);
    assert!(running["roster_as_of"].as_i64().unwrap() > 0);
    assert_eq!(
        handle_of(&state).offset_fetch_count("*", "split-stopped"),
        0,
        "the running half never asks about a stopped group"
    );

    let (status, not_running) = get_json(
        app(state.clone()),
        "/api/clusters/test/topics/split-topic/consumers?groups=not_running",
    )
    .await;

    assert_eq!(status, 200);
    assert!(ids(&not_running).contains(&"split-stopped".to_string()));
    assert!(!ids(&not_running).contains(&"split-live".to_string()));
    assert!(
        not_running["roster_as_of"].as_i64().unwrap() >= running["roster_as_of"].as_i64().unwrap()
    );
}

#[tokio::test]
async fn topic_consumers_refuses_a_half_it_does_not_know() {
    let bootstrap = start_kafka().await;
    let state = state_for(&bootstrap, vec![]);

    let (status, body) = get_json(
        app(state),
        "/api/clusters/test/topics/any-topic/consumers?groups=sleeping",
    )
    .await;

    assert_eq!(status, 400);
    assert_eq!(body["code"], "bad_request");
}

/// Owner ruling 2026-08-19: a live group whose members are all assigned to
/// OTHER topics has ended its relationship with this topic — its residual
/// committed offsets stay visible on the group's own detail page, but the
/// topic's consumers tab no longer lists it, and (the point of the whole
/// change) no longer pays an OffsetFetch for it on every poll.
#[tokio::test]
async fn topic_consumers_skips_live_groups_that_moved_to_another_topic() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "mv-a", 1).await;
    create_topic(&bootstrap, "mv-b", 1).await;
    produce(&bootstrap, "mv-a", 4).await;
    produce(&bootstrap, "mv-b", 4).await;
    // history: the group once consumed mv-a and left offsets there
    consume_and_commit(&bootstrap, "mv-a", "mv-group", 4).await;
    // present: the same group lives on, subscribed to mv-b only
    let _live = spawn_live_consumer(&bootstrap, "mv-b", "mv-group");

    let state = state_for(&bootstrap, vec![]);
    // Wait until the live member is assigned and has committed on mv-b. This
    // polls the GROUP DETAIL endpoint on purpose: the consumers tab answers
    // from the age-tiered cache, so polling it here would keep re-reading the
    // first (not-yet-joined) snapshot until its tier expired.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        let (_, body) = get_json(app(state.clone()), "/api/clusters/test/groups/mv-group").await;
        let committed_on_b = body["state"] == "Stable"
            && body["partitions"]
                .as_array()
                .is_some_and(|ps| ps.iter().any(|p| p["topic"] == "mv-b"));
        if committed_on_b {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "mv-group never became a stable consumer of mv-b: {body}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }

    // The coordinator names the group's protocol, so the page can say why a
    // group shows what it shows instead of guessing.
    let (_, body) = get_json(app(state.clone()), "/api/clusters/test/groups/mv-group").await;
    assert_eq!(
        body["group_type"], "Classic",
        "a legacy consumer speaks the classic protocol: {body}"
    );
    assert_eq!(
        body["state"], "Stable",
        "the live member keeps the group stable: {body}"
    );
    let hosts: Vec<_> = body["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["client_host"].as_str().unwrap_or("").to_string())
        .collect();
    assert!(
        hosts.iter().all(|h| !h.is_empty()),
        "every member reports a host: {body}"
    );

    // Each live member reports the partitions it actually owns, straight from
    // the coordinator — right for the classic and the KIP-848 protocol alike.
    let (_, body) = get_json(app(state.clone()), "/api/clusters/test/groups/mv-group").await;
    let members = body["members"].as_array().expect("members on the wire");
    let owned: Vec<_> = members
        .iter()
        .flat_map(|m| {
            m["assigned"]
                .as_array()
                .expect("assignment on the wire")
                .iter()
        })
        .map(|a| {
            (
                a["topic"].as_str().unwrap().to_string(),
                a["partitions"].as_array().unwrap().len(),
            )
        })
        .collect();
    assert_eq!(
        owned,
        vec![("mv-b".to_string(), 1)],
        "the live member owns mv-b's only partition: {body}"
    );

    // The assignor the group negotiated, straight off the same describe call
    // that yields its members — no extra broker request for it.
    let (_, body) = get_json(app(state.clone()), "/api/clusters/test/groups/mv-group").await;
    let strategy = body["assignment_strategy"]
        .as_str()
        .expect("strategy is on the wire");
    assert!(
        !strategy.is_empty(),
        "a stable group negotiated an assignor: {body}"
    );

    // Commits are read per group now (one cluster-wide entry), so the readiness
    // polls above legitimately read this group. What must hold is that viewing
    // the OLD topic reads nothing further: a moved-away group is skipped before
    // the cache is even consulted.
    let before_old_topic = handle_of(&state).offset_fetch_count("*", "mv-group");
    let (status, body) = get_json(
        app(state.clone()),
        "/api/clusters/test/topics/mv-a/consumers",
    )
    .await;
    assert_eq!(status, 200);
    let groups = body["groups"].as_array().unwrap();
    assert!(
        !groups.iter().any(|g| g["group_id"] == "mv-group"),
        "a group assigned elsewhere must not appear on its old topic: {body}"
    );
    assert_eq!(
        handle_of(&state).offset_fetch_count("*", "mv-group"),
        before_old_topic,
        "viewing the old topic must not inspect a group that moved away"
    );
}

/// Owner ruling 2026-08-19: an Empty group (stopped consumer) that still
/// holds committed offsets on the topic STAYS listed — a batch consumer
/// between runs and a crashed consumer are exactly what this tab exists to
/// surface. Its lag is what the cache serves; the age-tiering itself is
/// pinned by `group_lag_cache`'s unit tests, since any assertion here would
/// hinge on wall-clock timing against a broker shared with every other test.
#[tokio::test]
async fn topic_consumers_lists_stopped_groups_that_still_hold_offsets() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "ttl-topic", 1).await;
    produce(&bootstrap, "ttl-topic", 5).await;
    consume_and_commit(&bootstrap, "ttl-topic", "ttl-group", 2).await;
    let state = state_for(&bootstrap, vec![]);

    let (status, body) = get_json(
        app(state.clone()),
        "/api/clusters/test/topics/ttl-topic/consumers",
    )
    .await;
    assert_eq!(status, 200);
    let g = body["groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["group_id"] == "ttl-group")
        .expect("stopped group with offsets is shown")
        .clone();
    assert_eq!(g["state"], "Empty");
    assert_eq!(g["total_lag"], 3);
    // Commits are read per GROUP now (one request each, whatever topics they
    // cover), so the scope label is the cluster-wide one.
    assert!(
        handle_of(&state).offset_fetch_count("*", "ttl-group") >= 1,
        "an Empty group must be inspected"
    );
}

/// Owner ruling 2026-08-19: a group that holds an assignment for the topic is
/// listed even before it commits — it IS consuming; where it reads is decided
/// by auto.offset.reset or a seek, so its lag is undetermined, never 0.
#[tokio::test]
async fn topic_consumers_lists_an_assigned_group_that_has_not_committed() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "nc-topic", 1).await;
    produce(&bootstrap, "nc-topic", 4).await;
    let _live = spawn_live_consumer_without_commits(&bootstrap, "nc-topic", "nc-group");
    let state = state_for(&bootstrap, vec![]);

    // Readiness via this group's own detail endpoint: uncached, and it touches
    // only partitions THIS group committed on (none), so it cannot disturb
    // another test's per-topic call counters the way /groups would.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        let (_, body) = get_json(app(state.clone()), "/api/clusters/test/groups/nc-group").await;
        let joined =
            body["state"] == "Stable" && body["members"].as_array().is_some_and(|m| m.len() == 1);
        if joined {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "nc-group never joined: {body}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }

    let (status, body) = get_json(
        app(state.clone()),
        "/api/clusters/test/topics/nc-topic/consumers",
    )
    .await;
    assert_eq!(status, 200);
    let g = body["groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["group_id"] == "nc-group")
        .unwrap_or_else(|| panic!("an assigned group must be listed before it commits: {body}"))
        .clone();
    assert!(g["total_lag"].is_null(), "lag is undetermined, not 0: {g}");
    assert!(
        g["error"].is_null(),
        "nothing failed — the group simply has no committed offset"
    );
    assert_eq!(g["partitions"].as_array().unwrap().len(), 0);
}

#[tokio::test]
async fn subjects_without_a_configured_registry_answer_an_honest_envelope() {
    let bootstrap = start_kafka().await;
    let state = state_for(&bootstrap, vec![]);
    let (status, body) = get_json(app(state), "/api/clusters/test/subjects").await;
    assert_eq!(status, 400, "body: {body}");
    assert_eq!(body["code"], "no_schema_registry");
    assert!(
        body["message"]
            .as_str()
            .unwrap()
            .contains("no schema registry configured")
    );
}

#[tokio::test]
async fn unknown_group_is_404() {
    let bootstrap = start_kafka().await;
    let state = state_for(&bootstrap, vec![]);
    let (status, body) = get_json(app(state), "/api/clusters/test/groups/ghost-group").await;
    assert_eq!(status, 404, "body: {body}");
    assert_eq!(body["code"], "group_not_found");
}

/// Owner design 2026-08-19: the request itself is the sampling trigger —
/// nothing samples in the background, so an unwatched cluster costs nothing.
/// Two polls spanning a produce must therefore yield a positive rate, and the
/// rate must carry the window it was measured over.
#[tokio::test]
async fn throughput_samples_on_request_and_reports_a_positive_rate() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "tp-topic", 1).await;
    let state = state_with_limits(
        &bootstrap,
        vec![],
        Limits {
            sampler_interval_secs: 0,
            ..Limits::default()
        },
    );
    let url = "/api/clusters/test/topics/tp-topic/throughput";

    // first poll: baseline only — a rate needs two samples
    let (status, body) = get_json(app(state.clone()), url).await;
    assert_eq!(status, 200);
    assert!(
        body["samples"].as_array().unwrap().is_empty(),
        "one sample cannot make a rate: {body}"
    );
    assert!(
        body["as_of"].as_i64().unwrap() > 0,
        "the baseline is stamped: {body}"
    );

    produce(&bootstrap, "tp-topic", 20).await;

    let (status, body) = get_json(app(state.clone()), url).await;
    assert_eq!(status, 200);
    let samples = body["samples"].as_array().unwrap();
    assert!(
        !samples.is_empty(),
        "the second poll must sample again and produce a rate: {body}"
    );
    let p = samples.last().unwrap();
    assert!(
        p["msgs_per_sec"].as_f64().unwrap() > 0.0,
        "20 messages arrived between polls: {body}"
    );
    assert!(
        p["window_ms"].as_i64().unwrap() > 0,
        "a rate states the window it covers: {body}"
    );
    assert_eq!(
        p["continuous"], true,
        "back-to-back polls are a continuous stretch: {body}"
    );
}

/// A topic nobody has ever opened has no samples at all — proof that
/// nothing sampled it in the background.
#[tokio::test]
async fn an_unwatched_topic_is_never_sampled() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "unwatched-topic", 1).await;
    produce(&bootstrap, "unwatched-topic", 5).await;
    let state = state_for(&bootstrap, vec![]);
    // give any (now deleted) background sweep every chance to run
    tokio::time::sleep(std::time::Duration::from_millis(1_200)).await;
    let handle = state.registry.get("test").unwrap();
    assert_eq!(
        handle.sampler.as_of("unwatched-topic"),
        None,
        "no request, no sample"
    );
}

#[tokio::test]
async fn throughput_of_a_missing_topic_is_an_honest_404() {
    let bootstrap = start_kafka().await;
    let state = state_for(&bootstrap, vec![]);
    let (status, body) = get_json(
        app(state),
        "/api/clusters/test/topics/no-such-topic-here/throughput",
    )
    .await;
    assert_eq!(status, 404, "body: {body}");
    assert_eq!(body["code"], "topic_not_found");
}

/// The FFI wrappers over librdkafka calls rust-rdkafka never bound
/// (owner-approved 2026-08-19). DescribeCluster answers "which brokers, which
/// controller" without shipping the topic inventory; ListOffsets answers every
/// partition's watermark in ONE invocation instead of one round trip each.
#[tokio::test]
async fn ffi_describe_cluster_and_batched_list_offsets_work_against_a_real_broker() {
    use arne::cluster::ffi::{OffsetSpec, describe_cluster_blocking, list_offsets_blocking};
    use std::time::Duration;

    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "ffi-topic", 3).await;
    produce(&bootstrap, "ffi-topic", 9).await;
    let state = state_for(&bootstrap, vec![]);
    let handle = state.registry.get("test").unwrap();

    let described = tokio::task::spawn_blocking({
        let handle = handle.clone();
        move || describe_cluster_blocking(&handle, Duration::from_secs(10))
    })
    .await
    .unwrap()
    .expect("describe cluster");
    assert_eq!(
        described.brokers.len(),
        1,
        "single-broker test cluster: {described:?}"
    );
    assert!(
        described.brokers[0].0 >= 0,
        "broker id is reported: {described:?}"
    );
    assert!(
        !described.brokers[0].1.is_empty(),
        "broker host is reported: {described:?}"
    );
    assert_eq!(
        described.controller_id,
        Some(described.brokers[0].0),
        "the only broker is the controller"
    );

    let parts: Vec<(String, i32)> = (0..3).map(|p| ("ffi-topic".to_string(), p)).collect();
    let (latest, earliest) = tokio::task::spawn_blocking({
        let handle = handle.clone();
        let parts = parts.clone();
        move || {
            let l =
                list_offsets_blocking(&handle, &parts, OffsetSpec::Latest, Duration::from_secs(10));
            let e = list_offsets_blocking(
                &handle,
                &parts,
                OffsetSpec::Earliest,
                Duration::from_secs(10),
            );
            (l, e)
        }
    })
    .await
    .unwrap();
    let latest = latest.expect("list offsets latest");
    let earliest = earliest.expect("list offsets earliest");
    assert_eq!(
        latest.len(),
        3,
        "one entry per requested partition in a single call: {latest:?}"
    );
    assert!(
        latest.iter().all(|p| p.error.is_none()),
        "no per-partition errors: {latest:?}"
    );
    assert_eq!(
        latest.iter().map(|p| p.offset).sum::<i64>(),
        9,
        "9 messages across 3 partitions: {latest:?}"
    );
    assert_eq!(
        earliest.iter().map(|p| p.offset).sum::<i64>(),
        0,
        "nothing trimmed yet: {earliest:?}"
    );

    // an empty request must not touch the broker at all
    assert!(
        list_offsets_blocking(&handle, &[], OffsetSpec::Latest, Duration::from_secs(1))
            .unwrap()
            .is_empty()
    );
}

/// Committed offsets through the SHARED admin client: the old path built a
/// throwaway consumer per group (a TCP connect + coordinator lookup each).
#[tokio::test]
async fn ffi_committed_offsets_read_a_groups_position_without_a_throwaway_consumer() {
    use arne::cluster::ffi::committed_offsets_blocking;
    use std::time::Duration;

    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "cgo-topic", 2).await;
    produce(&bootstrap, "cgo-topic", 8).await;
    consume_and_commit(&bootstrap, "cgo-topic", "cgo-group", 8).await;
    let state = state_for(&bootstrap, vec![]);
    let handle = state.registry.get("test").unwrap();
    let wanted: Vec<(String, i32)> = (0..2).map(|p| ("cgo-topic".to_string(), p)).collect();

    let (committed, untouched) = tokio::task::spawn_blocking({
        let handle = handle.clone();
        let wanted = wanted.clone();
        move || {
            let c = committed_offsets_blocking(
                &handle,
                "cgo-group",
                Some(&wanted),
                Duration::from_secs(10),
            );
            let u = committed_offsets_blocking(
                &handle,
                "cgo-never-existed",
                Some(&wanted),
                Duration::from_secs(10),
            );
            (c, u)
        }
    })
    .await
    .unwrap();

    let committed = committed.expect("committed offsets");
    assert_eq!(
        committed.values().sum::<i64>(),
        8,
        "all 8 messages were committed: {committed:?}"
    );
    assert!(
        committed.keys().all(|(t, _)| t == "cgo-topic"),
        "topics are reported: {committed:?}"
    );
    // a group that never committed has no offsets, which is not an error
    assert!(untouched.expect("unknown group is answerable").is_empty());

    // NULL asks for everything the group committed, without naming a single
    // partition — how every cluster-wide view asks (spike 2026-08-20).
    let handle2 = handle.clone();
    let everything = tokio::task::spawn_blocking(move || {
        committed_offsets_blocking(&handle2, "cgo-group", None, Duration::from_secs(10))
    })
    .await
    .unwrap()
    .expect("a NULL partition list is librdkafka's documented all-partitions mode");
    assert_eq!(
        everything.values().sum::<i64>(),
        8,
        "same answer, nothing enumerated: {everything:?}"
    );
    assert!(everything.keys().all(|(t, _)| t == "cgo-topic"));
}

/// Owner design 2026-08-19: k tabs polling the same topic must not multiply
/// the broker cost. Concurrent requests for one group's lag ride the refresh
/// already in flight — the counter proves only one inspection happened.
#[tokio::test]
async fn concurrent_polls_of_one_topic_inspect_each_group_once() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "sf-topic", 1).await;
    produce(&bootstrap, "sf-topic", 6).await;
    consume_and_commit(&bootstrap, "sf-topic", "sf-group", 3).await;
    let state = state_for(&bootstrap, vec![]);
    let url = "/api/clusters/test/topics/sf-topic/consumers";

    let before = handle_of(&state).offset_fetch_count("*", "sf-group");
    // eight simultaneous pollers, as eight open tabs would be
    let mut set = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let state = state.clone();
        set.spawn(async move { get_json(app(state), url).await });
    }
    let mut served = 0;
    while let Some(res) = set.join_next().await {
        let (status, body) = res.unwrap();
        assert_eq!(status, 200);
        assert!(
            body["groups"]
                .as_array()
                .unwrap()
                .iter()
                .any(|g| g["group_id"] == "sf-group"),
            "every caller is served the group, whoever did the work: {body}"
        );
        served += 1;
    }
    assert_eq!(served, 8);
    let inspections = handle_of(&state).offset_fetch_count("*", "sf-group") - before;
    // Not exactly one: a sample that outlasts the 2s wait lets a waiter sample
    // too, deliberately — a page that renders nothing is worse than a
    // duplicated read. What must hold is that the pollers SHARE rather than
    // each paying, which an exact count cannot express on a loaded broker.
    assert!(
        inspections < 8,
        "eight pollers shared the work instead of each inspecting ({inspections} inspections)"
    );
    assert!(inspections >= 1, "someone had to do the work");
}

/// Owner design 2026-08-19: k tabs polling a list page must cost one broker
/// round, not k. Every caller inside the window is served the SAME snapshot,
/// which its `as_of` proves.
#[tokio::test]
async fn concurrent_list_requests_share_one_snapshot() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "snap-topic", 1).await;
    let state = state_for(&bootstrap, vec![]);

    for url in [
        "/api/clusters/test/topics",
        "/api/clusters/test/groups",
        "/api/clusters/test/overview",
    ] {
        let mut set = tokio::task::JoinSet::new();
        for _ in 0..8 {
            let state = state.clone();
            set.spawn(async move { get_json(app(state), url).await });
        }
        let mut stamps = std::collections::HashSet::new();
        while let Some(res) = set.join_next().await {
            let (status, body) = res.unwrap();
            assert_eq!(status, 200, "{url}: {body}");
            stamps.insert(
                body["as_of"]
                    .as_i64()
                    .expect("every list payload is stamped"),
            );
        }
        assert_eq!(
            stamps.len(),
            1,
            "{url}: eight callers, one shared snapshot (got {stamps:?})"
        );
    }
}

/// Owner design 2026-08-19: the consumers list stops paying one offset
/// request per group. `/groups` is now identity only — a single group-list
/// call, no lag — and lag is asked for by name, for the rows on screen.
#[tokio::test]
async fn groups_list_is_identity_only_and_lag_is_requested_per_group() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "gl-a", 1).await;
    create_topic(&bootstrap, "gl-b", 1).await;
    produce(&bootstrap, "gl-a", 5).await;
    produce(&bootstrap, "gl-b", 5).await;
    consume_and_commit(&bootstrap, "gl-a", "gl-group-a", 2).await;
    consume_and_commit(&bootstrap, "gl-b", "gl-group-b", 5).await;
    let state = state_for(&bootstrap, vec![]);

    let before_a = handle_of(&state).offset_fetch_count("*", "gl-group-a");
    let before_b = handle_of(&state).offset_fetch_count("*", "gl-group-b");
    let (status, body) = get_json(app(state.clone()), "/api/clusters/test/groups").await;
    assert_eq!(status, 200);
    let listed = body["groups"].as_array().unwrap();
    let a = listed
        .iter()
        .find(|g| g["group_id"] == "gl-group-a")
        .expect("listed");
    assert_eq!(a["state"], "Empty");
    assert_eq!(a["member_count"], 0);
    assert!(
        a.get("total_lag").is_none(),
        "the list carries no lag any more: {body}"
    );
    assert_eq!(
        handle_of(&state).offset_fetch_count("*", "gl-group-a"),
        before_a,
        "listing groups must not inspect any group's offsets"
    );
    assert_eq!(
        handle_of(&state).offset_fetch_count("*", "gl-group-b"),
        before_b
    );

    // lag for exactly the groups asked for
    let (status, body) = get_json(
        app(state.clone()),
        "/api/clusters/test/group-lag?groups=gl-group-b",
    )
    .await;
    assert_eq!(status, 200, "body: {body}");
    let entries = body["groups"].as_array().unwrap();
    assert_eq!(entries.len(), 1, "only the requested group: {body}");
    assert_eq!(entries[0]["group_id"], "gl-group-b");
    assert_eq!(
        entries[0]["total_lag"], 0,
        "it committed everything: {body}"
    );
    assert!(body["as_of"].as_i64().unwrap() > 0);
    assert!(
        handle_of(&state).offset_fetch_count("*", "gl-group-a") == before_a,
        "a group nobody asked about is never inspected"
    );

    // an unknown group is answerable, not an error
    let (status, body) = get_json(
        app(state.clone()),
        "/api/clusters/test/group-lag?groups=gl-group-a,does-not-exist",
    )
    .await;
    assert_eq!(status, 200, "body: {body}");
    let entries = body["groups"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    let ghost = entries
        .iter()
        .find(|g| g["group_id"] == "does-not-exist")
        .unwrap();
    assert!(ghost["total_lag"].is_null(), "no commits, no lag: {body}");
    let a = entries
        .iter()
        .find(|g| g["group_id"] == "gl-group-a")
        .unwrap();
    assert_eq!(a["total_lag"], 3, "committed 2 of 5: {body}");
}

/// Owner ruling 2026-08-20: the backend must answer from cache and reach the
/// broker only when it has nothing fresh — per ENTITY, which is why the cache
/// is keyed. A single slot would serve one topic's partitions under another's
/// name, and that must be impossible.
#[tokio::test]
async fn detail_pages_are_cached_per_entity_and_never_cross_over() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "dc-one", 1).await;
    create_topic(&bootstrap, "dc-two", 3).await;
    produce(&bootstrap, "dc-one", 4).await;
    consume_and_commit(&bootstrap, "dc-one", "dc-group", 4).await;
    let state = state_for(&bootstrap, vec![]);

    // two entities interleaved: each answer must be its own
    let (_, one) = get_json(app(state.clone()), "/api/clusters/test/topics/dc-one").await;
    let (_, two) = get_json(app(state.clone()), "/api/clusters/test/topics/dc-two").await;
    let (_, one_again) = get_json(app(state.clone()), "/api/clusters/test/topics/dc-one").await;
    assert_eq!(one["name"], "dc-one");
    assert_eq!(two["name"], "dc-two");
    assert_eq!(one["partitions"].as_array().unwrap().len(), 1);
    assert_eq!(two["partitions"].as_array().unwrap().len(), 3);
    assert_eq!(
        one_again["name"], "dc-one",
        "the other topic did not overwrite this one"
    );
    assert_eq!(
        one_again["as_of"], one["as_of"],
        "a second look inside the window is served from cache: {one_again}"
    );

    // concurrent readers of one entity share a single fetch
    let mut set = tokio::task::JoinSet::new();
    for _ in 0..6 {
        let state = state.clone();
        set.spawn(async move { get_json(app(state), "/api/clusters/test/groups/dc-group").await });
    }
    let mut stamps = std::collections::HashSet::new();
    while let Some(res) = set.join_next().await {
        let (status, body) = res.unwrap();
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["group_id"], "dc-group");
        stamps.insert(body["as_of"].as_i64().unwrap());
    }
    assert_eq!(
        stamps.len(),
        1,
        "six readers, one shared answer (got {stamps:?})"
    );
}

/// Owner ruling 2026-08-20: watermarks live in ONE cache on the handle, so
/// the four call sites that need them stop refetching the same partitions.
///
/// Asserted against the cache directly with an explicit window, NOT by racing
/// two HTTP requests against the 2s production TTL — that window is smaller
/// than a coordinator round trip plus its retries, so a loaded machine would
/// fail a correct implementation.
#[tokio::test]
async fn watermarks_are_shared_across_requests_not_refetched() {
    use arne::cluster::admin::Watermarks;

    let bootstrap = start_kafka().await;
    // ONE partition, so the group necessarily commits on it and the reader
    // below asks for exactly the head the lag request warmed
    create_topic(&bootstrap, "wm-topic", 1).await;
    produce(&bootstrap, "wm-topic", 6).await;
    consume_and_commit(&bootstrap, "wm-topic", "wm-group-a", 3).await;
    let state = state_for(&bootstrap, vec![]);

    // a lag request fills the shared cache for the partitions it touched
    let before = handle_of(&state).watermark_fetch_count("lag", "wm-topic");
    let (status, body) = get_json(
        app(state.clone()),
        "/api/clusters/test/group-lag?groups=wm-group-a",
    )
    .await;
    assert_eq!(status, 200);
    assert!(
        body["groups"][0]["total_lag"].is_i64(),
        "a lag was computed: {body}"
    );
    let after_first = handle_of(&state).watermark_fetch_count("lag", "wm-topic");
    assert!(
        after_first > before,
        "the first request had to read the heads"
    );

    // a later reader with a generous window finds them already there
    let handle = state.registry.get("test").unwrap();
    let wanted: Vec<(String, i32)> = vec![("wm-topic".to_string(), 0)];
    let (found, fetches) = tokio::task::spawn_blocking({
        let handle = handle.clone();
        let wanted = wanted.clone();
        move || {
            let mut heads = Watermarks::new(&handle, 60_000);
            heads.ensure(&wanted).expect("heads");
            let found: Vec<Option<i64>> = wanted.iter().map(|(t, p)| heads.get(t, *p)).collect();
            (found, handle.watermark_fetch_count("lag", "wm-topic"))
        }
    })
    .await
    .unwrap();
    assert_eq!(
        fetches, after_first,
        "nothing was refetched: the heads came from the shared cache"
    );
    assert!(
        found.iter().all(|v| v.is_some()),
        "and they were actually served: {found:?}"
    );

    // A batch discloses the age of what it SERVED, not the moment it was
    // asked: asking again inside the window returns the same stamp, because it
    // is the same sample (owner ruling 2026-08-20).
    let (_, first) = get_json(
        app(state.clone()),
        "/api/clusters/test/group-lag?groups=wm-group-a",
    )
    .await;
    let (_, again) = get_json(
        app(state.clone()),
        "/api/clusters/test/group-lag?groups=wm-group-a",
    )
    .await;
    assert_eq!(
        again["as_of"], first["as_of"],
        "a cached answer keeps its own timestamp instead of claiming to be new"
    );
}

/// The point of collapsing the two lag caches (owner ruling 2026-08-20): a
/// group's commits are ONE shared entry, so seeing it in the consumers list
/// pays for its topic tab and its own page too — where previously each view
/// fetched independently.
#[tokio::test]
async fn one_commits_read_serves_the_list_the_topic_tab_and_the_group_page() {
    use arne::cluster::admin::group_lag_cached;

    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "cv-topic", 1).await;
    produce(&bootstrap, "cv-topic", 8).await;
    consume_and_commit(&bootstrap, "cv-topic", "cv-group", 5).await;
    let state = state_for(&bootstrap, vec![]);

    let before = handle_of(&state).offset_fetch_count("*", "cv-group");
    let (_, list) = get_json(
        app(state.clone()),
        "/api/clusters/test/group-lag?groups=cv-group",
    )
    .await;
    let listed = list["groups"][0]["total_lag"]
        .as_i64()
        .expect("the list computed a lag");
    let after_list = handle_of(&state).offset_fetch_count("*", "cv-group");
    assert_eq!(
        after_list,
        before + 1,
        "the list read this group's commits once"
    );

    // A later reader with a generous window finds those commits already there
    // — asserted against the cache directly, because racing two HTTP requests
    // against the 8s production TTL fails on a busy shared broker even when
    // the implementation is right.
    let handle = state.registry.get("test").unwrap();
    let reads_after_reuse = tokio::task::spawn_blocking({
        let handle = handle.clone();
        move || {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64;
            let entry = group_lag_cached(&handle, "cv-group", Some(60_000), now).expect("lag rows");
            assert!(
                !entry.value.rows.is_empty(),
                "the shared entry carries this group's rows"
            );
            handle.offset_fetch_count("*", "cv-group")
        }
    })
    .await
    .unwrap();
    assert_eq!(
        reads_after_reuse, after_list,
        "no second read: every view shares one entry"
    );

    // and every view agrees, because they narrow the same commits
    let (_, detail) = get_json(app(state.clone()), "/api/clusters/test/groups/cv-group").await;
    assert_eq!(detail["partitions"].as_array().unwrap().len(), 1);
    let (_, tab) = get_json(
        app(state.clone()),
        "/api/clusters/test/topics/cv-topic/consumers",
    )
    .await;
    let row = tab["groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["group_id"] == "cv-group")
        .expect("listed on its topic");
    assert_eq!(
        row["total_lag"].as_i64().unwrap(),
        listed,
        "same commits, same answer"
    );
}

/// Owner ruling 2026-08-20: the topic tab used to make its OWN group-list
/// call because it needed member assignments to classify groups. The cached
/// roster carries those assignments, so one call per window now serves the
/// consumers list and every topic's tab — the last place tab count multiplied.
#[tokio::test]
async fn the_roster_is_read_once_and_shared_by_every_view() {
    use arne::cluster::admin::group_roster_cached;

    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "rr-topic", 1).await;
    produce(&bootstrap, "rr-topic", 3).await;
    consume_and_commit(&bootstrap, "rr-topic", "rr-group", 3).await;
    let state = state_for(&bootstrap, vec![]);
    let handle = state.registry.get("test").unwrap();

    // Three reads inside a generous window must be the SAME snapshot — its own
    // timestamp proves it, without depending on a process-wide counter that
    // every other test in this suite also bumps.
    let (stamps, listed, has_assignments) = tokio::task::spawn_blocking({
        let handle = handle.clone();
        move || {
            let a = group_roster_cached(&handle, 60_000).expect("roster");
            let b = group_roster_cached(&handle, 60_000).expect("roster");
            let c = group_roster_cached(&handle, 60_000).expect("roster");
            let listed = a.groups.iter().any(|g| g.group_id == "rr-group");
            // The assignments are the whole reason the tab can read this —
            // asserted about THIS test's group only. The roster covers the
            // whole shared broker, so a concurrent test's group (a KIP-848 one
            // has no countable members here) must not decide this.
            let has_assignments = a
                .groups
                .iter()
                .find(|g| g.group_id == "rr-group")
                .is_some_and(|g| !g.member_topics.is_empty() || g.member_count == Some(0));
            ([a.as_of, b.as_of, c.as_of], listed, has_assignments)
        }
    })
    .await
    .unwrap();
    assert!(listed, "the group is in the roster");
    assert!(has_assignments, "member assignments travel with the roster");
    assert_eq!(stamps[0], stamps[1], "the second view rode the first call");
    assert_eq!(stamps[1], stamps[2], "and so did the third");

    // and both endpoints answer from it
    let (status, tab) = get_json(
        app(state.clone()),
        "/api/clusters/test/topics/rr-topic/consumers",
    )
    .await;
    assert_eq!(status, 200, "{tab}");
    assert!(
        tab["groups"]
            .as_array()
            .unwrap()
            .iter()
            .any(|g| g["group_id"] == "rr-group"),
        "{tab}"
    );
    let (status, list) = get_json(app(state.clone()), "/api/clusters/test/groups").await;
    assert_eq!(status, 200);
    assert!(
        list["groups"]
            .as_array()
            .unwrap()
            .iter()
            .any(|g| g["group_id"] == "rr-group"),
        "{list}"
    );
    // the wire shape is unchanged: assignments stay internal
    let one = &list["groups"].as_array().unwrap()[0];
    assert!(
        one.get("member_topics").is_none(),
        "assignments are not leaked to the client: {one}"
    );
}

#[tokio::test]
async fn overview_reports_brokers_and_counts() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "ov-topic", 2).await;
    create_topic(&bootstrap, "ov-small", 1).await;
    let state = state_for(&bootstrap, vec![]);
    let (status, body) = get_json(app(state), "/api/clusters/test/overview").await;
    assert_eq!(status, 200);
    assert_eq!(body["brokers"].as_array().unwrap().len(), 1);
    assert!(body["topic_count"].as_u64().unwrap() >= 1);
    assert!(body["partition_count"].as_u64().unwrap() >= 2);
    assert_eq!(body["under_replicated_partitions"], 0);
    let top = body["top_topics"].as_array().unwrap();
    let names: Vec<&str> = top.iter().map(|t| t["name"].as_str().unwrap()).collect();
    // The table is a capped leaderboard, so on a shared broker these two
    // topics may not make the cut: assert the CONTRACT (ranked by partitions,
    // capped, internals excluded) and the ordering only when both appear.
    assert!(
        !top.is_empty() && top.len() <= 10,
        "a non-empty leaderboard, capped at ten: {names:?}"
    );
    // the topics this test created exist, whether or not they made the cut
    let all = body["topic_count"].as_u64().unwrap();
    assert!(all >= 2, "both created topics are counted: {all}");
    let counts: Vec<i64> = top
        .iter()
        .map(|t| t["partitions"].as_i64().unwrap())
        .collect();
    assert!(
        counts.windows(2).all(|w| w[0] >= w[1]),
        "ranked by partitions: {counts:?}"
    );
    assert!(
        names.iter().all(|n| !n.starts_with("__")),
        "internal topics excluded: {names:?}"
    );
    if let (Some(big), Some(small)) = (
        names.iter().position(|n| *n == "ov-topic"),
        names.iter().position(|n| *n == "ov-small"),
    ) {
        assert!(big < small, "higher partition count ranks first: {names:?}");
    }
}

#[tokio::test]
async fn overview_reports_what_the_configured_key_may_do_on_the_cluster() {
    let bootstrap = start_kafka().await;
    let state = state_for(&bootstrap, vec![]);
    let (status, body) = get_json(app(state), "/api/clusters/test/overview").await;
    assert_eq!(status, 200);
    let access = &body["access"];
    assert_eq!(
        access["username"],
        serde_json::Value::Null,
        "no SASL configured: {access}"
    );
    let ops: Vec<&str> = access["operations"]
        .as_array()
        .unwrap_or_else(|| panic!("operations reported by the broker's authorizer: {access}"))
        .iter()
        .map(|o| o.as_str().unwrap())
        .collect();
    assert!(
        ops.contains(&"DESCRIBE"),
        "a super user may describe: {ops:?}"
    );
    assert!(ops.contains(&"ALTER"), "a super user may alter: {ops:?}");
}

#[tokio::test]
async fn overview_names_the_configured_bootstrap_servers() {
    let bootstrap = start_kafka().await;
    let state = state_for(&bootstrap, vec![]);
    let (status, body) = get_json(app(state), "/api/clusters/test/overview").await;
    assert_eq!(status, 200);
    assert_eq!(
        body["bootstrap"], bootstrap,
        "the address Arne was configured with: {body}"
    );
}

#[tokio::test]
async fn clusters_endpoint_states_whether_each_cluster_accepts_edits_and_how_to_reach_it() {
    let bootstrap = start_kafka().await;
    let mut editable = cluster_cfg("lab", "localhost:1");
    editable.actions.reset_offsets = true;
    let mut secured = cluster_cfg("vault", "localhost:1");
    secured.sasl = Some(arne::config::SaslConfig {
        mechanism: arne::config::SaslMechanism::ScramSha512,
        username: "app".into(),
        password: "s3cret-pw".into(),
        tls: true,
    });
    let state = state_for(&bootstrap, vec![editable, secured]);
    let (status, body) = get_json(app(state), "/api/clusters").await;
    assert_eq!(status, 200);
    let clusters = body["clusters"].as_array().unwrap();
    assert_eq!(
        clusters[0]["actions"],
        json!({ "reset_offsets": false, "publish": false }),
        "read-only by default: {}",
        clusters[0]
    );
    assert_eq!(clusters[0]["bootstrap"], bootstrap);
    assert_eq!(clusters[0]["sasl"], json!(null));
    assert_eq!(
        clusters[1]["actions"],
        json!({ "reset_offsets": true, "publish": false }),
        "opted in: {}",
        clusters[1]
    );
    // Enough to write a client.properties by hand; the credentials stay
    // placeholders for the user to fill in, so neither half is reported.
    assert_eq!(
        clusters[2]["sasl"],
        json!({ "mechanism": "SCRAM-SHA-512", "tls": true })
    );
    assert!(
        !body.to_string().contains("s3cret"),
        "password leaked: {body}"
    );
}

/// A Streams application's changelog is internal only while its group (the
/// application id) exists; a stranger's `-changelog` topic is a user topic.
#[tokio::test]
async fn topics_inventory_hides_kafka_streams_bookkeeping_behind_its_application_group() {
    let bootstrap = start_kafka().await;
    committed_group(&bootstrap, "ks-input", "ks-app").await;
    create_topic(&bootstrap, "ks-app-store-changelog", 1).await;
    create_topic(&bootstrap, "nobody-store-changelog", 1).await;
    create_topic(
        &bootstrap,
        "gone-KSTREAM-REDUCE-STATE-STORE-0000000003-changelog",
        1,
    )
    .await;
    let state = state_for(&bootstrap, vec![]);
    let (status, body) = get_json(app(state), "/api/clusters/test/topics").await;
    assert_eq!(status, 200);
    let internal = |name: &str| {
        body["topics"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == name)
            .expect(name)["internal"]
            .as_bool()
            .unwrap()
    };
    assert!(internal("ks-app-store-changelog"), "{body}");
    assert!(internal(
        "gone-KSTREAM-REDUCE-STATE-STORE-0000000003-changelog"
    ));
    assert!(!internal("nobody-store-changelog"));
    assert!(!internal("ks-input"));
}

/// Opting into one action grants nothing on the other.
#[tokio::test]
async fn each_action_is_its_own_opt_in() {
    let bootstrap = start_kafka().await;
    committed_group(&bootstrap, "split-topic", "split-group").await;

    let resets_only = state_allowing(&bootstrap, true, false);
    let (status, check) = get_json(
        app(resets_only.clone()),
        "/api/clusters/test/topics/split-topic/publish-check",
    )
    .await;
    assert_eq!(status, 200, "{check}");
    assert!(
        check["blocked"]
            .as_str()
            .unwrap()
            .contains("actions.publish"),
        "{check}"
    );
    let (status, body) = post_json(
        app(resets_only.clone()),
        "/api/clusters/test/topics/split-topic/publish",
        json!({ "messages": [{ "key": null, "value": "x", "headers": [], "partition": null }] }),
    )
    .await;
    assert_eq!(status, 403, "{body}");
    let (status, body) = post_json(
        app(resets_only),
        "/api/clusters/test/groups/split-group/reset-preview",
        json!({ "to": "earliest" }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert!(body["blocked"].is_null(), "resets are allowed here: {body}");

    let publish_only = state_allowing(&bootstrap, false, true);
    let (status, body) = post_json(
        app(publish_only.clone()),
        "/api/clusters/test/groups/split-group/reset-preview",
        json!({ "to": "earliest" }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert!(
        body["blocked"]
            .as_str()
            .unwrap()
            .contains("actions.reset_offsets"),
        "{body}"
    );
    let (status, body) = post_json(
        app(publish_only),
        "/api/clusters/test/groups/split-group/reset",
        json!({ "offsets": [{ "topic": "split-topic", "partition": 0, "offset": 0 }] }),
    )
    .await;
    assert_eq!(status, 403, "{body}");
    assert_eq!(body["code"], "edits_disabled");
}

/// Three messages per partition 1s, 2s and 3s after fixture start, all consumed and
/// committed by a group that then left — the shape every reset test starts from.
async fn committed_group(bootstrap: &str, topic: &str, group: &str) {
    create_topic(bootstrap, topic, 2).await;
    for p in 0..2 {
        for i in 1..=3 {
            produce_at(bootstrap, topic, p, "k", "v", i * 1_000).await;
        }
    }
    consume_and_commit(bootstrap, topic, group, 6).await;
}

#[tokio::test]
async fn reset_preview_shows_each_partition_moving_from_committed_to_the_target() {
    let bootstrap = start_kafka().await;
    committed_group(&bootstrap, "reset-preview-topic", "reset-preview").await;
    let state = state_for(&bootstrap, vec![]);
    let preview = |body: serde_json::Value| {
        let state = state.clone();
        async move {
            let (status, body) = post_json(
                app(state),
                "/api/clusters/test/groups/reset-preview/reset-preview",
                body,
            )
            .await;
            assert_eq!(status, 200, "{body}");
            body
        }
    };
    let targets = |body: &serde_json::Value| -> Vec<i64> {
        let rows = body["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 2, "{body}");
        for r in rows {
            assert_eq!(r["topic"], "reset-preview-topic");
            assert_eq!(r["committed"], 3, "{r}");
        }
        rows.iter().map(|r| r["target"].as_i64().unwrap()).collect()
    };
    let body = preview(json!({ "to": "earliest" })).await;
    assert_eq!(targets(&body), [0, 0]);
    assert!(
        body["blocked"]
            .as_str()
            .unwrap()
            .contains("actions.reset_offsets"),
        "a cluster that did not opt in says so: {body}"
    );
    assert_eq!(targets(&preview(json!({ "to": "latest" })).await), [3, 3]);
    assert_eq!(
        targets(&preview(json!({ "to": "offset", "offset": 2 })).await),
        [2, 2]
    );
    assert_eq!(
        targets(&preview(json!({ "to": "offset", "offset": 100 })).await),
        [3, 3],
        "an offset past the end is clamped to it"
    );
    assert_eq!(
        targets(
            &preview(json!({ "to": "timestamp", "timestamp_ms": fixture_time_ms(2_000) })).await
        ),
        [1, 1]
    );
    assert_eq!(
        targets(
            &preview(json!({ "to": "timestamp", "timestamp_ms": fixture_time_ms(9_000) })).await
        ),
        [3, 3],
        "a timestamp after the last message resets to the end"
    );
    // "committed" is where the group is now: the starting point for editing
    // targets by hand, distinct from "latest" once the topic moved on.
    produce_at(&bootstrap, "reset-preview-topic", 0, "k", "v", 9_000).await;
    assert_eq!(targets(&preview(json!({ "to": "latest" })).await), [4, 3]);
    assert_eq!(
        targets(&preview(json!({ "to": "committed" })).await),
        [3, 3]
    );
}

#[tokio::test]
async fn reset_is_refused_on_a_cluster_that_did_not_opt_in() {
    let bootstrap = start_kafka().await;
    committed_group(&bootstrap, "reset-ro-topic", "reset-ro").await;
    let state = state_for(&bootstrap, vec![]);
    let (status, body) = post_json(
        app(state.clone()),
        "/api/clusters/test/groups/reset-ro/reset",
        json!({ "offsets": [{ "topic": "reset-ro-topic", "partition": 0, "offset": 0 }] }),
    )
    .await;
    assert_eq!(status, 403, "{body}");
    assert_eq!(body["code"], "edits_disabled", "{body}");
    let (_, detail) = get_json(app(state), "/api/clusters/test/groups/reset-ro").await;
    assert!(
        detail["partitions"]
            .as_array()
            .unwrap()
            .iter()
            .all(|p| p["committed_offset"] == 3),
        "nothing moved: {detail}"
    );
}

#[tokio::test]
async fn reset_is_refused_while_the_group_has_live_members() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "reset-live-topic", 1).await;
    produce(&bootstrap, "reset-live-topic", 3).await;
    let _live = spawn_live_consumer(&bootstrap, "reset-live-topic", "reset-live");
    let state = state_editable(&bootstrap);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let (_, body) = get_json(app(state.clone()), "/api/clusters/test/groups/reset-live").await;
        if body["state"] == "Stable" {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "reset-live never became stable: {body}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
    let (status, body) = post_json(
        app(state),
        "/api/clusters/test/groups/reset-live/reset",
        json!({ "offsets": [{ "topic": "reset-live-topic", "partition": 0, "offset": 0 }] }),
    )
    .await;
    assert_eq!(status, 409, "{body}");
    assert_eq!(body["code"], "group_active", "{body}");
}

#[tokio::test]
async fn reset_moves_an_empty_groups_committed_offsets_and_the_page_shows_them() {
    let bootstrap = start_kafka().await;
    committed_group(&bootstrap, "reset-topic", "reset-group").await;
    let state = state_editable(&bootstrap);
    // The page was open before the reset: what it shows afterwards must be
    // the new offsets, not a cached reading from before.
    let (_, before) = get_json(app(state.clone()), "/api/clusters/test/groups/reset-group").await;
    assert!(
        before["partitions"]
            .as_array()
            .unwrap()
            .iter()
            .all(|p| p["committed_offset"] == 3)
    );
    let (status, body) = post_json(
        app(state.clone()),
        "/api/clusters/test/groups/reset-group/reset",
        json!({ "offsets": [
            { "topic": "reset-topic", "partition": 0, "offset": 1 },
            { "topic": "reset-topic", "partition": 1, "offset": 0 },
        ] }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["applied"].as_array().unwrap().len(), 2, "{body}");
    let (_, after) = get_json(app(state), "/api/clusters/test/groups/reset-group").await;
    let committed: std::collections::HashMap<i64, i64> = after["partitions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| {
            (
                p["partition"].as_i64().unwrap(),
                p["committed_offset"].as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(committed.get(&0), Some(&1), "{after}");
    assert_eq!(committed.get(&1), Some(&0), "{after}");
}

/// A registry that knows exactly the given subjects, each with one version
/// of the given type (`None` = AVRO, which the real registry leaves implicit).
async fn stub_registry(subjects: Vec<(&'static str, Option<&'static str>)>) -> String {
    use axum::{Router, extract::Path, response::IntoResponse, routing::get};
    let known: std::collections::HashMap<&'static str, Option<&'static str>> =
        subjects.into_iter().collect();
    let versions = known.clone();
    let app = Router::new()
        .route(
            "/subjects/{subject}/versions",
            get(move |Path(subject): Path<String>| {
                let known = versions.clone();
                async move {
                    if known.contains_key(subject.as_str()) {
                        axum::Json(serde_json::json!([1])).into_response()
                    } else {
                        axum::http::StatusCode::NOT_FOUND.into_response()
                    }
                }
            }),
        )
        .route(
            "/subjects/{subject}/versions/{version}",
            get(move |Path((subject, _)): Path<(String, String)>| {
                let known = known.clone();
                async move {
                    match known.get(subject.as_str()) {
                        Some(kind) => axum::Json(serde_json::json!({
                            "subject": subject, "id": 7, "version": 1,
                            "schemaType": kind, "schema": "{}"
                        }))
                        .into_response(),
                        None => axum::http::StatusCode::NOT_FOUND.into_response(),
                    }
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

#[tokio::test]
async fn publish_is_refused_on_a_cluster_that_did_not_opt_in() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "publish-ro-topic", 1).await;
    let state = state_for(&bootstrap, vec![]);
    let (status, check) = get_json(
        app(state.clone()),
        "/api/clusters/test/topics/publish-ro-topic/publish-check",
    )
    .await;
    assert_eq!(status, 200, "{check}");
    assert!(
        check["blocked"]
            .as_str()
            .unwrap()
            .contains("actions.publish"),
        "{check}"
    );
    let (status, body) = post_json(
        app(state),
        "/api/clusters/test/topics/publish-ro-topic/publish",
        json!({ "messages": [{ "key": null, "value": "hello", "headers": [], "partition": null }] }),
    )
    .await;
    assert_eq!(status, 403, "{body}");
    assert_eq!(body["code"], "edits_disabled");
}

#[tokio::test]
async fn publish_writes_each_message_where_asked_and_the_timeline_reads_them_back() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "publish-topic", 2).await;
    let state = state_editable(&bootstrap);
    let (status, check) = get_json(
        app(state.clone()),
        "/api/clusters/test/topics/publish-topic/publish-check",
    )
    .await;
    assert_eq!(status, 200, "{check}");
    assert_eq!(check["blocked"], serde_json::Value::Null, "{check}");
    let (status, body) = post_json(
        app(state.clone()),
        "/api/clusters/test/topics/publish-topic/publish",
        json!({ "messages": [
            { "key": "k1", "value": "{\"n\":1}", "headers": [{ "key": "source", "value": "arne" }], "partition": 1 },
            { "key": null, "value": null, "headers": [], "partition": 1 },
        ] }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let published = body["published"].as_array().unwrap();
    assert_eq!(published.len(), 2, "{body}");
    assert_eq!(published[0]["partition"], 1);
    assert_eq!(published[0]["offset"], 0);
    assert_eq!(published[1]["partition"], 1);
    assert_eq!(published[1]["offset"], 1);
    let events = collect_sse(
        app(state),
        "/api/clusters/test/topics/publish-topic/timeline?direction=back&limit=10&anchor=latest",
        50,
    )
    .await;
    let mut matches: Vec<&serde_json::Value> = events
        .iter()
        .filter(|(n, _)| n == "match")
        .map(|(_, v)| v)
        .collect();
    matches.sort_by_key(|m| m["offset"].as_i64());
    assert_eq!(matches.len(), 2, "events: {events:?}");
    assert_eq!(matches[0]["key"]["text"], "k1", "{}", matches[0]);
    assert_eq!(matches[0]["value"]["text"], "{\"n\":1}", "{}", matches[0]);
    assert_eq!(matches[0]["headers"][0]["key"], "source");
    assert_eq!(matches[0]["headers"][0]["value"], "arne");
    assert_eq!(
        matches[1]["value"],
        serde_json::Value::Null,
        "a tombstone: {}",
        matches[1]
    );
}

fn java_client_partition(key: &[u8], partitions: u32) -> u32 {
    const M: u32 = 0x5bd1_e995;
    let mut h: u32 = 0x9747_b28c ^ key.len() as u32;
    let (words, tail) = key.as_chunks::<4>();
    for word in words {
        let mut k = u32::from_le_bytes(*word).wrapping_mul(M);
        k ^= k >> 24;
        h = h.wrapping_mul(M) ^ k.wrapping_mul(M);
    }
    if !tail.is_empty() {
        for (i, byte) in tail.iter().enumerate() {
            h ^= u32::from(*byte) << (8 * i);
        }
        h = h.wrapping_mul(M);
    }
    h ^= h >> 13;
    h = h.wrapping_mul(M);
    h ^= h >> 15;
    (h & 0x7fff_ffff) % partitions
}

fn librdkafka_partition(key: &[u8], partitions: u32) -> u32 {
    let mut crc = u32::MAX;
    for byte in key {
        crc ^= u32::from(*byte);
        for _ in 0..8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ 0xedb8_8320
            } else {
                crc >> 1
            };
        }
    }
    !crc % partitions
}

#[test]
fn the_reference_partitioners_match_their_published_vectors() {
    assert_eq!(
        java_client_partition(b"21", u32::MAX),
        0x7fff_ffff & (-973_932_308_i32 as u32)
    );
    assert_eq!(
        java_client_partition(b"foobar", u32::MAX),
        0x7fff_ffff & (-790_332_482_i32 as u32)
    );
    assert_eq!(librdkafka_partition(b"123456789", u32::MAX), 0xcbf4_3926);
}

async fn partitions_keys_land_on(
    state: &arne::state::AppState,
    topic: &str,
    partitioner: Option<&str>,
    keys: &[String],
) -> Vec<u32> {
    let messages: Vec<serde_json::Value> = keys
        .iter()
        .map(|key| json!({ "key": key, "value": "v", "headers": [] }))
        .collect();
    let mut request = json!({ "messages": messages });
    if let Some(partitioner) = partitioner {
        request["partitioner"] = json!(partitioner);
    }
    let (status, body) = post_json(
        app(state.clone()),
        &format!("/api/clusters/test/topics/{topic}/publish"),
        request,
    )
    .await;
    assert_eq!(status, 200, "{body}");
    body["published"]
        .as_array()
        .unwrap()
        .iter()
        .map(|published| {
            published["partition"]
                .as_u64()
                .unwrap_or_else(|| panic!("{body}")) as u32
        })
        .collect()
}

#[tokio::test]
async fn publish_places_keyed_messages_as_the_chosen_client_would_and_as_java_by_default() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "publish-partitioner-topic", 12).await;
    let state = state_editable(&bootstrap);
    let keys: Vec<String> = (0..16).map(|n| format!("order-{n}")).collect();
    let as_java: Vec<u32> = keys
        .iter()
        .map(|key| java_client_partition(key.as_bytes(), 12))
        .collect();
    let as_librdkafka: Vec<u32> = keys
        .iter()
        .map(|key| librdkafka_partition(key.as_bytes(), 12))
        .collect();
    assert_ne!(
        as_java, as_librdkafka,
        "the keys must tell the two strategies apart"
    );

    let topic = "publish-partitioner-topic";
    assert_eq!(
        partitions_keys_land_on(&state, topic, None, &keys).await,
        as_java,
        "no choice means java"
    );
    assert_eq!(
        partitions_keys_land_on(&state, topic, Some("java"), &keys).await,
        as_java
    );
    let (status, body) = post_json(
        app(state.clone()),
        &format!("/api/clusters/test/topics/{topic}/publish"),
        json!({ "partitioner": null, "messages": [{ "key": keys[0], "value": "v" }] }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        body["published"][0]["partition"], as_java[0],
        "null means java: {body}"
    );
    assert_eq!(
        partitions_keys_land_on(&state, topic, Some("librdkafka"), &keys).await,
        as_librdkafka
    );
}

#[tokio::test]
async fn publish_refuses_a_partitioner_it_does_not_know() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "publish-unknown-partitioner-topic", 1).await;
    let (status, body) = post_json(
        app(state_editable(&bootstrap)),
        "/api/clusters/test/topics/publish-unknown-partitioner-topic/publish",
        json!({ "partitioner": "sarama", "messages": [{ "key": "k", "value": "v" }] }),
    )
    .await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(body["code"], "bad_request", "{body}");
    assert_eq!(
        body["message"], "unknown partitioner 'sarama': expected 'java' or 'librdkafka'",
        "{body}"
    );

    let (status, body) = post_json(
        app(state_editable(&bootstrap)),
        "/api/clusters/test/topics/publish-unknown-partitioner-topic/publish",
        json!({ "partitioner": 5, "messages": [{ "key": "k", "value": "v" }] }),
    )
    .await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(body["code"], "bad_request", "{body}");
    assert_eq!(
        body["message"], "unknown partitioner 5: expected 'java' or 'librdkafka'",
        "{body}"
    );
}

#[tokio::test]
async fn publish_is_refused_on_a_topic_whose_subject_holds_a_schema() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "publish-avro-topic", 1).await;
    create_topic(&bootstrap, "publish-plain-topic", 1).await;
    let registry = stub_registry(vec![("publish-avro-topic-value", None)]).await;
    let state = state_editable_with_registry(&bootstrap, Some(&registry));
    let (_, check) = get_json(
        app(state.clone()),
        "/api/clusters/test/topics/publish-avro-topic/publish-check",
    )
    .await;
    assert_eq!(check["schema"]["value"], "AVRO", "{check}");
    assert_eq!(check["schema"]["key"], serde_json::Value::Null, "{check}");
    assert!(
        check["blocked"].as_str().unwrap().contains("AVRO"),
        "{check}"
    );
    let (status, body) = post_json(
        app(state.clone()),
        "/api/clusters/test/topics/publish-avro-topic/publish",
        json!({ "messages": [{ "key": null, "value": "raw", "headers": [], "partition": null }] }),
    )
    .await;
    assert_eq!(status, 409, "{body}");
    assert_eq!(body["code"], "schema_topic", "{body}");
    // A topic the registry knows nothing about is unaffected by its presence.
    let (_, check) = get_json(
        app(state),
        "/api/clusters/test/topics/publish-plain-topic/publish-check",
    )
    .await;
    assert_eq!(check["blocked"], serde_json::Value::Null, "{check}");
}

#[tokio::test]
async fn full_app_boots_and_serves_over_tcp() {
    let bootstrap = start_kafka().await;
    let state = state_for(&bootstrap, vec![]);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app(state)).await.unwrap();
    });
    let base = format!("http://{addr}");
    let health = reqwest::get(format!("{base}/healthz")).await.unwrap();
    assert_eq!(health.status(), 200);
    let clusters: serde_json::Value = reqwest::get(format!("{base}/api/clusters"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(clusters["clusters"][0]["status"], "healthy");
}

#[tokio::test]
async fn topics_on_unknown_cluster_is_404() {
    let bootstrap = start_kafka().await;
    let state = state_for(&bootstrap, vec![]);
    let (status, body) = get_json(app(state), "/api/clusters/ghost/topics").await;
    assert_eq!(status, 404);
    assert_eq!(body["code"], "cluster_not_found");
}

#[tokio::test]
async fn tail_streams_new_messages() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "tail-topic", 1).await;
    produce(&bootstrap, "tail-topic", 5).await; // pre-existing, must NOT appear
    let state = state_for(&bootstrap, vec![]);
    let handle = handle_of(&state);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app(state)).await.unwrap() });
    let res = reqwest::get(format!(
        "http://{addr}/api/clusters/test/topics/tail-topic/tail"
    ))
    .await
    .unwrap();
    assert_eq!(res.status(), 200);

    // give the tail consumer a moment to assign at end, then produce
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    produce(&bootstrap, "tail-topic", 3).await;

    use futures_util::StreamExt;
    let mut stream = res.bytes_stream();
    let mut buf = String::new();
    let mut got = Vec::new();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
    while got.len() < 3 && tokio::time::Instant::now() < deadline {
        let chunk = tokio::time::timeout_at(deadline, stream.next()).await;
        let Ok(Some(Ok(bytes))) = chunk else { break };
        buf.push_str(&String::from_utf8_lossy(&bytes));
        while let Some(pos) = buf.find("\n\n") {
            let frame = buf[..pos].to_string();
            buf.drain(..pos + 2);
            for line in frame.lines() {
                if let Some(data) = line.strip_prefix("data: ")
                    && let Ok(v) = serde_json::from_str::<serde_json::Value>(data)
                {
                    got.push(v["value"]["text"].as_str().unwrap_or_default().to_string());
                }
            }
        }
    }
    assert_eq!(
        got,
        vec!["v0", "v1", "v2"],
        "tail must stream only new messages in order"
    );
    assert!(
        handle.read_pool.connections_opened() >= 1,
        "the tail reads through the pool"
    );
}

#[tokio::test]
async fn a_cancelled_tail_stops_fetching_within_its_long_poll() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "tail-cancel-topic", 1).await;
    let state = state_for(&bootstrap, vec![]);
    let handle = handle_of(&state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app(state)).await.unwrap() });
    let res = reqwest::get(format!(
        "http://{addr}/api/clusters/test/topics/tail-cancel-topic/tail"
    ))
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let fetches = |h: &arne::cluster::ClusterHandle| {
        h.call_stats
            .report()
            .totals
            .get("Fetch")
            .copied()
            .unwrap_or(0)
    };
    assert!(fetches(&handle) >= 1, "an open tail long-polls");
    drop(res);
    tokio::time::sleep(std::time::Duration::from_millis(1_500)).await;
    let after_close = fetches(&handle);
    tokio::time::sleep(std::time::Duration::from_millis(1_500)).await;
    assert_eq!(
        fetches(&handle),
        after_close,
        "no long poll outlives the client"
    );
}

/// End-to-end "never silently skipped" guard: a confluent-framed message
/// (magic byte 0x0 + a schema id) lands on a cluster with NO schema
/// registry configured. Nothing should ever drop or hide this record — it
/// must surface as `encoding: "decode_error"` with a non-empty error and
/// the raw bytes as base64, through the `/timeline` endpoint that replaced
/// both `/messages` (browse) and `/search`: once unfiltered (a plain back
/// page) and once with `filter=key_contains` matching its (decodable) key —
/// a matched record whose *value* failed to decode must never be dropped
/// from a filtered page either.
#[tokio::test]
async fn confluent_framed_message_without_registry_surfaces_as_decode_error_everywhere() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "confluent-no-sr-topic", 1).await;
    // magic byte 0x00 + fake schema id 999 (big-endian i32), then arbitrary
    // bytes that are neither valid avro/protobuf nor meant to be — there's
    // no registry to even attempt a decode against.
    let mut payload = vec![0u8, 0, 0, 3, 231];
    payload.extend_from_slice(b"not-a-real-schema-payload");
    produce_raw(
        &bootstrap,
        "confluent-no-sr-topic",
        "confluent-key",
        &payload,
    )
    .await;
    // The "test" cluster (state_for) has no schema_registry configured.
    let state = state_for(&bootstrap, vec![]);

    // (a) Unfiltered back page from latest must show the record with its
    // value surfaced as a decode error, never silently dropped.
    let events = collect_sse(
        app(state.clone()),
        "/api/clusters/test/topics/confluent-no-sr-topic/timeline?direction=back&limit=10&anchor=latest",
        50,
    ).await;
    let matches: Vec<_> = events.iter().filter(|(n, _)| n == "match").collect();
    assert_eq!(matches.len(), 1, "events: {events:?}");
    let v = &matches[0].1["value"];
    assert_eq!(
        v["encoding"], "decode_error",
        "timeline must surface the decode failure, not skip it: {v:?}"
    );
    assert!(
        v["error"].as_str().is_some_and(|e| !e.is_empty()),
        "expected a non-empty error: {v:?}"
    );
    assert!(
        v["text"].as_str().is_some_and(|t| !t.is_empty()),
        "expected base64 raw bytes: {v:?}"
    );

    // (b) Filter on the key (which decodes fine as utf8) so the match
    // criterion doesn't depend on the value's content — the point is that a
    // record matched by its key still surfaces in a filtered timeline page
    // even though its value failed to decode.
    let events = collect_sse(
        app(state),
        "/api/clusters/test/topics/confluent-no-sr-topic/timeline?direction=back&limit=10&anchor=latest&filter=key_contains&q=confluent",
        50,
    ).await;
    let matches: Vec<_> = events.iter().filter(|(n, _)| n == "match").collect();
    assert_eq!(matches.len(), 1, "events: {events:?}");
    let (_, m) = matches[0];
    assert_eq!(
        m["value"]["encoding"], "decode_error",
        "filtered timeline must surface the decode failure too: {m:?}"
    );
    assert!(
        m["value"]["error"].as_str().is_some_and(|e| !e.is_empty()),
        "expected a non-empty error: {m:?}"
    );
    assert!(
        m["value"]["text"].as_str().is_some_and(|t| !t.is_empty()),
        "expected base64 raw bytes: {m:?}"
    );
}

#[tokio::test]
async fn timeline_first_page_is_globally_ordered_and_paginates_back() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "tl-topic", 2).await;
    // interleaved timestamps across partitions: p0 evens, p1 odds, 1000+i*10 ms after fixture start
    for i in 0..30i64 {
        produce_at(
            &bootstrap,
            "tl-topic",
            (i % 2) as i32,
            &format!("k{i}"),
            &format!("v{i}"),
            1000 + i * 10,
        )
        .await;
    }
    let state = state_for(&bootstrap, vec![]);
    let events = collect_sse(
        app(state.clone()),
        "/api/clusters/test/topics/tl-topic/timeline?direction=back&limit=10&anchor=latest",
        200,
    )
    .await;
    let matches: Vec<_> = events
        .iter()
        .filter(|(n, _)| n == "match")
        .map(|(_, m)| m.clone())
        .collect();
    assert_eq!(matches.len(), 10);
    let ts: Vec<i64> = matches
        .iter()
        .map(|m| m["timestamp_ms"].as_i64().unwrap())
        .collect();
    let mut sorted = ts.clone();
    sorted.sort();
    sorted.reverse();
    assert_eq!(ts, sorted, "page must be newest-first globally: {ts:?}");
    assert_eq!(matches[0]["value"]["text"], "v29");
    assert_eq!(matches[9]["value"]["text"], "v20");
    let (_, end) = events
        .iter()
        .find(|(n, _)| n == "page_end")
        .unwrap()
        .clone();
    assert_eq!(end["exhausted"], false);
    let cursor = end["cursor"].as_str().unwrap().to_string();

    // page 2 continues without gap or overlap
    let events2 = collect_sse(
        app(state),
        &format!(
            "/api/clusters/test/topics/tl-topic/timeline?direction=back&limit=10&cursor={}",
            urlencoding::encode(&cursor)
        ),
        200,
    )
    .await;
    let m2: Vec<_> = events2
        .iter()
        .filter(|(n, _)| n == "match")
        .map(|(_, m)| m["value"]["text"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(m2.first().unwrap(), "v19");
    assert_eq!(m2.last().unwrap(), "v10");
}

#[tokio::test]
async fn a_filtered_scan_grows_its_chunk_on_a_real_broker_and_finds_every_match_once_in_order() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "growing-scan-topic", 2).await;
    let enough_for_a_first_chunk_a_doubled_one_and_a_remainder = 7_000i64;
    let records: Vec<(i32, String, String, i64)> = (0
        ..enough_for_a_first_chunk_a_doubled_one_and_a_remainder)
        .map(|i| {
            let value = if i % 100 == 0 {
                format!("needle-{i}")
            } else {
                format!("hay-{i}")
            };
            ((i % 2) as i32, format!("k{i}"), value, 1_000 + i)
        })
        .collect();
    produce_at_many_at_once(&bootstrap, "growing-scan-topic", &records).await;
    let state = state_for(&bootstrap, vec![]);

    let events = collect_sse(
        app(state),
        "/api/clusters/test/topics/growing-scan-topic/timeline?direction=back&limit=100&anchor=latest&filter=value_contains&q=needle",
        500,
    )
    .await;

    let found: Vec<String> = events
        .iter()
        .filter(|(name, _)| name == "match")
        .map(|(_, m)| m["value"]["text"].as_str().unwrap().to_string())
        .collect();
    let every_needle_newest_first: Vec<String> = (0
        ..enough_for_a_first_chunk_a_doubled_one_and_a_remainder)
        .rev()
        .filter(|i| i % 100 == 0)
        .map(|i| format!("needle-{i}"))
        .collect();
    assert_eq!(found, every_needle_newest_first);
    let (_, end) = events.iter().find(|(name, _)| name == "page_end").unwrap();
    assert_eq!(end["exhausted"], true);
    // Leftovers make alternate chunks fetch a single partition, so chunks
    // that never grew past 2,000 records need 7 fetches for this topic.
    let fetches_if_no_chunk_grew = 7;
    let fetches = arne::kafka::fetch::fetch_call_count("growing-scan-topic");
    assert!(fetches < fetches_if_no_chunk_grew, "{fetches} fetches");
}

#[tokio::test]
async fn timeline_beginning_forward_reaches_exhaustion() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "tl-fwd-topic", 1).await;
    for i in 0..5i64 {
        produce_at(
            &bootstrap,
            "tl-fwd-topic",
            0,
            &format!("k{i}"),
            &format!("v{i}"),
            2000 + i,
        )
        .await;
    }
    let state = state_for(&bootstrap, vec![]);
    let events = collect_sse(app(state), "/api/clusters/test/topics/tl-fwd-topic/timeline?direction=forward&limit=10&anchor=beginning", 200).await;
    let m: Vec<_> = events
        .iter()
        .filter(|(n, _)| n == "match")
        .map(|(_, v)| v["value"]["text"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(m, vec!["v0", "v1", "v2", "v3", "v4"]); // forward pages are oldest-first
    let (_, end) = events
        .iter()
        .find(|(n, _)| n == "page_end")
        .unwrap()
        .clone();
    assert_eq!(end["exhausted"], true);
    assert!(end["cursor"].is_null());
}

/// I4: a pre-stream validation failure reaches `EventSource` clients as
/// generic "connection lost" (non-200 bodies are discarded wholesale), so
/// every one of these must surface as an in-stream `app_error` event on a
/// 200 SSE response — never a pre-stream 400 — exactly like an
/// anchor-resolution failure already does.
#[tokio::test]
async fn timeline_bad_direction_is_an_in_stream_error_not_a_400() {
    let bootstrap = start_kafka().await;
    let state = state_for(&bootstrap, vec![]);
    let events = collect_sse(
        app(state),
        "/api/clusters/test/topics/x/timeline?direction=sideways&limit=10&anchor=latest",
        20,
    )
    .await;
    let (_, err) = events
        .iter()
        .find(|(n, _)| n == "app_error")
        .unwrap_or_else(|| panic!("an in-stream error event: {events:?}"))
        .clone();
    assert_eq!(err["code"], "bad_request", "{err}");
}

/// Fix round 1, C1+C2 (reviewer's exact construction): p0 = [o0@100, o1@300,
/// o2@300], p1 = [o0@400, o1@400] (offset@ms after fixture start), back
/// limit 3.
///
/// C1: within an equal-timestamp tie in one partition, `Back` must break
/// ties by offset *descending* — o2 (the higher offset, same timestamp as
/// o1) must win a spot on page 1 over o1, or the wrong record gets kept.
/// C2: because of that, page 1 (which can't fit all 5 records at limit=3)
/// must NOT report `exhausted: true` — there's a whole record (o1) still
/// pending in p0.
///
/// The pagination must be loss-free end to end: across as many pages as it
/// takes, every one of the 5 (partition, offset) pairs must show up exactly
/// (no gaps — and for this monotonic-timestamp case, no overlap either).
#[tokio::test]
async fn timeline_back_ties_are_lossless_and_not_falsely_exhausted() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "tl-tie-topic", 2).await;
    produce_at(&bootstrap, "tl-tie-topic", 0, "k", "p0o0", 100).await; // p0 offset 0
    produce_at(&bootstrap, "tl-tie-topic", 0, "k", "p0o1", 300).await; // p0 offset 1
    produce_at(&bootstrap, "tl-tie-topic", 0, "k", "p0o2", 300).await; // p0 offset 2 (tied with o1)
    produce_at(&bootstrap, "tl-tie-topic", 1, "k", "p1o0", 400).await; // p1 offset 0
    produce_at(&bootstrap, "tl-tie-topic", 1, "k", "p1o1", 400).await; // p1 offset 1 (tied with o0)
    let state = state_for(&bootstrap, vec![]);

    let events1 = collect_sse(
        app(state.clone()),
        "/api/clusters/test/topics/tl-tie-topic/timeline?direction=back&limit=3&anchor=latest",
        200,
    )
    .await;
    let vals1: Vec<String> = events1
        .iter()
        .filter(|(n, _)| n == "match")
        .map(|(_, m)| m["value"]["text"].as_str().unwrap().to_string())
        .collect();
    // C1: p1's tie (o0, o1 @400) resolves o1-before-o0 (offset desc); p0's
    // tie (o1, o2 @300) resolves o2-before-o1 — o1 must NOT appear yet.
    assert_eq!(
        vals1,
        vec!["p1o1", "p1o0", "p0o2"],
        "back tie-break must keep the higher offset first: {vals1:?}"
    );
    let (_, end1) = events1
        .iter()
        .find(|(n, _)| n == "page_end")
        .unwrap()
        .clone();
    assert_eq!(
        end1["exhausted"], false,
        "C2: a page that couldn't fit everything must not claim exhaustion: {end1}"
    );
    let cursor = end1["cursor"].as_str().unwrap().to_string();

    let events2 = collect_sse(
        app(state),
        &format!(
            "/api/clusters/test/topics/tl-tie-topic/timeline?direction=back&limit=3&cursor={}",
            urlencoding::encode(&cursor)
        ),
        200,
    )
    .await;
    let vals2: Vec<String> = events2
        .iter()
        .filter(|(n, _)| n == "match")
        .map(|(_, m)| m["value"]["text"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(vals2, vec!["p0o1", "p0o0"]);
    let (_, end2) = events2
        .iter()
        .find(|(n, _)| n == "page_end")
        .unwrap()
        .clone();
    assert_eq!(end2["exhausted"], true);

    let mut seen: std::collections::HashSet<String> = vals1.into_iter().collect();
    seen.extend(vals2);
    let expected: std::collections::HashSet<String> = ["p0o0", "p0o1", "p0o2", "p1o0", "p1o1"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    assert_eq!(
        seen, expected,
        "every record must be emitted exactly once across pages"
    );
}

/// Fix round 1, C3 (reviewer's exact construction): p0 = [o0@500, o1@300,
/// o2@300] (non-monotonic: offset 0 has the *highest* timestamp), p1 =
/// [o0@100, o1@100] (offset@ms after fixture start), forward limit 3 from
/// beginning.
///
/// Originally (round 1) this asserted only that the SET of (partition,
/// offset) covered all 5 — round 1's dropped-offset cursor formula could
/// legitimately re-offer an already-emitted record on a later page (bounded
/// overlap was an accepted tradeoff then). Fix round 2 replaced truncation
/// with contiguous selection, which provably never re-offers an
/// already-taken offset (each partition's next window always starts
/// exactly where its last taking left off) — so this is now tightened to
/// assert zero duplicates as well: every (partition, offset) appears
/// exactly once across all pages, not just "at least once".
#[tokio::test]
async fn timeline_forward_nonmonotonic_timestamps_are_lossless() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "tl-nonmono-topic", 2).await;
    produce_at(&bootstrap, "tl-nonmono-topic", 0, "k", "p0o0", 500).await; // p0 offset 0 — newest timestamp, oldest offset
    produce_at(&bootstrap, "tl-nonmono-topic", 0, "k", "p0o1", 300).await; // p0 offset 1
    produce_at(&bootstrap, "tl-nonmono-topic", 0, "k", "p0o2", 300).await; // p0 offset 2 (tied with o1)
    produce_at(&bootstrap, "tl-nonmono-topic", 1, "k", "p1o0", 100).await; // p1 offset 0
    produce_at(&bootstrap, "tl-nonmono-topic", 1, "k", "p1o1", 100).await; // p1 offset 1 (tied with o0)
    let state = state_for(&bootstrap, vec![]);

    let mut seen: Vec<(i64, i64)> = Vec::new();
    let mut cursor: Option<String> = None;
    let mut exhausted = false;
    for _ in 0..10 {
        // safety bound: must terminate well before this in practice
        let path = match &cursor {
            None => "/api/clusters/test/topics/tl-nonmono-topic/timeline?direction=forward&limit=3&anchor=beginning".to_string(),
            Some(c) => format!("/api/clusters/test/topics/tl-nonmono-topic/timeline?direction=forward&limit=3&cursor={}", urlencoding::encode(c)),
        };
        let events = collect_sse(app(state.clone()), &path, 200).await;
        for (name, m) in &events {
            if name == "match" {
                seen.push((
                    m["partition"].as_i64().unwrap(),
                    m["offset"].as_i64().unwrap(),
                ));
            }
        }
        let (_, end) = events
            .iter()
            .find(|(n, _)| n == "page_end")
            .unwrap()
            .clone();
        exhausted = end["exhausted"].as_bool().unwrap();
        cursor = end["cursor"].as_str().map(str::to_string);
        if exhausted {
            break;
        }
    }
    assert!(
        exhausted,
        "must reach exhaustion within the safety bound, not loop forever"
    );
    let seen_set: std::collections::HashSet<(i64, i64)> = seen.iter().copied().collect();
    assert_eq!(
        seen.len(),
        seen_set.len(),
        "fix round 2: contiguous selection must never re-offer an already-taken record: {seen:?}"
    );
    let expected: std::collections::HashSet<(i64, i64)> =
        [(0i64, 0i64), (0, 1), (0, 2), (1, 0), (1, 1)]
            .into_iter()
            .collect();
    assert_eq!(
        seen_set, expected,
        "every (partition, offset) must be covered across pages, even with non-monotonic timestamps"
    );
}

/// Fix round 2, N1 (reviewer's probe H, Back direction — exact
/// construction): p0 = [o0@900, o1@100], p1 = [o0@800, o1@200]
/// (offset@ms after fixture start), back limit 2.
///
/// Round 1's cursor formula anchored on the *dropped* offsets:
/// `Back` new position = `max(dropped) + 1`. Here, for `Back`, the
/// position-adjacent offset in p0's window is o1 (the window's top,
/// highest offset) — but o1 has the lowest timestamp of all 4 records, so
/// it loses every global-timestamp comparison and is *always* the one
/// truncated away. That makes it the *only* dropped offset for p0 every
/// single page: `max({1}) + 1 == 2 == p0's old position`, forever — a
/// byte-identical, non-exhausted cursor (N1's livelock), reproduced here
/// deterministically (no real broker slowness needed, unlike the N3 short-
/// read case).
///
/// Fix round 2's contiguous selection can't reproduce this: p0's position
/// only ever moves by however many of its own contiguous records were
/// actually taken (0 here, since p1 wins every comparison until it's
/// exhausted) — so p0's cursor stays at 2 for exactly one page (correct:
/// nothing was skipped, nothing lost), then p1's stream empties and p0
/// takes its turn on page 2, reaching true exhaustion. All 4 records must
/// be served, cursors must strictly advance (never repeat), and — since
/// contiguous selection never overlaps — with zero duplicates.
#[tokio::test]
async fn timeline_back_position_adjacent_drop_does_not_livelock() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "tl-n1-back-topic", 2).await;
    produce_at(&bootstrap, "tl-n1-back-topic", 0, "k", "p0o0", 900).await;
    produce_at(&bootstrap, "tl-n1-back-topic", 0, "k", "p0o1", 100).await;
    produce_at(&bootstrap, "tl-n1-back-topic", 1, "k", "p1o0", 800).await;
    produce_at(&bootstrap, "tl-n1-back-topic", 1, "k", "p1o1", 200).await;
    let state = state_for(&bootstrap, vec![]);

    let mut seen: Vec<(i64, i64)> = Vec::new();
    let mut seen_cursors: Vec<String> = Vec::new();
    let mut cursor: Option<String> = None;
    let mut exhausted = false;
    for _ in 0..5 {
        let path = match &cursor {
            None => "/api/clusters/test/topics/tl-n1-back-topic/timeline?direction=back&limit=2&anchor=latest".to_string(),
            Some(c) => format!("/api/clusters/test/topics/tl-n1-back-topic/timeline?direction=back&limit=2&cursor={}", urlencoding::encode(c)),
        };
        let events = collect_sse(app(state.clone()), &path, 200).await;
        for (name, m) in &events {
            if name == "match" {
                seen.push((
                    m["partition"].as_i64().unwrap(),
                    m["offset"].as_i64().unwrap(),
                ));
            }
        }
        let (_, end) = events
            .iter()
            .find(|(n, _)| n == "page_end")
            .unwrap()
            .clone();
        exhausted = end["exhausted"].as_bool().unwrap();
        let next_cursor = end["cursor"].as_str().map(str::to_string);
        if let Some(c) = &next_cursor {
            assert!(
                !seen_cursors.contains(c),
                "cursor must strictly advance, never repeat (N1 livelock): {seen_cursors:?} then {c}"
            );
            seen_cursors.push(c.clone());
        }
        cursor = next_cursor;
        if exhausted {
            break;
        }
    }
    assert!(
        exhausted,
        "must reach exhaustion within the safety bound, not livelock"
    );
    let seen_set: std::collections::HashSet<(i64, i64)> = seen.iter().copied().collect();
    assert_eq!(
        seen.len(),
        seen_set.len(),
        "contiguous selection must never duplicate: {seen:?}"
    );
    let expected: std::collections::HashSet<(i64, i64)> =
        [(0i64, 0i64), (0, 1), (1, 0), (1, 1)].into_iter().collect();
    assert_eq!(
        seen_set, expected,
        "every record must be served, with no losses"
    );
}

/// Fix round 2, N1 (reviewer's probe I, Forward direction — mirrors probe H
/// above): same data, forward from beginning, limit 2. The livelock is
/// symmetric: p0's position-adjacent offset for `Forward` is o0 (the
/// window's bottom), which has the *highest* timestamp of all 4 — so it
/// also loses every comparison and was, under round 1, the sole "dropped"
/// offset every page, making `min(dropped) == p0's old position` forever.
#[tokio::test]
async fn timeline_forward_position_adjacent_drop_does_not_livelock() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "tl-n1-fwd-topic", 2).await;
    produce_at(&bootstrap, "tl-n1-fwd-topic", 0, "k", "p0o0", 900).await;
    produce_at(&bootstrap, "tl-n1-fwd-topic", 0, "k", "p0o1", 100).await;
    produce_at(&bootstrap, "tl-n1-fwd-topic", 1, "k", "p1o0", 800).await;
    produce_at(&bootstrap, "tl-n1-fwd-topic", 1, "k", "p1o1", 200).await;
    let state = state_for(&bootstrap, vec![]);

    let mut seen: Vec<(i64, i64)> = Vec::new();
    let mut seen_cursors: Vec<String> = Vec::new();
    let mut cursor: Option<String> = None;
    let mut exhausted = false;
    for _ in 0..5 {
        let path = match &cursor {
            None => "/api/clusters/test/topics/tl-n1-fwd-topic/timeline?direction=forward&limit=2&anchor=beginning".to_string(),
            Some(c) => format!("/api/clusters/test/topics/tl-n1-fwd-topic/timeline?direction=forward&limit=2&cursor={}", urlencoding::encode(c)),
        };
        let events = collect_sse(app(state.clone()), &path, 200).await;
        for (name, m) in &events {
            if name == "match" {
                seen.push((
                    m["partition"].as_i64().unwrap(),
                    m["offset"].as_i64().unwrap(),
                ));
            }
        }
        let (_, end) = events
            .iter()
            .find(|(n, _)| n == "page_end")
            .unwrap()
            .clone();
        exhausted = end["exhausted"].as_bool().unwrap();
        let next_cursor = end["cursor"].as_str().map(str::to_string);
        if let Some(c) = &next_cursor {
            assert!(
                !seen_cursors.contains(c),
                "cursor must strictly advance, never repeat (N1 livelock): {seen_cursors:?} then {c}"
            );
            seen_cursors.push(c.clone());
        }
        cursor = next_cursor;
        if exhausted {
            break;
        }
    }
    assert!(
        exhausted,
        "must reach exhaustion within the safety bound, not livelock"
    );
    let seen_set: std::collections::HashSet<(i64, i64)> = seen.iter().copied().collect();
    assert_eq!(
        seen.len(),
        seen_set.len(),
        "contiguous selection must never duplicate: {seen:?}"
    );
    let expected: std::collections::HashSet<(i64, i64)> =
        [(0i64, 0i64), (0, 1), (1, 0), (1, 1)].into_iter().collect();
    assert_eq!(
        seen_set, expected,
        "every record must be served, with no losses"
    );
}

/// Superseded: direction now belongs to the
/// REQUEST, not the cursor blob — a cursor minted by a back page must be
/// followable with `direction=forward` (and vice versa), since the sliding
/// window re-reads trimmed regions by flipping direction against an edge
/// cursor. The old I1 rejection (`decoded.direction != direction` → 400) is
/// gone; this replaces `timeline_cursor_direction_mismatch_is_400`.
///
/// Fixture: 2 partitions, 20 records each — p0 offset o @ ts=1000+20o, p1
/// offset o @ ts=1010+20o, every ts in ms after fixture start as
/// `fixture_time_ms` counts them (all timestamps distinct, so back/forward merge
/// order is fully determined: descending ts strictly alternates p1,p0 for
/// equal offsets). A back page anchored at ts=1200 (resolves to offset
/// 10 in both partitions) with `limit=6` takes, newest-first: p1:9(1190),
/// p0:9(1180), p1:8(1170), p0:8(1160), p1:7(1150), p0:7(1140) — so
/// M = {(0,7),(0,8),(0,9),(1,7),(1,8),(1,9)}, continuation cursor positions
/// = [(0,7),(1,7)] (the lowest offset taken per partition), NOT exhausted
/// (offsets 0..6 remain below). Following that continuation cursor with
/// `direction=forward&limit=6` must be accepted (not 400) and must read
/// forward from those same positions, oldest-first: p0:7(1140), p1:7(1150),
/// p0:8(1160), p1:8(1170), p0:9(1180), p1:9(1190) — exactly M again. This is
/// the bound-symmetry the design relies on: a Back page's ending position
/// (exclusive upper for continuing further back) is numerically identical
/// to a Forward request's starting inclusive lower bound for re-reading
/// that same span forward.
#[tokio::test]
async fn timeline_direction_flip_reads_back_pages_continuation_forward_and_gets_it_back() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "tl-flip-topic", 2).await;
    produce_interleaved_fixture(&bootstrap, "tl-flip-topic").await;
    let state = state_for(&bootstrap, vec![]);

    let expected_m: std::collections::HashSet<(i64, i64)> =
        [(0i64, 7i64), (0, 8), (0, 9), (1, 7), (1, 8), (1, 9)]
            .into_iter()
            .collect();

    let back = collect_sse(
        app(state.clone()),
        &format!(
            "/api/clusters/test/topics/tl-flip-topic/timeline?direction=back&limit=6&anchor=timestamp&ts_ms={}",
            fixture_time_ms(1200)
        ),
        200,
    ).await;
    let m = offsets_of(&back);
    assert_eq!(m, expected_m, "back page: {m:?}");
    let (_, back_end) = back
        .iter()
        .find(|(n, _)| n == "page_end")
        .expect("page_end present")
        .clone();
    assert_eq!(
        back_end["exhausted"], false,
        "20 records exist below the anchor, only 6 taken: {back_end}"
    );
    let continuation = back_end["cursor"]
        .as_str()
        .expect("non-exhausted page must carry a continuation cursor")
        .to_string();
    let decoded = arne::message::timeline::Cursor::decode(&continuation).unwrap();
    assert_eq!(
        decoded.positions,
        vec![(0, 7), (1, 7)],
        "continuation must sit at the lowest offset taken per partition"
    );

    // The decoded blob is still tagged `direction: Back` (minted by a back
    // page) — following it with `direction=forward` must be honored, not
    // rejected, per v1.6's direction-belongs-to-the-request ruling.
    assert_eq!(decoded.direction, arne::message::timeline::Direction::Back);
    let forward = collect_sse(
        app(state),
        &format!(
            "/api/clusters/test/topics/tl-flip-topic/timeline?direction=forward&limit=6&cursor={}",
            urlencoding::encode(&continuation)
        ),
        200,
    )
    .await;
    assert!(
        forward.iter().all(|(n, _)| n != "app_error"),
        "direction flip must not error: {forward:?}"
    );
    let f = offsets_of(&forward);
    assert_eq!(
        f, expected_m,
        "forward-from-the-back-page's-own-continuation-cursor must read back exactly M: {f:?}"
    );
}

/// Anchor partition property (binding acceptance test): for
/// anchor=timestamp, `back(anchor)` and `forward(anchor)` split the topic
/// disjointly and completely per partition — reading upward from a jump's
/// anchor is gap-free and overlap-free against the downward read. Same
/// fixture and anchor as the direction-flip test above (ts=1200 resolves
/// to offset 10 in both partitions), but here each direction is its own
/// independent anchor request (no cursor involved) with a generous limit/
/// budget so each single page reaches its true watermark edge.
#[tokio::test]
async fn timeline_anchor_timestamp_back_and_forward_split_disjointly_and_completely() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "tl-anchor-split-topic", 2).await;
    produce_interleaved_fixture(&bootstrap, "tl-anchor-split-topic").await;
    let state = state_for(&bootstrap, vec![]);

    let older_half: std::collections::HashSet<(i64, i64)> = (0..2i64)
        .flat_map(|p| (0..10i64).map(move |o| (p, o)))
        .collect();
    let newer_half: std::collections::HashSet<(i64, i64)> = (0..2i64)
        .flat_map(|p| (10..20i64).map(move |o| (p, o)))
        .collect();

    let back = collect_sse(
        app(state.clone()),
        &format!(
            "/api/clusters/test/topics/tl-anchor-split-topic/timeline?direction=back&limit=500&anchor=timestamp&ts_ms={}",
            fixture_time_ms(1200)
        ),
        200,
    ).await;
    let (_, back_end) = back
        .iter()
        .find(|(n, _)| n == "page_end")
        .expect("page_end present")
        .clone();
    assert_eq!(back_end["exhausted"], true, "back: {back_end}");
    let m = offsets_of(&back);
    assert_eq!(
        m, older_half,
        "back(anchor) must cover exactly the records below the anchor: {m:?}"
    );

    let forward = collect_sse(
        app(state),
        &format!(
            "/api/clusters/test/topics/tl-anchor-split-topic/timeline?direction=forward&limit=500&anchor=timestamp&ts_ms={}",
            fixture_time_ms(1200)
        ),
        200,
    ).await;
    let (_, forward_end) = forward
        .iter()
        .find(|(n, _)| n == "page_end")
        .expect("page_end present")
        .clone();
    assert_eq!(forward_end["exhausted"], true, "forward: {forward_end}");
    let f = offsets_of(&forward);
    assert_eq!(
        f, newer_half,
        "forward(anchor) must cover exactly the records at/above the anchor: {f:?}"
    );

    assert!(
        f.is_disjoint(&m),
        "back(anchor) and forward(anchor) must not overlap: back={m:?} forward={f:?}"
    );
    let mut union = m.clone();
    union.extend(&f);
    let full: std::collections::HashSet<(i64, i64)> =
        older_half.union(&newer_half).copied().collect();
    assert_eq!(
        union, full,
        "back(anchor) ∪ forward(anchor) must cover every fixture record exactly once: {union:?}"
    );
}

/// Owner ruling 2026-08-15: a forward offset-anchor jump aligns EVERY
/// partition at the anchored message's own timestamp instead of pinning
/// everyone else at their high watermark (`Anchor::Offset`'s old,
/// deliberately-simpler behavior, which the owner flagged as reading
/// broken). Same fixture as the timestamp-anchor split test above (ts=
/// 1200 resolves to offset 10 in both partitions) — anchoring at partition
/// 0 offset 10 (mid-topic, ts=1200) directly, forward, must land EXACTLY
/// the same set of matches as a forward timestamp anchor at ts=1200
/// does: the anchored partition's target offset as its own oldest
/// row, every other partition aligned at-or-after that instant, and
/// nothing lost relative to the timestamp-anchor equivalent.
#[tokio::test]
async fn timeline_offset_anchor_forward_aligns_all_partitions_at_the_targets_timestamp() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "tl-offset-forward-align-topic", 2).await;
    produce_interleaved_fixture(&bootstrap, "tl-offset-forward-align-topic").await;
    let state = state_for(&bootstrap, vec![]);

    // Same "newer half" the timestamp-anchor split test proves forward(ts=
    // 1200) covers exactly: offsets 10..19 in both partitions.
    let expected: std::collections::HashSet<(i64, i64)> = (0..2i64)
        .flat_map(|p| (10..20i64).map(move |o| (p, o)))
        .collect();

    let events = collect_sse(
        app(state),
        "/api/clusters/test/topics/tl-offset-forward-align-topic/timeline?direction=forward&limit=500&anchor=offset&partition=0&offset=10",
        200,
    ).await;
    assert!(
        events.iter().all(|(n, _)| n != "app_error"),
        "offset-anchor forward must not error: {events:?}"
    );
    let (_, end) = events
        .iter()
        .find(|(n, _)| n == "page_end")
        .expect("page_end present")
        .clone();
    assert_eq!(end["exhausted"], true, "{end}");
    let m = offsets_of(&events);
    assert_eq!(
        m, expected,
        "must align exactly like a timestamp anchor at the target's own ts (nothing lost, nothing extra): {m:?}"
    );

    // The anchored partition's own target is its OLDEST row: no partition-0
    // offset below 10 appears anywhere in the page.
    let p0_offsets: Vec<i64> = m
        .iter()
        .filter(|&&(p, _)| p == 0)
        .map(|&(_, o)| o)
        .collect();
    assert_eq!(
        *p0_offsets.iter().min().unwrap(),
        10,
        "partition 0's target offset must be the oldest row for its own partition"
    );
}

/// Review fix (M1+M2, 2026-08-15): a bad forward offset anchor (no message
/// at the exact target) used to 400 BEFORE the SSE stream opened —
/// `EventSource` discards a non-200 body wholesale, so the frontend showed
/// generic "connection lost" instead of the real, honest reason. It must
/// now arrive as an IN-STREAM `error` event instead: status 200, a real SSE
/// response, whose terminal event is `error` (not `page_end`), carrying the
/// same ApiError envelope (`code`/`message`/`cluster`/`retriable`) any
/// mid-scan failure already uses. This case targets a genuine compaction-
/// style hole: `produce_transactional` leaves a real, unaddressable control
/// record at offset `count` (the commit marker) — anchoring exactly there
/// has no message to resolve a timestamp from.
#[tokio::test]
async fn timeline_offset_anchor_forward_at_a_hole_reports_an_in_stream_error_not_a_400() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "tl-offset-forward-hole-topic", 1).await;
    produce_transactional(&bootstrap, "tl-offset-forward-hole-topic", 5).await;
    let state = state_for(&bootstrap, vec![]);

    // `collect_sse` itself asserts status 200 — a real SSE response, never
    // a pre-stream error status (see its own doc comment/assertion).
    let events = collect_sse(
        app(state),
        "/api/clusters/test/topics/tl-offset-forward-hole-topic/timeline?direction=forward&limit=100&anchor=offset&partition=0&offset=5",
        20,
    ).await;
    assert!(
        events.iter().all(|(n, _)| n != "match"),
        "no message exists at the hole: {events:?}"
    );
    assert!(
        !events.iter().any(|(n, _)| n == "page_end"),
        "must end in error, not page_end: {events:?}"
    );
    let (_, err) = events
        .iter()
        .find(|(n, _)| n == "app_error")
        .unwrap_or_else(|| panic!("an in-stream error event: {events:?}"))
        .clone();
    assert_eq!(err["code"], "bad_request", "{err}");
    assert!(
        err["message"]
            .as_str()
            .unwrap()
            .contains("partition 0 offset 5"),
        "message must honestly name the exact target: {err}",
    );
    assert_eq!(err["retriable"], false, "{err}");
}

/// Review fix (M1+M2, continued): the "unexercised past-watermark path" —
/// an offset anchor pointing entirely past the topic's current tail (not a
/// mid-topic hole). Confirms `fetch_one_record_blocking` doesn't quietly
/// resolve to some OTHER real record via `auto.offset.reset` (not set
/// anywhere in this codebase — its default only ever applies to
/// subscribe()-based consumption, never to `assign()`'s explicit offsets,
/// but this pins the behavior empirically rather than by inference): must
/// report the SAME honest in-stream error, never a `match` for a record the
/// user never asked for.
#[tokio::test]
async fn timeline_offset_anchor_forward_past_the_high_watermark_reports_an_in_stream_error_not_a_wrong_record()
 {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "tl-offset-forward-past-tail-topic", 1).await;
    produce(&bootstrap, "tl-offset-forward-past-tail-topic", 5).await; // offsets 0..4, high watermark 5
    let state = state_for(&bootstrap, vec![]);

    let events = collect_sse(
        app(state),
        "/api/clusters/test/topics/tl-offset-forward-past-tail-topic/timeline?direction=forward&limit=100&anchor=offset&partition=0&offset=5000",
        20,
    ).await;
    assert!(
        events.iter().all(|(n, _)| n != "match"),
        "no wrong record may be silently returned: {events:?}"
    );
    let (_, err) = events
        .iter()
        .find(|(n, _)| n == "app_error")
        .unwrap_or_else(|| panic!("an in-stream error event: {events:?}"))
        .clone();
    assert_eq!(err["code"], "bad_request", "{err}");
    assert!(
        err["message"]
            .as_str()
            .unwrap()
            .contains("partition 0 offset 5000"),
        "message must honestly name the exact target: {err}",
    );
}

/// Documents and locks down the cursor's wire-format contract (
/// "a documented, client-constructible format"): base64 of the compact JSON
/// `{"direction":"back"|"forward","positions":[[partition,offset],...]}`.
/// This builds that JSON *by hand* — the way an external client would, with
/// no access to the Rust `Cursor` type — and asserts the backend accepts
/// and honors it. Single-partition topic, 10 records (offsets 0..9, values
/// "v0".."v9"): a hand-built forward cursor at position 5 must yield offsets
/// 5..9 and reach the high watermark.
#[tokio::test]
async fn timeline_accepts_a_client_constructed_cursor() {
    use base64::Engine as _;

    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "tl-client-cursor-topic", 1).await;
    produce(&bootstrap, "tl-client-cursor-topic", 10).await;
    let state = state_for(&bootstrap, vec![]);

    let client_json = serde_json::json!({ "direction": "forward", "positions": [[0, 5]] });
    let client_cursor = base64::engine::general_purpose::STANDARD.encode(client_json.to_string());

    let events = collect_sse(
        app(state),
        &format!("/api/clusters/test/topics/tl-client-cursor-topic/timeline?direction=forward&limit=10&cursor={}", urlencoding::encode(&client_cursor)),
        200,
    ).await;
    assert!(
        events.iter().all(|(n, _)| n != "app_error"),
        "hand-built cursor must be accepted: {events:?}"
    );
    let values: Vec<String> = events
        .iter()
        .filter(|(n, _)| n == "match")
        .map(|(_, m)| m["value"]["text"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        values,
        vec!["v5", "v6", "v7", "v8", "v9"],
        "must honor the hand-built position exactly: {values:?}"
    );
    let (_, end) = events
        .iter()
        .find(|(n, _)| n == "page_end")
        .expect("page_end present")
        .clone();
    assert_eq!(end["exhausted"], true, "{end}");
}

/// M1 fix (review finding): `Cursor.direction` is documented as
/// "informational only" but was a serde-required field with no default —
/// a client following that doc and omitting `direction` entirely would get
/// a 400 on a perfectly valid cursor. Now `#[serde(default)]`'d: a
/// hand-built cursor carrying ONLY `positions` (no `direction` key at all)
/// must decode and work end-to-end, identically to
/// `timeline_accepts_a_client_constructed_cursor` above.
#[tokio::test]
async fn timeline_accepts_a_client_cursor_without_direction_field() {
    use base64::Engine as _;

    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "tl-client-cursor-no-direction-topic", 1).await;
    produce(&bootstrap, "tl-client-cursor-no-direction-topic", 10).await;
    let state = state_for(&bootstrap, vec![]);

    // No "direction" key at all — just the payload that actually matters.
    let client_json = serde_json::json!({ "positions": [[0, 5]] });
    let client_cursor = base64::engine::general_purpose::STANDARD.encode(client_json.to_string());

    let events = collect_sse(
        app(state),
        &format!("/api/clusters/test/topics/tl-client-cursor-no-direction-topic/timeline?direction=forward&limit=10&cursor={}", urlencoding::encode(&client_cursor)),
        200,
    ).await;
    assert!(
        events.iter().all(|(n, _)| n != "app_error"),
        "cursor without a direction field must be accepted: {events:?}"
    );
    let values: Vec<String> = events
        .iter()
        .filter(|(n, _)| n == "match")
        .map(|(_, m)| m["value"]["text"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        values,
        vec!["v5", "v6", "v7", "v8", "v9"],
        "must honor the position exactly even without direction: {values:?}"
    );
    let (_, end) = events
        .iter()
        .find(|(n, _)| n == "page_end")
        .expect("page_end present")
        .clone();
    assert_eq!(end["exhausted"], true, "{end}");
}

/// Fix round 1, M2: `limit=0` is nonsensical (an empty page forever) and
/// must 400, not silently return zero records forever.
#[tokio::test]
async fn timeline_limit_zero_is_an_in_stream_error_not_a_400() {
    let bootstrap = start_kafka().await;
    let state = state_for(&bootstrap, vec![]);
    let events = collect_sse(
        app(state),
        "/api/clusters/test/topics/x/timeline?direction=back&limit=0&anchor=latest",
        20,
    )
    .await;
    let (_, err) = events
        .iter()
        .find(|(n, _)| n == "app_error")
        .unwrap_or_else(|| panic!("an in-stream error event: {events:?}"))
        .clone();
    assert_eq!(err["code"], "bad_request", "{err}");
}

/// Params are still validated before the cluster registry lookup even now
/// that a bad request surfaces in-stream: a client typo'ing both the
/// cluster name and a param sees the param error, not `cluster_not_found` —
/// proven here by using an unregistered cluster name and getting the
/// *param* error back, not a failure that ever touched the registry.
#[tokio::test]
async fn timeline_bad_params_on_unknown_cluster_reports_the_param_error() {
    let bootstrap = start_kafka().await;
    let state = state_for(&bootstrap, vec![]);
    let events = collect_sse(
        app(state),
        "/api/clusters/ghost/topics/x/timeline?direction=sideways&limit=10&anchor=latest",
        20,
    )
    .await;
    let (_, err) = events
        .iter()
        .find(|(n, _)| n == "app_error")
        .unwrap_or_else(|| panic!("an in-stream error event: {events:?}"))
        .clone();
    assert_eq!(err["code"], "bad_request", "{err}");
}

/// A malformed cursor (not valid base64+JSON) must reach the client the
/// same way every other pre-stream validation failure does: an in-stream
/// `app_error`, never a pre-stream body `EventSource` would discard.
#[tokio::test]
async fn timeline_bad_cursor_is_an_in_stream_error() {
    let bootstrap = start_kafka().await;
    let state = state_for(&bootstrap, vec![]);
    let events = collect_sse(
        app(state),
        "/api/clusters/test/topics/x/timeline?direction=back&limit=10&cursor=not-valid-base64-json",
        20,
    )
    .await;
    let (_, err) = events
        .iter()
        .find(|(n, _)| n == "app_error")
        .unwrap_or_else(|| panic!("an in-stream error event: {events:?}"))
        .clone();
    assert_eq!(err["code"], "bad_request", "{err}");
    assert!(
        err["message"].as_str().unwrap().contains("bad cursor"),
        "{err}"
    );
}

/// I2: a query string axum's `Query<T>` would otherwise reject at
/// deserialization time (a non-numeric `limit`) must report the same
/// structured envelope every other bad request does — in-stream, per I4,
/// since this endpoint is SSE-consumed — never axum's default
/// `text/plain` rejection body.
#[tokio::test]
async fn timeline_non_numeric_limit_is_an_in_stream_error_not_text_plain() {
    let bootstrap = start_kafka().await;
    let state = state_for(&bootstrap, vec![]);
    let events = collect_sse(
        app(state),
        "/api/clusters/test/topics/x/timeline?direction=back&limit=abc&anchor=latest",
        20,
    )
    .await;
    let (_, err) = events
        .iter()
        .find(|(n, _)| n == "app_error")
        .unwrap_or_else(|| panic!("an in-stream error event: {events:?}"))
        .clone();
    assert_eq!(err["code"], "bad_request", "{err}");
}

/// I2: a missing required query field (`direction`) must likewise report
/// the structured envelope in-stream, never axum's default
/// "missing field `direction`" `text/plain` rejection.
#[tokio::test]
async fn timeline_missing_direction_is_an_in_stream_error_not_text_plain() {
    let bootstrap = start_kafka().await;
    let state = state_for(&bootstrap, vec![]);
    let events = collect_sse(
        app(state),
        "/api/clusters/test/topics/x/timeline?limit=5&anchor=latest",
        20,
    )
    .await;
    let (_, err) = events
        .iter()
        .find(|(n, _)| n == "app_error")
        .unwrap_or_else(|| panic!("an in-stream error event: {events:?}"))
        .clone();
    assert_eq!(err["code"], "bad_request", "{err}");
}

/// Fix round 3, N4 + N6 (reviewer's exact reproduction): a real Kafka
/// transactional producer commits `count` records to a single-partition
/// topic. The commit leaves a legitimate offset hole (the transaction's own
/// control record, never delivered by `poll()`) at the offset immediately
/// below the high watermark — a perfectly healthy topic, zero broker
/// slowness, zero compaction.
///
/// Before this fix, `back`/`latest` on this topic terminated in a
/// `kafka_error` with zero rows (round 2's N3 short-read guard mistook the
/// hole at the position-adjacent offset for a short read on *every*
/// partition, tripping the "no progress" guard), and `forward`/`beginning`
/// returned all the records but with `exhausted: false` (round 2's
/// count-based cursor math, N6, landed 1 offset short of the true low/high
/// watermark because it subtracted a record *count* across a range that
/// actually spanned one more offset than that — the hole).
///
/// N4 (fetch completeness) and N6 (offset-exact cursor math) fixed together:
/// a fully-scanned (complete) partition's holes are trusted as legitimate,
/// and the cursor advances to the exact min/max *offset* actually taken,
/// not a record count — so a single page correctly reaches `exhausted:
/// true` with no error, in both directions.
#[tokio::test]
async fn timeline_transactional_commit_hole_is_not_a_short_read() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "tl-txn-topic", 1).await;
    produce_transactional(&bootstrap, "tl-txn-topic", 4).await;
    let state = state_for(&bootstrap, vec![]);

    let back = collect_sse(
        app(state.clone()),
        "/api/clusters/test/topics/tl-txn-topic/timeline?direction=back&limit=10&anchor=latest",
        200,
    )
    .await;
    assert!(
        back.iter().all(|(n, _)| n != "app_error"),
        "back must not error on a legitimate transaction-commit hole: {back:?}"
    );
    let back_matches: Vec<_> = back.iter().filter(|(n, _)| n == "match").collect();
    assert_eq!(back_matches.len(), 4, "back: {back:?}");
    let (_, back_end) = back
        .iter()
        .find(|(n, _)| n == "page_end")
        .expect("page_end present")
        .clone();
    assert_eq!(back_end["exhausted"], true, "back: {back_end}");
    assert!(back_end["cursor"].is_null());

    let forward = collect_sse(app(state), "/api/clusters/test/topics/tl-txn-topic/timeline?direction=forward&limit=10&anchor=beginning", 200).await;
    assert!(
        forward.iter().all(|(n, _)| n != "app_error"),
        "forward must not error on a legitimate transaction-commit hole: {forward:?}"
    );
    let forward_matches: Vec<_> = forward.iter().filter(|(n, _)| n == "match").collect();
    assert_eq!(forward_matches.len(), 4, "forward: {forward:?}");
    let (_, forward_end) = forward
        .iter()
        .find(|(n, _)| n == "page_end")
        .expect("page_end present")
        .clone();
    assert_eq!(forward_end["exhausted"], true, "forward: {forward_end}");
    assert!(forward_end["cursor"].is_null());
}

/// Fix round 3, N5: a cursor decoded to positions `[(0, 0), (99, 5)]`
/// against a 1-partition topic (no watermark entry for partition 99) must
/// behave as if positions were just `[(0, 0)]` — the unknown partition is
/// dropped, not carried through forever with nothing to clamp or exhaust it
/// against (which, before this fix, could keep the page's overall
/// `exhausted` stuck at `false` even once the real partition finished).
#[tokio::test]
async fn timeline_cursor_with_unknown_partition_terminates_properly() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "tl-unknown-partition-topic", 1).await;
    produce(&bootstrap, "tl-unknown-partition-topic", 3).await;
    let state = state_for(&bootstrap, vec![]);

    let cursor = arne::message::timeline::Cursor {
        direction: arne::message::timeline::Direction::Forward,
        positions: vec![(0, 0), (99, 5)],
    }
    .encode();
    let events = collect_sse(
        app(state),
        &format!("/api/clusters/test/topics/tl-unknown-partition-topic/timeline?direction=forward&limit=10&cursor={}", urlencoding::encode(&cursor)),
        200,
    ).await;
    assert!(
        events.iter().all(|(n, _)| n != "app_error"),
        "unknown partition in cursor must not error: {events:?}"
    );
    let matches: Vec<_> = events.iter().filter(|(n, _)| n == "match").collect();
    assert_eq!(matches.len(), 3, "events: {events:?}");
    let (_, end) = events
        .iter()
        .find(|(n, _)| n == "page_end")
        .expect("page_end present")
        .clone();
    assert_eq!(
        end["exhausted"], true,
        "must terminate properly, not get stuck on the phantom partition: {end}"
    );
    assert!(end["cursor"].is_null());
}

/// Filter params are validated the same way direction/limit/cursor already
/// are — an unknown filter kind, a missing `q`, or `json_eq` missing its
/// `path` — but now (I4) that validation failure is an in-stream
/// `app_error` on a 200 SSE response, never a pre-stream body
/// `EventSource` would discard.
#[tokio::test]
async fn timeline_bad_filter_params_are_an_in_stream_error() {
    let bootstrap = start_kafka().await;
    let state = state_for(&bootstrap, vec![]);

    let events = collect_sse(
        app(state.clone()),
        "/api/clusters/test/topics/x/timeline?direction=back&limit=10&anchor=latest&filter=sideways&q=x",
        20,
    ).await;
    let (_, err) = events
        .iter()
        .find(|(n, _)| n == "app_error")
        .unwrap_or_else(|| panic!("unknown filter kind: {events:?}"))
        .clone();
    assert_eq!(err["code"], "bad_request", "{err}");

    let events = collect_sse(
        app(state.clone()),
        "/api/clusters/test/topics/x/timeline?direction=back&limit=10&anchor=latest&filter=contains",
        20,
    ).await;
    let (_, err) = events
        .iter()
        .find(|(n, _)| n == "app_error")
        .unwrap_or_else(|| panic!("missing q: {events:?}"))
        .clone();
    assert_eq!(err["code"], "bad_request", "{err}");

    let events = collect_sse(
        app(state),
        "/api/clusters/test/topics/x/timeline?direction=back&limit=10&anchor=latest&filter=json_eq&q=42",
        20,
    ).await;
    let (_, err) = events
        .iter()
        .find(|(n, _)| n == "app_error")
        .unwrap_or_else(|| panic!("json_eq missing path: {events:?}"))
        .clone();
    assert_eq!(err["code"], "bad_request", "{err}");
}

#[tokio::test]
async fn timeline_filter_scans_until_limit_with_progress() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "tl-filter-topic", 1).await;
    let records: Vec<(String, String, i64)> = (0..200i64)
        .map(|i| {
            let v = if i % 20 == 0 {
                format!("special-{i}")
            } else {
                format!("noise-{i}")
            };
            (format!("k{i}"), v, 3000 + i)
        })
        .collect();
    produce_at_many(&bootstrap, "tl-filter-topic", 0, &records).await;
    let state = state_for(&bootstrap, vec![]);
    let events = collect_sse(app(state), "/api/clusters/test/topics/tl-filter-topic/timeline?direction=back&limit=5&anchor=latest&filter=contains&q=special", 300).await;
    let m: Vec<_> = events
        .iter()
        .filter(|(n, _)| n == "match")
        .map(|(_, v)| v["value"]["text"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(m.len(), 5);
    assert!(m.iter().all(|t| t.starts_with("special-")));
    assert!(
        events.iter().any(|(n, _)| n == "progress"),
        "expected progress events"
    );
    let (_, end) = events
        .iter()
        .find(|(n, _)| n == "page_end")
        .unwrap()
        .clone();
    assert_eq!(end["exhausted"], false);
    assert!(end["cursor"].is_string());
}

#[tokio::test]
async fn timeline_filter_budget_exhaustion_reports_and_continues() {
    use arne::config::Limits;
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "tl-budget-topic", 1).await;
    let records: Vec<(String, String, i64)> = (0..300i64)
        .map(|i| {
            let v = if i == 10 {
                "needle".to_string()
            } else {
                format!("hay-{i}")
            };
            (format!("k{i}"), v, 4000 + i)
        })
        .collect();
    produce_at_many(&bootstrap, "tl-budget-topic", 0, &records).await;
    let mut state = state_for(&bootstrap, vec![]);
    state.limits = std::sync::Arc::new(Limits {
        timeline_scan_budget: 100,
        ..(*state.limits).clone()
    });
    // back from latest with budget 100: scans offsets 200..300, finds nothing, stops un-exhausted
    let events = collect_sse(app(state.clone()), "/api/clusters/test/topics/tl-budget-topic/timeline?direction=back&limit=5&anchor=latest&filter=contains&q=needle", 300).await;
    let m = events.iter().filter(|(n, _)| n == "match").count();
    assert_eq!(m, 0);
    let (_, end) = events
        .iter()
        .find(|(n, _)| n == "page_end")
        .unwrap()
        .clone();
    assert_eq!(end["exhausted"], false, "budget stop is not edge: {end}");
    let c1 = end["cursor"].as_str().unwrap().to_string();
    // two more budgeted continues reach the needle at offset 10
    let events2 = collect_sse(app(state.clone()), &format!("/api/clusters/test/topics/tl-budget-topic/timeline?direction=back&limit=5&cursor={}&filter=contains&q=needle", urlencoding::encode(&c1)), 300).await;
    let c2 = events2.iter().find(|(n, _)| n == "page_end").unwrap().1["cursor"]
        .as_str()
        .unwrap()
        .to_string();
    let events3 = collect_sse(app(state), &format!("/api/clusters/test/topics/tl-budget-topic/timeline?direction=back&limit=5&cursor={}&filter=contains&q=needle", urlencoding::encode(&c2)), 300).await;
    let found: Vec<_> = events3
        .iter()
        .filter(|(n, _)| n == "match")
        .map(|(_, v)| v["value"]["text"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(found, vec!["needle"]);
}

/// Code review fix: with multiple partitions, `per_partition_share`'s
/// `.max(1)` floor (once `remaining_budget < active_partitions`) let a
/// chunk's *potential* charge (`span * windows.len()`) exceed the actual
/// remaining budget by up to `active_partitions - 1` records — the budget
/// is a hard per-request cap, not a rough target, so a page must never
/// report having scanned more than it was allowed to. Three partitions,
/// plenty of real data in each (so none reach their own edge for many
/// chunks), and a tiny budget of 4 force exactly the failure mode: chunk 0
/// legitimately spends 3 (1 offset per partition), leaving 1 — but chunk
/// 1's naive per-partition floor of 1 again times 3 partitions would spend
/// 3 more, landing on 6 total against a budget of 4.
#[tokio::test]
async fn timeline_budget_never_overshoots_with_multiple_partitions() {
    use arne::config::Limits;
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "tl-budget-multi-topic", 3).await;
    for p in 0..3i32 {
        let records: Vec<(String, String, i64)> = (0..20i64)
            .map(|i| (format!("k{p}-{i}"), format!("v{p}-{i}"), 1000 + i))
            .collect();
        produce_at_many(&bootstrap, "tl-budget-multi-topic", p, &records).await;
    }
    let mut state = state_for(&bootstrap, vec![]);
    state.limits = std::sync::Arc::new(Limits {
        timeline_scan_budget: 4,
        ..(*state.limits).clone()
    });

    let events = collect_sse(app(state), "/api/clusters/test/topics/tl-budget-multi-topic/timeline?direction=back&limit=100&anchor=latest", 300).await;
    let max_scanned = events
        .iter()
        .filter(|(n, _)| n == "progress")
        .map(|(_, v)| v["scanned"].as_u64().unwrap())
        .max()
        .unwrap_or(0);
    assert!(
        max_scanned <= 4,
        "budget must never be overshot: max reported scanned = {max_scanned}, events: {events:?}"
    );
    let (_, end) = events
        .iter()
        .find(|(n, _)| n == "page_end")
        .unwrap()
        .clone();
    assert_eq!(
        end["exhausted"], false,
        "3x20 records over a budget of 4 cannot be exhausted: {end}"
    );
}

/// Empty-page contract amendment: the scan budget bounds unfiltered hole
/// traversal too, so a page whose first window is entirely a legitimate
/// offset hole must keep chunk-scanning *within the same request* rather
/// than handing back an empty, non-exhausted page. A single committed
/// transaction with exactly one real message leaves exactly this shape: the
/// topic's very last offset is the transaction's own control record (never
/// delivered by `poll()`), with the one real message sitting immediately
/// below it. `back`/`latest`/`limit=1` makes the very *first* chunk (span
/// 1, an unfiltered page's chunk-0 span always equals `limit`) land
/// exactly on that trailing hole — zero matches, but not exhausted, since
/// the real message is still there — so the only way this test can pass is
/// if `run_page` keeps scanning into a second, larger chunk within this
/// same request instead of returning the hole as an empty page.
#[tokio::test]
async fn timeline_unfiltered_page_crosses_a_hole_in_one_request() {
    let bootstrap = start_kafka().await;
    create_topic(&bootstrap, "tl-hole-topic", 1).await;
    produce_transactional(&bootstrap, "tl-hole-topic", 1).await;
    let state = state_for(&bootstrap, vec![]);

    let events = collect_sse(
        app(state),
        "/api/clusters/test/topics/tl-hole-topic/timeline?direction=back&limit=1&anchor=latest",
        200,
    )
    .await;
    assert!(
        events.iter().all(|(n, _)| n != "app_error"),
        "must not error crossing a legitimate hole region: {events:?}"
    );
    let m: Vec<_> = events
        .iter()
        .filter(|(n, _)| n == "match")
        .map(|(_, v)| v["value"]["text"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        m,
        vec!["v0"],
        "a single request must cross the trailing hole and return the real record beyond it: {events:?}"
    );
    let (_, end) = events
        .iter()
        .find(|(n, _)| n == "page_end")
        .unwrap()
        .clone();
    assert_eq!(
        end["exhausted"], true,
        "the one real record is everything in the topic: {end}"
    );
    assert!(end["cursor"].is_null());
}

/// Final-review C1 (MUST-FIX, pairs with the ledger's own deferred item): a
/// client that disconnects mid-scan must actually stop the scan, not leave a
/// detached task spinning. Before the fix, `run_page`'s outer chunk loop
/// never checked its own `cancelled` flag and swallowed `Progress` send
/// errors — once the receiver dropped (client gone), the loop kept iterating
/// forever, minting a fresh `BaseConsumer` every pass (`fetch_call_count`
/// growing without bound) because a cancelled fetch always returns
/// zero-progress, so budget/edge never advance either.
///
/// Two partitions on purpose: partition 1 is small enough to hit its own low
/// watermark within the first chunk, freeing up leftover scan budget for a
/// genuine second chunk on partition 0 — that's what guarantees the scan
/// still has real work pending (not yet exhausted, budget not yet spent)
/// at the moment the client is dropped, so only the missing cancellation
/// check stands between "stop" and "spin forever".
#[tokio::test]
async fn timeline_scan_stops_on_client_disconnect() {
    use arne::config::Limits;
    use arne::message::fetch::fetch_call_count;
    use futures_util::StreamExt;

    let bootstrap = start_kafka().await;
    let topic = "tl-disconnect-topic";
    create_topic(&bootstrap, topic, 2).await;
    let big: Vec<(String, String, i64)> = (0..60i64)
        .map(|i| (format!("k{i}"), format!("noise-{i}"), 6000 + i))
        .collect();
    produce_at_many(&bootstrap, topic, 0, &big).await;
    let small: Vec<(String, String, i64)> = (0..5i64)
        .map(|i| (format!("k{i}"), format!("noise-{i}"), 6000 + i))
        .collect();
    produce_at_many(&bootstrap, topic, 1, &small).await;

    let mut state = state_for(&bootstrap, vec![]);
    // Small enough that chunk 0 leaves genuine slack (some budget unspent,
    // not exhausted) once partition 1 hits its edge — see doc comment above.
    state.limits = std::sync::Arc::new(Limits {
        timeline_scan_budget: 30,
        ..(*state.limits).clone()
    });

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app(state)).await.unwrap() });

    let before = fetch_call_count(topic);
    let res = reqwest::get(format!(
        "http://{addr}/api/clusters/test/topics/{topic}/timeline?direction=back&limit=1000000&anchor=latest&filter=contains&q=never-matches-anything"
    ))
    .await
    .unwrap();
    assert_eq!(res.status(), 200);

    // Read exactly one SSE frame so the scan has genuinely started (at least
    // one real fetch happened) before pulling the rug — a real "mid-scan"
    // disconnect, not a connection that never got used.
    let mut stream = res.bytes_stream();
    let mut buf = String::new();
    while !buf.contains("\n\n") {
        let chunk = stream
            .next()
            .await
            .expect("expected at least one SSE frame before disconnect")
            .unwrap();
        buf.push_str(&String::from_utf8_lossy(&chunk));
    }
    drop(stream); // client disconnects mid-scan

    // Settle, then sample the fetch-call counter twice a beat apart: a
    // zombie scan keeps minting fresh consumers every iteration (fast,
    // unbounded growth); a properly cancelled one goes flat immediately.
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    let mid = fetch_call_count(topic);
    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    let after = fetch_call_count(topic);

    assert!(
        mid > before,
        "sanity: the scan must have made at least one real fetch call: before={before} mid={mid}"
    );
    assert_eq!(
        after, mid,
        "scan must stop creating fetch consumers after client disconnect (zombie scan): before={before} mid={mid} after={after}"
    );
}

/// Every fetch builds its own consumer — including chunk to chunk inside
/// one page (owner ruling 2026-08-28). Sharing one saved a connection
/// handshake per chunk, and cost correctness: re-assigning the same
/// partitions at new offsets leaves the previous window's records and
/// end-of-partition events queued, which let a window be reported fully
/// scanned having delivered nothing — its real records then read as
/// confirmed holes and never reached the reader. The handshake is the price
/// of a view that cannot silently lose messages.
#[tokio::test]
async fn a_scan_of_several_chunks_opens_no_connection_after_the_first() {
    use arne::message::fetch::fetch_call_count;
    use futures_util::StreamExt;

    let bootstrap = start_kafka().await;
    let topic = "tl-per-chunk-consumer";
    create_topic(&bootstrap, topic, 1).await;
    let producer: rdkafka::producer::FutureProducer = rdkafka::ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .create()
        .unwrap();
    // More records than one chunk can cover, so the scan genuinely takes
    // several — which is what this test is about.
    for batch in (0..6_000i64).collect::<Vec<_>>().chunks(1000) {
        let sends = batch.iter().map(|i| {
            let producer = producer.clone();
            let (key, value, ts) = (format!("k{i}"), format!("noise-{i}"), 6_000 + i);
            async move {
                producer
                    .send(
                        rdkafka::producer::FutureRecord::to(topic)
                            .key(&key)
                            .payload(&value)
                            .partition(0)
                            .timestamp(fixture_time_ms(ts)),
                        std::time::Duration::from_secs(10),
                    )
                    .await
                    .unwrap();
            }
        });
        futures_util::future::join_all(sends).await;
    }

    let mut state = state_for(&bootstrap, vec![cluster_cfg("perchunk", &bootstrap)]);
    state.limits = Arc::new(Limits {
        timeline_scan_budget: 6_000,
        ..(*state.limits).clone()
    });
    let handle = state.registry.get("perchunk").unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app(state)).await.unwrap() });

    let warming = reqwest::get(format!(
        "http://{addr}/api/clusters/perchunk/topics/{topic}/timeline?direction=back&limit=10&anchor=latest"
    ))
    .await
    .unwrap();
    let _ = warming.bytes().await.unwrap();
    let opened_before = handle.read_pool.connections_opened();
    assert!(opened_before >= 1, "the warming page connected the pool");

    let calls_before = fetch_call_count(topic);
    let res = reqwest::get(format!(
        "http://{addr}/api/clusters/perchunk/topics/{topic}/timeline?direction=back&limit=100&anchor=latest&filter=contains&q=never-matches-anything"
    ))
    .await
    .unwrap();
    assert_eq!(res.status(), 200);
    let mut stream = res.bytes_stream();
    let mut body = String::new();
    while let Some(chunk) = stream.next().await {
        body.push_str(&String::from_utf8_lossy(&chunk.unwrap()));
    }
    assert!(
        body.contains("event: page_end"),
        "the scan must complete: {body}"
    );

    let calls = fetch_call_count(topic) - calls_before;
    assert!(
        calls >= 2,
        "sanity: this scan must take several chunks, got {calls}"
    );
    assert_eq!(
        handle.read_pool.connections_opened(),
        opened_before,
        "chunks ride warm connections"
    );
}

/// Scrolling back is the commonest thing a reader does, and every page used
/// to pay three admin round trips before it could fetch anything: topic
/// metadata, earliest offsets, latest offsets. A backward page resuming from
/// a cursor needs only the earliest offsets — see
/// `fetch::back_cursor_bounds_blocking` for why the other two say nothing it
/// can use.
#[tokio::test]
async fn a_backward_cursor_page_costs_one_admin_round_trip_not_three() {
    let bootstrap = start_kafka().await;
    let topic = "bc-cursor-cost";
    create_topic(&bootstrap, topic, 2).await;
    for p in 0..2i32 {
        let recs: Vec<(String, String, i64)> = (0..20i64)
            .map(|i| (format!("k{i}"), format!("v{i}"), 7_000 + i * 2 + p as i64))
            .collect();
        produce_at_many(&bootstrap, topic, p, &recs).await;
    }
    let state = state_with_call_stats(&bootstrap);

    // The anchor page: it genuinely needs the head, so it pays for it.
    let events = collect_sse(
        app(state.clone()),
        &format!("/api/clusters/test/topics/{topic}/timeline?direction=back&limit=5&anchor=latest"),
        200,
    )
    .await;
    let (_, end) = events
        .iter()
        .find(|(n, _)| n == "page_end")
        .unwrap()
        .clone();
    let cursor = end["cursor"].as_str().expect("a resume cursor").to_string();

    let before = broker_calls(&state).await;
    let events = collect_sse(
        app(state.clone()),
        &format!(
            "/api/clusters/test/topics/{topic}/timeline?direction=back&limit=5&cursor={}",
            urlencoding::encode(&cursor)
        ),
        200,
    )
    .await;
    assert_eq!(
        events.iter().filter(|(n, _)| n == "match").count(),
        5,
        "the page still serves its rows"
    );
    let delta = calls_since(&state, &before).await;
    assert_eq!(
        delta.get("Metadata").copied().unwrap_or(0),
        0,
        "the cursor already names the partitions: {delta:?}"
    );
    assert_eq!(
        delta.get("ListOffsets").copied().unwrap_or(0),
        1,
        "one call, for the low watermarks that bound the windows: {delta:?}"
    );
}

/// THE guarantee, stated directly (owner ruling 2026-08-28: "we can't skip
/// messages or duplicate them in the view"): walking a whole topic page by
/// page must yield every message exactly once, newest-first, whatever the
/// page size and however many chunks, sessions, leftovers and span
/// adaptations happen underneath. This is the regression net for every
/// performance change to the read path — it must pass before and after.
#[tokio::test]
async fn walking_a_whole_topic_page_by_page_yields_every_message_exactly_once() {
    let bootstrap = start_kafka().await;
    let topic = "tl-walk-topic";
    create_topic(&bootstrap, topic, 3).await;
    // 120 records round-robined across 3 partitions, timestamps strictly
    // increasing with i, so the expected global order is exactly v119..v0.
    const N: i64 = 120;
    for p in 0..3i32 {
        let recs: Vec<(String, String, i64)> = (0..N)
            .filter(|i| (i % 3) as i32 == p)
            .map(|i| (format!("k{i}"), format!("v{i}"), 1_000 + i * 10))
            .collect();
        produce_at_many(&bootstrap, topic, p, &recs).await;
    }
    let state = state_for(&bootstrap, vec![]);

    // Page size 7: deliberately coprime with the record count, the partition
    // count and the chunk span, so page boundaries land mid-partition.
    let mut seen: Vec<String> = Vec::new();
    let mut url =
        format!("/api/clusters/test/topics/{topic}/timeline?direction=back&limit=7&anchor=latest");
    let mut pages = 0;
    // The suite hammers one broker from ~80 tests at once, and a fetch that
    // returns nothing inside its deadline is a legitimate (retriable)
    // outcome there. Retrying the same cursor is what a client does; what
    // must NEVER vary is the data itself, which is what this test is for.
    let mut transient_errors = 0;
    loop {
        let events = collect_sse(app(state.clone()), &url, 200).await;
        if events.iter().any(|(n, _)| n == "app_error") {
            transient_errors += 1;
            assert!(
                transient_errors <= 3,
                "too many errors to call this a loaded broker: {:?}",
                events.iter().find(|(n, _)| n == "app_error")
            );
            continue;
        }
        let rows: Vec<String> = events
            .iter()
            .filter(|(n, _)| n == "match")
            .map(|(_, m)| m["value"]["text"].as_str().unwrap().to_string())
            .collect();
        assert!(
            rows.len() <= 7,
            "a page must never exceed its limit: {}",
            rows.len()
        );
        seen.extend(rows);
        pages += 1;
        assert!(pages < 60, "walk did not terminate");
        let (_, end) = events
            .iter()
            .find(|(n, _)| n == "page_end")
            .expect("every page ends")
            .clone();
        if end["exhausted"].as_bool().unwrap() {
            assert!(
                end["cursor"].is_null(),
                "an exhausted page carries no cursor"
            );
            break;
        }
        let cursor = end["cursor"]
            .as_str()
            .expect("a non-exhausted page must resume")
            .to_string();
        url = format!(
            "/api/clusters/test/topics/{topic}/timeline?direction=back&limit=7&cursor={}",
            urlencoding::encode(&cursor)
        );
    }

    let expected: Vec<String> = (0..N).rev().map(|i| format!("v{i}")).collect();
    assert_eq!(
        seen.len(),
        expected.len(),
        "every message exactly once: got {} of {} across {pages} pages",
        seen.len(),
        expected.len()
    );
    let unique: std::collections::HashSet<&String> = seen.iter().collect();
    assert_eq!(unique.len(), seen.len(), "no duplicates in the walk");
    assert_eq!(
        seen, expected,
        "no skips, no reordering across page boundaries"
    );
}

/// The same guarantee for a FILTERED walk, which crosses chunk boundaries,
/// span adaptations and leftover reuse: the matched set must be exactly the
/// matching messages, each once, in order — never a match dropped because a
/// chunk was retried, never one served twice from a leftover region.
#[tokio::test]
async fn a_filtered_walk_yields_every_matching_message_exactly_once() {
    let bootstrap = start_kafka().await;
    let topic = "tl-walk-filtered-topic";
    create_topic(&bootstrap, topic, 2).await;
    const N: i64 = 90;
    for p in 0..2i32 {
        let recs: Vec<(String, String, i64)> = (0..N)
            .filter(|i| (i % 2) as i32 == p)
            .map(|i| {
                let tag = if i % 3 == 0 { "hit" } else { "miss" };
                (format!("k{i}"), format!("v{i}-{tag}"), 2_000 + i * 10)
            })
            .collect();
        produce_at_many(&bootstrap, topic, p, &recs).await;
    }
    let state = state_for(&bootstrap, vec![]);

    let mut seen: Vec<String> = Vec::new();
    let base = format!(
        "/api/clusters/test/topics/{topic}/timeline?direction=back&limit=4&filter=value_contains&q=hit"
    );
    let mut url = format!("{base}&anchor=latest");
    let mut pages = 0;
    loop {
        let events = collect_sse(app(state.clone()), &url, 200).await;
        assert!(
            !events.iter().any(|(n, _)| n == "app_error"),
            "a filtered walk must not error: {:?}",
            events.iter().find(|(n, _)| n == "app_error")
        );
        seen.extend(
            events
                .iter()
                .filter(|(n, _)| n == "match")
                .map(|(_, m)| m["value"]["text"].as_str().unwrap().to_string()),
        );
        pages += 1;
        assert!(pages < 60, "filtered walk did not terminate");
        let (_, end) = events
            .iter()
            .find(|(n, _)| n == "page_end")
            .expect("every page ends")
            .clone();
        if end["exhausted"].as_bool().unwrap() {
            break;
        }
        let cursor = end["cursor"].as_str().expect("resume cursor").to_string();
        url = format!("{base}&cursor={}", urlencoding::encode(&cursor));
    }

    let expected: Vec<String> = (0..N)
        .rev()
        .filter(|i| i % 3 == 0)
        .map(|i| format!("v{i}-hit"))
        .collect();
    let unique: std::collections::HashSet<&String> = seen.iter().collect();
    assert_eq!(unique.len(), seen.len(), "no duplicate matches");
    assert_eq!(seen, expected, "exactly the matching messages, in order");
}

/// The pathological case for a first chunk that no longer asks for the
/// page's whole limit from every partition (owner ruling 2026-08-28): a WIDE
/// topic whose newest records all sit in ONE partition, so the first chunk
/// comes up short and the page must top itself up from the next chunk. The
/// page must still be full, exact and in order — a short chunk is a
/// performance detail, never a short page.
#[tokio::test]
async fn a_wide_topic_whose_newest_records_cluster_in_one_partition_still_pages_exactly() {
    let bootstrap = start_kafka().await;
    let topic = "tl-wide-skewed";
    create_topic(&bootstrap, topic, 12).await;
    // Older records spread thinly across partitions 1..12 …
    for p in 1..12i32 {
        let recs: Vec<(String, String, i64)> = (0..3i64)
            .map(|i| {
                let n = p as i64 * 3 + i;
                (format!("old{n}"), format!("old-{n}"), 5_000 + n)
            })
            .collect();
        produce_at_many(&bootstrap, topic, p, &recs).await;
    }
    // … and the 40 NEWEST records all in partition 0.
    let newest: Vec<(String, String, i64)> = (0..40i64)
        .map(|i| (format!("k{i}"), format!("new-{i}"), 9_000 + i))
        .collect();
    produce_at_many(&bootstrap, topic, 0, &newest).await;

    let state = state_for(&bootstrap, vec![]);
    let events = collect_sse(
        app(state.clone()),
        &format!(
            "/api/clusters/test/topics/{topic}/timeline?direction=back&limit=25&anchor=latest"
        ),
        200,
    )
    .await;
    let rows: Vec<String> = events
        .iter()
        .filter(|(n, _)| n == "match")
        .map(|(_, m)| m["value"]["text"].as_str().unwrap().to_string())
        .collect();
    let expected: Vec<String> = (15..40i64).rev().map(|i| format!("new-{i}")).collect();
    assert_eq!(rows.len(), 25, "a short chunk must never mean a short page");
    assert_eq!(
        rows, expected,
        "the newest 25, in order, from the skewed partition"
    );

    // And the whole topic still walks exactly once through, in order.
    let mut seen = rows.clone();
    let mut url = {
        let (_, end) = events
            .iter()
            .find(|(n, _)| n == "page_end")
            .unwrap()
            .clone();
        let cursor = end["cursor"].as_str().expect("more to read").to_string();
        format!(
            "/api/clusters/test/topics/{topic}/timeline?direction=back&limit=25&cursor={}",
            urlencoding::encode(&cursor)
        )
    };
    for _ in 0..20 {
        let events = collect_sse(app(state.clone()), &url, 200).await;
        seen.extend(
            events
                .iter()
                .filter(|(n, _)| n == "match")
                .map(|(_, m)| m["value"]["text"].as_str().unwrap().to_string()),
        );
        let (_, end) = events
            .iter()
            .find(|(n, _)| n == "page_end")
            .unwrap()
            .clone();
        if end["exhausted"].as_bool().unwrap() {
            break;
        }
        url = format!(
            "/api/clusters/test/topics/{topic}/timeline?direction=back&limit=25&cursor={}",
            urlencoding::encode(end["cursor"].as_str().unwrap())
        );
    }
    let mut all_expected: Vec<String> = (0..40i64).rev().map(|i| format!("new-{i}")).collect();
    all_expected.extend((3..36i64).rev().map(|n| format!("old-{n}")));
    let unique: std::collections::HashSet<&String> = seen.iter().collect();
    assert_eq!(
        unique.len(),
        seen.len(),
        "no duplicates across the skewed walk"
    );
    assert_eq!(
        seen, all_expected,
        "every record once, newest-first, across a skewed wide topic"
    );
}

/// The hazard a cluster-wide warm session introduces, closed deliberately:
/// one pooled consumer now serves EVERY topic in a cluster, so its carried
/// state (the unshown records of the last page, its assignment, its learned
/// span) must never bleed into another topic's view. Pages A, B, A: each
/// must show exactly its own topic's records (owner ruling 2026-08-28).
#[tokio::test]
async fn a_session_reused_across_topics_never_serves_another_topics_records() {
    let bootstrap = start_kafka().await;
    for (topic, tag) in [("tl-cross-a", "alpha"), ("tl-cross-b", "bravo")] {
        create_topic(&bootstrap, topic, 1).await;
        let recs: Vec<(String, String, i64)> = (0..40i64)
            .map(|i| (format!("k{i}"), format!("{tag}-{i}"), 3_000 + i * 10))
            .collect();
        produce_at_many(&bootstrap, topic, 0, &recs).await;
    }
    let state = state_for(&bootstrap, vec![]);

    // limit 10 of 40 records: every page leaves unshown records behind,
    // which is exactly the state that must not cross topics.
    async fn page(state: &arne::state::AppState, topic: &str) -> Vec<String> {
        let events = collect_sse(
            app(state.clone()),
            &format!(
                "/api/clusters/test/topics/{topic}/timeline?direction=back&limit=10&anchor=latest"
            ),
            200,
        )
        .await;
        events
            .iter()
            .filter(|(n, _)| n == "match")
            .map(|(_, m)| m["value"]["text"].as_str().unwrap().to_string())
            .collect()
    }

    let expect =
        |tag: &str| -> Vec<String> { (30..40i64).rev().map(|i| format!("{tag}-{i}")).collect() };
    assert_eq!(
        page(&state, "tl-cross-a").await,
        expect("alpha"),
        "topic A, cold"
    );
    assert_eq!(
        page(&state, "tl-cross-b").await,
        expect("bravo"),
        "topic B on A's warm session"
    );
    assert_eq!(
        page(&state, "tl-cross-a").await,
        expect("alpha"),
        "back to A on B's warm session"
    );
}

/// A page NEVER inherits another page's fetch consumer (owner ruling
/// 2026-08-28, after this cost real data). Reusing one across pages meant
/// re-assigning the same partitions at new offsets on a live consumer,
/// which librdkafka treats as "still assigned": it kept the previous
/// window's queued records and its end-of-partition events, so a window
/// could be marked fully scanned having delivered nothing — and the engine
/// then took its real records for confirmed holes and skipped them. What
/// pages DO inherit is data: the records the previous page fetched and did
/// not show (see `second_page_is_served_from_the_previous_pages_leftovers`),
/// which costs no correctness because it is just memory.
#[tokio::test]
async fn a_second_page_opens_no_new_connection() {
    use futures_util::StreamExt;

    let bootstrap = start_kafka().await;
    let topic = "tl-fresh-consumer-topic";
    create_topic(&bootstrap, topic, 1).await;
    let records: Vec<(String, String, i64)> = (0..60i64)
        .map(|i| (format!("k{i}"), format!("v{i}"), 8_000 + i))
        .collect();
    produce_at_many(&bootstrap, topic, 0, &records).await;

    let state = state_for(&bootstrap, vec![cluster_cfg("freshconsumer", &bootstrap)]);
    let handle = state.registry.get("freshconsumer").unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app(state)).await.unwrap() });

    async fn read_page(url: String) -> String {
        let res = reqwest::get(url).await.unwrap();
        assert_eq!(res.status(), 200);
        let mut stream = res.bytes_stream();
        let mut body = String::new();
        while let Some(chunk) = stream.next().await {
            body.push_str(&String::from_utf8_lossy(&chunk.unwrap()));
        }
        body
    }

    let first = read_page(format!(
        "http://{addr}/api/clusters/freshconsumer/topics/{topic}/timeline?direction=back&limit=20&anchor=latest"
    ))
    .await;
    let cursor = first
        .lines()
        .skip_while(|l| *l != "event: page_end")
        .find(|l| l.starts_with("data:"))
        .and_then(|l| serde_json::from_str::<serde_json::Value>(&l[5..]).ok())
        .and_then(|d| d["cursor"].as_str().map(str::to_string))
        .expect("a resume cursor");

    let before = handle.read_pool.connections_opened();
    let encoded = urlencoding::encode(&cursor);
    let second = read_page(format!(
        "http://{addr}/api/clusters/freshconsumer/topics/{topic}/timeline?direction=back&limit=20&cursor={encoded}"
    ))
    .await;
    assert_eq!(
        second.matches("event: match").count(),
        20,
        "the second page is complete"
    );
    assert_eq!(
        handle.read_pool.connections_opened() - before,
        0,
        "the second page rides the first page's connections"
    );
}

/// Prefetch ruling 2026-08-25 (leftover reuse): a page fetches up to
/// `limit` records per partition but shows only `limit` across all of them;
/// the residue is exactly what the next scroll page's windows begin with.
/// Serving it from memory makes the second page cost ZERO broker fetches —
/// the records were already paid for.
#[tokio::test]
async fn second_page_is_served_from_the_previous_pages_leftovers() {
    use arne::message::fetch::fetch_call_count;
    use futures_util::StreamExt;

    let bootstrap = start_kafka().await;
    let topic = "tl-leftover-topic";
    create_topic(&bootstrap, topic, 2).await;
    // Timestamps strictly alternate across partitions, so the merge takes
    // evenly and each partition leaves ~half its fetched window behind.
    for p in 0..2i32 {
        let records: Vec<(String, String, i64)> = (0..200i64)
            .map(|i| (format!("k{i}"), format!("v-{i}"), 10_000 + 2 * i + p as i64))
            .collect();
        produce_at_many(&bootstrap, topic, p, &records).await;
    }

    // Its own cluster name: the warm-session pool is keyed per cluster, and
    // the suite reads many topics concurrently through cluster "test" —
    // another topic's page would evict this one's carried records and make
    // the assertion below depend on test scheduling.
    let state = state_for(&bootstrap, vec![cluster_cfg("leftovers", &bootstrap)]);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app(state)).await.unwrap() });

    async fn read_page(url: String) -> (String, usize) {
        let res = reqwest::get(url).await.unwrap();
        assert_eq!(res.status(), 200);
        let mut stream = res.bytes_stream();
        let mut body = String::new();
        while let Some(chunk) = stream.next().await {
            body.push_str(&String::from_utf8_lossy(&chunk.unwrap()));
        }
        let matches = body.lines().filter(|l| *l == "event: match").count();
        (body, matches)
    }

    let calls_before = fetch_call_count(topic);
    let (first, first_matches) = read_page(format!(
        "http://{addr}/api/clusters/leftovers/topics/{topic}/timeline?direction=back&limit=100&anchor=latest"
    ))
    .await;
    assert_eq!(first_matches, 100);
    let after_first = fetch_call_count(topic);
    assert!(after_first > calls_before, "sanity: the first page fetched");

    let cursor = first
        .lines()
        .skip_while(|l| *l != "event: page_end")
        .find(|l| l.starts_with("data:"))
        .and_then(|l| serde_json::from_str::<serde_json::Value>(&l[5..]).ok())
        .and_then(|d| d["cursor"].as_str().map(str::to_string))
        .expect("first page must yield a resume cursor");
    let encoded = urlencoding::encode(&cursor);
    // A page no larger than the residue the first page left behind: the
    // zero-fetch claim holds exactly while every partition's leftover region
    // still covers the rows being asked for. A LARGER page legitimately
    // fetches again — when a partition's residue runs out, the chunk ends
    // there rather than ordering records it no longer holds (see
    // `drained_to_partition_edge`).
    let (_, second_matches) = read_page(format!(
        "http://{addr}/api/clusters/leftovers/topics/{topic}/timeline?direction=back&limit=40&cursor={encoded}"
    ))
    .await;
    assert_eq!(second_matches, 40, "the second page is complete");
    assert_eq!(
        fetch_call_count(topic),
        after_first,
        "the second page must be served from the first page's leftovers — zero broker fetches"
    );
}

/// The fetch loop narrates a chunk while it is still on the wire: the
/// `on_fetched` hook gets the CUMULATIVE record count after every delivered
/// record — that live count is what lets the timeline report progress
/// during a long fetch instead of going silent for the whole chunk
/// (owner ruling 2026-08-25, real-cluster slowness).
#[tokio::test]
async fn fetch_windows_reports_cumulative_progress_while_fetching() {
    use arne::kafka::fetch::fetch_windows;
    use arne::message::range::PartitionRange;

    let bootstrap = start_kafka().await;
    let topic = "fetch-live-progress-topic";
    create_topic(&bootstrap, topic, 1).await;
    let records: Vec<(String, String, i64)> = (0..300i64)
        .map(|i| (format!("k{i}"), format!("v-{i}"), 7_000 + i))
        .collect();
    produce_at_many(&bootstrap, topic, 0, &records).await;

    let state = state_for(&bootstrap, vec![]);
    let handle = handle_of(&state);
    let cancelled = std::sync::atomic::AtomicBool::new(false);
    let range = PartitionRange {
        partition: 0,
        start: 0,
        end: 300,
    };
    let mut seen: Vec<u64> = Vec::new();
    fetch_windows(
        &handle.read_pool,
        arne::kafka::fetch::WindowsRequest {
            cluster: "test",
            topic,
            windows: std::slice::from_ref(&range),
            cap: usize::MAX,
            wire_bytes_per_decoded_record: None,
        },
        &cancelled,
        &mut |n| seen.push(n),
    )
    .await
    .unwrap();

    assert_eq!(
        seen.len(),
        300,
        "one cumulative report per delivered record"
    );
    assert_eq!(*seen.last().unwrap(), 300);
    assert!(
        seen.windows(2).all(|w| w[0] < w[1]),
        "cumulative, strictly increasing"
    );
}

#[tokio::test]
async fn fetch_names_a_broker_refusal_immediately_instead_of_blaming_the_deadline() {
    use arne::kafka::fetch::fetch_windows;
    use arne::message::range::PartitionRange;

    let bootstrap = start_kafka().await;
    let state = state_for(&bootstrap, vec![]);
    let handle = handle_of(&state);
    let started = std::time::Instant::now();
    let cancelled = std::sync::atomic::AtomicBool::new(false);
    let range = PartitionRange {
        partition: 0,
        start: 0,
        end: 10,
    };
    let err = fetch_windows(
        &handle.read_pool,
        arne::kafka::fetch::WindowsRequest {
            cluster: "test",
            topic: "no-such-topic-anywhere",
            windows: std::slice::from_ref(&range),
            cap: 10,
            wire_bytes_per_decoded_record: None,
        },
        &cancelled,
        &mut |_| {},
    )
    .await
    .unwrap_err();

    assert_eq!(err.code, "broker_refused");
    assert!(
        err.message.contains("no longer exists"),
        "the refusal must be named in product voice: {}",
        err.message
    );
    assert!(!err.retriable, "a refusal is not retriable");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(8),
        "must fail fast, not ride out the 10s fetch deadline: took {:?}",
        started.elapsed()
    );
}

/// The messages-timeline design supersedes both `/messages` (browse) and
/// `/search` — "both DELETED — one code path wins" (the timeline). Neither
/// route exists in the router any more. Owner ruling (I3): an unknown path
/// under `/api/*` is a routing bug or an API typo, not a page to render, so
/// it gets the same structured 404 envelope as any other `ApiError` —
/// never the SPA fallback, which would otherwise reach the frontend as a
/// `SyntaxError` parsing HTML as JSON and get reported as "connection
/// lost". Non-API paths are unaffected — see `spa_fallback_serves_html_for_unknown_paths`.
#[tokio::test]
async fn old_endpoints_are_gone() {
    let bootstrap = start_kafka().await;
    let state = state_for(&bootstrap, vec![]);

    let (status, body) = get_json(
        app(state.clone()),
        "/api/clusters/test/topics/x/messages?anchor=latest",
    )
    .await;
    assert_eq!(
        status, 404,
        "/messages must be gone (404 envelope), got {body}"
    );
    assert_eq!(body["code"], "not_found");
    assert_eq!(body["retriable"], false);

    let (status, body) = get_json(
        app(state),
        "/api/clusters/test/topics/x/search?range=last_n&n=10&filter=value_contains&q=x",
    )
    .await;
    assert_eq!(
        status, 404,
        "/search must be gone (404 envelope), got {body}"
    );
    assert_eq!(body["code"], "not_found");
}

/// Any unmatched path under `/api/*` gets the structured 404 envelope, not
/// the SPA's `text/html` — a backend routing bug or a frontend API typo
/// must never present as "connection lost".
#[tokio::test]
async fn unknown_api_path_gets_404_envelope() {
    let bootstrap = start_kafka().await;
    let state = state_for(&bootstrap, vec![]);
    let (status, body) = get_json(app(state), "/api/clusters/nope/definitely-not-a-route").await;
    assert_eq!(status, 404);
    assert_eq!(body["code"], "not_found");
    assert_eq!(body["retriable"], false);
    assert!(
        body["message"]
            .as_str()
            .unwrap()
            .contains("/api/clusters/nope/definitely-not-a-route")
    );
}

/// Probes the self-heal mechanism directly (`health_blocking`), below the
/// shared snapshot that `health()` reads: this test is about consecutive
/// PROBES, and the cache exists precisely to stop repeated calls from
/// probing repeatedly.
#[tokio::test]
async fn health_self_heals_a_stale_client() {
    // support::start_kafka() returns the shared reused test broker's
    // bootstrap; support::cluster_cfg builds a ClusterConfig for it
    let bootstrap = start_kafka().await;
    let handle = Arc::new(ClusterHandle::connect(cluster_cfg("self-heal", &bootstrap)).unwrap());
    assert_eq!(
        handle.health_blocking().status,
        HealthStatus::Healthy,
        "sanity"
    );

    // resident clients now point at a dead port; config still points at the
    // live broker — the stale-client wedge in miniature
    handle
        .replace_clients_with_bootstrap("127.0.0.1:1")
        .unwrap();

    // first failure stays honest (below threshold)
    let first = handle.health_blocking();
    assert_eq!(first.status, HealthStatus::Unreachable);
    assert!(first.error.is_some());

    // second failure reaches RECOVERY_THRESHOLD: probe fresh client from
    // config, swap, and report Healthy in the same probe
    let second = handle.health_blocking();
    assert_eq!(
        second.status,
        HealthStatus::Healthy,
        "self-heal must land in-probe"
    );
    assert!(second.broker_count.is_some());

    // healed for real: subsequent probes stay healthy, and the public
    // (snapshot-backed) entry point agrees
    assert_eq!(handle.health_blocking().status, HealthStatus::Healthy);
    assert_eq!(handle.health().await.0.status, HealthStatus::Healthy);
}

#[tokio::test]
async fn spa_fallback_serves_html_for_unknown_paths() {
    let bootstrap = start_kafka().await;
    let state = state_for(&bootstrap, vec![]);
    let res = app(state)
        .oneshot(
            axum::http::Request::builder()
                .uri("/c/local/topics")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    let ct = res
        .headers()
        .get("content-type")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(ct.starts_with("text/html"), "got content-type {ct}");
}

#[tokio::test]
async fn aborted_transaction_records_are_never_shown() {
    let bootstrap = start_kafka().await;
    let topic = "read-committed-topic";
    create_topic(&bootstrap, topic, 1).await;
    let (aborted, committed) = produce_aborted_then_committed(&bootstrap, topic).await;
    let state = state_for(&bootstrap, vec![]);

    let events = collect_sse(
        app(state),
        &format!(
            "/api/clusters/test/topics/{topic}/timeline?direction=back&limit=100&anchor=latest"
        ),
        200,
    )
    .await;
    let shown: Vec<String> = events
        .iter()
        .filter(|(n, _)| n == "match")
        .map(|(_, m)| m["value"]["text"].as_str().unwrap().to_string())
        .collect();

    let mut expected = committed.clone();
    expected.reverse();
    assert_eq!(shown, expected, "only committed records, newest first");
    for v in &aborted {
        assert!(!shown.contains(v), "an aborted record leaked: {v}");
    }
    let (_, end) = events
        .iter()
        .find(|(n, _)| n == "page_end")
        .unwrap()
        .clone();
    assert_eq!(end["exhausted"], true, "the page covered the whole topic");
}

#[tokio::test]
async fn log_append_time_topic_shows_the_brokers_append_time() {
    let bootstrap = start_kafka().await;
    let topic = "log-append-time-topic";
    create_topic_with_config(
        &bootstrap,
        topic,
        1,
        &[("message.timestamp.type", "LogAppendTime")],
    )
    .await;
    let claimed_ms_after_fixture_start = 1_000;
    let producer_claimed_ts = fixture_time_ms(claimed_ms_after_fixture_start);
    let before = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    produce_at(
        &bootstrap,
        topic,
        0,
        "k",
        "v",
        claimed_ms_after_fixture_start,
    )
    .await;
    let state = state_for(&bootstrap, vec![]);

    let events = collect_sse(
        app(state),
        &format!(
            "/api/clusters/test/topics/{topic}/timeline?direction=back&limit=10&anchor=latest"
        ),
        50,
    )
    .await;
    let (_, m) = events
        .iter()
        .find(|(n, _)| n == "match")
        .expect("one record");
    let ts = m["timestamp_ms"].as_i64().unwrap();
    assert!(
        ts >= before - 60_000,
        "append time, not the producer's claim of {producer_claimed_ts}: got {ts}"
    );
    assert_ne!(ts, producer_claimed_ts);
}

#[tokio::test]
async fn headers_keep_their_wire_order() {
    let bootstrap = start_kafka().await;
    let topic = "headers-order-topic";
    create_topic(&bootstrap, topic, 1).await;
    produce_with_headers(
        &bootstrap,
        topic,
        "k",
        "v",
        &[("zeta", b"1"), ("alpha", b"2"), ("mid", b"3")],
    )
    .await;
    let state = state_for(&bootstrap, vec![]);

    let events = collect_sse(
        app(state),
        &format!(
            "/api/clusters/test/topics/{topic}/timeline?direction=back&limit=10&anchor=latest"
        ),
        50,
    )
    .await;
    let (_, m) = events
        .iter()
        .find(|(n, _)| n == "match")
        .expect("one record");
    let keys: Vec<&str> = m["headers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["key"].as_str().unwrap())
        .collect();
    assert_eq!(keys, ["zeta", "alpha", "mid"]);
}

#[tokio::test]
async fn read_pool_fetches_at_an_exact_offset_and_reuses_its_connection() {
    use arne::kafka::pool::{OffsetSpec, PartitionReader, ReadPool};
    let bootstrap = start_kafka().await;
    let topic = "pool-exact-offset-topic";
    create_topic(&bootstrap, topic, 2).await;
    let recs: Vec<(String, String, i64)> = (0..50)
        .map(|i| (format!("k{i}"), format!("v{i}"), 1_000 + i))
        .collect();
    produce_at_many(&bootstrap, topic, 1, &recs).await;

    let stats = std::sync::Arc::new(arne::cluster::call_stats::CallStats::default());
    let pool = ReadPool::new(cluster_cfg("test", &bootstrap), stats.clone());

    let bounds = pool
        .offsets(topic, &[(1, OffsetSpec::Earliest), (1, OffsetSpec::Latest)])
        .await
        .unwrap();
    assert_eq!(bounds, vec![(1, 0), (1, 50)]);

    let first = pool.fetch(topic, 1, 40, 4 * 1024 * 1024, 0).await.unwrap();
    assert_eq!(first.records.first().map(|r| r.offset), Some(40));
    assert_eq!(first.high_watermark, 50);
    assert!(first.records.iter().all(|r| r.partition == 1));

    let opened = pool.connections_opened();
    let second = pool.fetch(topic, 1, 45, 4 * 1024 * 1024, 0).await.unwrap();
    assert_eq!(
        second.records.iter().map(|r| r.offset).collect::<Vec<_>>(),
        (45..50).collect::<Vec<_>>()
    );
    assert_eq!(
        pool.connections_opened(),
        opened,
        "the second fetch rides the same connection"
    );

    let by_ts = pool
        .offsets(topic, &[(1, OffsetSpec::Timestamp(fixture_time_ms(1_010)))])
        .await
        .unwrap();
    assert_eq!(by_ts, vec![(1, 10)]);

    let report = stats.report();
    assert!(report.totals.get("Fetch").copied().unwrap_or(0) >= 2);
    assert!(report.totals.get("ListOffsets").copied().unwrap_or(0) >= 2);
}

#[tokio::test]
async fn read_pool_reconnects_after_the_broker_closes_its_connection() {
    use arne::kafka::pool::{PartitionReader, ReadPool};
    let bootstrap = start_kafka().await;
    let topic = "pool-reconnect-topic";
    create_topic(&bootstrap, topic, 1).await;
    produce(&bootstrap, topic, 3).await;
    let stats = std::sync::Arc::new(arne::cluster::call_stats::CallStats::default());
    let pool = ReadPool::new(cluster_cfg("test", &bootstrap), stats);
    pool.fetch(topic, 0, 0, 1 << 20, 0).await.unwrap();
    let opened = pool.connections_opened();
    pool.close_all_connections_for_test();
    let again = pool.fetch(topic, 0, 0, 1 << 20, 0).await.unwrap();
    assert_eq!(again.records.len(), 3);
    assert_eq!(
        pool.connections_opened(),
        opened + 1,
        "one reconnect, no more"
    );
}

#[tokio::test]
async fn read_pool_drops_idle_connections_and_reopens_on_demand() {
    use arne::kafka::pool::{PartitionReader, ReadPool};
    let bootstrap = start_kafka().await;
    let topic = "pool-idle-topic";
    create_topic(&bootstrap, topic, 1).await;
    produce(&bootstrap, topic, 1).await;
    let stats = std::sync::Arc::new(arne::cluster::call_stats::CallStats::default());
    let pool = ReadPool::new(cluster_cfg("test", &bootstrap), stats)
        .idle_ttl(std::time::Duration::from_millis(200));
    pool.fetch(topic, 0, 0, 1 << 20, 0).await.unwrap();
    assert!(pool.live_connections() > 0);
    tokio::time::sleep(std::time::Duration::from_millis(700)).await;
    assert_eq!(pool.live_connections(), 0, "idle connections are closed");
    pool.fetch(topic, 0, 0, 1 << 20, 0).await.unwrap();
    assert!(pool.live_connections() > 0);
}

#[tokio::test]
async fn read_pool_names_an_unknown_topic_immediately() {
    use arne::kafka::pool::{PartitionReader, ReadPool};
    let bootstrap = start_kafka().await;
    let stats = std::sync::Arc::new(arne::cluster::call_stats::CallStats::default());
    let pool = ReadPool::new(cluster_cfg("test", &bootstrap), stats);
    let started = std::time::Instant::now();
    let err = pool
        .fetch("no-such-topic-anywhere", 0, 0, 1 << 20, 0)
        .await
        .unwrap_err();
    assert!(started.elapsed() < std::time::Duration::from_secs(5));
    assert!(
        matches!(
            err,
            arne::kafka::ReadError::Protocol(
                kafka_protocol::ResponseError::UnknownTopicOrPartition
            )
        ),
        "{err:?}"
    );
}

#[tokio::test]
async fn a_cluster_nobody_reads_holds_no_read_connections() {
    let bootstrap = start_kafka().await;
    let state = state_for(&bootstrap, vec![]);
    let handle = handle_of(&state);
    let _ = get_json(app(state.clone()), "/api/clusters/test/topics").await;
    let _ = get_json(app(state.clone()), "/api/clusters/test/overview").await;
    assert_eq!(
        handle.read_pool.connections_opened(),
        0,
        "admin pages never touch the read pool"
    );
    assert_eq!(handle.read_pool.live_connections(), 0);
}

#[tokio::test]
async fn a_page_more_than_four_mebibytes_below_the_head_is_still_fully_read() {
    let bootstrap = start_kafka().await;
    let topic = "big-records-topic";
    create_topic(&bootstrap, topic, 1).await;
    let big = "x".repeat(900 * 1024);
    for i in 0..6i64 {
        produce_at(&bootstrap, topic, 0, &format!("k{i}"), &big, 1_000 + i).await;
    }
    let state = state_for(&bootstrap, vec![]);
    let started = std::time::Instant::now();
    let events = collect_sse(
        app(state),
        &format!("/api/clusters/test/topics/{topic}/timeline?direction=back&limit=6&anchor=latest"),
        100,
    )
    .await;
    let offsets: Vec<i64> = events
        .iter()
        .filter(|(n, _)| n == "match")
        .map(|(_, m)| m["offset"].as_i64().unwrap())
        .collect();
    assert_eq!(
        offsets,
        (0..6).rev().collect::<Vec<_>>(),
        "every record, newest first"
    );
    let (_, end) = events
        .iter()
        .find(|(n, _)| n == "page_end")
        .unwrap()
        .clone();
    assert_eq!(end["exhausted"], true);
    assert!(
        started.elapsed() < std::time::Duration::from_secs(15),
        "took {:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn a_cold_page_of_a_wide_topic_connects_once_per_broker_and_asks_metadata_once() {
    use arne::kafka::pool::{PartitionReader, ReadPool};
    let bootstrap = start_kafka().await;
    let topic = "pool-cold-wide-topic";
    create_topic(&bootstrap, topic, 3).await;
    for p in 0..3 {
        produce_at(&bootstrap, topic, p, "k", "v", 1_000).await;
    }
    let stats = std::sync::Arc::new(arne::cluster::call_stats::CallStats::default());
    let pool = ReadPool::new(cluster_cfg("test", &bootstrap), stats.clone());
    let fetches = (0..3).map(|p| pool.fetch(topic, p, 0, 1 << 20, 0));
    for r in futures_util::future::join_all(fetches).await {
        assert_eq!(r.unwrap().records.len(), 1);
    }
    assert_eq!(
        pool.connections_opened(),
        2,
        "one bootstrap connection plus the single broker"
    );
    assert_eq!(
        stats.report().totals.get("Metadata").copied().unwrap_or(0),
        1
    );
}

#[tokio::test]
async fn a_bootstrap_list_falls_through_to_a_reachable_address() {
    use arne::kafka::pool::{PartitionReader, ReadPool};
    let bootstrap = start_kafka().await;
    let topic = "pool-bootstrap-list-topic";
    create_topic(&bootstrap, topic, 1).await;
    produce(&bootstrap, topic, 2).await;
    let stats = std::sync::Arc::new(arne::cluster::call_stats::CallStats::default());
    let cfg = cluster_cfg("test", &format!("127.0.0.1:1,{bootstrap}"));
    let pool = ReadPool::new(cfg, stats);
    let got = pool.fetch(topic, 0, 0, 1 << 20, 0).await.unwrap();
    assert_eq!(got.records.len(), 2);
}
