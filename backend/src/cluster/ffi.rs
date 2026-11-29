//! Thin safe wrappers over librdkafka admin calls that exist in the C library
//! but that rust-rdkafka 0.39 never bound (owner-approved 2026-08-19). No
//! fork is involved: `rdkafka-sys` already compiles and exposes these
//! symbols, the Rust layer above it simply skipped them.
//!
//! Each wrapper follows librdkafka's admin protocol exactly once, in one
//! place: build options → issue the call onto a private queue → block for the
//! typed result event → copy everything out → destroy. Nothing borrowed from
//! librdkafka outlives this module, so callers never touch a raw pointer.

use super::ClusterHandle;
use super::call_stats::StatsContext;
use crate::error::ApiError;
use rdkafka::consumer::BaseConsumer;
use rdkafka_sys as rd;
use std::ffi::{CStr, CString};
use std::time::Duration;

/// Owns the queue + options pair every admin call needs and destroys both on
/// drop, so an early return can never leak them.
///
/// The calls go out on the cluster's ONE resident client. librdkafka's admin
/// API accepts any client handle, and using the same one everything else uses
/// means every request Arne makes is counted in one place (`call_stats`) —
/// a second client would have its own tally that rust-rdkafka cannot deliver.
struct AdminCall {
    /// Held for the duration: `rk` borrows from this client.
    _client: std::sync::Arc<BaseConsumer<StatsContext>>,
    rk: *mut rd::RDKafka,
    queue: *mut rd::rd_kafka_queue_t,
    options: *mut rd::rd_kafka_AdminOptions_t,
}

impl AdminCall {
    fn new(
        handle: &ClusterHandle,
        op: rd::rd_kafka_admin_op_t,
        timeout: Duration,
    ) -> Result<Self, ApiError> {
        let cluster = handle.name.as_str();
        let client = handle.consumer();
        let rk = rdkafka::consumer::Consumer::client(client.as_ref()).native_ptr();
        // SAFETY: `rk` is a live client owned by the caller's ClusterHandle;
        // both constructors return owned handles this struct now owns.
        unsafe {
            let queue = rd::rd_kafka_queue_new(rk);
            let options = rd::rd_kafka_AdminOptions_new(rk, op);
            // c_char is i8 on some targets and u8 on others (macOS vs Linux):
            // spell it out rather than assuming one of them.
            let mut errbuf = [0 as std::os::raw::c_char; 512];
            let rc = rd::rd_kafka_AdminOptions_set_request_timeout(
                options,
                timeout.as_millis() as i32,
                errbuf.as_mut_ptr(),
                errbuf.len(),
            );
            if rc as i32 != rd::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR as i32 {
                rd::rd_kafka_AdminOptions_destroy(options);
                rd::rd_kafka_queue_destroy(queue);
                return Err(ApiError::kafka(cluster, cstr_to_string(errbuf.as_ptr())));
            }
            Ok(Self {
                _client: client,
                rk,
                queue,
                options,
            })
        }
    }

    /// Ask the broker to report what the connecting principal may do on
    /// what this call describes (KIP-430).
    fn include_authorized_operations(&self, cluster: &str, what: &str) -> Result<(), ApiError> {
        // SAFETY: setting an option on our own options handle; a returned
        // error is owned and destroyed here.
        unsafe {
            let err = rd::rd_kafka_AdminOptions_set_include_authorized_operations(self.options, 1);
            if !err.is_null() {
                let detail = cstr_to_string(rd::rd_kafka_error_string(err));
                rd::rd_kafka_error_destroy(err);
                return Err(ApiError::kafka(cluster, format!("{what}: {detail}")));
            }
        }
        Ok(())
    }

    /// Blocks for this call's result event. The caller must read it before
    /// dropping the returned guard.
    fn wait(&self, timeout: Duration, cluster: &str, what: &str) -> Result<AdminEvent, ApiError> {
        // SAFETY: polling our own queue; the event becomes ours to destroy.
        let event = unsafe { rd::rd_kafka_queue_poll(self.queue, timeout.as_millis() as i32) };
        if event.is_null() {
            return Err(ApiError::kafka_timeout(cluster, what));
        }
        let event = AdminEvent(event);
        // SAFETY: `event` is a live event we own.
        let err = unsafe { rd::rd_kafka_event_error(event.0) };
        if err as i32 != rd::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR as i32 {
            let detail = unsafe { cstr_to_string(rd::rd_kafka_event_error_string(event.0)) };
            return Err(ApiError::kafka(cluster, format!("{what}: {detail}")));
        }
        Ok(event)
    }
}

impl Drop for AdminCall {
    fn drop(&mut self) {
        // SAFETY: both handles were created in `new` and are dropped once.
        unsafe {
            rd::rd_kafka_AdminOptions_destroy(self.options);
            rd::rd_kafka_queue_destroy(self.queue);
        }
        let _ = self.rk;
    }
}

struct AdminEvent(*mut rd::rd_kafka_event_t);

impl Drop for AdminEvent {
    fn drop(&mut self) {
        // SAFETY: the event came from our own queue poll and is destroyed once.
        unsafe { rd::rd_kafka_event_destroy(self.0) };
    }
}

/// SAFETY: `p` must be NUL-terminated or null.
unsafe fn cstr_to_string(p: *const std::os::raw::c_char) -> String {
    if p.is_null() {
        return String::new();
    }
    // SAFETY: the caller guarantees a NUL-terminated string.
    unsafe { CStr::from_ptr(p).to_string_lossy().into_owned() }
}

#[derive(Debug)]
pub struct ClusterDescription {
    pub brokers: Vec<(i32, String, i32)>,
    pub controller_id: Option<i32>,
    /// What the connecting principal may do on the cluster, as the broker's
    /// authorizer reports it (KIP-430); `None` when the broker has no
    /// authorizer and so reports nothing.
    pub authorized_operations: Option<Vec<String>>,
}

/// Brokers and controller WITHOUT the topic inventory: `fetch_metadata(None)`
/// answers the same question by shipping every partition of every topic,
/// which is megabytes on a large cluster for a number we use to paint one
/// health dot (owner ruling 2026-08-19).
pub fn describe_cluster_blocking(
    handle: &ClusterHandle,
    timeout: Duration,
) -> Result<ClusterDescription, ApiError> {
    let call = AdminCall::new(
        handle,
        rd::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_DESCRIBECLUSTER,
        timeout,
    )?;
    call.include_authorized_operations(&handle.name, "describe cluster")?;
    // SAFETY: issuing the call onto our own queue with our own options.
    unsafe { rd::rd_kafka_DescribeCluster(call.rk, call.options, call.queue) };
    let event = call.wait(timeout, &handle.name, "describe cluster")?;
    // SAFETY: the event is a DescribeCluster result (we asked for that op and
    // checked its error above); every pointer below borrows from it and is
    // copied out before the event drops.
    unsafe {
        let result = rd::rd_kafka_event_DescribeCluster_result(event.0);
        if result.is_null() {
            return Err(ApiError::kafka(
                &handle.name,
                "describe cluster: unexpected result type",
            ));
        }
        let mut count = 0usize;
        let nodes = rd::rd_kafka_DescribeCluster_result_nodes(result, &mut count);
        let mut brokers = Vec::with_capacity(count);
        for i in 0..count {
            let node = *nodes.add(i);
            brokers.push((
                rd::rd_kafka_Node_id(node),
                cstr_to_string(rd::rd_kafka_Node_host(node)),
                i32::from(rd::rd_kafka_Node_port(node)),
            ));
        }
        let controller = rd::rd_kafka_DescribeCluster_result_controller(result);
        let controller_id = if controller.is_null() {
            None
        } else {
            // -1 is librdkafka's "unknown controller"
            Some(rd::rd_kafka_Node_id(controller)).filter(|id| *id >= 0)
        };
        let mut op_count = 0usize;
        let ops = rd::rd_kafka_DescribeCluster_result_authorized_operations(result, &mut op_count);
        let authorized_operations = operation_names(ops, op_count);
        Ok(ClusterDescription {
            brokers,
            controller_id,
            authorized_operations,
        })
    }
}

/// SAFETY: `ops` must point at `count` operations, or be null (the broker
/// reported none).
unsafe fn operation_names(
    ops: *const rd::rd_kafka_AclOperation_t,
    count: usize,
) -> Option<Vec<String>> {
    if ops.is_null() {
        return None;
    }
    // SAFETY: the caller guarantees `count` readable elements.
    unsafe {
        Some(
            (0..count)
                .map(|i| cstr_to_string(rd::rd_kafka_AclOperation_name(*ops.add(i))))
                .collect(),
        )
    }
}

/// SAFETY: `nodes` must point at `count` nodes.
unsafe fn node_ids(nodes: *mut *const rd::rd_kafka_Node_t, count: usize) -> Vec<i32> {
    // SAFETY: the caller guarantees `count` readable elements.
    unsafe {
        (0..count)
            .map(|i| rd::rd_kafka_Node_id(*nodes.add(i)))
            .collect()
    }
}

#[derive(Debug)]
pub struct PartitionDescription {
    pub id: i32,
    pub leader: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
}

#[derive(Debug)]
pub struct TopicDescription {
    pub partitions: Vec<PartitionDescription>,
    /// What the connecting principal may do on this topic, as the broker's
    /// authorizer reports it; `None` when the broker reports nothing.
    pub authorized_operations: Option<Vec<String>>,
}

/// One topic's partitions (leader, replicas, ISR) and the key's rights on it
/// in one request — the same answer `fetch_metadata(Some(topic))` gave, plus
/// the rights, for the same one call.
pub fn describe_topic_blocking(
    handle: &ClusterHandle,
    topic: &str,
    timeout: Duration,
) -> Result<TopicDescription, ApiError> {
    let call = AdminCall::new(
        handle,
        rd::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_DESCRIBETOPICS,
        timeout,
    )?;
    call.include_authorized_operations(&handle.name, "describe topic")?;
    let name = CString::new(topic).map_err(|_| {
        ApiError::kafka(
            &handle.name,
            format!("topic name contains a NUL byte: {topic:?}"),
        )
    })?;
    // SAFETY: one topic name, alive for the whole call; the collection is
    // ours to destroy once the call is issued and answered; every pointer
    // read out of the result is copied before the event drops.
    unsafe {
        let mut names = [name.as_ptr()];
        let collection = rd::rd_kafka_TopicCollection_of_topic_names(names.as_mut_ptr(), 1);
        rd::rd_kafka_DescribeTopics(call.rk, collection, call.options, call.queue);
        let waited = call.wait(timeout, &handle.name, "describe topic");
        rd::rd_kafka_TopicCollection_destroy(collection);
        let event = waited?;
        let result = rd::rd_kafka_event_DescribeTopics_result(event.0);
        if result.is_null() {
            return Err(ApiError::kafka(
                &handle.name,
                "describe topic: unexpected result type",
            ));
        }
        let mut count = 0usize;
        let topics = rd::rd_kafka_DescribeTopics_result_topics(result, &mut count);
        if count == 0 {
            return Err(ApiError::topic_not_found(&handle.name, topic));
        }
        let desc = *topics;
        let err = rd::rd_kafka_TopicDescription_error(desc);
        if !err.is_null() {
            let code = rd::rd_kafka_error_code(err);
            if code as i32 != rd::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR as i32 {
                if code == rd::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART {
                    return Err(ApiError::topic_not_found(&handle.name, topic));
                }
                let detail = cstr_to_string(rd::rd_kafka_error_string(err));
                return Err(ApiError::kafka(
                    &handle.name,
                    format!("describe topic: {detail}"),
                ));
            }
        }
        let mut partition_count = 0usize;
        let infos = rd::rd_kafka_TopicDescription_partitions(desc, &mut partition_count);
        if partition_count == 0 {
            return Err(ApiError::topic_not_found(&handle.name, topic));
        }
        let mut partitions = Vec::with_capacity(partition_count);
        for i in 0..partition_count {
            let info = *infos.add(i);
            let leader = rd::rd_kafka_TopicPartitionInfo_leader(info);
            let mut replica_count = 0usize;
            let replicas = rd::rd_kafka_TopicPartitionInfo_replicas(info, &mut replica_count);
            let mut isr_count = 0usize;
            let isr = rd::rd_kafka_TopicPartitionInfo_isr(info, &mut isr_count);
            partitions.push(PartitionDescription {
                id: rd::rd_kafka_TopicPartitionInfo_partition(info),
                leader: if leader.is_null() {
                    -1
                } else {
                    rd::rd_kafka_Node_id(leader)
                },
                replicas: node_ids(replicas, replica_count),
                isr: node_ids(isr, isr_count),
            });
        }
        let mut op_count = 0usize;
        let ops = rd::rd_kafka_TopicDescription_authorized_operations(desc, &mut op_count);
        Ok(TopicDescription {
            partitions,
            authorized_operations: operation_names(ops, op_count),
        })
    }
}

/// One batched ListOffsets for every partition in `partitions`, asking for the
/// given spec. librdkafka splits it per leader broker internally, so a
/// thousand partitions cost ~one request per broker instead of a thousand
/// sequential round trips.
pub fn list_offsets_blocking(
    handle: &ClusterHandle,
    partitions: &[(String, i32)],
    spec: OffsetSpec,
    timeout: Duration,
) -> Result<Vec<PartitionOffset>, ApiError> {
    if partitions.is_empty() {
        return Ok(Vec::new());
    }
    let call = AdminCall::new(
        handle,
        rd::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_LISTOFFSETS,
        timeout,
    )?;
    let tpl = OwnedTpl::build(partitions, spec)?;
    // SAFETY: the list stays alive for the duration of the call.
    unsafe { rd::rd_kafka_ListOffsets(call.rk, tpl.0, call.options, call.queue) };
    let event = call.wait(timeout, &handle.name, "list offsets")?;
    // SAFETY: result borrows from the event; every field is copied out here.
    unsafe {
        let result = rd::rd_kafka_event_ListOffsets_result(event.0);
        if result.is_null() {
            return Err(ApiError::kafka(
                &handle.name,
                "list offsets: unexpected result type",
            ));
        }
        let mut count = 0usize;
        let infos = rd::rd_kafka_ListOffsets_result_infos(result, &mut count);
        let mut out = Vec::with_capacity(count);
        for i in 0..count {
            let tp = rd::rd_kafka_ListOffsetsResultInfo_topic_partition(*infos.add(i));
            if tp.is_null() {
                continue;
            }
            let tp = &*tp;
            out.push(PartitionOffset {
                topic: cstr_to_string(tp.topic),
                partition: tp.partition,
                offset: tp.offset,
                // Per-partition failures are reported in the entry itself: a
                // leader election in flight must not fail the whole batch.
                error: if tp.err as i32
                    == rd::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR as i32
                {
                    None
                } else {
                    Some(cstr_to_string(rd::rd_kafka_err2str(tp.err)))
                },
            });
        }
        Ok(out)
    }
}

/// `list_offsets_blocking` keyed by partition, for callers working within one
/// topic. A partition whose own entry carried an error is absent from the map:
/// callers render it as unknown rather than as a wrong number.
pub fn offsets_by_partition(
    handle: &ClusterHandle,
    partitions: &[(String, i32)],
    spec: OffsetSpec,
    timeout: Duration,
) -> Result<std::collections::HashMap<i32, i64>, ApiError> {
    Ok(list_offsets_blocking(handle, partitions, spec, timeout)?
        .into_iter()
        .filter(|p| p.error.is_none())
        .map(|p| (p.partition, p.offset))
        .collect())
}

/// A consumer group's committed offsets for `partitions`, read through the
/// shared admin client instead of a throwaway consumer built per group
/// (owner-approved 2026-08-19): `committed_offsets` is bound to the calling
/// client's own group.id, so every group used to cost a fresh TCP connect and
/// coordinator lookup. The C API still allows only ONE group per invocation
/// (`MUST always be 1`), so the request count per group is unchanged — the
/// connection setup is what disappears.
///
/// `partitions: None` asks for EVERYTHING the group has committed, across
/// every topic — librdkafka's documented "NULL for all the partitions" mode
/// (verified by spike 2026-08-20). That is how the cluster-wide views ask,
/// instead of enumerating every partition on the cluster and getting back a
/// mostly-empty answer. An EMPTY list is the one thing librdkafka rejects.
///
/// Partitions the group has no committed offset for are simply absent from
/// the returned map.
pub fn committed_offsets_blocking(
    handle: &ClusterHandle,
    group: &str,
    partitions: Option<&[(String, i32)]>,
    timeout: Duration,
) -> Result<std::collections::HashMap<(String, i32), i64>, ApiError> {
    if partitions.is_some_and(|p| p.is_empty()) {
        return Ok(std::collections::HashMap::new());
    }
    let call = AdminCall::new(
        handle,
        rd::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_LISTCONSUMERGROUPOFFSETS,
        timeout,
    )?;
    let tpl = partitions
        .map(|p| OwnedTpl::build(p, OffsetSpec::Invalid))
        .transpose()?;
    let group_id = CString::new(group).map_err(|_| {
        ApiError::kafka(
            &handle.name,
            format!("group id contains a NUL byte: {group:?}"),
        )
    })?;
    // SAFETY: the request object owns nothing we free early; `tpl` outlives the
    // call, and the request is destroyed before returning.
    unsafe {
        let request = rd::rd_kafka_ListConsumerGroupOffsets_new(
            group_id.as_ptr(),
            // NULL = every partition this group committed on
            tpl.as_ref().map_or(std::ptr::null(), |t| t.0),
        );
        let mut requests = [request];
        rd::rd_kafka_ListConsumerGroupOffsets(
            call.rk,
            requests.as_mut_ptr(),
            1,
            call.options,
            call.queue,
        );
        let event = call.wait(timeout, &handle.name, "fetch committed offsets");
        rd::rd_kafka_ListConsumerGroupOffsets_destroy(request);
        let event = event?;
        let result = rd::rd_kafka_event_ListConsumerGroupOffsets_result(event.0);
        if result.is_null() {
            return Err(ApiError::kafka(
                &handle.name,
                "fetch committed offsets: unexpected result type",
            ));
        }
        let mut count = 0usize;
        let groups = rd::rd_kafka_ListConsumerGroupOffsets_result_groups(result, &mut count);
        let mut out = std::collections::HashMap::new();
        for i in 0..count {
            let group_result = *groups.add(i);
            let err = rd::rd_kafka_group_result_error(group_result);
            if !err.is_null() {
                let code = rd::rd_kafka_error_code(err);
                if code as i32 != rd::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR as i32 {
                    let detail = cstr_to_string(rd::rd_kafka_error_string(err));
                    return Err(ApiError::kafka(
                        &handle.name,
                        format!("fetch committed offsets: {detail}"),
                    ));
                }
            }
            let tpl = rd::rd_kafka_group_result_partitions(group_result);
            if tpl.is_null() {
                continue;
            }
            let tpl = &*tpl;
            for j in 0..tpl.cnt as usize {
                let tp = &*tpl.elems.add(j);
                // A partition with no commit comes back as INVALID (-1001)
                if tp.offset >= 0 {
                    out.insert((cstr_to_string(tp.topic), tp.partition), tp.offset);
                }
            }
        }
        Ok(out)
    }
}

#[derive(Debug, Clone, Copy)]
pub enum OffsetSpec {
    Earliest,
    Latest,
    /// The first offset whose timestamp is at or after this many ms since the
    /// epoch; a partition with nothing that late answers -1.
    Timestamp(i64),
    /// "no offset specified" — for calls that read offsets rather than ask
    /// for a position (ListConsumerGroupOffsets).
    Invalid,
}

impl OffsetSpec {
    fn as_offset(self) -> i64 {
        match self {
            // librdkafka's RD_KAFKA_OFFSET_SPEC_* values
            OffsetSpec::Earliest => -2,
            OffsetSpec::Latest => -1,
            OffsetSpec::Timestamp(ms) => ms,
            OffsetSpec::Invalid => -1001,
        }
    }
}

#[derive(Debug, Clone)]
pub struct PartitionOffset {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub error: Option<String>,
}

/// A topic-partition list built for one call and destroyed with it.
struct OwnedTpl(*mut rd::rd_kafka_topic_partition_list_t);

impl OwnedTpl {
    fn build(partitions: &[(String, i32)], spec: OffsetSpec) -> Result<Self, ApiError> {
        Self::with_offsets(
            partitions
                .iter()
                .map(|(t, p)| (t.as_str(), *p, spec.as_offset())),
        )
    }

    /// One entry per partition, each with its own offset — what an alter
    /// request carries, where every partition moves to its own target.
    fn with_offsets<'a>(
        entries: impl IntoIterator<Item = (&'a str, i32, i64)>,
    ) -> Result<Self, ApiError> {
        // SAFETY: the list is created here and owned by the returned guard.
        unsafe {
            let tpl = rd::rd_kafka_topic_partition_list_new(0);
            let guard = Self(tpl);
            for (topic, partition, offset) in entries {
                let name = CString::new(topic).map_err(|_| {
                    ApiError::kafka("", format!("topic name contains a NUL byte: {topic:?}"))
                })?;
                let entry = rd::rd_kafka_topic_partition_list_add(tpl, name.as_ptr(), partition);
                (*entry).offset = offset;
            }
            Ok(guard)
        }
    }
}

impl Drop for OwnedTpl {
    fn drop(&mut self) {
        // SAFETY: created in `build`, destroyed once.
        unsafe { rd::rd_kafka_topic_partition_list_destroy(self.0) };
    }
}

/// Moves a group's committed offsets to the given positions in one
/// AlterConsumerGroupOffsets. The coordinator refuses a group with live
/// members; callers check that first so the refusal is explained, not
/// merely reported. Every partition must succeed: a partial move is
/// reported as an error naming the partitions that did not.
pub fn alter_consumer_group_offsets_blocking(
    handle: &ClusterHandle,
    group: &str,
    offsets: &[(String, i32, i64)],
    timeout: Duration,
) -> Result<(), ApiError> {
    if offsets.is_empty() {
        return Ok(());
    }
    let call = AdminCall::new(
        handle,
        rd::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_ALTERCONSUMERGROUPOFFSETS,
        timeout,
    )?;
    let tpl = OwnedTpl::with_offsets(offsets.iter().map(|(t, p, o)| (t.as_str(), *p, *o)))?;
    let group_id = CString::new(group).map_err(|_| {
        ApiError::kafka(
            &handle.name,
            format!("group id contains a NUL byte: {group:?}"),
        )
    })?;
    // SAFETY: the request copies the list; it is destroyed after the call
    // returns, and the event is ours to read until dropped.
    unsafe {
        let request = rd::rd_kafka_AlterConsumerGroupOffsets_new(group_id.as_ptr(), tpl.0);
        let mut requests = [request];
        rd::rd_kafka_AlterConsumerGroupOffsets(
            call.rk,
            requests.as_mut_ptr(),
            1,
            call.options,
            call.queue,
        );
        let event = call.wait(timeout, &handle.name, "reset offsets");
        rd::rd_kafka_AlterConsumerGroupOffsets_destroy(request);
        let event = event?;
        let result = rd::rd_kafka_event_AlterConsumerGroupOffsets_result(event.0);
        if result.is_null() {
            return Err(ApiError::kafka(
                &handle.name,
                "reset offsets: unexpected result type",
            ));
        }
        let mut count = 0usize;
        let groups = rd::rd_kafka_AlterConsumerGroupOffsets_result_groups(result, &mut count);
        let mut failed = Vec::new();
        for i in 0..count {
            let group_result = *groups.add(i);
            let err = rd::rd_kafka_group_result_error(group_result);
            if !err.is_null()
                && rd::rd_kafka_error_code(err) as i32
                    != rd::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR as i32
            {
                let detail = cstr_to_string(rd::rd_kafka_error_string(err));
                return Err(ApiError::broker_refused(
                    &handle.name,
                    format!("reset offsets: {detail}"),
                ));
            }
            let tpl = rd::rd_kafka_group_result_partitions(group_result);
            if tpl.is_null() {
                continue;
            }
            let tpl = &*tpl;
            for j in 0..tpl.cnt as usize {
                let tp = &*tpl.elems.add(j);
                if tp.err as i32 != rd::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR as i32 {
                    failed.push(format!(
                        "{}/{}: {}",
                        cstr_to_string(tp.topic),
                        tp.partition,
                        cstr_to_string(rd::rd_kafka_err2str(tp.err))
                    ));
                }
            }
        }
        if failed.is_empty() {
            Ok(())
        } else {
            Err(ApiError::broker_refused(
                &handle.name,
                format!("reset offsets: {}", failed.join(", ")),
            ))
        }
    }
}

/// One member of a described group, as the coordinator sees it.
#[derive(Debug)]
pub struct MemberDescription {
    pub member_id: String,
    pub client_id: String,
    pub host: String,
    /// The partitions this member currently owns, stated by the coordinator —
    /// right for the classic and the KIP-848 protocol alike, unlike the
    /// assignment blob the new protocol leaves empty. `None` when the
    /// coordinator reported no assignment at all: unknown, not zero.
    pub assigned: Option<Vec<(String, i32)>>,
}

#[derive(Debug)]
pub struct GroupDescription {
    pub group_id: String,
    pub state: String,
    /// `CLASSIC` or `CONSUMER` (KIP-848) — what protocol this group speaks.
    pub group_type: String,
    pub assignor: String,
    pub members: Vec<MemberDescription>,
    /// What the connecting principal may do on this group, as the broker's
    /// authorizer reports it; `None` when the broker reports nothing.
    pub authorized_operations: Option<Vec<String>>,
}

/// Describes ONE group through the coordinator. Replaces `fetch_group_list`
/// for a single group, which asks EVERY broker for its whole group list first
/// (`rdkafka.c`: one ListGroups per broker) and then describes the match — so
/// it costs one request per broker in the cluster for one group's detail.
/// This is one coordinator request instead, and it is the only path that
/// reports KIP-848 groups truthfully: the legacy DescribeGroups calls them
/// `Dead` with no members even while they are Stable and consuming.
///
/// `Ok(None)` means the coordinator does not know this group.
pub fn describe_consumer_group_blocking(
    handle: &ClusterHandle,
    group: &str,
    timeout: Duration,
) -> Result<Option<GroupDescription>, ApiError> {
    let call = AdminCall::new(
        handle,
        rd::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_DESCRIBECONSUMERGROUPS,
        timeout,
    )?;
    let group_id = CString::new(group).map_err(|_| {
        ApiError::kafka(
            &handle.name,
            format!("group id contains a NUL byte: {group:?}"),
        )
    })?;
    call.include_authorized_operations(&handle.name, "describe group")?;
    // SAFETY: one group name, alive for the whole call; every pointer read out
    // of the result is copied before the event drops.
    unsafe {
        let mut names = [group_id.as_ptr()];
        rd::rd_kafka_DescribeConsumerGroups(
            call.rk,
            names.as_mut_ptr(),
            1,
            call.options,
            call.queue,
        );
        let event = call.wait(timeout, &handle.name, "describe group")?;
        let result = rd::rd_kafka_event_DescribeConsumerGroups_result(event.0);
        if result.is_null() {
            return Err(ApiError::kafka(
                &handle.name,
                "describe group: unexpected result type",
            ));
        }
        let mut count = 0usize;
        let groups = rd::rd_kafka_DescribeConsumerGroups_result_groups(result, &mut count);
        if count == 0 {
            return Ok(None);
        }
        let desc = *groups;
        let err = rd::rd_kafka_ConsumerGroupDescription_error(desc);
        if !err.is_null() {
            let code = rd::rd_kafka_error_code(err);
            if code as i32 != rd::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR as i32 {
                // "no such group" is an answer, not a failure: the caller may
                // still have committed offsets to show for it.
                if code == rd::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_GROUP_ID_NOT_FOUND {
                    return Ok(None);
                }
                let detail = cstr_to_string(rd::rd_kafka_error_string(err));
                return Err(ApiError::kafka(
                    &handle.name,
                    format!("describe group: {detail}"),
                ));
            }
        }
        let member_count = rd::rd_kafka_ConsumerGroupDescription_member_count(desc);
        let mut members = Vec::with_capacity(member_count);
        for i in 0..member_count {
            let m = rd::rd_kafka_ConsumerGroupDescription_member(desc, i);
            let assignment = rd::rd_kafka_MemberDescription_assignment(m);
            let assigned = (!assignment.is_null()).then(|| {
                let mut owned = Vec::new();
                let tpl = rd::rd_kafka_MemberAssignment_partitions(assignment);
                if !tpl.is_null() {
                    let tpl = &*tpl;
                    for j in 0..tpl.cnt as usize {
                        let tp = &*tpl.elems.add(j);
                        owned.push((cstr_to_string(tp.topic), tp.partition));
                    }
                }
                owned
            });
            members.push(MemberDescription {
                member_id: cstr_to_string(rd::rd_kafka_MemberDescription_consumer_id(m)),
                client_id: cstr_to_string(rd::rd_kafka_MemberDescription_client_id(m)),
                host: cstr_to_string(rd::rd_kafka_MemberDescription_host(m)),
                assigned,
            });
        }
        Ok(Some(GroupDescription {
            group_id: cstr_to_string(rd::rd_kafka_ConsumerGroupDescription_group_id(desc)),
            state: cstr_to_string(rd::rd_kafka_consumer_group_state_name(
                rd::rd_kafka_ConsumerGroupDescription_state(desc),
            )),
            group_type: cstr_to_string(rd::rd_kafka_consumer_group_type_name(
                rd::rd_kafka_ConsumerGroupDescription_type(desc),
            )),
            assignor: cstr_to_string(rd::rd_kafka_ConsumerGroupDescription_partition_assignor(
                desc,
            )),
            members,
            authorized_operations: {
                let mut op_count = 0usize;
                let ops = rd::rd_kafka_ConsumerGroupDescription_authorized_operations(
                    desc,
                    &mut op_count,
                );
                operation_names(ops, op_count)
            },
        }))
    }
}

/// One group as the modern listing reports it: no members, but a state and a
/// protocol type that are correct for both the classic and the KIP-848
/// protocol — which the legacy list's DescribeGroups half is not.
#[derive(Debug, Clone)]
pub struct GroupListing {
    pub group_id: String,
    pub state: String,
    pub group_type: String,
}

/// Every consumer group, from ListGroups at the highest version the brokers
/// support (state came in v4, group type in v5). librdkafka's legacy
/// `list_groups` helper pins v0 — names only — and then has to ask the classic
/// DescribeGroups for state, which reports every KIP-848 group as `Dead`.
///
/// One admin call, but a request per broker underneath: a group is known only
/// to its own coordinator, so the listing is a fan-out that librdkafka merges.
/// Bounded by broker count, never by group count.
pub fn list_consumer_groups_blocking(
    handle: &ClusterHandle,
    timeout: Duration,
) -> Result<Vec<GroupListing>, ApiError> {
    let call = AdminCall::new(
        handle,
        rd::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_LISTCONSUMERGROUPS,
        timeout,
    )?;
    // SAFETY: issuing onto our own queue; every string is copied out of the
    // result before the event drops.
    unsafe {
        rd::rd_kafka_ListConsumerGroups(call.rk, call.options, call.queue);
        let event = call.wait(timeout, &handle.name, "list groups")?;
        let result = rd::rd_kafka_event_ListConsumerGroups_result(event.0);
        if result.is_null() {
            return Err(ApiError::kafka(
                &handle.name,
                "list groups: unexpected result type",
            ));
        }
        // A fan-out can succeed on some brokers and fail on others. A partial
        // group list would silently hide groups, so any broker's failure fails
        // the call — the caller shows the error rather than a short list.
        let mut error_count = 0usize;
        let errors = rd::rd_kafka_ListConsumerGroups_result_errors(result, &mut error_count);
        if error_count > 0 {
            let detail = cstr_to_string(rd::rd_kafka_error_string(*errors));
            return Err(ApiError::kafka(
                &handle.name,
                format!("list groups: {detail}"),
            ));
        }
        let mut count = 0usize;
        let listings = rd::rd_kafka_ListConsumerGroups_result_valid(result, &mut count);
        let mut out = Vec::with_capacity(count);
        for i in 0..count {
            let listing = *listings.add(i);
            out.push(GroupListing {
                group_id: cstr_to_string(rd::rd_kafka_ConsumerGroupListing_group_id(listing)),
                state: cstr_to_string(rd::rd_kafka_consumer_group_state_name(
                    rd::rd_kafka_ConsumerGroupListing_state(listing),
                )),
                group_type: cstr_to_string(rd::rd_kafka_consumer_group_type_name(
                    rd::rd_kafka_ConsumerGroupListing_type(listing),
                )),
            });
        }
        Ok(out)
    }
}

#[derive(Debug, Clone)]
pub struct ConfigEntry {
    pub name: String,
    pub value: Option<String>,
    pub is_default: bool,
}

/// One topic's configuration. Bound here rather than taken from
/// rust-rdkafka's `AdminClient` so the cluster keeps ONE client: two clients
/// means two tallies, and librdkafka can only deliver the consumer's — an
/// admin client's requests would be spent invisibly (`call_stats`).
pub fn describe_topic_config_blocking(
    handle: &ClusterHandle,
    topic: &str,
    timeout: Duration,
) -> Result<Vec<ConfigEntry>, ApiError> {
    let call = AdminCall::new(
        handle,
        rd::rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_DESCRIBECONFIGS,
        timeout,
    )?;
    let name = CString::new(topic).map_err(|_| {
        ApiError::kafka(
            &handle.name,
            format!("topic name contains a NUL byte: {topic:?}"),
        )
    })?;
    // SAFETY: the resource is destroyed on every path below before returning,
    // and every string is copied out of the result before the event drops.
    unsafe {
        let resource = rd::rd_kafka_ConfigResource_new(
            rd::rd_kafka_ResourceType_t::RD_KAFKA_RESOURCE_TOPIC,
            name.as_ptr(),
        );
        if resource.is_null() {
            return Err(ApiError::kafka(
                &handle.name,
                "describe configs: invalid topic resource",
            ));
        }
        let mut resources = [resource];
        rd::rd_kafka_DescribeConfigs(call.rk, resources.as_mut_ptr(), 1, call.options, call.queue);
        let event = call.wait(timeout, &handle.name, "describe configs");
        rd::rd_kafka_ConfigResource_destroy(resource);
        let event = event?;
        let result = rd::rd_kafka_event_DescribeConfigs_result(event.0);
        if result.is_null() {
            return Err(ApiError::kafka(
                &handle.name,
                "describe configs: unexpected result type",
            ));
        }
        let mut count = 0usize;
        let described = rd::rd_kafka_DescribeConfigs_result_resources(result, &mut count);
        let mut out = Vec::new();
        for i in 0..count {
            let res = *described.add(i);
            let err = rd::rd_kafka_ConfigResource_error(res);
            if err as i32 != rd::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR as i32 {
                let detail = cstr_to_string(rd::rd_kafka_ConfigResource_error_string(res));
                return Err(ApiError::kafka(
                    &handle.name,
                    format!("describe configs: {detail}"),
                ));
            }
            let mut entry_count = 0usize;
            let entries = rd::rd_kafka_ConfigResource_configs(res, &mut entry_count);
            for j in 0..entry_count {
                let entry = *entries.add(j);
                let raw = rd::rd_kafka_ConfigEntry_value(entry);
                out.push(ConfigEntry {
                    name: cstr_to_string(rd::rd_kafka_ConfigEntry_name(entry)),
                    // A null value is a config with none set, which is not the
                    // same as one set to the empty string.
                    value: (!raw.is_null()).then(|| cstr_to_string(raw)),
                    is_default: rd::rd_kafka_ConfigEntry_is_default(entry) != 0,
                });
            }
        }
        Ok(out)
    }
}
