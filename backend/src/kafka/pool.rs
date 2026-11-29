use super::error::ReadError;
use super::wire::{Connection, Security};
use crate::cluster::call_stats::CallStats;
use crate::config::ClusterConfig;
use crate::message::fetch::RawRecord;
use futures_util::future::BoxFuture;
use kafka_protocol::ResponseError;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
use kafka_protocol::messages::{
    BrokerId, FetchRequest, ListOffsetsRequest, MetadataRequest, TopicName,
};
use kafka_protocol::protocol::StrBytes;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::OnceCell;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum OffsetSpec {
    Earliest,
    Latest,
    Timestamp(i64),
}

#[derive(Debug)]
pub struct PartitionFetch {
    pub partition: i32,
    pub records: Vec<RawRecord>,
    pub wire_bytes: usize,
    pub high_watermark: i64,
    pub last_stable_offset: i64,
    pub log_start_offset: i64,
}

pub trait PartitionReader: Send + Sync {
    fn fetch<'a>(
        &'a self,
        topic: &'a str,
        partition: i32,
        offset: i64,
        max_bytes: i32,
        max_wait_ms: i32,
    ) -> BoxFuture<'a, Result<PartitionFetch, ReadError>>;

    fn offsets<'a>(
        &'a self,
        topic: &'a str,
        wanted: &'a [(i32, OffsetSpec)],
    ) -> BoxFuture<'a, Result<Vec<(i32, i64)>, ReadError>>;
}

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const CALL_TIMEOUT: Duration = Duration::from_secs(10);
const IDLE_TTL: Duration = Duration::from_secs(300);
const IDLE_SWEEP: Duration = Duration::from_secs(60);
const READ_COMMITTED: i8 = 1;
const NO_LEADER_EPOCH: i32 = -1;
const CONSUMER_REPLICA: BrokerId = BrokerId(-1);

struct Broker {
    addr: String,
    host: String,
}

#[derive(Default)]
struct Topology {
    brokers: HashMap<i32, Broker>,
    leaders: HashMap<(String, i32), i32>,
}

type Attempt<T> = Result<T, (ReadError, Option<i32>)>;

type ConnectionCell = Arc<OnceCell<Arc<Connection>>>;

pub struct ReadPool {
    cfg: ClusterConfig,
    call_stats: Arc<CallStats>,
    topology: Mutex<Topology>,
    refreshing: tokio::sync::Mutex<()>,
    connections: Mutex<HashMap<i32, ConnectionCell>>,
    bootstrap: Mutex<ConnectionCell>,
    last_used: Mutex<Instant>,
    opened: AtomicU64,
    idle_ttl: Mutex<Duration>,
    call_timeout: Mutex<Duration>,
    sweeping: AtomicBool,
}

pub fn bootstrap_addresses(bootstrap: &str) -> Vec<String> {
    bootstrap
        .split(',')
        .map(str::trim)
        .filter(|a| !a.is_empty())
        .map(str::to_string)
        .collect()
}

fn host_of(addr: &str) -> String {
    addr.rsplit_once(':')
        .map(|(host, _)| host)
        .unwrap_or(addr)
        .to_string()
}

impl ReadPool {
    pub fn new(cfg: ClusterConfig, call_stats: Arc<CallStats>) -> Arc<ReadPool> {
        Arc::new(ReadPool {
            cfg,
            call_stats,
            topology: Mutex::new(Topology::default()),
            refreshing: tokio::sync::Mutex::new(()),
            connections: Mutex::new(HashMap::new()),
            bootstrap: Mutex::new(Arc::new(OnceCell::new())),
            last_used: Mutex::new(Instant::now()),
            opened: AtomicU64::new(0),
            idle_ttl: Mutex::new(IDLE_TTL),
            call_timeout: Mutex::new(CALL_TIMEOUT),
            sweeping: AtomicBool::new(false),
        })
    }

    pub fn idle_ttl(self: Arc<Self>, ttl: Duration) -> Arc<Self> {
        *self.idle_ttl.lock().expect("ttl lock") = ttl;
        self
    }

    pub fn call_timeout(self: Arc<Self>, timeout: Duration) -> Arc<Self> {
        *self.call_timeout.lock().expect("call timeout lock") = timeout;
        self
    }

    fn deadline(&self) -> Duration {
        *self.call_timeout.lock().expect("call timeout lock")
    }

    pub fn connections_opened(&self) -> u64 {
        self.opened.load(Ordering::SeqCst)
    }

    pub fn live_connections(&self) -> usize {
        let brokers = self
            .connections
            .lock()
            .expect("connections lock")
            .values()
            .filter(|c| c.get().is_some_and(|c| !c.is_dead()))
            .count();
        let bootstrap = self
            .bootstrap
            .lock()
            .expect("bootstrap lock")
            .get()
            .is_some_and(|c| !c.is_dead());
        brokers + usize::from(bootstrap)
    }

    #[doc(hidden)]
    pub fn close_all_connections_for_test(&self) {
        self.close_all();
    }

    fn close_all(&self) {
        self.connections.lock().expect("connections lock").clear();
        *self.bootstrap.lock().expect("bootstrap lock") = Arc::new(OnceCell::new());
    }

    fn touch(self: &Arc<Self>) {
        *self.last_used.lock().expect("last_used lock") = Instant::now();
        if self.sweeping.swap(true, Ordering::SeqCst) {
            return;
        }
        let pool = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                let Some(me) = pool.upgrade() else { return };
                let ttl = *me.idle_ttl.lock().expect("ttl lock");
                drop(me);
                tokio::time::sleep(IDLE_SWEEP.min(ttl)).await;
                let Some(me) = pool.upgrade() else { return };
                let idle = me.last_used.lock().expect("last_used lock").elapsed();
                if idle >= ttl {
                    me.close_all();
                }
            }
        });
    }

    async fn bootstrap_connection(self: &Arc<Self>) -> Result<Arc<Connection>, ReadError> {
        let cell = {
            let mut guard = self.bootstrap.lock().expect("bootstrap lock");
            if guard.get().is_some_and(|c| c.is_dead()) {
                *guard = Arc::new(OnceCell::new());
            }
            guard.clone()
        };
        cell.get_or_try_init(|| async {
            let mut last = ReadError::Transport("no bootstrap address configured".into());
            for addr in bootstrap_addresses(&self.cfg.bootstrap) {
                let security = Security::for_cluster(&self.cfg, &host_of(&addr));
                match Connection::open(&addr, &security, CONNECT_TIMEOUT).await {
                    Ok(c) => {
                        self.opened.fetch_add(1, Ordering::SeqCst);
                        self.call_stats.count_direct(&addr, "Connect");
                        return Ok(Arc::new(c));
                    }
                    Err(e) => last = e,
                }
            }
            Err(last)
        })
        .await
        .cloned()
    }

    async fn refresh_topology(self: &Arc<Self>, topic: &str) -> Result<(), ReadError> {
        let conn = self.bootstrap_connection().await?;
        let req = MetadataRequest::default()
            .with_topics(Some(vec![
                MetadataRequestTopic::default().with_name(Some(topic_name(topic))),
            ]))
            .with_allow_auto_topic_creation(false);
        self.call_stats
            .count_direct(&self.cfg.bootstrap, "Metadata");
        let res = conn.call(req, self.deadline()).await?;
        let mut topology = self.topology.lock().expect("topology lock");
        for b in &res.brokers {
            topology.brokers.insert(
                b.node_id.0,
                Broker {
                    addr: format!("{}:{}", b.host, b.port),
                    host: b.host.to_string(),
                },
            );
        }
        for t in &res.topics {
            if let Some(err) = ResponseError::try_from_code(t.error_code) {
                return Err(ReadError::Protocol(err));
            }
            let name = t.name.as_ref().map(|n| n.0.to_string()).unwrap_or_default();
            for p in &t.partitions {
                topology
                    .leaders
                    .insert((name.clone(), p.partition_index), p.leader_id.0);
            }
        }
        Ok(())
    }

    fn cached_leader(&self, topic: &str, partition: i32) -> Option<i32> {
        self.topology
            .lock()
            .expect("topology lock")
            .leaders
            .get(&(topic.to_string(), partition))
            .copied()
            .filter(|l| *l >= 0)
    }

    async fn leader_connection(
        self: &Arc<Self>,
        topic: &str,
        partition: i32,
    ) -> Result<(i32, Arc<Connection>), ReadError> {
        let leader = match self.cached_leader(topic, partition) {
            Some(l) => l,
            None => {
                let _one_refresh_at_a_time = self.refreshing.lock().await;
                match self.cached_leader(topic, partition) {
                    Some(l) => l,
                    None => {
                        self.refresh_topology(topic).await?;
                        self.cached_leader(topic, partition)
                            .ok_or(ReadError::Protocol(ResponseError::LeaderNotAvailable))?
                    }
                }
            }
        };
        let (addr, host) = {
            let topology = self.topology.lock().expect("topology lock");
            let b = topology
                .brokers
                .get(&leader)
                .ok_or(ReadError::Protocol(ResponseError::LeaderNotAvailable))?;
            (b.addr.clone(), b.host.clone())
        };
        let cell = self
            .connections
            .lock()
            .expect("connections lock")
            .entry(leader)
            .or_insert_with(|| Arc::new(OnceCell::new()))
            .clone();
        let conn = cell
            .get_or_try_init(|| async {
                let security = Security::for_cluster(&self.cfg, &host);
                let c = Connection::open(&addr, &security, CONNECT_TIMEOUT).await?;
                self.opened.fetch_add(1, Ordering::SeqCst);
                self.call_stats.count_direct(&addr, "Connect");
                Ok::<_, ReadError>(Arc::new(c))
            })
            .await?
            .clone();
        if conn.is_dead() {
            self.connections
                .lock()
                .expect("connections lock")
                .remove(&leader);
            return Err(ReadError::Transport("connection is closed".into()));
        }
        Ok((leader, conn))
    }

    fn evict(&self, leader: Option<i32>, topic: &str, partition: i32) {
        if let Some(l) = leader {
            self.connections
                .lock()
                .expect("connections lock")
                .remove(&l);
        }
        self.topology
            .lock()
            .expect("topology lock")
            .leaders
            .remove(&(topic.to_string(), partition));
    }

    fn broker_addr(&self, leader: i32) -> String {
        self.topology
            .lock()
            .expect("topology lock")
            .brokers
            .get(&leader)
            .map(|b| b.addr.clone())
            .unwrap_or_default()
    }

    fn retriable(e: &ReadError) -> bool {
        use ResponseError as E;
        matches!(
            e,
            ReadError::Transport(_)
                | ReadError::Timeout(_)
                | ReadError::Protocol(
                    E::NotLeaderOrFollower
                        | E::LeaderNotAvailable
                        | E::UnknownTopicOrPartition
                        | E::ReplicaNotAvailable
                        | E::KafkaStorageError
                )
        )
    }

    async fn fetch_once(
        self: &Arc<Self>,
        topic: &str,
        partition: i32,
        offset: i64,
        max_bytes: i32,
        max_wait_ms: i32,
    ) -> Attempt<PartitionFetch> {
        let (leader, conn) = self
            .leader_connection(topic, partition)
            .await
            .map_err(|e| (e, None))?;
        let req = FetchRequest::default()
            .with_replica_id(CONSUMER_REPLICA)
            .with_max_wait_ms(max_wait_ms)
            .with_min_bytes(1)
            .with_max_bytes(max_bytes)
            .with_isolation_level(READ_COMMITTED)
            .with_session_id(0)
            .with_session_epoch(-1)
            .with_topics(vec![
                FetchTopic::default()
                    .with_topic(topic_name(topic))
                    .with_partitions(vec![
                        FetchPartition::default()
                            .with_partition(partition)
                            .with_current_leader_epoch(NO_LEADER_EPOCH)
                            .with_fetch_offset(offset)
                            .with_log_start_offset(-1)
                            .with_partition_max_bytes(max_bytes),
                    ]),
            ]);
        self.call_stats
            .count_direct(&self.broker_addr(leader), "Fetch");
        let deadline = self.deadline() + Duration::from_millis(max_wait_ms.max(0) as u64);
        let res = conn
            .call(req, deadline)
            .await
            .map_err(|e| (e, Some(leader)))?;
        if let Some(err) = ResponseError::try_from_code(res.error_code) {
            return Err((ReadError::Protocol(err), Some(leader)));
        }
        let data = res
            .responses
            .iter()
            .flat_map(|t| t.partitions.iter())
            .find(|p| p.partition_index == partition)
            .ok_or((
                ReadError::Decode("fetch response lacks the partition".into()),
                None,
            ))?;
        if let Some(err) = ResponseError::try_from_code(data.error_code) {
            return Err((ReadError::Protocol(err), Some(leader)));
        }
        let aborted: Vec<(i64, i64)> = data
            .aborted_transactions
            .iter()
            .flatten()
            .map(|a| (a.producer_id.0, a.first_offset))
            .collect();
        let mut records = match &data.records {
            Some(bytes) if !bytes.is_empty() => {
                super::batch::decode_records(bytes.clone(), offset, &aborted)
                    .map_err(|e| (e, None))?
            }
            _ => Vec::new(),
        };
        for r in &mut records {
            r.partition = partition;
        }
        Ok(PartitionFetch {
            partition,
            records,
            wire_bytes: data.records.as_ref().map_or(0, |bytes| bytes.len()),
            high_watermark: data.high_watermark,
            last_stable_offset: data.last_stable_offset,
            log_start_offset: data.log_start_offset,
        })
    }

    async fn list_offset_once(
        self: &Arc<Self>,
        topic: &str,
        partition: i32,
        timestamp: i64,
    ) -> Attempt<i64> {
        let (leader, conn) = self
            .leader_connection(topic, partition)
            .await
            .map_err(|e| (e, None))?;
        let req = ListOffsetsRequest::default()
            .with_replica_id(CONSUMER_REPLICA)
            .with_isolation_level(READ_COMMITTED)
            .with_topics(vec![
                ListOffsetsTopic::default()
                    .with_name(topic_name(topic))
                    .with_partitions(vec![
                        ListOffsetsPartition::default()
                            .with_partition_index(partition)
                            .with_current_leader_epoch(NO_LEADER_EPOCH)
                            .with_timestamp(timestamp),
                    ]),
            ]);
        self.call_stats
            .count_direct(&self.broker_addr(leader), "ListOffsets");
        let res = conn
            .call(req, self.deadline())
            .await
            .map_err(|e| (e, Some(leader)))?;
        let p = res
            .topics
            .iter()
            .flat_map(|t| t.partitions.iter())
            .find(|p| p.partition_index == partition)
            .ok_or((
                ReadError::Decode("list offsets response lacks the partition".into()),
                None,
            ))?;
        match ResponseError::try_from_code(p.error_code) {
            Some(err) => Err((ReadError::Protocol(err), Some(leader))),
            None => Ok(p.offset),
        }
    }
}

fn topic_name(topic: &str) -> TopicName {
    TopicName(StrBytes::from_string(topic.to_string()))
}

impl PartitionReader for Arc<ReadPool> {
    fn fetch<'a>(
        &'a self,
        topic: &'a str,
        partition: i32,
        offset: i64,
        max_bytes: i32,
        max_wait_ms: i32,
    ) -> BoxFuture<'a, Result<PartitionFetch, ReadError>> {
        Box::pin(async move {
            self.touch();
            match self
                .fetch_once(topic, partition, offset, max_bytes, max_wait_ms)
                .await
            {
                Ok(f) => Ok(f),
                Err((e, leader)) if ReadPool::retriable(&e) => {
                    self.evict(leader, topic, partition);
                    self.fetch_once(topic, partition, offset, max_bytes, max_wait_ms)
                        .await
                        .map_err(|(e, _)| e)
                }
                Err((e, _)) => Err(e),
            }
        })
    }

    fn offsets<'a>(
        &'a self,
        topic: &'a str,
        wanted: &'a [(i32, OffsetSpec)],
    ) -> BoxFuture<'a, Result<Vec<(i32, i64)>, ReadError>> {
        Box::pin(async move {
            self.touch();
            let mut out = Vec::with_capacity(wanted.len());
            for &(partition, spec) in wanted {
                let timestamp = match spec {
                    OffsetSpec::Earliest => -2,
                    OffsetSpec::Latest => -1,
                    OffsetSpec::Timestamp(ts) => ts,
                };
                let offset = match self.list_offset_once(topic, partition, timestamp).await {
                    Ok(o) => o,
                    Err((e, leader)) if ReadPool::retriable(&e) => {
                        self.evict(leader, topic, partition);
                        self.list_offset_once(topic, partition, timestamp)
                            .await
                            .map_err(|(e, _)| e)?
                    }
                    Err((e, _)) => return Err(e),
                };
                out.push((partition, offset));
            }
            Ok(out)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::{BufMut, BytesMut};
    use kafka_protocol::messages::api_versions_response::ApiVersion;
    use kafka_protocol::messages::fetch_response::{FetchableTopicResponse, PartitionData};
    use kafka_protocol::messages::metadata_response::{
        MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
    };
    use kafka_protocol::messages::{
        ApiKey, ApiVersionsResponse, FetchResponse, MetadataResponse, RequestHeader, ResponseHeader,
    };
    use kafka_protocol::protocol::{Encodable, decode_request_header_from_buffer};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    const TOPIC: &str = "t";

    async fn read_frame(stream: &mut TcpStream) -> Option<(RequestHeader, BytesMut)> {
        let mut len = [0u8; 4];
        stream.read_exact(&mut len).await.ok()?;
        let mut body = vec![0u8; i32::from_be_bytes(len) as usize];
        stream.read_exact(&mut body).await.ok()?;
        let mut buf = BytesMut::from(body.as_slice());
        let header = decode_request_header_from_buffer(&mut buf).ok()?;
        Some((header, buf))
    }

    fn frame<T: Encodable>(api: ApiKey, header: &RequestHeader, body: &T) -> Vec<u8> {
        let mut buf = BytesMut::new();
        ResponseHeader::default()
            .with_correlation_id(header.correlation_id)
            .encode(
                &mut buf,
                api.response_header_version(header.request_api_version),
            )
            .unwrap();
        body.encode(&mut buf, header.request_api_version).unwrap();
        let mut out = BytesMut::new();
        out.put_i32(buf.len() as i32);
        out.put_slice(&buf);
        out.to_vec()
    }

    fn api_versions() -> ApiVersionsResponse {
        let v = |key: ApiKey, min: i16, max: i16| {
            ApiVersion::default()
                .with_api_key(key as i16)
                .with_min_version(min)
                .with_max_version(max)
        };
        ApiVersionsResponse::default().with_api_keys(vec![
            v(ApiKey::ApiVersions, 0, 3),
            v(ApiKey::Fetch, 4, 12),
            v(ApiKey::ListOffsets, 2, 7),
            v(ApiKey::Metadata, 1, 9),
        ])
    }

    fn metadata(port: u16) -> MetadataResponse {
        MetadataResponse::default()
            .with_brokers(vec![
                MetadataResponseBroker::default()
                    .with_node_id(BrokerId(0))
                    .with_host(StrBytes::from_string("127.0.0.1".into()))
                    .with_port(port as i32),
            ])
            .with_topics(vec![
                MetadataResponseTopic::default()
                    .with_name(Some(topic_name(TOPIC)))
                    .with_partitions(vec![
                        MetadataResponsePartition::default()
                            .with_partition_index(0)
                            .with_leader_id(BrokerId(0)),
                    ]),
            ])
    }

    fn empty_fetch() -> FetchResponse {
        FetchResponse::default().with_responses(vec![
            FetchableTopicResponse::default()
                .with_topic(topic_name(TOPIC))
                .with_partitions(vec![
                    PartitionData::default()
                        .with_partition_index(0)
                        .with_high_watermark(0)
                        .with_last_stable_offset(0),
                ]),
        ])
    }

    /// A one-broker cluster that answers every read with nothing. While
    /// `drop_after_next` is set it answers one more request, then closes
    /// the socket from its own side, as a broker reclaiming an idle
    /// connection does.
    async fn fake_cluster(drop_after_next: Arc<AtomicBool>, stalled: Arc<AtomicBool>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let drop_after_next = drop_after_next.clone();
                let stalled = stalled.clone();
                tokio::spawn(async move {
                    while let Some((header, _)) = read_frame(&mut stream).await {
                        let api = ApiKey::try_from(header.request_api_key).unwrap();
                        if api == ApiKey::Fetch && stalled.load(Ordering::SeqCst) {
                            tokio::time::sleep(Duration::from_secs(30)).await;
                            return;
                        }
                        let bytes = match api {
                            ApiKey::ApiVersions => frame(api, &header, &api_versions()),
                            ApiKey::Metadata => frame(api, &header, &metadata(addr.port())),
                            ApiKey::Fetch => frame(api, &header, &empty_fetch()),
                            _ => return,
                        };
                        stream.write_all(&bytes).await.unwrap();
                        if api == ApiKey::Fetch && drop_after_next.swap(false, Ordering::SeqCst) {
                            let _ = stream.shutdown().await;
                            return;
                        }
                    }
                });
            }
        });
        addr.to_string()
    }

    fn pool_for(addr: &str) -> Arc<ReadPool> {
        let cfg = ClusterConfig {
            name: "fake".into(),
            bootstrap: addr.to_string(),
            broker_call_stats_ms: 0,
            sasl: None,
            schema_registry: None,
            actions: Default::default(),
        };
        ReadPool::new(cfg, Arc::new(CallStats::default()))
    }

    #[tokio::test]
    async fn a_connection_the_broker_closed_is_replaced_on_the_next_read_without_an_error() {
        let drop_after_next = Arc::new(AtomicBool::new(false));
        let addr = fake_cluster(drop_after_next.clone(), Arc::new(AtomicBool::new(false))).await;
        let pool = pool_for(&addr);
        pool.fetch(TOPIC, 0, 0, 1 << 20, 0).await.unwrap();
        let opened = pool.connections_opened();

        drop_after_next.store(true, Ordering::SeqCst);
        pool.fetch(TOPIC, 0, 0, 1 << 20, 0).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        let after_close = pool.fetch(TOPIC, 0, 0, 1 << 20, 0).await;
        assert!(after_close.is_ok(), "{after_close:?}");
        assert_eq!(
            pool.connections_opened(),
            opened + 1,
            "exactly one reconnect"
        );
    }

    #[tokio::test]
    async fn a_broker_that_stops_answering_is_replaced_within_one_retry() {
        let stalled = Arc::new(AtomicBool::new(false));
        let addr = fake_cluster(Arc::new(AtomicBool::new(false)), stalled.clone()).await;
        let pool = pool_for(&addr).call_timeout(Duration::from_millis(200));
        pool.fetch(TOPIC, 0, 0, 1 << 20, 0).await.unwrap();
        let opened = pool.connections_opened();

        stalled.store(true, Ordering::SeqCst);
        let err = pool.fetch(TOPIC, 0, 0, 1 << 20, 0).await.unwrap_err();
        assert!(matches!(err, ReadError::Timeout(_)), "{err:?}");
        assert_eq!(
            pool.connections_opened(),
            opened + 1,
            "one reconnect, then the error surfaces"
        );

        stalled.store(false, Ordering::SeqCst);
        pool.fetch(TOPIC, 0, 0, 1 << 20, 0).await.unwrap();
        assert_eq!(
            pool.connections_opened(),
            opened + 2,
            "the poisoned connection is not reused"
        );
    }

    #[test]
    fn a_bootstrap_list_is_split_and_trimmed() {
        assert_eq!(
            bootstrap_addresses(" a:1, b:2 ,,c:3"),
            vec!["a:1".to_string(), "b:2".to_string(), "c:3".to_string()]
        );
    }
}
