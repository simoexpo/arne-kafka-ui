//! Publishing messages on a cluster that opted into it. The producer lives for ONE
//! request: librdkafka producers refresh metadata on their own timer, and a
//! resident one would make an idle cluster cost calls. A cluster nobody
//! publishes on costs nothing.

use super::ClusterHandle;
use crate::error::ApiError;
use crate::message::schema_registry::SubjectError;
use crate::util::now_ms;
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;

const PRODUCE_TIMEOUT: Duration = Duration::from_secs(10);

/// What the registry holds for the topic's own subjects (`<topic>-key`,
/// `<topic>-value` — the default naming strategy, the only one a topic name
/// alone can point at). `None`: no subject, or no registry configured.
#[derive(Debug, Serialize, Clone, PartialEq)]
pub struct TopicSchemas {
    pub key: Option<String>,
    pub value: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct PublishCheck {
    pub editable: bool,
    pub schema: TopicSchemas,
    /// Why publishing cannot happen here; `None` when it can.
    pub blocked: Option<String>,
    pub as_of: i64,
}

#[derive(Debug, Deserialize)]
pub struct NewMessage {
    pub key: Option<String>,
    /// `None` publishes a tombstone.
    pub value: Option<String>,
    #[serde(default)]
    pub headers: Vec<NewHeader>,
    /// `None` leaves the choice to the request's partitioner.
    #[serde(default)]
    pub partition: Option<i32>,
}

#[derive(Debug, Deserialize)]
pub struct NewHeader {
    pub key: String,
    pub value: String,
}

/// Which client's placement a keyed message without a partition gets. The Java
/// client and librdkafka hash the same key to different partitions.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Partitioner {
    Java,
    Librdkafka,
}

pub fn partitioner_named(name: Option<&serde_json::Value>) -> Result<Partitioner, ApiError> {
    let unknown = |shown: String| {
        ApiError::bad_request(format!(
            "unknown partitioner {shown}: expected 'java' or 'librdkafka'"
        ))
    };
    match name {
        None => Ok(Partitioner::Java),
        Some(serde_json::Value::String(name)) => match name.as_str() {
            "java" => Ok(Partitioner::Java),
            "librdkafka" => Ok(Partitioner::Librdkafka),
            other => Err(unknown(format!("'{other}'"))),
        },
        Some(not_a_name) => Err(unknown(not_a_name.to_string())),
    }
}

fn librdkafka_partitioner_name(partitioner: Partitioner) -> &'static str {
    match partitioner {
        Partitioner::Java => "murmur2_random",
        Partitioner::Librdkafka => "consistent_random",
    }
}

/// Where one message landed, or why it did not — reported per message, so a
/// batch that half succeeded says exactly which half.
#[derive(Debug, Serialize)]
pub struct Published {
    pub partition: Option<i32>,
    pub offset: Option<i64>,
    pub error: Option<String>,
}

pub async fn topic_schemas(handle: &ClusterHandle, topic: &str) -> Result<TopicSchemas, ApiError> {
    let Some(sr) = handle.schema_registry.as_ref() else {
        return Ok(TopicSchemas {
            key: None,
            value: None,
        });
    };
    let lookup = |subject: String| async move {
        match sr.subject_detail(&subject, None).await {
            Ok(detail) => Ok(Some(detail.schema_type)),
            Err(SubjectError::NotFound) => Ok(None),
            Err(SubjectError::Registry(message)) => {
                Err(ApiError::schema_registry(&handle.name, message))
            }
        }
    };
    let (key, value) = tokio::try_join!(
        lookup(format!("{topic}-key")),
        lookup(format!("{topic}-value"))
    )?;
    Ok(TopicSchemas { key, value })
}

/// Why publishing on this topic cannot happen, or `None` when it can. The
/// registry is only asked on a cluster that allows publishing: any other is
/// blocked before any lookup.
async fn blocker(handle: &ClusterHandle, topic: &str, schema: &TopicSchemas) -> Option<ApiError> {
    if !handle.config.actions.publish {
        return Some(ApiError::action_disabled(
            &handle.name,
            "publishing",
            "publish",
        ));
    }
    schema
        .value
        .as_deref()
        .or(schema.key.as_deref())
        .map(|kind| ApiError::schema_topic(&handle.name, topic, kind))
}

pub async fn publish_check(
    handle: Arc<ClusterHandle>,
    topic: String,
) -> Result<PublishCheck, ApiError> {
    super::admin::topic_detail(handle.clone(), topic.clone()).await?;
    let schema = if handle.config.actions.publish {
        topic_schemas(&handle, &topic).await?
    } else {
        TopicSchemas {
            key: None,
            value: None,
        }
    };
    let blocked = blocker(&handle, &topic, &schema).await.map(|e| e.message);
    Ok(PublishCheck {
        editable: handle.config.actions.publish,
        schema,
        blocked,
        as_of: now_ms(),
    })
}

pub async fn publish(
    handle: Arc<ClusterHandle>,
    topic: String,
    messages: Vec<NewMessage>,
    partitioner: Partitioner,
) -> Result<Vec<Published>, ApiError> {
    if messages.is_empty() {
        return Err(ApiError::bad_request(
            "nothing to publish: no messages given",
        ));
    }
    if !handle.config.actions.publish {
        return Err(ApiError::action_disabled(
            &handle.name,
            "publishing",
            "publish",
        ));
    }
    super::admin::topic_detail(handle.clone(), topic.clone()).await?;
    let schema = topic_schemas(&handle, &topic).await?;
    if let Some(blocked) = blocker(&handle, &topic, &schema).await {
        return Err(blocked);
    }
    let mut config = super::build_client_config(&handle.config);
    config.set(
        "message.timeout.ms",
        PRODUCE_TIMEOUT.as_millis().to_string(),
    );
    config.set("partitioner", librdkafka_partitioner_name(partitioner));
    let producer: FutureProducer = config
        .create()
        .map_err(|e| crate::error::from_kafka(&handle.name, "create producer", &e))?;
    let mut sent = Vec::with_capacity(messages.len());
    for m in &messages {
        let mut record = FutureRecord::to(&topic);
        if let Some(key) = &m.key {
            record = record.key(key);
        }
        if let Some(value) = &m.value {
            record = record.payload(value);
        }
        if let Some(partition) = m.partition {
            record = record.partition(partition);
        }
        if !m.headers.is_empty() {
            let mut headers = OwnedHeaders::new();
            for h in &m.headers {
                headers = headers.insert(Header {
                    key: &h.key,
                    value: Some(&h.value),
                });
            }
            record = record.headers(headers);
        }
        sent.push(producer.send(record, PRODUCE_TIMEOUT));
    }
    let mut published = Vec::with_capacity(messages.len());
    for delivery in sent {
        published.push(match delivery.await {
            Ok(delivery) => Published {
                partition: Some(delivery.partition),
                offset: Some(delivery.offset),
                error: None,
            },
            Err((e, _)) => Published {
                partition: None,
                offset: None,
                error: Some(crate::error::from_kafka(&handle.name, "publish", &e).message),
            },
        });
    }
    tracing::info!(
        cluster = %handle.name,
        topic = %topic,
        messages = messages.len(),
        failed = published.iter().filter(|p| p.error.is_some()).count(),
        "published messages"
    );
    Ok(published)
}
