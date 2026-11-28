use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use serde_json::json;

#[derive(Debug)]
pub struct ApiError {
    pub status: StatusCode,
    pub code: &'static str,
    pub message: String,
    pub cluster: Option<String>,
    pub retriable: bool,
}

impl ApiError {
    pub fn cluster_not_found(name: &str) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            code: "cluster_not_found",
            message: format!("no cluster named '{name}' is configured"),
            cluster: Some(name.into()),
            retriable: false,
        }
    }
    pub fn topic_not_found(cluster: &str, topic: &str) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            code: "topic_not_found",
            message: format!("topic '{topic}' does not exist"),
            cluster: Some(cluster.into()),
            retriable: false,
        }
    }
    pub fn group_not_found(cluster: &str, group: &str) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            code: "group_not_found",
            message: format!("consumer group '{group}' does not exist"),
            cluster: Some(cluster.into()),
            retriable: false,
        }
    }
    /// A request under `/api/*` that matches no route — a backend routing
    /// bug or a frontend API typo, never a page to render. This gets the
    /// same structured envelope as any other API error, not the SPA
    /// fallback, so it never reaches the frontend as an HTML body
    /// masquerading as a 200 JSON response.
    pub fn not_found_route(path: &str) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            code: "not_found",
            message: format!("no such endpoint '{path}'"),
            cluster: None,
            retriable: false,
        }
    }
    pub fn no_schema_registry(cluster: &str) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code: "no_schema_registry",
            message: format!("no schema registry configured for cluster '{cluster}'"),
            cluster: Some(cluster.into()),
            retriable: false,
        }
    }
    pub fn subject_not_found(cluster: &str, subject: &str) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            code: "subject_not_found",
            message: format!("subject '{subject}' does not exist"),
            cluster: Some(cluster.into()),
            retriable: false,
        }
    }
    pub fn schema_id_not_found(cluster: &str, id: i32) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            code: "schema_id_not_found",
            message: format!("no subject registered schema id {id}"),
            cluster: Some(cluster.into()),
            retriable: false,
        }
    }
    pub fn schema_registry(cluster: &str, message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_GATEWAY,
            code: "schema_registry_error",
            message: message.into(),
            cluster: Some(cluster.into()),
            retriable: true,
        }
    }
    pub fn bad_request(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code: "bad_request",
            message: message.into(),
            cluster: None,
            retriable: false,
        }
    }
    pub fn kafka_timeout(cluster: &str, what: &str) -> Self {
        Self {
            status: StatusCode::GATEWAY_TIMEOUT,
            code: "kafka_timeout",
            message: format!("{what} timed out"),
            cluster: Some(cluster.into()),
            retriable: true,
        }
    }
    /// A scan stalled under OUR OWN read deadline (see the timeline
    /// engine's `no_progress_message`) — deliberately not `kafka`/
    /// `kafka_timeout`, whose codes the frontend headlines as "Kafka
    /// unreachable": that headline would blame the broker for a limit this
    /// service imposes, directly above a message saying so.
    pub fn fetch_deadline(cluster: &str, message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::GATEWAY_TIMEOUT,
            code: "fetch_deadline",
            message: message.into(),
            cluster: Some(cluster.into()),
            retriable: true,
        }
    }
    /// The broker answered and said no (an ACL refusal, a vanished topic) —
    /// not a timeout, not unreachability: retrying cannot help, so
    /// `retriable` is false and the message names the refusal outright.
    pub fn broker_refused(cluster: &str, message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            code: "broker_refused",
            message: message.into(),
            cluster: Some(cluster.into()),
            retriable: false,
        }
    }
    /// The cluster never opted into this action (`actions.<key>: true` in
    /// its config), so Arne will not do it — whatever the key could do.
    pub fn action_disabled(cluster: &str, action: &str, key: &str) -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            code: "edits_disabled",
            message: format!(
                "cluster '{cluster}' does not allow {action}: it has not opted in (actions.{key}: true)"
            ),
            cluster: Some(cluster.into()),
            retriable: false,
        }
    }
    /// A group with live members cannot have its offsets moved from outside:
    /// the coordinator would refuse, and the members would overwrite it anyway.
    pub fn group_active(cluster: &str, group: &str, members: usize) -> Self {
        Self {
            status: StatusCode::CONFLICT,
            code: "group_active",
            message: format!(
                "group '{group}' has {members} live member(s); stop them before resetting its offsets"
            ),
            cluster: Some(cluster.into()),
            retriable: false,
        }
    }
    /// The topic's subject holds a schema, so the right payload is a
    /// registry-framed, schema-encoded one — which Arne cannot produce yet. A
    /// plain string there would be a corrupt record for every consumer.
    pub fn schema_topic(cluster: &str, topic: &str, kind: &str) -> Self {
        Self {
            status: StatusCode::CONFLICT,
            code: "schema_topic",
            message: format!(
                "topic '{topic}' has a registered {kind} schema; publishing to schema-encoded topics is not available yet"
            ),
            cluster: Some(cluster.into()),
            retriable: false,
        }
    }
    pub fn kafka(cluster: &str, message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_GATEWAY,
            code: "kafka_error",
            message: message.into(),
            cluster: Some(cluster.into()),
            retriable: true,
        }
    }
    pub fn internal(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "internal",
            message: message.into(),
            cluster: None,
            retriable: false,
        }
    }
    /// A `spawn_blocking`/`JoinHandle` failed to join (the blocking task
    /// panicked or was cancelled) — never a Kafka-side failure, so this is
    /// always `internal`, not `kafka`. Product voice: never say "task join"
    /// or `JoinError` on the wire, and never interpolate `e` directly —
    /// its `Display` is `"task {id} panicked with message {payload:?}"` /
    /// `"task {id} was cancelled"`, which would put an arbitrary panic
    /// payload straight onto the wire. The full diagnostic goes to the log;
    /// the client gets a fixed, generic sentence.
    pub fn task_join(e: tokio::task::JoinError) -> Self {
        tracing::error!(error = %e, "background task failed to join");
        Self::internal("something went wrong completing the request".to_string())
    }
}

pub fn from_kafka(cluster: &str, what: &str, err: &KafkaError) -> ApiError {
    match err.rdkafka_error_code() {
        Some(RDKafkaErrorCode::OperationTimedOut) | Some(RDKafkaErrorCode::RequestTimedOut) => {
            ApiError::kafka_timeout(cluster, what)
        }
        _ => ApiError::kafka(cluster, format!("{what}: {err}")),
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = json!({
            "code": self.code, "message": self.message,
            "cluster": self.cluster, "retriable": self.retriable,
        });
        (self.status, Json(body)).into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::response::IntoResponse;
    use http_body_util::BodyExt;

    #[tokio::test]
    async fn error_serializes_to_structured_json() {
        let res = ApiError::cluster_not_found("prod").into_response();
        assert_eq!(res.status(), axum::http::StatusCode::NOT_FOUND);
        let body = res.into_body().collect().await.unwrap().to_bytes();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["code"], "cluster_not_found");
        assert_eq!(v["cluster"], "prod");
        assert_eq!(v["retriable"], false);
        assert!(v["message"].as_str().unwrap().contains("prod"));
    }

    #[tokio::test]
    async fn timeout_is_504_and_retriable() {
        let res = ApiError::kafka_timeout("prod", "fetch metadata").into_response();
        assert_eq!(res.status(), axum::http::StatusCode::GATEWAY_TIMEOUT);
        let body = res.into_body().collect().await.unwrap().to_bytes();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["retriable"], true);
    }

    /// The doc comment on `task_join` claims the raw `JoinError` never
    /// reaches the wire. `JoinError`'s own `Display` (tokio) interpolates
    /// the panic payload verbatim — so a real panic message must never
    /// survive into `ApiError.message`, only a fixed, generic sentence.
    #[tokio::test]
    async fn task_join_never_leaks_the_panic_payload_onto_the_wire() {
        let handle =
            tokio::spawn(async { panic!("some very specific internal detail nobody should see") });
        let join_err = handle.await.unwrap_err();
        let err = ApiError::task_join(join_err);
        assert_eq!(err.message, "something went wrong completing the request");
        assert!(!err.message.contains("specific internal detail"));
        assert!(!err.message.to_lowercase().contains("panicked"));
        assert!(!err.message.to_lowercase().contains("task"));
    }
}
