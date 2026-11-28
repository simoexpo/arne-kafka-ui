use crate::error::ApiError;
use kafka_protocol::ResponseError;

#[derive(Debug)]
pub enum ReadError {
    Transport(String),
    Timeout(String),
    Protocol(ResponseError),
    Decode(String),
    Auth(String),
    Unsupported(String),
}

pub fn refusal_message(err: &ResponseError) -> Option<&'static str> {
    match err {
        ResponseError::TopicAuthorizationFailed => {
            Some("Kafka refused to read this topic — authorization failed")
        }
        ResponseError::GroupAuthorizationFailed => {
            Some("Kafka refused this read — group authorization failed")
        }
        ResponseError::ClusterAuthorizationFailed => {
            Some("Kafka refused this read — cluster authorization failed")
        }
        ResponseError::UnknownTopicOrPartition => {
            Some("this topic no longer exists on the cluster")
        }
        _ => None,
    }
}

impl ReadError {
    pub fn into_api(self, cluster: &str, what: &str) -> ApiError {
        match self {
            ReadError::Protocol(e) => match refusal_message(&e) {
                Some(message) => ApiError::broker_refused(cluster, message),
                None => ApiError::kafka(cluster, format!("{what}: {e}")),
            },
            ReadError::Timeout(_) => ApiError::kafka_timeout(cluster, what),
            ReadError::Transport(m)
            | ReadError::Decode(m)
            | ReadError::Auth(m)
            | ReadError::Unsupported(m) => ApiError::kafka(cluster, format!("{what}: {m}")),
        }
    }

    pub fn is_fatal_for_fetch(&self) -> bool {
        matches!(self, ReadError::Protocol(e) if refusal_message(e).is_some())
    }
}

impl std::fmt::Display for ReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReadError::Transport(m)
            | ReadError::Timeout(m)
            | ReadError::Decode(m)
            | ReadError::Auth(m)
            | ReadError::Unsupported(m) => f.write_str(m),
            ReadError::Protocol(e) => write!(f, "{e}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refusals_keep_their_product_voice_messages() {
        assert_eq!(
            refusal_message(&ResponseError::TopicAuthorizationFailed),
            Some("Kafka refused to read this topic — authorization failed")
        );
        assert_eq!(
            refusal_message(&ResponseError::GroupAuthorizationFailed),
            Some("Kafka refused this read — group authorization failed")
        );
        assert_eq!(
            refusal_message(&ResponseError::ClusterAuthorizationFailed),
            Some("Kafka refused this read — cluster authorization failed")
        );
        assert_eq!(
            refusal_message(&ResponseError::UnknownTopicOrPartition),
            Some("this topic no longer exists on the cluster")
        );
        assert_eq!(refusal_message(&ResponseError::NotLeaderOrFollower), None);
    }

    #[test]
    fn protocol_refusals_become_broker_refused_and_the_rest_connection_speak() {
        let refused = ReadError::Protocol(ResponseError::TopicAuthorizationFailed)
            .into_api("prod", "read records");
        assert_eq!(refused.code, "broker_refused");
        assert_eq!(
            refused.message,
            "Kafka refused to read this topic — authorization failed"
        );

        let timeout = ReadError::Timeout("fetch".into()).into_api("prod", "read records");
        assert_eq!(timeout.code, "kafka_timeout");
        assert!(timeout.retriable);

        let transport =
            ReadError::Transport("connection reset".into()).into_api("prod", "read records");
        assert_eq!(transport.code, "kafka_error");
        assert!(transport.message.starts_with("read records: "));
        assert!(!transport.message.to_lowercase().contains("backend"));
    }
}
