use super::{MessageOut, fetch};
use crate::cluster::ClusterHandle;
use crate::error::ApiError;
use serde::Serialize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::mpsc;

/// If the poll loop sees nothing but errors for this long (dead broker,
/// deleted topic, ...) it gives up instead of spinning forever. A *quiet*
/// topic (no errors, no messages) never counts toward this: an idle tail is
/// normal and must not be mistaken for a stalled one.
const STALL_TIMEOUT: Duration = Duration::from_secs(10);

/// A tail's SSE stream carries an explicit event enum rather than only ever
/// emitting `MessageOut`s, so a consumer create/assign failure or a stalled
/// poll loop (see `drive_tail_poll`) reaches the client as a real event
/// instead of the channel just closing with nothing to show.
#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum TailEvent {
    Message(Box<MessageOut>),
    Error {
        code: String,
        message: String,
        cluster: String,
        retriable: bool,
    },
}

impl TailEvent {
    pub fn name(&self) -> &'static str {
        match self {
            TailEvent::Message(_) => "message",
            // Deliberately NOT "error" — see `TimelineEvent::name`'s own
            // comment (`message/timeline/event.rs`): that literal name
            // collides with `EventSource`'s reserved connection-error event
            // in a real browser, so both this and the timeline event use
            // "app_error" instead.
            TailEvent::Error { .. } => "app_error",
        }
    }
}

/// Shapes a terminal error event to match the `ApiError` JSON envelope used
/// everywhere else in the API — mirrors `impl From<ApiError> for
/// TimelineEvent` (`message/timeline/event.rs`).
impl From<&ApiError> for TailEvent {
    fn from(err: &ApiError) -> Self {
        TailEvent::Error {
            code: err.code.to_string(),
            message: err.message.clone(),
            cluster: err.cluster.clone().unwrap_or_default(),
            retriable: err.retriable,
        }
    }
}

fn tail_join_error(join_err: tokio::task::JoinError) -> ApiError {
    tracing::error!(error = %join_err, "tail poll task failed to join");
    ApiError::internal("the live stream stopped unexpectedly".to_string())
}

pub async fn run(
    handle: Arc<ClusterHandle>,
    topic: String,
) -> Result<(mpsc::Receiver<TailEvent>, Arc<AtomicBool>), ApiError> {
    // 404 before streaming starts if the topic doesn't exist
    let wm = {
        let handle = handle.clone();
        let topic = topic.clone();
        tokio::task::spawn_blocking(move || fetch::watermarks_blocking(&handle, &topic))
            .await
            .map_err(ApiError::task_join)??
    };

    let (tx, rx) = mpsc::channel::<TailEvent>(256);
    let cancelled = Arc::new(AtomicBool::new(false));
    let cancel = cancelled.clone();
    let sr = handle.schema_registry.clone();
    let cluster_name = handle.name.clone();

    tokio::spawn(async move {
        let (raw_tx, mut raw_rx) = mpsc::channel::<fetch::RawRecord>(256);
        let poll_cancel = cancelled.clone();
        let poll_topic = topic.clone();
        let poll_wm = wm.clone();
        let scan = tokio::spawn(crate::kafka::tail::run(
            handle.read_pool.clone(),
            poll_topic,
            poll_wm,
            poll_cancel,
            raw_tx,
            STALL_TIMEOUT,
        ));

        while let Some(record) = raw_rx.recv().await {
            let msg = fetch::to_one_message_out(record, sr.as_deref()).await;
            if tx.send(TailEvent::Message(Box::new(msg))).await.is_err() {
                cancelled.store(true, Ordering::SeqCst);
                break;
            }
        }
        // Drop the receiver before joining the blocking task so a scanner
        // parked mid-`blocking_send` (e.g. the SSE client went away,
        // breaking the loop above before the raw channel drained) is woken
        // immediately instead of leaking forever.
        drop(raw_rx);

        match scan.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                let err = ApiError::kafka(&cluster_name, e);
                let _ = tx.send(TailEvent::from(&err)).await;
            }
            Err(join_err) => {
                let err = tail_join_error(join_err);
                let _ = tx.send(TailEvent::from(&err)).await;
            }
        }
    });

    Ok((rx, cancel))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tail_event_names_and_shapes_error_like_the_api_envelope() {
        let msg_event = TailEvent::Message(Box::new(MessageOut {
            partition: 0,
            offset: 0,
            timestamp_ms: None,
            key: None,
            value: None,
            headers: vec![],
        }));
        assert_eq!(msg_event.name(), "message");

        let api_err = ApiError::kafka("prod", "begin reading live messages: boom");
        let err_event = TailEvent::from(&api_err);
        assert_eq!(err_event.name(), "app_error");
        let json = serde_json::to_value(&err_event).unwrap();
        assert_eq!(json["code"], "kafka_error");
        assert_eq!(json["cluster"], "prod");
        assert_eq!(json["retriable"], true);
        assert!(json["message"].as_str().unwrap().contains("boom"));
    }

    /// The poll task's `JoinError` (including any panic payload) must never
    /// reach the wire — only a fixed, generic sentence; the diagnostic goes
    /// to the log instead.
    #[tokio::test]
    async fn tail_join_error_never_leaks_the_panic_payload() {
        let handle =
            tokio::spawn(async { panic!("some very specific internal detail nobody should see") });
        let join_err = handle.await.unwrap_err();
        let err = tail_join_error(join_err);
        assert_eq!(err.message, "the live stream stopped unexpectedly");
        assert!(!err.message.contains("specific internal detail"));
        assert!(!err.message.to_lowercase().contains("panicked"));
    }
}
