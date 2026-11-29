use super::pool::{PartitionReader, ReadPool};
use crate::message::fetch::RawRecord;
use futures_util::future::BoxFuture;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

pub const TAIL_MAX_WAIT_MS: i32 = 1_000;
pub const TAIL_MAX_BYTES: i32 = 4 * 1024 * 1024;
const ERROR_BACKOFF: Duration = Duration::from_millis(200);

pub async fn drive_tail_poll<S, F>(
    state: &mut S,
    mut poll: F,
    cancel: &AtomicBool,
    out: &mpsc::Sender<RawRecord>,
    stall_timeout: Duration,
) -> Result<(), String>
where
    F: for<'s> FnMut(&'s mut S) -> BoxFuture<'s, PollOutcome>,
{
    let mut error_streak_since: Option<Instant> = None;
    while !cancel.load(Ordering::SeqCst) {
        match poll(state).await {
            PollOutcome::Message(record) => {
                error_streak_since = None;
                if out.send(record).await.is_err() {
                    return Ok(());
                }
            }
            PollOutcome::Error(e) => {
                let since = *error_streak_since.get_or_insert_with(Instant::now);
                if since.elapsed() >= stall_timeout {
                    return Err(format!("tail stalled: {e}"));
                }
                tokio::time::sleep(ERROR_BACKOFF.min(stall_timeout / 4)).await;
            }
            PollOutcome::Empty => {
                error_streak_since = None;
            }
        }
    }
    Ok(())
}

struct PartitionTail {
    pool: Arc<ReadPool>,
    topic: String,
    partition: i32,
    next: i64,
    queued: VecDeque<RawRecord>,
}

fn poll_partition(t: &mut PartitionTail) -> BoxFuture<'_, PollOutcome> {
    Box::pin(async move {
        if let Some(r) = t.queued.pop_front() {
            return PollOutcome::Message(r);
        }
        match t
            .pool
            .fetch(
                &t.topic,
                t.partition,
                t.next,
                TAIL_MAX_BYTES,
                TAIL_MAX_WAIT_MS,
            )
            .await
        {
            Ok(fetched) => {
                for r in fetched.records {
                    t.next = r.offset + 1;
                    t.queued.push_back(r);
                }
                match t.queued.pop_front() {
                    Some(r) => PollOutcome::Message(r),
                    None => PollOutcome::Empty,
                }
            }
            Err(e) => PollOutcome::Error(e.to_string()),
        }
    })
}

pub async fn run(
    pool: Arc<ReadPool>,
    topic: String,
    watermarks: Vec<(i32, i64, i64)>,
    cancel: Arc<AtomicBool>,
    out: mpsc::Sender<RawRecord>,
    stall_timeout: Duration,
) -> Result<(), String> {
    let mut tasks = tokio::task::JoinSet::new();
    for (partition, _, high) in watermarks {
        let mut tail = PartitionTail {
            pool: pool.clone(),
            topic: topic.clone(),
            partition,
            next: high,
            queued: VecDeque::new(),
        };
        let cancel = cancel.clone();
        let out = out.clone();
        tasks.spawn(async move {
            drive_tail_poll(&mut tail, poll_partition, &cancel, &out, stall_timeout).await
        });
    }
    drop(out);
    let mut outcome = Ok(());
    while let Some(joined) = tasks.join_next().await {
        let failed = match joined {
            Ok(Ok(())) => None,
            Ok(Err(e)) => Some(e),
            Err(e) => Some(format!("live read task failed: {e}")),
        };
        if let Some(e) = failed {
            cancel.store(true, Ordering::SeqCst);
            if outcome.is_ok() {
                outcome = Err(e);
            }
        }
    }
    outcome
}

pub enum PollOutcome {
    Message(RawRecord),
    Error(String),
    Empty,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn dummy_record(offset: i64) -> RawRecord {
        RawRecord {
            partition: 0,
            offset,
            timestamp_ms: Some(0),
            key: None,
            value: Some(b"x".to_vec()),
            headers: vec![],
        }
    }

    fn scripted(script: Vec<PollOutcome>) -> std::collections::VecDeque<PollOutcome> {
        script.into_iter().collect()
    }

    fn next_or_error(
        s: &mut std::collections::VecDeque<PollOutcome>,
    ) -> BoxFuture<'_, PollOutcome> {
        Box::pin(async move {
            s.pop_front()
                .unwrap_or(PollOutcome::Error("transient".into()))
        })
    }

    #[tokio::test]
    async fn stalls_after_persistent_poll_errors() {
        let cancel = AtomicBool::new(false);
        let (tx, _rx) = mpsc::channel(8);
        let stall_timeout = Duration::from_millis(30);
        let start = Instant::now();
        let mut state = ();
        let result = drive_tail_poll(
            &mut state,
            |_: &mut ()| Box::pin(async { PollOutcome::Error("broker transport failure".into()) }),
            &cancel,
            &tx,
            stall_timeout,
        )
        .await;
        let err =
            result.expect_err("persistent poll errors must eventually surface as a terminal error");
        assert!(err.contains("stalled"), "got: {err}");
        assert!(err.contains("broker transport failure"), "got: {err}");
        assert!(start.elapsed() < Duration::from_secs(5));
    }

    #[tokio::test]
    async fn quiet_topic_never_stalls() {
        let cancel = Arc::new(AtomicBool::new(false));
        let (tx, _rx) = mpsc::channel(8);
        let stall_timeout = Duration::from_millis(20);
        let cancel_for_poll = cancel.clone();
        let mut calls = 0u32;
        let result = drive_tail_poll(
            &mut calls,
            move |calls: &mut u32| {
                let cancel_for_poll = cancel_for_poll.clone();
                Box::pin(async move {
                    *calls += 1;
                    if *calls > 5 {
                        cancel_for_poll.store(true, Ordering::SeqCst);
                    } else {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    PollOutcome::Empty
                })
            },
            &cancel,
            &tx,
            stall_timeout,
        )
        .await;
        assert!(
            result.is_ok(),
            "a quiet topic must never be reported as stalled: {result:?}"
        );
    }

    #[tokio::test]
    async fn message_resets_the_error_streak() {
        let cancel = AtomicBool::new(false);
        let (tx, rx) = mpsc::channel(8);
        let stall_timeout = Duration::from_millis(40);
        let start = Instant::now();
        let mut script = scripted(vec![
            PollOutcome::Error("transient".into()),
            PollOutcome::Error("transient".into()),
            PollOutcome::Message(dummy_record(0)),
        ]);
        let result = drive_tail_poll(&mut script, next_or_error, &cancel, &tx, stall_timeout).await;
        assert!(
            result.is_err(),
            "sustained errors after the reset must still eventually stall"
        );
        assert!(
            start.elapsed() >= stall_timeout,
            "elapsed: {:?}",
            start.elapsed()
        );
        drop(rx);
    }

    #[tokio::test]
    async fn quiet_poll_resets_the_error_streak() {
        let cancel = AtomicBool::new(false);
        let (tx, rx) = mpsc::channel(8);
        let stall_timeout = Duration::from_millis(40);
        let start = Instant::now();
        let mut calls = 0u32;
        let result = drive_tail_poll(
            &mut calls,
            |calls: &mut u32| {
                Box::pin(async move {
                    *calls += 1;
                    match *calls {
                        1 => PollOutcome::Error("transient".into()),
                        2 => {
                            tokio::time::sleep(stall_timeout * 2).await;
                            PollOutcome::Empty
                        }
                        _ => PollOutcome::Error("transient".into()),
                    }
                })
            },
            &cancel,
            &tx,
            stall_timeout,
        )
        .await;
        assert!(
            result.is_err(),
            "sustained errors after the quiet gap must still eventually stall"
        );
        assert!(
            start.elapsed() >= stall_timeout * 3,
            "elapsed: {:?} (expected the quiet sleep {:?} plus a fresh stall_timeout {:?})",
            start.elapsed(),
            stall_timeout * 2,
            stall_timeout
        );
        drop(rx);
    }

    #[tokio::test]
    async fn a_closed_receiver_ends_the_loop_cleanly() {
        let cancel = AtomicBool::new(false);
        let (tx, rx) = mpsc::channel(8);
        drop(rx);
        let mut script = scripted(vec![PollOutcome::Message(dummy_record(0))]);
        let result = drive_tail_poll(
            &mut script,
            next_or_error,
            &cancel,
            &tx,
            Duration::from_secs(5),
        )
        .await;
        assert!(result.is_ok());
    }
}
