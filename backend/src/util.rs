pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock before 1970")
        .as_millis() as i64
}

pub fn map_several_at_a_time<T: Sync, R: Send>(
    at_a_time: usize,
    items: &[T],
    map: impl Fn(&T) -> R + Sync,
) -> Vec<R> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let next = AtomicUsize::new(0);
    let mapped_by_one_worker = || {
        let mut mapped = Vec::new();
        loop {
            let index = next.fetch_add(1, Ordering::Relaxed);
            let Some(item) = items.get(index) else {
                return mapped;
            };
            mapped.push((index, map(item)));
        }
    };
    let mut mapped: Vec<(usize, R)> = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..at_a_time.min(items.len()))
            .map(|_| scope.spawn(mapped_by_one_worker))
            .collect();
        workers
            .into_iter()
            .flat_map(|worker| match worker.join() {
                Ok(mapped) => mapped,
                Err(panic) => std::panic::resume_unwind(panic),
            })
            .collect()
    });
    mapped.sort_by_key(|(index, _)| *index);
    mapped.into_iter().map(|(_, result)| result).collect()
}

#[cfg(test)]
#[path = "util_tests.rs"]
mod tests;
