/// Bounds a chunk's memory when records are too small for the byte ceiling
/// to bind.
pub(super) const MAX_CHUNK_RECORDS: u64 = 64_000;

/// Long enough that a link which cannot take the larger chunk spends most
/// of its fetches on chunks that work.
const CLEAN_CHUNKS_BEFORE_A_LARGER_ONE: u32 = 4;

pub struct Stall {
    pub chunk_records_that_stalled: u64,
    pub chunk_records_from_now_on: u64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct StallLimit {
    pub largest_chunk_allowed: u64,
    clean_chunks: u32,
    clean_chunks_to_wait: u32,
    trying_larger_than: Option<u64>,
}

impl StallLimit {
    pub fn none() -> Self {
        StallLimit {
            largest_chunk_allowed: MAX_CHUNK_RECORDS,
            clean_chunks: 0,
            clean_chunks_to_wait: CLEAN_CHUNKS_BEFORE_A_LARGER_ONE,
            trying_larger_than: None,
        }
    }

    pub fn after_a_stall(self, stall: Stall) -> Self {
        let clean_chunks_to_wait =
            if self.was_a_try_of_the_larger_chunk(stall.chunk_records_that_stalled) {
                self.clean_chunks_to_wait.saturating_mul(2)
            } else {
                self.clean_chunks_to_wait
            };
        StallLimit {
            largest_chunk_allowed: stall.chunk_records_from_now_on,
            clean_chunks: 0,
            clean_chunks_to_wait,
            trying_larger_than: None,
        }
    }

    pub fn after_a_clean_chunk(self, chunk_records_that_ran: u64) -> Self {
        if self.was_a_try_of_the_larger_chunk(chunk_records_that_ran) {
            return if self.limits_the_scan() {
                self.waiting_for_the_next_raise()
            } else {
                StallLimit::none()
            };
        }
        if self.trying_larger_than.is_some() || !self.limits_the_scan() {
            return self;
        }
        let counted = self.with_one_more_clean_chunk();
        if counted.has_waited_long_enough() {
            counted.with_the_limit_raised()
        } else {
            counted
        }
    }

    fn was_a_try_of_the_larger_chunk(&self, chunk_records_that_ran: u64) -> bool {
        self.trying_larger_than
            .is_some_and(|limit_before_the_raise| chunk_records_that_ran > limit_before_the_raise)
    }

    fn limits_the_scan(&self) -> bool {
        self.largest_chunk_allowed < MAX_CHUNK_RECORDS
    }

    fn waiting_for_the_next_raise(self) -> Self {
        StallLimit {
            clean_chunks: 1,
            clean_chunks_to_wait: CLEAN_CHUNKS_BEFORE_A_LARGER_ONE,
            trying_larger_than: None,
            ..self
        }
    }

    fn with_one_more_clean_chunk(self) -> Self {
        StallLimit {
            clean_chunks: self.clean_chunks + 1,
            ..self
        }
    }

    fn has_waited_long_enough(&self) -> bool {
        self.clean_chunks >= self.clean_chunks_to_wait
    }

    fn with_the_limit_raised(self) -> Self {
        StallLimit {
            largest_chunk_allowed: self
                .largest_chunk_allowed
                .saturating_mul(2)
                .min(MAX_CHUNK_RECORDS),
            clean_chunks: 0,
            trying_larger_than: Some(self.largest_chunk_allowed),
            ..self
        }
    }
}

#[cfg(test)]
#[path = "stall_limit_tests.rs"]
mod tests;
