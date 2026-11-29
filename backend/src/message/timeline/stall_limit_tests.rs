use super::*;

fn limit_of(
    largest_chunk_allowed: u64,
    clean_chunks: u32,
    clean_chunks_to_wait: u32,
    trying_larger_than: Option<u64>,
) -> StallLimit {
    StallLimit {
        largest_chunk_allowed,
        clean_chunks,
        clean_chunks_to_wait,
        trying_larger_than,
    }
}

fn stalled_at(chunk_records_that_stalled: u64, chunk_records_from_now_on: u64) -> Stall {
    Stall {
        chunk_records_that_stalled,
        chunk_records_from_now_on,
    }
}

#[test]
fn a_scan_that_never_stalled_stays_unlimited_after_a_clean_chunk() {
    assert_eq!(
        StallLimit::none().after_a_clean_chunk(2_000),
        StallLimit::none()
    );
}

#[test]
fn the_first_stall_limits_the_scan_to_the_halved_chunk_and_waits_four_clean_chunks() {
    assert_eq!(
        StallLimit::none().after_a_stall(stalled_at(8_000, 4_000)),
        limit_of(4_000, 0, 4, None)
    );
}

#[test]
fn a_clean_chunk_short_of_the_wait_is_counted_and_leaves_the_limit() {
    assert_eq!(
        limit_of(4_000, 2, 4, None).after_a_clean_chunk(4_000),
        limit_of(4_000, 3, 4, None)
    );
}

#[test]
fn the_clean_chunk_that_completes_the_wait_doubles_the_limit_and_starts_trying_the_larger_chunk() {
    assert_eq!(
        limit_of(4_000, 3, 4, None).after_a_clean_chunk(4_000),
        limit_of(8_000, 0, 4, Some(4_000))
    );
}

#[test]
fn a_clean_chunk_still_at_the_old_size_says_nothing_about_the_larger_one() {
    let trying_8000 = limit_of(8_000, 0, 8, Some(4_000));

    assert_eq!(trying_8000.after_a_clean_chunk(4_000), trying_8000);
}

#[test]
fn a_larger_chunk_that_held_brings_the_wait_back_to_four() {
    let trying_8000_after_failed_tries = limit_of(8_000, 0, 16, Some(4_000));

    assert_eq!(
        trying_8000_after_failed_tries.after_a_clean_chunk(8_000),
        limit_of(8_000, 1, 4, None)
    );
}

#[test]
fn a_stall_while_trying_the_larger_chunk_doubles_the_wait() {
    assert_eq!(
        limit_of(8_000, 0, 4, Some(4_000)).after_a_stall(stalled_at(8_000, 4_000)),
        limit_of(4_000, 0, 8, None)
    );
}

#[test]
fn a_stall_at_the_old_size_while_a_raise_is_pending_leaves_the_wait_alone() {
    let raised_to_8000_but_still_running_4000 = limit_of(8_000, 0, 4, Some(4_000));

    assert_eq!(
        raised_to_8000_but_still_running_4000.after_a_stall(stalled_at(4_000, 2_000)),
        limit_of(2_000, 0, 4, None)
    );
}

#[test]
fn a_stall_on_the_way_down_leaves_the_wait_alone() {
    let stalled_at_16000_and_not_trying_anything_larger = limit_of(8_000, 0, 4, None);

    assert_eq!(
        stalled_at_16000_and_not_trying_anything_larger.after_a_stall(stalled_at(8_000, 4_000)),
        limit_of(4_000, 0, 4, None)
    );
}

#[test]
fn a_raise_that_reaches_the_record_ceiling_is_still_a_try() {
    let half_the_ceiling = MAX_CHUNK_RECORDS / 2;

    assert_eq!(
        limit_of(half_the_ceiling, 3, 4, None).after_a_clean_chunk(half_the_ceiling),
        limit_of(MAX_CHUNK_RECORDS, 0, 4, Some(half_the_ceiling))
    );
}

#[test]
fn a_failed_try_of_the_largest_chunk_doubles_the_wait() {
    let half_the_ceiling = MAX_CHUNK_RECORDS / 2;
    let trying_the_largest_chunk = limit_of(MAX_CHUNK_RECORDS, 0, 4, Some(half_the_ceiling));

    assert_eq!(
        trying_the_largest_chunk.after_a_stall(stalled_at(MAX_CHUNK_RECORDS, half_the_ceiling)),
        limit_of(half_the_ceiling, 0, 8, None)
    );
}

#[test]
fn the_largest_chunk_that_held_leaves_the_scan_unlimited_again() {
    let trying_the_largest_chunk = limit_of(MAX_CHUNK_RECORDS, 0, 8, Some(MAX_CHUNK_RECORDS / 2));

    assert_eq!(
        trying_the_largest_chunk.after_a_clean_chunk(MAX_CHUNK_RECORDS),
        StallLimit::none()
    );
}
