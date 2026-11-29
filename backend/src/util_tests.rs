use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

#[test]
fn mapping_several_at_a_time_keeps_the_order_of_the_items() {
    let doubled = map_several_at_a_time(3, &[1, 2, 3, 4, 5, 6, 7], |n| {
        std::thread::sleep(Duration::from_millis(8 - *n as u64));
        n * 2
    });

    assert_eq!(doubled, vec![2, 4, 6, 8, 10, 12, 14]);
}

#[test]
fn mapping_several_at_a_time_runs_as_many_as_allowed_and_never_more() {
    let in_flight = AtomicUsize::new(0);
    let most_in_flight = AtomicUsize::new(0);

    map_several_at_a_time(3, &[(); 9], |_| {
        let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        most_in_flight.fetch_max(now, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(20));
        in_flight.fetch_sub(1, Ordering::SeqCst);
    });

    assert_eq!(most_in_flight.load(Ordering::SeqCst), 3);
}

#[test]
fn mapping_fewer_items_than_allowed_at_a_time_maps_them_all() {
    assert_eq!(map_several_at_a_time(8, &[1, 2], |n| n + 1), vec![2, 3]);
}

#[test]
fn mapping_no_items_gives_none() {
    assert_eq!(
        map_several_at_a_time(8, &[] as &[i32], |n| n + 1),
        Vec::<i32>::new()
    );
}
