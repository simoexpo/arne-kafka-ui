//! What a page fetched but did not show, kept for the page that will ask
//! for exactly that region next (prefetch ruling 2026-08-25, "stop
//! discarding what we already paid for"). A page fetches up to `limit`
//! records per partition but takes only `limit` across all of them; the
//! residue sits exactly where the next scroll page's windows begin, and
//! re-fetching it over a slow link was the dominant per-page cost.
//!
//! Only residue from a COMPLETE window is kept: completeness is what makes
//! "every offset in [start, end) is either in these records or a confirmed
//! hole" true, which is the exact contract `select_partition_streams`
//! demands of a served region. The store rides the pooled fetch session, so
//! it lives at most the pool's TTL and is dropped with it.

use std::collections::VecDeque;

use super::cursor::Direction;
use crate::message::fetch::RawRecord;
use crate::message::range::PartitionRange;

/// Upper bound on how many records one page may leave behind — a memory
/// guard, not a tuning knob: a filtered scan's residue can span a whole
/// chunk (thousands of records with payloads), and the pool would hold it
/// for the TTL even if nobody comes back.
pub const LEFTOVER_CAP: usize = 5_000;

pub struct LeftoverEntry {
    pub partition: i32,
    /// The half-open offset range these records fully account for.
    pub start: i64,
    pub end: i64,
    pub records: Vec<RawRecord>,
}

pub struct Leftovers {
    pub direction: Direction,
    pub entries: Vec<LeftoverEntry>,
}

/// One chunk's split between "already in memory" and "must ask Kafka":
/// `records` + `windows` describe the served regions (complete by
/// construction), `to_fetch` is what remains for the broker.
pub struct Served {
    pub records: Vec<RawRecord>,
    pub windows: Vec<PartitionRange>,
    pub to_fetch: Vec<PartitionRange>,
}

impl Served {
    pub fn nothing(windows: &[PartitionRange]) -> Self {
        Served {
            records: Vec::new(),
            windows: Vec::new(),
            to_fetch: windows.to_vec(),
        }
    }
}

impl Leftovers {
    /// Splits this chunk's planned `windows` into served-from-memory and
    /// still-to-fetch. A window is served only when the stored region sits
    /// exactly at the window's moving edge (the position the cursor
    /// advanced to) and inside the window — anything else (other direction,
    /// a jump to elsewhere, a budget-capped window smaller than the
    /// region) falls through to a normal fetch. Consumes the store: served
    /// or not, a region is offered once.
    pub fn serve(
        mut self,
        direction: Direction,
        windows: &[PartitionRange],
        fewest_records_served_beside_a_fetch: usize,
    ) -> Served {
        if direction != self.direction {
            return Served::nothing(windows);
        }
        // The region must sit at the window's MOVING edge — the position
        // the cursor advanced to — or it describes different ground and
        // is no use here. Beyond that edge the two may differ in depth,
        // and the intersection is what gets served: a region deeper than
        // the window serves the window whole (completeness of a range
        // implies completeness of any sub-range), a shallower one serves
        // as far as it reaches and the chunk simply covers less ground.
        let sits_at_the_moving_edge = |e: &LeftoverEntry, w: &PartitionRange| {
            e.partition == w.partition
                && match direction {
                    Direction::Back => e.end == w.end,
                    Direction::Forward => e.start == w.start,
                }
        };
        let a_fetch_is_needed_anyway = windows
            .iter()
            .any(|w| !self.entries.iter().any(|e| sits_at_the_moving_edge(e, w)));
        let fewest_records_served = if a_fetch_is_needed_anyway {
            fewest_records_served_beside_a_fetch
        } else {
            0
        };
        let mut served = Served::nothing(&[]);
        for w in windows {
            let fit = self.entries.iter().position(|e| {
                sits_at_the_moving_edge(e, w) && e.records.len() >= fewest_records_served
            });
            match fit {
                Some(i) => {
                    let e = self.entries.swap_remove(i);
                    let (start, end) = match direction {
                        Direction::Back => (e.start.max(w.start), w.end),
                        Direction::Forward => (w.start, e.end.min(w.end)),
                    };
                    served.windows.push(PartitionRange {
                        partition: e.partition,
                        start,
                        end,
                    });
                    served.records.extend(
                        e.records
                            .into_iter()
                            .filter(|r| r.offset >= start && r.offset < end),
                    );
                }
                None => served.to_fetch.push(w.clone()),
            }
        }
        served
    }
}

/// Gathers a finished chunk's residue — records fetched, trusted, but not
/// taken because the page's limit was reached first. Per partition: only a
/// complete window qualifies, and the kept region runs from the window's
/// far edge to the position the cursor advanced to — exactly the region
/// the next page's window will end at. `None` when there is nothing worth
/// keeping or the total would exceed `LEFTOVER_CAP`.
pub fn collect(
    direction: Direction,
    windows: &[PartitionRange],
    is_complete: &[bool],
    streams: Vec<VecDeque<RawRecord>>,
    new_positions: &[(i32, i64)],
) -> Option<Leftovers> {
    let mut entries = Vec::new();
    let mut total = 0usize;
    for ((w, &complete), stream) in windows.iter().zip(is_complete).zip(streams) {
        if !complete || stream.is_empty() {
            continue;
        }
        let Some(&(_, pos)) = new_positions.iter().find(|(p, _)| *p == w.partition) else {
            continue;
        };
        let (start, end) = match direction {
            Direction::Back => (w.start, pos),
            Direction::Forward => (pos, w.end),
        };
        if start >= end {
            continue;
        }
        // Defensive: keep only records inside the claimed region — the
        // region's completeness claim must never cover a record it lacks.
        let records: Vec<RawRecord> = stream
            .into_iter()
            .filter(|r| r.offset >= start && r.offset < end)
            .collect();
        if records.is_empty() {
            continue;
        }
        total += records.len();
        entries.push(LeftoverEntry {
            partition: w.partition,
            start,
            end,
            records,
        });
    }
    (!entries.is_empty() && total <= LEFTOVER_CAP).then_some(Leftovers { direction, entries })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(partition: i32, offset: i64) -> RawRecord {
        RawRecord {
            partition,
            offset,
            timestamp_ms: Some(offset),
            key: None,
            value: None,
            headers: Vec::new(),
        }
    }

    fn window(partition: i32, start: i64, end: i64) -> PartitionRange {
        PartitionRange {
            partition,
            start,
            end,
        }
    }

    fn stash(partition: i32, start: i64, end: i64, offsets: &[i64]) -> LeftoverEntry {
        LeftoverEntry {
            partition,
            start,
            end,
            records: offsets.iter().map(|&o| rec(partition, o)).collect(),
        }
    }

    #[test]
    fn a_back_region_at_the_windows_edge_is_served_and_removed_from_the_fetch() {
        let left = Leftovers {
            direction: Direction::Back,
            entries: vec![stash(0, 100, 150, &[100, 120, 149])],
        };
        // Next back page wants [50, 150): the region covers its top half.
        let served = left.serve(
            Direction::Back,
            &[window(0, 50, 150), window(1, 50, 150)],
            0,
        );
        assert_eq!(
            served.windows,
            vec![window(0, 100, 150)],
            "capped to the stored region"
        );
        assert_eq!(served.records.len(), 3);
        assert_eq!(
            served.to_fetch,
            vec![window(1, 50, 150)],
            "partition 1 still fetches"
        );
    }

    /// A region WIDER than the window still serves it: completeness of
    /// `[e.start, e.end)` implies completeness of any sub-range, so the
    /// window is served whole from memory. This is the case a next page
    /// asking for FEWER rows hits — its window is narrower than the residue.
    #[test]
    fn a_region_wider_than_the_window_serves_the_whole_window_from_memory() {
        let left = Leftovers {
            direction: Direction::Back,
            entries: vec![stash(0, 100, 150, &[100, 110, 120, 149])],
        };
        let served = left.serve(Direction::Back, &[window(0, 110, 150)], 0);
        assert_eq!(
            served.windows,
            vec![window(0, 110, 150)],
            "the window, served whole"
        );
        assert!(served.to_fetch.is_empty(), "nothing left for the broker");
        let offsets: Vec<i64> = served.records.iter().map(|r| r.offset).collect();
        assert_eq!(
            offsets,
            vec![110, 120, 149],
            "only records inside the window"
        );
    }

    #[test]
    fn beside_a_partition_that_must_be_fetched_a_region_holding_too_few_records_is_fetched_too() {
        let left = Leftovers {
            direction: Direction::Back,
            entries: vec![stash(0, 100, 150, &[120, 149])],
        };
        let served = left.serve(
            Direction::Back,
            &[window(0, 50, 150), window(1, 50, 150)],
            3,
        );
        assert!(served.windows.is_empty());
        assert_eq!(
            served.to_fetch,
            vec![window(0, 50, 150), window(1, 50, 150)]
        );
    }

    #[test]
    fn beside_a_partition_that_must_be_fetched_a_region_holding_enough_records_is_served() {
        let left = Leftovers {
            direction: Direction::Back,
            entries: vec![stash(0, 100, 150, &[110, 120, 149])],
        };
        let served = left.serve(
            Direction::Back,
            &[window(0, 50, 150), window(1, 50, 150)],
            3,
        );
        assert_eq!(served.windows, vec![window(0, 100, 150)]);
        assert_eq!(served.to_fetch, vec![window(1, 50, 150)]);
    }

    #[test]
    fn regions_covering_every_window_are_served_however_few_records_they_hold() {
        let left = Leftovers {
            direction: Direction::Back,
            entries: vec![stash(0, 100, 150, &[120, 149]), stash(1, 100, 150, &[149])],
        };
        let served = left.serve(
            Direction::Back,
            &[window(0, 50, 150), window(1, 50, 150)],
            3,
        );
        assert_eq!(
            served.windows,
            vec![window(0, 100, 150), window(1, 100, 150)]
        );
        assert!(served.to_fetch.is_empty());
    }

    #[test]
    fn a_region_not_at_the_edge_or_in_the_other_direction_falls_through_to_a_fetch() {
        let windows = [window(0, 50, 150)];
        // Wrong direction:
        let left = Leftovers {
            direction: Direction::Back,
            entries: vec![stash(0, 100, 150, &[120])],
        };
        assert!(
            left.serve(Direction::Forward, &windows, 0)
                .windows
                .is_empty()
        );
        // Right direction, wrong edge (a jump landed elsewhere):
        let left = Leftovers {
            direction: Direction::Back,
            entries: vec![stash(0, 100, 140, &[120])],
        };
        let served = left.serve(Direction::Back, &windows, 0);
        assert!(served.windows.is_empty());
        assert_eq!(served.to_fetch, vec![window(0, 50, 150)]);
    }

    #[test]
    fn collect_keeps_only_complete_windows_residue_up_to_the_advanced_position() {
        let windows = [window(0, 100, 200), window(1, 100, 200)];
        let is_complete = [true, false];
        let streams = vec![
            VecDeque::from(vec![rec(0, 149), rec(0, 120), rec(0, 100)]), // residue below taken
            VecDeque::from(vec![rec(1, 130)]),                           // incomplete: dropped
        ];
        // Back page took down to offset 150 on partition 0.
        let left = collect(
            Direction::Back,
            &windows,
            &is_complete,
            streams,
            &[(0, 150), (1, 150)],
        )
        .expect("partition 0 qualifies");
        assert_eq!(left.entries.len(), 1);
        let e = &left.entries[0];
        assert_eq!((e.partition, e.start, e.end), (0, 100, 150));
        assert_eq!(e.records.len(), 3);
    }

    #[test]
    fn collect_returns_none_when_empty_or_over_the_cap() {
        assert!(collect(Direction::Back, &[], &[], vec![], &[]).is_none());
        let windows = [window(0, 0, 10_000)];
        let big: VecDeque<RawRecord> = (0..(LEFTOVER_CAP as i64 + 1)).map(|o| rec(0, o)).collect();
        assert!(
            collect(Direction::Back, &windows, &[true], vec![big], &[(0, 9_000)]).is_none(),
            "over the cap: kept nothing rather than an unbounded payload store"
        );
    }
}
