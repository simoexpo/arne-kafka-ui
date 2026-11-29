// Threshold: roughly half a row.
const TOP_PIN_THRESHOLD = 20
// Scroll down -> next 100 older.
const BOTTOM_PIN_THRESHOLD = 20

export interface ScrollMetrics {
  scrollTop: number
  scrollHeight: number
  clientHeight: number
}

export interface ScrollZones {
  pinnedTop: boolean
  nearBottom: boolean
  // Within two viewports of the bottom: where an unfiltered next page
  // starts loading, so it is usually there before the reader arrives
  // (prefetch ruling 2026-08-25; two viewports, not one — owner follow-up:
  // one was too late over a slow link). Filtered scans keep waiting for
  // `nearBottom` — a scan is broker work that stays tied to a deliberate
  // reach for the edge.
  approachingBottom: boolean
}

export function classifyScroll({ scrollTop, scrollHeight, clientHeight }: ScrollMetrics): ScrollZones {
  const remaining = scrollHeight - (scrollTop + clientHeight)
  return {
    pinnedTop: scrollTop < TOP_PIN_THRESHOLD,
    nearBottom: remaining < BOTTOM_PIN_THRESHOLD,
    // Superset of nearBottom by construction: an approach zone that
    // excluded the bottom itself (possible when clientHeight reports 0)
    // would stop firing exactly where the reader most expects a load.
    approachingBottom: remaining < Math.max(2 * clientHeight, BOTTOM_PIN_THRESHOLD),
  }
}

export function reachesOlderLoadPoint(zones: ScrollZones, { filterActive }: { filterActive: boolean }): boolean {
  return filterActive ? zones.nearBottom : zones.approachingBottom
}
