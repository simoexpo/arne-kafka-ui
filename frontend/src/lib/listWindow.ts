import { useState } from 'react'

// Frontend windowing for lists that arrive as one response: the page renders
// a growing slice and extends it as the reader scrolls, instead of mounting
// thousands of rows up front or paging with buttons. The window only ever
// grows — rows a reader has scrolled through never unmount under them.

export interface ScrollMetrics {
  scrollTop: number
  scrollHeight: number
  clientHeight: number
}

/// Rows to render after a scroll: one more step once the bottom is less than
/// a viewport away (so the extension lands before the reader hits the end),
/// clamped to the total, and never below the current count.
export function grownCount(current: number, total: number, step: number, m: ScrollMetrics): number {
  const nearBottom = m.scrollHeight - (m.scrollTop + m.clientHeight) < m.clientHeight
  return nearBottom ? Math.max(current, Math.min(current + step, total)) : current
}

/// The state wiring both list pages share: attach `onScroll` to the scroller
/// and render `items.slice(0, count)`. `reset` belongs on filter changes: a new
/// filter is a new list, and the old window would land somewhere arbitrary in
/// it.
export function useListWindow(total: number, step: number) {
  const [count, setCount] = useState(step)
  const onScroll = (e: React.UIEvent<HTMLElement>) => {
    const m = {
      scrollTop: e.currentTarget.scrollTop,
      scrollHeight: e.currentTarget.scrollHeight,
      clientHeight: e.currentTarget.clientHeight,
    }
    setCount((c) => grownCount(c, total, step, m))
  }
  const reset = () => setCount(step)
  return { count, onScroll, reset }
}
