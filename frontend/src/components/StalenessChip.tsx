import { useEffect, useState } from 'react'
import { formatAgo } from '../lib/format'

const USUAL_POLL_MS = 10_000
const POLLS_UNTIL_AGING = 3.6
const POLLS_UNTIL_STALE = 12

type Tier = 'fresh' | 'aging' | 'stale' | 'refreshing' | 'failed'

// Precedence: failed > refreshing > age-based tiers. A query that just
// errored is the loudest signal regardless of anything else.
function tierOf(asOf: number | null, now: number, refreshing: boolean, failed: boolean, polledEveryMs: number): Tier | null {
  if (failed) return 'failed'
  if (asOf === null) return null
  if (refreshing) return 'refreshing'
  const delta = now - asOf
  if (delta > polledEveryMs * POLLS_UNTIL_STALE) return 'stale'
  if (delta > polledEveryMs * POLLS_UNTIL_AGING) return 'aging'
  return 'fresh'
}

const TIER_CLASSES: Record<Tier, string> = {
  fresh: 'border-line-strong text-zinc-500 dark:text-zinc-400',
  aging: 'border-amber-400 text-amber-600 dark:border-amber-600 dark:text-amber-400',
  stale: 'border-red-400 text-red-600 dark:border-red-600 dark:text-red-400',
  // A cached-then-revalidate flash (stale chip renders instantly from cache,
  // then flips to fresh the instant the refetch lands) is honest but reads
  // as alarming. While a refetch for this data is in flight, suppress tier
  // styling and show the true age in the neutral zinc style instead.
  refreshing: 'border-line-strong text-zinc-500 dark:text-zinc-400',
  failed: 'border-red-400 text-red-600 dark:border-red-600 dark:text-red-400',
}

export function StalenessChip({
  asOf,
  now,
  refreshing = false,
  failed = false,
  polledEveryMs = USUAL_POLL_MS,
}: {
  asOf: number | null
  now?: number
  refreshing?: boolean
  failed?: boolean
  polledEveryMs?: number
}) {
  const [tick, setTick] = useState(() => now ?? Date.now())
  useEffect(() => {
    if (now !== undefined) return
    const id = setInterval(() => setTick(Date.now()), 1_000)
    return () => clearInterval(id)
  }, [now])
  const current = now ?? tick
  const tier = tierOf(asOf, current, refreshing, failed, polledEveryMs)
  return (
    <span
      className={`whitespace-nowrap rounded-full border px-2 py-0.5 text-xs ${TIER_CLASSES[tier ?? 'fresh']}`}
      data-staleness={tier ?? undefined}
    >
      {asOf === null ? 'no data yet' : formatAgo(asOf, current)}
    </span>
  )
}
