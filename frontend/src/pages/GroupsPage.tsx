import { useMemo, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { Link, useParams } from '@tanstack/react-router'
import { getGroupLag, getGroups } from '../api/client'
import type { GroupLagEntry, GroupSummary } from '../api/types'
import { CopyButton } from '../components/CopyButton'
import { FilterInput } from '../components/FilterInput'
import { Panel } from '../components/Panel'
import { StalenessChip } from '../components/StalenessChip'
import { Hint } from '../components/Hint'
import { statedLag } from '../lib/lag'
import { useListWindow } from '../lib/listWindow'
import { useOnScreen } from '../lib/onScreen'
import { matchesEveryTerm } from '../lib/nameMatch'

/// FE windowing over the single groups response: rendering is free, so the
/// window grows as the reader scrolls and never unmounts under them.
const RENDER_STEP = 100
/// Lag costs one broker request per group, so rows are read a block at a
/// time and only while their block is on screen, never by scroll depth.
const LAG_BLOCK = 50

export function GroupsView({ cluster }: { cluster: string }) {
  const [filter, setFilter] = useState('')
  const groups = useQuery({
    queryKey: ['groups', cluster],
    queryFn: ({ signal }) => getGroups(cluster, signal),
    refetchInterval: 10_000,
  })
  // Narrows the fetched snapshot in place: no request per keystroke, and the
  // count below reports what the filter actually left.
  const matching = useMemo(() => {
    return (groups.data?.groups ?? []).filter((g) => matchesEveryTerm(g.group_id, filter))
  }, [groups.data, filter])
  const window = useListWindow(matching.length, RENDER_STEP)
  const blocks = inBlocks(matching.slice(0, window.count), LAG_BLOCK)

  return (
    // The page itself never scrolls: header and filter stay put, and the list
    // below owns the one scrolling region (the app shell's `main` is
    // overflow-hidden — see AppShell).
    <div className="flex h-full min-h-0 flex-col gap-4">
      <div className="flex items-center gap-3">
        <h1 className="text-lg font-semibold">Consumer groups</h1>
        <StalenessChip asOf={groups.data?.as_of ?? null} refreshing={groups.isFetching} failed={groups.isError} />
      </div>
      <div className="flex items-center gap-4">
        <FilterInput
          value={filter}
          onChange={(next) => {
            // A new filter means a different list; a window scrolled deep into
            // the old one would land somewhere arbitrary.
            setFilter(next)
            window.reset()
          }}
          placeholder="filter consumers…"
          ariaLabel="filter consumers"
        />
      </div>
      <Panel
        title={`${matching.length} groups`}
        error={groups.error}
        loading={groups.isPending}
        hasData={groups.data !== undefined}
        className="flex min-h-0 flex-1 flex-col"
      >
        <div data-testid="list-scroller" onScroll={window.onScroll} className="min-h-0 flex-1 overflow-y-auto">
        <table className="w-full text-left text-sm">
          <thead className="text-xs text-zinc-500">
            <tr><th className="py-1">group</th><th>state</th><th>protocol</th><th>members</th><th>total lag</th></tr>
          </thead>
          {blocks.map((block, index) => (
            <GroupBlock key={index} cluster={cluster} groups={block} />
          ))}
        </table>
        </div>
      </Panel>
    </div>
  )
}

function inBlocks<T>(rows: T[], size: number): T[][] {
  const blocks: T[][] = []
  for (let start = 0; start < rows.length; start += size) blocks.push(rows.slice(start, start + size))
  return blocks
}

function GroupBlock({ cluster, groups }: { cluster: string; groups: GroupSummary[] }) {
  const [block, onScreen] = useOnScreen()
  const groupIds = groups.map((g) => g.group_id)
  const lag = useQuery({
    queryKey: ['group-lag', cluster, groupIds],
    queryFn: ({ signal }) => getGroupLag(cluster, groupIds, signal),
    enabled: onScreen,
    refetchInterval: 10_000,
  })
  const lagOf = (group: string) => lag.data?.groups.find((e) => e.group_id === group)
  // Pending covers a block nobody has seen yet as well as one being read:
  // both are "not read", which a dash would misstate as "read, nothing found".
  const unread = lag.isPending

  return (
    <tbody ref={block}>
      {groups.map((g) => (
        <tr key={g.group_id} data-testid="group-row" className="border-t border-zinc-100 dark:border-zinc-800">
          <td className="py-1.5">
            <Link
              to="/c/$cluster/consumers/$group"
              params={{ cluster, group: g.group_id }}
              className="font-mono text-blue-600 hover:underline dark:text-blue-400"
            >
              {g.group_id}
            </Link>
            <span className="ml-1.5">
              <CopyButton text={g.group_id} label={g.group_id} />
            </span>
          </td>
          <td>{g.state}</td>
          <td className="text-zinc-500">{protocolLabel(g)}</td>
          <MemberCount count={g.member_count ?? lagOf(g.group_id)?.member_count ?? null} reading={unread} />
          <td>
            <TotalLag entry={lagOf(g.group_id)} reading={unread} />
          </td>
        </tr>
      ))}
    </tbody>
  )
}

/// The rebalance protocol the coordinator named, which is what an operator
/// wants here — `Consumer` groups behave differently and report less through
/// the classic APIs. A broker too old to name it leaves the raw protocol type
/// standing rather than labelling the group wrongly.
function protocolLabel(g: { group_type: string; protocol_type: string }): string {
  return g.group_type && g.group_type !== 'Unknown' ? g.group_type : g.protocol_type
}

function Reading({ what }: { what: string }) {
  return (
    <span
      role="status"
      aria-label={`reading ${what}`}
      className="inline-block h-3 w-10 animate-pulse rounded bg-zinc-200 align-middle dark:bg-zinc-800"
    />
  )
}

/// A count the cluster-wide list could not take comes from the visible page's
/// batch instead. A batch that settles without it leaves the count unknown,
/// never zero: the classic describe reports no members for a KIP-848 group
/// however many it has.
function MemberCount({ count, reading }: { count: number | null; reading: boolean }) {
  if (count != null) return <td data-testid="group-members">{count}</td>
  if (reading) return <td data-testid="group-members"><Reading what="this group's members" /></td>
  return (
    <td data-testid="group-members" className="text-zinc-400">
      —
      <Hint text="a KIP-848 group's members cannot be counted from this view; open the group to see them" />
    </td>
  )
}

/// Lag for one row. A dash is not zero: it means the group has committed
/// nothing anywhere (no position to be behind) or its lookup failed, and the
/// hint says which.
function TotalLag({ entry, reading }: { entry?: GroupLagEntry; reading: boolean }) {
  if (!entry && reading) return <Reading what="this group's offsets" />
  if (entry?.total_lag != null) {
    const { text, title } = statedLag(entry.total_lag, entry.unreadable_partitions)
    return (
      <>
        <span data-testid="group-total-lag" className={entry.total_lag > 0 ? 'font-semibold' : 'text-zinc-400'}>{text}</span>
        {title && <Hint text={title} />}
      </>
    )
  }
  return (
    <>
      <span data-testid="group-total-lag" className="text-zinc-400">—</span>
      <Hint text={whyNoLag(entry)} />
    </>
  )
}

function whyNoLag(entry?: GroupLagEntry): string {
  if (!entry) return 'no lag reported for this group'
  if (entry.error) return `Kafka couldn't read this group's offsets: ${entry.error}`
  if (entry.unreadable_partitions > 0) return `none of this group's ${entry.unreadable_partitions} committed partition(s) could be read`
  return 'this group has not committed any offset, so it has no position to be behind'
}

export function GroupsPage() {
  const { cluster } = useParams({ from: '/c/$cluster/consumers' })
  return <GroupsView cluster={cluster} />
}
