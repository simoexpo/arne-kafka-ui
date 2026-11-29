import { useEffect, useRef, useState } from 'react'
import { useQuery, type UseQueryResult } from '@tanstack/react-query'
import { getThroughput, getTopicConsumers } from '../api/client'
import { Link } from '@tanstack/react-router'
import { Panel } from '../components/Panel'
import { StalenessChip } from '../components/StalenessChip'
import { Sparkline } from '../components/Sparkline'
import { Hint } from '../components/Hint'
import { formatAgo } from '../lib/format'
import { statedLag } from '../lib/lag'
import { FAILED_BEFORE_ANSWERING, NO_SECTIONS, sectionsShown, type HalfAnswer, type Sections } from '../lib/consumerSections'
import type { TopicConsumers, TopicGroupLag } from '../api/types'

function LagBound({ total, unreadable }: { total: number; unreadable: number }) {
  const { text, title } = statedLag(total, unreadable)
  return (
    <>
      <span data-testid="group-lag" className={total > 0 ? 'font-semibold' : 'text-zinc-400'}>{text}</span>
      {title && <Hint text={title} />}
    </>
  )
}

const RECHECKING_TITLE = 'this group just stopped or restarted; its state shows once running and stopped groups have both been read again'

const NO_COMMIT_TITLE = "this group holds an assignment but hasn't committed an offset yet, so its position is unknown"

export function ConsumersTab({ cluster, topic }: { cluster: string; topic: string }) {
  const throughput = useQuery({
    queryKey: ['throughput', cluster, topic],
    queryFn: ({ signal }) => getThroughput(cluster, topic, signal),
    refetchInterval: 10_000,
  })
  const running = useQuery({
    queryKey: ['consumers', cluster, topic, 'running'],
    queryFn: ({ signal }) => getTopicConsumers(cluster, topic, 'running', signal),
    refetchInterval: 10_000,
  })
  const notRunning = useQuery({
    queryKey: ['consumers', cluster, topic, 'not_running'],
    queryFn: ({ signal }) => getTopicConsumers(cluster, topic, 'not_running', signal),
    refetchInterval: 10_000,
  })
  const viewed = `${cluster}/${topic}`
  const shownBefore = useRef<{ viewed: string; sections: Sections }>({ viewed, sections: NO_SECTIONS })
  const shown = sectionsShown(
    shownBefore.current.viewed === viewed ? shownBefore.current.sections : NO_SECTIONS,
    halfAnswerOf(running),
    halfAnswerOf(notRunning),
  )
  useEffect(() => {
    shownBefore.current = { viewed, sections: shown }
  })
  const stoppedOnCluster = running.data?.not_running_groups_on_cluster
  const groups = [...shown.running, ...shown.notRunning]
  const uncheckedByEither = [...(running.data?.unchecked ?? []), ...(notRunning.data?.unchecked ?? [])]
  const unchecked = uncheckedByEither.filter((u, at) => uncheckedByEither.findIndex((other) => other.group_id === u.group_id) === at)
  const allSamples = throughput.data?.samples ?? []
  const latest = allSamples.at(-1)
  const windowMinutes = 15
  const cutoff = latest ? latest.ts_ms - windowMinutes * 60_000 : null
  const samples = cutoff === null ? allSamples : allSamples.filter((s) => s.ts_ms >= cutoff)
  const current = samples.at(-1)

  return (
    <div className="space-y-4">
      <Panel
        title="Throughput"
        action={<StalenessChip asOf={throughput.data?.as_of ?? null} refreshing={throughput.isFetching} failed={throughput.isError} />}
        error={throughput.error}
        loading={throughput.isPending}
        hasData={throughput.data !== undefined}
      >
        {/* The current rate reads against the chart, not against its caption. */}
        <div className="flex items-center gap-4">
          <div>
            <Sparkline
              points={samples.map((s) => ({ x: s.ts_ms, y: s.msgs_per_sec, gapBefore: !s.continuous }))}
              domain={latest ? { min: cutoff as number, max: latest.ts_ms } : undefined}
              unit="msg/s"
            />
            <p className="mt-1 text-xs text-zinc-500">last {windowMinutes}m</p>
          </div>
          <div className="text-sm">
            {current
              ? <span data-testid="current-rate" className="text-xl font-semibold">{current.msgs_per_sec.toFixed(1)} msg/s</span>
              : null}
            {current && !current.continuous && (
              <p data-testid="rate-window" className="text-xs text-zinc-500">
                averaged over {formatAgo(Date.now() - current.window_ms, Date.now())}
              </p>
            )}
          </div>
        </div>
      </Panel>
      <Panel
        title="Consumer groups"
        action={<StalenessChip asOf={olderOf(running.data?.as_of, notRunning.data?.as_of)} refreshing={running.isFetching || notRunning.isFetching} failed={running.isError || notRunning.isError} />}
        error={running.error}
        loading={running.isPending}
        hasData={running.data !== undefined || (running.isError && notRunning.data !== undefined)}
      >
        {running.data && notRunning.data && groups.length === 0 && (
          <p className="text-sm text-zinc-500">no consumer groups are reading this topic</p>
        )}
        <div className="space-y-2">
          {groups.map((g) => (
            <GroupRow key={g.group_id} cluster={cluster} group={g} rechecking={shown.heldOver.includes(g.group_id)} />
          ))}
        </div>
        {notRunning.isPending && (
          <p className="mt-2 text-xs text-zinc-500">
            checking {stoppedOnCluster === undefined ? 'the' : stoppedOnCluster} stopped {stoppedOnCluster === 1 ? 'group' : 'groups'} for offsets on this topic
          </p>
        )}
        {notRunning.isError && (
          <p data-testid="stopped-groups-failed" className="mt-2 text-xs text-red-600 dark:text-red-400">
            stopped groups couldn't be checked, so some may be missing here: {messageOf(notRunning.error)}
          </p>
        )}
        {unchecked.length > 0 && (
          <p data-testid="unchecked-groups" className="mt-2 text-xs text-amber-700 dark:text-amber-500">
            {unchecked.length} {unchecked.length === 1 ? "group couldn't" : "groups couldn't"} be checked, so they may or may not
            read this topic: {unchecked.map((u) => `${u.group_id} (${u.error})`).join(', ')}
          </p>
        )}
      </Panel>
    </div>
  )
}

function halfAnswerOf(answer: UseQueryResult<TopicConsumers>): HalfAnswer | null {
  if (answer.data) return { groups: answer.data.groups, rosterAsOf: answer.data.roster_as_of, failed: answer.isError }
  return answer.isError ? FAILED_BEFORE_ANSWERING : null
}

function olderOf(one: number | undefined, other: number | undefined): number | null {
  if (one === undefined || other === undefined) return one ?? other ?? null
  return Math.min(one, other)
}

const messageOf = (error: unknown) => (error instanceof Error ? error.message : String(error))

function GroupRow({ cluster, group, rechecking }: { cluster: string; group: TopicGroupLag; rechecking: boolean }) {
  const [open, setOpen] = useState(false)
  return (
    <details
      className="rounded border border-line-faint p-2"
      open={open}
      onToggle={(e) => setOpen(e.currentTarget.open)}
    >
      <summary className="flex cursor-pointer items-center gap-3 text-sm">
        <span className="font-mono font-medium">{group.group_id}</span>
        <Link
          to="/c/$cluster/consumers/$group"
          params={{ cluster, group: group.group_id }}
          aria-label={`open ${group.group_id}`}
          title="open this group's page in a new tab"
          target="_blank"
          rel="noreferrer"
          className="text-blue-600 hover:underline dark:text-blue-400"
        >
          <svg viewBox="0 0 12 12" width="11" height="11" aria-hidden="true">
            <path d="M4.5 1.5h6v6M10.5 1.5 5 7M8 10.5H1.5V4" fill="none" stroke="currentColor" strokeWidth="1.4" strokeLinecap="round" strokeLinejoin="round" />
          </svg>
        </Link>
        {rechecking ? (
          <span className="text-xs text-amber-700 dark:text-amber-500">
            rechecking
            <Hint text={RECHECKING_TITLE} />
          </span>
        ) : (
          <span className="text-xs text-zinc-500">{group.state}</span>
        )}
        <span className="ml-auto">
          lag{' '}
          {group.total_lag === null ? (
            <>
              <span data-testid="group-lag" className="text-zinc-400">—</span>
              <Hint
                text={
                  group.error
                    ? `Kafka couldn't read this group's offsets: ${group.error}`
                    : group.unreadable_partitions > 0
                      ? `none of this group's ${group.unreadable_partitions} committed partition(s) on this topic could be read`
                      : NO_COMMIT_TITLE
                }
              />
            </>
          ) : (
            <LagBound total={group.total_lag} unreadable={group.unreadable_partitions} />
          )}
        </span>
      </summary>
      {open && (
        <table className="mt-2 w-full text-left font-mono text-sm">
          <thead className="text-zinc-500">
            <tr><th className="py-1">partition</th><th>committed</th><th>end</th><th>lag</th></tr>
          </thead>
          <tbody>
            {group.partitions.map((p) => (
              <tr key={p.partition} className="border-t border-line-faint">
                <td className="py-1">{p.partition}</td>
                <td>{p.committed_offset}</td>
                <td>{p.end_offset}</td>
                <td className={p.lag > 0 ? 'font-semibold' : 'text-zinc-400'}>{p.lag}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </details>
  )
}
