import { useState } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { Link, useParams } from '@tanstack/react-router'
import { getGroupDetail } from '../api/client'
import { useClusters } from '../layout/AppShell'
import { ResetOffsetsDialog } from '../components/ResetOffsetsDialog'
import { CopyButton } from '../components/CopyButton'
import { Panel } from '../components/Panel'
import { Stat } from '../components/Stat'
import { StalenessChip } from '../components/StalenessChip'
import { AccessOps } from '../components/AccessOps'
import { assignorClass } from '../lib/assignor'
import { statedLag } from '../lib/lag'

export function GroupDetailView({ cluster, group }: { cluster: string; group: string }) {
  const detail = useQuery({
    queryKey: ['group', cluster, group],
    queryFn: ({ signal }) => getGroupDetail(cluster, group, signal),
    refetchInterval: 10_000,
  })
  const queryClient = useQueryClient()
  const connection = useClusters().data?.clusters.find((c) => c.name === cluster)
  const [resetting, setResetting] = useState(false)
  const rows = detail.data?.partitions ?? []
  const topicNames = [...new Set(rows.map((p) => p.topic))].sort()
  const topics = topicNames.length
  const [selectedTopic, setSelectedTopic] = useState<string | null>(null)
  const followedTopic = selectedTopic !== null && topicNames.includes(selectedTopic) ? selectedTopic : null
  const followedRows = followedTopic === null ? rows : rows.filter((p) => p.topic === followedTopic)
  // Partitions it commits on, including the ones whose head we could not read.
  const partitionCount = rows.length + (detail.data?.unreadable_partitions ?? 0)
  const members = [...(detail.data?.members ?? [])].sort((a, b) => a.client_id.localeCompare(b.client_id))
  // One member with an undecodable blob makes every gap in the map ambiguous:
  // an unclaimed partition may well be that member's. Unknown then, never
  // "unassigned" — the same fail-open the activity tab applies.
  const ownershipIsPartial = members.some((m) => m.assigned == null)
  const ownerOf = new Map<string, string>()
  for (const m of members) {
    for (const a of m.assigned ?? []) {
      for (const p of a.partitions) ownerOf.set(`${a.topic}/${p}`, m.client_id)
    }
  }
  return (
    // Like the topic page: header and the Group/Members cards are fixed, the
    // partition lag card takes the rest and its table scrolls inside it.
    <div className="flex h-full flex-col gap-4">
      <div className="flex items-center gap-3">
        <h1 className="flex items-center gap-1.5 font-mono text-lg font-semibold">
          {group}
          <CopyButton text={group} label={group} />
        </h1>
        <StalenessChip asOf={detail.data?.as_of ?? null} refreshing={detail.isFetching} failed={detail.isError} />
        {detail.data && (
          <button
            type="button"
            onClick={() => setResetting(true)}
            className="ml-auto rounded border border-zinc-300 px-3 py-1 text-sm hover:bg-zinc-100 dark:border-zinc-700 dark:hover:bg-zinc-800"
          >
            Reset offsets
          </button>
        )}
      </div>
      {resetting && (
        <ResetOffsetsDialog
          cluster={cluster}
          group={group}
          topics={topicNames}
          connection={connection}
          onClose={() => setResetting(false)}
          onDone={() => {
            setResetting(false)
            void queryClient.invalidateQueries({ queryKey: ['group', cluster, group] })
          }}
        />
      )}
      {/* Same shape as the overview page (owner ruling 2026-08-20): what this
          group consumes on the left, who is consuming it on the right, and the
          per-partition detail below. */}
      <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
        <Panel title="Group" error={detail.error} loading={detail.isPending} hasData={detail.data !== undefined}>
          {detail.data && (
            <>
              {/* One column template for both rows, so a figure always sits
                  under the one above it. The first column is wider because an
                  assignor class is a long word where the others are short. */}
              <dl className="grid grid-cols-[1.6fr_1fr_1fr] gap-3 text-sm">
                <Stat label="topics" value={String(topics)} />
                <Stat label="partitions" value={String(partitionCount)} />
                <TotalLagStat rows={detail.data.partitions} unreadable={detail.data.unreadable_partitions} />
              </dl>
              <dl className="mt-4 grid grid-cols-[1.6fr_1fr_1fr] gap-3 text-sm">
                <Stat label="assignment strategy" value={assignorClass(detail.data.assignment_strategy)} />
                <Stat label="status" value={detail.data.state} />
                <Stat label="protocol" value={detail.data.group_type || '—'} />
              </dl>
              <div className="mt-4">
                <AccessOps on="group" operations={detail.data.authorized_operations} />
              </div>
            </>
          )}
        </Panel>
        <Panel
          title="Members"
          // The state describes the membership situation, so it belongs beside
          // the members rather than in the page title.
          // Just the count: state and protocol describe the group, not its
          // roster, and live in the Group card.
          action={
            detail.data && (
              <span className="text-xs text-zinc-500">
                {detail.data.members.length} member{detail.data.members.length === 1 ? '' : 's'}
              </span>
            )
          }
          error={detail.error}
          loading={detail.isPending}
          hasData={detail.data !== undefined}
        >
          {detail.data && detail.data.members.length === 0 && (
            <p className="text-sm text-zinc-500">no active members</p>
          )}
          {detail.data && (
            // Capped in height so a large roster scrolls itself instead of
            // stretching the row and pushing the partition table off the page.
            <ul className="max-h-44 space-y-1 overflow-y-auto font-mono text-sm">
              {members.map((m) => (
                <li key={m.member_id} data-testid="group-member">
                  {m.client_id} <span className="text-zinc-500">{m.client_host}</span>
                  {m.assigned?.length === 0 && (
                    <span
                      className="ml-1 text-xs text-amber-600 dark:text-amber-500"
                      title="holds no partition: a standby, or more members than partitions"
                    >
                      idle
                    </span>
                  )}
                </li>
              ))}
            </ul>
          )}
        </Panel>
      </div>
      <Panel
        title="Partition lag"
        className="flex min-h-0 flex-1 flex-col"
        action={
          topics > 1 && (
            <select
              aria-label="follow topic"
              value={followedTopic ?? ''}
              onChange={(e) => setSelectedTopic(e.target.value === '' ? null : e.target.value)}
              className="max-w-[50%] rounded border border-zinc-300 bg-transparent px-2 py-1 font-mono text-sm dark:border-zinc-700"
            >
              <option value="">all topics</option>
              {topicNames.map((t) => <option key={t} value={t}>{t}</option>)}
            </select>
          )
        }
        error={detail.error}
        loading={detail.isPending}
        hasData={detail.data !== undefined}
      >
        <div className="min-h-0 flex-1 overflow-y-auto">
          <table className="w-full table-fixed break-all text-left font-mono text-sm">
            <thead className="sticky top-0 bg-white text-xs text-zinc-500 dark:bg-zinc-950">
              <tr>
                <th className="py-1">topic</th>
                <th className="w-20">partition</th>
                <th className="w-28">committed</th>
                <th className="w-28">end</th>
                <th className="w-28">lag</th>
                <th className="w-[22%]">owner</th>
              </tr>
            </thead>
            <tbody>
              {followedRows.map((p) => (
                <tr
                  key={`${p.topic}-${p.partition}`}
                  data-testid="partition-row"
                  className="border-t border-zinc-100 dark:border-zinc-800"
                >
                  <td className="py-1">
                    <Link
                      to="/c/$cluster/topics/$topic"
                      params={{ cluster, topic: p.topic }}
                      className="text-blue-600 hover:underline dark:text-blue-400"
                    >
                      {p.topic}
                    </Link>
                  </td>
                  <td>{p.partition}</td>
                  <td>{p.committed_offset}</td>
                  <td>{p.end_offset}</td>
                  <td className={p.lag > 0 ? 'font-semibold' : 'text-zinc-400'}>{p.lag}</td>
                  <Owner
                    client={ownerOf.get(`${p.topic}/${p.partition}`)}
                    partial={ownershipIsPartial}
                  />
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </Panel>
    </div>
  )
}

// Who is working this partition off. An unowned partition with lag is nobody's
// job — worth seeing — but it can only be stated when every member's
// assignment decoded.
function Owner({ client, partial }: { client?: string; partial: boolean }) {
  if (client) return <td data-testid="partition-owner">{client}</td>
  return partial ? (
    <td
      data-testid="partition-owner"
      className="cursor-help text-zinc-400"
      title="a member's assignment could not be decoded, so ownership of this partition is unknown"
    >
      —
    </td>
  ) : (
    <td
      data-testid="partition-owner"
      className="cursor-help text-amber-600 dark:text-amber-500"
      title="no live member holds this partition, so nothing is consuming it"
    >
      unassigned
    </td>
  )
}

// Never tinted red at any size — a healthy consumer on a busy topic sits
// thousands of messages behind and is fine.
function TotalLagStat({ rows, unreadable }: { rows: { lag: number }[]; unreadable: number }) {
  // No committed offsets anywhere: there is no position to be behind, so the
  // total is unknowable — never a confident zero. Same rule as the list page.
  if (rows.length === 0 && unreadable === 0) {
    return (
      <Stat
        label="total lag"
        value="—"
        title="this group has not committed any offset, so it has no position to be behind"
      />
    )
  }
  const { text, title } = statedLag(rows.reduce((sum, p) => sum + p.lag, 0), unreadable)
  return <Stat label="total lag" value={text} title={title} />
}

export function GroupDetailPage() {
  const { cluster, group } = useParams({ from: '/c/$cluster/consumers/$group' })
  return <GroupDetailView cluster={cluster} group={group} />
}
