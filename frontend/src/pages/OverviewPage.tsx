import { useQuery } from '@tanstack/react-query'
import { CopyButton } from '../components/CopyButton'
import { Stat } from '../components/Stat'
import { useParams } from '@tanstack/react-router'
import { getOverview } from '../api/client'
import { Panel } from '../components/Panel'
import { StalenessChip } from '../components/StalenessChip'
import type { KeyAccess } from '../api/types'
import { AccessOps } from '../components/AccessOps'
import { isMutating } from '../components/access'

function AccessPanel({ access }: { access: KeyAccess }) {
  return (
    <div className="space-y-2 text-sm">
      <div>
        <span className="text-zinc-500">key </span>
        {access.username ? <span className="font-mono">{access.username}</span> : <span className="text-zinc-500">no credentials (plaintext)</span>}
      </div>
      {access.operations === null ? (
        <p className="text-zinc-500">Permissions not reported by the broker: it runs without an authorizer.</p>
      ) : access.operations.length === 0 ? (
        <p className="text-zinc-500">No cluster-level permissions. Topic and group permissions are shown on each topic and group page.</p>
      ) : (
        <>
          <AccessOps on="cluster" operations={access.operations} />
          <p className={isMutating(access.operations) ? 'text-amber-700 dark:text-amber-300' : 'text-zinc-500'}>
            {isMutating(access.operations) ? 'This key can change this cluster.' : 'This key is read-only on the cluster.'}
          </p>
        </>
      )}
    </div>
  )
}

export function OverviewView({ cluster }: { cluster: string }) {
  const overview = useQuery({
    queryKey: ['overview', cluster],
    queryFn: ({ signal }) => getOverview(cluster, signal),
    refetchInterval: 10_000,
  })

  return (
    // This page owns its own scrolling region (the app shell's `main` is
    // overflow-hidden — see AppShell) so a long "Top topics" table scrolls
    // in place instead of the whole document.
    <div className="h-full space-y-4 overflow-y-auto">
      <div className="flex items-center gap-3">
        <h1 className="text-lg font-semibold">Overview</h1>
        <StalenessChip asOf={overview.data?.as_of ?? null} refreshing={overview.isFetching} failed={overview.isError} />
      </div>
      <Panel error={overview.error} loading={overview.isPending} hasData={overview.data !== undefined}>
        {overview.data && (
          <dl className="grid grid-cols-2 gap-2 text-sm sm:grid-cols-4">
            <Stat label="topics" value={String(overview.data.topic_count)} />
            <Stat label="partitions" value={String(overview.data.partition_count)} />
            <Stat label="under-replicated" value={String(overview.data.under_replicated_partitions)}
              warn={overview.data.under_replicated_partitions > 0} />
            <Stat label="brokers" value={String(overview.data.brokers.length)} />
          </dl>
        )}
      </Panel>
      <div className="grid grid-cols-1 gap-4 md:grid-cols-2">
        <Panel title="Brokers" error={overview.error} loading={overview.isPending} hasData={overview.data !== undefined}>
          {overview.data && (
            <>
              <p className="flex items-center gap-1.5 font-mono text-sm">
                <span className="text-zinc-500">bootstrap</span> {overview.data.bootstrap}
                <CopyButton text={overview.data.bootstrap} label={overview.data.bootstrap} />
              </p>
              <hr className="my-2 border-zinc-200 dark:border-zinc-800" />
              <div className="mb-1 text-xs text-zinc-500">nodes</div>
            </>
          )}
          <ul className="space-y-1 font-mono text-sm">
            {overview.data?.brokers.map((b) => (
              <li key={b.id} className="flex items-center gap-1.5">
                <span className="text-zinc-500">#{b.id}</span> {b.host}:{b.port}
                <CopyButton text={`${b.host}:${b.port}`} label={`${b.host}:${b.port}`} />
              </li>
            ))}
          </ul>
        </Panel>
        <Panel title="Access" error={overview.error} loading={overview.isPending} hasData={overview.data !== undefined}>
          {overview.data && <AccessPanel access={overview.data.access} />}
        </Panel>
      </div>
      <Panel title="Top topics" error={overview.error} loading={overview.isPending} hasData={overview.data !== undefined}>
        <table className="w-full text-left text-sm">
          <thead className="text-xs text-zinc-500">
            <tr><th className="py-1">topic</th><th>partitions</th></tr>
          </thead>
          <tbody>
            {overview.data?.top_topics.map((t) => (
              <tr key={t.name} data-testid="top-topic" className="border-t border-zinc-100 dark:border-zinc-800">
                <td className="py-1 font-mono">{t.name}</td>
                <td>{t.partitions}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </Panel>
    </div>
  )
}


export function OverviewPage() {
  const { cluster } = useParams({ from: '/c/$cluster/overview' })
  return <OverviewView cluster={cluster} />
}
