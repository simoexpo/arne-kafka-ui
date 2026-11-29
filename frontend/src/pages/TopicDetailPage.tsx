import { useCallback, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { useParams } from '@tanstack/react-router'
import { getTopicDetail } from '../api/client'
import { useClusters } from '../layout/AppShell'
import type { MessageOut, NewMessage, Published } from '../api/types'
import { PublishDialog } from '../components/PublishDialog'
import { PublishedNotice } from '../components/PublishedNotice'
import { CopyButton } from '../components/CopyButton'
import { Panel } from '../components/Panel'
import { StalenessChip } from '../components/StalenessChip'
import { AccessOps } from '../components/AccessOps'
import { ConfigTab } from './ConfigTab'
import { ConsumersTab } from './ConsumersTab'
import { Timeline } from './timeline/Timeline'
import { useTabParam } from '../lib/useTabParam'
import { republishable } from '../lib/republish'

const TABS = ['Messages', 'Partitions', 'Activity', 'Config'] as const
type Tab = (typeof TABS)[number]

export function TopicDetailView({ cluster, topic }: { cluster: string; topic: string }) {
  return <TopicDetail key={`${cluster}/${topic}`} cluster={cluster} topic={topic} />
}

function TopicDetail({ cluster, topic }: { cluster: string; topic: string }) {
  const [tab, setTab] = useTabParam<Tab>(TABS, 'Messages')
  const [publishing, setPublishing] = useState<{ prefill?: NewMessage } | null>(null)
  const [lastPublished, setLastPublished] = useState<Published[] | null>(null)
  const forgetLastPublished = useCallback(() => setLastPublished(null), [])
  const republish = useCallback((source: MessageOut) => {
    const { message } = republishable(source)
    if (message !== null) setPublishing({ prefill: message })
  }, [])
  const connection = useClusters().data?.clusters.find((c) => c.name === cluster)
  const detail = useQuery({
    queryKey: ['topic', cluster, topic],
    queryFn: ({ signal }) => getTopicDetail(cluster, topic, signal),
    refetchInterval: 10_000,
  })

  return (
    // Flex column filling the shell's bounded height (main is
    // overflow-hidden — see AppShell): header + tab bar are fixed-size,
    // the tab body below is the ONE flex-1 min-h-0 slot. Non-Messages tabs
    // get their own overflow-y-auto wrapper (plain content that can grow
    // long — partitions/config/consumer tables); the Messages tab instead
    // hands that slot straight to Timeline, which chains flex-1 min-h-0
    // down to MessageList's own scroller — that scroller must be the ONLY
    // one on this tab.
    <div className="flex h-full flex-col gap-4">
      <div className="flex flex-wrap items-center gap-x-3 gap-y-1">
        <h1 className="flex items-center gap-1.5 break-all font-mono text-lg font-semibold">
          {topic}
          <CopyButton text={topic} label={topic} />
        </h1>
        <StalenessChip asOf={detail.data?.as_of ?? null} refreshing={detail.isFetching} failed={detail.isError} />
        {detail.data?.authorized_operations && (
          <div className="min-w-0 flex-1 basis-48">
            <AccessOps on="topic" operations={detail.data.authorized_operations} />
          </div>
        )}
        {lastPublished && <PublishedNotice published={lastPublished} onExpire={forgetLastPublished} />}
        {detail.data && connection?.actions.publish && (
          <button
            type="button"
            onClick={() => setPublishing({})}
            className="ml-auto rounded border border-line-strong px-3 py-1 text-sm hover:bg-raised"
          >
            Publish
          </button>
        )}
      </div>
      {publishing && (
        <PublishDialog
          cluster={cluster}
          topic={topic}
          prefill={publishing.prefill}
          onClose={() => setPublishing(null)}
          onPublished={(published) => {
            setPublishing(null)
            setLastPublished(published)
          }}
        />
      )}
      <div role="tablist" className="flex gap-1 border-b border-line">
        {TABS.map((t) => (
          <button
            key={t}
            role="tab"
            aria-selected={t === tab}
            onClick={() => setTab(t)}
            className={`px-3 py-1.5 text-sm ${
              t === tab
                ? 'border-b-2 border-ink font-medium'
                : 'text-zinc-500 hover:text-zinc-800 dark:hover:text-zinc-300'
            }`}
          >
            {t}
          </button>
        ))}
      </div>
      <div className="min-h-0 flex-1">
        {tab === 'Messages' && (
          <Timeline
            cluster={cluster}
            topic={topic}
            partitionIds={detail.data?.partitions.map((p) => p.id)}
            onRepublish={connection?.actions.publish ? republish : undefined}
          />
        )}
        {tab === 'Partitions' && (
          <div className="h-full overflow-y-auto">
            <Panel
              title={`${detail.data?.partitions.length ?? 0} partitions`}
              error={detail.error}
              loading={detail.isPending}
              hasData={detail.data !== undefined}
            >
              <table className="w-full text-left text-sm">
                <thead className="text-xs text-zinc-500">
                  <tr><th className="py-1">id</th><th>leader</th><th>replicas</th><th>ISR</th><th>start</th><th>end</th><th>health</th></tr>
                </thead>
                <tbody className="font-mono">
                  {detail.data?.partitions.map((p) => (
                    <tr key={p.id} data-testid="partition-row" className="border-t border-line-faint">
                      <td className="py-1">{p.id}</td>
                      <td>{p.leader}</td>
                      <td>{p.replicas.join(', ')}</td>
                      <td>{p.isr.join(', ')}</td>
                      <td>{p.start_offset}</td>
                      <td>{p.end_offset}</td>
                      <td>
                        {p.isr.length < p.replicas.length
                          ? <span className="text-red-600 dark:text-red-400">under-replicated</span>
                          : <span className="text-emerald-600 dark:text-emerald-400">ok</span>}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </Panel>
          </div>
        )}
        {tab === 'Activity' && (
          <div className="h-full overflow-y-auto">
            <ConsumersTab cluster={cluster} topic={topic} />
          </div>
        )}
        {tab === 'Config' && (
          <div className="h-full overflow-y-auto">
            <ConfigTab data={detail.data} error={detail.error} loading={detail.isPending} />
          </div>
        )}
      </div>
    </div>
  )
}

export function TopicDetailPage() {
  const { cluster, topic } = useParams({ from: '/c/$cluster/topics/$topic' })
  return <TopicDetailView cluster={cluster} topic={topic} />
}
