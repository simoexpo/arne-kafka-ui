import { useState } from 'react'
import { useMutation, useQuery } from '@tanstack/react-query'
import { publishCheck, publishMessages } from '../api/client'
import type { NewMessage, Partitioner, Published } from '../api/types'
import { headerLines, parseHeaderLines } from '../lib/headerLines'
import { DialogTitle } from './DialogTitle'
import { ConfirmButton } from './ConfirmButton'

type Mode = 'single' | 'list'

// Publishes on an editable topic: one message from a form, or a JSON list.
// Only reachable on a cluster that opted into edits, and the topic is checked
// first — one whose subject holds a schema gets the reason and no way to
// send. A publish that delivered everything is handed to `onPublished`; one
// that did not stays here and says which messages failed.
export function PublishDialog({ cluster, topic, onClose, onPublished, prefill }: {
  cluster: string
  topic: string
  onClose: () => void
  onPublished: (published: Published[]) => void
  prefill?: NewMessage
}) {
  const check = useQuery({ queryKey: ['publish-check', cluster, topic], queryFn: ({ signal }) => publishCheck(cluster, topic, signal) })
  const [mode, setMode] = useState<Mode>('single')
  const [key, setKey] = useState(prefill?.key ?? '')
  const [value, setValue] = useState(prefill?.value ?? '')
  const [tombstone, setTombstone] = useState(prefill !== undefined && prefill.value === null)
  const [headersText, setHeadersText] = useState(headerLines(prefill?.headers ?? []))
  const [partitionText, setPartitionText] = useState(prefill?.partition?.toString() ?? '')
  const [partitioner, setPartitioner] = useState<Partitioner>('java')
  const [listText, setListText] = useState('[\n  { "key": null, "value": "" }\n]')

  const parsed: { messages: NewMessage[]; error: string | null } =
    mode === 'single' ? singleMessage(key, value, tombstone, headersText, partitionText) : parseList(listText)

  const send = useMutation({
    mutationFn: (messages: NewMessage[]) => publishMessages(cluster, topic, messages, partitioner),
    onSuccess: ({ published }) => {
      if (published.every((outcome) => outcome.error === null)) onPublished(published)
    },
  })
  const blocked = check.data?.blocked ?? null
  const canPublish =
    check.data !== undefined && blocked === null && parsed.error === null && parsed.messages.length > 0 && !send.isPending
  const field = 'w-full rounded border border-line-strong bg-transparent px-2 py-1 font-mono'

  return (
    <div className="fixed inset-0 z-50 flex items-start justify-center bg-black/40 py-12" onClick={onClose}>
      <div
        role="dialog"
        aria-label="publish messages"
        className="flex max-h-[calc(100vh-6rem)] w-[56rem] max-w-[calc(100vw-2rem)] flex-col gap-4 rounded-lg border border-line bg-page p-4 text-sm shadow-xl"
        onClick={(e) => e.stopPropagation()}
        onKeyDown={(e) => { if (e.key === 'Escape') onClose() }}
      >
        <div className="shrink-0 space-y-4">
          <DialogTitle onClose={onClose}>
            Publish on <span className="font-mono">{topic}</span>
          </DialogTitle>
          {check.error && <p className="text-red-600 dark:text-red-400">{check.error.message}</p>}
          {blocked && <p className="text-amber-700 dark:text-amber-300">{blocked}</p>}
          <div className="flex gap-4">
            {(['single', 'list'] as const).map((m) => (
              <label key={m} className="flex items-center gap-2">
                <input type="radio" name="publish-mode" checked={mode === m} onChange={() => { setMode(m); send.reset() }} />
                {m === 'single' ? 'one message' : 'a list'}
              </label>
            ))}
          </div>
        </div>
        <div className="min-h-0 space-y-4 overflow-y-auto">
          {mode === 'single' ? (
            <div className="space-y-2">
              <label className="block">
                <span className="text-xs text-zinc-500">key</span>
                <input aria-label="key" value={key} onChange={(e) => setKey(e.target.value)} placeholder="none" className={field} />
              </label>
              <label className="block">
                <span className="text-xs text-zinc-500">value</span>
                <textarea aria-label="value" value={value} disabled={tombstone} onChange={(e) => setValue(e.target.value)} rows={5} className={field} />
              </label>
              <label className="flex items-center gap-2">
                <input type="checkbox" checked={tombstone} onChange={(e) => setTombstone(e.target.checked)} />
                tombstone (null value)
              </label>
              <label className="block">
                <span className="text-xs text-zinc-500">headers, one key=value per line</span>
                <textarea aria-label="headers" value={headersText} onChange={(e) => setHeadersText(e.target.value)} rows={2} className={field} />
              </label>
              <label className="block">
                <span className="text-xs text-zinc-500">partition</span>
                <input aria-label="partition" inputMode="numeric" value={partitionText} onChange={(e) => setPartitionText(e.target.value)} placeholder="let the partitioner choose" className={field} />
              </label>
            </div>
          ) : (
            <label className="block">
              <span className="text-xs text-zinc-500">messages (JSON array): key, value, headers, partition per item; an object value is sent as JSON</span>
              <textarea aria-label="messages (JSON array)" value={listText} onChange={(e) => setListText(e.target.value)} rows={10} className={field} />
            </label>
          )}
          <label className="block">
            <span className="text-xs text-zinc-500">without a partition, a keyed message is placed as this client would</span>
            <select aria-label="partitioner" value={partitioner} onChange={(e) => setPartitioner(e.target.value as Partitioner)} className={field}>
              <option value="java">Java client (murmur2)</option>
              <option value="librdkafka">librdkafka (crc32)</option>
            </select>
          </label>
          {parsed.error && <p className="text-red-600 dark:text-red-400">{parsed.error}</p>}
          <div className="flex items-center gap-2">
            <ConfirmButton
              label="Publish"
              confirmLabel={`Confirm: publish ${parsed.messages.length} message${parsed.messages.length === 1 ? '' : 's'}`}
              disabled={!canPublish}
              onConfirm={() => send.mutate(parsed.messages)}
            />
          </div>
          {send.error && <p className="text-red-600 dark:text-red-400">{send.error.message}</p>}
          {send.data && (
            <ul className="space-y-1 font-mono text-xs">
              {send.data.published.map((p, i) => <Outcome key={i} index={i} outcome={p} />)}
            </ul>
          )}
        </div>
      </div>
    </div>
  )
}

function Outcome({ index, outcome }: { index: number; outcome: Published }) {
  return (
    <li data-testid={`published-${index}`} className={outcome.error ? 'text-red-600 dark:text-red-400' : ''}>
      #{index + 1}{' '}
      {outcome.error ?? `partition ${outcome.partition} · offset ${outcome.offset}`}
    </li>
  )
}

function singleMessage(key: string, value: string, tombstone: boolean, headersText: string, partitionText: string) {
  const { headers, error } = parseHeaderLines(headersText)
  if (error !== null) return { messages: [], error }
  let partition: number | null = null
  if (partitionText.trim() !== '') {
    partition = Number(partitionText)
    if (!Number.isInteger(partition) || partition < 0) return { messages: [], error: 'partition must be a whole number' }
  }
  if (!tombstone && value === '') return { messages: [], error: null }
  return { messages: [{ key: key === '' ? null : key, value: tombstone ? null : value, headers, partition }], error: null }
}

function parseList(text: string): { messages: NewMessage[]; error: string | null } {
  let items: unknown
  try {
    items = JSON.parse(text)
  } catch (e) {
    return { messages: [], error: `not valid JSON: ${(e as Error).message}` }
  }
  if (!Array.isArray(items)) return { messages: [], error: 'must be a JSON array of messages' }
  const messages: NewMessage[] = []
  for (const [i, item] of items.entries()) {
    if (typeof item !== 'object' || item === null || Array.isArray(item)) return { messages: [], error: `item ${i + 1} is not an object` }
    const m = item as Record<string, unknown>
    const value = m.value === undefined || m.value === null ? null : typeof m.value === 'string' ? m.value : JSON.stringify(m.value)
    const key = m.key === undefined || m.key === null ? null : typeof m.key === 'string' ? m.key : JSON.stringify(m.key)
    const headers = Array.isArray(m.headers)
      ? (m.headers as unknown[]).map((h) => {
          const hh = h as Record<string, unknown>
          return { key: String(hh?.key ?? ''), value: String(hh?.value ?? '') }
        })
      : []
    const partition = m.partition === undefined || m.partition === null ? null : Number(m.partition)
    if (partition !== null && !Number.isInteger(partition)) return { messages: [], error: `item ${i + 1}: partition must be a whole number` }
    messages.push({ key, value, headers, partition })
  }
  return { messages, error: null }
}
