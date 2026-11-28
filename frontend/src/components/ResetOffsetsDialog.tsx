import { useEffect, useState } from 'react'
import { keepPreviousData, useMutation, useQuery } from '@tanstack/react-query'
import { previewReset, resetOffsets } from '../api/client'
import type { ClusterActions, ResetOffset, ResetPreview } from '../api/types'
import { CopyButton } from './CopyButton'
import { ConfirmButton } from './ConfirmButton'
import { DialogTitle } from './DialogTitle'
import { DateTimePicker } from './DateTimePicker'
import { type Connection, type ResetTarget, clientProperties, resetOffsetsCommand, resetOffsetsCsv } from '../lib/kafkaCli'
import { useCliFlavour } from '../lib/cliFlavour'
import { CliFlavourToggle } from './CliFlavourToggle'

type Kind = ResetTarget['to']
// What the preview is asked for: a CLI-expressible target, or "where the
// group is now" — the offset option before a number is typed, so the rows
// are there to edit at once.
type PreviewTarget = ResetTarget | { to: 'committed' }

const KINDS: { kind: Kind; label: string }[] = [
  { kind: 'earliest', label: 'the earliest offset' },
  { kind: 'latest', label: 'the latest offset' },
  { kind: 'offset', label: 'a given offset' },
  { kind: 'timestamp', label: 'a given instant' },
]

// Moves a group's committed offsets in two steps: a preview that states
// where every partition would go, kept current as the options change, then
// a reset that applies EXACTLY the numbers on screen. The preview is a query
// keyed on what is asked for, so the button can never apply positions the
// user is no longer looking at; with "a given offset" every target cell can
// be overwritten by hand, and an option change throws those edits away with
// the rows they belonged to. The matching kafka-cli command is always shown: it is the only option
// on a cluster that has not opted into edits (which gets no reset button at
// all), and the audit trail on one that has. Hand-edited targets have no
// single flag, so the command then reads them from a CSV shown beside it.
export function ResetOffsetsDialog({ cluster, group, topics, connection, onClose, onDone }: {
  cluster: string
  group: string
  topics: string[]
  connection: (Connection & { actions: ClusterActions }) | undefined
  onClose: () => void
  onDone: () => void
}) {
  const [kind, setKind] = useState<Kind>('earliest')
  const [offsetText, setOffsetText] = useState('')
  const [msText, setMsText] = useState('')
  const [topic, setTopic] = useState<string | null>(null)
  const [edits, setEdits] = useState<Record<string, string>>({})
  const flavour = useCliFlavour()

  // Typed numbers settle before they are previewed; a click is immediate.
  const offset = Number.parseInt(useDebounced(offsetText), 10)
  const ms = Number.parseInt(useDebounced(msText), 10)
  const target: PreviewTarget | null =
    kind === 'earliest' ? { to: 'earliest' }
    : kind === 'latest' ? { to: 'latest' }
    : kind === 'offset' ? (Number.isFinite(offset) ? { to: 'offset', offset } : { to: 'committed' })
    : Number.isFinite(ms) ? { to: 'timestamp', timestamp_ms: ms } : null

  const previewQuery = useQuery({
    queryKey: ['reset-preview', cluster, group, target, topic],
    queryFn: ({ signal }) => previewReset(cluster, group, { ...target!, topic }, signal),
    enabled: target !== null,
    // The rows stay while the next preview loads (marked "previewing…");
    // the apply button waits for it, so stale rows can never be applied.
    placeholderData: keepPreviousData,
  })
  const preview: ResetPreview | null = previewQuery.data ?? null
  const rows = (preview?.rows ?? []).map((r) => {
    const typed = edits[`${r.topic}/${r.partition}`]
    return { ...r, edited: typed !== undefined, target: typed === undefined ? r.target : Number.parseInt(typed, 10) }
  })
  const offsets: ResetOffset[] = rows.map((r) => ({ topic: r.topic, partition: r.partition, offset: r.target }))
  const edited = rows.some((r) => r.edited)
  const apply = useMutation({
    mutationFn: (o: ResetOffset[]) => resetOffsets(cluster, group, o),
    onSuccess: onDone,
  })
  const change = <T,>(set: (v: T) => void) => (v: T) => {
    apply.reset()
    setEdits({})
    set(v)
  }

  // Nothing to apply while the targets are just the committed positions.
  const moves = target !== null && (target.to !== 'committed' || edited)
  const canApply =
    moves && preview !== null && preview.blocked === null && !previewQuery.isFetching && !apply.isPending
    && rows.every((r) => Number.isFinite(r.target))
  const command = connection && target && moves
    ? resetOffsetsCommand(connection, group, topic, edited ? { to: 'file', file: 'reset.csv' } : (target as ResetTarget), flavour)
    : null

  return (
    <div className="fixed inset-0 z-50 flex items-start justify-center bg-black/40 py-24" onClick={onClose}>
      <div
        role="dialog"
        aria-label="reset offsets"
        className="flex max-h-[calc(100vh-12rem)] w-[52rem] max-w-[calc(100vw-2rem)] flex-col gap-4 rounded-lg border border-zinc-200 bg-white p-4 text-sm shadow-xl dark:border-zinc-700 dark:bg-zinc-950"
        onClick={(e) => e.stopPropagation()}
        onKeyDown={(e) => { if (e.key === 'Escape') onClose() }}
      >
        <div className="shrink-0 space-y-4">
          <DialogTitle onClose={onClose}>
            Reset offsets of <span className="font-mono">{group}</span>
          </DialogTitle>
          <p className="rounded border border-amber-300 bg-amber-50 px-3 py-2 text-amber-800 dark:border-amber-700 dark:bg-amber-950 dark:text-amber-200">
            Stop every member of this group first: a live consumer commits its own position and the broker refuses to move it.
          </p>
          <fieldset className="grid grid-cols-2 gap-x-6 gap-y-2">
            <legend className="mb-1 text-xs text-zinc-500">move to</legend>
            {KINDS.map(({ kind: k, label }) => (
              <div key={k} data-option={k} className="flex h-8 items-center gap-2">
                <label className="flex items-center gap-2">
                  <input type="radio" name="reset-kind" checked={kind === k} onChange={() => change(setKind)(k)} />
                  {label}
                </label>
                {k === 'offset' && kind === 'offset' && (
                  <input
                    aria-label="offset"
                    inputMode="numeric"
                    value={offsetText}
                    onChange={(e) => change(setOffsetText)(e.target.value)}
                    className="w-32 rounded border border-zinc-300 bg-transparent px-2 py-1 font-mono dark:border-zinc-700"
                  />
                )}
                {k === 'timestamp' && kind === 'timestamp' && (
                  <DateTimePicker
                    valueMs={Number.isFinite(ms) ? ms : null}
                    onChange={(v) => change(setMsText)(String(v))}
                    ariaLabel="pick instant"
                    textValue={msText}
                    onTextChange={change(setMsText)}
                    textTestId="reset-timestamp-input"
                    textAriaLabel="instant (epoch ms)"
                    textPlaceholder="epoch ms"
                  />
                )}
              </div>
            ))}
          </fieldset>
          <label className="flex items-center gap-2">
            <span className="text-zinc-500">topic</span>
            <select
              aria-label="topic"
              value={topic ?? ''}
              onChange={(e) => change(setTopic)(e.target.value === '' ? null : e.target.value)}
              className="rounded border border-zinc-300 bg-transparent px-2 py-1 font-mono dark:border-zinc-700"
            >
              <option value="">all topics</option>
              {topics.map((t) => <option key={t} value={t}>{t}</option>)}
            </select>
          </label>
          {connection?.actions.reset_offsets && (
            <div data-testid="reset-actions">
              <ConfirmButton
                key={offsets.map((o) => `${o.topic}/${o.partition}=${o.offset}`).join(',')}
                label="Reset offsets"
                confirmLabel={`Confirm: reset ${rows.length} partition${rows.length === 1 ? '' : 's'}`}
                disabled={!canApply}
                onConfirm={() => apply.mutate(offsets)}
              />
            </div>
          )}
          {previewQuery.error && <p className="text-red-600 dark:text-red-400">{previewQuery.error.message}</p>}
          {apply.error && <p className="text-red-600 dark:text-red-400">{apply.error.message}</p>}
          {preview && (
            <>
              {connection?.actions.reset_offsets && preview.blocked && <p className="text-amber-700 dark:text-amber-300">{preview.blocked}</p>}
              <div className="mb-1 flex items-center gap-2 text-xs text-zinc-500">
                preview
                {previewQuery.isFetching && <span>previewing…</span>}
              </div>
              <div data-testid="reset-preview" className="max-h-48 overflow-y-auto">
                <table className="w-full table-fixed break-all text-left font-mono">
                  <thead className="sticky top-0 bg-white text-xs text-zinc-500 dark:bg-zinc-950">
                    <tr>
                      <th className="py-1">topic</th>
                      <th className="w-20">partition</th>
                      <th className="w-28">committed</th>
                      <th className="w-28">target</th>
                    </tr>
                  </thead>
                  <tbody>
                    {rows.map((r) => (
                      <tr key={`${r.topic}-${r.partition}`} data-testid="reset-row" className="border-t border-zinc-100 dark:border-zinc-800">
                        <td className="py-1">{r.topic}</td>
                        <td>{r.partition}</td>
                        <td>{r.committed}</td>
                        <td data-testid="reset-target">
                          {kind !== 'offset' ? (
                            <span className={r.target === r.committed ? 'text-zinc-400' : 'font-semibold'}>{r.target}</span>
                          ) : (
                            <label className="flex items-center gap-1">
                              <PencilIcon />
                              <input
                                aria-label={`target of ${r.topic}/${r.partition}`}
                                inputMode="numeric"
                                value={edits[`${r.topic}/${r.partition}`] ?? String(r.target)}
                                onChange={(e) => { apply.reset(); setEdits({ ...edits, [`${r.topic}/${r.partition}`]: e.target.value }) }}
                                className={`w-full rounded border bg-transparent px-1 ${
                                  !Number.isFinite(r.target) ? 'border-red-400 text-red-600 dark:text-red-400'
                                  : r.edited ? 'border-amber-400 font-semibold text-amber-700 dark:text-amber-300'
                                  : r.target === r.committed ? 'border-transparent text-zinc-400' : 'border-transparent font-semibold'
                                }`}
                              />
                            </label>
                          )}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </>
          )}
        </div>
        <div className="min-h-0 overflow-y-auto">
          <div className="mb-1 flex items-center gap-1.5 text-xs text-zinc-500">
            kafka-cli command
            {command && <CopyButton text={command} label="kafka-cli command" />}
            <span className="ml-auto"><CliFlavourToggle /></span>
          </div>
          <pre data-testid="cli-command" className="whitespace-pre-wrap break-all rounded bg-zinc-100 p-2 font-mono text-xs dark:bg-zinc-900">
            {command ?? (connection ? 'type an offset above, or edit a target in the preview' : 'connection details not loaded yet')}
          </pre>
          {edited && (
            <>
              <div className="mb-1 mt-2 flex items-center gap-1.5 text-xs text-zinc-500">
                reset.csv
                <CopyButton text={resetOffsetsCsv(offsets)} label="reset.csv" />
              </div>
              <pre data-testid="cli-csv" className="whitespace-pre-wrap break-all rounded bg-zinc-100 p-2 font-mono text-xs dark:bg-zinc-900">
                {resetOffsetsCsv(offsets)}
              </pre>
            </>
          )}
          {connection?.sasl && (
            <>
              <div className="mb-1 mt-2 flex items-center gap-1.5 text-xs text-zinc-500">
                client.properties
                <CopyButton text={clientProperties(connection.sasl)} label="client.properties" />
                <span>— fill in the credentials; Arne never writes them out</span>
              </div>
              <pre data-testid="cli-properties" className="whitespace-pre-wrap break-all rounded bg-zinc-100 p-2 font-mono text-xs dark:bg-zinc-900">
                {clientProperties(connection.sasl)}
              </pre>
            </>
          )}
        </div>
      </div>
    </div>
  )
}

function PencilIcon() {
  return (
    <svg viewBox="0 0 16 16" width="12" height="12" className="shrink-0 text-zinc-400 dark:text-zinc-500">
      <title>editable per partition</title>
      <path d="M3 13l.8-3.2L10.5 3.1a1.2 1.2 0 0 1 1.7 0l.7.7a1.2 1.2 0 0 1 0 1.7L6.2 12.2 3 13z" fill="none" stroke="currentColor" strokeWidth="1.2" strokeLinejoin="round" />
    </svg>
  )
}

function useDebounced(value: string, delayMs = 400): string {
  const [settled, setSettled] = useState(value)
  useEffect(() => {
    const t = setTimeout(() => setSettled(value), delayMs)
    return () => clearTimeout(t)
  }, [value, delayMs])
  return settled
}
