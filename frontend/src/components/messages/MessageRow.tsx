import type { KeyboardEvent } from 'react'
import type { MessageOut } from '../../api/types'
import { formatTimestamp } from '../../lib/format'
import type { PositionColumn } from '../../lib/positionColumn'
import { republishable } from '../../lib/republish'
import { useTimeDisplayMode } from '../../lib/timeDisplayMode'
import { EncodingBadge } from './EncodingBadge'
import { PayloadView } from './PayloadView'
import { PILL_SHAPE } from './pillShape'

function Spacer({ chars }: { chars: number }) {
  if (chars <= 0) return null
  return <span aria-hidden="true" className="inline-block" style={{ width: `${chars}ch` }} />
}

export function MessageRow({
  message,
  tsInverted = false,
  isJumpTarget = false,
  expanded,
  onToggle,
  cluster,
  onRepublish,
  positionColumn,
}: {
  message: MessageOut
  tsInverted?: boolean
  isJumpTarget?: boolean
  // Enables the schema-id link in the payload headings; optional so
  // router-less renders (tests) stay plain text.
  cluster?: string
  // Fix: expansion state survives virtualization, owned by identity — this
  // used to be local `useState`, which a virtualized row scrolled out of the
  // renderer's overscan (routine, not exotic) loses on unmount: the row
  // silently un-expanded, and the count Timeline kept of open inspections
  // leaked by one forever (recoverable only via an unrelated explicit pill/
  // toggle click, with no visible reason why). MessageRow is now a fully
  // CONTROLLED component — Timeline (via MessageList) owns the actual
  // expanded/collapsed truth, keyed by (partition, offset) identity, so a
  // remounted row simply re-derives the same answer from that owner instead
  // of starting over.
  expanded: boolean
  onToggle: () => void
  onRepublish?: (message: MessageOut) => void
  positionColumn?: PositionColumn
}) {
  const timeDisplayMode = useTimeDisplayMode()
  const ts = message.timestamp_ms === null ? '—' : formatTimestamp(message.timestamp_ms, timeDisplayMode)
  const preview = message.value === null ? '∅ null' : message.value.text.replaceAll('\n', ' ')
  const isError = message.value?.encoding === 'decode_error'
  const refusal = onRepublish ? republishable(message).refusal : null
  // The row is the sole affordance for opening/closing a message's
  // inspection view, so it must be keyboard-operable like any other
  // control. The whole row can't be the ARIA control: role="button"
  // forbids the interactive descendants the expanded content renders (copy
  // buttons, JSON <details>/<summary>), and role="group" doesn't support
  // aria-expanded. So the disclosure control is the HEADER LINE — it never
  // contains an interactive descendant, so it's a valid role="button" with
  // tabIndex, aria-expanded and Enter/Space activation; the outer div
  // keeps plain click-to-toggle as a mouse convenience with no ARIA claims
  // of its own. The `e.target !== e.currentTarget` guard below stops this
  // handler from acting on a descendant's keydown bubbling up to it — but
  // each nested control in the expanded content also needs its OWN
  // stopPropagation (CopyButton's click handler; JsonView's <summary>
  // click handler) to stop what Enter/Space activation on IT dispatches
  // from reaching the outer div's `onClick`. Both guards are needed;
  // neither one alone is enough.
  const handleKeyDown = (e: KeyboardEvent<HTMLDivElement>) => {
    if (e.target !== e.currentTarget) return
    if (e.key === 'Enter' || e.key === ' ') {
      e.preventDefault()
      onToggle()
    }
  }
  return (
    <div
      data-testid="message-row"
      onClick={onToggle}
      className={`cursor-pointer border-b border-line-faint px-2 py-1.5 font-mono text-sm ${
        isJumpTarget
          ? 'bg-emerald-50 hover:bg-emerald-100 dark:bg-emerald-950/40 dark:hover:bg-emerald-950/60'
          : 'hover:bg-raised/70'
      }`}
    >
      <div
        data-testid="message-row-toggle"
        role="button"
        tabIndex={0}
        aria-expanded={expanded}
        onKeyDown={handleKeyDown}
        className="flex items-center gap-3"
      >
        {isJumpTarget && (
          <span
            data-testid="jump-target"
            role="img"
            aria-label="jump target"
            title={`Jump target: p${message.partition}·${message.offset}`}
            className="h-1.5 w-1.5 shrink-0 rounded-full bg-emerald-500"
          />
        )}
        <span className="whitespace-nowrap text-zinc-500">{ts}</span>
        {tsInverted && (
          <svg
            data-testid="ts-inversion"
            role="img"
            viewBox="0 0 16 16"
            fill="currentColor"
            className="h-3.5 w-3.5 shrink-0 text-amber-500"
          >
            <title>
              Out-of-order timestamp: newer than the message above it. Messages in
              the same partition keep their same-partition order (by offset), even
              when producer timestamps disagree.
            </title>
            <path d="M8 1.5 15 14H1L8 1.5Zm0 4.5a.75.75 0 0 0-.75.75v3a.75.75 0 0 0 1.5 0v-3A.75.75 0 0 0 8 6Zm0 6a1 1 0 1 0 0 2 1 1 0 0 0 0-2Z" />
          </svg>
        )}
        {positionColumn?.reservesInversionSlot && !tsInverted && (
          <span data-testid="ts-inversion-slot" aria-hidden="true" className="h-3.5 w-3.5 shrink-0" />
        )}
        <span className="whitespace-nowrap text-zinc-500">
          p
          <Spacer chars={(positionColumn?.partitionDigits ?? 0) - String(message.partition).length} />
          {message.partition}·
          <Spacer chars={(positionColumn?.offsetDigits ?? 0) - String(message.offset).length} />
          {message.offset}
        </span>
        <span className="max-w-40 truncate">{message.key?.text ?? '∅'}</span>
        <span className={`min-w-0 flex-1 truncate ${isError ? 'text-red-600 dark:text-red-400' : ''}`}>
          {isError ? message.value?.error : preview}
        </span>
        {message.value && <EncodingBadge encoding={message.value.encoding} />}
      </div>
      {expanded && (
        <div className="mt-2 grid cursor-default grid-cols-1 gap-3 md:grid-cols-2" onClick={(e) => e.stopPropagation()}>
          {/* Headers live under the key (owner ruling 2026-08-17): the key
              is usually far shorter than the value, so its column had dead
              space exactly where the headers fit. */}
          <div data-testid="key-column" className="space-y-3">
            <PayloadView payload={message.key} label="key" cluster={cluster} />
            <div>
              <div className="mb-1 text-zinc-500">headers</div>
              {/* Same future-proofing as PayloadView's body: capped height,
                  scrollbars only on overflow, long pairs scroll sideways. */}
              <div data-testid="headers-scroll" className="max-h-80 overflow-auto whitespace-nowrap">
                {message.headers.length === 0 && <span className="text-zinc-400">no headers</span>}
                {message.headers.map((h, i) => (
                  <div key={i}>
                    <span className="text-sky-800 dark:text-sky-300">{h.key}</span>
                    <span className="text-zinc-400">: </span>
                    {h.value}
                  </div>
                ))}
              </div>
            </div>
          </div>
          <PayloadView
            payload={message.value}
            label="value"
            cluster={cluster}
            action={
              onRepublish && (
                <button
                  type="button"
                  disabled={refusal !== null}
                  title={refusal ?? undefined}
                  onClick={() => onRepublish(message)}
                  className={`${PILL_SHAPE} border-amber-300 text-amber-700 hover:bg-amber-50 disabled:border-dashed disabled:border-line-strong disabled:text-zinc-500 disabled:hover:bg-transparent dark:border-amber-800 dark:text-amber-300 dark:hover:bg-amber-950`}
                >
                  republish
                </button>
              )
            }
          />
        </div>
      )}
    </div>
  )
}
