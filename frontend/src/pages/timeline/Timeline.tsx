import { useCallback, useEffect, useLayoutEffect, useReducer, useRef, useState } from 'react'
import type { TimelineDirection, TimelinePageParams } from '../../api/sse'
import type { MessageOut } from '../../api/types'
import { MessageList } from '../../components/messages/MessageList'
import type { MessageListHandle } from '../../components/messages/MessageList'
import { Panel } from '../../components/Panel'
import { describeError } from '../../api/errors'
import { afterReadingNextBatch, emptyFieldPathMemory } from '../../lib/fieldPaths'
import { NOTHING_COUNTED, afterCounting, afterDroppedWhilePaused, countOf } from '../../lib/timeline/messageCounter'
import { isBeingComposed, pageParamsUnder, parseFilterQuery } from '../../lib/filterQuery'
import { proposalsFor } from '../../lib/filterProposals'
import { formatWindowRange } from '../../lib/format'
import {
  edgesOf,
  emptySlidingWindow,
  insertLive,
  insertPage,
  narrowedTo as windowNarrowedTo,
  rowsWithOverlay,
  type InsertOutcome,
} from '../../lib/timelineStore'
import { useTimeDisplayMode } from '../../lib/timeDisplayMode'
import { afterReceiving, droppedCount, emptied, emptyLiveBuffer, narrowedTo } from '../../lib/timeline/liveBuffer'
import { NO_INSPECTIONS, afterToggling, lastOneClosed, onlyOfLoadedRows, type Inspections } from '../../lib/timeline/inspections'
import { planJump, planReread, type JumpTarget } from '../../lib/timeline/jumpPlan'
import type { AnchorContext, PauseReason } from '../../lib/timeline/model'
import { afterBatch, afterLanding, pageIssued, type PageInFlight } from '../../lib/timeline/pageInFlight'
import { nextPause, type PauseInput } from '../../lib/timeline/pauseMachine'
import { decideAfterStalePage, decidePostPage } from '../../lib/timeline/postPage'
import { classifyScroll, reachesOlderLoadPoint } from '../../lib/timeline/scrollZones'
import { stepSettling, type SettlingState } from '../../lib/timeline/settling'
import {
  EMPTY_WINDOW,
  afterLiveMessagesDropped,
  afterLoadingUnder,
  afterPageLanded,
  afterStalePageRejected,
  afterTrim,
  afterWindowDropped,
  edgeReached,
  holdsEveryMatchOf,
  type WindowKnowledge,
} from '../../lib/timeline/windowKnowledge'
import { NOTHING_SCANNED, afterPageEnded, continueScanLabel, withPageInFlight } from '../../lib/timeline/scanTotals'
import { useFallingEdge } from './useFallingEdge'
import { ContinueScanButton } from './ContinueScanButton'
import { FilterBar } from './FilterBar'
import { JumpControl } from './JumpControl'
import { useLiveTail } from './useLiveTail'
import { useShowDelay } from './useShowDelay'
import { useTimelinePage } from './useTimelinePage'
import { TimelineHeader } from './TimelineHeader'

// Uniform page size everywhere (owner ruling 2026-08-25, reverting the
// brief 300-row scroll pages): a page COSTS `limit × partitions` fetched
// records whatever its row count, so bigger pages were slower pages on a
// bandwidth-bound link. Small pages arrive fast; the load-ahead trigger and
// the warm fetch session are what make scrolling seamless.
const PAGE_LIMIT = 100
// ~20 auto-continues per gesture; the policy lives in
// lib/timeline/postPage.ts.
const ITERATION_CAP = 20
// Live-buffer cap while paused/detached.
const BUFFER_CAP = 500
// Settling normally resolves within a couple of scroll events; this caps a pathological non-settling case.
const MAX_SETTLE_ATTEMPTS = 10
// Owner ruling 2026-08-16 (sliding-window followups, "NEXT STEP"): a
// filtered scan that resolves in milliseconds (e.g. scroll-up after a
// timestamp jump with a filter active, re-scanning a range already mostly
// cached) flashed the progress row + Cancel button showing "scanned 0 · 0
// matches" — the intended machinery (real progress, cancellable) surfacing
// with zero information content, gone before a human could read or act on
// it. Show-delaying the row this long means only a scan a human could
// plausibly WATCH ever renders it; totals/cancel behavior for a genuinely
// slow scan are unaffected — this only gates whether the row appears at
// all, never what it shows once it does.
const PROGRESS_SHOW_DELAY_MS = 400

type Direction = TimelineDirection

export function Timeline({
  cluster,
  topic,
  windowCap,
  partitionIds,
  onRepublish,
}: {
  cluster: string
  topic: string
  onRepublish?: (message: MessageOut) => void
  // Test-only override of the store's default 2000-row cap: production
  // code never passes this. It exists purely so the sliding-window property
  // walk and the window-cap-honesty tests can force top/bottom trims with a
  // handful of messages instead of needing to insert thousands of rows.
  windowCap?: number
  partitionIds?: number[]
}) {
  // The window lives in a ref because the tail and page callbacks need its
  // latest value synchronously; `bump` re-renders when it is replaced.
  // `Timeline` is remounted (via a key) whenever cluster/topic changes, so a
  // fresh window per mount is correct.
  const windowRef = useRef(emptySlidingWindow(windowCap))
  const messageCountRef = useRef(NOTHING_COUNTED)
  const insertLiveMessages = useCallback((messages: readonly MessageOut[]) => {
    messageCountRef.current = afterCounting(messageCountRef.current, messages)
    const inserted = insertLive(windowRef.current, messages)
    windowRef.current = inserted.window
    return inserted.outcome
  }, [])
  const [, bump] = useReducer((c: number) => c + 1, 0)
  // The store's edge cursor a given direction reads FROM next: 'back'
  // reads older rows, which live at the store's 'bottom' edge; 'forward'
  // reads newer rows, from the 'top' edge.
  const edgeCursorFor = (d: Direction) => edgesOf(windowRef.current)[d === 'back' ? 'bottom' : 'top']

  // `state.exhausted`/`state.loading`/`state.progress`/`state.error` are the
  // source of truth for the auto-continue effect below; pagination itself
  // (loadOlder/loadNewer/continueScan) reads the window's own `edgesOf`
  // exclusively — the just-landed page's own cursor reaches the store
  // directly via runPage's synchronous `onPageEnd` callback (see its
  // comment).
  const { loadPage, state, reset, cancel } = useTimelinePage(cluster, topic)
  const exhaustedRef = useRef(state.exhausted)
  exhaustedRef.current = state.exhausted

  // The live-tail predicate: starts as match-all, replaced immediately (no
  // debounce) whenever the debounced filter box settles — see applyFilter.
  const predicateRef = useRef(parseFilterQuery('').predicate)
  const windowKnowledgeRef = useRef<WindowKnowledge>(EMPTY_WINDOW)
  const anchorContextRef = useRef<AnchorContext>('default')

  // The page this component issued and has not yet decided what follows.
  // Null once that is decided, or when the page was abandoned. Its rows are
  // shown over the window as they arrive and enter it at once when it lands
  // (see `insertPage`: an anchor page seeds the opposite edge from all its
  // rows). Its match count is its own, not the progress event's: a short,
  // fast page may end without ever sending one.
  const pageInFlightRef = useRef<PageInFlight | null>(null)
  const iterationRef = useRef(0)
  const [continueDirection, setContinueDirection] = useState<Direction | null>(null)
  // Only ever added to with a page that already ENDED: see the page-end
  // effect and `withPageInFlight` at render, which together keep the page
  // currently in flight from being counted twice.
  const scanTotalsRef = useRef(NOTHING_SCANNED)
  // Whether a gesture (a user-issued page plus every
  // auto-continued empty page that follows it) is still running — as
  // opposed to `state.loading`, which is only true for the CURRENT page and
  // flips false/true at every page boundary. The show-delayed progress row
  // below (`scanRunning`) must gate on THIS, not on `state.loading`: a
  // multi-page scan whose individual pages each resolve in well under
  // PROGRESS_SHOW_DELAY_MS previously re-armed a fresh 400ms timer at every
  // page boundary and could run indefinitely without ever rendering
  // anything or offering Cancel. Set `true` at the top of every `runPage`
  // call; set `false` on every TERMINAL branch of the auto-continue effect
  // below (error, exhausted, matched-with-affordance, no next cursor,
  // iteration-cap) and in `handleCancelScan` — never on the relaunch
  // branch, which is the same gesture continuing.
  const [gestureRunning, setGestureRunning] = useState(false)

  // Viewport repositioning after a jump: 'now' lands looking at the top of
  // its new window. 'beginning'/'offset'/'timestamp' (owner ruling
  // 2026-08-15: the latter two were 'back'-anchored and top-landing before —
  // they now read forward from the target, same as 'beginning') land at the
  // start of their loaded window looking forward, so the bottom
  // (oldest-visible) edge — where the target itself sits — is what matters
  // there. Tracked separately from pageInFlightRef (which drives the
  // empty-page auto-continue) via its own `useFallingEdge` instance, since
  // the two concerns are independent and a jump's first page can itself be
  // an empty page that auto-continues further.
  const listRef = useRef<MessageListHandle>(null)
  const pendingScrollEdgeRef = useRef<'top' | 'bottom' | null>(null)
  // Why re-snapping is needed at all: setting `el.scrollTop` to land a jump
  // makes a real browser fire a genuine native 'scroll' event (jsdom does
  // not, which is why this once shipped untested). That echo arrives exactly
  // at the bottom, satisfies the bottom sentinel, and fires an unsolicited
  // loadOlder a moment after landing.
  //
  // Two cheaper fixes were tried and REFUTED by a real-browser probe, so do
  // not reach for them again: (1) swallow the next scroll event with a
  // one-shot flag — it can swallow a genuinely later, unrelated scroll;
  // (2) remember the exact scrollTop we set and match on it — the
  // virtualizer keeps measuring real row heights (ResizeObserver) for
  // several event cycles after landing, so scrollHeight moves under you
  // (measured: 3405 at arm time, 3768 by the first echo) and the value
  // never matches. Hence SETTLING, not a single value.
  const settlingRef = useRef<SettlingState | null>(null)
  const settleAttemptsRef = useRef(0)

  // Scroll anchoring: capture the row at index 0 before a forward batch (or
  // the last committed row before a back commit — see runPage's `onPageEnd`
  // for the capture site); after render, find that same row's new index and
  // adjust scrollTop by its offset delta. Anchoring to a row's IDENTITY, not
  // to a total-height delta: the delta approach ("added - removed") was tried
  // and is wrong the instant an insert also trims rows BELOW the viewport in
  // the same commit — routine at a small cap — because the trim shrinks total
  // height without moving anything the reader can see, so the two cancel
  // toward zero and the reader gets relocated anyway.
  const pendingAnchorRef = useRef<{ partition: number; offset: number; priorTop: number } | null>(null)

  // Owner-requested (2026-08-15): the row landed on by an offset jump gets a
  // highlighted marker (MessageRow's `isJumpTarget`) so the reader can find
  // it at a glance in the loaded window. Real state (not a ref): it only
  // ever changes on a jump or a filter settle — both already re-render via
  // other state/bump — and MessageList needs it on every render, not just
  // via an imperative escape hatch. Cleared (set back to null) by every
  // jump (including non-offset ones — see handleJump) and by a settled
  // filter change (see applyFilter), whether it re-reads the window or
  // narrows it in place.
  const [jumpTarget, setJumpTarget] = useState<{ partition: number; offset: number } | null>(null)

  // UTC/local display toggle (owner ruling 2026-08-15): purely re-renders
  // the header's zone label/time from the SAME loaded rows — see
  // `lib/timeDisplayMode`'s own comment. No refetch: nothing below reads
  // this to decide what to request, only how to format what's already here.
  //
  // Owner ruling (moved 2026-08-16): the rendered `TimeZoneToggle` control
  // itself now lives in THIS header (see the render below), next to the
  // window-range display it rewrites and the live/pause controls — it used
  // to sit in the sidebar (`layout/AppShell.tsx`), where its effect was
  // never actually visible. The global store this reads from is unchanged.
  const timeDisplayMode = useTimeDisplayMode()

  // Attached vs detached windows: the loaded window is
  // either ATTACHED to now (opened at latest, or forward-paginated until the
  // topic reported exhausted) or DETACHED (any historical jump — beginning,
  // offset, timestamp — or a filter settle that re-reads from the
  // 'beginning' anchor context). While detached, live tail messages never
  // merge into the list — they only ever buffer — so the rendered list can
  // never show live rows adjacent to a historical window with unloaded pages
  // between them. `attached` is real React state (the header renders from
  // it); `attachedRef` mirrors it for the tail SSE callback closure (that
  // effect only runs once, on [cluster, topic], same reason pauseReasonRef
  // is a ref rather than state).
  //
  // Starts FALSE (not true) and is ONLY ever flipped true inside runPage's
  // own SYNCHRONOUS `onPageEnd` callback (never a later `useEffect`), once
  // that page's own `insertPage` call has returned `outcome.attached: true`
  // — the store's own attachment truth (see that callback's comment on why
  // never `edgesOf(window).top === null`, which reads null for an unrelated reason
  // too) — never optimistically ahead of it. This is what makes the sliding
  // store's `insertLive` throw-on-detached precondition provably unreachable
  // from this component's own call pattern (see the tail effect's
  // `onMessage` handler below, and Timeline.test.tsx's "a live message
  // arriving between a jump-to-now click and its page landing buffers
  // instead of throwing"): a live message can only ever reach `insertLive`
  // while `attachedRef.current` is true, and `attachedRef.current` can only
  // ever become true in the same synchronous update where the store's own
  // attachment was just confirmed. Every jump (including 'now') therefore
  // sets `attached` false immediately (matching the store's own immediate
  // `emptySlidingWindow`) and lets this same confirmed-catch-up path bring it back to
  // true once the fresh anchor page actually lands — a live message arriving
  // in that gap simply buffers (safe), never throws.
  const [attached, setAttachedState] = useState(false)
  const attachedRef = useRef(false)
  const setAttached = useCallback((value: boolean) => {
    attachedRef.current = value
    setAttachedState(value)
  }, [])

  // pauseReasonRef is a ref (not state), mutated directly and paired with
  // `bump()`: the tail effect only runs once, on [cluster, topic], so state
  // would close over a stale value there.
  const pauseReasonRef = useRef<PauseReason>('none')
  const liveBufferRef = useRef(emptyLiveBuffer(BUFFER_CAP))

  // The rows open for inspection, by identity: a virtualized row that
  // unmounts has no state of its own to lose (see MessageRow's doc comment
  // for the bug this replaced). A ref, paired with `bump()` like
  // `pauseReasonRef` above: the tail routing reads it from inside a
  // mount-once effect and needs its value as of each message's arrival.
  const inspectionsRef = useRef<Inspections>(NO_INSPECTIONS)
  // Whether the viewport is CURRENTLY pinned at top, as of the last scroll
  // classification (handleScroll below) — closing the last inspection is a
  // click, not a scroll event, so it needs its own memory of "are we at the
  // top right now" rather than re-deriving it from an event that isn't
  // firing. Starts true: a freshly mounted, unscrolled list genuinely IS at
  // its top (scrollTop 0) before any 'scroll' event has ever fired.
  const pinnedTopRef = useRef(true)

  const drainLiveBuffer = useCallback(() => {
    const buffer = liveBufferRef.current
    const dropped = droppedCount(buffer)
    liveBufferRef.current = emptied(buffer)
    messageCountRef.current = afterDroppedWhilePaused(messageCountRef.current, dropped)
    if (dropped > 0) windowKnowledgeRef.current = afterLiveMessagesDropped(windowKnowledgeRef.current)
    return buffer.held
  }, [])

  const pauseInput = useCallback(
    (): PauseInput => ({
      pauseReason: pauseReasonRef.current,
      attached: attachedRef.current,
      inspecting: inspectionsRef.current.size > 0,
    }),
    [],
  )

  const closeInspectionsOfMissingRows = useCallback(() => {
    const before = inspectionsRef.current
    const stillOpen = onlyOfLoadedRows(before, windowRef.current.rows)
    inspectionsRef.current = stillOpen
    return { lastInspectionClosedAtTop: lastOneClosed(before, stillOpen) && pinnedTopRef.current }
  }, [])

  // The outcome is one mutation's own, never a cumulative total (see
  // InsertOutcome). A top trim means the window no longer includes the tail.
  const noteOutcome = useCallback(
    (outcome: InsertOutcome) => {
      windowKnowledgeRef.current = afterTrim(windowKnowledgeRef.current, outcome)
      if (outcome.trimmedTop > 0 && attachedRef.current) setAttached(false)

      const trimmed = outcome.trimmedTop > 0 || outcome.trimmedBottom > 0
      if (trimmed && closeInspectionsOfMissingRows().lastInspectionClosedAtTop) {
        const decision = nextPause(pauseInput(), 'lastInspectionClosed')
        if (decision.flush) {
          // Not flushBuffer: it depends on noteOutcome, so neither could be
          // declared before the other.
          const drained = drainLiveBuffer()
          if (drained.length > 0) noteOutcome(insertLiveMessages(drained))
        }
        pauseReasonRef.current = decision.pause
      }
    },
    [setAttached, closeInspectionsOfMissingRows, insertLiveMessages, drainLiveBuffer, pauseInput],
  )

  const flushBuffer = useCallback(() => {
    const drained = drainLiveBuffer()
    if (drained.length > 0) {
      noteOutcome(insertLiveMessages(drained))
    }
  }, [noteOutcome, insertLiveMessages, drainLiveBuffer])

  const resumeLiveAfterLastInspection = useCallback(() => {
    const decision = nextPause(pauseInput(), 'lastInspectionClosed')
    if (decision.flush) flushBuffer()
    pauseReasonRef.current = decision.pause
  }, [flushBuffer, pauseInput])

  // Closing the last open inspection while pinned at top resumes live, like
  // scrolling back to the top does; the decision itself is pauseMachine's
  // ('lastInspectionClosed'). Any other toggle only changes the set.
  const handleToggleExpand = useCallback(
    (partition: number, offset: number) => {
      inspectionsRef.current = afterToggling(inspectionsRef.current, partition, offset)
      if (inspectionsRef.current.size === 0 && pinnedTopRef.current) resumeLiveAfterLastInspection()
      bump()
    },
    [resumeLiveAfterLastInspection],
  )

  const underLoadedFilter = useCallback(
    (params: TimelinePageParams) => pageParamsUnder(windowKnowledgeRef.current.loadedUnder, params),
    [],
  )

  const runPage = useCallback(
    (
      direction: Direction,
      params: TimelinePageParams,
      opts: { resetIteration: boolean; resetGesture?: boolean; attach: boolean },
    ) => {
      setGestureRunning(true)
      if (opts.resetIteration) iterationRef.current = 0
      if (opts.resetGesture ?? opts.resetIteration) {
        scanTotalsRef.current = NOTHING_SCANNED
      }
      pageInFlightRef.current = pageIssued(direction, params.cursor, opts.attach)
      setContinueDirection(null)
      loadPage(
        params,
        (msgs: MessageOut[]) => {
          const page = pageInFlightRef.current
          if (page === null) return
          // Scroll anchoring, per BATCH: a forward scan's overlay (see
          // pendingAnchorRef's own comment, and the rowsWithOverlay merge
          // below) prepends each new batch above whatever the reader is
          // currently looking at, exactly like the final commit does —
          // without this, an intermediate overlay update would silently
          // relocate the reader the same way scroll anchoring fixes for the
          // commit itself. Capture the row CURRENTLY at the
          // top of the overlay (index 0 — see pendingAnchorRef's own
          // comment on why that index specifically) before adding this
          // batch; the layout effect below finds that same row's new index
          // once the batch has rendered and adjusts by the difference.
          // This ALSO covers the final trailing batch: `flush()` (see
          // useTimelinePage's own doc comment) always calls this callback
          // BEFORE `onPageEnd` fires, so there is no separate capture
          // needed at commit time — each batch's own capture chains into
          // the next, and the last one chains straight into the commit
          // (summing to the same total adjustment as anchoring once to the
          // original pre-scan top row would have, just incrementally).
          if (direction === 'forward') {
            const beforeRows = rowsWithOverlay(windowRef.current, page.rowsNotYetInTheWindow)
            if (beforeRows.length > 0) {
              const priorTop = listRef.current?.rowOffsetAt(0) ?? null
              if (priorTop !== null) {
                pendingAnchorRef.current = { partition: beforeRows[0].partition, offset: beforeRows[0].offset, priorTop }
              }
            }
          }
          pageInFlightRef.current = afterBatch(page, msgs)
          messageCountRef.current = afterCounting(messageCountRef.current, msgs)
          // No store COMMIT here: a page's rows are committed to the store
          // ATOMICALLY, once, by `onPageEnd` below via `insertPage` — the
          // store's own contract takes the full page's rows plus a single
          // start/continuation cursor pair, not a per-batch trickle (an
          // anchor bootstrap's opposite-side seed in particular needs every
          // row this page ever delivers, not just one batch's worth).
          //
          // Matches must still STREAM to the reader as
          // they arrive (product charter: "stream results"), even though
          // the store commit itself waits for page-end — `bump()` here
          // re-renders with the page in flight now holding more rows, and the
          // render-time `rows` below merges it over the committed store
          // via `rowsWithOverlay` (display-only, no store mutation).
          bump()
        },
        // Fires SYNCHRONOUSLY with `page_end` (see useTimelinePage's own doc
        // comment on why: a render-later commit, via a `useEffect` keyed on
        // `state.loading`, leaves ref-based DOM handles — e.g. the scroll
        // viewport reposition below — reading the store from BEFORE this
        // page's rows landed, for exactly one render. Committing here
        // instead means `windowRef.current.rows` already reflects this
        // page by the time ANY effect for this commit runs.) `exhausted`
        // itself isn't needed here — per the empty-page contract `cursor`
        // is null exactly when `exhausted` is true, and `insertPage` only
        // ever wants the cursor.
        (cursor) => {
          const page = pageInFlightRef.current
          if (page === null) return
          const rows = page.rowsNotYetInTheWindow
          pageInFlightRef.current = afterLanding(page)
          // Scroll anchoring is captured per-BATCH (see the `onMatches`
          // callback above, which always runs, via
          // `flush()`, before this callback does) — there is deliberately
          // no separate capture here: `flush()`'s own trailing call already
          // set `pendingAnchorRef` for this exact commit, and capturing
          // again here (against rows about to leave the page in flight)
          // would just re-derive the SAME "before" state a second time —
          // or, worse, the WRONG one, since the row this batch's own
          // capture chained from may no longer be at index 0 by the time
          // this callback runs (see `pendingAnchorRef`'s own comment).
          //
          // A 'back' page needs its own capture, HERE rather than per-batch
          // (see the back-anchoring comment below `pendingAnchorRef` for
          // why it is needed at all): a back page's rows rank OLDER, so both
          // its overlay batches and its commit append BELOW everything
          // already rendered — appending never moves an existing row, so
          // only the commit's own top TRIM can move the reader, and only the
          // commit knows whether one happened. The junction row is the LAST
          // committed row (the reader is at the bottom — that is what fired
          // `loadOlder` via `classifyScroll`'s `nearBottom` — and a back
          // commit only ever trims the TOP, so this row always survives).
          // Its rendered offset is read BEFORE
          // `insertPage` runs, since `rowOffsetAt` reports the LAST RENDER's
          // measurements and this page's commit has not rendered yet. Safe
          // against an already-rendered overlay for the same reason: those
          // rows sit below this one, so its own offset is identical either
          // way.
          let backAnchor: { partition: number; offset: number; priorTop: number } | null = null
          if (direction === 'back') {
            const committed = windowRef.current.rows
            const lastIndex = committed.length - 1
            const priorTop = lastIndex >= 0 ? listRef.current?.rowOffsetAt(lastIndex) ?? null : null
            if (priorTop !== null) {
              backAnchor = { partition: committed[lastIndex].partition, offset: committed[lastIndex].offset, priorTop }
            }
          }
          const inserted = insertPage(windowRef.current, rows, direction, page.startPositions, cursor, {
            attach: page.attachesIfAnchor,
          })
          windowRef.current = inserted.window
          const outcome = inserted.outcome
          // A CONCURRENT trim (typically a live insert)
          // can advance the same-side edge map PAST what this now-landing
          // page assumed when it was issued — the store detects this and
          // rejects the page wholesale (see its own doc comment) rather
          // than risk an interior hole. Nothing here landed: don't touch
          // detach/reattach — an ACCEPTED page is what re-earns those,
          // never a rejected one.
          if (outcome.rejectedStale) {
            // This REJECTED page's own SSE response may
            // still have reported `exhausted: true` to `useTimelinePage`'s
            // internal state (e.g. a genuinely-reached topic start that
            // arrived just as a concurrent trim invalidated it) — mark
            // this direction's exhausted flag untrustworthy UNCONDITIONALLY
            // here, not contingent on whether the retry below actually
            // fires, so that even a skipped retry (no fresh cursor to
            // offer) can't leave that stale `true` unguarded: it would
            // otherwise show a false "beginning of topic" caption or wrongly
            // gate further pagination.
            windowKnowledgeRef.current = afterStalePageRejected(windowKnowledgeRef.current, direction)
            // `resetIteration` stays false: the retry continues the same
            // gesture, and still spends one of its iterations.
            const retry = decideAfterStalePage({
              nextCursor: edgeCursorFor(direction),
              iteration: iterationRef.current,
              iterationCap: ITERATION_CAP,
            })
            if (retry === 'offer-continue') setContinueDirection(direction)
            else if (retry !== 'stop') {
              iterationRef.current += 1
              runPage(direction, underLoadedFilter({ direction, limit: PAGE_LIMIT, cursor: retry.cursor }), {
                resetIteration: false,
                attach: false,
              })
            }
            return
          }
          noteOutcome(outcome)
          // Arm the back-direction anchor only if this commit actually
          // trimmed above the reader — below the cap a back page moves
          // nothing (delta would be exactly 0 anyway) and the viewport must
          // be left strictly alone.
          if (backAnchor !== null && outcome.trimmedTop > 0) pendingAnchorRef.current = backAnchor
          // Gates on `outcome.attached` (the store's real attachment truth), never on `edgesOf(window).top === null` —
          // that reads null for an unrelated reason too (an incomplete top map, e.g. a zero-row anchor page),
          // which would wrongly call insertLive on a still-detached store (see its own throw precondition).
          if (!attachedRef.current && outcome.attached) {
            setAttached(true)
            const decision = nextPause(pauseInput(), 'reattached')
            if (decision.flush) flushBuffer()
            pauseReasonRef.current = decision.pause
          }
          bump()
          // A fresh page landing for this direction re-earns that side's
          // exhausted truth. Placed after `noteOutcome` so a same-page trim
          // on the OPPOSITE side (the only side a 'back'/'forward' page can
          // ever trim — see enforceCap) is never immediately un-set by this
          // line.
          windowKnowledgeRef.current = afterPageLanded(windowKnowledgeRef.current, direction)
        },
      )
    },
    [loadPage, noteOutcome, flushBuffer, setAttached, underLoadedFilter, pauseInput],
  )

  // Drops the loaded window wholesale: store, pending scroll anchor, jump
  // highlight, live buffer, stale-exhausted flags, both pagination
  // directions (reset() also kills any in-flight page), and UI attachment.
  // Both call sites, a filter change that re-reads (rereadWindow) and any jump
  // (handleJump) — discard the whole viewport, so they must stay in
  // lockstep. `nextJumpTarget` is the new window's jump highlight (only an
  // offset jump sets one; every other caller passes null).
  const resetWindow = useCallback(
    (nextJumpTarget: { partition: number; offset: number } | null) => {
      windowRef.current = emptySlidingWindow(windowRef.current.cap)
      messageCountRef.current = NOTHING_COUNTED
      pendingAnchorRef.current = null
      setJumpTarget(nextJumpTarget)
      liveBufferRef.current = emptied(liveBufferRef.current)
      windowKnowledgeRef.current = afterWindowDropped(windowKnowledgeRef.current)
      // The whole window is gone, and any open inspection with it: left
      // open, a row that can no longer be found or closed would pause live
      // forever. Mirrors what a trim does through noteOutcome.
      inspectionsRef.current = NO_INSPECTIONS
      reset()
      setAttached(false)
    },
    [reset, setAttached],
  )

  const rereadWindow = useCallback(() => {
    resetWindow(null)
    const plan = planReread(anchorContextRef.current, PAGE_LIMIT)
    runPage(plan.params.direction, underLoadedFilter(plan.params), { resetIteration: true, attach: plan.attach })
  }, [resetWindow, runPage, underLoadedFilter])

  const scanBelowLoadedWindow = useCallback(() => {
    const beginningReached = edgeReached(windowKnowledgeRef.current, 'back', exhaustedRef.current)
    const cursor = edgesOf(windowRef.current).bottom
    if (beginningReached || cursor === null) return false
    runPage('back', underLoadedFilter({ direction: 'back', limit: PAGE_LIMIT, cursor }), { resetIteration: true, attach: false })
    return true
  }, [runPage, underLoadedFilter])

  const abandonInFlightPage = useCallback(() => {
    pageInFlightRef.current = null
    cancel()
  }, [cancel])

  const narrowLoadedWindow = useCallback(
    (predicate: (m: MessageOut) => boolean) => {
      abandonInFlightPage()
      pendingAnchorRef.current = null
      setJumpTarget(null)
      windowRef.current = windowNarrowedTo(windowRef.current, predicate)
      messageCountRef.current = countOf(windowRef.current.rows)
      liveBufferRef.current = narrowedTo(liveBufferRef.current, predicate)
      if (closeInspectionsOfMissingRows().lastInspectionClosedAtTop) resumeLiveAfterLastInspection()
      const pageStillFull = windowRef.current.rows.length >= PAGE_LIMIT
      if (pageStillFull || !scanBelowLoadedWindow()) {
        setGestureRunning(false)
        setContinueDirection(null)
      }
    },
    [abandonInFlightPage, closeInspectionsOfMissingRows, resumeLiveAfterLastInspection, scanBelowLoadedWindow],
  )

  // The loaded window answers a new filter by itself when it holds every
  // match of that filter for the range it covers. Any other filter change
  // needs rows the window never held, so it is read again.
  const applyFilter = useCallback(
    (text: string) => {
      const parsed = parseFilterQuery(text)
      const loadedWindowHoldsEveryMatch = holdsEveryMatchOf(windowKnowledgeRef.current, parsed.api, {
        attachedToNewest: attachedRef.current,
        olderPositionKnown: edgesOf(windowRef.current).bottom !== null,
        liveBufferOverflowed: liveBufferRef.current.overflowed,
      })
      predicateRef.current = parsed.predicate
      windowKnowledgeRef.current = afterLoadingUnder(windowKnowledgeRef.current, parsed.api)
      if (loadedWindowHoldsEveryMatch) narrowLoadedWindow(parsed.predicate)
      else rereadWindow()
      bump()
    },
    [narrowLoadedWindow, rereadWindow],
  )

  const [filterText, setFilterText] = useState('')
  // Compared against, not a "skip the first run" flag: StrictMode runs the
  // effect twice on mount and would spend such a flag, re-loading the window.
  const appliedFilterRef = useRef('')
  // A jump cancels the pending debounce through this id: the effect's own
  // cleanup does not run on a jump, and the stale filter would undo it.
  const filterDebounceIdRef = useRef<ReturnType<typeof setTimeout> | null>(null)
  const [proposalsOpen, setProposalsOpen] = useState(false)
  useEffect(() => {
    if (filterText === appliedFilterRef.current) return
    // Enter or leaving the box closes the suggestions, and the text is then
    // searched as typed.
    if (isBeingComposed(filterText, { suggestionsOpen: proposalsOpen })) return
    const id = setTimeout(() => {
      filterDebounceIdRef.current = null
      appliedFilterRef.current = filterText
      applyFilter(filterText)
    }, 500)
    filterDebounceIdRef.current = id
    return () => {
      clearTimeout(id)
      if (filterDebounceIdRef.current === id) filterDebounceIdRef.current = null
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [filterText, proposalsOpen])

  // Initial page: latest 100, on mount only.
  useEffect(() => {
    runPage('back', underLoadedFilter({ direction: 'back', limit: PAGE_LIMIT, anchor: 'latest' }), {
      resetIteration: true,
      attach: true,
    })
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])

  // Fires on state.loading's true->false edge for a page we issued (pageInFlightRef). The store commit
  // itself already happened synchronously in runPage's onPageEnd (see its own comment) — this effect, a render
  // later, only decides whether to auto-continue, offer a continue affordance, or stop.
  const autoContinueFallingEdge = useFallingEdge(state.loading)
  useEffect(() => {
    if (!autoContinueFallingEdge) return
    const page = pageInFlightRef.current
    if (page === null) return
    pageInFlightRef.current = null
    const direction = page.direction

    const decision = decidePostPage({
      error: state.error !== null,
      exhausted: state.exhausted[direction],
      matched: page.matches > 0,
      filterActive: windowKnowledgeRef.current.loadedUnder !== null,
      pageMatches: page.matches,
      pageLimit: PAGE_LIMIT,
      nextCursor: edgeCursorFor(direction),
      iteration: iterationRef.current,
      iterationCap: ITERATION_CAP,
    })

    if (decision === 'error-drop-overlay') {
      // The failed page was let go above, and its rows shown over the
      // window with it: the render this state change asks for drops them.
      setGestureRunning(false)
      return
    }
    if (!state.exhausted[direction]) {
      scanTotalsRef.current = afterPageEnded(scanTotalsRef.current, state.progress)
    }
    if (decision === 'stop') {
      setGestureRunning(false)
      return
    }
    if (decision === 'offer-continue') {
      setContinueDirection(direction)
      setGestureRunning(false)
      return
    }
    iterationRef.current += 1
    runPage(direction, underLoadedFilter({ direction, limit: PAGE_LIMIT, cursor: decision.cursor }), {
      resetIteration: false,
      attach: false,
    })
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [autoContinueFallingEdge, state.error, state.exhausted.back, state.exhausted.forward])

  // Jump viewport repositioning: fires on the very first loading:true ->
  // false edge after a jump set pendingScrollEdgeRef (handleJump), whether
  // or not that first page matched anything — a jump's job is to reposition
  // the viewport for the new anchor, which doesn't depend on rows already
  // being present. Cleared after firing once, so a subsequent empty-page
  // auto-continue for the same jump doesn't re-trigger it.
  const jumpLandingFallingEdge = useFallingEdge(state.loading)
  useEffect(() => {
    if (!jumpLandingFallingEdge) return
    const edge = pendingScrollEdgeRef.current
    if (edge === null) return
    pendingScrollEdgeRef.current = null
    const landed = listRef.current?.scrollToEdge(edge)
    // A zero-row anchor page renders Panel's loading skeleton instead of the scroller — nothing to arm settling on.
    if (landed !== null && landed !== undefined) {
      settlingRef.current = { edge, lastScrollHeight: null }
      settleAttemptsRef.current = 0
    }
  }, [jumpLandingFallingEdge])

  // Scroll anchoring (row-identity rewrite, captured per-batch): consumes
  // whatever the LAST `onMatches` call captured (see
  // pendingAnchorRef's own comment — every batch captures, including the
  // final one, via `flush()` always running before `onPageEnd`) after the
  // corresponding rows have rendered, finds the SAME junction row's NEW
  // index, and nudges scrollTop by the difference between its rendered
  // offset now and before — robust to a trim that ALSO happened below it
  // in the same commit (unlike a total-height delta, which that trim would
  // corrupt). Searches the SAME view the render actually used: the overlay
  // (`rowsWithOverlay`) if a page is still mid-flight (another batch of
  // the SAME page still pending, or a DIFFERENT page already started before
  // this render committed — either way the page in flight holds rows), or the
  // plain committed `rows` once a commit has actually run and cleared it.
  // No dependency array — deliberately runs after every render (the
  // ref-guard, cleared immediately, makes any render without a pending
  // anchor a no-op).
  useLayoutEffect(() => {
    const anchor = pendingAnchorRef.current
    if (!anchor) return
    pendingAnchorRef.current = null
    const currentRows = rowsWithOverlay(windowRef.current, pageInFlightRef.current?.rowsNotYetInTheWindow ?? [])
    const newIndex = currentRows.findIndex((r) => r.partition === anchor.partition && r.offset === anchor.offset)
    if (newIndex === -1) return // the junction row itself is gone — nothing sane to anchor to (shouldn't happen; see the comment on why a forward insert can't trim its own top)
    const newTop = listRef.current?.rowOffsetAt(newIndex) ?? null
    if (newTop === null) return
    listRef.current?.adjustScrollTop(newTop - anchor.priorTop)
  })

  // While detached, a live message ALWAYS buffers — merging it would recreate the false seam a historical window
  // exists to avoid. `attachedRef` is the gate (never `pauseReasonRef` alone): it can only be true once the store's
  // own attachment has been confirmed (see its own comment above), so this branch can never reach a detached store —
  // `insertLive`'s throw precondition is structurally unreachable from this call site (see Timeline.test.tsx's "a
  // live message arriving between a jump-to-now click and its page landing buffers instead of throwing").
  const handleLiveInsert = useCallback((m: MessageOut) => noteOutcome(insertLiveMessages([m])), [noteOutcome, insertLiveMessages])
  const handleLiveBuffer = useCallback((m: MessageOut) => {
    liveBufferRef.current = afterReceiving(liveBufferRef.current, m)
  }, [])
  const { alive: live, error: tailError } = useLiveTail(cluster, topic, {
    predicateRef,
    attachedRef,
    pauseReasonRef,
    inspectionsRef,
    onLiveInsert: handleLiveInsert,
    onBuffer: handleLiveBuffer,
    onChange: bump,
  })

  // Display the committed store rows merged with whatever
  // the CURRENT in-flight page has accumulated so far (a display-only
  // overlay — see `rowsWithOverlay`'s own doc comment). The fast path
  // (no accumulated rows: nothing in flight, or an in-flight page that
  // just hasn't matched anything yet) skips the merge entirely.
  const rows = rowsWithOverlay(windowRef.current, pageInFlightRef.current?.rowsNotYetInTheWindow ?? [])

  // Field paths belong to the topic, not to the rows on screen: a search that
  // empties the window must not take away the fields it was typed to find.
  const fieldPathMemoryRef = useRef(emptyFieldPathMemory())
  const loadedRows = windowRef.current.rows
  useEffect(() => {
    let nextBatch: ReturnType<typeof setTimeout> | null = null
    const readBatch = () => {
      const before = fieldPathMemoryRef.current
      const { memory, rowsLeft } = afterReadingNextBatch(before, loadedRows)
      fieldPathMemoryRef.current = memory
      nextBatch = rowsLeft ? setTimeout(readBatch, 0) : null
      if (memory.sorted !== before.sorted) bump()
    }
    readBatch()
    return () => {
      if (nextBatch !== null) clearTimeout(nextBatch)
    }
  }, [loadedRows])
  const filterProposals = useCallback((text: string) => proposalsFor(text, fieldPathMemoryRef.current.sorted), [])

  const handlePillClick = () => {
    const decision = nextPause(pauseInput(), 'pillClick')
    if (decision.jumpToNow) {
      handleJump({ kind: 'now' })
      return
    }
    if (decision.flush) flushBuffer()
    if (decision.scrollTop) listRef.current?.scrollToEdge('top')
    pauseReasonRef.current = decision.pause
    bump()
  }

  const handlePlayPauseToggle = () => {
    const decision = nextPause(pauseInput(), 'toggleClick')
    if (decision.jumpToNow) {
      handleJump({ kind: 'now' })
      return
    }
    if (decision.flush) flushBuffer()
    pauseReasonRef.current = decision.pause
    bump()
  }

  // resetWindow drops buffered live messages outright (they belong to the OLD viewport, never flushed); `attached`
  // is set false immediately here (matching the emptied window) and only re-confirmed true by the page-end
  // effect once the fresh anchor page actually lands — see `attached`'s own comment for why never optimistically.
  //
  // Every OTHER pause transition in this component routes through
  // `nextPause` — this one used to assign `plan.pauseIntent` straight to
  // `pauseReasonRef`, the only place that could silently overwrite a user's
  // EXPLICIT pause (planJump has no input for the CURRENT pause reason to
  // even consult). Routed through the 'jump' event instead: `pauseMachine`
  // decides, using the plan's own static intent only as one input among
  // others (see pauseMachine.ts).
  const handleJump = (target: JumpTarget) => {
    const plan = planJump(target, PAGE_LIMIT)
    resetWindow(plan.highlight)
    // A jump discards whatever the filter box's own pending debounce was
    // about to do — see filterDebounceIdRef's own comment on why this can't
    // just rely on the effect's own cleanup.
    if (filterDebounceIdRef.current !== null) {
      clearTimeout(filterDebounceIdRef.current)
      filterDebounceIdRef.current = null
    }
    pendingScrollEdgeRef.current = plan.scrollEdge
    anchorContextRef.current = plan.anchorContext
    const decision = nextPause({ ...pauseInput(), intent: plan.pauseIntent }, 'jump')
    pauseReasonRef.current = decision.pause
    runPage(plan.params.direction, underLoadedFilter(plan.params), { resetIteration: true, attach: plan.attach })
    bump()
  }

  // Scroll is the only pagination affordance (no load-older/load-newer
  // buttons). Both read the store's OWN minted edge cursor directly
  // — no drop-flag/reposition machinery needed anymore, since every trim
  // leaves behind a real, followable cursor by construction (the whole
  // point of the sliding-window redesign). `edgeReached` only discounts a
  // STALE exhausted flag — the underlying edge cursor itself is always
  // current.
  const loadOlder = () => {
    if (edgeReached(windowKnowledgeRef.current, 'back', state.exhausted)) return
    const cursor = edgesOf(windowRef.current).bottom
    if (cursor === null) return
    runPage('back', underLoadedFilter({ direction: 'back', limit: PAGE_LIMIT, cursor }), { resetIteration: true, attach: false })
  }
  // `edgesOf(window).top === null` here means nothing more to load; `state.exhausted
  // .forward` already covers that case above. No fallback is needed because
  // every jump ('beginning', 'offset', 'timestamp') is a FORWARD-anchored
  // bootstrap, so the top map is always authoritatively seeded. Reintroduce a
  // back-anchored bootstrap and this needs one: re-issue the same anchor with
  // `direction: 'forward'` when the top edge is null but forward is not
  // exhausted.
  const loadNewer = () => {
    if (edgeReached(windowKnowledgeRef.current, 'forward', state.exhausted)) return
    const cursor = edgesOf(windowRef.current).top
    if (cursor === null) return
    runPage('forward', underLoadedFilter({ direction: 'forward', limit: PAGE_LIMIT, cursor }), { resetIteration: true, attach: false })
  }

  // Wired directly onto MessageList's real scroll element (scroll events
  // don't bubble, so this can't live on a wrapper). Scrolling off the top
  // auto-pauses (only from 'none' — 'auto'/'explicit' are already paused).
  // Returning to the top auto-flushes + resumes, but ONLY if the pause was
  // automatic (an explicit pause overrides top-pinning entirely) AND the
  // window is attached — while detached, top-of-window ≠ now, so being
  // pinned to the top of a historical window does nothing; re-attaching only
  // happens via catching the tail (forward-exhausted, in the page-end
  // effect) or jumping to now (jump / pill click).
  //
  // Also scroll-triggered pagination (spec: "scroll down -> next 100
  // older") — scroll is the ONLY pagination affordance, there is no
  // load-older/load-newer button and no sentinel element/IntersectionObserver:
  // `classifyScroll`'s own `nearBottom` (within 20px of the bottom — see
  // `lib/timeline/scrollZones.ts`) loads the next older page automatically,
  // guarded by not already loading (`loadOlder`/`loadNewer` themselves no-op
  // on a null cursor or an exhausted, never-trimmed direction). The symmetric
  // top edge only ever matters once a beginning/offset/timestamp jump has
  // opened a forward cursor — reusing the same top-pin check that already
  // drives live-pause auto-resume.
  //
  // When the continue affordance (a partial-match budget stop, or the
  // iteration-cap stop) is showing for a direction, reaching that edge must
  // drive `continueScan()` instead of `loadOlder`/`loadNewer` directly — those
  // reset the gesture (resetGesture defaults to resetIteration:true), which
  // would silently drop the running scanned/matches totals the continue
  // affordance is displaying — exactly the silent stop this affordance
  // exists to avoid.
  const handleScroll = (scrollTop: number, scrollHeight: number, clientHeight: number) => {
    // The event that confirms stability is itself consumed here, never falling through to pagination below.
    if (settlingRef.current !== null) {
      settleAttemptsRef.current += 1
      const step = stepSettling(settlingRef.current, scrollHeight, settleAttemptsRef.current, MAX_SETTLE_ATTEMPTS)
      if (step.action === 'resnap') {
        settlingRef.current = step.next
        listRef.current?.scrollToEdge(step.next.edge)
      } else {
        settlingRef.current = null
      }
      return
    }
    const zones = classifyScroll({ scrollTop, scrollHeight, clientHeight })
    const { pinnedTop, nearBottom } = zones
    // Inspection pause: closing the LAST inspection is a
    // click, not a scroll event — handleToggleExpand (and noteOutcome's own
    // eviction pruning) consult this to know whether the viewport happens to
    // be pinned at top right now.
    pinnedTopRef.current = pinnedTop
    if (pinnedTop) {
      const decision = nextPause(pauseInput(), 'scrollPinnedTop')
      // `flush` is acted on unconditionally, same discipline as
      // `handleToggleExpand` — never folded into the `pause`-changed check
      // below. Today `scrollPinnedTop`'s table only ever pairs `flush: true`
      // with a pause change (so this is currently a no-op difference), but
      // gating flush on an unrelated field is a latent trap: a future table
      // change that returns `flush: true` with the SAME pause would
      // otherwise have its flush silently dropped here.
      if (decision.flush) flushBuffer()
      if (decision.pause !== pauseReasonRef.current) {
        pauseReasonRef.current = decision.pause
        bump()
      }
      if (!state.loading) {
        if (continueDirection === 'forward') continueScan()
        else loadNewer()
      }
    } else {
      const decision = nextPause(pauseInput(), 'scrollAwayFromTop')
      if (decision.pause !== pauseReasonRef.current) {
        pauseReasonRef.current = decision.pause
        bump()
      }
    }
    if (!state.loading) {
      if (continueDirection === 'back') {
        // Continuing a stopped scan is deliberate broker work: it still
        // waits for the reader to actually reach the edge.
        if (nearBottom) continueScan()
      } else if (reachesOlderLoadPoint(zones, { filterActive: windowKnowledgeRef.current.loadedUnder !== null })) {
        loadOlder()
      }
    }
  }

  // Cancels the in-flight filtered page (leaving already-loaded — i.e.
  // COMMITTED — rows intact) without letting the empty-page auto-continue
  // effect immediately relaunch another page: clearing pageInFlightRef
  // BEFORE cancel() makes that effect's "page === null" guard bail out
  // on the loading:true -> false edge cancel() itself triggers.
  //
  // Also drops this page's uncommitted display overlay —
  // `onPageEnd` never got to run (the page never reached page_end), so
  // nothing here was ever going to be committed; leaving its matches
  // visible after an explicit cancel would be dishonest (the store's own
  // edges never advanced past them, and a later re-scroll re-scans this
  // same range from scratch).
  const handleCancelScan = () => {
    abandonInFlightPage()
    setGestureRunning(false)
  }

  const continueScan = () => {
    if (continueDirection === null) return
    const cursor = edgeCursorFor(continueDirection)
    if (cursor === null) return
    // resetGesture: false — continuing past the cap is the SAME gesture,
    // not a new one; only the cap counter itself restarts.
    runPage(continueDirection, underLoadedFilter({ direction: continueDirection, limit: PAGE_LIMIT, cursor }), {
      resetIteration: true,
      resetGesture: false,
      attach: false,
    })
  }

  const paused = pauseReasonRef.current !== 'none'
  const filterActive = windowKnowledgeRef.current.loadedUnder !== null
  const {
    scanned: progressScanned,
    matches: progressMatches,
    budget: knownBudget,
  } = withPageInFlight(scanTotalsRef.current, state.loading ? state.progress : null)
  const continueLabel = continueScanLabel({ filterActive, scanned: progressScanned, matches: progressMatches, budget: knownBudget })

  // Gates on the GESTURE (a user-issued page plus every auto-continued empty page that follows it), not on
  // any single page's own `state.loading` — an auto-continued page flips `state.loading` false then true again at
  // every page boundary, which previously reset the show-delay on every boundary too, letting a scan made of quick
  // pages run indefinitely without ever rendering anything.
  const scanRunning = filterActive && gestureRunning
  const progressVisible = useShowDelay(scanRunning, PROGRESS_SHOW_DELAY_MS)

  return (
    // Flex column filling whatever height TopicDetailPage's tab-body slot
    // hands it (owner feedback 2026-08-15): every row of chrome here (header,
    // filter, jump control, captions) is fixed-size; only the Panel/
    // MessageList slot below grows (flex-1 min-h-0), so MessageList's own
    // internal scroller ends up the ONE scroller on this tab — see its own
    // comment on the className it's given.
    <div className="flex h-full flex-col gap-3">
      <TimelineHeader
        rangeLabel={
          rows.length === 0 ? 'no messages loaded' : formatWindowRange(rows.at(-1)!.timestamp_ms, rows[0].timestamp_ms, timeDisplayMode)
        }
        messageCount={messageCountRef.current.total}
        bufferCount={liveBufferRef.current.received}
        bufferCapped={liveBufferRef.current.overflowed}
        attached={attached}
        tailAlive={live}
        paused={paused}
        inspecting={inspectionsRef.current.size > 0}
        newestTsMs={rows[0]?.timestamp_ms ?? null}
        onPillClick={handlePillClick}
        onPlayPauseClick={handlePlayPauseToggle}
      />
      <FilterBar
        value={filterText}
        onChange={setFilterText}
        proposals={filterProposals}
        onProposalsOpenChange={setProposalsOpen}
        progress={progressVisible ? { scanned: progressScanned, matches: progressMatches, budget: knownBudget } : null}
        loading={state.loading}
        onCancel={handleCancelScan}
      />
      <JumpControl onJump={handleJump} partitionIds={partitionIds} />
      {tailError && (
        // Routed through the same `describeError` product-voice path as
        // every other error surface (Panel, the sidebar's cluster list) for
        // the headline — but the headline ALONE can't distinguish an ACL
        // denial from a deleted topic from a genuinely dead broker (every
        // `kafka_error` collapses to the same "Kafka unreachable" text), so
        // the reason renders too, never replaced by it. Same reasoning as
        // Panel's headline+message pair. Announced via aria-live so a
        // screen reader catches the live stream dying, not just a visual
        // color change.
        <p role="status" aria-live="polite" className="text-sm text-amber-600 dark:text-amber-400">
          {(() => {
            const { headline } = describeError(tailError)
            return headline ? `live stopped — ${headline} — ${tailError.message}` : `live stopped — ${tailError.message}`
          })()}
        </p>
      )}
      {continueDirection === 'forward' && <ContinueScanButton label={continueLabel} onClick={continueScan} />}
      <Panel
        className="flex min-h-0 flex-1 flex-col overflow-hidden"
        error={state.error}
        hasData={rows.length > 0}
        loading={state.loading && rows.length === 0}
      >
        <MessageList
          ref={listRef}
          messages={rows}
          cluster={cluster}
          onScroll={handleScroll}
          jumpTarget={jumpTarget}
          expandedKeys={inspectionsRef.current}
          onToggleExpand={handleToggleExpand}
          onRepublish={onRepublish}
        />
      </Panel>
      {continueDirection === 'back' ? (
        <ContinueScanButton label={continueLabel} onClick={continueScan} />
      ) : (
        // Captions: "beginning of topic" only when the
        // bottom edge is genuinely the topic start — exhausted AND not
        // stale (see `edgeReached`: a live/forward
        // trim after a genuine exhausted:true response can slide the
        // window's actual bottom edge past the true start again, even
        // though `state.exhausted.back` itself hasn't been refreshed by a
        // new page yet).
        edgeReached(windowKnowledgeRef.current, 'back', state.exhausted) && (
          <p className="py-2 text-center text-xs text-zinc-400">— beginning of topic —</p>
        )
      )}
    </div>
  )
}
