import { describe, expect, it } from 'vitest'
import type { FilterQueryApi } from '../filterQuery'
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
  type WindowAsItStands,
} from './windowKnowledge'

const keyContains = (q: string): FilterQueryApi => ({ filter: 'key_contains', q })
const fieldContains = (path: string, q: string): FilterQueryApi => ({ filter: 'json_contains', q, path })

const attachedWithOlderRowsBelow: WindowAsItStands = {
  attachedToNewest: true,
  olderPositionKnown: true,
  liveBufferOverflowed: false,
}

describe('holdsEveryMatchOf', () => {
  it('a window loaded without a filter holds every match of any filter', () => {
    expect(holdsEveryMatchOf(EMPTY_WINDOW, keyContains('ab'), attachedWithOlderRowsBelow)).toBe(true)
  })

  it('a window loaded under a filter holds every match of one that extends it', () => {
    const knowledge = afterLoadingUnder(EMPTY_WINDOW, keyContains('ab'))

    expect(holdsEveryMatchOf(knowledge, keyContains('abc'), attachedWithOlderRowsBelow)).toBe(true)
  })

  it('a window loaded under a filter does not hold every match of an unrelated one', () => {
    const knowledge = afterLoadingUnder(EMPTY_WINDOW, keyContains('ab'))

    expect(holdsEveryMatchOf(knowledge, fieldContains('status', 'open'), attachedWithOlderRowsBelow)).toBe(false)
  })

  it('no window holds every match of no filter at all: clearing a filter reads again', () => {
    expect(holdsEveryMatchOf(EMPTY_WINDOW, null, attachedWithOlderRowsBelow)).toBe(false)
  })

  it('a window detached from the newest messages does not', () => {
    const detached = { ...attachedWithOlderRowsBelow, attachedToNewest: false }

    expect(holdsEveryMatchOf(EMPTY_WINDOW, keyContains('ab'), detached)).toBe(false)
  })

  it('a window with no known position to read older messages from does not', () => {
    const nothingLoadedYet = { ...attachedWithOlderRowsBelow, olderPositionKnown: false }

    expect(holdsEveryMatchOf(EMPTY_WINDOW, keyContains('ab'), nothingLoadedYet)).toBe(false)
  })

  it('a window that misses dropped live messages does not', () => {
    const knowledge = afterLiveMessagesDropped(EMPTY_WINDOW)

    expect(holdsEveryMatchOf(knowledge, keyContains('ab'), attachedWithOlderRowsBelow)).toBe(false)
  })

  it('a window whose paused live buffer overflowed does not', () => {
    const overflowed = { ...attachedWithOlderRowsBelow, liveBufferOverflowed: true }

    expect(holdsEveryMatchOf(EMPTY_WINDOW, keyContains('ab'), overflowed)).toBe(false)
  })
})

describe('what a window was loaded under', () => {
  it('is remembered', () => {
    expect(afterLoadingUnder(EMPTY_WINDOW, keyContains('ab')).loadedUnder).toEqual(keyContains('ab'))
  })

  it('survives the window being dropped, which forgets the dropped live messages and the trims', () => {
    const trimmedAndMissingMessages = afterTrim(afterLiveMessagesDropped(afterLoadingUnder(EMPTY_WINDOW, keyContains('ab'))), {
      trimmedTop: 3,
      trimmedBottom: 2,
    })

    expect(afterWindowDropped(trimmedAndMissingMessages)).toEqual(afterLoadingUnder(EMPTY_WINDOW, keyContains('ab')))
  })
})

describe('edgeReached', () => {
  const beginningReported = { back: true, forward: false }

  it('trusts the reported end of a side nothing trimmed since', () => {
    expect(edgeReached(EMPTY_WINDOW, 'back', beginningReported)).toBe(true)
    expect(edgeReached(EMPTY_WINDOW, 'forward', beginningReported)).toBe(false)
  })

  it('no longer trusts it once that side was trimmed', () => {
    const olderRowsTrimmed = afterTrim(EMPTY_WINDOW, { trimmedTop: 0, trimmedBottom: 5 })

    expect(edgeReached(olderRowsTrimmed, 'back', beginningReported)).toBe(false)
  })

  it('a trim of the newer rows leaves the older side trusted', () => {
    const newerRowsTrimmed = afterTrim(EMPTY_WINDOW, { trimmedTop: 5, trimmedBottom: 0 })

    expect(edgeReached(newerRowsTrimmed, 'back', beginningReported)).toBe(true)
    expect(edgeReached(newerRowsTrimmed, 'forward', { back: false, forward: true })).toBe(false)
  })

  it('trusts it again once a page lands on that side', () => {
    const olderRowsTrimmed = afterTrim(EMPTY_WINDOW, { trimmedTop: 0, trimmedBottom: 5 })

    expect(edgeReached(afterPageLanded(olderRowsTrimmed, 'back'), 'back', beginningReported)).toBe(true)
  })

  it('does not trust it after a page on that side was rejected as stale', () => {
    const endReported = { back: false, forward: true }

    expect(edgeReached(afterStalePageRejected(EMPTY_WINDOW, 'back'), 'back', beginningReported)).toBe(false)
    expect(edgeReached(afterStalePageRejected(EMPTY_WINDOW, 'forward'), 'forward', endReported)).toBe(false)
  })

  it('a page landing on one side leaves the other side as it was', () => {
    const bothSidesTrimmed = afterTrim(EMPTY_WINDOW, { trimmedTop: 5, trimmedBottom: 5 })
    const bothEndsReported = { back: true, forward: true }

    const afterAnOlderPage = afterPageLanded(bothSidesTrimmed, 'back')
    const afterANewerPage = afterPageLanded(bothSidesTrimmed, 'forward')

    expect(edgeReached(afterAnOlderPage, 'back', bothEndsReported)).toBe(true)
    expect(edgeReached(afterAnOlderPage, 'forward', bothEndsReported)).toBe(false)
    expect(edgeReached(afterANewerPage, 'forward', bothEndsReported)).toBe(true)
    expect(edgeReached(afterANewerPage, 'back', bothEndsReported)).toBe(false)
  })

  it('a page rejected as stale on one side leaves the other side trusted', () => {
    expect(edgeReached(afterStalePageRejected(EMPTY_WINDOW, 'forward'), 'back', beginningReported)).toBe(true)
  })
})

describe('the functions return new records', () => {
  it('and leave the one they were given untouched', () => {
    const before = afterLoadingUnder(EMPTY_WINDOW, keyContains('ab'))
    const snapshot = structuredClone(before)

    afterLoadingUnder(before, null)
    afterLiveMessagesDropped(before)
    afterTrim(before, { trimmedTop: 1, trimmedBottom: 1 })
    afterPageLanded(before, 'back')
    afterStalePageRejected(before, 'forward')
    afterWindowDropped(before)

    expect(before).toEqual(snapshot)
    expect(EMPTY_WINDOW).toEqual({ loadedUnder: null, missesDroppedLiveMessages: false, trimmedSinceLastPage: { back: false, forward: false } })
  })
})
