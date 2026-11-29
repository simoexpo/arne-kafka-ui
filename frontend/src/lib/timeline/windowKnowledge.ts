import type { TimelineDirection } from '../../api/sse'
import { refinesFilter, type FilterQueryApi } from '../filterQuery'

export type WindowKnowledge = {
  readonly loadedUnder: FilterQueryApi | null
  readonly missesDroppedLiveMessages: boolean
  readonly trimmedSinceLastPage: { readonly back: boolean; readonly forward: boolean }
}

export type WindowAsItStands = {
  readonly attachedToNewest: boolean
  readonly olderPositionKnown: boolean
  readonly liveBufferOverflowed: boolean
}

export const EMPTY_WINDOW: WindowKnowledge = {
  loadedUnder: null,
  missesDroppedLiveMessages: false,
  trimmedSinceLastPage: { back: false, forward: false },
}

// Only a window attached to the newest messages qualifies: nothing newer is
// left unread above it, so scanning below it reaches every other match. A
// detached window can narrow to an empty list with matches above it that
// only a scroll could load, and an empty list cannot scroll.
export function holdsEveryMatchOf(knowledge: WindowKnowledge, filter: FilterQueryApi | null, asItStands: WindowAsItStands): boolean {
  if (filter === null) return false
  const liveMessagesWereDropped = asItStands.liveBufferOverflowed || knowledge.missesDroppedLiveMessages
  const everyMatchWasLoaded = knowledge.loadedUnder === null || refinesFilter(knowledge.loadedUnder, filter)
  return asItStands.attachedToNewest && asItStands.olderPositionKnown && !liveMessagesWereDropped && everyMatchWasLoaded
}

export function afterLoadingUnder(knowledge: WindowKnowledge, filter: FilterQueryApi | null): WindowKnowledge {
  return { ...knowledge, loadedUnder: filter }
}

export function afterWindowDropped(knowledge: WindowKnowledge): WindowKnowledge {
  return { ...EMPTY_WINDOW, loadedUnder: knowledge.loadedUnder }
}

export function afterLiveMessagesDropped(knowledge: WindowKnowledge): WindowKnowledge {
  return { ...knowledge, missesDroppedLiveMessages: true }
}

export function afterTrim(knowledge: WindowKnowledge, trim: { trimmedTop: number; trimmedBottom: number }): WindowKnowledge {
  return {
    ...knowledge,
    trimmedSinceLastPage: {
      back: knowledge.trimmedSinceLastPage.back || trim.trimmedBottom > 0,
      forward: knowledge.trimmedSinceLastPage.forward || trim.trimmedTop > 0,
    },
  }
}

export function afterPageLanded(knowledge: WindowKnowledge, direction: TimelineDirection): WindowKnowledge {
  return { ...knowledge, trimmedSinceLastPage: { ...knowledge.trimmedSinceLastPage, [direction]: false } }
}

// A rejected page may still have reported the end of its side, so that
// report is no more trustworthy than one a trim has overtaken.
export function afterStalePageRejected(knowledge: WindowKnowledge, direction: TimelineDirection): WindowKnowledge {
  return { ...knowledge, trimmedSinceLastPage: { ...knowledge.trimmedSinceLastPage, [direction]: true } }
}

// The end of a side is reported by the last page that landed on it, and
// only a new page there refreshes the report: a trim on that side since
// then leaves messages beyond the window that the report knows nothing of.
export function edgeReached(
  knowledge: WindowKnowledge,
  direction: TimelineDirection,
  reportedByTheLastPage: { back: boolean; forward: boolean },
): boolean {
  return reportedByTheLastPage[direction] && !knowledge.trimmedSinceLastPage[direction]
}
