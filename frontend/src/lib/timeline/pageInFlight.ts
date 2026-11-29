import type { TimelineDirection } from '../../api/sse'
import type { MessageOut } from '../../api/types'
import { decodeCursor } from '../timelineCursor'

// A page's rows enter the window all at once, when it lands: until then
// they are only shown over it. The match count outlives the landing,
// because what follows a page is decided after it.
export type PageInFlight = {
  readonly direction: TimelineDirection
  readonly startPositions: Readonly<Record<number, number>> | null
  readonly attachesIfAnchor: boolean
  readonly rowsNotYetInTheWindow: readonly MessageOut[]
  readonly matches: number
}

export function pageIssued(direction: TimelineDirection, cursor: string | undefined, attachesIfAnchor: boolean): PageInFlight {
  return {
    direction,
    startPositions: cursor === undefined ? null : decodeCursor(cursor),
    attachesIfAnchor,
    rowsNotYetInTheWindow: [],
    matches: 0,
  }
}

export function afterBatch(page: PageInFlight, batch: readonly MessageOut[]): PageInFlight {
  return {
    ...page,
    rowsNotYetInTheWindow: [...page.rowsNotYetInTheWindow, ...batch],
    matches: page.matches + batch.length,
  }
}

export function afterLanding(page: PageInFlight): PageInFlight {
  return { ...page, rowsNotYetInTheWindow: [] }
}
