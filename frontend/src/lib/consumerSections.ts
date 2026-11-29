import type { TopicGroupLag } from '../api/types'

export type HalfAnswer = { readonly groups: readonly TopicGroupLag[]; readonly rosterAsOf: number; readonly failed: boolean }

export type Sections = {
  readonly running: readonly TopicGroupLag[]
  readonly notRunning: readonly TopicGroupLag[]
  readonly heldOver: readonly string[]
}

export const NO_SECTIONS: Sections = { running: [], notRunning: [], heldOver: [] }

// Older than any reading, so the other half never waits for it to catch up.
export const FAILED_BEFORE_ANSWERING: HalfAnswer = { groups: [], rosterAsOf: Number.NEGATIVE_INFINITY, failed: true }

const byName = (a: TopicGroupLag, b: TopicGroupLag) => a.group_id.localeCompare(b.group_id)

function halfShown(
  shownBefore: readonly TopicGroupLag[],
  own: HalfAnswer | null,
  other: HalfAnswer | null,
): { groups: TopicGroupLag[]; heldOver: TopicGroupLag[] } {
  if (own === null) return { groups: [], heldOver: [] }
  const heldByOther = new Set(other?.groups.map((g) => g.group_id))
  const otherIsBehind = other === null || other.rosterAsOf < own.rosterAsOf
  const otherIsNewer = other !== null && other.rosterAsOf > own.rosterAsOf
  const answered = own.groups.filter((g) => !(otherIsNewer && heldByOther.has(g.group_id)))
  const stillHeld = new Set(own.groups.map((g) => g.group_id))
  const mayHaveMovedToOther = otherIsBehind && !other?.failed
  const heldOver = mayHaveMovedToOther ? shownBefore.filter((g) => !stillHeld.has(g.group_id) && !heldByOther.has(g.group_id)) : []
  return { groups: [...answered, ...heldOver].sort(byName), heldOver }
}

// A group's half comes from the shared group list, read at different moments
// by the two answers. On a duplicate the newer reading wins, and a group one
// half dropped stays until the other half has read a list at least as new,
// so a consumer that stops or restarts is never shown twice or not at all.
export function sectionsShown(shownBefore: Sections, running: HalfAnswer | null, notRunning: HalfAnswer | null): Sections {
  const runningHalf = halfShown(shownBefore.running, running, notRunning)
  const notRunningHalf = halfShown(shownBefore.notRunning, notRunning, running)
  return {
    running: runningHalf.groups,
    notRunning: notRunningHalf.groups,
    heldOver: [...runningHalf.heldOver, ...notRunningHalf.heldOver].map((g) => g.group_id).sort(),
  }
}
