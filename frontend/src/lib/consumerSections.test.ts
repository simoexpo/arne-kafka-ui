import { describe, expect, it } from 'vitest'
import type { TopicGroupLag } from '../api/types'
import { FAILED_BEFORE_ANSWERING, NO_SECTIONS, sectionsShown, type HalfAnswer, type Sections } from './consumerSections'

const group = (group_id: string, state = 'Stable'): TopicGroupLag => ({
  group_id,
  state,
  total_lag: 0,
  unreadable_partitions: 0,
  partitions: [],
  error: null,
})

const answer = (rosterAsOf: number, ids: string[], failed = false): HalfAnswer => ({
  groups: ids.map((id) => group(id)),
  rosterAsOf,
  failed,
})

const idsOf = (sections: Sections) => ({
  running: sections.running.map((g) => g.group_id),
  notRunning: sections.notRunning.map((g) => g.group_id),
})

describe('sectionsShown', () => {
  it('shows each half as answered when both rest on the same reading of the group list', () => {
    const shown = sectionsShown(NO_SECTIONS, answer(1, ['billing']), answer(1, ['nightly']))

    expect(idsOf(shown)).toEqual({ running: ['billing'], notRunning: ['nightly'] })
  })

  it('shows the half that answered while the other is still on its way', () => {
    const shown = sectionsShown(NO_SECTIONS, answer(1, ['billing']), null)

    expect(idsOf(shown)).toEqual({ running: ['billing'], notRunning: [] })
  })

  it('lists each section by group name', () => {
    const shown = sectionsShown(NO_SECTIONS, answer(1, ['b', 'a']), answer(1, ['d', 'c']))

    expect(idsOf(shown)).toEqual({ running: ['a', 'b'], notRunning: ['c', 'd'] })
  })

  describe('a consumer that stops', () => {
    const before = sectionsShown(NO_SECTIONS, answer(1, ['billing']), answer(1, []))

    it('stays where it was until the other half has read a list at least as new', () => {
      const shown = sectionsShown(before, answer(2, []), answer(1, []))

      expect(idsOf(shown)).toEqual({ running: ['billing'], notRunning: [] })
    })

    it('stays where it was while the other half has not answered at all', () => {
      const onlyRunningBefore = sectionsShown(NO_SECTIONS, answer(1, ['billing']), null)

      const shown = sectionsShown(onlyRunningBefore, answer(2, []), null)

      expect(idsOf(shown)).toEqual({ running: ['billing'], notRunning: [] })
    })

    it('moves to not running once that half caught up', () => {
      const between = sectionsShown(before, answer(2, []), answer(1, []))

      const shown = sectionsShown(between, answer(2, []), answer(2, ['billing']))

      expect(idsOf(shown)).toEqual({ running: [], notRunning: ['billing'] })
    })

    it('is gone once the other half caught up and does not hold it either', () => {
      const between = sectionsShown(before, answer(2, []), answer(1, []))

      const shown = sectionsShown(between, answer(2, []), answer(2, []))

      expect(idsOf(shown)).toEqual({ running: [], notRunning: [] })
    })

    it('is dropped at once when the not running half is failing, instead of lingering with a wrong state', () => {
      const shown = sectionsShown(before, answer(2, []), answer(1, [], true))

      expect(idsOf(shown)).toEqual({ running: [], notRunning: [] })
    })
    it('is dropped at once when the not running half has failed without ever answering', () => {
      const onlyRunningBefore = sectionsShown(NO_SECTIONS, answer(1, ['billing']), null)

      const shown = sectionsShown(onlyRunningBefore, answer(2, []), FAILED_BEFORE_ANSWERING)

      expect(idsOf(shown)).toEqual({ running: [], notRunning: [] })
    })
  })

  describe('a consumer that starts again', () => {
    const before = sectionsShown(NO_SECTIONS, answer(1, []), answer(1, ['nightly']))

    it('is shown once, as running, when the running half is the newer reading', () => {
      const shown = sectionsShown(before, answer(2, ['nightly']), answer(1, ['nightly']))

      expect(idsOf(shown)).toEqual({ running: ['nightly'], notRunning: [] })
    })

    it('is not also held over under not running once the running half lists it, even on an older reading', () => {
      const shown = sectionsShown(before, answer(1, ['nightly']), answer(2, []))

      expect(idsOf(shown)).toEqual({ running: ['nightly'], notRunning: [] })
    })

    it('stays under not running until the running half has read a list at least as new', () => {
      const shown = sectionsShown(before, answer(1, []), answer(2, []))

      expect(idsOf(shown)).toEqual({ running: [], notRunning: ['nightly'] })
    })
  })

  it('a group both halves hold is shown as not running when that half is the newer reading', () => {
    const shown = sectionsShown(NO_SECTIONS, answer(1, ['billing']), answer(2, ['billing']))

    expect(idsOf(shown)).toEqual({ running: [], notRunning: ['billing'] })
  })

  it('names the groups it is holding over, so the page can say their state is being rechecked', () => {
    const before = sectionsShown(NO_SECTIONS, answer(1, ['billing', 'shipping']), answer(1, ['nightly']))

    const shown = sectionsShown(before, answer(2, ['shipping']), answer(1, ['nightly']))

    expect(shown.heldOver).toEqual(['billing'])
  })

  it('names a restarting consumer held over among the stopped groups too', () => {
    const before = sectionsShown(NO_SECTIONS, answer(1, []), answer(1, ['nightly']))

    const shown = sectionsShown(before, answer(1, []), answer(2, []))

    expect(shown.notRunning.map((g) => g.group_id)).toEqual(['nightly'])
    expect(shown.heldOver).toEqual(['nightly'])
  })

  it('holds nothing over once both halves rest on the same newer reading', () => {
    const before = sectionsShown(NO_SECTIONS, answer(1, ['billing']), answer(1, ['nightly']))

    const shown = sectionsShown(before, answer(2, []), answer(2, []))

    expect(shown.heldOver).toEqual([])
  })

  it('a group held over keeps the row it was last shown with', () => {
    const lagging = { ...group('billing'), total_lag: 42 }
    const before = sectionsShown(NO_SECTIONS, { groups: [lagging], rosterAsOf: 1, failed: false }, answer(1, []))

    const shown = sectionsShown(before, answer(2, []), answer(1, []))

    expect(shown.running).toEqual([lagging])
  })
})
