import { describe, expect, it } from 'vitest'
import type { MessageOut } from '../../api/types'
import { encodeCursor } from '../timelineCursor'
import { afterBatch, afterLanding, pageIssued } from './pageInFlight'

const mk = (offset: number): MessageOut => ({
  partition: 0,
  offset,
  timestamp_ms: 1000 + offset,
  key: null,
  value: { encoding: 'utf8', text: `v${offset}`, schema_id: null, error: null },
  headers: [],
})

describe('page in flight', () => {
  it('a page issued from a cursor starts from the positions of that cursor, with no rows yet', () => {
    const page = pageIssued('back', encodeCursor({ 0: 40, 1: 7 }), false)

    expect(page).toEqual({
      direction: 'back',
      startPositions: { 0: 40, 1: 7 },
      attachesIfAnchor: false,
      rowsNotYetInTheWindow: [],
      matches: 0,
    })
  })

  it('a page issued from an anchor has no start positions', () => {
    expect(pageIssued('back', undefined, true).startPositions).toBeNull()
  })

  it('remembers whether an anchor page may attach the window to the newest messages', () => {
    expect(pageIssued('back', undefined, true).attachesIfAnchor).toBe(true)
  })

  it('collects each batch in arrival order and counts its matches', () => {
    const page = afterBatch(afterBatch(pageIssued('forward', undefined, false), [mk(1), mk(2)]), [mk(3)])

    expect(page.rowsNotYetInTheWindow).toEqual([mk(1), mk(2), mk(3)])
    expect(page.matches).toBe(3)
  })

  it('once landed, its rows belong to the window and its match count stays', () => {
    const landed = afterLanding(afterBatch(pageIssued('back', undefined, true), [mk(1), mk(2)]))

    expect(landed.rowsNotYetInTheWindow).toEqual([])
    expect(landed.matches).toBe(2)
  })

  it('a batch and a landing leave the page they were given untouched', () => {
    const before = afterBatch(pageIssued('back', undefined, true), [mk(1)])

    afterBatch(before, [mk(2)])
    afterLanding(before)

    expect(before.rowsNotYetInTheWindow).toEqual([mk(1)])
    expect(before.matches).toBe(1)
  })
})
