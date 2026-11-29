import { describe, expect, it } from 'vitest'
import type { MessageOut } from '../../api/types'
import { afterReceiving, droppedCount, emptied, emptyLiveBuffer, narrowedTo, type LiveBuffer } from './liveBuffer'

const mk = (offset: number): MessageOut => ({
  partition: 0,
  offset,
  timestamp_ms: 1000 + offset,
  key: null,
  value: { encoding: 'utf8', text: `v${offset}`, schema_id: null, error: null },
  headers: [],
})

const receivingAll = (buffer: LiveBuffer, offsets: number[]) => offsets.reduce((held, offset) => afterReceiving(held, mk(offset)), buffer)

describe('live buffer', () => {
  it('starts empty: nothing held, nothing received, not overflowed', () => {
    expect(emptyLiveBuffer(3)).toEqual({ cap: 3, held: [], received: 0, overflowed: false })
  })

  it('holds messages in arrival order and counts them', () => {
    const buffer = receivingAll(emptyLiveBuffer(3), [1, 2])

    expect(buffer.held).toEqual([mk(1), mk(2)])
    expect(buffer.received).toBe(2)
    expect(buffer.overflowed).toBe(false)
  })

  it('drops the oldest message once it holds more than its cap, and says so', () => {
    const buffer = receivingAll(emptyLiveBuffer(2), [1, 2, 3])

    expect(buffer.held).toEqual([mk(2), mk(3)])
    expect(buffer.overflowed).toBe(true)
  })

  it('keeps counting what it received past the cap', () => {
    expect(receivingAll(emptyLiveBuffer(2), [1, 2, 3, 4]).received).toBe(4)
  })

  it('emptied, it is as it started, with the same cap', () => {
    const overflowed = receivingAll(emptyLiveBuffer(2), [1, 2, 3])

    expect(emptied(overflowed)).toEqual(emptyLiveBuffer(2))
  })

  it('narrowed, it holds only the messages kept and counts only those', () => {
    const buffer = receivingAll(emptyLiveBuffer(5), [1, 2, 3, 4])

    const evenOnly = narrowedTo(buffer, (m) => m.offset % 2 === 0)

    expect(evenOnly.held).toEqual([mk(2), mk(4)])
    expect(evenOnly.received).toBe(2)
  })

  it('narrowed, it still says that it overflowed', () => {
    const overflowed = receivingAll(emptyLiveBuffer(2), [1, 2, 3])

    expect(narrowedTo(overflowed, () => true).overflowed).toBe(true)
  })

  it('counts as dropped the messages it received and no longer holds', () => {
    expect(droppedCount(receivingAll(emptyLiveBuffer(2), [1, 2]))).toBe(0)
    expect(droppedCount(receivingAll(emptyLiveBuffer(2), [1, 2, 3, 4, 5]))).toBe(3)
  })

  it('receiving leaves the buffer it was given untouched', () => {
    const before = receivingAll(emptyLiveBuffer(2), [1, 2])

    afterReceiving(before, mk(3))
    narrowedTo(before, () => false)
    emptied(before)

    expect(before).toEqual({ cap: 2, held: [mk(1), mk(2)], received: 2, overflowed: false })
  })
})
