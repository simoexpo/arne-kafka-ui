import { describe, expect, it } from 'vitest'
import type { MessageOut } from '../api/types'
import { positionColumn, timestampNewerThanRowAbove } from './positionColumn'

const at = (partition: number, offset: number, timestamp_ms: number | null = 1): MessageOut => ({
  partition, offset, timestamp_ms, key: null, value: null, headers: [],
})

describe('positionColumn', () => {
  it('is as wide as the widest partition and the widest offset loaded', () => {
    expect(positionColumn([at(2, 1337), at(11, 98), at(0, 1048576)])).toEqual({
      partitionDigits: 2,
      offsetDigits: 7,
      reservesInversionSlot: false,
    })
  })

  it('counts a single digit for zero', () => {
    expect(positionColumn([at(0, 0)])).toEqual({ partitionDigits: 1, offsetDigits: 1, reservesInversionSlot: false })
  })

  it('has no width for an empty window', () => {
    expect(positionColumn([])).toEqual({ partitionDigits: 0, offsetDigits: 0, reservesInversionSlot: false })
  })

  it('reserves the inversion slot when any row is newer than the row above it', () => {
    expect(positionColumn([at(1, 5, 80), at(0, 2, 50), at(0, 1, 100)]).reservesInversionSlot).toBe(true)
    expect(positionColumn([at(1, 5, 80), at(0, 2, 50), at(0, 1, 20)]).reservesInversionSlot).toBe(false)
  })
})

describe('timestampNewerThanRowAbove', () => {
  const rows = [at(1, 5, 80), at(0, 2, 50), at(0, 1, 100)]

  it('is true only for a row newer than the row above it', () => {
    expect(rows.map((_, index) => timestampNewerThanRowAbove(rows, index))).toEqual([false, false, true])
  })

  it('is false when either timestamp is unknown', () => {
    const unknown = [at(0, 3, null), at(0, 2, 100), at(0, 1, null)]
    expect(unknown.map((_, index) => timestampNewerThanRowAbove(unknown, index))).toEqual([false, false, false])
  })
})
