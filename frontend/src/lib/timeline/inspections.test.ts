import { describe, expect, it } from 'vitest'
import { NO_INSPECTIONS, afterToggling, lastOneClosed, onlyOfLoadedRows } from './inspections'
import { rowKey } from './rowKey'

const at = (partition: number, offset: number) => ({ partition, offset })

describe('inspections', () => {
  it('start with no row open', () => {
    expect(NO_INSPECTIONS.size).toBe(0)
  })

  it('toggling a closed row opens it', () => {
    expect([...afterToggling(NO_INSPECTIONS, 0, 5)]).toEqual([rowKey(0, 5)])
  })

  it('toggling an open row closes it and leaves the others open', () => {
    const twoOpen = afterToggling(afterToggling(NO_INSPECTIONS, 0, 5), 1, 9)

    expect([...afterToggling(twoOpen, 0, 5)]).toEqual([rowKey(1, 9)])
  })

  it('toggling leaves the inspections it was given untouched', () => {
    const oneOpen = afterToggling(NO_INSPECTIONS, 0, 5)

    afterToggling(oneOpen, 0, 5)
    afterToggling(oneOpen, 1, 9)

    expect([...oneOpen]).toEqual([rowKey(0, 5)])
  })

  it('an inspection of a row no longer loaded is closed', () => {
    const twoOpen = afterToggling(afterToggling(NO_INSPECTIONS, 0, 5), 1, 9)

    expect([...onlyOfLoadedRows(twoOpen, [at(1, 9), at(1, 10)])]).toEqual([rowKey(1, 9)])
  })

  it('inspections of rows all still loaded stay the very same set', () => {
    const oneOpen = afterToggling(NO_INSPECTIONS, 0, 5)

    expect(onlyOfLoadedRows(oneOpen, [at(0, 5), at(0, 6)])).toBe(oneOpen)
  })

  it('the last one closed when some were open and none is now', () => {
    const oneOpen = afterToggling(NO_INSPECTIONS, 0, 5)

    expect(lastOneClosed(oneOpen, NO_INSPECTIONS)).toBe(true)
  })

  it('no last one closed when none was open to begin with, or one still is', () => {
    const oneOpen = afterToggling(NO_INSPECTIONS, 0, 5)

    expect(lastOneClosed(NO_INSPECTIONS, NO_INSPECTIONS)).toBe(false)
    expect(lastOneClosed(afterToggling(oneOpen, 1, 9), oneOpen)).toBe(false)
  })
})
