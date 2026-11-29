import { describe, expect, it } from 'vitest'
import { NOTHING_COUNTED, afterCounting, afterDroppedWhilePaused, countOf } from './messageCounter'

const at = (partition: number, offset: number) => ({ partition, offset })

describe('message count', () => {
  it('starts at zero', () => {
    expect(NOTHING_COUNTED.total).toBe(0)
  })

  it('counts each message once', () => {
    expect(countOf([at(0, 5), at(0, 6), at(1, 9)]).total).toBe(3)
  })

  it('does not count again a message inside the stretch already counted for its partition', () => {
    const counted = countOf([at(0, 5), at(0, 6), at(0, 7)])

    expect(afterCounting(counted, [at(0, 6), at(0, 5)]).total).toBe(3)
  })

  it('counts messages below and above the stretch already counted', () => {
    const counted = countOf([at(0, 5), at(0, 6)])

    expect(afterCounting(counted, [at(0, 4), at(0, 7)]).total).toBe(4)
  })

  it('counts each partition on its own', () => {
    const counted = countOf([at(0, 5)])

    expect(afterCounting(counted, [at(1, 5)]).total).toBe(2)
  })

  it('adds the messages dropped while paused', () => {
    expect(afterDroppedWhilePaused(countOf([at(0, 5)]), 40).total).toBe(41)
  })

  it('a dropped message loaded later is not counted again', () => {
    const afterResume = afterDroppedWhilePaused(countOf([at(0, 1), at(0, 4)]), 2)

    expect(afterCounting(afterResume, [at(0, 2), at(0, 3)]).total).toBe(4)
  })

  it('counting leaves the count it was given untouched', () => {
    const before = countOf([at(0, 5)])

    afterCounting(before, [at(0, 6), at(0, 4)])
    afterDroppedWhilePaused(before, 3)

    expect(before).toEqual(countOf([at(0, 5)]))
  })
})
