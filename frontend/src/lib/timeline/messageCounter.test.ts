import { describe, expect, it } from 'vitest'
import { createMessageCounter } from './messageCounter'

const at = (partition: number, offset: number) => ({ partition, offset })

describe('createMessageCounter', () => {
  it('starts at zero', () => {
    const counter = createMessageCounter()

    expect(counter.count()).toBe(0)
  })

  it('counts a message received twice only once', () => {
    const counter = createMessageCounter()
    counter.add([at(0, 5)])

    counter.add([at(0, 5)])

    expect(counter.count()).toBe(1)
  })

  it('counts messages older and newer than the ones already counted', () => {
    const counter = createMessageCounter()
    counter.add([at(0, 5), at(0, 6)])

    counter.add([at(0, 4), at(0, 7)])

    expect(counter.count()).toBe(4)
  })

  it('takes a message between two counted ones as already counted', () => {
    const counter = createMessageCounter()
    counter.add([at(0, 5), at(0, 9)])

    counter.add([at(0, 7)])

    expect(counter.count()).toBe(2)
  })

  it('keeps each partition apart', () => {
    const counter = createMessageCounter()
    counter.add([at(0, 5)])

    counter.add([at(1, 5)])

    expect(counter.count()).toBe(2)
  })

  it('restarting forgets what was counted and counts the given messages', () => {
    const counter = createMessageCounter()
    counter.add([at(0, 5), at(0, 6), at(0, 7)])

    counter.restart([at(0, 6)])
    counter.add([at(0, 5)])

    expect(counter.count()).toBe(2)
  })

  it('counts messages dropped from a full pause buffer, which have no offset to remember', () => {
    const counter = createMessageCounter()
    counter.add([at(0, 1)])

    counter.addDroppedWhilePaused(3)
    counter.add([at(0, 5)])

    expect(counter.count()).toBe(5)
  })

  it('a dropped message loaded later is not counted again', () => {
    const counter = createMessageCounter()
    counter.add([at(0, 1)])
    counter.addDroppedWhilePaused(1)
    counter.add([at(0, 3)])

    counter.add([at(0, 2)])

    expect(counter.count()).toBe(3)
  })
})
