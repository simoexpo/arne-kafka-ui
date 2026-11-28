import { describe, expect, it } from 'vitest'
import { classifyScroll } from './scrollZones'

describe('classifyScroll', () => {
  it('pinnedTop is true right at the top', () => {
    expect(classifyScroll({ scrollTop: 0, scrollHeight: 1000, clientHeight: 300 }).pinnedTop).toBe(true)
  })

  it('pinnedTop stays true within the pin threshold', () => {
    expect(classifyScroll({ scrollTop: 19, scrollHeight: 1000, clientHeight: 300 }).pinnedTop).toBe(true)
  })

  it('pinnedTop is false once scrolled past the threshold', () => {
    expect(classifyScroll({ scrollTop: 20, scrollHeight: 1000, clientHeight: 300 }).pinnedTop).toBe(false)
  })

  it('nearBottom is true once the unscrolled remaining distance is under the threshold', () => {
    // scrollHeight 1000, clientHeight 300 -> bottom at scrollTop 700; 19px short of it
    expect(classifyScroll({ scrollTop: 681, scrollHeight: 1000, clientHeight: 300 }).nearBottom).toBe(true)
  })

  it('nearBottom is false at exactly the threshold distance from the bottom', () => {
    expect(classifyScroll({ scrollTop: 680, scrollHeight: 1000, clientHeight: 300 }).nearBottom).toBe(false)
  })

  it('nearBottom is true when scrolled past the bottom (overscroll)', () => {
    expect(classifyScroll({ scrollTop: 700, scrollHeight: 1000, clientHeight: 300 }).nearBottom).toBe(true)
  })

  it('both zones can be true at once for short content (fits within one screen)', () => {
    const zones = classifyScroll({ scrollTop: 0, scrollHeight: 300, clientHeight: 300 })
    expect(zones).toEqual({ pinnedTop: true, nearBottom: true, approachingBottom: true })
  })

  it('neither zone is true in the middle of a tall scroll', () => {
    expect(classifyScroll({ scrollTop: 350, scrollHeight: 2000, clientHeight: 300 })).toEqual({
      pinnedTop: false,
      nearBottom: false,
      approachingBottom: false,
    })
  })

  // Prefetch ruling 2026-08-25 (option 3, unfiltered): the next page starts
  // loading TWO viewports before the reader reaches the edge (owner
  // follow-up same day: one viewport was too late over a slow link), so it
  // is usually there when they arrive.
  it('approachingBottom is true within two viewports of the bottom, before nearBottom', () => {
    // bottom at scrollTop 700; 550px short of it: within two 300px viewports
    const zones = classifyScroll({ scrollTop: 150, scrollHeight: 1000, clientHeight: 300 })
    expect(zones.approachingBottom).toBe(true)
    expect(zones.nearBottom).toBe(false)
  })

  it('approachingBottom covers everything nearBottom covers, even with zero-height geometry (jsdom)', () => {
    const zones = classifyScroll({ scrollTop: 0, scrollHeight: 0, clientHeight: 0 })
    expect(zones.nearBottom).toBe(true)
    expect(zones.approachingBottom).toBe(true)
  })

  it('approachingBottom is false while more than two viewports remain', () => {
    expect(classifyScroll({ scrollTop: 350, scrollHeight: 1600, clientHeight: 300 }).approachingBottom).toBe(false)
  })
})
