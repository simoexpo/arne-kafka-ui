import { describe, expect, it } from 'vitest'
import { NOTHING_SCANNED, afterPageEnded, continueScanLabel, withPageInFlight } from './scanTotals'

const progress = (scanned: number, matches: number, budget: number) => ({ scanned, matches, budget })

describe('scan totals', () => {
  it('start at nothing scanned', () => {
    expect(NOTHING_SCANNED).toEqual({ scanned: 0, matches: 0, budget: 0 })
  })

  it('add up every page that ended, budget included', () => {
    const afterTwoPages = afterPageEnded(afterPageEnded(NOTHING_SCANNED, progress(5000, 1, 5000)), progress(5000, 2, 5000))

    expect(afterTwoPages).toEqual({ scanned: 10000, matches: 3, budget: 10000 })
  })

  it('a page that ended without reporting progress adds nothing', () => {
    const totals = afterPageEnded(NOTHING_SCANNED, progress(300, 1, 5000))

    expect(afterPageEnded(totals, null)).toEqual(totals)
  })

  it('show the page in flight on top of the pages that ended', () => {
    const totals = afterPageEnded(NOTHING_SCANNED, progress(5000, 1, 5000))

    expect(withPageInFlight(totals, progress(1200, 2, 5000))).toEqual({ scanned: 6200, matches: 3, budget: 10000 })
  })

  it('show only the pages that ended when no page is in flight', () => {
    const totals = afterPageEnded(NOTHING_SCANNED, progress(5000, 1, 5000))

    expect(withPageInFlight(totals, null)).toEqual({ scanned: 5000, matches: 1, budget: 5000 })
  })

  it('show no budget at all, never zero, before any page reported one', () => {
    expect(withPageInFlight(NOTHING_SCANNED, null)).toEqual({ scanned: 0, matches: 0, budget: null })
  })

  it('show no budget when the page in flight reported progress without one', () => {
    expect(withPageInFlight(NOTHING_SCANNED, progress(40, 1, 0))).toEqual({ scanned: 40, matches: 1, budget: null })
  })

  it('adding a page leaves the totals it was given untouched', () => {
    const before = afterPageEnded(NOTHING_SCANNED, progress(10, 1, 100))

    afterPageEnded(before, progress(10, 1, 100))

    expect(before).toEqual({ scanned: 10, matches: 1, budget: 100 })
  })
})

describe('continueScanLabel', () => {
  it('a filtered scan says how far it got out of its budget', () => {
    expect(continueScanLabel({ filterActive: true, scanned: 5000, matches: 3, budget: 10000 })).toBe(
      'scanned 5000 of 10000 records · 3 matches — continue',
    )
  })

  it('a filtered scan with no budget reported names none', () => {
    expect(continueScanLabel({ filterActive: true, scanned: 5000, matches: 3, budget: null })).toBe(
      'scanned 5000 records · 3 matches — continue',
    )
  })

  it('an unfiltered read that found nothing says so without numbers', () => {
    expect(continueScanLabel({ filterActive: false, scanned: 0, matches: 0, budget: null })).toBe(
      'scanned far, nothing found here — continue',
    )
  })
})
