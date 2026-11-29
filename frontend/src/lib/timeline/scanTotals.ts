import type { TimelineProgress } from '../../api/sse'

// Running totals of one scan: a page the reader asked for plus every page
// that continued it. A page's own progress starts again at each new page,
// and its budget is resent with every page, so all three add up.
export type ScanTotals = { readonly scanned: number; readonly matches: number; readonly budget: number }

export const NOTHING_SCANNED: ScanTotals = { scanned: 0, matches: 0, budget: 0 }

export function afterPageEnded(totals: ScanTotals, progressOfThePage: TimelineProgress | null): ScanTotals {
  return {
    scanned: totals.scanned + (progressOfThePage?.scanned ?? 0),
    matches: totals.matches + (progressOfThePage?.matches ?? 0),
    budget: totals.budget + (progressOfThePage?.budget ?? 0),
  }
}

// No budget is shown, never zero, until a page reported one: a page can end
// without a progress event, and a made-up ceiling would be worse than none.
export function withPageInFlight(
  totals: ScanTotals,
  progressOfThePageInFlight: TimelineProgress | null,
): { scanned: number; matches: number; budget: number | null } {
  const { scanned, matches, budget } = afterPageEnded(totals, progressOfThePageInFlight)
  return { scanned, matches, budget: budget > 0 ? budget : null }
}

export function continueScanLabel(scan: { filterActive: boolean; scanned: number; matches: number; budget: number | null }): string {
  if (!scan.filterActive) return 'scanned far, nothing found here — continue'
  const outOfBudget = scan.budget === null ? '' : ` of ${scan.budget}`
  return `scanned ${scan.scanned}${outOfBudget} records · ${scan.matches} matches — continue`
}
