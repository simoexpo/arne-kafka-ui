import { rowKey } from './rowKey'

export type Inspections = ReadonlySet<string>

export const NO_INSPECTIONS: Inspections = new Set()

export function afterToggling(inspections: Inspections, partition: number, offset: number): Inspections {
  const key = rowKey(partition, offset)
  const next = new Set(inspections)
  if (!next.delete(key)) next.add(key)
  return next
}

// A row trimmed off the window can never be closed by a click again: its
// inspection left open would pause live forever.
export function onlyOfLoadedRows(inspections: Inspections, loadedRows: readonly { partition: number; offset: number }[]): Inspections {
  if (inspections.size === 0) return inspections
  const loaded = new Set(loadedRows.map((row) => rowKey(row.partition, row.offset)))
  const stillLoaded = [...inspections].filter((key) => loaded.has(key))
  return stillLoaded.length === inspections.size ? inspections : new Set(stillLoaded)
}

export function lastOneClosed(before: Inspections, after: Inspections): boolean {
  return before.size > 0 && after.size === 0
}
