import type { MessageOut } from '../api/types'

// Field paths for autocomplete, extracted from the window's own JSON-able
// values. Scalar leaves only —
// the grammar's path filters match scalars only. Arrays descend via index 0
// (owner ruling: `items.0.sku` is directly usable).
export function extractFieldPaths(rows: readonly MessageOut[], maxDepth = 6): string[] {
  const paths = new Set<string>()
  const walk = (node: unknown, prefix: string, depth: number) => {
    if (prefix !== '' && (node === null || typeof node !== 'object')) {
      paths.add(prefix)
      return
    }
    if (depth >= maxDepth) return
    if (Array.isArray(node)) {
      // Arrays emit the `[]` any-element token (owner ruling 2026-08-17):
      // a proposal like `items[].sku` matches every element, and typing an
      // explicit index instead still completes (see filterProposals).
      // Element 0 stands in for the shape.
      if (node.length > 0) walk(node[0], `${prefix}[]`, depth + 1)
      return
    }
    if (node !== null && typeof node === 'object') {
      for (const [k, v] of Object.entries(node as Record<string, unknown>)) {
        // Names containing grammar characters are emitted double-quoted so
        // the proposal is directly typeable (`value."a.b"=1`); a name
        // containing a quote itself has no escape and is skipped.
        if (k.includes('"')) continue
        const seg = /[.:=[\]]/.test(k) ? `"${k}"` : k
        walk(v, prefix === '' ? seg : `${prefix}.${seg}`, depth + 1)
      }
    }
  }
  for (const m of rows) {
    if (!m.value || m.value.encoding === 'decode_error') continue
    try {
      walk(JSON.parse(m.value.text), '', 0)
    } catch {
      // non-JSON value contributes nothing
    }
  }
  return [...paths].sort()
}

const MAX_REMEMBERED_FIELD_PATHS = 1000

export function rememberFieldPaths(
  knownOldestFirst: readonly string[],
  seenNow: readonly string[],
  cap = MAX_REMEMBERED_FIELD_PATHS,
): string[] {
  const seenAgain = new Set(seenNow)
  const notSeenNow = knownOldestFirst.filter((path) => !seenAgain.has(path))
  return [...notSeenNow, ...seenAgain].slice(-cap)
}

export const MAX_ROWS_READ_PER_BATCH = 200

export function createFieldPathMemory(cap = MAX_REMEMBERED_FIELD_PATHS) {
  const pathsByRow = new WeakMap<MessageOut, readonly string[]>()
  let oldestFirst: string[] = []
  let sorted: readonly string[] = []
  return {
    sortedPaths: () => sorted,
    readNextBatch(loadedRows: readonly MessageOut[]): boolean {
      const unreadRows = loadedRows.filter((row) => !pathsByRow.has(row))
      const batch = unreadRows.slice(0, MAX_ROWS_READ_PER_BATCH)
      if (batch.length === 0) return false
      for (const row of batch) pathsByRow.set(row, extractFieldPaths([row]))
      const pathsOf = (rows: readonly MessageOut[]) => rows.flatMap((row) => pathsByRow.get(row) ?? [])
      let remembered = rememberFieldPaths(oldestFirst, pathsOf(batch), Infinity)
      if (remembered.length > cap) remembered = rememberFieldPaths(remembered, pathsOf(loadedRows), cap)
      oldestFirst = remembered
      const nextSorted = [...oldestFirst].sort()
      const pathsChanged = nextSorted.length !== sorted.length || nextSorted.some((path, i) => path !== sorted[i])
      if (pathsChanged) sorted = nextSorted
      return unreadRows.length > batch.length
    },
  }
}
