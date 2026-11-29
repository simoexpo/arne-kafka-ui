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

export type FieldPathMemory = {
  readonly cap: number
  readonly pathsByReadRow: ReadonlyMap<MessageOut, readonly string[]>
  readonly oldestFirst: readonly string[]
  readonly sorted: readonly string[]
}

export function emptyFieldPathMemory(cap = MAX_REMEMBERED_FIELD_PATHS): FieldPathMemory {
  return { cap, pathsByReadRow: new Map(), oldestFirst: [], sorted: [] }
}

// `sorted` keeps its identity while the paths stay the same, so a reader
// can tell a change by comparing it with the one it had.
export function afterReadingNextBatch(
  memory: FieldPathMemory,
  loadedRows: readonly MessageOut[],
): { memory: FieldPathMemory; rowsLeft: boolean } {
  const loaded = new Set(loadedRows)
  const unreadRows = loadedRows.filter((row) => !memory.pathsByReadRow.has(row))
  const batch = unreadRows.slice(0, MAX_ROWS_READ_PER_BATCH)
  const readAndStillLoaded = [...memory.pathsByReadRow].filter(([row]) => loaded.has(row))
  const nothingToForget = readAndStillLoaded.length === memory.pathsByReadRow.size
  if (batch.length === 0 && nothingToForget) return { memory, rowsLeft: false }

  const pathsByReadRow = new Map(readAndStillLoaded)
  for (const row of batch) pathsByReadRow.set(row, extractFieldPaths([row]))
  if (batch.length === 0) return { memory: { ...memory, pathsByReadRow }, rowsLeft: false }

  const pathsOf = (rows: readonly MessageOut[]) => rows.flatMap((row) => pathsByReadRow.get(row) ?? [])
  let oldestFirst = rememberFieldPaths(memory.oldestFirst, pathsOf(batch), Infinity)
  if (oldestFirst.length > memory.cap) oldestFirst = rememberFieldPaths(oldestFirst, pathsOf(loadedRows), memory.cap)
  const nextSorted = [...oldestFirst].sort()
  const pathsChanged = nextSorted.length !== memory.sorted.length || nextSorted.some((path, i) => path !== memory.sorted[i])
  return {
    memory: { cap: memory.cap, pathsByReadRow, oldestFirst, sorted: pathsChanged ? nextSorted : memory.sorted },
    rowsLeft: unreadRows.length > batch.length,
  }
}
