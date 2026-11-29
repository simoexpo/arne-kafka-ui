import { describe, expect, it } from 'vitest'
import type { MessageOut } from '../api/types'
import { afterReadingNextBatch, emptyFieldPathMemory, extractFieldPaths, rememberFieldPaths } from './fieldPaths'

function createFieldPathMemory(cap?: number) {
  let memory = emptyFieldPathMemory(cap)
  return {
    sortedPaths: () => memory.sorted,
    readNextBatch(loadedRows: readonly MessageOut[]) {
      const read = afterReadingNextBatch(memory, loadedRows)
      memory = read.memory
      return read.rowsLeft
    },
  }
}

const row = (text: string, encoding: 'json' | 'utf8' | 'decode_error' = 'json'): MessageOut => ({
  partition: 0, offset: 0, timestamp_ms: 1, key: null, headers: [],
  value: { encoding, text, schema_id: null, error: null },
})

describe('extractFieldPaths', () => {
  it('collects scalar paths, deduped and sorted A→Z', () => {
    const rows = [row('{"b":1,"a":{"x":"s"}}'), row('{"a":{"x":2},"c":true}')]
    expect(extractFieldPaths(rows)).toEqual(['a.x', 'b', 'c'])
  })

  it('emits arrays as [] any-element tokens', () => {
    expect(extractFieldPaths([row('{"items":[{"sku":"x"}],"tags":["a"]}')])).toEqual(['items[].sku', 'tags[]'])
    expect(extractFieldPaths([row('{"nested":[[1]]}')])).toEqual(['nested[][]'])
  })

  it('quotes names containing bracket characters too', () => {
    expect(extractFieldPaths([row('{"a[]b":1}')])).toEqual(['"a[]b"'])
  })

  it('skips non-JSON, decode-error and null values', () => {
    const rows = [row('not json', 'utf8'), row('{"a":1}', 'decode_error'), { ...row('{"b":1}'), value: null }]
    expect(extractFieldPaths(rows)).toEqual([])
  })

  it('quotes segments containing . : or = so proposals stay grammar-usable', () => {
    expect(extractFieldPaths([row('{"a.b":1,"x":{"c=d":2,"e:f":3}}')])).toEqual(['"a.b"', 'x."c=d"', 'x."e:f"'])
  })

  it('skips field names containing a double quote (unaddressable)', () => {
    expect(extractFieldPaths([row('{"a\\"b":1,"ok":2}')])).toEqual(['ok'])
  })

  it('stops descending at the depth cap', () => {
    const deep = row('{"a":{"b":{"c":{"d":{"e":{"f":{"g":1}}}}}}}')
    expect(extractFieldPaths([deep], 3)).toEqual([])
  })
})

describe('rememberFieldPaths', () => {
  it('keeps the paths oldest first, and a path seen again becomes the newest', () => {
    const known = ['status', 'user.name']

    const remembered = rememberFieldPaths(known, ['amount', 'status'])

    expect(remembered).toEqual(['user.name', 'amount', 'status'])
  })

  it('drops the oldest paths once the cap is reached', () => {
    const known = ['a', 'b']

    const remembered = rememberFieldPaths(known, ['c', 'd'], 3)

    expect(remembered).toEqual(['b', 'c', 'd'])
  })

  it('a path seen again is not the one dropped at the cap', () => {
    const known = ['a', 'b']

    const remembered = rememberFieldPaths(known, ['a', 'c'], 2)

    expect(remembered).toEqual(['a', 'c'])
  })

  it('remembers at most 1000 paths unless told otherwise', () => {
    const seenNow = Array.from({ length: 1001 }, (_, i) => `f${i}`)

    const remembered = rememberFieldPaths([], seenNow)

    expect(remembered).toHaveLength(1000)
    expect(remembered[0]).toBe('f1')
  })
})

describe('createFieldPathMemory', () => {
  it('returns the remembered paths sorted A to Z', () => {
    const memory = createFieldPathMemory()

    memory.readNextBatch([row('{"b":1}'), row('{"a":1}')])

    expect(memory.sortedPaths()).toEqual(['a', 'b'])
  })

  it('reads a long list 200 rows at a time and says when rows are left', () => {
    const memory = createFieldPathMemory()
    const manyRows = Array.from({ length: 200 }, () => row('{"common":1}'))
    const longList = [...manyRows, row('{"late":1}')]

    const rowsLeftAfterFirstBatch = memory.readNextBatch(longList)
    const pathsAfterFirstBatch = memory.sortedPaths()
    const rowsLeftAfterSecondBatch = memory.readNextBatch(longList)

    expect(rowsLeftAfterFirstBatch).toBe(true)
    expect(pathsAfterFirstBatch).toEqual(['common'])
    expect(rowsLeftAfterSecondBatch).toBe(false)
    expect(memory.sortedPaths()).toEqual(['common', 'late'])
  })

  it('keeps the same paths array when no new row was read', () => {
    const memory = createFieldPathMemory()
    const list = [row('{"a":1}')]
    memory.readNextBatch(list)
    const pathsBefore = memory.sortedPaths()

    memory.readNextBatch(list)

    expect(memory.sortedPaths()).toBe(pathsBefore)
  })

  it('keeps the same paths array when new rows bring no new field', () => {
    const memory = createFieldPathMemory()
    memory.readNextBatch([row('{"a":1}')])
    const pathsBefore = memory.sortedPaths()

    memory.readNextBatch([row('{"a":2}')])

    expect(memory.sortedPaths()).toBe(pathsBefore)
  })

  it('keeps the paths of rows that are no longer loaded', () => {
    const memory = createFieldPathMemory()
    memory.readNextBatch([row('{"a":1}')])

    memory.readNextBatch([])

    expect(memory.sortedPaths()).toEqual(['a'])
  })

  it('a field carried by a newly loaded row is renewed, so the cap drops another one', () => {
    const memory = createFieldPathMemory(2)
    memory.readNextBatch([row('{"a":1}')])
    memory.readNextBatch([row('{"b":1}')])
    memory.readNextBatch([row('{"a":1}')])

    memory.readNextBatch([row('{"c":1}')])

    expect(memory.sortedPaths()).toEqual(['a', 'c'])
  })

  it('a field of a row that stays loaded is never the one dropped at the cap', () => {
    const memory = createFieldPathMemory(2)
    const staying = row('{"a":1}')
    memory.readNextBatch([staying])
    memory.readNextBatch([row('{"b":1}'), staying])

    memory.readNextBatch([row('{"c":1}'), staying])

    expect(memory.sortedPaths()).toEqual(['a', 'c'])
  })

  it('remembers at most 1000 fields even when the loaded rows carry more', () => {
    const memory = createFieldPathMemory()
    const fields = Array.from({ length: 1001 }, (_, i) => `"f${i}":1`).join(',')

    memory.readNextBatch([row(`{${fields}}`)])

    expect(memory.sortedPaths()).toHaveLength(1000)
  })

  it('a list replaced before it was read to the end keeps what was read and reads the new list', () => {
    const memory = createFieldPathMemory()
    const manyRows = Array.from({ length: 200 }, () => row('{"common":1}'))
    memory.readNextBatch([...manyRows, row('{"never-read":1}')])

    const rowsLeft = memory.readNextBatch([row('{"replacement":1}')])

    expect(rowsLeft).toBe(false)
    expect(memory.sortedPaths()).toEqual(['common', 'replacement'])
  })
})

describe('field path memory as a value', () => {
  it('reading returns a new memory and leaves the one it was given untouched', () => {
    const before = emptyFieldPathMemory()

    const { memory: after } = afterReadingNextBatch(before, [row('{"a":1}')])

    expect(before.sorted).toEqual([])
    expect(after.sorted).toEqual(['a'])
  })

  it('returns the very same memory when there is nothing new to read', () => {
    const list = [row('{"a":1}')]
    const { memory } = afterReadingNextBatch(emptyFieldPathMemory(), list)

    expect(afterReadingNextBatch(memory, list).memory).toBe(memory)
  })

  it('forgets which rows it read once they are no longer loaded, keeping their paths', () => {
    const { memory } = afterReadingNextBatch(emptyFieldPathMemory(), [row('{"a":1}'), row('{"b":1}')])

    const { memory: afterTheListWasReplaced } = afterReadingNextBatch(memory, [row('{"c":1}')])

    expect(afterTheListWasReplaced.pathsByReadRow.size).toBe(1)
    expect(afterTheListWasReplaced.sorted).toEqual(['a', 'b', 'c'])
  })
})
