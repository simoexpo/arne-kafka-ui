import { describe, expect, it } from 'vitest'
import { headerLines, parseHeaderLines } from './headerLines'

describe('header lines', () => {
  it('writes one key=value line per header and reads them back', () => {
    const headers = [{ key: 'trace-id', value: 'abc' }, { key: 'query', value: 'a=b' }]
    expect(headerLines(headers)).toBe('trace-id=abc\nquery=a=b')
    expect(parseHeaderLines('trace-id=abc\nquery=a=b')).toEqual({ headers, error: null })
  })

  it('reads no headers from blank text and skips blank lines', () => {
    expect(parseHeaderLines('')).toEqual({ headers: [], error: null })
    expect(parseHeaderLines('\n a=1 \n\n')).toEqual({ headers: [{ key: 'a', value: '1' }], error: null })
  })

  it('names a line that is not key=value', () => {
    expect(parseHeaderLines('a=1\nbroken')).toEqual({ headers: [], error: "header 'broken' is not key=value" })
    expect(parseHeaderLines('=1')).toEqual({ headers: [], error: "header '=1' is not key=value" })
  })
})
