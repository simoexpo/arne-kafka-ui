import { describe, expect, it } from 'vitest'
import { republishable } from './republish'
import type { DecodedPayload, Encoding, MessageOut } from '../api/types'

const payload = (encoding: Encoding, text: string): DecodedPayload => ({ encoding, text, schema_id: null, error: null })
const message = (overrides: Partial<MessageOut> = {}): MessageOut => ({
  partition: 2, offset: 1337, timestamp_ms: 1754900000000,
  key: payload('utf8', 'order-42'),
  value: payload('json', '{"total": 99}'),
  headers: [{ key: 'trace-id', value: 'abc' }],
  ...overrides,
})

describe('republishable', () => {
  it('carries key, value and headers of a text message, leaving the partition to the partitioner', () => {
    expect(republishable(message())).toEqual({
      message: { key: 'order-42', value: '{"total": 99}', headers: [{ key: 'trace-id', value: 'abc' }], partition: null },
      refusal: null,
    })
  })

  it('carries a tombstone and an absent key as they are', () => {
    expect(republishable(message({ key: null, value: null, headers: [] }))).toEqual({
      message: { key: null, value: null, headers: [], partition: null },
      refusal: null,
    })
  })

  it.each(['bytes', 'decode_error', 'avro', 'protobuf'] as const)('refuses a %s value, whose shown text is not what was written', (encoding) => {
    const refused = republishable(message({ value: payload(encoding, 'AAEC') }))
    expect(refused.message).toBeNull()
    expect(refused.refusal).toBe(`the value is ${encoding.replace('_', ' ')}: what is shown is not the bytes that were written`)
  })

  it('refuses a key that is not text even when the value is', () => {
    const refused = republishable(message({ key: payload('bytes', 'AAEC') }))
    expect(refused.message).toBeNull()
    expect(refused.refusal).toBe('the key is bytes: what is shown is not the bytes that were written')
  })

  it('refuses a message with a header value that was not text, shown with replacement characters', () => {
    const refused = republishable(message({ headers: [{ key: 'trace-id', value: 'abc' }, { key: 'span', value: '\ufffd\u0001' }] }))
    expect(refused.message).toBeNull()
    expect(refused.refusal).toBe("the header 'span' is not text: what is shown is not the bytes that were written")
  })

  it.each([
    ['an equals sign in its key', { key: 'a=b', value: 'c' }],
    ['a line break in its value', { key: 'note', value: 'one\ntwo' }],
    ['a trailing space in its value', { key: 'note', value: 'padded ' }],
    ['a carriage return in its value', { key: 'note', value: 'one\rtwo' }],
    ['a carriage return in its key', { key: 'a\rb', value: 'c' }],
  ])('refuses a header with %s, which the form would send changed', (_, header) => {
    const refused = republishable(message({ headers: [{ key: 'trace-id', value: 'abc' }, header] }))
    expect(refused.message).toBeNull()
    expect(refused.refusal).toBe(`the header '${header.key}' would be changed by the publish form's key=value lines`)
  })

  it('names a binary header with an empty key in words too', () => {
    const refused = republishable(message({ headers: [{ key: '', value: '\ufffd' }] }))
    expect(refused.message).toBeNull()
    expect(refused.refusal).toBe('a header with an empty key is not text: what is shown is not the bytes that were written')
  })

  it('refuses a header with an empty key, saying so in words', () => {
    const refused = republishable(message({ headers: [{ key: '', value: 'c' }] }))
    expect(refused.message).toBeNull()
    expect(refused.refusal).toBe("a header with an empty key would be changed by the publish form's key=value lines")
  })

  it.each(['order\n42', 'order\r42'])('refuses a key holding a line break, which the one-line key field cannot show', (text) => {
    const refused = republishable(message({ key: payload('utf8', text) }))
    expect(refused.message).toBeNull()
    expect(refused.refusal).toBe('the key holds a line break, which the publish form cannot show')
  })

  it('keeps a value holding line breaks of either kind', () => {
    const value = payload('utf8', 'a,b\r\nc,d\n')
    expect(republishable(message({ value })).message?.value).toBe('a,b\r\nc,d\n')
  })

  it('keeps a header whose value holds an equals sign or is empty, which the form carries exactly', () => {
    const headers = [{ key: 'query', value: 'a=b' }, { key: 'flag', value: '' }]
    expect(republishable(message({ headers })).message?.headers).toEqual(headers)
  })

  it('refuses an empty-string key, which the publish form reads as no key', () => {
    const refused = republishable(message({ key: payload('utf8', '') }))
    expect(refused.message).toBeNull()
    expect(refused.refusal).toBe('the key is an empty string, which the publish form reads as no key')
  })

  it('refuses an empty-string value, which the publish form reads as nothing to send', () => {
    const refused = republishable(message({ value: payload('utf8', '') }))
    expect(refused.message).toBeNull()
    expect(refused.refusal).toBe('the value is an empty string, which the publish form reads as nothing to send')
  })
})
