import type { DecodedPayload, MessageHeader, MessageOut, NewMessage } from '../api/types'
import { headerLines, parseHeaderLines } from './headerLines'

const NOT_THE_WRITTEN_BYTES = 'what is shown is not the bytes that were written'
// Header values arrive decoded as lossy UTF-8: a replacement character is the
// only trace that the original bytes were not text.
const UTF8_REPLACEMENT = '\ufffd'

export type Republishable = { message: NewMessage; refusal: null } | { message: null; refusal: string }

export function republishable(source: MessageOut): Republishable {
  const refusal =
    notTextRefusal('key', source.key) ??
    notTextRefusal('value', source.value) ??
    lossyHeaderRefusal(source.headers) ??
    emptyKeyRefusal(source.key) ??
    keyLineBreakRefusal(source.key) ??
    emptyValueRefusal(source.value) ??
    headerChangedByFormRefusal(source.headers)
  if (refusal !== null) return { message: null, refusal }
  return {
    message: {
      key: source.key?.text ?? null,
      value: source.value?.text ?? null,
      headers: source.headers.map(({ key, value }) => ({ key, value })),
      partition: null,
    },
    refusal: null,
  }
}

function notTextRefusal(side: 'key' | 'value', payload: DecodedPayload | null): string | null {
  if (payload === null || payload.encoding === 'utf8' || payload.encoding === 'json') return null
  return `the ${side} is ${payload.encoding.replace('_', ' ')}: ${NOT_THE_WRITTEN_BYTES}`
}

function lossyHeaderRefusal(headers: MessageHeader[]): string | null {
  const lossy = headers.find((header) => header.value.includes(UTF8_REPLACEMENT))
  return lossy === undefined ? null : `${headerNamed(lossy)} is not text: ${NOT_THE_WRITTEN_BYTES}`
}

function headerNamed(header: MessageHeader): string {
  return header.key === '' ? 'a header with an empty key' : `the header '${header.key}'`
}

function emptyKeyRefusal(key: DecodedPayload | null): string | null {
  return key?.text === '' ? 'the key is an empty string, which the publish form reads as no key' : null
}

function keyLineBreakRefusal(key: DecodedPayload | null): string | null {
  return key !== null && /[\r\n]/.test(key.text) ? 'the key holds a line break, which the publish form cannot show' : null
}

function emptyValueRefusal(value: DecodedPayload | null): string | null {
  return value?.text === '' ? 'the value is an empty string, which the publish form reads as nothing to send' : null
}

function headerChangedByFormRefusal(headers: MessageHeader[]): string | null {
  const changed = headers.find((header) => !survivesTheForm(header))
  return changed === undefined ? null : `${headerNamed(changed)} would be changed by the publish form's key=value lines`
}

function survivesTheForm(header: MessageHeader): boolean {
  if (header.key.includes('\r') || header.value.includes('\r')) return false
  const read = parseHeaderLines(headerLines([header])).headers
  return read.length === 1 && read[0].key === header.key && read[0].value === header.value
}
