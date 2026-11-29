import type { NewMessage } from '../api/types'

type Headers = NewMessage['headers']

export function headerLines(headers: Headers): string {
  return headers.map(({ key, value }) => `${key}=${value}`).join('\n')
}

export function parseHeaderLines(text: string): { headers: Headers; error: string | null } {
  const headers: Headers = []
  for (const line of text.split('\n').map((l) => l.trim()).filter(Boolean)) {
    const eq = line.indexOf('=')
    if (eq <= 0) return { headers: [], error: `header '${line}' is not key=value` }
    headers.push({ key: line.slice(0, eq).trim(), value: line.slice(eq + 1) })
  }
  return { headers, error: null }
}
