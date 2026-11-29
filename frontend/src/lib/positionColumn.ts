import type { MessageOut } from '../api/types'

export type PositionColumn = {
  partitionDigits: number
  offsetDigits: number
  reservesInversionSlot: boolean
}

export function positionColumn(messages: readonly MessageOut[]): PositionColumn {
  return {
    partitionDigits: widestDigits(messages.map((message) => message.partition)),
    offsetDigits: widestDigits(messages.map((message) => message.offset)),
    reservesInversionSlot: messages.some((_, index) => timestampNewerThanRowAbove(messages, index)),
  }
}

export function timestampNewerThanRowAbove(messages: readonly MessageOut[], index: number): boolean {
  if (index === 0) return false
  const above = messages[index - 1].timestamp_ms
  const own = messages[index].timestamp_ms
  return above !== null && own !== null && own > above
}

function widestDigits(numbers: readonly number[]): number {
  return numbers.reduce((widest, number) => Math.max(widest, String(number).length), 0)
}
