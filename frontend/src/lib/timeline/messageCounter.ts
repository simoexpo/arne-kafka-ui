interface CountedMessage {
  partition: number
  offset: number
}

// Two offsets per partition are enough: a view holds one unbroken stretch
// of each partition. Messages dropped from a full pause buffer break it, so
// they are counted apart, when live resumes.
export type MessageCount = {
  readonly total: number
  readonly countedRangeByPartition: ReadonlyMap<number, { readonly lowest: number; readonly highest: number }>
}

export const NOTHING_COUNTED: MessageCount = { total: 0, countedRangeByPartition: new Map() }

export function afterCounting(count: MessageCount, messages: readonly CountedMessage[]): MessageCount {
  let total = count.total
  const ranges = new Map(count.countedRangeByPartition)
  for (const { partition, offset } of messages) {
    const range = ranges.get(partition)
    if (range === undefined) {
      ranges.set(partition, { lowest: offset, highest: offset })
      total++
    } else if (offset < range.lowest) {
      ranges.set(partition, { lowest: offset, highest: range.highest })
      total++
    } else if (offset > range.highest) {
      ranges.set(partition, { lowest: range.lowest, highest: offset })
      total++
    }
  }
  return { total, countedRangeByPartition: ranges }
}

export function countOf(messages: readonly CountedMessage[]): MessageCount {
  return afterCounting(NOTHING_COUNTED, messages)
}

export function afterDroppedWhilePaused(count: MessageCount, droppedCount: number): MessageCount {
  return { ...count, total: count.total + droppedCount }
}
