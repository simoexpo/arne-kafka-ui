interface CountedMessage {
  partition: number
  offset: number
}

// Two offsets per partition are enough: a view holds one unbroken stretch
// of each partition. Messages dropped from a full pause buffer break it, so
// they are counted apart, when live resumes.
export function createMessageCounter() {
  let total = 0
  const countedRangeByPartition = new Map<number, { lowest: number; highest: number }>()

  const add = (messages: readonly CountedMessage[]) => {
    for (const { partition, offset } of messages) {
      const range = countedRangeByPartition.get(partition)
      if (range === undefined) {
        countedRangeByPartition.set(partition, { lowest: offset, highest: offset })
        total++
      } else if (offset < range.lowest) {
        range.lowest = offset
        total++
      } else if (offset > range.highest) {
        range.highest = offset
        total++
      }
    }
  }

  return {
    count: () => total,
    add,
    addDroppedWhilePaused(droppedCount: number) {
      total += droppedCount
    },
    restart(messages: readonly CountedMessage[]) {
      total = 0
      countedRangeByPartition.clear()
      add(messages)
    },
  }
}
