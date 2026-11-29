import { act, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { FakeEventSource } from '../../test/fake-event-source'
import * as fieldPaths from '../../lib/fieldPaths'
import * as sse from '../../api/sse'
import type { MessageOut } from '../../api/types'
import { Timeline } from './Timeline'

const listsRead = vi.hoisted(() => [] as (readonly unknown[])[])

vi.mock('../../api/sse', async (importOriginal) => ({
  ...(await importOriginal<typeof sse>()),
  tailTopic: vi.fn(() => ({ close: vi.fn() })),
}))

vi.mock('../../lib/fieldPaths', async (importOriginal) => {
  const original = await importOriginal<typeof fieldPaths>()
  return {
    ...original,
    createFieldPathMemory: () => {
      const memory = original.createFieldPathMemory()
      return {
        ...memory,
        readNextBatch(loadedRows: readonly MessageOut[]) {
          listsRead.push(loadedRows)
          return memory.readNextBatch(loadedRows)
        },
      }
    },
  }
})

beforeEach(() => {
  FakeEventSource.install()
  vi.useFakeTimers()
  listsRead.length = 0
})
afterEach(() => {
  vi.useRealTimers()
  FakeEventSource.uninstall()
})

const LONG_LIST_LENGTH = 1001

const jsonRow = (offset: number): MessageOut => ({
  partition: 0,
  offset,
  timestamp_ms: 1000 + offset,
  key: null,
  value: { encoding: 'json', text: '{"common":1}', schema_id: null, error: null },
  headers: [],
})

async function mountWithLongListPartlyRead() {
  const view = render(<Timeline cluster="prod" topic="orders" />)
  await act(async () => {
    for (let offset = LONG_LIST_LENGTH; offset >= 1; offset--) FakeEventSource.instances[0].emit('match', jsonRow(offset))
    FakeEventSource.instances[0].emit('page_end', { cursor: null, exhausted: true })
  })
  return view
}

async function runPendingTimers() {
  await act(async () => {
    vi.advanceTimersByTime(1000)
  })
}

const readsOfTheLongList = () => listsRead.filter((list) => list.length === LONG_LIST_LENGTH).length

describe('Timeline field memory: background reading', () => {
  it('reads a long list to the end, one batch at a time, when nothing interrupts it', async () => {
    await mountWithLongListPartlyRead()

    await runPendingTimers()

    expect(readsOfTheLongList()).toBe(Math.ceil(LONG_LIST_LENGTH / fieldPaths.MAX_ROWS_READ_PER_BATCH))
  })

  it('stops reading a list once the tab is closed', async () => {
    const view = await mountWithLongListPartlyRead()
    view.unmount()
    const readsBefore = readsOfTheLongList()

    await runPendingTimers()

    expect(readsOfTheLongList()).toBe(readsBefore)
  })

  it('stops reading a list once another list replaces it', async () => {
    await mountWithLongListPartlyRead()
    fireEvent.click(screen.getByTestId('jump-beginning'))
    const readsBefore = readsOfTheLongList()

    await runPendingTimers()

    expect(readsOfTheLongList()).toBe(readsBefore)
  })
})
