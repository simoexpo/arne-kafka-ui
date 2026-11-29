import { describe, expect, it, vi } from 'vitest'
import { fireEvent, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { renderWithRouter } from '../test/utils'
import { TopicsView } from './TopicsPage'
import * as client from '../api/client'

vi.mock('../api/client', async (importOriginal) => ({
  ...(await importOriginal<typeof client>()),
  getTopics: vi.fn(),
}))

function manyTopics(n: number) {
  return {
    topics: Array.from({ length: n }, (_, i) => ({
      name: `topic-${String(i).padStart(3, '0')}`,
      partitions: 1,
      replication_factor: 1,
      isr: 1,
      internal: false,
    })),
    as_of: Date.now(),
  }
}

/// Drives the scroller as a real browser would: geometry first, then the event.
function scrollTo(el: HTMLElement, scrollTop: number, scrollHeight: number, clientHeight: number) {
  Object.defineProperty(el, 'scrollHeight', { value: scrollHeight, configurable: true })
  Object.defineProperty(el, 'clientHeight', { value: clientHeight, configurable: true })
  fireEvent.scroll(el, { target: { scrollTop } })
}

const topics = {
  topics: [
    { name: 'orders', partitions: 3, replication_factor: 2, isr: 2, internal: false },
    { name: 'payments', partitions: 1, replication_factor: 2, isr: 2, internal: false },
    { name: '__consumer_offsets', partitions: 50, replication_factor: 3, isr: 3, internal: true },
  ],
  as_of: Date.now(),
}

describe('TopicsView', () => {
  it('data one late poll old is still fresh: the chip follows the 30s poll of this page', async () => {
    vi.mocked(client.getTopics).mockResolvedValue({ ...topics, as_of: Date.now() - 50_000 })
    await renderWithRouter(<TopicsView cluster="prod" />, { initialPath: '/c/prod/topics' })

    expect(await screen.findByText(/^5\ds ago$/)).toHaveAttribute('data-staleness', 'fresh')
  })

  it('lists topics, hides internal by default, links to detail via SPA navigation', async () => {
    vi.mocked(client.getTopics).mockResolvedValue(topics)
    await renderWithRouter(<TopicsView cluster="prod" />, { initialPath: '/c/prod/topics/orders' })
    expect(await screen.findByText('orders')).toBeInTheDocument()
    expect(screen.queryByText('__consumer_offsets')).not.toBeInTheDocument()
    // No size column (owner ruling 2026-08-17, librdkafka lacks
    // DescribeLogDirs) and no messages column (owner ruling 2026-08-18,
    // estimates cost one watermark call per partition) — the inventory is
    // a single metadata call. Both return with librdkafka#5333.
    expect(screen.queryByText('size')).not.toBeInTheDocument()
    expect(screen.queryByText('messages')).not.toBeInTheDocument()
    const link = screen.getByRole('link', { name: /orders/ })
    expect(link).toHaveAttribute('href', '/c/prod/topics/orders')
    // router-rendered <Link>, not a plain <a> full-reload anchor: the router
    // marks the link matching the current location as active itself
    expect(link).toHaveAttribute('data-status', 'active')
  })

  it('renders the worst-partition ISR count, unhighlighted when it matches RF', async () => {
    vi.mocked(client.getTopics).mockResolvedValue(topics)
    await renderWithRouter(<TopicsView cluster="prod" />)
    await screen.findByText('orders')
    const row = screen.getByText('orders').closest('tr')!
    const isr = within(row).getByTestId('isr')
    expect(isr).toHaveTextContent('2')
    expect(isr.className).not.toMatch(/amber/)
  })

  it('highlights ISR with a warning background when a partition is under-replicated', async () => {
    vi.mocked(client.getTopics).mockResolvedValue({
      topics: [{ name: 'degraded', partitions: 2, replication_factor: 3, isr: 2, internal: false }],
      as_of: Date.now(),
    })
    await renderWithRouter(<TopicsView cluster="prod" />)
    await screen.findByText('degraded')
    const row = screen.getByText('degraded').closest('tr')!
    const isr = within(row).getByTestId('isr')
    expect(isr).toHaveTextContent('2')
    expect(isr.className).toMatch(/bg-amber/)
  })

  it('encodes topic names with spaces and slashes in the detail link href', async () => {
    vi.mocked(client.getTopics).mockResolvedValue({
      topics: [
        { name: 'order events', partitions: 1, replication_factor: 1, isr: 1, internal: false },
        { name: 'a/b', partitions: 1, replication_factor: 1, isr: 1, internal: false },
      ],
      as_of: Date.now(),
    })
    await renderWithRouter(<TopicsView cluster="prod" />)
    expect(await screen.findByText('order events')).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'order events' })).toHaveAttribute(
      'href',
      '/c/prod/topics/order%20events',
    )
    expect(screen.getByRole('link', { name: 'a/b' })).toHaveAttribute('href', '/c/prod/topics/a%2Fb')
  })

  it('filter narrows instantly, the clear button resets it, and show-internal reveals internals', async () => {
    vi.mocked(client.getTopics).mockResolvedValue(topics)
    await renderWithRouter(<TopicsView cluster="prod" />)
    await screen.findByText('orders')
    await userEvent.type(screen.getByPlaceholderText('filter topics…'), 'pay')
    expect(screen.queryByText('orders')).not.toBeInTheDocument()
    expect(screen.getByText('payments')).toBeInTheDocument()
    await userEvent.click(screen.getByRole('button', { name: 'clear filter' }))
    expect(screen.getByText('orders')).toBeInTheDocument() // list restored
    await userEvent.click(screen.getByRole('switch', { name: /internal/i }))
    expect(screen.getByText('__consumer_offsets')).toBeInTheDocument()
  })

  it('a space in the filter means "and": every term must appear, in any order', async () => {
    vi.mocked(client.getTopics).mockResolvedValue({
      topics: [
        { name: 'public.event.v1', partitions: 3, replication_factor: 2, isr: 2, internal: false },
        { name: 'event.private', partitions: 1, replication_factor: 2, isr: 2, internal: false },
        { name: 'public.audit', partitions: 1, replication_factor: 2, isr: 2, internal: false },
      ],
      as_of: Date.now(),
    })
    await renderWithRouter(<TopicsView cluster="prod" />)
    await screen.findByText('public.audit')
    await userEvent.type(screen.getByPlaceholderText('filter topics…'), 'event public')
    expect(screen.getByText('public.event.v1')).toBeInTheDocument()
    expect(screen.queryByText('event.private')).not.toBeInTheDocument()
    expect(screen.queryByText('public.audit')).not.toBeInTheDocument()
  })

  it('the show-internal switch says what it hides', async () => {
    vi.mocked(client.getTopics).mockResolvedValue(topics)
    await renderWithRouter(<TopicsView cluster="prod" />)
    await screen.findByText('orders')
    const label = screen.getByRole('switch', { name: /internal/i }).closest('label')!
    expect(label).not.toHaveAttribute('title')
    expect(within(label.parentElement!).getByTestId('hint')).toHaveAttribute(
      'title',
      "hidden: Kafka's own __ topics, the schema registry's _schemas, and Kafka Streams changelog, repartition and join topics (best effort: only those its naming or application group proves)",
    )
  })

  it('show-internal switch label is content-sized, not stretched to fill the row', async () => {
    vi.mocked(client.getTopics).mockResolvedValue(topics)
    await renderWithRouter(<TopicsView cluster="prod" />)
    await screen.findByText('orders')
    const label = screen.getByRole('switch', { name: /internal/i }).closest('label')
    expect(label?.className).toMatch(/\bw-fit\b/)
  })

  it('the RF and ISR column headers each explain themselves through a question mark', async () => {
    vi.mocked(client.getTopics).mockResolvedValue(topics)
    await renderWithRouter(<TopicsView cluster="prod" />)
    await screen.findByText('orders')
    const rf = screen.getByRole('columnheader', { name: /^RF/ })
    expect(rf).not.toHaveAttribute('title')
    expect(within(rf).getByTestId('hint')).toHaveAttribute('title', 'replication factor')
    const isr = screen.getByRole('columnheader', { name: /^ISR/ })
    expect(within(isr).getByTestId('hint')).toHaveAttribute('title', 'in-sync replicas (worst partition)')
    expect(document.querySelector('abbr')).toBeNull()
  })

  it('a failed background refresh keeps the topic list visible with a compact error banner', async () => {
    vi.mocked(client.getTopics)
      .mockResolvedValueOnce(topics)
      .mockRejectedValueOnce(
        new client.ApiError(504, 'kafka_timeout', 'fetch metadata timed out', 'prod', true),
      )
    const { queryClient } = await renderWithRouter(<TopicsView cluster="prod" />)
    await screen.findByText('orders') // initial load succeeded
    await queryClient.refetchQueries({ queryKey: ['topics', 'prod'] })
    await waitFor(() => expect(screen.getByTestId('panel-error-banner')).toBeInTheDocument())
    expect(screen.getByText('orders')).toBeInTheDocument() // stale data stays visible
    expect(screen.queryByText(/retriable/i)).not.toBeInTheDocument() // banner, not the full-block takeover
  })

  it('scrolls only inside the list: the panel owns a scroller and no ancestor scrolls', async () => {
    vi.mocked(client.getTopics).mockResolvedValue(topics)
    await renderWithRouter(<TopicsView cluster="prod" />)
    await screen.findByText('orders')
    const scroller = screen.getByTestId('list-scroller')
    expect(scroller.className).toContain('overflow-y-auto')
    expect(within(scroller as HTMLElement).getByRole('table')).toBeInTheDocument()
    for (let p = scroller.parentElement; p; p = p.parentElement) {
      expect(p.className || '').not.toContain('overflow-y-auto')
    }
  })

  it('renders the first window of a large list, while the title states the real total', async () => {
    vi.mocked(client.getTopics).mockResolvedValue(manyTopics(250))
    await renderWithRouter(<TopicsView cluster="prod" />)
    await screen.findByText('topic-000')
    expect(screen.getAllByTestId('isr')).toHaveLength(100)
    expect(screen.getByText('250 topics')).toBeInTheDocument()
  })

  it('extends the window when the reader nears the bottom, keeping every loaded row', async () => {
    vi.mocked(client.getTopics).mockResolvedValue(manyTopics(250))
    await renderWithRouter(<TopicsView cluster="prod" />)
    await screen.findByText('topic-000')
    scrollTo(screen.getByTestId('list-scroller'), 2800, 3300, 600)
    await waitFor(() => expect(screen.getAllByTestId('isr')).toHaveLength(200))
    expect(screen.getByText('topic-000')).toBeInTheDocument()
    scrollTo(screen.getByTestId('list-scroller'), 6000, 6600, 600)
    await waitFor(() => expect(screen.getAllByTestId('isr')).toHaveLength(250))
  })

  it('a changed filter resets the window: the new list starts from its own top', async () => {
    vi.mocked(client.getTopics).mockResolvedValue(manyTopics(250))
    await renderWithRouter(<TopicsView cluster="prod" />)
    await screen.findByText('topic-000')
    scrollTo(screen.getByTestId('list-scroller'), 2800, 3300, 600)
    await waitFor(() => expect(screen.getAllByTestId('isr')).toHaveLength(200))
    await userEvent.type(screen.getByLabelText('filter topics'), 'topic')
    await userEvent.click(screen.getByRole('button', { name: /clear/i }))
    expect(screen.getAllByTestId('isr')).toHaveLength(100)
  })

  it('copies the topic name without navigating when the row copy button is clicked', async () => {
    const writeText = vi.fn().mockResolvedValue(undefined)
    Object.assign(navigator, { clipboard: { writeText } })
    vi.mocked(client.getTopics).mockResolvedValue(topics)
    const { router } = await renderWithRouter(<TopicsView cluster="prod" />, { initialPath: '/c/prod/topics' })
    await screen.findByText('orders')
    await userEvent.click(screen.getByRole('button', { name: 'copy orders' }))
    expect(writeText).toHaveBeenCalledWith('orders')
    expect(await screen.findByText(/copied/i)).toBeInTheDocument()
    expect(router.state.location.pathname).toBe('/c/prod/topics')
  })
})
