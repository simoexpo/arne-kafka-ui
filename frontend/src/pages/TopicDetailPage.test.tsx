import { useState } from 'react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { renderWithRouter } from '../test/utils'
import { FakeEventSource } from '../test/fake-event-source'
import { TopicDetailView } from './TopicDetailPage'
import * as client from '../api/client'

vi.mock('../api/client', async (importOriginal) => ({
  ...(await importOriginal<typeof client>()),
  getTopicDetail: vi.fn(),
  getTopicConsumers: vi.fn().mockResolvedValue({ topic: 'orders', groups: [], unchecked: [], as_of: 0, roster_as_of: 0, not_running_groups_on_cluster: 0 }),
  getThroughput: vi.fn().mockResolvedValue({ topic: 'orders', samples: [], as_of: null }),
  getClusters: vi.fn().mockResolvedValue({
    clusters: [{ name: 'prod', status: 'healthy', broker_count: 1, error: null, bootstrap: 'b:9092', sasl: null, actions: { reset_offsets: true, publish: true } }],
    version: null,
  }),
  publishCheck: vi.fn().mockResolvedValue({ actions: { reset_offsets: true, publish: true }, schema: { key: null, value: null }, blocked: null, as_of: 0 }),
  publishMessages: vi.fn(),
}))

const confirmPublish = async () => {
  await userEvent.click(within(screen.getByRole('dialog')).getByRole('button', { name: 'Publish' }))
  await new Promise((r) => setTimeout(r, 650))
  await userEvent.click(screen.getByRole('button', { name: /^Confirm: / }))
}

// The default tab is Messages, which mounts a Timeline that opens a real
// EventSource on render (timeline page load + live tail) — every test here
// renders TopicDetailView regardless of which tab it then interacts with, so
// FakeEventSource must be installed even for Partitions/Activity/Config-only
// tests.
beforeEach(() => FakeEventSource.install())
afterEach(() => FakeEventSource.uninstall())

const detail = {
  name: 'orders',
  partitions: [
    { id: 0, leader: 1, replicas: [1, 2], isr: [1, 2], start_offset: 0, end_offset: 42 },
    { id: 1, leader: 2, replicas: [2, 1], isr: [2], start_offset: 5, end_offset: 40 },
  ],
  configs: [
    { name: 'retention.ms', value: '604800000', is_default: false },
    { name: 'cleanup.policy', value: 'delete', is_default: true },
    { name: 'retention.bytes', value: '-1', is_default: true },
    { name: 'max.message.bytes', value: '1048576', is_default: true },
  ],
  authorized_operations: null,
  as_of: Date.now(),
}

describe('TopicDetailView', () => {
  it('offers to publish on a cluster that opted into edits', async () => {
    vi.mocked(client.getTopicDetail).mockResolvedValue(detail)
    await renderWithRouter(<TopicDetailView cluster="prod" topic="orders" />)
    await userEvent.click(await screen.findByRole('button', { name: 'Publish' }))
    expect(screen.getByRole('dialog', { name: 'publish messages' })).toBeInTheDocument()
  })

  it('closes the publish window once everything is delivered and confirms where it landed', async () => {
    vi.mocked(client.getTopicDetail).mockResolvedValue(detail)
    vi.mocked(client.publishMessages).mockResolvedValue({ published: [{ partition: 1, offset: 40, error: null }], as_of: Date.now() })
    await renderWithRouter(<TopicDetailView cluster="prod" topic="orders" />)
    await userEvent.click(await screen.findByRole('button', { name: 'Publish' }))
    await userEvent.type(screen.getByLabelText('value'), 'hello')
    await vi.waitFor(() => expect(within(screen.getByRole('dialog')).getByRole('button', { name: 'Publish' })).toBeEnabled())
    await confirmPublish()
    expect(await screen.findByText('published 1 message at p1·40')).toBeInTheDocument()
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
  })

  it('republishes a message from the list through the publish window, filled with it', async () => {
    vi.mocked(client.getTopicDetail).mockResolvedValue(detail)
    await renderWithRouter(<TopicDetailView cluster="prod" topic="orders" />)
    await vi.waitFor(() => expect(FakeEventSource.instances.length).toBeGreaterThan(0))
    await act(async () => {
      FakeEventSource.instances[0].emit('match', {
        partition: 0, offset: 41, timestamp_ms: 1_754_900_000_000,
        key: { encoding: 'utf8', text: 'order-42', schema_id: null, error: null },
        value: { encoding: 'utf8', text: 'paid', schema_id: null, error: null },
        headers: [],
      })
      FakeEventSource.instances[0].emit('page_end', { cursor: null, exhausted: true })
    })
    await userEvent.click(await screen.findByTestId('message-row-toggle'))
    await userEvent.click(screen.getByRole('button', { name: 'republish' }))
    const dialog = screen.getByRole('dialog', { name: 'publish messages' })
    expect(within(dialog).getByLabelText('key')).toHaveValue('order-42')
    expect(within(dialog).getByLabelText('value')).toHaveValue('paid')
  })

  it('drops the publish confirmation and an open publish window when the page moves to another topic', async () => {
    vi.mocked(client.getTopicDetail).mockResolvedValue(detail)
    vi.mocked(client.publishMessages).mockResolvedValue({ published: [{ partition: 1, offset: 40, error: null }], as_of: Date.now() })
    function TwoTopics() {
      const [topic, setTopic] = useState('orders')
      return (
        <>
          <button type="button" onClick={() => setTopic('payments')}>go to payments</button>
          <button type="button" onClick={() => setTopic('refunds')}>go to refunds</button>
          <TopicDetailView cluster="prod" topic={topic} />
        </>
      )
    }
    await renderWithRouter(<TwoTopics />)
    await userEvent.click(await screen.findByRole('button', { name: 'Publish' }))
    await userEvent.type(screen.getByLabelText('value'), 'hello')
    await vi.waitFor(() => expect(within(screen.getByRole('dialog')).getByRole('button', { name: 'Publish' })).toBeEnabled())
    await confirmPublish()
    expect(await screen.findByText('published 1 message at p1·40')).toBeInTheDocument()
    await userEvent.click(screen.getByRole('button', { name: 'go to payments' }))
    expect(screen.queryByText('published 1 message at p1·40')).not.toBeInTheDocument()
    await userEvent.click(await screen.findByRole('button', { name: 'Publish' }))
    expect(screen.getByRole('dialog', { name: 'publish messages' })).toHaveTextContent('payments')
    await userEvent.click(screen.getByRole('button', { name: 'go to refunds' }))
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
  })

  it('has no publish button on a cluster that only opted into offset resets', async () => {
    vi.mocked(client.getTopicDetail).mockResolvedValue(detail)
    vi.mocked(client.getClusters).mockResolvedValueOnce({
      clusters: [{ name: 'prod', status: 'healthy', broker_count: 1, error: null, bootstrap: 'b:9092', sasl: null, actions: { reset_offsets: true, publish: false } }],
      version: null,
    })
    await renderWithRouter(<TopicDetailView cluster="prod" topic="orders" />)
    await screen.findByText('orders')
    await vi.waitFor(() => expect(client.getClusters).toHaveBeenCalled())
    expect(screen.queryByRole('button', { name: 'Publish' })).not.toBeInTheDocument()
  })

  it('shows what the key may do on the topic next to its name, marking rights that change it', async () => {
    vi.mocked(client.getTopicDetail).mockResolvedValue({ ...detail, authorized_operations: ['READ', 'DESCRIBE', 'WRITE'] })
    await renderWithRouter(<TopicDetailView cluster="prod" topic="orders" />, {
      initialPath: '/c/prod/topics/orders?tab=partitions',
    })
    expect(await screen.findByText('WRITE')).toHaveAttribute('data-mutating', 'true')
    expect(screen.getByText('READ')).toHaveAttribute('data-mutating', 'false')
  })

  it('keeps the topic name whole in a narrow header: the row wraps and the rights take the leftover width', async () => {
    vi.mocked(client.getTopicDetail).mockResolvedValue({ ...detail, authorized_operations: ['READ', 'DESCRIBE', 'WRITE'] })
    await renderWithRouter(<TopicDetailView cluster="prod" topic="orders" />, {
      initialPath: '/c/prod/topics/orders?tab=partitions',
    })
    const title = screen.getByRole('heading', { name: /orders/ })
    expect(title.parentElement).toHaveClass('flex-wrap')
    expect(title).toHaveClass('break-all')
    expect((await screen.findByTestId('access-ops')).parentElement).toHaveClass('flex-1', 'basis-48')
  })

  it('shows nothing about rights when the broker reports none', async () => {
    vi.mocked(client.getTopicDetail).mockResolvedValue(detail)
    await renderWithRouter(<TopicDetailView cluster="prod" topic="orders" />, {
      initialPath: '/c/prod/topics/orders?tab=partitions',
    })
    await screen.findByText('orders')
    expect(screen.queryByTestId('access-ops')).not.toBeInTheDocument()
  })

  // Owner ruling 2026-08-19: reloading a tabbed page must keep you on the
  // tab you were reading, so the selected tab lives in the URL.
  it('opens the tab named in the URL instead of resetting to the first one', async () => {
    vi.mocked(client.getTopicDetail).mockResolvedValue(detail)
    await renderWithRouter(<TopicDetailView cluster="prod" topic="orders" />, {
      initialPath: '/c/prod/topics/orders?tab=partitions',
    })
    expect(screen.getByRole('tab', { name: 'Partitions' })).toHaveAttribute('aria-selected', 'true')
    expect(screen.getByRole('tab', { name: 'Messages' })).toHaveAttribute('aria-selected', 'false')
  })

  it('an unknown tab in the URL falls back to the first tab rather than a blank body', async () => {
    vi.mocked(client.getTopicDetail).mockResolvedValue(detail)
    await renderWithRouter(<TopicDetailView cluster="prod" topic="orders" />, {
      initialPath: '/c/prod/topics/orders?tab=nonsense',
    })
    expect(screen.getByRole('tab', { name: 'Messages' })).toHaveAttribute('aria-selected', 'true')
  })

  it('clicking a tab records it in the URL so the choice survives a reload', async () => {
    vi.mocked(client.getTopicDetail).mockResolvedValue(detail)
    const { router } = await renderWithRouter(<TopicDetailView cluster="prod" topic="orders" />, {
      initialPath: '/c/prod/topics/orders',
    })
    await userEvent.click(screen.getByRole('tab', { name: 'Config' }))
    expect(router.state.location.search).toEqual(expect.objectContaining({ tab: 'config' }))
  })

  it('shows partitions with offsets and flags shrunken ISR', async () => {
    vi.mocked(client.getTopicDetail).mockResolvedValue(detail)
    await renderWithRouter(<TopicDetailView cluster="prod" topic="orders" />)
    await userEvent.click(screen.getByRole('tab', { name: 'Partitions' }))
    expect(await screen.findByText('42')).toBeInTheDocument() // end offset p0
    expect(screen.getByRole('heading', { name: '2 partitions' })).toBeInTheDocument()
    const rows = screen.getAllByTestId('partition-row')
    expect(rows).toHaveLength(2)
    expect(rows[1]).toHaveTextContent('under-replicated') // isr < replicas
  })

  it('config tab summary shows partitions, cleanup policy, and retention with a human hint', async () => {
    vi.mocked(client.getTopicDetail).mockResolvedValue(detail)
    await renderWithRouter(<TopicDetailView cluster="prod" topic="orders" />)
    await userEvent.click(screen.getByRole('tab', { name: 'Config' }))
    expect(await screen.findByTestId('stat-partitions')).toHaveTextContent('2')
    expect(screen.getByRole('heading', { name: 'Summary' })).toBeInTheDocument()
    expect(screen.getByTestId('stat-cleanup.policy')).toHaveTextContent('delete')
    expect(screen.getByTestId('stat-retention.ms')).toHaveTextContent('604800000 (7d)')
    expect(screen.getByTestId('stat-retention.bytes')).toHaveTextContent('∞')
  })

  it('config tab summary swaps retention cards for delete.retention.ms on a compact-only topic', async () => {
    vi.mocked(client.getTopicDetail).mockResolvedValue({
      ...detail,
      configs: [
        { name: 'cleanup.policy', value: 'compact', is_default: false },
        { name: 'delete.retention.ms', value: '86400000', is_default: true },
        { name: 'retention.ms', value: '604800000', is_default: false },
        { name: 'retention.bytes', value: '-1', is_default: true },
      ],
    })
    await renderWithRouter(<TopicDetailView cluster="prod" topic="orders" />)
    await userEvent.click(screen.getByRole('tab', { name: 'Config' }))
    expect(await screen.findByTestId('stat-cleanup.policy')).toHaveTextContent('compact')
    expect(screen.getByTestId('stat-delete.retention.ms')).toHaveTextContent('86400000 (1d)')
    expect(screen.queryByTestId('stat-retention.ms')).not.toBeInTheDocument()
    expect(screen.queryByTestId('stat-retention.bytes')).not.toBeInTheDocument()
  })

  it('config tab summary keeps retention.ms/bytes when policy is compact,delete', async () => {
    vi.mocked(client.getTopicDetail).mockResolvedValue({
      ...detail,
      configs: [
        { name: 'cleanup.policy', value: 'compact,delete', is_default: false },
        { name: 'delete.retention.ms', value: '86400000', is_default: true },
        { name: 'retention.ms', value: '604800000', is_default: false },
        { name: 'retention.bytes', value: '-1', is_default: true },
      ],
    })
    await renderWithRouter(<TopicDetailView cluster="prod" topic="orders" />)
    await userEvent.click(screen.getByRole('tab', { name: 'Config' }))
    expect(await screen.findByTestId('stat-cleanup.policy')).toHaveTextContent('compact,delete')
    expect(screen.getByTestId('stat-retention.ms')).toHaveTextContent('604800000 (7d)')
    expect(screen.getByTestId('stat-retention.bytes')).toHaveTextContent('∞')
    expect(screen.queryByTestId('stat-delete.retention.ms')).not.toBeInTheDocument()
  })

  it('config tab summary shows a dash when cleanup.policy is absent', async () => {
    vi.mocked(client.getTopicDetail).mockResolvedValue({
      ...detail,
      configs: detail.configs.filter((c) => c.name !== 'cleanup.policy'),
    })
    await renderWithRouter(<TopicDetailView cluster="prod" topic="orders" />)
    await userEvent.click(screen.getByRole('tab', { name: 'Config' }))
    expect(await screen.findByTestId('stat-cleanup.policy')).toHaveTextContent('—')
  })

  it('config tab table shows only overridden entries by default', async () => {
    vi.mocked(client.getTopicDetail).mockResolvedValue(detail)
    await renderWithRouter(<TopicDetailView cluster="prod" topic="orders" />)
    await userEvent.click(screen.getByRole('tab', { name: 'Config' }))
    expect(await screen.findByTestId('config-retention.ms')).toHaveTextContent('overridden')
    expect(screen.queryByTestId('config-cleanup.policy')).not.toBeInTheDocument()
    expect(screen.queryByTestId('config-all-retention.ms')).not.toBeInTheDocument() // full table collapsed
  })

  it('config tab shows an empty-state message when nothing is overridden', async () => {
    vi.mocked(client.getTopicDetail).mockResolvedValue({
      ...detail,
      configs: detail.configs.map((c) => ({ ...c, is_default: true })),
    })
    await renderWithRouter(<TopicDetailView cluster="prod" topic="orders" />)
    await userEvent.click(screen.getByRole('tab', { name: 'Config' }))
    expect(await screen.findByText('no overrides — all values are broker defaults')).toBeInTheDocument()
  })

  it('config tab "show all configs" expands the full table with defaults and overrides', async () => {
    vi.mocked(client.getTopicDetail).mockResolvedValue(detail)
    await renderWithRouter(<TopicDetailView cluster="prod" topic="orders" />)
    await userEvent.click(screen.getByRole('tab', { name: 'Config' }))
    await screen.findByTestId('config-retention.ms')
    expect(screen.queryByTestId('config-all-retention.ms')).not.toBeInTheDocument()
    await userEvent.click(screen.getByRole('switch', { name: 'show all configs' }))
    expect(await screen.findByTestId('config-all-retention.ms')).toHaveTextContent('overridden')
    expect(screen.getByTestId('config-all-cleanup.policy')).toHaveTextContent('default')
    expect(screen.getByTestId('config-all-max.message.bytes')).toHaveTextContent('default')
  })

  it('show-all-configs switch label is content-sized, not stretched to fill the row', async () => {
    vi.mocked(client.getTopicDetail).mockResolvedValue(detail)
    await renderWithRouter(<TopicDetailView cluster="prod" topic="orders" />)
    await userEvent.click(screen.getByRole('tab', { name: 'Config' }))
    await screen.findByTestId('config-retention.ms')
    const label = screen.getByRole('switch', { name: 'show all configs' }).closest('label')
    expect(label?.className).toMatch(/\bw-fit\b/)
  })

  it('config tab filter box is hidden until "show all configs" is on', async () => {
    vi.mocked(client.getTopicDetail).mockResolvedValue(detail)
    await renderWithRouter(<TopicDetailView cluster="prod" topic="orders" />)
    await userEvent.click(screen.getByRole('tab', { name: 'Config' }))
    await screen.findByTestId('config-retention.ms')
    expect(screen.queryByLabelText('filter configs')).not.toBeInTheDocument()
    await userEvent.click(screen.getByRole('switch', { name: 'show all configs' }))
    expect(await screen.findByPlaceholderText('filter configs…')).toBeInTheDocument()
  })

  it('config tab filter box narrows the full table to matching names', async () => {
    vi.mocked(client.getTopicDetail).mockResolvedValue(detail)
    await renderWithRouter(<TopicDetailView cluster="prod" topic="orders" />)
    await userEvent.click(screen.getByRole('tab', { name: 'Config' }))
    await userEvent.click(screen.getByRole('switch', { name: 'show all configs' }))
    await userEvent.type(await screen.findByLabelText('filter configs'), 'retention')
    expect(screen.getByTestId('config-all-retention.ms')).toBeInTheDocument()
    expect(screen.getByTestId('config-all-retention.bytes')).toBeInTheDocument()
    expect(screen.queryByTestId('config-all-cleanup.policy')).not.toBeInTheDocument()
    expect(screen.queryByTestId('config-all-max.message.bytes')).not.toBeInTheDocument()
  })

  it('config tab filter box shows a message when nothing matches', async () => {
    vi.mocked(client.getTopicDetail).mockResolvedValue(detail)
    await renderWithRouter(<TopicDetailView cluster="prod" topic="orders" />)
    await userEvent.click(screen.getByRole('tab', { name: 'Config' }))
    await userEvent.click(screen.getByRole('switch', { name: 'show all configs' }))
    await userEvent.type(await screen.findByLabelText('filter configs'), 'zzz-nope')
    expect(await screen.findByText('no matching configs')).toBeInTheDocument()
    expect(screen.queryByTestId('config-all-retention.ms')).not.toBeInTheDocument()
  })

  it('config tab filter box resets when the switch is turned off and back on', async () => {
    vi.mocked(client.getTopicDetail).mockResolvedValue(detail)
    await renderWithRouter(<TopicDetailView cluster="prod" topic="orders" />)
    await userEvent.click(screen.getByRole('tab', { name: 'Config' }))
    const toggle = screen.getByRole('switch', { name: 'show all configs' })
    await userEvent.click(toggle)
    await userEvent.type(await screen.findByLabelText('filter configs'), 'retention')
    await userEvent.click(toggle) // off
    await userEvent.click(toggle) // on again
    expect(await screen.findByLabelText('filter configs')).toHaveValue('')
    expect(screen.getByTestId('config-all-cleanup.policy')).toBeInTheDocument()
  })

  it('messages tab is shown by default', async () => {
    vi.mocked(client.getTopicDetail).mockResolvedValue(detail)
    await renderWithRouter(<TopicDetailView cluster="prod" topic="orders" />)
    expect(FakeEventSource.instances[0].url).toBe(
      '/api/clusters/prod/topics/orders/timeline?direction=back&limit=100&anchor=latest',
    )
  })

  it('header has a button to copy the topic name', async () => {
    const writeText = vi.fn().mockResolvedValue(undefined)
    Object.assign(navigator, { clipboard: { writeText } })
    vi.mocked(client.getTopicDetail).mockResolvedValue(detail)
    await renderWithRouter(<TopicDetailView cluster="prod" topic="orders" />)
    await userEvent.click(screen.getByRole('button', { name: 'copy orders' }))
    expect(writeText).toHaveBeenCalledWith('orders')
    expect(await screen.findByText(/copied/i)).toBeInTheDocument()
  })
})
