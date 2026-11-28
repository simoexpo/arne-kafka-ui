import { describe, expect, it, vi } from 'vitest'
import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { renderWithRouter } from '../test/utils'
import { GroupDetailView } from './GroupDetailPage'
import * as client from '../api/client'
import type { GroupDetail } from '../api/types'

vi.mock('../api/client', async (importOriginal) => ({
  ...(await importOriginal<typeof client>()),
  getGroupDetail: vi.fn(),
  getClusters: vi.fn().mockResolvedValue({
    clusters: [{ name: 'prod', status: 'healthy', broker_count: 1, error: null, bootstrap: 'b:9092', sasl: null, actions: { reset_offsets: true, publish: true } }],
    version: null,
  }),
  previewReset: vi.fn(),
}))

describe('GroupDetailView', () => {
  const detail = (over: Partial<GroupDetail> = {}): GroupDetail => ({
    group_id: 'billing',
    state: 'Stable',
    members: [{ member_id: 'm-1', client_id: 'billing-app', client_host: '/10.0.0.5', assigned: [] }],
    partitions: [
      { topic: 'orders', partition: 0, committed_offset: 35, end_offset: 42, lag: 7 },
      { topic: 'orders', partition: 1, committed_offset: 10, end_offset: 12, lag: 2 },
      { topic: 'users', partition: 0, committed_offset: 5, end_offset: 5, lag: 0 },
    ],
    unreadable_partitions: 0,
    assignment_strategy: 'range',
    group_type: 'Classic',
    authorized_operations: null,
    as_of: Date.now(),
    ...over,
  })

  it('shows what the key may do on the group, marking rights that change it', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail({ authorized_operations: ['READ', 'DESCRIBE', 'DELETE'] }))
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    expect(await screen.findByText('DELETE')).toHaveAttribute('data-mutating', 'true')
    expect(screen.getByText('READ')).toHaveAttribute('data-mutating', 'false')
  })

  it('shows nothing about rights when the broker reports none', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail())
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    await screen.findByText('billing')
    expect(screen.queryByTestId('access-ops')).not.toBeInTheDocument()
  })

  it('only the partition lag table scrolls, never the page, like the topic page', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail())
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    const table = (await screen.findAllByTestId('partition-row'))[0].closest('table')!
    expect(table.parentElement).toHaveClass('overflow-y-auto')
    const lag = screen.getByText('Partition lag').closest('section')!
    expect(lag).toHaveClass('min-h-0', 'flex-1')
    expect(lag.parentElement).toHaveClass('h-full', 'flex-col')
    expect(lag.parentElement).not.toHaveClass('overflow-y-auto')
  })

  it('offers to reset the offsets, previewing against the topics the group commits on', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail())
    vi.mocked(client.previewReset).mockResolvedValue({ group_id: 'billing', rows: [], blocked: null, as_of: Date.now() })
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    await userEvent.click(await screen.findByRole('button', { name: 'Reset offsets' }))
    const dialog = screen.getByRole('dialog', { name: 'reset offsets' })
    expect(within(dialog).getByLabelText('topic')).toContainHTML('<option value="users">users</option>')
    expect(within(dialog).getByTestId('cli-command')).toHaveTextContent('--bootstrap-server b:9092 --group billing')
  })

  // Owner ruling 2026-08-20: broker order is arbitrary and reshuffles between
  // polls, which makes a ten-member roster unreadable. Sorted by client id,
  // and the header states how many there are so nobody counts rows.
  it('lists members in a stable order and states how many there are', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail({
      members: [
        { member_id: 'm3', client_id: 'worker-3', client_host: '/10.0.0.3', assigned: [] },
        { member_id: 'm1', client_id: 'worker-1', client_host: '/10.0.0.1', assigned: [] },
        { member_id: 'm2', client_id: 'worker-2', client_host: '/10.0.0.2', assigned: [] },
      ],
    }))
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    const items = await screen.findAllByTestId('group-member')
    expect(items.map((li) => li.textContent?.split(' ')[0])).toEqual(['worker-1', 'worker-2', 'worker-3'])
    const header = screen.getAllByTestId('panel-header').find((h) => h.textContent?.includes('Members'))!
    expect(header).toHaveTextContent('3')
    // Owner ruling 2026-08-20: the count and nothing else — state and protocol
    // are group facts and live in the Group card.
    expect(header).not.toHaveTextContent('Stable')
    expect(header).not.toHaveTextContent('Classic')
  })

  // Owner ruling 2026-08-20: the group's own facts sit together in the Group
  // card — what it consumes on the first row, how it behaves on the second,
  // named by assignor class.
  it('states the strategy, status and protocol on the group card', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail({ group_type: 'Consumer' }))
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    expect(await screen.findByTestId('stat-assignment strategy')).toHaveTextContent('Range')
    expect(screen.getByTestId('stat-status')).toHaveTextContent('Stable')
    expect(screen.getByTestId('stat-protocol')).toHaveTextContent('Consumer')
  })

  it('names the assignment strategy by its class', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail({ assignment_strategy: 'cooperative-sticky' }))
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    expect(await screen.findByTestId('stat-assignment strategy')).toHaveTextContent('CooperativeSticky')
  })

  // Owner ruling 2026-08-20: both rows share one column template, so each
  // figure sits under the one above it — no per-row content sizing.
  it('lays both rows on the same columns', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail())
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    const first = (await screen.findByTestId('stat-topics')).parentElement!
    const second = screen.getByTestId('stat-assignment strategy').parentElement!
    expect(first).not.toBe(second)
    // the same template on both, whatever the ratio is
    expect(first.className).toMatch(/grid-cols-\[[^\]]+\]/)
    expect(second.className.match(/grid-cols-\[[^\]]+\]/)?.[0])
      .toBe(first.className.match(/grid-cols-\[[^\]]+\]/)?.[0])
    // what it consumes on top, how it behaves below
    expect(first.lastElementChild).toBe(screen.getByTestId('stat-total lag'))
    expect(second.lastElementChild).toBe(screen.getByTestId('stat-protocol'))
    // nothing is pushed to an edge any more
    expect(second.lastElementChild!.className).not.toMatch(/text-right/)
  })

  // An unknown protocol is passed through, never mapped to a wrong class: a
  // custom assignor or a KIP-848 group must read as what the broker said.
  it('passes an unrecognised assignor through untranslated', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail({ assignment_strategy: 'uniform' }))
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    expect(await screen.findByTestId('stat-assignment strategy')).toHaveTextContent('uniform')
  })

  // An empty group negotiated nothing — saying "Range" would be an invention.
  it('does not invent a strategy for a group with no members', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail({ assignment_strategy: '', members: [], state: 'Empty' }))
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    expect(await screen.findByText('no active members')).toBeInTheDocument()
    expect(screen.getByTestId('stat-assignment strategy')).toHaveTextContent('—')
  })

  // Found by benchmarking Arne against other tools (2026-08-22): a live group
  // that has never committed has NO position to be behind — the list page says
  // "—", but this page summed zero rows into a confident "total lag 0".
  it('does not claim zero lag for a group that has never committed', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail({
      partitions: [],
      unreadable_partitions: 0,
      members: [{ member_id: 'm1', client_id: 'worker-1', client_host: '/10.0.0.1', assigned: [] }],
    }))
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    const total = await screen.findByTestId('stat-total lag')
    expect(total).not.toHaveTextContent('0')
    expect(total).toHaveTextContent('—')
    expect(within(total).getByTestId('hint')).toHaveAttribute('title', expect.stringContaining('committed'))
  })

  it('links each partition row back to its topic page', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail())
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    await screen.findAllByTestId('partition-row')
    const links = screen.getAllByRole('link', { name: 'orders' })
    expect(links[0]).toHaveAttribute('href', '/c/prod/topics/orders')
  })

  // The lag table says which partitions are behind; only the assignment says
  // WHO is behind. Both come from calls the page already makes.
  it('names the member that owns each partition', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail({
      members: [
        { member_id: 'm1', client_id: 'worker-1', client_host: '/10.0.0.1',
          assigned: [{ topic: 'orders', partitions: [0, 1] }] },
        { member_id: 'm2', client_id: 'worker-2', client_host: '/10.0.0.2',
          assigned: [{ topic: 'users', partitions: [0] }] },
      ],
    }))
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    const rows = await screen.findAllByTestId('partition-row')
    expect(rows.map((r) => r.querySelector('[data-testid="partition-owner"]')?.textContent))
      .toEqual(['worker-1', 'worker-1', 'worker-2'])
  })

  // Lag on a partition nobody owns is nobody's job to work off — the case
  // worth spotting during an incident.
  it('marks a partition that no live member owns', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail({
      members: [
        { member_id: 'm1', client_id: 'worker-1', client_host: '/10.0.0.1',
          assigned: [{ topic: 'orders', partitions: [0] }] },
      ],
    }))
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    const rows = await screen.findAllByTestId('partition-row')
    const owners = rows.map((r) => r.querySelector('[data-testid="partition-owner"]')?.textContent)
    expect(owners).toEqual(['worker-1', 'unassigned', 'unassigned'])
    const [owned, orphan] = rows.map((r) => within(r).getByTestId('partition-owner'))
    expect(within(owned).queryByTestId('hint')).not.toBeInTheDocument()
    expect(orphan).not.toHaveAttribute('title')
    expect(within(orphan).getByTestId('hint')).toHaveAttribute('title', expect.stringContaining('no live member'))
  })

  // More members than partitions: the standbys own nothing and the page says
  // so, instead of looking like ten working consumers.
  it('marks a member that owns no partition as idle', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail({
      members: [
        { member_id: 'm1', client_id: 'worker-1', client_host: '/10.0.0.1',
          assigned: [{ topic: 'orders', partitions: [0, 1] }] },
        { member_id: 'm2', client_id: 'worker-2', client_host: '/10.0.0.2', assigned: [] },
      ],
    }))
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    const items = await screen.findAllByTestId('group-member')
    expect(items[0]).not.toHaveTextContent('idle')
    expect(within(items[0]).queryByTestId('hint')).not.toBeInTheDocument()
    expect(items[1]).toHaveTextContent('idle')
    expect(within(items[1]).getByText('idle')).not.toHaveAttribute('title')
    expect(within(items[1]).getByTestId('hint')).toHaveAttribute('title', expect.stringContaining('holds no partition'))
  })

  // An undecodable blob is not an empty one: claiming "idle" or "unassigned"
  // would be inventing knowledge we do not have.
  it('never calls an undecodable assignment idle or unassigned', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail({
      members: [
        { member_id: 'm1', client_id: 'worker-1', client_host: '/10.0.0.1', assigned: null },
      ],
    }))
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    const items = await screen.findAllByTestId('group-member')
    expect(items[0]).not.toHaveTextContent('idle')
    const rows = screen.getAllByTestId('partition-row')
    const owners = rows.map((r) => r.querySelector('[data-testid="partition-owner"]')?.textContent)
    expect(owners).toEqual(['—', '—', '—'])
    const unknown = within(rows[0]).getByTestId('partition-owner')
    expect(unknown).not.toHaveAttribute('title')
    expect(within(unknown).getByTestId('hint')).toHaveAttribute('title', expect.stringContaining('could not be decoded'))
  })

  // Auto layout handed the slack to the widest header and squeezed the
  // offsets into 70px; the columns are sized on purpose instead.
  it('sizes the lag columns deliberately rather than by content', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail())
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    const table = (await screen.findAllByTestId('partition-row'))[0].closest('table')!
    expect(table.className).toMatch(/table-fixed/)
    const widths = [...table.querySelectorAll('thead th')].map((th) => th.className.match(/\bw-\S+/)?.[0])
    // partition, committed, end and lag are numbers of a known maximum size
    // (offsets in the billions), so they get a fixed width each; the topic
    // name has no bound and takes whatever is left
    expect(widths[0]).toBeUndefined()
    expect(widths.slice(1, 5).every(Boolean)).toBe(true)
    // the two offsets hold the same kind of value, so they get the same room
    expect(widths[2]).toBe(widths[3])
    // a partition number is far shorter than an offset
    expect(widths[1]).not.toBe(widths[2])
  })

  it('a topic name longer than its column wraps instead of running under the next column', async () => {
    const long = 'DEV.ACME.Shop.BaseEntities.SomeVeryLongTopicNameThatNeverEnds.v1'
    const d = detail()
    d.partitions = [{ ...d.partitions[0], topic: long }]
    vi.mocked(client.getGroupDetail).mockResolvedValue(d)
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    const table = (await screen.findAllByTestId('partition-row'))[0].closest('table')!
    expect(table.className).toMatch(/break-all/)
  })

  it('shows members and per-partition lag', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail())
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    expect(await screen.findByText('billing-app')).toBeInTheDocument()
    expect(screen.getAllByText('orders').length).toBeGreaterThan(0)
    expect(screen.getByText('7')).toBeInTheDocument()
  })

  // Owner ruling 2026-08-20: organised like the overview page — a stats panel
  // and the members beside it, with the per-partition table below.
  it('summarises what the group consumes: topics, partitions, total lag', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail())
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    expect(await screen.findByTestId('stat-topics')).toHaveTextContent('2')
    expect(screen.getByTestId('stat-partitions')).toHaveTextContent('3')
    expect(screen.getByTestId('stat-total lag')).toHaveTextContent('9')
  })

  // Owner ruling 2026-08-20: lag is not an alarm — a healthy consumer on a
  // busy topic sits thousands of messages behind and is perfectly fine.
  it('does not colour a non-zero total as a failure', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail())
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    const value = (await screen.findByTestId('stat-total lag')).querySelector('dd')!
    expect(value.className).not.toMatch(/red|amber/)
  })

  // Owner ruling 2026-08-20: the readable sum is worth stating as a lower
  // bound — "unknown" throws away a magnitude the operator needs — but it
  // must never read as a complete total, hence `>=` plus the tooltip.
  it('states the readable total as a lower bound when a partition could not be read', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail({ unreadable_partitions: 2 }))
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    const total = await screen.findByTestId('stat-total lag')
    expect(total).toHaveTextContent('≥ 9')
    expect(within(total).getByTestId('hint')).toHaveAttribute('title', expect.stringContaining('2 partition(s)'))
    // the partitions it commits on include the ones we could not read
    expect(screen.getByTestId('stat-partitions')).toHaveTextContent('5')
  })

  it('the group id is copyable and the state is out of the title', async () => {
    const writeText = vi.fn().mockResolvedValue(undefined)
    Object.assign(navigator, { clipboard: { writeText } })
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail())
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    await screen.findByText('billing-app')
    const heading = screen.getByRole('heading', { level: 1 })
    expect(heading).toHaveTextContent('billing')
    expect(heading.parentElement).not.toHaveTextContent('Stable')
    await userEvent.click(screen.getByRole('button', { name: 'copy billing' }))
    expect(writeText).toHaveBeenCalledWith('billing')
    // the state is disclosed as one of the group's own figures
    expect(screen.getByTestId('stat-status')).toHaveTextContent('Stable')
  })

  const rowTopics = () => screen.getAllByTestId('partition-row').map((r) => r.querySelector('td')?.textContent)

  it('shows every topic until one is followed, then only that topic', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail())
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    const follow = await screen.findByLabelText('follow topic')
    expect(follow).toHaveValue('')
    expect(within(follow).getAllByRole('option').map((o) => o.textContent)).toEqual(['all topics', 'orders', 'users'])
    expect(rowTopics()).toEqual(['orders', 'orders', 'users'])

    await userEvent.selectOptions(follow, 'orders')
    expect(rowTopics()).toEqual(['orders', 'orders'])

    await userEvent.selectOptions(follow, '')
    expect(rowTopics()).toEqual(['orders', 'orders', 'users'])
  })

  it('following a topic leaves the group card describing the whole group', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail())
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    await userEvent.selectOptions(await screen.findByLabelText('follow topic'), 'users')
    expect(screen.getByTestId('stat-topics')).toHaveTextContent('2')
    expect(screen.getByTestId('stat-partitions')).toHaveTextContent('3')
    expect(screen.getByTestId('stat-total lag')).toHaveTextContent('9')
  })

  it('the follow-topic dropdown is as large as the reset dialog\'s topic dropdown', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail())
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    const follow = await screen.findByLabelText('follow topic')
    expect(follow).toHaveClass('px-2', 'py-1', 'text-sm')
    expect(follow).not.toHaveClass('text-xs')
  })

  it('offers no topic to follow when the group consumes a single one', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail({
      partitions: [{ topic: 'orders', partition: 0, committed_offset: 35, end_offset: 42, lag: 7 }],
    }))
    await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    await screen.findAllByTestId('partition-row')
    expect(screen.queryByLabelText('follow topic')).not.toBeInTheDocument()
  })

  it('shows every topic again when the followed one leaves the group', async () => {
    vi.mocked(client.getGroupDetail).mockResolvedValue(detail({
      partitions: [
        { topic: 'orders', partition: 0, committed_offset: 35, end_offset: 42, lag: 7 },
        { topic: 'payments', partition: 0, committed_offset: 1, end_offset: 1, lag: 0 },
        { topic: 'users', partition: 0, committed_offset: 5, end_offset: 5, lag: 0 },
      ],
    }))
    const { queryClient } = await renderWithRouter(<GroupDetailView cluster="prod" group="billing" />)
    await userEvent.selectOptions(await screen.findByLabelText('follow topic'), 'payments')
    expect(rowTopics()).toEqual(['payments'])

    vi.mocked(client.getGroupDetail).mockResolvedValue(detail())
    await queryClient.invalidateQueries({ queryKey: ['group', 'prod', 'billing'] })
    await waitFor(() => expect(rowTopics()).toEqual(['orders', 'orders', 'users']))
    expect(screen.getByLabelText('follow topic')).toHaveValue('')
  })

  it('renders 404 error inline', async () => {
    vi.mocked(client.getGroupDetail).mockRejectedValue(
      new client.ApiError(404, 'group_not_found', "consumer group 'ghost' does not exist", 'prod', false),
    )
    await renderWithRouter(<GroupDetailView cluster="prod" group="ghost" />)
    // one per panel: Group, Members, Partition lag — a failing query must not
    // leave a panel looking like it has nothing to show
    const errors = await screen.findAllByText(/group_not_found/)
    expect(errors).toHaveLength(3)
  })
})
