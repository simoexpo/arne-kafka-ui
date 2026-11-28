import { describe, expect, it, vi } from 'vitest'
import { act, fireEvent, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { putOnScreen } from '../test/fake-intersection-observer'
import { renderWithRouter } from '../test/utils'
import { GroupsView } from './GroupsPage'
import * as client from '../api/client'

vi.mock('../api/client', async (importOriginal) => ({
  ...(await importOriginal<typeof client>()),
  getGroups: vi.fn(),
  getGroupLag: vi.fn().mockResolvedValue({ groups: [], as_of: Date.now() }),
}))

describe('GroupsView', () => {
  it('lists groups with state and members, and links to detail via SPA navigation', async () => {
    vi.mocked(client.getGroups).mockResolvedValue({
      groups: [
        { group_id: 'billing', state: 'Stable', protocol_type: 'consumer', member_count: 2, group_type: 'Classic' },
        { group_id: 'audit', state: 'Empty', protocol_type: 'consumer', member_count: 0, group_type: 'Classic' },
      ],
      as_of: Date.now(),
    })
    await renderWithRouter(<GroupsView cluster="prod" />, { initialPath: '/c/prod/consumers/billing' })
    expect(await screen.findByText('billing')).toBeInTheDocument()
    expect(screen.getByText('Stable')).toBeInTheDocument()
    const link = screen.getByRole('link', { name: /billing/ })
    expect(link).toHaveAttribute('href', '/c/prod/consumers/billing')
    // router-rendered <Link>, not a plain <a> full-reload anchor: the router
    // marks the link matching the current location as active itself
    expect(link).toHaveAttribute('data-status', 'active')
  })

  it('encodes group ids with spaces and slashes in the detail link href', async () => {
    vi.mocked(client.getGroups).mockResolvedValue({
      groups: [
        { group_id: 'billing team', state: 'Stable', protocol_type: 'consumer', member_count: 1, group_type: 'Classic' },
        { group_id: 'a/b', state: 'Stable', protocol_type: 'consumer', member_count: 1, group_type: 'Classic' },
      ],
      as_of: Date.now(),
    })
    await renderWithRouter(<GroupsView cluster="prod" />)
    expect(await screen.findByText('billing team')).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'billing team' })).toHaveAttribute(
      'href',
      '/c/prod/consumers/billing%20team',
    )
    expect(screen.getByRole('link', { name: 'a/b' })).toHaveAttribute('href', '/c/prod/consumers/a%2Fb')
  })

  // Same affordance as the topics list (owner ruling 2026-08-19): the filter
  // narrows the whole list instantly, client-side, with no extra request.
  it('filter narrows the list instantly and the clear button restores it', async () => {
    vi.mocked(client.getGroups).mockResolvedValue({
      groups: [
        { group_id: 'billing', state: 'Stable', protocol_type: 'consumer', member_count: 1, group_type: 'Classic' },
        { group_id: 'analytics', state: 'Stable', protocol_type: 'consumer', member_count: 1, group_type: 'Classic' },
      ],
      as_of: Date.now(),
    })
    await renderWithRouter(<GroupsView cluster="prod" />)
    await screen.findByText('billing')
    await userEvent.type(screen.getByPlaceholderText('filter consumers…'), 'anal')
    expect(screen.queryByText('billing')).not.toBeInTheDocument()
    expect(screen.getByText('analytics')).toBeInTheDocument()
    await userEvent.click(screen.getByRole('button', { name: 'clear filter' }))
    expect(screen.getByText('billing')).toBeInTheDocument()
  })

  it('a space in the filter means "and": every term must appear, in any order', async () => {
    vi.mocked(client.getGroups).mockResolvedValue({
      groups: [
        { group_id: 'DEV_ACME_Shop_BaseEntitiesConsumer', state: 'Stable', protocol_type: 'consumer', member_count: 1, group_type: 'Classic' },
        { group_id: 'DEV_ACME_Shop_OrdersConsumer', state: 'Stable', protocol_type: 'consumer', member_count: 1, group_type: 'Classic' },
      ],
      as_of: Date.now(),
    })
    await renderWithRouter(<GroupsView cluster="prod" />)
    await screen.findByText('DEV_ACME_Shop_OrdersConsumer')
    await userEvent.type(screen.getByPlaceholderText('filter consumers…'), 'entities shop')
    expect(screen.getByText('DEV_ACME_Shop_BaseEntitiesConsumer')).toBeInTheDocument()
    expect(screen.queryByText('DEV_ACME_Shop_OrdersConsumer')).not.toBeInTheDocument()
  })

  it('the panel title counts what the filter left visible', async () => {
    vi.mocked(client.getGroups).mockResolvedValue({
      groups: [
        { group_id: 'billing', state: 'Stable', protocol_type: 'consumer', member_count: 1, group_type: 'Classic' },
        { group_id: 'analytics', state: 'Stable', protocol_type: 'consumer', member_count: 1, group_type: 'Classic' },
      ],
      as_of: Date.now(),
    })
    await renderWithRouter(<GroupsView cluster="prod" />)
    expect(await screen.findByText('2 groups')).toBeInTheDocument()
    await userEvent.type(screen.getByPlaceholderText('filter consumers…'), 'billing')
    expect(screen.getByText('1 groups')).toBeInTheDocument()
  })

  it('scrolls only inside the list: the panel owns a scroller and no ancestor scrolls', async () => {
    vi.mocked(client.getGroups).mockResolvedValue({
      groups: [{ group_id: 'billing', state: 'Stable', protocol_type: 'consumer', member_count: 1, group_type: 'Classic' }],
      as_of: Date.now(),
    })
    await renderWithRouter(<GroupsView cluster="prod" />)
    await screen.findByText('billing')
    const scroller = screen.getByTestId('list-scroller')
    expect(scroller.className).toContain('overflow-y-auto')
    for (let p = scroller.parentElement; p; p = p.parentElement) {
      expect(p.className || '').not.toContain('overflow-y-auto')
    }
  })

  const blockIndex = (block: Element) => Array.from(block.parentElement!.querySelectorAll('tbody')).indexOf(block as HTMLTableSectionElement)
  const askedGroups = () => vi.mocked(client.getGroupLag).mock.calls.map((call) => call[1])
  const manyGroups = (count: number) =>
    Array.from({ length: count }, (_, i) => ({
      group_id: `g-${String(i).padStart(3, '0')}`,
      state: 'Stable',
      protocol_type: 'consumer',
      group_type: 'Classic',
      member_count: 1,
    }))

  // Lag costs one broker request per group, so the page asks for it only for
  // the blocks of rows on screen.
  it('reads lag only for the block of rows on screen, and for the next block once the reader reaches it', async () => {
    vi.mocked(client.getGroups).mockResolvedValue({ groups: manyGroups(120), as_of: Date.now() })
    vi.mocked(client.getGroupLag).mockResolvedValue({ groups: [], as_of: Date.now() })
    putOnScreen((block) => blockIndex(block) === 0)

    await renderWithRouter(<GroupsView cluster="prod" />)
    await screen.findByText('g-000')

    expect(screen.getAllByTestId('group-row')).toHaveLength(100)
    await waitFor(() => expect(askedGroups()).toHaveLength(1))
    expect(askedGroups()[0]).toEqual(manyGroups(50).map((g) => g.group_id))

    putOnScreen((block) => blockIndex(block) === 1)

    await waitFor(() => expect(askedGroups()).toHaveLength(2))
    expect(askedGroups()[1]).toEqual(manyGroups(100).slice(50).map((g) => g.group_id))
  })

  it('scrolling extends the window without unmounting loaded rows', async () => {
    vi.mocked(client.getGroups).mockResolvedValue({ groups: manyGroups(120), as_of: Date.now() })
    vi.mocked(client.getGroupLag).mockResolvedValue({ groups: [], as_of: Date.now() })
    await renderWithRouter(<GroupsView cluster="prod" />)
    await screen.findByText('g-000')
    expect(screen.getAllByTestId('group-row')).toHaveLength(100)

    const scroller = screen.getByTestId('list-scroller')
    Object.defineProperty(scroller, 'scrollHeight', { value: 3300, configurable: true })
    Object.defineProperty(scroller, 'clientHeight', { value: 600, configurable: true })
    fireEvent.scroll(scroller, { target: { scrollTop: 2800 } })

    await waitFor(() => expect(screen.getAllByTestId('group-row')).toHaveLength(120))
    expect(screen.getByText('g-000')).toBeInTheDocument()
  })

  it('a block that is not on screen asks nothing and shows its rows as not read yet', async () => {
    vi.mocked(client.getGroups).mockResolvedValue({ groups: manyGroups(60), as_of: Date.now() })
    vi.mocked(client.getGroupLag).mockResolvedValue({
      groups: manyGroups(50).map((g) => ({ group_id: g.group_id, total_lag: 1, unreadable_partitions: 0, member_count: null, error: null })),
      as_of: Date.now(),
    })
    putOnScreen((block) => blockIndex(block) === 0)

    await renderWithRouter(<GroupsView cluster="prod" />)
    await waitFor(() => expect(screen.getAllByTestId('group-total-lag')).toHaveLength(50))

    const rows = screen.getAllByTestId('group-row')
    expect(within(rows[49]).getByTestId('group-total-lag')).toHaveTextContent('1')
    expect(within(rows[50]).getByRole('status', { name: /reading/ })).toBeInTheDocument()
    expect(within(rows[50]).queryByTestId('hint')).not.toBeInTheDocument()
    expect(askedGroups().flat()).not.toContain('g-050')
  })

  it('a list that shrank under a deep scroll has its remaining rows read once their block is back on screen', async () => {
    vi.mocked(client.getGroups).mockResolvedValue({ groups: manyGroups(150), as_of: Date.now() })
    vi.mocked(client.getGroupLag).mockResolvedValue({ groups: [], as_of: Date.now() })
    putOnScreen((block) => blockIndex(block) === 1)
    const { queryClient } = await renderWithRouter(<GroupsView cluster="prod" />)
    await screen.findByText('g-000')
    await waitFor(() => expect(askedGroups()).toHaveLength(1))
    vi.mocked(client.getGroupLag).mockResolvedValue({
      groups: [{ group_id: 'next', total_lag: 5, unreadable_partitions: 0, member_count: 3, error: null }],
      as_of: Date.now(),
    })
    const uncounted = { group_id: 'next', state: 'Stable', protocol_type: '', group_type: 'Consumer', member_count: null }

    act(() => {
      queryClient.setQueryData(['groups', 'prod'], { groups: [uncounted], as_of: Date.now() })
    })
    await waitFor(() => expect(screen.getAllByTestId('group-row')).toHaveLength(1))
    expect(askedGroups()).not.toContainEqual(['next'])
    putOnScreen((block) => blockIndex(block) === 0)

    await waitFor(() => expect(askedGroups().at(-1)).toEqual(['next']))
    expect(await screen.findByTestId('group-total-lag')).toHaveTextContent('5')
    expect(screen.getByTestId('group-members')).toHaveTextContent('3')
    expect(screen.queryByRole('status', { name: /reading/ })).not.toBeInTheDocument()
  })

  it('a block that left the screen is no longer refreshed, and is read again when it comes back', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    try {
      vi.mocked(client.getGroups).mockResolvedValue({ groups: manyGroups(3), as_of: Date.now() })
      vi.mocked(client.getGroupLag).mockResolvedValue({ groups: [], as_of: Date.now() })
      await renderWithRouter(<GroupsView cluster="prod" />)
      await screen.findByText('g-000')
      await waitFor(() => expect(askedGroups()).toHaveLength(1))

      putOnScreen(() => false)
      await act(() => vi.advanceTimersByTimeAsync(25_000))
      expect(askedGroups()).toHaveLength(1)

      putOnScreen(() => true)
      await waitFor(() => expect(askedGroups()).toHaveLength(2))
    } finally {
      vi.useRealTimers()
    }
  })

  it('a row whose lag is undetermined shows a dash, not a zero', async () => {
    vi.mocked(client.getGroups).mockResolvedValue({
      groups: [{ group_id: 'fresh', state: 'Stable', protocol_type: 'consumer', member_count: 1, group_type: 'Classic' }],
      as_of: Date.now(),
    })
    vi.mocked(client.getGroupLag).mockResolvedValue({
      groups: [{ group_id: 'fresh', total_lag: null, unreadable_partitions: 0, member_count: null, error: null }],
      as_of: Date.now(),
    })
    await renderWithRouter(<GroupsView cluster="prod" />)
    await screen.findByText('fresh')
    expect(await screen.findByTestId('group-total-lag')).toHaveTextContent('—')
  })

  it('states a group with an unreadable partition as a lower bound, with the reason', async () => {
    vi.mocked(client.getGroups).mockResolvedValue({
      groups: [{ group_id: 'partial', state: 'Stable', protocol_type: 'consumer', member_count: 1, group_type: 'Classic' }],
      as_of: Date.now(),
    })
    vi.mocked(client.getGroupLag).mockResolvedValue({
      groups: [{ group_id: 'partial', total_lag: 12_000, unreadable_partitions: 2, member_count: null, error: null }],
      as_of: Date.now(),
    })
    await renderWithRouter(<GroupsView cluster="prod" />)
    await screen.findByText('partial')
    const cell = await screen.findByTestId('group-total-lag')
    expect(cell).toHaveTextContent('≥ 12.0k')
    expect(cell).not.toHaveAttribute('title')
    expect(within(cell.parentElement!).getByTestId('hint')).toHaveAttribute('title', expect.stringContaining('2 partition(s)'))
  })

  it('a complete lag total needs no question mark', async () => {
    vi.mocked(client.getGroups).mockResolvedValue({
      groups: [{ group_id: 'whole', state: 'Stable', protocol_type: 'consumer', member_count: 1, group_type: 'Classic' }],
      as_of: Date.now(),
    })
    vi.mocked(client.getGroupLag).mockResolvedValue({
      groups: [{ group_id: 'whole', total_lag: 7, unreadable_partitions: 0, member_count: null, error: null }],
      as_of: Date.now(),
    })
    await renderWithRouter(<GroupsView cluster="prod" />)
    expect(await screen.findByTestId('group-total-lag')).toHaveTextContent('7')
    expect(screen.queryByTestId('hint')).not.toBeInTheDocument()
  })

  it('a dash for a group that committed nothing says why through a question mark', async () => {
    vi.mocked(client.getGroups).mockResolvedValue({
      groups: [{ group_id: 'fresh', state: 'Stable', protocol_type: 'consumer', member_count: 1, group_type: 'Classic' }],
      as_of: Date.now(),
    })
    vi.mocked(client.getGroupLag).mockResolvedValue({
      groups: [{ group_id: 'fresh', total_lag: null, unreadable_partitions: 0, member_count: null, error: null }],
      as_of: Date.now(),
    })
    await renderWithRouter(<GroupsView cluster="prod" />)
    const cell = await screen.findByTestId('group-total-lag')
    expect(cell).toHaveTextContent('—')
    expect(within(cell.parentElement!).getByTestId('hint')).toHaveAttribute('title', expect.stringContaining('not committed any offset'))
  })

  it('a dash for a failed lookup carries Kafka\'s error on its question mark', async () => {
    vi.mocked(client.getGroups).mockResolvedValue({
      groups: [{ group_id: 'broken', state: 'Stable', protocol_type: 'consumer', member_count: 1, group_type: 'Classic' }],
      as_of: Date.now(),
    })
    vi.mocked(client.getGroupLag).mockResolvedValue({
      groups: [{ group_id: 'broken', total_lag: null, unreadable_partitions: 0, member_count: null, error: 'Broker: Not coordinator' }],
      as_of: Date.now(),
    })
    await renderWithRouter(<GroupsView cluster="prod" />)
    const cell = await screen.findByTestId('group-total-lag')
    expect(within(cell.parentElement!).getByTestId('hint')).toHaveAttribute(
      'title',
      "Kafka couldn't read this group's offsets: Broker: Not coordinator",
    )
  })

  it('while the visible page is still being read, lag and an unknown member count pulse instead of showing a dash', async () => {
    vi.mocked(client.getGroups).mockResolvedValue({
      groups: [{ group_id: 'next', state: 'Stable', protocol_type: '', group_type: 'Consumer', member_count: null }],
      as_of: Date.now(),
    })
    vi.mocked(client.getGroupLag).mockReturnValueOnce(new Promise(() => {}))
    await renderWithRouter(<GroupsView cluster="prod" />)
    await screen.findByText('next')
    const row = screen.getByTestId('group-row')
    expect(within(row).getAllByRole('status', { name: /reading/ })).toHaveLength(2)
    expect(within(row).getByTestId('group-members')).not.toHaveTextContent('—')
    expect(within(row).queryByTestId('group-total-lag')).not.toBeInTheDocument()
    expect(within(row).queryByTestId('hint')).not.toBeInTheDocument()
  })

  it('a known member count never pulses, whatever the lag batch is doing', async () => {
    vi.mocked(client.getGroups).mockResolvedValue({
      groups: [{ group_id: 'old', state: 'Stable', protocol_type: 'consumer', group_type: 'Classic', member_count: 2 }],
      as_of: Date.now(),
    })
    vi.mocked(client.getGroupLag).mockReturnValueOnce(new Promise(() => {}))
    await renderWithRouter(<GroupsView cluster="prod" />)
    await screen.findByText('old')
    const members = screen.getByTestId('group-members')
    expect(members).toHaveTextContent('2')
    expect(within(members).queryByRole('status')).not.toBeInTheDocument()
  })

  it('a lag batch that failed leaves a dash with its question mark, never an endless pulse', async () => {
    vi.mocked(client.getGroups).mockResolvedValue({
      groups: [{ group_id: 'lost', state: 'Stable', protocol_type: 'consumer', member_count: 1, group_type: 'Classic' }],
      as_of: Date.now(),
    })
    vi.mocked(client.getGroupLag).mockRejectedValue(new Error('boom'))
    await renderWithRouter(<GroupsView cluster="prod" />)
    const cell = await screen.findByTestId('group-total-lag')
    expect(cell).toHaveTextContent('—')
    expect(within(cell.parentElement!).getByTestId('hint')).toHaveAttribute('title', 'no lag reported for this group')
    expect(screen.queryByRole('status', { name: /reading/ })).not.toBeInTheDocument()
  })

  // Owner ruling 2026-08-20: the list must agree with the coordinator. A
  // KIP-848 group's members cannot be counted from the calls this page makes,
  // so it says so rather than printing the classic describe's phantom zero.
  it('names the protocol and withholds an uncountable member count', async () => {
    vi.mocked(client.getGroups).mockResolvedValue({
      groups: [
        { group_id: 'next', state: 'Stable', protocol_type: '', group_type: 'Consumer', member_count: null },
        { group_id: 'old', state: 'Stable', protocol_type: 'consumer', group_type: 'Classic', member_count: 2 },
      ],
      as_of: Date.now(),
    })
    vi.mocked(client.getGroupLag).mockResolvedValue({ groups: [], as_of: Date.now() })
    await renderWithRouter(<GroupsView cluster="prod" />)
    await screen.findByText('next')
    const rows = screen.getAllByTestId('group-row')
    expect(rows[0]).toHaveTextContent('Consumer')
    const members = within(rows[0]).getByTestId('group-members')
    await waitFor(() => expect(members).toHaveTextContent('—'))
    expect(members).not.toHaveAttribute('title')
    expect(within(members).getByTestId('hint')).toHaveAttribute(
      'title',
      "a KIP-848 group's members cannot be counted from this view; open the group to see them",
    )
    expect(rows[1]).toHaveTextContent('Classic')
    expect(rows[1].querySelector('[data-testid="group-members"]')).toHaveTextContent('2')
  })

  // The count the list cannot take arrives with the visible page's lag, so the
  // row fills in rather than staying a dash.
  it('fills an uncountable member count from the visible page batch', async () => {
    vi.mocked(client.getGroups).mockResolvedValue({
      groups: [{ group_id: 'next', state: 'Stable', protocol_type: '', group_type: 'Consumer', member_count: null }],
      as_of: Date.now(),
    })
    vi.mocked(client.getGroupLag).mockResolvedValue({
      groups: [{ group_id: 'next', total_lag: 5, unreadable_partitions: 0, member_count: 3, error: null }],
      as_of: Date.now(),
    })
    await renderWithRouter(<GroupsView cluster="prod" />)
    await screen.findByText('next')
    await waitFor(() => expect(screen.getByTestId('group-members')).toHaveTextContent('3'))
  })

  // A broker too old to report the protocol must not be labelled either way.
  it('falls back to the raw protocol type when the broker cannot name it', async () => {
    vi.mocked(client.getGroups).mockResolvedValue({
      groups: [{ group_id: 'old-broker', state: 'Stable', protocol_type: 'consumer', group_type: 'Unknown', member_count: 1 }],
      as_of: Date.now(),
    })
    vi.mocked(client.getGroupLag).mockResolvedValue({ groups: [], as_of: Date.now() })
    await renderWithRouter(<GroupsView cluster="prod" />)
    await screen.findByText('old-broker')
    const row = screen.getAllByTestId('group-row')[0]
    expect(row).toHaveTextContent('consumer')
    expect(row).not.toHaveTextContent('Unknown')
  })

  it('copies the group id without navigating when the row copy button is clicked', async () => {
    const writeText = vi.fn().mockResolvedValue(undefined)
    Object.assign(navigator, { clipboard: { writeText } })
    vi.mocked(client.getGroups).mockResolvedValue({
      groups: [{ group_id: 'billing', state: 'Stable', protocol_type: 'consumer', member_count: 2, group_type: 'Classic' }],
      as_of: Date.now(),
    })
    const { router } = await renderWithRouter(<GroupsView cluster="prod" />, { initialPath: '/c/prod/consumers' })
    await screen.findByText('billing')
    await userEvent.click(screen.getByRole('button', { name: 'copy billing' }))
    expect(writeText).toHaveBeenCalledWith('billing')
    expect(await screen.findByText(/copied/i)).toBeInTheDocument()
    expect(router.state.location.pathname).toBe('/c/prod/consumers')
  })
})
