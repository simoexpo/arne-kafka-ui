import { describe, expect, it, vi } from 'vitest'
import { screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { renderWithRouter } from '../test/utils'
import { ConsumersTab } from './ConsumersTab'
import * as client from '../api/client'
import type { TopicConsumers, TopicGroupLag } from '../api/types'

vi.mock('../api/client', async (importOriginal) => ({
  ...(await importOriginal<typeof client>()),
  getTopicConsumers: vi.fn(),
  getThroughput: vi.fn(),
}))

type Half = Omit<TopicConsumers, 'roster_as_of' | 'not_running_groups_on_cluster'>

const NOTHING: Half = { topic: 'orders', groups: [], unchecked: [], as_of: 1000 }

const whole = (half: Half, stopped = 0): TopicConsumers => ({ ...half, roster_as_of: 1, not_running_groups_on_cluster: stopped })

function halvesAnswer(running: Half, notRunning: Half | Promise<TopicConsumers>, stopped = 0) {
  vi.mocked(client.getTopicConsumers).mockImplementation(async (_cluster, _topic, groups) =>
    groups === 'running' ? whole(running, stopped) : notRunning instanceof Promise ? notRunning : whole(notRunning, stopped),
  )
}

const runningAnswers = (running: Half) => halvesAnswer(running, { ...NOTHING, as_of: running.as_of })

const row = (group_id: string, state: string): TopicGroupLag => ({
  group_id,
  state,
  total_lag: 0,
  unreadable_partitions: 0,
  error: null,
  partitions: [],
})

const NO_SAMPLES = { topic: 'orders', samples: [], as_of: null }

describe('the consumer groups, filled in two steps', () => {
  const panel = () => screen.getByRole('heading', { name: 'Consumer groups' }).closest('section')!
  const namesListed = () => within(panel()).getAllByRole('group').map((r) => within(r).getByRole('link').getAttribute('aria-label')!.replace('open ', ''))

  it('lists the running groups first and the stopped ones below them, each by name', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue(NO_SAMPLES)
    halvesAnswer(
      { ...NOTHING, groups: [row('shipping', 'Stable'), row('billing', 'Stable')] },
      { ...NOTHING, groups: [row('nightly', 'Empty'), row('archive', 'Empty')] },
    )

    await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)

    await screen.findByText('nightly')
    expect(namesListed()).toEqual(['billing', 'shipping', 'archive', 'nightly'])
    expect(screen.getAllByRole('heading').map((h) => h.textContent)).toEqual(['Throughput', 'Consumer groups'])
  })

  it('asks for each half on its own', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue(NO_SAMPLES)
    halvesAnswer(NOTHING, NOTHING)

    await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)

    await screen.findByText(/no consumer groups are reading this topic/i)
    const asked = vi.mocked(client.getTopicConsumers).mock.calls.map(([cluster, topic, groups]) => [cluster, topic, groups])
    expect(asked).toContainEqual(['prod', 'orders', 'running'])
    expect(asked).toContainEqual(['prod', 'orders', 'not_running'])
  })

  it('shows the running groups at once and says how many stopped groups are still being checked', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue(NO_SAMPLES)
    halvesAnswer({ ...NOTHING, groups: [row('billing', 'Stable')] }, new Promise<TopicConsumers>(() => {}), 118)

    await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)

    expect(await within(panel()).findByText('billing')).toBeInTheDocument()
    expect(within(panel()).getByText(/checking 118 stopped groups/i)).toBeInTheDocument()
  })

  it('does not call the topic unread while the stopped groups are still being checked', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue(NO_SAMPLES)
    halvesAnswer(NOTHING, new Promise<TopicConsumers>(() => {}), 3)

    await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)

    await within(panel()).findByText(/checking 3 stopped groups/i)
    expect(screen.queryByText(/no consumer groups are reading this topic/i)).toBeNull()
  })

  it('does not call the topic unread when the stopped groups could not be checked at all', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue(NO_SAMPLES)
    halvesAnswer(NOTHING, Promise.reject(new Error('request timed out after 15s')))

    await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)

    await within(panel()).findByTestId('stopped-groups-failed', {}, { timeout: 4000 })
    expect(screen.queryByText(/no consumer groups are reading this topic/i)).toBeNull()
  })

  it('stops saying it is checking once the stopped groups are in', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue(NO_SAMPLES)
    halvesAnswer(NOTHING, { ...NOTHING, groups: [row('nightly', 'Empty')] }, 118)

    await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)

    await screen.findByText('nightly')
    expect(screen.queryByText(/checking/i)).toBeNull()
  })

  it('does not say it is checking again each time the stopped groups are refreshed', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue(NO_SAMPLES)
    let refreshed: Promise<TopicConsumers> | null = null
    vi.mocked(client.getTopicConsumers).mockImplementation(async (_cluster, _topic, groups) =>
      groups === 'not_running' && refreshed ? refreshed : whole(NOTHING, 118),
    )
    const { queryClient } = await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)
    await screen.findByText(/no consumer groups are reading this topic/i)

    refreshed = new Promise<TopicConsumers>(() => {})
    void queryClient.refetchQueries({ queryKey: ['consumers', 'prod', 'orders', 'not_running'] })

    await waitFor(() => expect(queryClient.isFetching({ queryKey: ['consumers', 'prod', 'orders', 'not_running'] })).toBe(1))
    expect(screen.queryByText(/checking/i)).toBeNull()
  })

  it('lists no stopped group alone while the running groups are still on their first read', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue(NO_SAMPLES)
    vi.mocked(client.getTopicConsumers).mockImplementation(async (_cluster, _topic, groups) =>
      groups === 'running' ? new Promise<TopicConsumers>(() => {}) : whole({ ...NOTHING, groups: [row('nightly', 'Empty')] }),
    )
    const { queryClient } = await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)

    await waitFor(() => expect(queryClient.getQueryData(['consumers', 'prod', 'orders', 'not_running'])).toBeDefined())
    await screen.findByText('no samples yet')
    expect(within(panel()).queryByText('nightly')).toBeNull()
  })

  it('when the running groups cannot be read it says so and still lists the stopped groups it knows', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue(NO_SAMPLES)
    vi.mocked(client.getTopicConsumers).mockImplementation(async (_cluster, _topic, groups) => {
      if (groups === 'running') throw new Error('request timed out after 15s')
      return whole({ ...NOTHING, groups: [row('nightly', 'Empty')] })
    })

    await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)

    expect(await within(panel()).findByText('nightly')).toBeInTheDocument()
    expect(await within(panel()).findByText(/request timed out after 15s/i)).toBeInTheDocument()
  })

  it('when the stopped groups cannot be checked it says so and why, and keeps the running groups listed', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue(NO_SAMPLES)
    halvesAnswer({ ...NOTHING, groups: [row('billing', 'Stable')] }, Promise.reject(new Error('request timed out after 15s')))

    await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)

    const note = await within(panel()).findByTestId('stopped-groups-failed', {}, { timeout: 4000 })
    expect(note).toHaveTextContent(/stopped groups couldn't be checked/i)
    expect(note).toHaveTextContent('request timed out after 15s')
    expect(within(panel()).getByText('billing')).toBeInTheDocument()
    expect(within(panel()).getByTestId('panel-header').querySelector('[data-staleness]')).toHaveAttribute('data-staleness', 'failed')
  })

  it('a consumer that stops stays listed as rechecking until the stopped groups have caught up, then moves below', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue(NO_SAMPLES)
    const answers = {
      running: { ...whole({ ...NOTHING, groups: [row('billing', 'Stable')] }), roster_as_of: 1 },
      not_running: { ...whole(NOTHING), roster_as_of: 1 },
    }
    vi.mocked(client.getTopicConsumers).mockImplementation(async (_cluster, _topic, groups) => answers[groups])
    const { queryClient } = await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)
    await within(panel()).findByText('billing')

    answers.running = { ...whole({ ...NOTHING, groups: [row('shipping', 'Stable')] }), roster_as_of: 2 }
    await queryClient.refetchQueries({ queryKey: ['consumers', 'prod', 'orders', 'running'] })

    await within(panel()).findByText('shipping')
    const heldOver = within(panel()).getByText('billing').closest('details')!
    expect(within(heldOver).getByText('rechecking')).toBeInTheDocument()
    expect(within(heldOver).getByLabelText('this group just stopped or restarted; its state shows once running and stopped groups have both been read again')).toBeInTheDocument()
    expect(within(heldOver).queryByText('Stable')).toBeNull()
    expect(within(within(panel()).getByText('shipping').closest('details')!).getByText('Stable')).toBeInTheDocument()

    answers.not_running = { ...whole({ ...NOTHING, groups: [row('billing', 'Empty')] }), roster_as_of: 2 }
    await queryClient.refetchQueries({ queryKey: ['consumers', 'prod', 'orders', 'not_running'] })

    await within(panel()).findByText('Empty')
    expect(namesListed()).toEqual(['shipping', 'billing'])
    expect(within(panel()).queryByText('rechecking')).toBeNull()
  })

  it('a consumer that stops is dropped at once while the stopped groups fail from the first request', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue(NO_SAMPLES)
    let running = { ...whole({ ...NOTHING, groups: [row('billing', 'Stable')] }), roster_as_of: 1 }
    vi.mocked(client.getTopicConsumers).mockImplementation(async (_cluster, _topic, groups) => {
      if (groups === 'not_running') throw new Error('request timed out after 15s')
      return running
    })
    const { queryClient } = await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)
    await within(panel()).findByText('billing')
    await within(panel()).findByTestId('stopped-groups-failed')

    running = { ...whole({ ...NOTHING, groups: [row('shipping', 'Stable')] }), roster_as_of: 2 }
    await queryClient.refetchQueries({ queryKey: ['consumers', 'prod', 'orders', 'running'] })

    await within(panel()).findByText('shipping')
    expect(within(panel()).queryByText('billing')).toBeNull()
  })

  it('the one chip shows the older of the two answers', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue(NO_SAMPLES)
    halvesAnswer({ ...NOTHING, as_of: Date.now() }, { ...NOTHING, as_of: Date.now() - 20_000 })

    await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)

    await screen.findByText(/no consumer groups are reading this topic/i)
    expect(within(panel()).getByTestId('panel-header')).toHaveTextContent(/^Consumer groups2\ds ago$/)
  })

  it('discloses in one note the groups neither half could check', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue(NO_SAMPLES)
    halvesAnswer(
      { ...NOTHING, unchecked: [{ group_id: 'mid-rebalance', error: 'Broker: Not coordinator for group' }] },
      { ...NOTHING, unchecked: [{ group_id: 'ghost', error: 'Broker: Not coordinator for group' }] },
    )

    await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)

    await screen.findByText(/no consumer groups are reading this topic/i)
    const note = within(panel()).getByTestId('unchecked-groups')
    expect(note).toHaveTextContent("2 groups couldn't be checked")
    expect(note).toHaveTextContent('mid-rebalance')
    expect(note).toHaveTextContent('ghost')
  })

  it('names once a group that neither half could check', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue(NO_SAMPLES)
    const ghost = { group_id: 'ghost', error: 'Broker: Not coordinator for group' }
    halvesAnswer({ ...NOTHING, unchecked: [ghost] }, { ...NOTHING, unchecked: [ghost] })

    await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)

    await screen.findByText(/no consumer groups are reading this topic/i)
    expect(within(panel()).getByTestId('unchecked-groups')).toHaveTextContent(/^1 group couldn't be checked.*: ghost \(Broker: Not coordinator for group\)$/)
  })
})

describe('ConsumersTab', () => {
  // "no samples yet" already covers the empty state; a dash next to it would
  // be a second unknown-marker saying the same thing.
  it('renders no rate placeholder when there are no samples', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue({ topic: 'orders', samples: [], as_of: null })
    runningAnswers({ topic: 'orders', groups: [], unchecked: [], as_of: 1000 })
    await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)
    await screen.findByText('no samples yet')
    expect(screen.queryByTestId('current-rate')).toBeNull()
  })

  // Owner ruling 2026-08-22: clicking a row expands it (kept), so the way to
  // the group's own page is a separate link on the row — one that must NOT
  // also toggle the expansion.
  it('opens the group page in a new tab, leaving this page and the row expansion as they were', async () => {
    const user = userEvent.setup()
    vi.mocked(client.getThroughput).mockResolvedValue({ topic: 'orders', samples: [], as_of: null })
    runningAnswers({
      topic: 'orders',
      groups: [{
        group_id: 'billing', state: 'Stable', total_lag: 3, unreadable_partitions: 0, error: null,
        partitions: [{ topic: 'orders', partition: 0, committed_offset: 1, end_offset: 4, lag: 3 }],
      }],
      unchecked: [],
      as_of: 1000,
    })
    const { router } = await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)
    await screen.findByText('billing')
    const here = router.state.location.pathname
    const link = screen.getByRole('link', { name: /open billing/i })
    expect(link).toHaveAttribute('href', '/c/prod/consumers/billing')
    expect(link).toHaveAttribute('target', '_blank')
    expect(link).toHaveAttribute('rel', 'noreferrer')
    expect(link).toHaveAttribute('title', "open this group's page in a new tab")
    const row = link.closest('details')!
    expect(row.open).toBe(false)
    await user.click(link)
    expect(router.state.location.pathname).toBe(here)
    expect(row.open).toBe(false)
  })

  it('renders current rate and consumer groups with lag', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue({
      topic: 'orders',
      samples: [
        { ts_ms: 1000, msgs_per_sec: 2.0, window_ms: 10_000, continuous: true, bytes_per_sec: null },
        { ts_ms: 2000, msgs_per_sec: 5.5, window_ms: 10_000, continuous: true, bytes_per_sec: null },
      ],
      as_of: 2000,
    })
    runningAnswers({
      topic: 'orders',
      groups: [{
        group_id: 'billing', state: 'Stable', total_lag: 7, unreadable_partitions: 0, error: null,
        partitions: [{ topic: 'orders', partition: 0, committed_offset: 35, end_offset: 42, lag: 7 }],
      }],
      unchecked: [],
      as_of: Date.now(),
    })
    await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)
    expect(await screen.findByTestId('current-rate')).toBeInTheDocument()
    expect(screen.getByText('billing')).toBeInTheDocument()
    expect(screen.getByText('7')).toBeInTheDocument()
    // lag data carries its own sample timestamp, distinct from the throughput panel's
    expect(screen.getByText('just now')).toBeInTheDocument()
  })

  // Owner ruling 2026-08-19: each section's freshness chip belongs at the
  // right of that section's own header, not floating inside its body.
  it('each panel carries its own freshness chip in its header', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue({
      topic: 'orders',
      samples: [{ ts_ms: Date.now(), msgs_per_sec: 1, window_ms: 10_000, continuous: true, bytes_per_sec: null }],
      as_of: Date.now(),
    })
    runningAnswers({
      topic: 'orders', groups: [], unchecked: [], as_of: Date.now(),
    })
    await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)
    await screen.findByText(/no consumer groups are reading this topic/i)
    const headers = screen.getAllByTestId('panel-header')
    const throughput = headers.find((h) => h.textContent?.includes('Throughput'))!
    const consumers = headers.find((h) => h.textContent?.includes('Consumer groups'))!
    expect(throughput).toHaveTextContent(/just now/i)
    expect(consumers).toHaveTextContent(/just now/i)
  })

  // The counter must say what window it measured: a rate taken across a
  // return visit's gap is an average over that gap, not a current rate.
  it('labels the rate with its window when the sample spans a gap', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue({
      topic: 'orders',
      samples: [{ ts_ms: Date.now(), msgs_per_sec: 0.4, window_ms: 180_000, continuous: false, bytes_per_sec: null }],
      as_of: Date.now(),
    })
    runningAnswers({ topic: 'orders', groups: [], unchecked: [], as_of: Date.now() })
    await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)
    expect(await screen.findByTestId('current-rate')).toBeInTheDocument()
    expect(screen.getByTestId('rate-window')).toHaveTextContent(/3m/)
  })

  it('a rate measured over one ordinary interval needs no window caveat', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue({
      topic: 'orders',
      samples: [{ ts_ms: Date.now(), msgs_per_sec: 5.5, window_ms: 10_000, continuous: true, bytes_per_sec: null }],
      as_of: Date.now(),
    })
    runningAnswers({ topic: 'orders', groups: [], unchecked: [], as_of: Date.now() })
    await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)
    expect(await screen.findByTestId('current-rate')).toBeInTheDocument()
    expect(screen.queryByTestId('rate-window')).not.toBeInTheDocument()
  })

  it('shows empty state when no group consumes the topic', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue({ topic: 'orders', samples: [], as_of: null })
    runningAnswers({ topic: 'orders', groups: [], unchecked: [], as_of: 1000 })
    await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)
    expect(await screen.findByText(/no consumer groups are reading this topic/i)).toBeInTheDocument()
  })

  // Owner ruling 2026-08-19: an assigned group with no committed offset is
  // Owner ruling 2026-08-20: one rule everywhere a lag total is shown — the
  // partitions we read prove a floor, and the tooltip says the rest is unread.
  it('states a topic total as a lower bound when one of its partitions is unreadable', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue({ topic: 'orders', samples: [], as_of: null })
    runningAnswers({
      topic: 'orders',
      groups: [{
        group_id: 'billing', state: 'Stable', total_lag: 4_200, unreadable_partitions: 1,
        error: null, partitions: [],
      }],
      unchecked: [],
      as_of: 1000,
    })
    await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)
    expect(await screen.findByText('billing')).toBeInTheDocument()
    const lag = screen.getByTestId('group-lag')
    expect(lag).toHaveTextContent('≥ 4.2k')
    expect(lag).not.toHaveAttribute('title')
    expect(within(lag.parentElement!).getByTestId('hint')).toHaveAttribute('title', expect.stringContaining('1 partition(s)'))
  })

  // consuming — where it reads is its own business until it commits — so it is
  // listed with an undetermined lag, never a fake 0.
  it('shows an assigned group that has not committed with a dash instead of zero lag', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue({ topic: 'orders', samples: [], as_of: null })
    runningAnswers({
      topic: 'orders',
      groups: [{ group_id: 'fresh', state: 'Stable', total_lag: null, unreadable_partitions: 0, error: null, partitions: [] }],
      unchecked: [],
      as_of: 1000,
    })
    await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)
    expect(await screen.findByText('fresh')).toBeInTheDocument()
    const lag = screen.getByTestId('group-lag')
    expect(lag).toHaveTextContent('—')
    expect(lag).not.toHaveAttribute('title')
    expect(within(lag.parentElement!).getByTestId('hint')).toHaveAttribute('title', expect.stringContaining("hasn't committed"))
    expect(screen.queryByText('0')).not.toBeInTheDocument()
  })

  it('attributes a failed lag lookup to Kafka on the row that failed', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue({ topic: 'orders', samples: [], as_of: null })
    runningAnswers({
      topic: 'orders',
      groups: [{
        group_id: 'billing', state: 'Stable', total_lag: null, unreadable_partitions: 0,
        error: 'Broker: Not coordinator for group', partitions: [],
      }],
      unchecked: [],
      as_of: 1000,
    })
    await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)
    expect(await screen.findByText('billing')).toBeInTheDocument()
    expect(within(screen.getByTestId('group-lag').parentElement!).getByTestId('hint')).toHaveAttribute(
      'title',
      "Kafka couldn't read this group's offsets: Broker: Not coordinator for group",
    )
  })

  it('discloses groups it could not check instead of dropping them silently', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue({ topic: 'orders', samples: [], as_of: null })
    runningAnswers({
      topic: 'orders',
      groups: [],
      unchecked: [
        { group_id: 'ghost-a', error: 'Broker: Not coordinator for group' },
        { group_id: 'ghost-b', error: 'Broker: Not coordinator for group' },
      ],
      as_of: 1000,
    })
    await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)
    const note = await screen.findByTestId('unchecked-groups')
    expect(note).toHaveTextContent(/2 groups couldn't be checked/i)
    expect(note).toHaveTextContent('ghost-a')
    expect(note).toHaveTextContent('Broker: Not coordinator for group')
  })

  it('caption states the sparkline span so the chart never lies about its window', async () => {
    vi.mocked(client.getThroughput).mockResolvedValue({
      topic: 'orders',
      samples: [{ ts_ms: 1000, msgs_per_sec: 2.0, window_ms: 10_000, continuous: true, bytes_per_sec: null }],
      as_of: 1000,
    })
    runningAnswers({ topic: 'orders', groups: [], unchecked: [], as_of: 1000 })
    await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)
    expect(await screen.findByText('last 15m')).toBeInTheDocument()
  })

  it('excludes samples older than 15 minutes before the newest sample from the sparkline', async () => {
    const newest = 20 * 60_000 // 20 minutes on the sample clock
    vi.mocked(client.getThroughput).mockResolvedValue({
      topic: 'orders',
      samples: [
        { ts_ms: 0, msgs_per_sec: 999, window_ms: 10_000, continuous: true, bytes_per_sec: null }, // 20 min before newest -> excluded
        { ts_ms: newest - 10 * 60_000, msgs_per_sec: 3.0, window_ms: 10_000, continuous: true, bytes_per_sec: null }, // 10 min before -> included
        { ts_ms: newest, msgs_per_sec: 5.5, window_ms: 10_000, continuous: true, bytes_per_sec: null },
      ],
      as_of: newest,
    })
    runningAnswers({ topic: 'orders', groups: [], unchecked: [], as_of: newest })
    await renderWithRouter(<ConsumersTab cluster="prod" topic="orders" />)
    await screen.findByTestId('current-rate')
    const svg = screen.getByRole('img', { name: /throughput/i })
    const polyline = svg.querySelector('polyline')
    // only 2 of the 3 samples fall within the 15m window -> only 2 points plotted
    expect(polyline?.getAttribute('points')?.trim().split(' ')).toHaveLength(2)
  })
})
