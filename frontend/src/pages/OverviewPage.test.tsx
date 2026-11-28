import { describe, expect, it, vi } from 'vitest'
import { screen, within } from '@testing-library/react'
import { renderWithQuery } from '../test/utils'
import { OverviewView } from './OverviewPage'
import * as client from '../api/client'

vi.mock('../api/client', async (importOriginal) => ({
  ...(await importOriginal<typeof client>()),
  getOverview: vi.fn(),
  getTopics: vi.fn(),
  getClusters: vi.fn().mockResolvedValue({ clusters: [] }),
}))

describe('OverviewView', () => {
  it('broker addresses are copyable like other identifiers', async () => {
    vi.mocked(client.getOverview).mockResolvedValue({
      bootstrap: 'b1:9092,b2:9092',
      brokers: [{ id: 1, host: 'b1', port: 9092 }],
      access: { username: null, operations: null },
      controller_id: null,
      topic_count: 2,
      partition_count: 4,
      under_replicated_partitions: 0,
      top_topics: [],
      as_of: Date.now(),
    })
    renderWithQuery(<OverviewView cluster="prod" />)
    expect(await screen.findByLabelText('copy b1:9092')).toBeInTheDocument()
  })

  it('shows the configured bootstrap address next to the nodes the cluster reports', async () => {
    vi.mocked(client.getOverview).mockResolvedValue({
      bootstrap: 'lb.example:9092',
      brokers: [{ id: 1, host: 'b1', port: 9092 }],
      access: { username: null, operations: null },
      controller_id: null,
      topic_count: 0,
      partition_count: 0,
      under_replicated_partitions: 0,
      top_topics: [],
      as_of: Date.now(),
    })
    renderWithQuery(<OverviewView cluster="prod" />)
    expect(await screen.findByText('lb.example:9092')).toBeInTheDocument()
    expect(screen.getByLabelText('copy lb.example:9092')).toBeInTheDocument()
    expect(screen.getByLabelText('copy b1:9092')).toBeInTheDocument()
    const brokers = screen.getByText('Brokers').closest('section')!
    expect(within(brokers).getByRole('separator')).toBeInTheDocument()
    expect(within(brokers).getByText('nodes')).toBeInTheDocument()
  })

  it('the stat strip counts brokers and the Brokers and Access cards keep their own headers', async () => {
    vi.mocked(client.getOverview).mockResolvedValue({
      bootstrap: 'lb.example:9092',
      brokers: [
        { id: 1, host: 'b1', port: 9092 },
        { id: 2, host: 'b2', port: 9092 },
      ],
      access: { username: 'svc-key', operations: ['DESCRIBE'] },
      controller_id: null,
      topic_count: 0,
      partition_count: 0,
      under_replicated_partitions: 0,
      top_topics: [],
      as_of: Date.now(),
    })
    renderWithQuery(<OverviewView cluster="prod" />)
    await screen.findByText('lb.example:9092')
    expect(screen.getByTestId('stat-brokers')).toHaveTextContent('2')
    expect(screen.queryByText('Cluster')).not.toBeInTheDocument()
    const access = screen.getByText('Access').closest('section')!
    expect(access).toHaveTextContent('svc-key')
    expect(screen.getByText('Brokers').closest('section')).toHaveTextContent('b2:9092')
  })

  // Owner ruling 2026-08-18: top topics rank by partition count served by the
  // overview call itself — no watermark-priced message estimates, no second
  // query. Revisit when librdkafka ships DescribeLogDirs (librdkafka#5333).
  it('renders broker count, URP, and top topics by partitions from the overview payload alone', async () => {
    vi.mocked(client.getOverview).mockResolvedValue({
      bootstrap: 'b1:9092,b2:9092',
      brokers: [{ id: 1, host: 'b1', port: 9092 }],
      access: { username: null, operations: null },
      controller_id: null,
      topic_count: 4,
      partition_count: 12,
      under_replicated_partitions: 0,
      top_topics: [
        { name: 'big', partitions: 8 },
        { name: 'small', partitions: 1 },
      ],
      as_of: Date.now(),
    })
    renderWithQuery(<OverviewView cluster="prod" />)
    expect(await screen.findByText('b1:9092')).toBeInTheDocument()
    expect(screen.getByText('12')).toBeInTheDocument() // partition count
    const topTopics = await screen.findAllByTestId('top-topic')
    expect(topTopics[0]).toHaveTextContent('big')
    expect(topTopics[0]).toHaveTextContent('8')
    expect(topTopics[1]).toHaveTextContent('small')
    expect(client.getTopics).not.toHaveBeenCalled()
  })

  it('renders an inline error in every panel when the overview query fails', async () => {
    vi.mocked(client.getOverview).mockRejectedValue(
      new client.ApiError(504, 'kafka_timeout', 'fetch metadata timed out', 'prod', true),
    )
    renderWithQuery(<OverviewView cluster="prod" />)
    const errors = await screen.findAllByText(/kafka_timeout/)
    expect(errors).toHaveLength(4) // stat strip, Brokers, Access, Top topics
  })

  const base = {
    bootstrap: 'b1:9092',
    brokers: [],
    controller_id: null,
    topic_count: 0,
    partition_count: 0,
    under_replicated_partitions: 0,
    top_topics: [],
    as_of: Date.now(),
  }

  it('shows the key and what it may do, and warns when it can change the cluster', async () => {
    vi.mocked(client.getOverview).mockResolvedValue({
      ...base,
      access: { username: 'svc-key', operations: ['DESCRIBE', 'DESCRIBE_CONFIGS', 'ALTER_CONFIGS'] },
    })
    renderWithQuery(<OverviewView cluster="prod" />)
    expect(await screen.findByText('svc-key')).toBeInTheDocument()
    expect(screen.getByText('DESCRIBE')).toBeInTheDocument()
    expect(screen.getByText('ALTER_CONFIGS')).toHaveAttribute('data-mutating', 'true')
    expect(screen.getByText('DESCRIBE')).toHaveAttribute('data-mutating', 'false')
    expect(screen.getByText(/can change this cluster/)).toBeInTheDocument()
  })

  it('a key that can only read is marked read-only', async () => {
    vi.mocked(client.getOverview).mockResolvedValue({
      ...base,
      access: { username: 'reader', operations: ['DESCRIBE', 'DESCRIBE_CONFIGS'] },
    })
    renderWithQuery(<OverviewView cluster="prod" />)
    expect(await screen.findByText('reader')).toBeInTheDocument()
    expect(screen.getByText(/read-only/)).toBeInTheDocument()
    expect(screen.queryByText(/can change this cluster/)).not.toBeInTheDocument()
  })

  it('a key with no cluster-level rights says so, without claiming it is read-only', async () => {
    vi.mocked(client.getOverview).mockResolvedValue({
      ...base,
      access: { username: 'topic-scoped', operations: [] },
    })
    renderWithQuery(<OverviewView cluster="prod" />)
    expect(await screen.findByText('topic-scoped')).toBeInTheDocument()
    expect(screen.getByText(/no cluster-level permissions/i)).toBeInTheDocument()
    expect(screen.getByText(/each topic and group page/i)).toBeInTheDocument()
    expect(screen.queryByText(/read-only/)).not.toBeInTheDocument()
    expect(screen.queryByText(/can change this cluster/)).not.toBeInTheDocument()
  })

  it('says permissions are not reported rather than implying none, and names a credential-less connection', async () => {
    vi.mocked(client.getOverview).mockResolvedValue({
      ...base,
      access: { username: null, operations: null },
    })
    renderWithQuery(<OverviewView cluster="prod" />)
    expect(await screen.findByText(/not reported/)).toBeInTheDocument()
    expect(screen.getByText(/no credentials/)).toBeInTheDocument()
    expect(screen.queryByText(/read-only/)).not.toBeInTheDocument()
  })
})
