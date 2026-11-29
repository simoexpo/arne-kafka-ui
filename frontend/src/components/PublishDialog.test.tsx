import { describe, expect, it, vi } from 'vitest'
import { screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { renderWithQuery } from '../test/utils'
import { PublishDialog } from './PublishDialog'
import * as client from '../api/client'

vi.mock('../api/client', async (importOriginal) => ({
  ...(await importOriginal<typeof client>()),
  publishCheck: vi.fn(),
  publishMessages: vi.fn(),
}))


// Two deliberate clicks, with the double-click guard waited out between them.
const confirm = async (name: string) => {
  await userEvent.click(screen.getByRole('button', { name }))
  await new Promise((r) => setTimeout(r, 650))
  await userEvent.click(screen.getByRole('button', { name: /^Confirm: / }))
}

describe('PublishDialog', () => {
  const onPublished = vi.fn()
  const open = (editable: boolean, blocked: string | null, schema = { key: null, value: null } as { key: string | null; value: string | null }) => {
    onPublished.mockClear()
    vi.mocked(client.publishCheck).mockResolvedValue({ editable, schema, blocked, as_of: Date.now() })
    renderWithQuery(<PublishDialog cluster="prod" topic="orders" onClose={() => {}} onPublished={onPublished} />)
  }

  it('closes from a corner button instead of a text link', async () => {
    vi.mocked(client.publishCheck).mockResolvedValue({ editable: true, schema: { key: null, value: null }, blocked: null, as_of: Date.now() })
    const onClose = vi.fn()
    renderWithQuery(<PublishDialog cluster="prod" topic="orders" onClose={onClose} onPublished={() => {}} />)
    expect(await screen.findByRole('dialog')).toHaveClass('w-[56rem]', 'max-w-[calc(100vw-2rem)]')
    expect(screen.getByRole('dialog').parentElement).toHaveClass('py-12')
    expect(screen.getByRole('dialog').parentElement).not.toHaveClass('overflow-y-auto')
    expect(screen.getByRole('dialog')).toHaveClass('max-h-[calc(100vh-6rem)]', 'flex-col')
    expect(screen.getByLabelText('value').closest('.overflow-y-auto')).toHaveClass('min-h-0')
    expect(screen.queryByText('close')).not.toBeInTheDocument()
    await userEvent.click(screen.getByRole('button', { name: 'close' }))
    expect(onClose).toHaveBeenCalled()
  })

  it('refuses a topic with a registered schema, saying the feature is not available for it', async () => {
    open(true, "topic 'orders' has a registered AVRO schema; publishing to schema-encoded topics is not available yet", { key: null, value: 'AVRO' })
    expect(await screen.findByText(/registered AVRO schema/)).toBeInTheDocument()
    await userEvent.type(screen.getByLabelText('value'), 'hello')
    expect(screen.getByRole('button', { name: 'Publish' })).toBeDisabled()
  })

  it('publishes one message with its key, headers and partition, and hands over where it landed', async () => {
    open(true, null)
    vi.mocked(client.publishMessages).mockResolvedValue({ published: [{ partition: 2, offset: 7, error: null }], as_of: Date.now() })
    await screen.findByRole('dialog')
    await userEvent.type(screen.getByLabelText('key'), 'k1')
    await userEvent.type(screen.getByLabelText('value'), '{{"a":1}')
    await userEvent.type(screen.getByLabelText('headers'), 'source=arne')
    await userEvent.type(screen.getByLabelText('partition'), '2')
    await vi.waitFor(() => expect(screen.getByRole('button', { name: 'Publish' })).toBeEnabled())
    await confirm('Publish')
    expect(client.publishMessages).toHaveBeenCalledWith('prod', 'orders', [
      { key: 'k1', value: '{"a":1}', headers: [{ key: 'source', value: 'arne' }], partition: 2 },
    ], 'java')
    await vi.waitFor(() => expect(onPublished).toHaveBeenCalledWith([{ partition: 2, offset: 7, error: null }]))
  })

  it('opens filled with the message being republished and sends it as shown', async () => {
    onPublished.mockClear()
    vi.mocked(client.publishCheck).mockResolvedValue({ editable: true, schema: { key: null, value: null }, blocked: null, as_of: Date.now() })
    vi.mocked(client.publishMessages).mockResolvedValue({ published: [{ partition: 0, offset: 9, error: null }], as_of: Date.now() })
    const prefill = { key: 'order-42', value: '{"total": 99}', headers: [{ key: 'trace-id', value: 'abc' }, { key: 'source', value: 'a=b' }], partition: null }
    renderWithQuery(<PublishDialog cluster="prod" topic="orders" onClose={() => {}} onPublished={onPublished} prefill={prefill} />)
    await screen.findByRole('dialog')
    expect(screen.getByLabelText('key')).toHaveValue('order-42')
    expect(screen.getByLabelText('value')).toHaveValue('{"total": 99}')
    expect(screen.getByLabelText('headers')).toHaveValue('trace-id=abc\nsource=a=b')
    await vi.waitFor(() => expect(screen.getByRole('button', { name: 'Publish' })).toBeEnabled())
    await confirm('Publish')
    expect(client.publishMessages).toHaveBeenCalledWith('prod', 'orders', [prefill], 'java')
  })

  it('opens on a tombstone when the message being republished has no value', async () => {
    vi.mocked(client.publishCheck).mockResolvedValue({ editable: true, schema: { key: null, value: null }, blocked: null, as_of: Date.now() })
    renderWithQuery(<PublishDialog cluster="prod" topic="orders" onClose={() => {}} onPublished={() => {}} prefill={{ key: 'order-42', value: null, headers: [], partition: null }} />)
    await screen.findByRole('dialog')
    expect(screen.getByLabelText('tombstone (null value)')).toBeChecked()
    expect(screen.getByLabelText('value')).toBeDisabled()
  })

  it('stays open saying which message was not delivered', async () => {
    open(true, null)
    vi.mocked(client.publishMessages).mockResolvedValue({
      published: [{ partition: 2, offset: 7, error: null }, { partition: null, offset: null, error: 'message timed out' }],
      as_of: Date.now(),
    })
    await screen.findByRole('dialog')
    await userEvent.click(screen.getByLabelText('a list'))
    const list = screen.getByLabelText('messages (JSON array)')
    await userEvent.clear(list)
    await userEvent.paste('[{"value":"a"},{"value":"b"}]')
    await confirm('Publish')
    const delivered = await screen.findByTestId('published-0')
    expect(delivered).toHaveTextContent('partition 2')
    expect(delivered).toHaveTextContent('offset 7')
    expect(screen.getByTestId('published-1')).toHaveTextContent('message timed out')
    expect(onPublished).not.toHaveBeenCalled()
  })

  it('places by key as the Java client does unless librdkafka is chosen', async () => {
    open(true, null)
    vi.mocked(client.publishMessages).mockResolvedValue({ published: [{ partition: 0, offset: 1, error: 'refused' }], as_of: Date.now() })
    await screen.findByRole('dialog')
    expect(screen.getByLabelText('partitioner')).toHaveValue('java')
    await userEvent.selectOptions(screen.getByLabelText('partitioner'), 'librdkafka')
    await userEvent.type(screen.getByLabelText('value'), 'hello')
    await vi.waitFor(() => expect(screen.getByRole('button', { name: 'Publish' })).toBeEnabled())
    await confirm('Publish')
    expect(client.publishMessages).toHaveBeenCalledWith('prod', 'orders', [
      { key: null, value: 'hello', headers: [], partition: null },
    ], 'librdkafka')
  })

  it('takes a JSON list, serialising object values, and names a parse error instead of sending', async () => {
    open(true, null)
    vi.mocked(client.publishMessages).mockResolvedValue({ published: [], as_of: Date.now() })
    await screen.findByRole('dialog')
    await userEvent.click(screen.getByLabelText('a list'))
    const list = screen.getByLabelText('messages (JSON array)')
    await userEvent.clear(list)
    await userEvent.paste('[{"key":"a","value":{"n":1}},{"value":"plain"},{"value":null}]')
    await vi.waitFor(() => expect(screen.getByRole('button', { name: 'Publish' })).toBeEnabled())
    await confirm('Publish')
    expect(client.publishMessages).toHaveBeenCalledWith('prod', 'orders', [
      { key: 'a', value: '{"n":1}', headers: [], partition: null },
      { key: null, value: 'plain', headers: [], partition: null },
      { key: null, value: null, headers: [], partition: null },
    ], 'java')
    await userEvent.clear(list)
    await userEvent.paste('{"not": "a list"}')
    expect(screen.getByText(/must be a JSON array/)).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Publish' })).toBeDisabled()
  })

})
