import { beforeEach, describe, expect, it, vi } from 'vitest'
import { screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { renderWithQuery } from '../test/utils'
import { ResetOffsetsDialog } from './ResetOffsetsDialog'
import * as client from '../api/client'

vi.mock('../api/client', async (importOriginal) => ({
  ...(await importOriginal<typeof client>()),
  previewReset: vi.fn(),
  resetOffsets: vi.fn(),
}))


// Two deliberate clicks, with the double-click guard waited out between them.
const confirm = async (name: string) => {
  await userEvent.click(screen.getByRole('button', { name }))
  await new Promise((r) => setTimeout(r, 650))
  await userEvent.click(screen.getByRole('button', { name: /^Confirm: / }))
}

describe('ResetOffsetsDialog', () => {
  // Publishing alone grants nothing here: the reset button needs its own opt-in.
  const readOnly = { bootstrap: 'b1:9092', sasl: null, actions: { reset_offsets: false, publish: true } }
  beforeEach(() => localStorage.clear())
  const editable = { ...readOnly, actions: { reset_offsets: true, publish: false } }
  const preview = (blocked: string | null) => ({
    group_id: 'billing',
    rows: [
      { topic: 'orders', partition: 0, committed: 35, target: 0 },
      { topic: 'orders', partition: 1, committed: 10, target: 0 },
    ],
    blocked,
    as_of: Date.now(),
  })

  it('previews as soon as it opens, and on a read-only cluster offers the command, no reset button and no reason for its absence', async () => {
    vi.mocked(client.previewReset).mockResolvedValue(preview("cluster 'prod' is read-only: it has not opted into edits (actions: { reset_offsets: true, publish: true })"))
    renderWithQuery(<ResetOffsetsDialog cluster="prod" group="billing" topics={['orders']} connection={readOnly} onClose={() => {}} onDone={() => {}} />)
    const rows = await screen.findAllByTestId('reset-row')
    expect(rows).toHaveLength(2)
    expect(rows[0]).toHaveTextContent('orders')
    expect(rows[0]).toHaveTextContent('35')
    expect(within(rows[0]).getByTestId('reset-target')).toHaveTextContent('0')
    expect(screen.queryByLabelText('target of orders/0')).not.toBeInTheDocument()
    expect(screen.queryByTitle('editable per partition')).not.toBeInTheDocument()
    expect(screen.queryByText(/has not opted into edits/)).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Preview' })).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Reset offsets' })).not.toBeInTheDocument()
    expect(screen.getByTestId('cli-command')).toHaveTextContent('--group billing --reset-offsets --all-topics --to-earliest --execute')
    expect(client.previewReset).toHaveBeenCalledWith('prod', 'billing', { to: 'earliest', topic: null }, expect.anything())
  })

  it('re-previews whenever an option changes, and applies exactly the latest preview', async () => {
    vi.mocked(client.previewReset).mockResolvedValue(preview(null))
    vi.mocked(client.resetOffsets).mockResolvedValue({ applied: [], as_of: Date.now() })
    const onDone = vi.fn()
    renderWithQuery(<ResetOffsetsDialog cluster="prod" group="billing" topics={['orders', 'users']} connection={editable} onClose={() => {}} onDone={onDone} />)
    await screen.findAllByTestId('reset-row')
    await userEvent.click(screen.getByLabelText('a given offset'))
    await userEvent.type(screen.getByLabelText('offset'), '42')
    await userEvent.selectOptions(screen.getByLabelText('topic'), 'users')
    await vi.waitFor(() =>
      expect(client.previewReset).toHaveBeenLastCalledWith('prod', 'billing', { to: 'offset', offset: 42, topic: 'users' }, expect.anything()),
    )
    expect(screen.getByTestId('cli-command')).toHaveTextContent('--topic users --to-offset 42')
    await vi.waitFor(() => expect(screen.getByRole('button', { name: 'Reset offsets' })).toBeEnabled())
    expect(screen.getByTestId('reset-actions')).toBeInTheDocument()
    // One click arms and relabels, nothing is sent; the second, after the
    // double-click guard, applies.
    await userEvent.click(screen.getByRole('button', { name: 'Reset offsets' }))
    expect(screen.getByRole('button', { name: 'Confirm: reset 2 partitions' })).toBeInTheDocument()
    expect(client.resetOffsets).not.toHaveBeenCalled()
    await new Promise((r) => setTimeout(r, 650))
    await userEvent.click(screen.getByRole('button', { name: 'Confirm: reset 2 partitions' }))
    expect(client.resetOffsets).toHaveBeenCalledWith('prod', 'billing', [
      { topic: 'orders', partition: 0, offset: 0 },
      { topic: 'orders', partition: 1, offset: 0 },
    ])
    await vi.waitFor(() => expect(onDone).toHaveBeenCalled())
  })

  it('closes from a corner button, and warns on opening that the group must be stopped first', async () => {
    vi.mocked(client.previewReset).mockResolvedValue(preview(null))
    const onClose = vi.fn()
    renderWithQuery(<ResetOffsetsDialog cluster="prod" group="billing" topics={['orders']} connection={editable} onClose={onClose} onDone={() => {}} />)
    expect(screen.getByText(/stop every member of this group first: a live consumer/i)).toBeInTheDocument()
    expect(screen.queryByText('close')).not.toBeInTheDocument()
    await userEvent.click(screen.getByRole('button', { name: 'close' }))
    expect(onClose).toHaveBeenCalled()
  })

  it('with a given offset every target is editable: a hand-edited one is applied as typed, and the command becomes a --from-file reset with the CSV', async () => {
    vi.mocked(client.previewReset).mockResolvedValue(preview(null))
    vi.mocked(client.resetOffsets).mockResolvedValue({ applied: [], as_of: Date.now() })
    renderWithQuery(<ResetOffsetsDialog cluster="prod" group="billing" topics={['orders']} connection={editable} onClose={() => {}} onDone={() => {}} />)
    await screen.findAllByTestId('reset-row')
    await userEvent.click(screen.getByLabelText('a given offset'))
    await userEvent.type(screen.getByLabelText('offset'), '5')
    await vi.waitFor(() =>
      expect(client.previewReset).toHaveBeenLastCalledWith('prod', 'billing', { to: 'offset', offset: 5, topic: null }, expect.anything()),
    )
    const cell = await screen.findByLabelText('target of orders/1')
    expect(screen.getAllByTitle('editable per partition')).toHaveLength(2)
    await userEvent.clear(cell)
    await userEvent.type(cell, '7')
    expect(screen.getByTestId('cli-command')).toHaveTextContent('--from-file reset.csv --execute')
    expect(screen.getByTestId('cli-command')).not.toHaveTextContent('--to-earliest')
    expect(screen.getByTestId('cli-csv')).toHaveTextContent('orders,0,0 orders,1,7')
    // Whole, never a scroll inside the scrolling command section.
    expect(screen.getByTestId('cli-csv')).not.toHaveClass('overflow-y-auto', 'max-h-32')
    await vi.waitFor(() => expect(screen.getByRole('button', { name: 'Reset offsets' })).toBeEnabled())
    await confirm('Reset offsets')
    expect(client.resetOffsets).toHaveBeenCalledWith('prod', 'billing', [
      { topic: 'orders', partition: 0, offset: 0 },
      { topic: 'orders', partition: 1, offset: 7 },
    ])
  })

  it('a given offset previews at once from the committed positions, so targets can be edited without typing one', async () => {
    vi.mocked(client.previewReset).mockResolvedValue({
      ...preview(null),
      rows: [
        { topic: 'orders', partition: 0, committed: 35, target: 35 },
        { topic: 'orders', partition: 1, committed: 10, target: 10 },
      ],
    })
    renderWithQuery(<ResetOffsetsDialog cluster="prod" group="billing" topics={['orders']} connection={editable} onClose={() => {}} onDone={() => {}} />)
    await screen.findAllByTestId('reset-row')
    await userEvent.click(screen.getByLabelText('a given offset'))
    await vi.waitFor(() =>
      expect(client.previewReset).toHaveBeenLastCalledWith('prod', 'billing', { to: 'committed', topic: null }, expect.anything()),
    )
    expect(await screen.findByLabelText('target of orders/0')).toHaveValue('35')
    expect(screen.getByLabelText('target of orders/1')).toHaveValue('10')
    // nothing to apply and no command until an offset is typed or a target edited
    await vi.waitFor(() => expect(screen.getByRole('button', { name: 'Reset offsets' })).toBeDisabled())
    expect(screen.getByTestId('cli-command')).not.toHaveTextContent('kafka-consumer-groups')
    await userEvent.clear(screen.getByLabelText('target of orders/1'))
    await userEvent.type(screen.getByLabelText('target of orders/1'), '7')
    expect(screen.getByRole('button', { name: 'Reset offsets' })).toBeEnabled()
    expect(screen.getByTestId('cli-command')).toHaveTextContent('--from-file reset.csv')
    expect(screen.getByTestId('cli-csv')).toHaveTextContent('orders,0,35 orders,1,7')
  })

  it('keeps the previous rows on screen while the next preview loads, marked as previewing', async () => {
    vi.mocked(client.previewReset).mockResolvedValueOnce(preview(null)).mockReturnValueOnce(new Promise(() => {}))
    renderWithQuery(<ResetOffsetsDialog cluster="prod" group="billing" topics={['orders']} connection={editable} onClose={() => {}} onDone={() => {}} />)
    await screen.findAllByTestId('reset-row')
    await userEvent.click(screen.getByLabelText('the latest offset'))
    expect(screen.getAllByTestId('reset-row')).toHaveLength(2)
    expect(screen.getByText('previewing…')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Reset offsets' })).toBeDisabled()
  })

  it('a target that is not a number blocks the reset, and leaving the offset option drops every edit with the inputs', async () => {
    vi.mocked(client.previewReset).mockResolvedValue(preview(null))
    renderWithQuery(<ResetOffsetsDialog cluster="prod" group="billing" topics={['orders']} connection={editable} onClose={() => {}} onDone={() => {}} />)
    await screen.findAllByTestId('reset-row')
    await userEvent.click(screen.getByLabelText('a given offset'))
    await userEvent.type(screen.getByLabelText('offset'), '5')
    await vi.waitFor(() => expect(screen.getByRole('button', { name: 'Reset offsets' })).toBeEnabled())
    const cell = screen.getByLabelText('target of orders/1')
    await userEvent.clear(cell)
    await userEvent.type(cell, 'x')
    expect(screen.getByRole('button', { name: 'Reset offsets' })).toBeDisabled()
    await userEvent.click(screen.getByLabelText('the latest offset'))
    await vi.waitFor(() => expect(screen.queryByLabelText('target of orders/1')).not.toBeInTheDocument())
    expect(screen.getAllByTestId('reset-target')[1]).toHaveTextContent('0')
    expect(screen.getByTestId('cli-command')).toHaveTextContent('--to-latest')
    await vi.waitFor(() => expect(screen.getByRole('button', { name: 'Reset offsets' })).toBeEnabled())
  })

  it('names the tool without .sh by default, and a toggle above the command swaps the suffix in and remembers it', async () => {
    vi.mocked(client.previewReset).mockResolvedValue(preview(null))
    renderWithQuery(<ResetOffsetsDialog cluster="prod" group="billing" topics={['orders']} connection={readOnly} onClose={() => {}} onDone={() => {}} />)
    await screen.findAllByTestId('reset-row')
    expect(screen.getByText('kafka-cli command')).toBeInTheDocument()
    expect(screen.queryByText('the same with kafka-cli')).not.toBeInTheDocument()
    expect(screen.getByTestId('cli-command')).toHaveTextContent(/^kafka-consumer-groups --bootstrap-server/)
    const toggle = screen.getByTestId('cli-flavour-toggle')
    expect(toggle).toHaveAttribute('data-mode', 'bare')
    await userEvent.click(toggle)
    expect(toggle).toHaveAttribute('data-mode', 'sh')
    expect(screen.getByTestId('cli-command')).toHaveTextContent(/^kafka-consumer-groups\.sh --bootstrap-server/)
    expect(localStorage.getItem('cliFlavour')).toBe('sh')
  })

  it('on a SASL cluster shows the client.properties to write, with the credentials left as placeholders', async () => {
    vi.mocked(client.previewReset).mockResolvedValue(preview(null))
    const sasl = { mechanism: 'SCRAM-SHA-512', tls: true }
    renderWithQuery(<ResetOffsetsDialog cluster="prod" group="billing" topics={['orders']} connection={{ ...readOnly, sasl }} onClose={() => {}} onDone={() => {}} />)
    await screen.findAllByTestId('reset-row')
    expect(screen.getByTestId('cli-command')).toHaveTextContent('--command-config client.properties')
    const props = screen.getByTestId('cli-properties')
    expect(props).toHaveTextContent('sasl.mechanism=SCRAM-SHA-512')
    expect(props).toHaveTextContent('username="<username>" password="<password>"')
    expect(screen.getByLabelText('copy client.properties')).toBeInTheDocument()
  })

  it('lays the four targets out on two rows, each typed value beside its own option', async () => {
    vi.mocked(client.previewReset).mockResolvedValue(preview(null))
    renderWithQuery(<ResetOffsetsDialog cluster="prod" group="billing" topics={['orders']} connection={readOnly} onClose={() => {}} onDone={() => {}} />)
    await screen.findAllByTestId('reset-row')
    expect(screen.getByRole('group', { name: 'move to' })).toHaveClass('grid-cols-2')
    // Every option row is as tall as the box it may hold, so picking one
    // never shifts the rows around.
    for (const row of document.querySelectorAll('[data-option]')) expect(row).toHaveClass('h-8')
    // No action row at all on a read-only cluster: nothing to leave a gap.
    expect(screen.queryByTestId('reset-actions')).not.toBeInTheDocument()
    expect(screen.queryByLabelText('offset')).not.toBeInTheDocument()
    await userEvent.click(screen.getByLabelText('a given offset'))
    const row = screen.getByLabelText('offset').parentElement!
    expect(within(row).getByLabelText('a given offset')).toBeInTheDocument()
    await userEvent.click(screen.getByLabelText('a given instant'))
    expect(screen.queryByLabelText('offset')).not.toBeInTheDocument()
    expect(within(screen.getByTestId('reset-timestamp-input').closest('[data-option]')!).getByLabelText('a given instant')).toBeInTheDocument()
  })

  it('the preview scrolls inside a capped box so a wide group never grows past the screen', async () => {
    vi.mocked(client.previewReset).mockResolvedValue({
      ...preview(null),
      rows: Array.from({ length: 40 }, (_, i) => ({ topic: 'orders', partition: i, committed: 35, target: 0 })),
    })
    renderWithQuery(<ResetOffsetsDialog cluster="prod" group="billing" topics={['orders']} connection={readOnly} onClose={() => {}} onDone={() => {}} />)
    expect(await screen.findAllByTestId('reset-row')).toHaveLength(40)
    expect(screen.getByText('preview')).toBeInTheDocument()
    expect(screen.getByTestId('reset-preview')).toHaveClass('max-h-48', 'overflow-y-auto')
    expect(screen.getByRole('dialog')).toHaveClass('w-[52rem]', 'max-w-[calc(100vw-2rem)]')
    // Never taller than the viewport minus the same margin above and below;
    // past that, the command section is what scrolls.
    expect(screen.getByRole('dialog').parentElement).toHaveClass('py-24')
    expect(screen.getByRole('dialog')).toHaveClass('max-h-[calc(100vh-12rem)]', 'flex-col')
    expect(screen.getByTestId('cli-command').closest('.overflow-y-auto')).toHaveClass('min-h-0')
  })

  it('shows the failure in place when the broker refuses', async () => {
    vi.mocked(client.previewReset).mockResolvedValue(preview(null))
    vi.mocked(client.resetOffsets).mockRejectedValue(new client.ApiError(409, 'group_active', "group 'billing' has 1 live member(s)", 'prod', false))
    renderWithQuery(<ResetOffsetsDialog cluster="prod" group="billing" topics={['orders']} connection={editable} onClose={() => {}} onDone={() => {}} />)
    await screen.findAllByTestId('reset-row')
    await vi.waitFor(() => expect(screen.getByRole('button', { name: 'Reset offsets' })).toBeEnabled())
    await confirm('Reset offsets')
    expect(await screen.findByText(/1 live member/)).toBeInTheDocument()
  })
})
