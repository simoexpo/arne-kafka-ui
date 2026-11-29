import { describe, expect, it, vi } from 'vitest'
import { fireEvent, render, screen } from '@testing-library/react'
import { StrictMode } from 'react'
import userEvent from '@testing-library/user-event'
import { MessageRow } from './MessageRow'
import { PILL_SHAPE } from './pillShape'
import type { MessageOut } from '../../api/types'
import { setTimeDisplayMode } from '../../lib/timeDisplayMode'
import { withFixedTZ } from '../../test/timezone'

const msg = (overrides: Partial<MessageOut> = {}): MessageOut => ({
  partition: 2, offset: 1337, timestamp_ms: 1754900000000,
  key: { encoding: 'utf8', text: 'order-42', schema_id: null, error: null },
  value: { encoding: 'json', text: '{"total": 99}', schema_id: null, error: null },
  headers: [{ key: 'trace-id', value: 'abc' }],
  ...overrides,
})

describe('MessageRow', () => {
  it('offers to republish an expanded message, without collapsing it', async () => {
    const onRepublish = vi.fn()
    const onToggle = vi.fn()
    const message = msg()
    render(<MessageRow message={message} expanded onToggle={onToggle} onRepublish={onRepublish} />)
    await userEvent.click(screen.getByRole('button', { name: 'republish' }))
    expect(onRepublish).toHaveBeenCalledWith(message)
    expect(onToggle).not.toHaveBeenCalled()
  })

  it('puts republish on the value heading, beside its copy control', () => {
    render(<MessageRow message={msg()} expanded onToggle={() => {}} onRepublish={() => {}} />)
    const heading = screen.getByRole('button', { name: 'republish' }).closest('div')
    expect(heading).toContainElement(screen.getByRole('button', { name: 'copy value' }))
    expect(heading).not.toContainElement(screen.getByRole('button', { name: 'copy key' }))
  })

  it('offers to republish a message with no value', () => {
    render(<MessageRow message={msg({ value: null })} expanded onToggle={() => {}} onRepublish={() => {}} />)
    expect(screen.getByRole('button', { name: 'republish' })).toBeEnabled()
  })

  it('disables republishing a message whose value did not decode, saying why', () => {
    const undecoded = msg({ value: { encoding: 'decode_error', text: 'AAEC', schema_id: null, error: 'no schema 9' } })
    render(<MessageRow message={undecoded} expanded onToggle={() => {}} onRepublish={() => {}} />)
    const button = screen.getByRole('button', { name: 'republish' })
    expect(button).toBeDisabled()
    expect(button).toHaveAttribute('title', 'the value is decode error: what is shown is not the bytes that were written')
  })

  it('draws republish in the pill shape of the encoding badges, in amber', () => {
    render(<MessageRow message={msg()} expanded onToggle={() => {}} onRepublish={() => {}} />)
    const button = screen.getByRole('button', { name: 'republish' })
    expect(button).toHaveClass(...PILL_SHAPE.split(' '))
    expect(button).toHaveClass('border-amber-300', 'text-amber-700')
    expect(button.className).not.toMatch(/emerald/)
    expect(button.className).not.toContain('dark:disabled:')
  })

  it('has no republish button where publishing is not offered, nor on a collapsed row', () => {
    const { rerender } = render(<MessageRow message={msg()} expanded onToggle={() => {}} />)
    expect(screen.queryByRole('button', { name: 'republish' })).not.toBeInTheDocument()
    rerender(<MessageRow message={msg()} expanded={false} onToggle={() => {}} onRepublish={() => {}} />)
    expect(screen.queryByRole('button', { name: 'republish' })).not.toBeInTheDocument()
  })

  it('disables republishing a message with a binary header, naming the header', () => {
    const lossy = msg({ headers: [{ key: 'span', value: '\ufffd\u0001' }] })
    render(<MessageRow message={lossy} expanded onToggle={() => {}} onRepublish={() => {}} />)
    const button = screen.getByRole('button', { name: 'republish' })
    expect(button).toBeDisabled()
    expect(button).toHaveAttribute('title', "the header 'span' is not text: what is shown is not the bytes that were written")
  })

  it('disables republishing a message whose value is not text, saying why', () => {
    const binary = msg({ value: { encoding: 'bytes', text: 'AAEC', schema_id: null, error: null } })
    render(<MessageRow message={binary} expanded onToggle={() => {}} onRepublish={() => {}} />)
    const button = screen.getByRole('button', { name: 'republish' })
    expect(button).toBeDisabled()
    expect(button).toHaveAttribute('title', 'the value is bytes: what is shown is not the bytes that were written')
  })

  const spacerWidths = (position: HTMLElement) =>
    Array.from(position.querySelectorAll<HTMLElement>('[aria-hidden="true"]')).map((spacer) => spacer.style.width)

  it('pads partition and offset to the column it is given, keeping the text whole', () => {
    const column = { partitionDigits: 2, offsetDigits: 7, reservesInversionSlot: false }
    render(<MessageRow message={msg()} expanded={false} onToggle={() => {}} positionColumn={column} />)
    expect(spacerWidths(screen.getByText('p2·1337'))).toEqual(['1ch', '3ch'])
  })

  it('pads nothing when its numbers already fill the column, or when it is given none', () => {
    const column = { partitionDigits: 1, offsetDigits: 4, reservesInversionSlot: false }
    const { rerender } = render(<MessageRow message={msg()} expanded={false} onToggle={() => {}} positionColumn={column} />)
    expect(spacerWidths(screen.getByText('p2·1337'))).toEqual([])
    rerender(<MessageRow message={msg()} expanded={false} onToggle={() => {}} />)
    expect(spacerWidths(screen.getByText('p2·1337'))).toEqual([])
  })

  it('keeps the inversion slot empty on an in-order row when the column reserves it', () => {
    const column = { partitionDigits: 1, offsetDigits: 4, reservesInversionSlot: true }
    const { rerender } = render(<MessageRow message={msg()} expanded={false} onToggle={() => {}} positionColumn={column} />)
    expect(screen.getByTestId('ts-inversion-slot')).toBeInTheDocument()
    expect(screen.queryByTestId('ts-inversion')).not.toBeInTheDocument()
    rerender(<MessageRow message={msg()} tsInverted expanded={false} onToggle={() => {}} positionColumn={column} />)
    expect(screen.queryByTestId('ts-inversion-slot')).not.toBeInTheDocument()
    expect(screen.getByTestId('ts-inversion')).toBeInTheDocument()
  })

  it('shows offset, key and value preview collapsed', () => {
    render(<MessageRow message={msg()} expanded={false} onToggle={() => {}} />)
    expect(screen.getByText('p2·1337')).toBeInTheDocument()
    expect(screen.getByText('order-42')).toBeInTheDocument()
    expect(screen.getByText(/"total": 99/)).toBeInTheDocument()
    expect(screen.queryByText('trace-id')).not.toBeInTheDocument()
  })

  // Fix: expansion state survives virtualization, owned by identity —
  // MessageRow is a fully CONTROLLED component now (no local `useState`):
  // whether it renders expanded is entirely a function of the `expanded`
  // prop, and clicking only ever reports the click via `onToggle`. Timeline
  // (via MessageList) owns the actual expanded/collapsed truth, keyed by
  // (partition, offset) identity — see Timeline.tsx's `expandedKeysRef`.
  it('renders expanded content when `expanded` is true, with no click needed', () => {
    render(<MessageRow message={msg()} expanded onToggle={() => {}} />)
    expect(screen.getByText('trace-id')).toBeInTheDocument()
    expect(screen.getByText('total')).toBeInTheDocument() // JsonView key
  })

  it('clicking calls onToggle, but does not itself change what is rendered', async () => {
    const onToggle = vi.fn()
    const user = userEvent.setup()
    render(<MessageRow message={msg()} expanded={false} onToggle={onToggle} />)

    await user.click(screen.getByTestId('message-row'))
    expect(onToggle).toHaveBeenCalledTimes(1)
    // Still collapsed: MessageRow never manages its own expansion anymore —
    // only a parent re-rendering with `expanded` changed would show content.
    expect(screen.queryByText('trace-id')).not.toBeInTheDocument()
  })

  it('calls onToggle exactly once per click under StrictMode double-rendering', async () => {
    const onToggle = vi.fn()
    const user = userEvent.setup()
    render(
      <StrictMode>
        <MessageRow message={msg()} expanded={false} onToggle={onToggle} />
      </StrictMode>,
    )

    await user.click(screen.getByTestId('message-row'))
    expect(onToggle).toHaveBeenCalledTimes(1)
  })

  it('marks an out-of-order timestamp with the alert icon', () => {
    render(<MessageRow message={msg({ timestamp_ms: 100 })} tsInverted expanded={false} onToggle={() => {}} />)
    const icon = screen.getByTestId('ts-inversion')
    expect(icon).toBeInTheDocument()
    // tooltip explains the ruling in product voice
    expect(icon.querySelector('title')?.textContent).toMatch(/same-partition order/i)
  })
  it('renders no icon by default', () => {
    render(<MessageRow message={msg({ timestamp_ms: 100 })} expanded={false} onToggle={() => {}} />)
    expect(screen.queryByTestId('ts-inversion')).not.toBeInTheDocument()
  })
  it('marks the jump target with a highlighted background and a marker', () => {
    render(<MessageRow message={msg()} isJumpTarget expanded={false} onToggle={() => {}} />)
    const row = screen.getByTestId('message-row')
    expect(row.className).toMatch(/emerald/)
    expect(screen.getByTestId('jump-target')).toBeInTheDocument()
  })
  it('renders no jump-target marker or highlight by default', () => {
    render(<MessageRow message={msg()} expanded={false} onToggle={() => {}} />)
    expect(screen.queryByTestId('jump-target')).not.toBeInTheDocument()
    expect(screen.getByTestId('message-row').className).not.toMatch(/emerald/)
  })

  it('headers list sits in a capped, both-axis scroll container (future-proof for huge headers)', () => {
    render(<MessageRow message={msg()} expanded onToggle={() => {}} />)
    const block = screen.getByTestId('headers-scroll')
    expect(block.className).toMatch(/\bmax-h-80\b/)
    expect(block.className).toMatch(/\boverflow-auto\b/)
    expect(block.className).toMatch(/\bwhitespace-nowrap\b/)
  })

  it('headers stack under the key in its column, not below the value', () => {
    render(<MessageRow message={msg()} expanded onToggle={() => {}} />)
    const keyColumn = screen.getByTestId('key-column')
    expect(keyColumn).toContainElement(screen.getByText('key'))
    expect(keyColumn).toContainElement(screen.getByTestId('headers-scroll'))
    expect(keyColumn).not.toContainElement(screen.getByText('value'))
  })

  describe('keyboard operability', () => {
    // ARIA forbids interactive descendants inside role="button" (the row
    // wraps focusable copy buttons and a JSON <details>/<summary>), and
    // aria-expanded is not a supported property of role="group" — so the
    // disclosure control is the row's HEADER LINE, which never contains an
    // interactive descendant: a real role="button" carrying tabIndex,
    // aria-expanded and Enter/Space activation. The outer row keeps plain
    // click-to-toggle as a mouse convenience with no ARIA claims of its own.
    it('exposes the header line as a focusable disclosure button with aria-expanded reflecting the prop', () => {
      const { rerender } = render(<MessageRow message={msg()} expanded={false} onToggle={() => {}} />)
      const toggle = screen.getByTestId('message-row-toggle')
      expect(toggle).toHaveAttribute('role', 'button')
      expect(toggle).toHaveAttribute('tabIndex', '0')
      expect(toggle).toHaveAttribute('aria-expanded', 'false')
      expect(screen.getByTestId('message-row')).not.toHaveAttribute('aria-expanded')
      expect(screen.getByTestId('message-row')).not.toHaveAttribute('role')

      rerender(<MessageRow message={msg()} expanded onToggle={() => {}} />)
      expect(screen.getByTestId('message-row-toggle')).toHaveAttribute('aria-expanded', 'true')
    })

    it('Enter toggles the row', () => {
      const onToggle = vi.fn()
      render(<MessageRow message={msg()} expanded={false} onToggle={onToggle} />)
      fireEvent.keyDown(screen.getByTestId('message-row-toggle'), { key: 'Enter' })
      expect(onToggle).toHaveBeenCalledTimes(1)
    })

    it('Space toggles the row and prevents the page from scrolling', () => {
      const onToggle = vi.fn()
      render(<MessageRow message={msg()} expanded={false} onToggle={onToggle} />)
      const event = fireEvent.keyDown(screen.getByTestId('message-row-toggle'), { key: ' ' })
      expect(onToggle).toHaveBeenCalledTimes(1)
      expect(event).toBe(false) // fireEvent returns false when preventDefault() was called
    })

    it('ignores other keys', () => {
      const onToggle = vi.fn()
      render(<MessageRow message={msg()} expanded={false} onToggle={onToggle} />)
      fireEvent.keyDown(screen.getByTestId('message-row-toggle'), { key: 'a' })
      expect(onToggle).not.toHaveBeenCalled()
    })

    it('a copy button inside the expanded row is independently focusable and does not toggle the row on Enter', async () => {
      const onToggle = vi.fn()
      const user = userEvent.setup()
      const writeText = vi.fn().mockResolvedValue(undefined)
      Object.defineProperty(navigator, 'clipboard', { value: { writeText }, configurable: true })
      render(<MessageRow message={msg()} expanded onToggle={onToggle} />)

      const copyKey = screen.getByLabelText('copy key')
      copyKey.focus()
      expect(copyKey).toHaveFocus()
      await user.keyboard('{Enter}')
      expect(writeText).toHaveBeenCalled()
      expect(onToggle).not.toHaveBeenCalled()
    })

    // JsonView's <summary> is a nested disclosure control, exactly like the
    // copy button above — a click on it (whether from a mouse, or the real
    // bubbling `click` the HTML spec has the browser synthesize when
    // Enter/Space activates a focused <summary>) must never also toggle the
    // row underneath it. jsdom cannot synthesize that keyboard-triggered
    // activation itself (there is no way to fire it from a keydown here),
    // but a plain click on the <summary> element exercises the exact same
    // bubbling path that activation's synthesized click would take — this
    // is as far as this suite can verify without a real browser.
    it('a click on JsonView\'s <summary> inside the expanded row does not toggle the row', () => {
      const onToggle = vi.fn()
      const { container } = render(<MessageRow message={msg()} expanded onToggle={onToggle} />)
      const summary = container.querySelector('summary')
      expect(summary).not.toBeNull()
      fireEvent.click(summary!)
      expect(onToggle).not.toHaveBeenCalled()
    })
  })

  // UTC/local display toggle (owner ruling 2026-08-15): rows re-render the
  // SAME epoch-ms value in either zone — no refetch, pure formatting swap.
  describe('time display mode (fixed TZ=America/New_York)', () => {
    withFixedTZ('America/New_York')

    it('shows UTC by default (unchanged historical behavior)', () => {
      render(<MessageRow message={msg({ timestamp_ms: 1_704_067_205_000 })} expanded={false} onToggle={() => {}} />)
      expect(screen.getByText('2024-01-01 00:00:05.000 UTC')).toBeInTheDocument()
    })

    it('shows the browser\'s local zone, suffixed with its numeric offset, once the toggle is set to local', () => {
      setTimeDisplayMode('local')
      render(<MessageRow message={msg({ timestamp_ms: 1_704_067_205_000 })} expanded={false} onToggle={() => {}} />)
      // 2024-01-01T00:00:05Z == 2023-12-31 19:00:05 America/New_York (EST, UTC-5)
      expect(screen.getByText('2023-12-31 19:00:05.000 UTC-5')).toBeInTheDocument()
    })
  })
})
